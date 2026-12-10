"""Resume private checkpoint inputs in a Kaggle Save & Run All batch."""

from datetime import datetime, timezone
import gzip
import json
from itertools import islice
import math
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import zipfile
import uuid

import cloud
from colab_ui import save_completed_results
from lb_etl.io import GIB, MIB, atomic_json


MAX_BUNDLE_BYTES = 2 * GIB + 2 * MIB
MAX_INPUT_FILES = 256
MAX_HOURS = 10


def missing_input_message(inputs):
    """Show bounded filenames, never checkpoint contents, to diagnose batch inputs."""
    root = Path(inputs).resolve()
    visible = []
    try:
        for path in islice(root.rglob("*"), 256):
            if path.is_file() and not path.is_symlink():
                visible.append(str(path.relative_to(root)))
                if len(visible) == 8:
                    break
    except OSError:
        pass
    detail = "Input chưa có file." if not visible else "File đang thấy trong Input: " + ", ".join(visible)
    return ("Chưa tìm thấy checkpoint hợp lệ; chưa bắt đầu thu thập. " + detail + " "
            "Save & Run All chạy trên VM mới và không mở hộp chọn file. "
            "Quay về Edit của notebook, tạo/chọn private Dataset chứa đúng cặp "
            "checkpoint-<id>.sqlite3.gz + checkpoint-<id>.json (hoặc ZIP checkpoint), "
            "gắn Dataset bằng Add Input, rồi Save Version > Save & Run All lại. "
            "Upload vào /tmp hoặc /kaggle/working ở phiên edit không tự trở thành Input của batch.")


def _timestamp(item):
    value = datetime.fromisoformat(item["created_at_utc"])
    if value.tzinfo is None:
        raise ValueError("Checkpoint timestamp must include a timezone")
    return value.timestamp()


def _candidates(root):
    """Read bounded metadata only; input data is verified before any collector starts."""
    root = Path(root).resolve()
    if not root.is_dir():
        return []
    result, directories, count = [], set(), 0
    for pattern in ("checkpoint-*.json", "checkpoint*.zip"):
        for path in root.rglob(pattern):
            count += 1
            if count > MAX_INPUT_FILES:
                raise ValueError("Too many checkpoint inputs; attach only the latest backup sources")
            if path.is_symlink() or not path.resolve().is_relative_to(root):
                continue
            try:
                if pattern.endswith(".json"):
                    if path.parent in directories:
                        continue
                    directories.add(path.parent)
                    for item in cloud.records(path.parent):
                        packed = path.parent / item["file"]
                        marker = path.parent / (item["id"] + ".json")
                        try:
                            if packed.is_file() and not packed.is_symlink() and not marker.is_symlink():
                                result.append((_timestamp(item), item["id"], "pair", path.parent, item))
                            elif not marker.is_symlink():
                                # Kaggle expands .gz into <archive-without-.gz>/snapshot.sqlite3.
                                for raw in (path.parent / item["file"][:-3] / "snapshot.sqlite3",
                                            path.parent / item["file"][:-3]):
                                    if raw.is_file() and not raw.is_symlink() and raw.resolve().is_relative_to(root):
                                        result.append((_timestamp(item), item["id"], "expanded", raw, item))
                                        break
                        except (ValueError, TypeError, KeyError, OverflowError):
                            continue
                else:
                    if not 0 < path.stat().st_size <= MAX_BUNDLE_BYTES:
                        continue
                    with zipfile.ZipFile(path) as archive:
                        names = archive.namelist()
                        markers = [name for name in names if name.endswith(".json") and cloud.NAME.fullmatch(name[:-5])]
                        if len(names) != 2 or len(set(names)) != 2 or len(markers) != 1:
                            continue
                        marker = markers[0]
                        if archive.getinfo(marker).file_size > 16384:
                            continue
                        item = json.loads(archive.read(marker))
                        if item["id"] != marker[:-5] or set(names) != {marker, item["id"] + ".sqlite3.gz"}:
                            continue
                        result.append((_timestamp(item), item["id"], "zip", path, item))
            except (OSError, ValueError, KeyError, TypeError, zipfile.BadZipFile, OverflowError):
                continue
    return result


def _stage_expanded(raw, item, staged):
    """Authenticate uncompressed bytes with the original DB hash, not a recompressed hash."""
    if not 0 < item["database_bytes"] <= 2 * GIB or raw.stat().st_size != item["database_bytes"]:
        raise ValueError("Expanded checkpoint length mismatch")
    if cloud.digest(raw) != item["database_sha256"]:
        raise ValueError("Expanded checkpoint database checksum mismatch")
    cloud.check_space(staged, item["database_bytes"] + MIB)
    normalized = dict(item)
    normalized["id"] = "checkpoint-" + uuid.uuid4().hex
    normalized["file"] = normalized["id"] + ".sqlite3.gz"
    packed = staged / normalized["file"]
    with raw.open("rb") as source, gzip.open(packed, "wb", compresslevel=3) as target:
        shutil.copyfileobj(source, target, MIB)
    normalized.update(bytes=packed.stat().st_size, sha256=cloud.digest(packed),
                      transport_from_checkpoint=item["id"])
    atomic_json(staged / (normalized["id"] + ".json"), normalized)


def prepare_store(state, store, inputs, *, expected_policy=None):
    """Select the globally newest valid input; never overwrite an active database."""
    state, store = Path(state).resolve(), Path(store).resolve()
    if state == store or store.is_relative_to(state) or state.is_relative_to(store):
        raise ValueError("Active state and saved checkpoints must be separate directories")
    if (state / "state.sqlite3").exists():
        if not cloud.ready(state):
            raise ValueError("Existing VM database is not a ready checkpoint; no reset was performed")
        print("Tiếp tục database đang có trên VM; không ghi đè bằng Input.", flush=True)
        return None
    candidates = sorted(_candidates(inputs) + _candidates(store), key=lambda row: row[:2], reverse=True)
    if not candidates:
        raise ValueError(missing_input_message(inputs))
    selected = None
    for _, _, kind, source, item in candidates:
        try:
            with TemporaryDirectory(prefix="lb-kaggle-input-") as scratch:
                staged = Path(scratch) / "pair"
                staged.mkdir()
                if kind == "zip":
                    cloud.import_bundle(source, staged, max_bundle_bytes=MAX_BUNDLE_BYTES)
                elif kind == "expanded":
                    _stage_expanded(source, item, staged)
                else:
                    cloud.check_space(staged, item["bytes"] + MIB)
                    for name in (item["file"], item["id"] + ".json"):
                        shutil.copyfile(source / name, staged / name)
                restore_options = {'require_plan': True}
                if expected_policy is not None:
                    restore_options['expected_policy'] = expected_policy
                restored = cloud.restore(staged, state, **restore_options)
                selected = item if kind == "expanded" else restored
            break
        except (OSError, ValueError, KeyError, TypeError, zipfile.BadZipFile):
            # restore publishes the DB atomically. A ready DB is never removed/reset.
            if (state / "state.sqlite3").exists():
                raise
            print("Checkpoint Input không hợp lệ; thử bản trước.", flush=True)
    if selected is None:
        raise ValueError("Không khôi phục được checkpoint hợp lệ; chưa bắt đầu thu thập.")
    # Persist a verified local snapshot before the collector can advance.
    saved = cloud.snapshot(state, store)
    atomic_json(store.parent / "KAGGLE_IMPORT.json", {
        "source_checkpoint_id": selected["id"], "source_database_sha256": selected["database_sha256"],
        "profiles_checked": selected["profiles_checked"], "local_checkpoint_id": saved["id"],
        "input_transport": kind, "original_compressed_bytes_verified": kind != "expanded",
        "scope": "Kaggle working files; durable only after the notebook version is saved",
    })
    print(f"Đã khôi phục {selected['profiles_checked']} hồ sơ; giữ nguyên dữ liệu, cursor và nguồn.", flush=True)
    return selected


def run(state, store, *, hours=MAX_HOURS, command=None):
    """Finish before Kaggle's session ceiling so it can publish the output version."""
    if hours is None or not math.isfinite(hours) or not 0 < hours <= MAX_HOURS:
        raise ValueError("Kaggle batch hours must be positive and at most 10")
    state, store = Path(state).resolve(), Path(store).resolve()
    if not cloud.ready(state):
        raise ValueError("Khôi phục Input thành công trước; chưa bắt đầu thu thập.")
    print("Kaggle: lưu checkpoint local khoảng 3 phút/lần; tiến độ 10 phút/lần. "
          "Chỉ coi Output là bản lưu bền vững sau khi Kaggle lưu version thành công.", flush=True)
    code, problem, packed, results = 1, None, None, None
    try:
        if not cloud.records(store):
            cloud.snapshot(state, store)
        kwargs = {"hours": hours, "interval": 180, "progress_interval": 600}
        if command is not None:
            kwargs["command"] = command
        code = cloud.run_session(state, store, **kwargs)
    except KeyboardInterrupt:
        code, problem = 130, "Stopped by user; final checkpoint was attempted"
    except Exception as error:
        problem = f"{type(error).__name__}: {error}"
        print(problem, flush=True)
    if code and problem is None:
        problem = cloud.progress_view(state).get("last_error")
    try:
        packed = cloud.bundle(store, store.parent / "checkpoint-latest.zip")
        results = save_completed_results(state, store)
    except Exception as error:
        code = 1
        problem = f"{type(error).__name__}: {error}"
        print("Không hoàn tất được gói Output; giữ các cặp checkpoint đã lưu.", problem, flush=True)
    complete = results is not None
    summary = {"updated_at_utc": datetime.now(timezone.utc).isoformat(), "session_exit_code": code,
               "dataset_complete": complete, "checkpoint_id": packed["id"] if packed else None,
               "profiles_in_bundle": packed["profiles_checked"] if packed else None,
               "last_error": problem, "session_limit_hours": hours,
               "checkpoint_interval_seconds": 180, "progress_interval_seconds": 600,
               "durability": "Local working files until Kaggle successfully saves this notebook version",
               "next_step": "If incomplete, attach this saved Output to a new version and Save & Run All. Stop the other collector first."}
    atomic_json(store.parent / "KAGGLE_SESSION.json", summary)
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    return code

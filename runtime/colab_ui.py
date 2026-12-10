"""Small Colab UI boundary; core backup/restore does not depend on Google APIs."""
import json
import os
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory

import cloud
from lb_etl.export import check_manifest
from lb_etl.io import GIB, atomic_json


def prepare_store(state, store, upload):
    state, store = Path(state), Path(store)
    store.mkdir(parents=True, exist_ok=True)
    if (state / "state.sqlite3").is_file():
        print("Tiếp tục database đang có trên VM; không ghi đè bằng checkpoint Windows.")
        return None
    existing = cloud.records(store)
    if existing:
        print("Đã có checkpoint trên Drive; sẽ kiểm tra và khôi phục bản hợp lệ gần nhất.")
        return existing[0]
    print("Lần đầu: chọn file checkpoint-colab.zip đã chuẩn bị trên máy tính.")
    files = upload()
    if len(files) != 1:
        raise ValueError("Hãy chọn đúng một file checkpoint-colab.zip; chưa bắt đầu thu thập.")
    name, data = next(iter(files.items()))
    if not str(name).lower().endswith(".zip") or not 0 < len(data) <= 256 * 1024**2:
        raise ValueError("Cần một checkpoint ZIP tối đa 256 MiB; chưa bắt đầu thu thập.")
    with TemporaryDirectory(prefix="lb-upload-") as folder:
        bundle = Path(folder) / "checkpoint.zip"
        bundle.write_bytes(data)
        item = cloud.import_bundle(bundle, store)
    print(f"Đã kiểm tra và lưu checkpoint lên Drive: {item['profiles_checked']} hồ sơ đã xét.")
    return item


def save_completed_results(state, store, max_results_bytes=4 * GIB):
    state, store = Path(state).resolve(), Path(store).resolve()
    try:
        progress = json.loads((state / "progress.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if progress.get("status") != "complete":
        return None
    pointer = json.loads((state / "LATEST.json").read_text(encoding="utf-8"))
    manifest = (state / pointer["manifest"]).resolve()
    if not manifest.is_relative_to(state / "exports"):
        raise ValueError("Export manifest is outside the allowed directory")
    verified = check_manifest(manifest)
    signature = verified["input_signature"]
    if not isinstance(signature, str) or not re.fullmatch(r"[0-9a-f]{64}", signature):
        raise ValueError("Invalid export signature")
    results = store.parent / "results"
    destination = results / signature
    if destination.exists():
        try:
            check_manifest(destination / "manifest.json", expected_signature=signature)
            print("Bộ kết quả này đã được lưu và kiểm tra:", destination)
            return destination
        except (OSError, ValueError):
            pass  # Retry the same partial destination; do not create more generations.
    source_bytes = sum(p.stat().st_size for p in manifest.parent.iterdir() if p.is_file())
    used = sum(p.stat().st_size for p in results.rglob("*") if p.is_file()) if results.exists() else 0
    if used + source_bytes > max_results_bytes:
        raise cloud.CapacityError("Results budget reached; verified database checkpoint is retained")
    results.mkdir(parents=True, exist_ok=True)
    cloud.check_space(results, source_bytes)
    shutil.copytree(manifest.parent, destination, dirs_exist_ok=True)
    check_manifest(destination / "manifest.json", expected_signature=signature)
    atomic_json(results / "RESULTS_READY.json", {"manifest": str((destination / "manifest.json").relative_to(results)),
                                               "input_signature": signature})
    print("Đã kiểm tra và lưu bộ kết quả hoàn thành:", destination)
    return destination


def require_drive_mounted(store):
    mount = Path("/content/drive").resolve()
    if Path(store).resolve().is_relative_to(mount) and not os.path.ismount(mount):
        raise OSError("Google Drive is not mounted; stopping instead of saving into a local folder")


def run(state, store, *, hours=None):
    if not (Path(state) / "state.sqlite3").is_file() and not cloud.records(store):
        raise ValueError("Chưa có checkpoint hợp lệ để tiếp tục. Chạy ô Drive và chọn ZIP trước; chưa bắt đầu thu thập.")
    require_drive_mounted(store)
    if not (Path(state) / "state.sqlite3").is_file():
        cloud.restore(store, state)
    try:
        code = cloud.run_session(state, store, hours=hours, interval=180, progress_interval=600,
                                 storage_check=lambda: require_drive_mounted(store))
    except KeyboardInterrupt:
        print("Đã nhận lệnh dừng. Xem last_saved_at_utc để biết bản sao lưu thành công gần nhất.")
        return 130
    save_completed_results(state, store)
    print("Phiên đã kết thúc; dữ liệu chưa complete sẽ được tiếp tục khi bạn chạy lại notebook.")
    return code

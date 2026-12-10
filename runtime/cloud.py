"""Resumable VM runs with compressed, verified SQLite checkpoints on private storage."""

import argparse
from contextlib import closing
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import uuid
import zipfile

from lb_etl.io import GIB, MIB, CapacityError, atomic_json, writer_lock


ROOT = Path(__file__).resolve().parent
NAME = re.compile(r"checkpoint-[0-9a-f]{32}")


def digest(path):
    result = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(MIB), b""):
            result.update(block)
    return result.hexdigest()


def records(store):
    result = []
    for marker in Path(store).glob("checkpoint-*.json"):
        try:
            if not NAME.fullmatch(marker.stem) or marker.stat().st_size > 16384:
                continue
            item = json.loads(marker.read_text(encoding="utf-8"))
            if item["id"] != marker.stem or item["file"] != marker.stem + ".sqlite3.gz":
                continue
            if not isinstance(item["created_at_utc"], str) or item.get("version") != 1:
                continue
            if any(not isinstance(item[k], int) or item[k] <= 0 for k in ("bytes", "database_bytes")):
                continue
            if any(not re.fullmatch(r"[0-9a-f]{64}", item[k]) for k in ("sha256", "database_sha256")):
                continue
            result.append(item)
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return sorted(result, key=lambda r: r["created_at_utc"], reverse=True)


def check_space(folder, growth, reserve=5 * GIB):
    if shutil.disk_usage(folder).free < growth + reserve:
        raise CapacityError("Not enough space for a checkpoint plus the free-space reserve")


def snapshot(state, store, max_store_bytes=4 * GIB):
    """Online backup: never copy a live SQLite file or its rollback journal."""
    state, store = Path(state).resolve(), Path(store).resolve()
    if store == state or store.is_relative_to(state):
        raise ValueError("Checkpoint storage must be outside the active state directory")
    database = state / "state.sqlite3"
    if not database.is_file():
        raise FileNotFoundError(database)
    store.mkdir(parents=True, exist_ok=True)
    used = sum(p.stat().st_size for p in store.rglob("*") if p.is_file())
    needed = database.stat().st_size + MIB
    if used + needed > max_store_bytes:
        raise CapacityError("Checkpoint store budget reached; previous checkpoints are preserved")
    check_space(store, needed)
    token = "checkpoint-" + uuid.uuid4().hex
    packed = store / (token + ".sqlite3.gz")
    partial = store / (token + ".sqlite3.gz.part")
    marker = store / (token + ".json")
    with TemporaryDirectory(prefix="lb-checkpoint-") as scratch:
        # Stage compression locally, so the expected digest is independent of
        # what a mounted/network filesystem returns after the copy.
        check_space(scratch, 2 * needed)
        copy = Path(scratch) / "snapshot.sqlite3"
        local_packed = Path(scratch) / "snapshot.sqlite3.gz"
        deadline = time.monotonic() + 90

        def progress(status, remaining, total):
            if status != sqlite3.SQLITE_DONE and time.monotonic() > deadline:
                raise TimeoutError("SQLite backup exceeded 90 seconds; previous checkpoint is preserved")

        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=5)) as source:
            with closing(sqlite3.connect(copy)) as target:
                # One read-locked copy prevents an active collector from repeatedly
                # restarting an incremental backup. The writer waits only for this
                # local copy, not for compression or the remote read-back below.
                source.backup(target, pages=-1, progress=progress, sleep=0.05)
                if target.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                    raise ValueError("SQLite backup did not pass quick_check")
                checked = target.execute("SELECT COUNT(*) FROM users WHERE status!='pending'").fetchone()[0]
        try:
            with copy.open("rb") as source, gzip.open(local_packed, "wb", compresslevel=3) as target:
                shutil.copyfileobj(source, target, MIB)
            expected = digest(local_packed)
            if local_packed.stat().st_size > needed:
                raise CapacityError("Compressed checkpoint exceeded reserved space")
            with local_packed.open("rb") as source, partial.open("xb") as target:
                shutil.copyfileobj(source, target, MIB)
                target.flush()
                os.fsync(target.fileno())
            if partial.stat().st_size != local_packed.stat().st_size or digest(partial) != expected:
                raise ValueError("Checkpoint read-back failed; previous checkpoint is preserved")
            os.replace(partial, packed)
            item = {"version": 1, "id": token, "file": packed.name,
                    "created_at_utc": datetime.now(timezone.utc).isoformat(),
                    "bytes": packed.stat().st_size, "sha256": expected,
                    "database_bytes": copy.stat().st_size, "database_sha256": digest(copy),
                    "profiles_checked": checked, "scope": "Database, cursors and provenance; excludes HTTP cache and derived exports"}
            atomic_json(marker, item)
            atomic_json(store / "LATEST_CHECKPOINT.json", item)
        except BaseException:
            partial.unlink(missing_ok=True)
            if not marker.exists():
                packed.unlink(missing_ok=True)
            raise
    # Keep the new checkpoint and one previous generation. Ignore unrelated files.
    for old in records(store)[2:]:
        (store / old["file"]).unlink(missing_ok=True)
        (store / (old["id"] + ".json")).unlink(missing_ok=True)
    return item


def import_bundle(bundle, store, max_store_bytes=4 * GIB, *, max_bundle_bytes=256 * MIB):
    """Validate a two-file ZIP locally before publishing it to private storage."""
    bundle, store = Path(bundle).resolve(), Path(store).resolve()
    if not 0 < bundle.stat().st_size <= max_bundle_bytes:
        raise ValueError(f"Upload bundle must be at most {max_bundle_bytes // MIB} MiB; copy larger checkpoint pairs directly")
    store.mkdir(parents=True, exist_ok=True)
    # A newer cloud checkpoint always wins over an old Windows upload.
    if records(store):
        raise FileExistsError("Checkpoint storage already has generations; resume them instead of importing an older bundle")
    with zipfile.ZipFile(bundle) as archive, TemporaryDirectory(prefix="lb-import-") as scratch:
        names = archive.namelist()
        markers = [name for name in names if re.fullmatch(r"checkpoint-[0-9a-f]{32}\.json", name)]
        if len(names) != 2 or len(set(names)) != 2 or len(markers) != 1:
            raise ValueError("Bundle must contain one checkpoint JSON and its compressed database, with no directories")
        marker = markers[0]
        if archive.getinfo(marker).file_size > 16384:
            raise ValueError("Checkpoint marker is too large")
        item = json.loads(archive.read(marker))
        if not isinstance(item, dict) or item.get("id") != marker[:-5] or item.get("file") != marker[:-5] + ".sqlite3.gz":
            raise ValueError("Checkpoint identity mismatch")
        if set(names) != {marker, item["file"]}:
            raise ValueError("Unexpected ZIP members")
        if type(item.get("bytes")) is not int or not 0 < item["bytes"] <= 2 * GIB + MIB:
            raise ValueError("Invalid compressed checkpoint length")
        if type(item.get("database_bytes")) is not int or not 0 < item["database_bytes"] <= 2 * GIB:
            raise ValueError("Invalid database length")
        if archive.getinfo(item["file"]).file_size != item["bytes"]:
            raise ValueError("ZIP length disagrees with checkpoint")
        check_space(scratch, item["bytes"] + item["database_bytes"] + MIB)
        staged = Path(scratch) / "checkpoint"
        staged.mkdir()
        (staged / marker).write_bytes(archive.read(marker))
        total = 0
        with archive.open(item["file"]) as source, (staged / item["file"]).open("xb") as target:
            for block in iter(lambda: source.read(MIB), b""):
                total += len(block)
                if total > item["bytes"]:
                    raise ValueError("ZIP member expanded beyond declared checkpoint length")
                target.write(block)
        if total != item["bytes"]:
            raise ValueError("Truncated checkpoint in ZIP")
        verified = restore(staged, Path(scratch) / "restored")
        if verified["id"] != item["id"]:
            raise ValueError("Restored the wrong checkpoint")
        used = sum(p.stat().st_size for p in store.rglob("*") if p.is_file())
        if used + item["bytes"] + MIB > max_store_bytes:
            raise CapacityError("Checkpoint store budget reached; import was not published")
        check_space(store, item["bytes"] + MIB)
        destination = store / item["file"]
        partial = store / (item["file"] + ".part")
        published = created_partial = False
        try:
            if destination.exists() or partial.exists() or (store / marker).exists():
                raise FileExistsError("Import destination already exists")
            with (staged / item["file"]).open("rb") as source, partial.open("xb") as target:
                created_partial = True
                shutil.copyfileobj(source, target, MIB)
                target.flush()
                os.fsync(target.fileno())
            if digest(partial) != item["sha256"]:
                raise ValueError("Drive read-back differs from verified input")
            os.replace(partial, destination)
            published = True
            atomic_json(store / marker, item)
            atomic_json(store / "LATEST_CHECKPOINT.json", item)
        except BaseException:
            if created_partial:
                partial.unlink(missing_ok=True)
            if published and not (store / marker).exists():
                destination.unlink(missing_ok=True)
            raise
    return item


def bundle(store, output):
    """Atomically package the newest restorable pair; keep an older ZIP on failure."""
    store, output = Path(store).resolve(), Path(output)
    if output.is_symlink() or not output.name.endswith(".zip"):
        raise ValueError("Bundle output must be a regular .zip path")
    output = output.resolve()
    if output.is_relative_to(store):
        raise ValueError("Put the transfer ZIP outside the checkpoint store budget")
    output.parent.mkdir(parents=True, exist_ok=True)
    partial = output.with_name(output.name + "." + uuid.uuid4().hex + ".part")
    created_partial = False
    with TemporaryDirectory(prefix="lb-bundle-") as scratch:
        item = restore(store, Path(scratch) / "verified")
        check_space(output.parent, item["bytes"] + MIB)
        try:
            with partial.open("xb") as stream:
                created_partial = True
                with zipfile.ZipFile(stream, "w", compression=zipfile.ZIP_STORED) as archive:
                    archive.write(store / (item["id"] + ".json"), item["id"] + ".json")
                    archive.write(store / item["file"], item["file"])
                stream.flush()
                os.fsync(stream.fileno())
            # Detect a source pair changed/pruned during packaging, before replacement.
            with zipfile.ZipFile(partial) as archive:
                if json.loads(archive.read(item["id"] + ".json")) != item:
                    raise ValueError("Checkpoint marker changed while creating the bundle")
                checked, length = hashlib.sha256(), 0
                with archive.open(item["file"]) as source:
                    for block in iter(lambda: source.read(MIB), b""):
                        checked.update(block)
                        length += len(block)
                if length != item["bytes"] or checked.hexdigest() != item["sha256"]:
                    raise ValueError("Bundle read-back failed; previous ZIP is preserved")
            os.replace(partial, output)
        finally:
            if created_partial:
                partial.unlink(missing_ok=True)
    return item


def restore(store, state, max_database_bytes=2 * GIB, *, require_plan=False, expected_policy=None):
    """Try newest verified checkpoint, then previous; never overwrite a live DB."""
    state, store = Path(state).resolve(), Path(store).resolve()
    with writer_lock(state):
        if (state / "state.sqlite3").exists():
            raise FileExistsError("State already exists; resume it instead of restoring over it")
        for item in records(store):
            packed = store / item["file"]
            stage = state / ("restore-" + uuid.uuid4().hex + ".sqlite3")
            try:
                if not 0 < item["database_bytes"] <= max_database_bytes:
                    raise ValueError("Checkpoint database exceeds restore limit")
                check_space(state, item["database_bytes"])
                if packed.stat().st_size != item["bytes"] or digest(packed) != item["sha256"]:
                    raise ValueError("Compressed checkpoint checksum mismatch")
                total = 0
                with gzip.open(packed, "rb") as source, stage.open("xb") as target:
                    for block in iter(lambda: source.read(MIB), b""):
                        total += len(block)
                        if total > item["database_bytes"]:
                            raise ValueError("Restored database exceeds declared size")
                        target.write(block)
                if total != item["database_bytes"] or digest(stage) != item["database_sha256"]:
                    raise ValueError("Database checksum mismatch")
                with closing(sqlite3.connect(stage)) as database:
                    if database.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                        raise ValueError("Restored database failed quick_check")
                    # Exports are reproducible from retained tables, and are not in
                    # this compact backup. Do not retain pointers to absent files.
                    with database:
                        database.execute("DELETE FROM meta WHERE key IN ('published_manifest','export_attempt')")
                    row = database.execute("SELECT value FROM meta WHERE key='plan'").fetchone()
                    plan = json.loads(row[0]) if row else None
                    if require_plan and (not isinstance(plan, dict) or not plan):
                        raise ValueError("Checkpoint does not contain a frozen source plan")
                    if expected_policy is not None and (not plan or plan.get('policy') != expected_policy):
                        raise ValueError('Checkpoint collection policy does not match the requested mode')
                os.replace(stage, state / "state.sqlite3")
                if plan:
                    atomic_json(state / "source-plan.json", plan)
                return item
            except (OSError, ValueError, KeyError, TypeError, sqlite3.Error):
                stage.unlink(missing_ok=True)
        raise ValueError("No valid checkpoint could be restored; existing backups were preserved")


def stop_child(child):
    if child.poll() is None:
        if os.name == "nt":
            child.terminate()
        else:
            child.send_signal(signal.SIGINT)
        try:
            child.wait(timeout=60)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


def ready(state):
    database = Path(state) / "state.sqlite3"
    if not database.is_file():
        return False
    try:
        with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as connection:
            return connection.execute("SELECT 1 FROM meta WHERE key='plan'").fetchone() is not None
    except sqlite3.Error:
        return False


def collection_marker(state):
    """Committed work only: UI timestamps and error messages do not count."""
    database = Path(state).resolve() / "state.sqlite3"
    try:
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            rows = db.execute("SELECT key,value FROM meta WHERE key IN ('data_revision','scan_cursor','feedback_seed_cursor') ORDER BY key").fetchall()
        return json.dumps({key: json.loads(value) for key, value in rows}, sort_keys=True)
    except (OSError, sqlite3.Error, ValueError):
        return None


def progress_view(state):
    path = Path(state) / "progress.json"
    try:
        if path.stat().st_size <= 256 * 1024:
            value = json.loads(path.read_text(encoding="utf-8"))
            return value if isinstance(value, dict) else {}
    except (OSError, ValueError, TypeError):
        pass
    return {}


def report_progress(state, store, checkpoint=None, *, event="progress", session_code=None, persist=True):
    """A compact display snapshot; never queries or mutates the collection DB."""
    view = progress_view(state)
    report = {"time_vn": datetime.now(timezone(timedelta(hours=7))).strftime("%d/%m %H:%M:%S"),
              "event": event, "status": view.get("status", "starting"), "phase": view.get("phase", "initializing"),
              'collection_mode': view.get('collection_mode', 'demographic'),
              'metadata_policy': view.get('metadata_policy'),
              'listen_threshold_scope': view.get('listen_threshold_scope','user'),
              'selection_rule':view.get('selection_rule','listen-threshold'),
              'loves_stored':view.get('feedback_loves_stored'),
              'hates_stored':view.get('feedback_hates_stored'),
              'http_requests_this_process':view.get('http_requests_this_process'),
              'http_cache_hits_this_process':view.get('http_cache_hits_this_process'),
              'representation_retries_this_process':view.get('representation_retries_this_process'),
              'response_diagnostic':view.get('response_diagnostic'),
              "profiles": f"{view.get('users_checked', 0)}/{view.get('users_discovered', 0)}",
              "eligible": view.get("users_profile_eligible", 0),
              'history_candidates': view.get('users_history_candidates'),
              'recordings_deferred': view.get('recordings_deferred', 0),
              "listens": view.get("listens_stored", 0), "scan_percent": view.get("scan_percent", 0),
              "recordings": f"{view.get('recordings_checked', 0)}/{view.get('recordings_total', 0)}",
              "artists": f"{view.get('artists_checked', 0)}/{view.get('artists_total', 0)}",
              "source_progress_updated_at_utc": view.get("updated_at_utc"),
              "last_error": str(view["last_error"])[:2000] if view.get("last_error") else None,
              "last_saved_at_utc": checkpoint.get("created_at_utc") if checkpoint else None,
              "saved_profiles": checkpoint.get("profiles_checked") if checkpoint else None,
              "session_code": session_code}
    print(json.dumps(report, ensure_ascii=False), flush=True)
    if persist:
        try:
            atomic_json(Path(store) / "SESSION_STATUS.json", report)
        except OSError:
            print("Could not save the display status; consult the verified checkpoint and console output.", flush=True)
    return report


def run_session(state, store, *, hours=None, interval=180, progress_interval=600,
                max_store_bytes=4 * GIB, command=None, storage_check=None):
    """Run until the collector exits; optionally stop after a positive hour budget."""
    state, store = Path(state).resolve(), Path(store).resolve()
    if hours is not None and (not math.isfinite(hours) or hours <= 0):
        raise ValueError("Session hours must be a finite positive number or None for no time limit")
    if interval <= 0 or progress_interval <= 0:
        raise ValueError("Checkpoint and progress intervals must be positive")
    if storage_check:
        storage_check()
    state.mkdir(parents=True, exist_ok=True)
    last_saved = None
    if not (state / "state.sqlite3").exists() and records(store):
        last_saved = restore(store, state)
    # A separate lock protects the supervisor; the pipeline owns writer.lock.
    with writer_lock(state / ".cloud-session"):
        deadline = math.inf if hours is None else time.monotonic() + hours * 3600
        backup_due = report_due = next_start = 0
        stalled_failures, child, session_code, problem = 0, None, 0, None
        last_marker = collection_marker(state)
        command = command or [sys.executable, "-X", "utf8", "-B", str(ROOT / "pipeline.py"), "run", "--state", str(state)]
        def save():
            if storage_check:
                storage_check()
            return snapshot(state, store, max_store_bytes)

        def report(event, code=None):
            persist = True
            if storage_check:
                try:
                    storage_check()
                except OSError:
                    persist = False
            return report_progress(state, store, last_saved, event=event, session_code=code, persist=persist)

        try:
            while time.monotonic() < deadline:
                now = time.monotonic()
                if now >= backup_due and ready(state):
                    last_saved = save()
                    backup_due = time.monotonic() + interval
                if now >= report_due:
                    report("progress")
                    report_due = time.monotonic() + progress_interval
                if child is None and now >= next_start:
                    if storage_check:
                        storage_check()
                    # Reject an orphan/second collector instead of starting a
                    # second writer on the same state after a kernel restart.
                    with writer_lock(state):
                        pass
                    child = subprocess.Popen(command, cwd=ROOT)
                code = child.poll() if child is not None else None
                if code is not None:
                    if code != 2:
                        session_code = code
                        return code
                    marker = collection_marker(state)
                    advanced = marker is not None and marker != last_marker
                    stalled_failures = 0 if advanced else stalled_failures + 1
                    if marker is not None:
                        last_marker = marker
                    failed_view = progress_view(state)
                    detail = failed_view.get('last_error')
                    delay = failed_view.get('retry_after_seconds')
                    if type(delay) not in (int,float) or not math.isfinite(delay) or delay<30:
                        delay = 300
                    print(json.dumps({"event": "source_retry", "committed_progress": advanced,
                                      "stalled_failures": stalled_failures, "stalled_limit": 12,
                                      "retry_after_seconds": delay if stalled_failures < 12 else None,
                                      "reason": str(detail)[:2000] if detail else "Temporary source/network error; see progress.json"}, ensure_ascii=False), flush=True)
                    if stalled_failures >= 12:
                        print("Stopping after 12 consecutive failures without committed progress; final checkpoint follows.", flush=True)
                        session_code = 2
                        return 2
                    next_start = time.monotonic() + delay
                    child = None
                    # Stay in this scheduler: backup/report timers continue
                    # during the source-requested cooldown.
                time.sleep(min(5, interval, progress_interval, max(0, deadline - time.monotonic())))
            return 0  # Optional time budget reached; consult progress for completion.
        except BaseException as error:
            problem = error
            session_code = 130 if isinstance(error, KeyboardInterrupt) else 1
            raise
        finally:
            try:
                if child is not None:
                    stop_child(child)
                if ready(state):
                    last_saved = save()
            except BaseException:
                print("Final checkpoint could not be saved. Collection stopped; retain and restore the last successful checkpoint.", flush=True)
                if problem is None:
                    session_code = 1
                    raise
            finally:
                report("session_end", session_code)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["snapshot", "restore", "run", "bundle"])
    parser.add_argument("--state", type=Path)
    parser.add_argument("--store", type=Path, required=True)
    parser.add_argument("--hours", type=float, default=None,
                        help="Optional positive session limit in hours; omitted means run until the collector exits")
    parser.add_argument("--interval", type=float, default=180)
    parser.add_argument("--progress-interval", type=float, default=600)
    parser.add_argument("--bundle-output", type=Path, help="Destination ZIP for the bundle command")
    args = parser.parse_args(argv)
    if args.command != "bundle" and args.state is None:
        parser.error("this command requires --state")
    if args.command == "run":
        return run_session(args.state, args.store, hours=args.hours, interval=args.interval,
                           progress_interval=args.progress_interval)
    if args.command == "bundle":
        if args.bundle_output is None:
            parser.error("bundle requires --bundle-output")
        result = bundle(args.store, args.bundle_output)
    else:
        result = snapshot(args.state, args.store) if args.command == "snapshot" else restore(args.store, args.state)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

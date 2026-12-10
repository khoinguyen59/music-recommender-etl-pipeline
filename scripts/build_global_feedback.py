"""Download, SHA256-verify, and index ALL 7.34M rows of ListenBrainz Feedback Dump into SQLite."""
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import sys
import tarfile
import time
import zstandard

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "runtime"))
sys.path.insert(0, "/content/fd/runtime")
from lb_etl import dump
from lb_etl.io import Budget, GIB, Http, MIB

t0 = time.time()
work = Path("/content/fb_global")
work.mkdir(parents=True, exist_ok=True)
http = Http(work / "http", Budget(work, 8 * GIB, 2 * GIB))
try:
    latest = dump.latest(http)
    fb_src = latest["feedback"]
    print(f"[FB] Discovered {fb_src['url']} ({fb_src['bytes']/1e6:.2f} MB) in {time.time()-t0:.1f}s", flush=True)
    t1 = time.time()
    fb_path, fb_sha = dump.download_feedback(http, fb_src, work, max_bytes=1024 * MIB)
    print(f"[FB] Downloaded & SHA256 verified in {time.time()-t1:.1f}s (sha={fb_sha[:16]}...)", flush=True)
finally:
    http.session.close()

t2 = time.time()
db_path = work / "lb_feedback_full.sqlite3"
if db_path.exists():
    db_path.unlink()
db = sqlite3.connect(str(db_path))
db.execute("PRAGMA journal_mode=OFF")
db.execute("PRAGMA synchronous=OFF")
db.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)")
db.execute("CREATE TABLE feedback(user_cf TEXT NOT NULL, user_name TEXT NOT NULL, recording_msid TEXT, recording_mbid TEXT, score INTEGER NOT NULL, created INTEGER)")
db.execute("INSERT INTO meta VALUES ('source', ?)", (json.dumps({**fb_src, "sha256": fb_sha, "fetched_at": datetime.now(timezone.utc).isoformat()}),))

batch = []
total = 0
with fb_path.open("rb") as raw, zstandard.ZstdDecompressor(max_window_size=128 * MIB).stream_reader(raw) as dec:
    with tarfile.open(fileobj=dec, mode="r|") as tf:
        for member in tf:
            if not member.isfile() or not member.name.endswith(".json"):
                continue
            f = tf.extractfile(member)
            for line in f:
                if not line.strip():
                    continue
                row = json.loads(line)
                un = row.get("user_name") or ""
                sc = row.get("feedback")
                if sc not in (1, -1) or not un:
                    continue
                batch.append((un.casefold(), un, row.get("recording_msid"), row.get("recording_mbid"), sc, row.get("created")))
                total += 1
                if len(batch) >= 50000:
                    db.executemany("INSERT INTO feedback VALUES (?,?,?,?,?,?)", batch)
                    batch.clear()
if batch:
    db.executemany("INSERT INTO feedback VALUES (?,?,?,?,?,?)", batch)
    batch.clear()

print(f"[FB] Inserted {total:,} rows in {time.time()-t2:.1f}s; building index...", flush=True)
t3 = time.time()
db.execute("CREATE INDEX idx_fb_user_cf ON feedback(user_cf)")
db.commit()
db.close()
fb_path.unlink(missing_ok=True)
print(f"=== FB_GLOBAL_DONE rows={total:,} index_s={time.time()-t3:.1f}s total_s={time.time()-t0:.1f}s db_mb={db_path.stat().st_size/1e6:.1f} ===", flush=True)

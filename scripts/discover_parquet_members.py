"""Walk TAR member headers of the pinned ListenBrainz Spark Parquet dump -> all_parquet_members.json."""
import argparse
import json
from pathlib import Path
import sys
import time

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "runtime"))
from lb_etl import dump
from lb_etl.io import Budget, GIB, Http


def main():
    ap = argparse.ArgumentParser(description="Discover all Parquet member byte offsets inside the pinned Spark TAR dump.")
    ap.add_argument("--source-json", default=str(REPO_ROOT / "configs" / "pinned_parquet_source.json"))
    ap.add_argument("--out-file", default="all_parquet_members.json")
    ap.add_argument("--work-dir", default="/content/lb_discover")
    args = ap.parse_args()

    t0 = time.time()
    pinned = json.loads(Path(args.source_json).read_text(encoding="utf-8"))
    work = Path(args.work_dir)
    work.mkdir(parents=True, exist_ok=True)
    http = Http(work / "http", Budget(work, 4 * GIB, 1 * GIB))
    try:
        offset = 0
        members = []
        while True:
            m = dump.next_member(http, pinned, offset)
            if m is None:
                break
            members.append(m)
            offset = m["next_offset"]
            if len(members) % 200 == 0:
                print(f"[DISCOVER] Walked {len(members)} TAR headers ({offset / 1e9:.1f} GB) in {time.time() - t0:.1f}s", flush=True)
    finally:
        http.session.close()

    pq_count = sum(1 for m in members if m.get("regular") and m.get("name", "").endswith(".parquet"))
    out_p = Path(args.out_file)
    out_p.parent.mkdir(parents=True, exist_ok=True)
    out_p.write_text(json.dumps(members, indent=2), encoding="utf-8")
    print(f"Saved {len(members)} TAR members ({pq_count} Parquet files) to {out_p} in {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()

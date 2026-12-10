"""Download, SHA256-verify, and index the official MusicBrainz artist.tar.xz dump into SQLite."""
import argparse
from pathlib import Path
import sys
import time

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "runtime"))
from lb_etl.io import Budget, GIB, Http
import mb_artist_dump


def main():
    ap = argparse.ArgumentParser(description="Build offline MusicBrainz artist SQLite index (mb-artist-dump.sqlite3).")
    ap.add_argument("--out-dir", default="/content/mb_dumps", help="Directory to store mb-artist-dump.sqlite3")
    ap.add_argument("--work-dir", default="/content/mb_work", help="Temporary working directory")
    args = ap.parse_args()

    t0 = time.time()
    out_dir = Path(args.out_dir)
    work_dir = Path(args.work_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    work_dir.mkdir(parents=True, exist_ok=True)

    http = Http(work_dir / "http", Budget(work_dir, 16 * GIB, 2 * GIB))
    try:
        db_path = out_dir / "mb-artist-dump.sqlite3"
        src = mb_artist_dump.ensure_artist_dump(http, db_path, work_dir)
        print(f"Artist dump ready at {db_path} ({db_path.stat().st_size / 1e6:.1f} MB) in {time.time() - t0:.1f}s")
        print(f"Source version: {src.get('dump_version')} | url: {src.get('url')}")
    finally:
        http.session.close()


if __name__ == "__main__":
    main()

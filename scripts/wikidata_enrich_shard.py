"""26-shard parallel batched Wikidata artist enricher (50 QID/req, strict P434 == artist_mbid check)."""
import argparse
import json
from pathlib import Path
import sys
import time

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "runtime"))
sys.path.insert(0, "/content/fd/runtime")
from lb_etl.io import Budget, GIB, Http
from lb_etl import quality_spec as spec
import rich_gates
import wikidata_batch


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--todo-file", required=True)
    ap.add_argument("--shard-idx", type=int, required=True)
    ap.add_argument("--shard-total", type=int, required=True)
    ap.add_argument("--out-file", required=True)
    args = ap.parse_args()

    t0 = time.time()
    all_items = json.loads(Path(args.todo_file).read_text(encoding="utf-8"))
    my_items = [x for i, x in enumerate(all_items) if i % args.shard_total == args.shard_idx]

    work = Path("/content/wd_work")
    work.mkdir(parents=True, exist_ok=True)
    http = Http(work / "http", Budget(work, 4 * GIB, 1 * GIB))
    contract = rich_gates.contract(min_tracks=20)

    entries = [(x["record"], x["qids"]) for x in my_items]
    try:
        stats = wikidata_batch.enrich_artists_batch(http, entries, cache_path=work / "wd_cache.sqlite3")
    finally:
        http.session.close()

    results = {}
    complete_cnt = 0
    for x in my_items:
        aid = x["artist_mbid"]
        rec = x["record"]
        miss = spec.artist_missing(rec, contract)
        rec["missing_fields"] = miss
        rec["metadata_complete"] = not miss
        if not miss:
            complete_cnt += 1
        results[aid] = rec

    out_p = Path(args.out_file)
    out_p.parent.mkdir(parents=True, exist_ok=True)
    out_p.write_text(json.dumps({
        "shard_idx": args.shard_idx,
        "input_artists": len(my_items),
        "complete_after_wd": complete_cnt,
        "wall_sec": round(time.time() - t0, 2),
        "stats": stats,
        "artists": results,
    }, ensure_ascii=False), encoding="utf-8")
    print(f"=== WD_SHARD_{args.shard_idx:02d}_DONE === in={len(my_items)} complete={complete_cnt} wall={time.time()-t0:.1f}s stats={stats}", flush=True)


if __name__ == "__main__":
    main()

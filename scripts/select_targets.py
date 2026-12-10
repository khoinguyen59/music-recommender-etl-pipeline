"""Pre-filter and rank candidate users using valid UUID recording_msid feedback counts + Spark listen span index."""
import argparse
import json
from pathlib import Path
import sqlite3


def compute_valid_msid_map(feedback_db: Path) -> dict[str, tuple[int, int]]:
    db = sqlite3.connect(str(feedback_db))
    stats: dict[str, list[int]] = {}
    for ucf, sc, cnt in db.execute(
        """
        SELECT user_cf, score, COUNT(*)
        FROM feedback
        WHERE recording_msid IS NOT NULL
          AND recording_msid != 'None'
          AND length(recording_msid) = 36
        GROUP BY user_cf, score
        """
    ):
        cur = stats.setdefault(ucf, [0, 0])
        if sc == 1:
            cur[0] = cnt
        elif sc == -1:
            cur[1] = cnt
    db.close()
    return {k: (v[0], v[1]) for k, v in stats.items()}


def main():
    ap = argparse.ArgumentParser(description="Select balanced high-yield candidate batches pre-filtered by valid recording_msid.")
    ap.add_argument("--source-index-db", required=True, help="SQLite DB with user_totals(numeric_id, first_at, last_at, rows)")
    ap.add_argument("--control-db", required=True, help="SQLite DB with users(name, numeric_id) and expanded_queue(name, seed)")
    ap.add_argument("--feedback-db", required=True, help="Indexed ListenBrainz feedback SQLite (lb_feedback_full.sqlite3)")
    ap.add_argument("--pinned-source", required=True, help="Path to configs/pinned_parquet_source.json")
    ap.add_argument("--out-dir", required=True, help="Output directory for batch target JSON files")
    ap.add_argument("--batch-size", type=int, default=3000)
    ap.add_argument("--num-batches", type=int, default=2)
    ap.add_argument("--min-valid-loves", type=int, default=3)
    ap.add_argument("--min-raw-listens", type=int, default=1500)
    ap.add_argument("--exclude-targets", action="append", default=[], help="Previous target JSON files to exclude (0 overlap)")
    args = ap.parse_args()

    msid_map = compute_valid_msid_map(Path(args.feedback_db))
    excluded: set[int] = set()
    for p in args.exclude_targets:
        doc = json.loads(Path(p).read_text(encoding="utf-8"))
        for u in doc.get("users", []):
            excluded.add(int(u["numeric_id"]))

    mdb = sqlite3.connect(args.source_index_db)
    user_agg = {u: (fa, la, r) for u, fa, la, r in mdb.execute("SELECT numeric_id, first_at, last_at, rows FROM user_totals")}
    mdb.close()

    ctrl = sqlite3.connect(args.control_db)
    pool = []
    for name, uid, seed_txt in ctrl.execute(
        """
        SELECT u.name, u.numeric_id, q.seed
        FROM users u JOIN expanded_queue q ON q.name = u.name
        WHERE u.numeric_id IS NOT NULL
        """
    ):
        if uid in excluded or uid not in user_agg:
            continue
        fa, la, rows = user_agg[uid]
        span_days = (la - fa) / 86400.0
        if span_days <= 60.0 or rows < args.min_raw_listens:
            continue
        vl, vh = msid_map.get(name.casefold(), (0, 0))
        if vl < 1:
            continue
        seed = json.loads(seed_txt or "{}")
        pool.append(
            {
                "user_id": name,
                "numeric_id": uid,
                "raw_rows": rows,
                "first_at": fa,
                "last_at": la,
                "span_days": round(span_days, 1),
                "historical_loves": int(seed.get("historical_loves") or vl),
                "historical_hates": int(seed.get("historical_hates") or vh),
                "valid_msid_loves": vl,
                "valid_msid_hates": vh,
                "has_hate": vh > 0,
            }
        )
    ctrl.close()

    def rank_key(c):
        huge = c["raw_rows"] > 180_000
        low_loves = c["valid_msid_loves"] < args.min_valid_loves
        tier = 0 if c["raw_rows"] >= 20000 else (1 if c["raw_rows"] >= 10000 else (2 if c["raw_rows"] >= 5000 else 3))
        within = c["raw_rows"] if c["raw_rows"] >= 20000 else -c["raw_rows"]
        return (huge, low_loves, not c["has_hate"], tier, within, -c["valid_msid_loves"], c["numeric_id"])

    pool.sort(key=rank_key)
    total_need = args.batch_size * args.num_batches
    selected = pool[:total_need]
    pinned_src = json.loads(Path(args.pinned_source).read_text(encoding="utf-8"))
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    for b_idx in range(args.num_batches):
        arr = selected[b_idx :: args.num_batches]
        tag = f"batch_{b_idx + 1}"
        out_p = out_dir / f"targets_{tag}.json"
        payload = {
            "batch": tag.upper(),
            "source": pinned_src,
            "selected_count": len(arr),
            "selected_with_hate": sum(1 for c in arr if c["has_hate"]),
            "selected_raw_ge_10k": sum(1 for c in arr if c["raw_rows"] >= 10000),
            "total_raw_listens_selected": sum(c["raw_rows"] for c in arr),
            "uid_to_name": {str(c["numeric_id"]): c["user_id"] for c in arr},
            "users": arr,
        }
        out_p.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"Saved {out_p} ({len(arr)} users, hate={payload['selected_with_hate']}, >=10k={payload['selected_raw_ge_10k']})")


if __name__ == "__main__":
    main()

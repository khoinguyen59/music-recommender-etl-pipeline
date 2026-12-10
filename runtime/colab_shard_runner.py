"""Disjoint multi-machine Colab shard runner with full phase-by-phase telemetry.

Runs the exact official expanded_direct / direct_rich_metadata / rich_gates /
quality_export pipeline on a disjoint list of candidate usernames, producing
immutable, qe.verify()-verified user-<uid>.quality.bin archives plus exact
per-stage wall-clock timing & API/cache/error telemetry for 1000/4000-user planning.
"""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import time
from urllib.parse import quote

import requests

from runtime_paths import collection_home, limits

BASE = collection_home()
import direct_rich_probe as old
import direct_rich_metadata
import expanded_direct as ed
import expanded_history as history
import rich_gates
from bounded_rich_history import IncompleteObservation
from lb_etl import bulk, metadata, quality_export as qe
from lb_etl.io import Budget, GIB, MIB, UnexpectedResponse, atomic_json, utcnow
from lb_etl.profiles import LB, collect_feedback, interaction_basics
from lb_etl.shards import Catalog, digest
from lb_etl.state import State


def process_one_instrumented(cat, http, row, tick, *, http_events):
    """Run one candidate through the exact strict pipeline with granular timings."""
    name = row["name"]
    seed = json.loads(row["seed"])
    uid_row = cat.db.execute("SELECT numeric_id FROM users WHERE name=?", (name,)).fetchone()
    uid = uid_row[0] if uid_row else None

    rec = {
        "user_name": name,
        "priority": row["priority"],
        "started_utc": utcnow(),
        "outcome": None,
        "qualified": False,
        "error": None,
        "timings_s": {},
        "http_before": dict(http.metrics()),
        "http_errors_429_5xx": 0,
    }
    err_start_idx = len(http_events)
    t_all = time.monotonic()

    try:
        # 1. Identity
        t0 = time.monotonic()
        data = {"user_id": name, "sources": [], "demographics_requested": False}
        identity = seed.get("identity")
        _, actual = interaction_basics(
            http, name, data, ed.PLAN["policy"], **({"identity": identity} if identity else {})
        )
        if uid is not None and actual != uid:
            raise ValueError("Numeric identity changed; no cross-account join")
        uid = actual
        rec["numeric_id"] = uid
        rec["identity_source"] = "dump_seed" if identity else "api_stats"
        rec["timings_s"]["identity"] = round(time.monotonic() - t0, 3)

        # Already archived check
        relative = f"quality-completed/user-{uid}.quality.bin"
        if (cat.root / relative).exists():
            rec["outcome"] = "already_archived"
            rec["timings_s"]["total"] = round(time.monotonic() - t_all, 3)
            return rec

        with cat.transaction():
            cat.db.execute("UPDATE users SET numeric_id=? WHERE name=?", (uid, name))
            cat.set("active_direct_rich_user", name)
            cat.db.execute("UPDATE expanded_queue SET status='processing' WHERE name=?", (name,))

        folder = cat.root / "quality-workers" / f"user-{uid}"
        _, reserve = limits()
        with closing(State(folder, Budget(folder, 4 * GIB, reserve), 3 * GIB)) as state:
            original = state.progress

            def progress(*args, **kw):
                original(*args, **kw)
                tick(phase=state.view.get("phase"), user=name)

            state.progress = progress
            with state.transaction():
                if state.get("plan") is None:
                    state.set("plan", ed.PLAN)
                if state.get("quality_derivation_policy") is None:
                    state.set("quality_derivation_policy", ed.CONTRACT)
                state.db.execute(
                    "INSERT OR IGNORE INTO users VALUES (?,1,?,?,?)",
                    (name, "eligible", uid, json.dumps(data)),
                )

            # 2. Live listen count pre-check
            if not state.get("scan_done"):
                t1 = time.monotonic()
                count_url = f"{LB}/user/{quote(name, safe='')}/listen-count"
                http.invalidate_cached(count_url)
                count_payload, _ = http.cached(count_url, max_bytes=100000)
                count = count_payload.get("payload", {}).get("count") if isinstance(count_payload, dict) else None
                rec["timings_s"]["listen_count"] = round(time.monotonic() - t1, 3)
                rec["observed_live_count"] = count
                if type(count) is not int or count < 0:
                    raise ValueError("Invalid listen count")
                with state.transaction():
                    state.set("expanded_observed_live_count", count)

                if count < 1000:
                    ed.update(cat, name, "source_activity_shortfall", f"live_count={count}<1000")
                    rec["outcome"] = "skipped_under_1000"
                    rec["timings_s"]["total"] = round(time.monotonic() - t_all, 3)
                    return rec
                if count > 9000:
                    ed.update(cat, name, "awaiting_source_index", f"live_count={count}>9000")
                    rec["outcome"] = "skipped_over_9000_needs_dump"
                    rec["timings_s"]["total"] = round(time.monotonic() - t_all, 3)
                    return rec

                # 3. Bounded history import (1000..9000 listens, <=10 pages)
                t2 = time.monotonic()
                tick(phase="bounded_api_history", user=name)
                try:
                    history.bounded_import(
                        state, http, name, uid, count, lambda: tick(phase="bounded_api_history", user=name)
                    )
                except IncompleteObservation as error:
                    rec["timings_s"]["history"] = round(time.monotonic() - t2, 3)
                    with state.transaction():
                        state.set("expanded_force_source", True)
                    ed.update(cat, name, "awaiting_source_index", str(error))
                    rec["outcome"] = "incomplete_observation"
                    rec["error"] = str(error)
                    rec["timings_s"]["total"] = round(time.monotonic() - t_all, 3)
                    return rec
                rec["timings_s"]["history"] = round(time.monotonic() - t2, 3)
                ev = state.get("quality_history_evidence") or {}
                rec["history_pages"] = ev.get("pages")
                rec["history_span_days"] = round(ev.get("span_days", 0.0), 2)
                rec["raw_listens"] = state.db.execute("SELECT COUNT(*) FROM listens").fetchone()[0]

            # 4. Feedback collection
            t3 = time.monotonic()
            stored = state.db.execute("SELECT data FROM users WHERE name=?", (name,)).fetchone()
            data = {**json.loads(stored[0]), **data}
            tick(phase="feedback", user=name)
            collect_feedback(state, http, name, uid, data)
            with state.transaction():
                state.db.execute("UPDATE users SET data=? WHERE name=?", (json.dumps(data, ensure_ascii=False), name))
                state.db.execute(
                    "INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM listens WHERE recording_mbid IS NOT NULL"
                )
                state.db.execute(
                    "INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM feedback WHERE recording_mbid IS NOT NULL"
                )
            rec["timings_s"]["feedback"] = round(time.monotonic() - t3, 3)
            rec["raw_feedback_rows"] = state.db.execute("SELECT COUNT(*) FROM feedback").fetchone()[0]

            # 5. Mapping
            t4 = time.monotonic()
            tick(phase="mapping", user=name)
            metadata.resolve_local_msids(state)
            bulk.fill_feedback_mapping_gaps(state, http)
            rec["timings_s"]["mapping"] = round(time.monotonic() - t4, 3)

            # 6. Metadata enrichment (Catalog + LB 50-MBID cache + MB Artist Dump + Wikidata 50-QID batch)
            t5 = time.monotonic()
            meta_tel = {}
            tick(phase="metadata", user=name)
            direct_rich_metadata.enrich(
                state, http, cat, lambda: tick(phase="metadata", user=name), telemetry=meta_tel
            )
            rec["timings_s"]["metadata_total"] = round(time.monotonic() - t5, 3)
            rec["metadata_telemetry"] = meta_tel

            # 7. Feedback MSID normalization + Strict export + Archive + SHA256 Verify
            t6 = time.monotonic()
            rich_gates.normalize_feedback_msids(state)
            tick(phase="export", user=name)
            path, result = qe.archive(
                state,
                cat,
                {"numeric_id": uid, "name": name},
                state.get("quality_derivation_policy"),
                lambda **kw: tick(phase="export", user=name),
            )
            old.register_archive(cat, name, uid, path, result)
            ed.update(cat, name, "accepted" if result["qualified"] else "metadata_shortfall", delay=86400)
            rec["timings_s"]["export_verify"] = round(time.monotonic() - t6, 3)

            rec["qualified"] = bool(result["qualified"])
            rec["outcome"] = "accepted" if result["qualified"] else "metadata_shortfall"
            rec["rich_user_metrics"] = result.get("rich_user_metrics")
            rec["rich_user_assessment"] = result.get("rich_user_assessment")
            rec["archive_file"] = path.name
            rec["archive_bytes"] = path.stat().st_size
            rec["archive_sha256"] = digest(path)

        # Clean temporary worker folder after verified immutable archive exists
        if folder.resolve().parent == (cat.root / "quality-workers").resolve() and folder.name == f"user-{uid}":
            shutil.rmtree(folder, ignore_errors=True)

    except UnexpectedResponse as err:
        ed.update(cat, name, "retry", str(err), delay=300)
        rec["outcome"] = "retry_unexpected_response"
        rec["error"] = str(err)
    except requests.HTTPError as err:
        status = err.response.status_code if err.response is not None else None
        if status in (404, 410):
            ed.update(cat, name, "source_unavailable", str(err))
            rec["outcome"] = "source_unavailable"
        else:
            ed.update(cat, name, "retry", str(err), delay=300)
            rec["outcome"] = f"http_error_{status}"
        rec["error"] = str(err)
    except requests.RequestException as err:
        ed.update(cat, name, "retry", str(err), delay=300)
        rec["outcome"] = "request_exception"
        rec["error"] = str(err)
    except ValueError as err:
        ed.update(cat, name, "needs_review", str(err), delay=3600)
        rec["outcome"] = "needs_review"
        rec["error"] = str(err)
    finally:
        after = dict(http.metrics())
        rec["http_delta"] = {
            k: after.get(k, 0) - rec["http_before"].get(k, 0) for k in after
        }
        del rec["http_before"]
        rec["http_errors_429_5xx"] = len(http_events) - err_start_idx
        rec["http_error_details"] = http_events[err_start_idx:]
        rec["timings_s"]["total"] = round(time.monotonic() - t_all, 3)
        rec["finished_utc"] = utcnow()
    return rec


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--candidates-file", required=True)
    parser.add_argument("--target-accepted", type=int, default=3)
    parser.add_argument("--max-attempts", type=int, default=60)
    parser.add_argument("--max-minutes", type=float, default=25.0)
    args = parser.parse_args()

    cap, reserve = limits()
    out = BASE / "direct-rich"
    root = out / "workspace"
    out.mkdir(parents=True, exist_ok=True)
    budget = Budget(BASE, cap, reserve)
    candidates = json.loads(Path(args.candidates_file).read_text(encoding="utf-8"))

    telemetry_path = out / f"telemetry_{args.worker_id}.jsonl"
    summary_path = out / f"summary_{args.worker_id}.json"

    http_events = []
    t_run_start = time.monotonic()
    deadline = t_run_start + args.max_minutes * 60.0

    def tick(**kw):
        if kw.get("http_status") in (429, 500, 502, 503, 504):
            http_events.append(
                {
                    "at_utc": utcnow(),
                    "host": kw.get("http_host"),
                    "status": kw.get("http_status"),
                    "retry_after_s": kw.get("retry_after_seconds"),
                }
            )
        budget.check(32 * MIB)

    qe.publish = ed.publish
    accepted = []
    records = []

    with closing(Catalog(root, max_bytes=cap, min_free=reserve, max_control_bytes=GIB)) as cat:
        ed.initialize(cat)
        http = ed.CollectionHttp(cat, lambda **kw: tick(**kw))
        try:
            for idx, cname in enumerate(candidates[: args.max_attempts], 1):
                if len(accepted) >= args.target_accepted:
                    break
                if time.monotonic() >= deadline:
                    print(f"[{args.worker_id}] time budget reached ({args.max_minutes}m)", flush=True)
                    break
                row = cat.db.execute("SELECT * FROM expanded_queue WHERE name=?", (cname,)).fetchone()
                if row is None or row["status"] == "accepted":
                    continue
                with cat.transaction():
                    cat.db.execute("UPDATE expanded_queue SET attempts=attempts+1 WHERE name=?", (cname,))
                rec = process_one_instrumented(cat, http, row, tick, http_events=http_events)
                records.append(rec)
                with telemetry_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

                m = rec.get("rich_user_metrics") or {}
                mt = rec.get("metadata_telemetry") or {}
                print(
                    f"[{args.worker_id}] #{idx} {cname} -> {rec['outcome']} | "
                    f"t={rec['timings_s']['total']}s (cnt={rec['timings_s'].get('listen_count',0)}s "
                    f"hist={rec['timings_s'].get('history',0)}s fb={rec['timings_s'].get('feedback',0)}s "
                    f"meta={rec['timings_s'].get('metadata_total',0)}s exp={rec['timings_s'].get('export_verify',0)}s) | "
                    f"req={rec['http_delta'].get('http_requests_this_process',0)} err429_5xx={rec['http_errors_429_5xx']} | "
                    f"dump_hit={mt.get('artist_dump_hits',0)}/{mt.get('artist_dump_hits',0)+mt.get('artist_dump_misses',0)} "
                    f"wd_batches={mt.get('wd_artist_api_batches',0)}+{mt.get('wd_genre_api_batches',0)} | "
                    f"clean={m.get('clean_listens',0)} recs={m.get('distinct_recordings',0)} loves={m.get('verified_loves',0)} hates={m.get('verified_hates',0)}",
                    flush=True,
                )
                if rec["qualified"]:
                    accepted.append(rec)
        finally:
            http.session.close()

    total_wall = round(time.monotonic() - t_run_start, 2)
    summary = {
        "worker_id": args.worker_id,
        "finished_utc": utcnow(),
        "total_wall_s": total_wall,
        "attempted": len(records),
        "accepted_count": len(accepted),
        "outcomes": {
            k: sum(1 for r in records if r["outcome"] == k)
            for k in sorted({r["outcome"] for r in records})
        },
        "total_429_5xx_events": len(http_events),
        "http_events": http_events,
        "accepted_users": [
            {
                "user_id": r["user_name"],
                "numeric_id": r["numeric_id"],
                "archive_file": r["archive_file"],
                "archive_bytes": r["archive_bytes"],
                "archive_sha256": r["archive_sha256"],
                "timings_s": r["timings_s"],
                "metadata_telemetry": r.get("metadata_telemetry"),
                "http_delta": r["http_delta"],
                "metrics": r["rich_user_metrics"],
            }
            for r in accepted
        ],
    }
    atomic_json(summary_path, summary)
    print(
        f"[{args.worker_id}] DONE wall={total_wall}s attempted={len(records)} accepted={len(accepted)} 429_5xx={len(http_events)}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

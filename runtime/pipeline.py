"""Run/resume the public ListenBrainz snapshot ETL, inspect progress, or verify output."""

import argparse
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import sys
import time
import sqlite3

import requests
from urllib3.exceptions import HTTPError as UrllibError
import pyarrow.parquet as pq

from lb_etl import __version__
from lb_etl.dump import RangeFile, latest, next_member, pin
from lb_etl.export import check_manifest, publish
from lb_etl.io import Budget, CapacityError, GIB, Http, SourceChanged, atomic_json, utcnow, writer_lock
from lb_etl.metadata import enrich
from lb_etl.profiles import prepare_profiles, seed_users
from lb_etl.scan import BATCH_SIZE, EXPECTED_COLUMNS, scan
from lb_etl.state import State
from lb_etl import policy


ROOT = Path(__file__).resolve().parent
LOG = logging.getLogger("listenbrainz.etl")


def ensure_plan(state, http, args):
    plan = state.get("plan")
    if plan:
        if plan.get("pipeline_version") not in ('2.0.0','2.1.0','2.2.0','2.3.0','2.4.0','2.4.1','2.5.0','2.6.0','2.7.0','2.8.0', __version__) or plan.get("batch_size") != BATCH_SIZE:
            raise ValueError("State belongs to a different pipeline version/batch policy; use a new state directory")
        for flag, key in (("listens_url", "listens"), ("feedback_url", "feedback")):
            if getattr(args, flag, None) and getattr(args, flag) != plan["sources"][key]["url"]:
                raise SourceChanged("Cannot change sources in an existing state directory")
        policy.requested(args, policy.current(state))
        return plan
    contract = policy.requested(args)
    if getattr(args, "listens_url", None) and getattr(args, "feedback_url", None):
        sources = {"listens": pin(http, args.listens_url), "feedback": pin(http, args.feedback_url)}
    elif getattr(args, "listens_url", None) or getattr(args, "feedback_url", None):
        raise ValueError("Both --listens-url and --feedback-url are required for manual source selection")
    else:
        sources = latest(http)
    plan = {"pipeline_version": __version__, "created_at_utc": utcnow(), "batch_size": BATCH_SIZE,
            "sources": sources, "release_checks": getattr(args, "release_checks", 10),
            "wikidata": (not args.no_wikidata if getattr(args, 'no_wikidata', None) is not None
                         else contract['mode'] == 'demographic' and not contract.get('include_hates')),
            "scope": ('One pinned full listens snapshot of feedback-seeded accounts; no demographic profile requests'
                      if contract['mode'] == 'interactions' else
                      "One pinned public full listens snapshot; separately timestamped public feedback/profile observations"),
            "policy": contract,
            "strict_rules": {"retained_listens_gt": contract['min_listens_exclusive'],
                             'listen_threshold_scope': contract.get('listen_threshold_scope','user'),
                             'selection_rule':contract.get('selection_rule','listen-threshold'),
                             "retained_activity_days_gt": contract['min_activity_days_exclusive'],
                             "distinct_retained_loves_gte": contract['min_distinct_loves_inclusive'],
                             "public_age_gender_country_required": contract['mode'] == 'demographic'}}
    with state.transaction():
        state.set("plan", plan)
    atomic_json(state.root / "source-plan.json", plan, state.budget)
    state.snapshot("initialized", status="ready")
    return plan


def verify_pin(http, source):
    current = pin(http, source["url"])
    if any(current.get(key) != source.get(key) for key in ("bytes", "etag", "last_modified")):
        raise SourceChanged("Pinned archive changed. Existing state is retained; select the new snapshot in a new state directory.")


def probe(state, http, plan):
    source = plan["sources"]["listens"]
    offset = 0
    for _ in range(30):
        member = next_member(http, source, offset)
        if member is None:
            break
        if member["regular"] and member["name"].endswith(".parquet"):
            with RangeFile(http, source, member["data_offset"], member["size"]) as remote:
                file = pq.ParquetFile(remote, pre_buffer=False)
                if set(file.schema_arrow.names) != EXPECTED_COLUMNS:
                    raise ValueError("Unsupported real Spark schema")
                rows = next(file.iter_batches(batch_size=2, row_groups=[0], use_threads=False)).to_pylist()
                result = {"checked_at_utc": utcnow(), "source": source, "member": member,
                          "schema": str(file.schema_arrow), "row_groups": file.metadata.num_row_groups,
                          "rows_in_member": file.metadata.num_rows, "sample_rows": rows,
                          "network_bytes_this_command": http.network_bytes, "whole_archive_downloaded": False,
                          "scope": "Read-only schema/range probe; no full-scan or user-eligibility claim"}
                # Arrow timestamp samples require a JSON representation preserving source time.
                result = json.loads(json.dumps(result, default=str))
                atomic_json(state.root / "probe-results.json", result, state.budget)
                print(json.dumps(result, ensure_ascii=False, indent=2))
                return
        offset = member["next_offset"]
    raise ValueError("No Parquet member found in bounded probe")


def run(state, http, plan, args):
    if not state.get("scan_done"):
        verify_pin(http, plan["sources"]["listens"])
    if not seed_users(state, http, plan["sources"]["feedback"], args.max_feedback_mib, args.max_seed_lines):
        return
    if not prepare_profiles(state, http, args.max_profiles):
        return
    if not scan(state, http, plan["sources"]["listens"], args.max_batches, args.max_members, args.max_row_group_mib):
        return
    if not enrich(state, http, args.max_metadata_items, plan["release_checks"], plan["wikidata"]):
        return
    result = publish(state)
    LOG.info("Completed pinned snapshot: %s qualified users; output %s", result["users_qualified"], state.get("published_manifest"))


def show_status(args):
    path = args.state / "progress.json"
    while True:
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
            if not args.watch:
                print(json.dumps(value, ensure_ascii=False, indent=2))
                return 0
            at = datetime.fromisoformat(value["updated_at_utc"]).astimezone(timezone(timedelta(hours=7)))
            age = (datetime.now(timezone.utc) - datetime.fromisoformat(value["updated_at_utc"])).total_seconds()
            print(f"{at:%d/%m %H:%M:%S} VN | {value.get('status','?')} | phase={value.get('phase','?')} | "
                  f"scan={value.get('scan_percent',0):.2f}% | profiles={value.get('users_checked',0)}/{value.get('users_discovered',0)} | "
                  f"eligible={value.get('users_profile_eligible',0)} | listens={value.get('listens_stored',0)} | "
                  f"recordings={value.get('recordings_checked',0)}/{value.get('recordings_total',0)} | "
                  f"artists={value.get('artists_checked',0)}/{value.get('artists_total',0)} | "
                  f"qualified={value.get('users_qualified','pending')} | updated {age:.0f}s ago", flush=True)
            if value.get("last_error"):
                print("ERROR:", value["last_error"], flush=True)
            if value.get("wait_reason"):
                print("WAIT:", value["wait_reason"], value.get("wait_seconds"), "seconds requested by server", flush=True)
            if value.get("status") in ("complete", "failed", "stopped_capacity", "interrupted", "bounded_stop"):
                return 0
        except (OSError, ValueError, KeyError) as error:
            print("Progress not available yet:", str(error), flush=True)
            if not args.watch:
                return 1
        time.sleep(args.interval)


def failure(error, state=None):
    if isinstance(error, KeyboardInterrupt):
        status, code = "interrupted", 130
    elif isinstance(error, CapacityError) or (isinstance(error, sqlite3.OperationalError) and "full" in str(error).casefold()):
        status, code = "stopped_capacity", 4
    elif isinstance(error, (requests.RequestException, UrllibError)):
        status, code = "failed", 2
        http_status = getattr(getattr(error, "response", None), "status_code", None)
        if http_status is not None and http_status not in (429, 500, 502, 503, 504):
            code = 3
    else:
        status, code = "failed", 3
    LOG.error("%s: %s. Committed state is preserved. Exit=%s", type(error).__name__, error, code)
    if state:
        try:
            state.progress(force=True, status=status, last_error=f"{type(error).__name__}: {error}",
                           retry_after_seconds=getattr(error,'retry_after_seconds',None),
                           response_diagnostic=getattr(error,'diagnostic',None))
        except (OSError, CapacityError):
            pass
    return code


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    commands = {name: sub.add_parser(name) for name in ("init", "run", "probe", "status", "check", "export")}
    for name, command in commands.items():
        command.add_argument("--state", type=Path)
        if name not in ("status", "check"):
            command.add_argument("--max-state-gib", type=float, default=4)
            command.add_argument("--min-free-gib", type=float, default=5)
            command.add_argument("--max-db-gib", type=float, default=2)
    for name in ("init", "run", "probe"):
        commands[name].add_argument("--listens-url")
        commands[name].add_argument("--feedback-url")
    for name in ('init', 'run', 'probe', 'export'):
        command = commands[name]
        command.add_argument('--mode', choices=policy.MODES, help='Omit to resume the existing policy; new default is legacy demographic')
        command.add_argument('--include-hates', action='store_true', default=None, help='New v4 state: collect explicit score=1 and score=-1, with the same OR rules in both modes')
        command.add_argument('--metadata-policy', choices=('available', 'complete'))
        command.add_argument('--release-validation', choices=('recording', 'tracklist'))
        command.add_argument('--min-listens', type=int, help='Retained count per user-recording (new interactions default), or per user for legacy scope; exclusive, default 500')
        command.add_argument('--listen-scope', choices=('user','user-recording'), help='Fresh interactions default: user-recording; existing plans keep their original scope')
        command.add_argument('--selection-rule',choices=('love-or-frequent','listen-threshold'),help='New interactions default: keep score=1 OR clean user-recording count >500; old checkpoints retain their rule')
        command.add_argument('--min-span-days', type=float, help='Activity value must be strictly greater than this value (default 60)')
        command.add_argument('--min-loves', type=int, help='Legacy minimum distinct loves; OR policy requires 0 and has no user love-count gate')
        command.add_argument('--activity-metric', choices=('span', 'active-days'))
    commands["init"].add_argument("--release-checks", type=int, default=10)
    wd = commands['init'].add_mutually_exclusive_group()
    wd.add_argument('--no-wikidata', action='store_true', default=None)
    wd.add_argument('--wikidata', dest='no_wikidata', action='store_false')
    commands["run"].add_argument("--max-feedback-mib", type=int, default=256)
    commands["run"].add_argument("--max-row-group-mib", type=int, default=512)
    for flag in ("max-seed-lines", "max-profiles", "max-batches", "max-members", "max-metadata-items"):
        commands["run"].add_argument("--" + flag, type=int)
    commands["status"].add_argument("--watch", action="store_true")
    commands["status"].add_argument("--interval", type=int, default=180)
    commands["export"].add_argument("--rebuild", action="store_true")
    args = parser.parse_args(argv)
    # Explicit new mode gets an independent default; old invocations keep state/.
    if args.state is None:
        folder = 'state'
        if getattr(args, 'include_hates', None):
            folder = 'state-with-demographics-v4' if getattr(args, 'mode', None) != 'interactions' else 'state-without-demographics-v4'
        elif getattr(args,'mode',None) == 'interactions':
            folder = ('state-interactions' if getattr(args,'listen_scope',None) == 'user' else
                      'state-interactions-pairs' if getattr(args,'selection_rule',None) == 'listen-threshold' else 'state-preferences')
        args.state = ROOT / folder
    args.state = args.state.resolve()
    if any(getattr(args, key, 1) <= 0 for key in ("max_state_gib", "min_free_gib", "max_db_gib", "interval", "release_checks", "max_feedback_mib", "max_row_group_mib")):
        parser.error("Size, interval and lookup limits must be positive")
    if getattr(args, "max_db_gib", 0) >= getattr(args, "max_state_gib", 1):
        parser.error("--max-db-gib must be smaller than --max-state-gib to leave room for outputs and cache")
    for key in ("max_seed_lines", "max_profiles", "max_batches", "max_members", "max_metadata_items"):
        if getattr(args, key, None) is not None and getattr(args, key) <= 0:
            parser.error("Bounded-run limits must be positive")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
    if args.command == "status":
        try:
            return show_status(args)
        except KeyboardInterrupt:
            return 130
    if args.command == "check":
        try:
            pointer = json.loads((args.state / "LATEST.json").read_text(encoding="utf-8"))
            target = (args.state / pointer["manifest"]).resolve()
            if not target.is_relative_to(args.state / "exports"):
                raise ValueError("Export pointer leaves state exports")
            result = check_manifest(target)
            print(json.dumps({"valid": True, "manifest": str(target), "users_qualified": result["users_qualified"], "files": result["files"]}, ensure_ascii=False, indent=2))
            return 0
        except (OSError, ValueError, KeyError) as error:
            LOG.error("No valid completed export: %s", error)
            return 3
    try:
        with writer_lock(args.state):
            budget = Budget(args.state, int(args.max_state_gib * GIB), int(args.min_free_gib * GIB))
            state = State(args.state, budget, int(args.max_db_gib * GIB))
            http = Http(args.state, budget, state.progress)
            try:
                if args.command == "export":
                    policy.requested(args, policy.current(state))
                    publish(state, args.rebuild)
                else:
                    plan = ensure_plan(state, http, args)
                    if args.command == "init":
                        print(json.dumps(plan, ensure_ascii=False, indent=2))
                    elif args.command == "probe":
                        probe(state, http, plan)
                    else:
                        state.progress(force=True, status="running", last_error=None, wait_reason=None, wait_seconds=0,
                                       retry_after_seconds=None,response_diagnostic=None)
                        LOG.info("Run/resume state=%s, pinned=%s", args.state, plan["sources"]["listens"]["url"])
                        run(state, http, plan, args)
                return 0
            except BaseException as error:
                # Report while still holding the writer lock so a previous failed
                # process cannot overwrite a new run's live progress snapshot.
                return failure(error, state)
            finally:
                http.session.close()
                state.close()
    except BaseException as error:
        return failure(error)


if __name__ == "__main__":
    raise SystemExit(main())

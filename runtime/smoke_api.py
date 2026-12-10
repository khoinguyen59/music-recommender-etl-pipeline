"""Bounded live API check for an explicitly selected public account and recording."""

import argparse
import json
from pathlib import Path

from lb_etl.io import Budget, Http, MIB, atomic_json, utcnow, writer_lock
from lb_etl.metadata import artist, recording
from lb_etl.profiles import prepare_profiles, valid_id
from lb_etl.state import State
from lb_etl import policy


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--user", required=True)
    parser.add_argument("--recording-mbid", required=True)
    parser.add_argument('--mode', choices=policy.MODES, default='demographic')
    parser.add_argument("--state", type=Path)
    args = parser.parse_args()
    if args.state is None:
        args.state = Path(__file__).resolve().parent / 'test-results' / ('api-smoke-interactions' if args.mode == 'interactions' else 'api-smoke')
    mid = valid_id(args.recording_mbid)
    if not mid:
        parser.error("Invalid recording MBID")
    with writer_lock(args.state):
        budget = Budget(args.state, 128 * MIB)
        state = State(args.state, budget)
        http = Http(args.state, budget, state.progress)
        try:
            with state.transaction(8 * MIB):
                if args.mode == 'interactions' and not state.get('plan'):
                    state.set('plan', {'policy': policy.make_policy('interactions'), 'scope': 'Bounded API probe only; not a full-run checkpoint'})
                if policy.current(state)['mode'] != args.mode:
                    raise ValueError('Smoke probe directory belongs to a different mode; use a new --state')
                # A probe seed, not an assertion about the number of dump rows.
                state.db.execute("INSERT OR IGNORE INTO users(name,seed_count) VALUES (?,2)", (args.user,))
            prepare_profiles(state, http)
            user = state.db.execute("SELECT * FROM users WHERE name=?", (args.user,)).fetchone()
            track = (recording(http, state, mid, release_limit=3, release_validation='recording')
                     if args.mode == 'interactions' else recording(http, state, mid, release_limit=3))
            artists = [artist(http, aid, wikidata=args.mode == 'demographic') for aid in track.get("artist_mbids", [])]
            core = (bool(track.get('title') and track.get('artist_mbids')) and all(a.get('name') for a in artists)
                    if args.mode == 'interactions' else track.get('metadata_complete') and all(a['core_complete'] for a in artists))
            passed = user["status"] == "eligible" and core
            report = {"checked_at_utc": utcnow(), "passed": bool(passed),
                      "scope": "Real public API responses for one explicitly selected account and recording; no claim of a full dump scan",
                      'collection_mode': args.mode, 'policy': policy.current(state),
                      "profile": json.loads(user["data"]), "numeric_id": user["numeric_id"],
                      "recording": track, "artists": artists, "network_bytes_this_command": http.network_bytes,
                      'request_audit': http.audit,
                      'limits': 'Only preliminary API gates and metadata tested; >500 retained mapped listens and >60-day span not tested here'}
            atomic_json(args.state / "live-api-results.json", report, budget)
            print(json.dumps({"passed": bool(passed), "profile_status": user["status"], "numeric_id": user["numeric_id"],
                              "distinct_real_loves_with_mbid": report["profile"].get("distinct_loved_recordings_with_mbid"),
                              "recording_title": track.get("title"), "recording_complete": track.get("metadata_complete"),
                              "artist_count": len(artists), "network_bytes": http.network_bytes}, ensure_ascii=False, indent=2))
            return 0 if passed else 1
        finally:
            http.session.close()
            state.close()


if __name__ == "__main__":
    raise SystemExit(main())

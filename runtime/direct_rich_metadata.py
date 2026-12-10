"""Cache-first strict enrichment of one complete bounded account.

Upgraded order for artist metadata (100% real data + full provenance):
1. Shared strict catalog.sqlite3
2. Offline official MusicBrainz artist JSON dump (mb-artist-dump.sqlite3)
   + batched Wikidata wbgetentities (50 QIDs/req, strict P434 backlink)
3. Exact-ID MusicBrainz batch search + individual API fallback ONLY for dump misses.

Missing metadata remains in the raw database and repair inventory. An assessed
cache miss is not a claim that no MusicBrainz representation exists elsewhere.
Only the strict exporter can decide whether an event belongs in final data.
"""
from contextlib import closing
import json
import sqlite3
import time

from lb_etl import quality_spec as spec, metadata
from lb_etl.profiles import MB
from lb_etl.io import MIB, utcnow, writer_lock
import lb_cached_recordings as cache
from prefetch_lb_metadata import fetch_group
import batch_metadata
from runtime_paths import genre_vocabulary
from expand_catalog import normalized_artist, copy_metadata_cache
import mb_artist_dump
import wikidata_batch

BASE = cache.BASE


class ArtistBatches(batch_metadata.Batches):
    def prepare(self, entity, mids):
        if entity != 'artist':
            return super().prepare(entity, mids)
        missing = [mid for mid in dict.fromkeys(mids) if not self.known_lookup(entity, mid) and self.load(entity, mid) is None]
        for start in range(0, len(missing), 25):
            self.tick()
            self.fetch(entity, missing[start:start + 25])


def store_record(state, mid, value):
    store_records(state, [(mid, value)])


def store_records(state, rows):
    for mid, value in rows:
        if value.get('recording_mbid') != mid:
            raise ValueError('Recording identity conflict; reconcile redirects before joining')
    with state.transaction(16 * MIB):
        for mid, value in rows:
            state.db.execute("UPDATE recordings SET status='done',data=? WHERE mbid=?", (json.dumps(value, ensure_ascii=False), mid))
            if not spec.recording_missing(value):
                state.db.executemany('INSERT OR IGNORE INTO artists(mbid) VALUES (?)', [(a,) for a in value['artist_mbids']])
        state.bump_revision()


def cached_values(mids):
    values = {}
    attempted = set()
    with closing(sqlite3.connect(BASE / 'lb-recording-cache.sqlite3')) as db:
        for start in range(0, len(mids), 200):
            batch = mids[start:start + 200]
            marks = ','.join('?' for _ in batch)
            values.update((mid, json.loads(data)) for mid, data in db.execute('SELECT mbid,data FROM recording_cache WHERE mbid IN (' + marks + ')', batch))
            attempted.update(r[0] for r in db.execute('SELECT mbid FROM lookup_attempts WHERE mbid IN (' + marks + ')', batch))
    return values, attempted


def repair_recordings(state, http, tick, *, limit=100):
    """Bounded exact-ID lookups, durable per-recording cooldown, no invented fields."""
    state.db.execute('CREATE TABLE IF NOT EXISTS metadata_repairs(mbid TEXT PRIMARY KEY,retry_at REAL NOT NULL)')
    state.db.commit()
    now = time.time()
    checked = 0
    rows = state.db.execute('''SELECT r.mbid,r.data,COUNT(l.event_key) n FROM recordings r
        LEFT JOIN listens l ON l.recording_mbid=r.mbid
        LEFT JOIN metadata_repairs m ON m.mbid=r.mbid
        WHERE COALESCE(m.retry_at,0)<=? GROUP BY r.mbid ORDER BY n DESC,r.mbid''', (now,)).fetchall()
    for mid, text, _ in rows:
        previous = json.loads(text or '{}')
        if not spec.recording_missing(previous):
            continue
        if checked >= limit:
            break
        tick()
        params = {'fmt': 'json', 'inc': 'artist-credits+releases+genres+tags+isrcs'}
        http.invalidate_cached(MB + '/recording/' + mid, params)
        value = metadata.recording(http, state, mid, release_validation='recording')
        if value.get('recording_mbid') != mid:
            with state.transaction():
                state.set('repair_identity_review_' + mid, value)
        elif set(spec.recording_missing(value)) <= set(spec.recording_missing(previous)):
            store_record(state, mid, value)
        with state.transaction():
            state.db.execute('INSERT OR REPLACE INTO metadata_repairs VALUES (?,?)', (mid, time.time() + 7 * 86400))
        checked += 1
    return checked


def enrich(state, http, cat, tick, *, telemetry=None):
    if state.get('metadata_done'):
        return
    tinfo = {} if telemetry is None else telemetry
    with writer_lock(BASE / '.metadata-lock'), closing(sqlite3.connect(BASE / 'catalog.sqlite3', timeout=30)) as catalog:
        catalog.execute('PRAGMA foreign_keys=ON')
        copy_metadata_cache(cat)
        state.snapshot('recordings', status='running')

        # 1. Recordings from shared catalog.sqlite3
        t0 = time.monotonic()
        mids = [r[0] for r in state.db.execute("SELECT mbid FROM recordings WHERE status='pending' ORDER BY mbid")]
        tinfo['rec_total_pending'] = len(mids)
        rec_cat_hits = 0
        for start in range(0, len(mids), 50):
            tick()
            ready = []
            for mid in mids[start:start + 50]:
                row = catalog.execute('SELECT data FROM recordings WHERE mbid=?', (mid,)).fetchone()
                if row:
                    ready.append((mid, json.loads(row[0])))
                    rec_cat_hits += 1
            if ready:
                store_records(state, ready)
        tinfo['rec_catalog_hits'] = rec_cat_hits
        tinfo['t_rec_catalog_s'] = round(time.monotonic() - t0, 3)

        # 2. Recordings from local lb-recording-cache + ListenBrainz 50-MBID batch API
        t1 = time.monotonic()
        mids = [r[0] for r in state.db.execute("SELECT mbid FROM recordings WHERE status='pending' ORDER BY mbid")]
        values, attempted = cached_values(mids)
        new = [mid for mid in mids if mid not in values and mid not in attempted]
        tinfo['rec_lb_cache_hits'] = len(mids) - len(new)
        tinfo['rec_lb_api_needed'] = len(new)
        stats = {}
        t_api = time.monotonic()
        for start in range(0, len(new), 50):
            tick()
            fetch_group(http, new[start:start + 50], stats=stats, max_requests=250)
        tinfo['t_rec_lb_api_s'] = round(time.monotonic() - t_api, 3)
        tinfo['rec_lb_api_requests'] = stats.get('requests', 0)
        tinfo['rec_lb_truncated_splits'] = stats.get('truncated_pages_split', 0)

        values, _ = cached_values(mids)
        repair = []
        rec_complete_after_lb = 0
        for start in range(0, len(mids), 50):
            tick()
            ready = []
            for mid in mids[start:start + 50]:
                value = values.get(mid)
                if value is None:
                    value = {
                        'recording_mbid': mid,
                        'metadata_complete': False,
                        'lookup_scope': 'No row in the exact-ID ListenBrainz MusicBrainz cache response; individual MusicBrainz repair remains deferred',
                    }
                if spec.recording_missing(value):
                    repair.append({'recording_mbid': mid, 'missing_fields': spec.recording_missing(value)})
                else:
                    rec_complete_after_lb += 1
                ready.append((mid, value))
            store_records(state, ready)
        tinfo['rec_complete_from_lb'] = rec_complete_after_lb
        tinfo['t_rec_lb_total_s'] = round(time.monotonic() - t1, 3)

        if state.get('metadata_repair_mode'):
            repair_recordings(state, http, tick)
            incomplete = []
            for aid, text in state.db.execute("SELECT mbid,data FROM artists WHERE status='done'"):
                previous_attempt = state.db.execute('SELECT retry_at FROM metadata_repairs WHERE mbid=?', ('artist:' + aid,)).fetchone()
                if (not previous_attempt or previous_attempt[0] <= time.time()) and spec.artist_missing(json.loads(text or '{}'), state.get('quality_derivation_policy')):
                    incomplete.append(aid)
            for aid in incomplete[:100]:
                http.invalidate_cached(MB + '/artist/' + aid, {'fmt': 'json', 'inc': 'aliases+genres+tags+url-rels'})
            with state.transaction():
                state.db.executemany("UPDATE artists SET status='pending' WHERE mbid=?", [(a,) for a in incomplete[:100]])

        # 3. Artists from shared catalog.sqlite3
        state.snapshot('artists', status='running')
        t2 = time.monotonic()
        aids = [r[0] for r in state.db.execute("SELECT mbid FROM artists WHERE status='pending' ORDER BY mbid")]
        tinfo['artist_total_pending'] = len(aids)
        art_cat_hits = 0
        for start in range(0, len(aids), 50):
            tick()
            ready = []
            for aid in aids[start:start + 50]:
                row = catalog.execute('SELECT data FROM artists WHERE mbid=?', (aid,)).fetchone()
                if row:
                    value = json.loads(row[0])
                    if value.get('artist_mbid') != aid or spec.artist_missing(value, state.get('quality_derivation_policy')):
                        raise ValueError('Shared artist catalog identity or field conflict')
                    ready.append((row[0], aid))
                    art_cat_hits += 1
            if ready:
                with state.transaction():
                    state.db.executemany("UPDATE artists SET status='done',data=? WHERE mbid=?", ready)
        tinfo['artist_catalog_hits'] = art_cat_hits
        tinfo['t_artist_catalog_s'] = round(time.monotonic() - t2, 3)

        # 4. Artists from offline official MusicBrainz JSON dump + batched Wikidata (50 QID/req)
        aids = [r[0] for r in state.db.execute("SELECT mbid FROM artists WHERE status='pending' ORDER BY mbid")]
        dump_path = mb_artist_dump.default_dump_path(BASE)
        tinfo['artist_dump_available'] = dump_path is not None
        tinfo['artist_dump_hits'] = 0
        tinfo['artist_dump_misses'] = 0
        tinfo['t_artist_dump_lookup_s'] = 0.0
        tinfo['t_wikidata_batch_s'] = 0.0
        if dump_path is not None and aids:
            t_d = time.monotonic()
            with mb_artist_dump.ArtistDumpIndex(dump_path) as dump_idx:
                raw_map = dump_idx.lookup_many(aids)
                dump_entries = []
                for aid in aids:
                    raw = raw_map.get(aid)
                    if raw is not None:
                        val, qids = mb_artist_dump.normalize_dump_artist(aid, raw, dump_idx.source)
                        dump_entries.append((val, qids))
            tinfo['artist_dump_hits'] = len(dump_entries)
            tinfo['artist_dump_misses'] = len(aids) - len(dump_entries)
            tinfo['t_artist_dump_lookup_s'] = round(time.monotonic() - t_d, 3)

            if dump_entries:
                t_w = time.monotonic()
                wd_stats = wikidata_batch.enrich_artists_batch(
                    http,
                    dump_entries,
                    cache_path=BASE / 'wikidata-batch-cache.sqlite3',
                    tick=tick,
                )
                tinfo['t_wikidata_batch_s'] = round(time.monotonic() - t_w, 3)
                tinfo.update(wd_stats)

                # Commit all dump-resolved artists to worker state and promote complete ones to catalog
                state_rows = []
                cat_rows = []
                policy_contract = state.get('quality_derivation_policy')
                now_utc = utcnow()
                for val, _ in dump_entries:
                    aid = val['artist_mbid']
                    encoded = json.dumps(val, ensure_ascii=False)
                    state_rows.append((encoded, aid))
                    if not spec.artist_missing(val, policy_contract):
                        cat_rows.append((
                            aid,
                            encoded,
                            json.dumps({'source': 'musicbrainz_official_json_dump_enrichment', 'verified_at_utc': now_utc}),
                        ))
                with state.transaction(16 * MIB):
                    state.db.executemany("UPDATE artists SET status='done',data=? WHERE mbid=?", state_rows)
                    state.bump_revision()
                if cat_rows:
                    with catalog:
                        catalog.executemany('INSERT OR IGNORE INTO artists VALUES (?,?,?)', cat_rows)
                tinfo['artist_dump_complete'] = len(cat_rows)

        # 5. Fallback ONLY for artists absent from catalog AND absent from dump (e.g. redirects / brand-new)
        t3 = time.monotonic()
        aids = [r[0] for r in state.db.execute("SELECT mbid FROM artists WHERE status='pending' ORDER BY mbid")]
        tinfo['artist_api_fallback_count'] = len(aids)
        if aids:
            batches = ArtistBatches(http, BASE / 'batch-metadata', genre_vocabulary(), tick)
            batches.prepare('artist', aids)
            for aid in aids:
                tick()
                value = normalized_artist(state, http, batches, aid, catalog)
                if value.get('artist_mbid') != aid:
                    raise ValueError('Artist identity conflict')
                if state.get('metadata_repair_mode'):
                    with state.transaction():
                        state.db.execute('INSERT OR REPLACE INTO metadata_repairs VALUES (?,?)', ('artist:' + aid, time.time() + 7 * 86400))
                if not spec.artist_missing(value, state.get('quality_derivation_policy')):
                    with catalog:
                        catalog.execute('INSERT OR IGNORE INTO artists VALUES (?,?,?)', (aid, json.dumps(value, ensure_ascii=False), json.dumps({'source': 'bounded_account_enrichment', 'verified_at_utc': utcnow()})))
        tinfo['t_artist_api_fallback_s'] = round(time.monotonic() - t3, 3)

        # Promote only complete recordings whose EVERY credited artist passes.
        t4 = time.monotonic()
        promoted_recs = 0
        rec_promote_rows = []
        credit_promote_rows = []
        policy_contract = state.get('quality_derivation_policy')
        now_utc = utcnow()
        artist_pass_cache = {}
        for mid, data in state.db.execute("SELECT mbid,data FROM recordings WHERE status='done'"):
            value = json.loads(data)
            if spec.recording_missing(value):
                continue
            complete = True
            for aid in value['artist_mbids']:
                passed = artist_pass_cache.get(aid)
                if passed is None:
                    row = state.db.execute("SELECT data FROM artists WHERE mbid=? AND status='done'", (aid,)).fetchone()
                    passed = bool(row and not spec.artist_missing(json.loads(row[0]), policy_contract))
                    artist_pass_cache[aid] = passed
                if not passed:
                    complete = False
                    break
            if complete:
                rec_promote_rows.append((mid, data, json.dumps({'source': 'bounded_account_enrichment', 'verified_at_utc': now_utc})))
                for aid in set(value['artist_mbids']):
                    credit_promote_rows.append((mid, aid))
                promoted_recs += 1
        if rec_promote_rows:
            with catalog:
                catalog.executemany('INSERT OR IGNORE INTO recordings VALUES (?,?,?)', rec_promote_rows)
                catalog.executemany('INSERT OR IGNORE INTO credits VALUES (?,?)', credit_promote_rows)
        tinfo['rec_promoted_to_catalog'] = promoted_recs
        tinfo['t_catalog_promote_s'] = round(time.monotonic() - t4, 3)

        repair = [
            {'recording_mbid': mid, 'missing_fields': bad}
            for mid, data in state.db.execute("SELECT mbid,data FROM recordings WHERE status='done'")
            if (bad := spec.recording_missing(json.loads(data)))
        ]
        with state.transaction():
            state.set('direct_metadata_deferred_repair', repair)
            state.set(
                'direct_metadata_source_scope',
                'Strict catalog + exact-MBID ListenBrainz cache + official MusicBrainz artist JSON dump + batched Wikidata P434-verified lookups (+ MusicBrainz API fallback for dump misses). Recording cache misses retained for deferred repair; no exhaustive absence claim.',
            )
            state.set('metadata_done', True)
        state.snapshot('metadata', status='assessed')

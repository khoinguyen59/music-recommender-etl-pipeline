"""Enrich shared recording/artist IDs before collecting final event histories."""
from contextlib import closing
import json
from pathlib import Path
import shutil
import sqlite3
import sys
import time
from runtime_paths import collection_home,portable

BASE=collection_home()
sys.path.insert(0,str(BASE.parent/'cloud-publish'/'listenbrainz'))
sys.path.insert(0,str(BASE.parent/'sample5000-strict-api'))
import requests
from urllib3.exceptions import HTTPError as TransportError
import single_pass
import batch_metadata
import lb_cached_recordings
from lb_etl import metadata,quality_spec as spec
from lb_etl.io import Budget,GIB,MIB,atomic_json,utcnow,writer_lock,pause
from lb_etl.shards import Catalog,digest
from lb_etl.state import State


class Stop(Exception):pass


def copy_metadata_cache(cat):
    if portable():return  # The complete coordinator cache is in the verified handoff.
    old=BASE.parent/'sample5000-strict-api/workspace'
    with closing(sqlite3.connect((old/'control.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
        rows=db.execute('SELECT key,file,bytes,sha256 FROM shared_responses').fetchall()
    for key,file,size,checksum in rows:
        if cat.db.execute('SELECT 1 FROM shared_responses WHERE key=?',(key,)).fetchone():continue
        source=(old/file).resolve()
        if source.parent!=(old/'metadata-parts').resolve() or source.stat().st_size!=size or digest(source)!=checksum:raise ValueError('Source metadata cache identity mismatch')
        target=cat.root/file;target.parent.mkdir(exist_ok=True);cat.budget.check(size+MIB)
        if not target.exists():shutil.copy2(source,target)
        if digest(target)!=checksum:raise ValueError('Copied metadata cache checksum mismatch')
        with cat.transaction():cat.db.execute('INSERT INTO shared_responses VALUES (?,?,?,?)',(key,file,size,checksum))


def artist_missing(value,mid):
    missing=spec.artist_missing(value,spec.make())
    if value.get('artist_mbid')!=mid or value.get('canonical_artist_mbid',mid)!=mid:missing.append('artist_identity_mismatch')
    return missing


def normalized_record(state,http,batches,mid):
    cached=lb_cached_recordings.load(mid)
    if cached is not None:
        with state.transaction(16*MIB):state.db.execute('INSERT OR REPLACE INTO recordings VALUES (?,?,?)',(mid,'done',json.dumps(cached,ensure_ascii=False)))
        return cached
    saved=state.db.execute("SELECT data FROM recordings WHERE mbid=? AND status='done'",(mid,)).fetchone()
    if saved:return json.loads(saved[0])
    representation=batches.representation('recording',mid)
    value=None
    if representation:
        raw,source=representation
        if raw.get('artist-credit') and all(c.get('name') for c in raw['artist-credit']):
            candidate=metadata.recording(batch_metadata.OneRepresentation('recording',raw,source),state,mid,release_validation='recording')
            candidate['release_validation_method']='musicbrainz_recording_search_release_membership'
            if not spec.recording_missing(candidate):value=candidate
    if value is None:value=metadata.recording(http,state,mid,release_validation='recording')
    with state.transaction(16*MIB):state.db.execute('INSERT OR REPLACE INTO recordings VALUES (?,?,?)',(mid,'done',json.dumps(value,ensure_ascii=False)))
    return value


def normalized_artist(state,http,batches,mid,catdb):
    saved=state.db.execute("SELECT data FROM artists WHERE mbid=? AND status='done'",(mid,)).fetchone()
    if saved:return json.loads(saved[0])
    existing=catdb.execute('SELECT data FROM artists WHERE mbid=?',(mid,)).fetchone()
    value=json.loads(existing[0]) if existing else None
    representation=batches.representation('artist',mid) if value is None else None
    if representation:
        raw,source=representation
        if 'aliases' in raw and 'life-span' in raw:
            candidate=metadata.artist(batch_metadata.OneRepresentation('artist',raw,source),mid,wikidata=False)
            if not artist_missing(candidate,mid):value=candidate
    if value is None:
        value=metadata.artist(http,mid,wikidata=False)
        if artist_missing(value,mid):value=metadata.artist(http,mid,wikidata=True)
    with state.transaction(16*MIB):state.db.execute('INSERT OR REPLACE INTO artists VALUES (?,?,?)',(mid,'done',json.dumps(value,ensure_ascii=False)))
    return value


def main(*,seconds=None,max_recordings=None,cached_recordings_only=False):
    budget=Budget(BASE,3*GIB,6*GIB);last_print=0;checked=0;failures=0
    deadline=time.monotonic()+seconds if seconds is not None else None
    with writer_lock(BASE/'.metadata-lock'),closing(sqlite3.connect(BASE/'discovery.sqlite3',timeout=30)) as queue,closing(sqlite3.connect(BASE/'catalog.sqlite3',timeout=30)) as catalog:
        catalog.execute('PRAGMA foreign_keys=ON');queue.execute('PRAGMA busy_timeout=30000')
        if cached_recordings_only:
            if not (BASE/'lb-recording-cache.sqlite3').exists():raise ValueError('Prefetch real cached recording metadata first')
            queue.execute('ATTACH DATABASE ? AS lb_cache',(str(BASE/'lb-recording-cache.sqlite3'),))
        catalog.execute('CREATE TABLE IF NOT EXISTS recording_aliases(requested_mbid TEXT PRIMARY KEY,canonical_mbid TEXT NOT NULL REFERENCES recordings(mbid),evidence TEXT NOT NULL)');catalog.commit()
        cat=Catalog(BASE/'metadata-workspace',max_bytes=2*GIB,min_free=6*GIB,max_control_bytes=128*MIB)
        state=State(BASE/'metadata-state',Budget(BASE/'metadata-state',512*MIB,6*GIB),384*MIB)
        def report(status='running',**kw):
            view={'updated_at_utc':utcnow(),'status':status,'phase':'shared_metadata_catalog',
                  'complete_recordings':catalog.execute('SELECT COUNT(*) FROM recordings').fetchone()[0],
                  'complete_artists':catalog.execute('SELECT COUNT(*) FROM artists').fetchone()[0],
                  'queue_statuses':dict(queue.execute('SELECT status,COUNT(*) FROM metadata_queue GROUP BY status')),
                  'verified_final_users':0,'dataset_complete':False,**kw}
            atomic_json(BASE/'CATALOG_EXPANSION_PROGRESS.json',view,budget);print(json.dumps(view),flush=True)
        def tick(**kw):
            nonlocal last_print
            if (BASE/'STOP').exists():raise Stop('Requested pause; metadata cache and queue retained')
            if deadline is not None and time.monotonic()>=deadline:raise Stop('Bounded catalog session ended; all committed metadata retained')
            if max_recordings is not None and checked>=max_recordings:raise Stop('Bounded recording batch completed; metadata retained')
            # The full history runner owns the next MusicBrainz stage. Stop this
            # auxiliary writer before starting another wave of metadata requests.
            full=BASE/'full-run/workspace/control.sqlite3'
            if full.exists():
                with closing(sqlite3.connect(full.as_uri()+'?mode=ro',uri=True,timeout=5)) as live:
                    row=live.execute("SELECT value FROM meta WHERE key='active_quality_user'").fetchone()
                if row and json.loads(row[0]) is not None:raise Stop('Yield metadata collection to the full rich-user runner')
            budget.check(8*MIB)
            if time.monotonic()-last_print>=60:report();last_print=time.monotonic()
        http=single_pass.MetadataHttp(cat,tick);copy_metadata_cache(cat)
        batches=batch_metadata.Batches(http,BASE/'batch-metadata',BASE.parent/'sample5000-strict-api/batch-search-probe/genre-vocabulary.json',tick)
        try:
            while True:
                tick()
                query=("SELECT q.mbid FROM metadata_queue q JOIN lb_cache.recording_cache c ON c.mbid=q.mbid WHERE q.status='pending' AND c.missing='[]' ORDER BY q.users_seen DESC,q.observed_stats_listens DESC,q.mbid LIMIT 25"
                       if cached_recordings_only else "SELECT mbid FROM metadata_queue WHERE status='pending' ORDER BY users_seen DESC,observed_stats_listens DESC,mbid LIMIT 5")
                mids=[r[0] for r in queue.execute(query)]
                if not mids:
                    if cached_recordings_only:report('cached_recording_wave_completed');return 0
                    report('waiting_for_recording_ids');pause(20,tick);continue
                try:
                    batches.prepare('recording',[mid for mid in mids if lb_cached_recordings.load(mid) is None])
                    if cached_recordings_only:
                        known_artists={r[0] for r in catalog.execute('SELECT mbid FROM artists')}
                        missing_artists=set()
                        for mid in mids:
                            value=lb_cached_recordings.load(mid)
                            if value:missing_artists.update(aid for aid in value['artist_mbids'] if aid not in known_artists)
                        # One artist representation is shared by every recording
                        # in the wave, rather than fetched in a per-song loop.
                        batches.prepare('artist',sorted(missing_artists))
                    for mid in mids:
                        tick();value=normalized_record(state,http,batches,mid);bad=spec.recording_missing(value)
                        if not bad:
                            aids=value['artist_mbids']
                            missing_aids=[aid for aid in aids if not catalog.execute('SELECT 1 FROM artists WHERE mbid=?',(aid,)).fetchone()]
                            batches.prepare('artist',missing_aids)
                            artist_values={aid:normalized_artist(state,http,batches,aid,catalog) for aid in aids}
                            for aid,a in artist_values.items():bad.extend('artist:'+aid+':'+f for f in artist_missing(a,aid))
                        with catalog:
                            if not bad:
                                for aid,a in artist_values.items():catalog.execute('INSERT OR IGNORE INTO artists VALUES (?,?,?)',(aid,json.dumps(a,ensure_ascii=False),json.dumps({'source':'metadata-state/state.sqlite3','verified_at_utc':utcnow()})))
                                canonical=value['recording_mbid']
                                catalog.execute('INSERT OR IGNORE INTO recordings VALUES (?,?,?)',(canonical,json.dumps(value,ensure_ascii=False),json.dumps({'requested_mbid':mid,'verified_at_utc':utcnow(),'sources':value.get('sources',[])})))
                                if canonical!=mid:catalog.execute('INSERT OR REPLACE INTO recording_aliases VALUES (?,?,?)',(mid,canonical,json.dumps({'sources':value.get('sources',[])})))
                                for aid in set(value['artist_mbids']):catalog.execute('INSERT OR IGNORE INTO credits VALUES (?,?)',(canonical,aid))
                            else:catalog.execute('INSERT OR REPLACE INTO incomplete_recordings VALUES (?,?)',(mid,json.dumps(sorted(set(bad)))))
                        with queue:queue.execute('UPDATE metadata_queue SET status=? WHERE mbid=?',('metadata_complete' if not bad else 'checked_incomplete',mid))
                        checked+=1;failures=0
                    http.prune_cache(64*MIB)
                except (requests.RequestException,TransportError) as error:
                    status=getattr(getattr(error,'response',None),'status_code',None)
                    if status is not None and status not in (429,500,502,503,504):raise
                    failures+=1;report('source_cooldown',last_error=type(error).__name__+': '+str(error),retry_after_seconds=300)
                    if failures>=4:report('paused_source_unavailable');return 2
                    pause(300,tick)
        except Stop as error:report('paused',reason=str(error));return 0
        except Exception as error:report('stopped_error',last_error=type(error).__name__+': '+str(error));return 3
        finally:state.close();http.session.close();cat.close()


if __name__=='__main__':
    import argparse
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--seconds',type=int);parser.add_argument('--max-recordings',type=int);parser.add_argument('--cached-recordings-only',action='store_true')
    args=parser.parse_args()
    if args.seconds is not None and args.seconds<1 or args.max_recordings is not None and args.max_recordings<1:parser.error('Positive session bounds required')
    raise SystemExit(main(seconds=args.seconds,max_recordings=args.max_recordings,cached_recordings_only=args.cached_recordings_only))

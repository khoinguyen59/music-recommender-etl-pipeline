"""One bounded wave of exact recording metadata, distinct from final user data."""
from contextlib import closing
import json
import sqlite3
import time
from pathlib import Path
import sys
from lb_cached_recordings import BASE,load,save_response
from lb_etl.io import Http,Budget,MIB,GIB,atomic_json,utcnow,UnexpectedResponse,representation_diagnostic


def fetch_group(http,batch,*,save=save_response,stats=None,max_requests=80):
    stats={} if stats is None else stats
    if stats.get('requests',0)>=max_requests:raise UnexpectedResponse('Bounded metadata request budget reached; cached rows retained',retry_after_seconds=300)
    stats['requests']=stats.get('requests',0)+1
    body,source=http.bytes('https://api.listenbrainz.org/1/metadata/recording/',
        {'recording_mbids':','.join(batch),'inc':'artist tag release'},max_bytes=4*MIB,attempts=2)
    try:value=json.loads(body)
    except ValueError as error:
        diagnostic=representation_diagnostic(body,source);position=getattr(error,'pos',None)
        truncated=(source.get('status')==200 and 'json' in (source.get('content_type') or '')
                   and type(position) is int and 0<=len(body)-position<64)
        if truncated and len(batch)>1:
            # Re-request smaller exact ID sets; never repair JSON or count an
            # incomplete parent response. Each successful child commits itself.
            stats['truncated_pages_split']=stats.get('truncated_pages_split',0)+1
            middle=len(batch)//2
            return fetch_group(http,batch[:middle],save=save,stats=stats)+fetch_group(http,batch[middle:],save=save,stats=stats)
        raise UnexpectedResponse('Cached recording metadata not JSON: '+str(diagnostic),retry_after_seconds=300) from error
    return save(value,source,batch)


def main(limit=200):
    root=BASE/'lb-metadata-prefetch';http=Http(root,Budget(root,64*MIB,6*GIB));start=time.monotonic();handled=0;stats={}
    with closing(sqlite3.connect((BASE/'discovery.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
        cache=BASE/'lb-recording-cache.sqlite3'
        if cache.exists():
            db.execute('ATTACH DATABASE ? AS lb_cache',(str(cache),))
            has_attempts=db.execute("SELECT 1 FROM lb_cache.sqlite_master WHERE name='lookup_attempts'").fetchone()
            query=("SELECT q.mbid FROM metadata_queue q LEFT JOIN lb_cache.lookup_attempts a ON a.mbid=q.mbid LEFT JOIN lb_cache.recording_cache c ON c.mbid=q.mbid WHERE q.status='pending' AND c.mbid IS NULL AND a.mbid IS NULL ORDER BY q.users_seen DESC,q.observed_stats_listens DESC,q.mbid LIMIT ?"
                   if has_attempts else "SELECT q.mbid FROM metadata_queue q LEFT JOIN lb_cache.recording_cache c ON c.mbid=q.mbid WHERE q.status='pending' AND c.mbid IS NULL ORDER BY q.users_seen DESC,q.observed_stats_listens DESC,q.mbid LIMIT ?")
            mids=[r[0] for r in db.execute(query,(limit,))]
        else:mids=[r[0] for r in db.execute("SELECT mbid FROM metadata_queue WHERE status='pending' ORDER BY users_seen DESC,observed_stats_listens DESC,mbid LIMIT ?",(limit,))]
    try:
        for offset in range(0,len(mids),50):
            # Stop before the full runner begins its user API phase. Do not add
            # another API client when its bulk identity stage is already done.
            full=BASE/'full-run/workspace/control.sqlite3'
            if full.exists():
                with closing(sqlite3.connect(full.as_uri()+'?mode=ro',uri=True,timeout=5)) as db:
                    row=db.execute("SELECT value FROM meta WHERE key='bulk_sources_ready'").fetchone()
                    pending=db.execute("SELECT 1 FROM users WHERE status='pending' LIMIT 1").fetchone()
                    active=db.execute("SELECT value FROM meta WHERE key='active_quality_user'").fetchone()
                if row and json.loads(row[0]) and (pending or active and json.loads(active[0]) is not None):break
            batch=mids[offset:offset+50]
            handled+=fetch_group(http,batch,stats=stats)
            report={'updated_at_utc':utcnow(),'requested_so_far':offset+len(batch),'real_cache_rows_received':handled,
                'complete_recording_fields_so_far':sum(load(mid) is not None for mid in mids[:offset+len(batch)]),
                'seconds':round(time.monotonic()-start,2),'not_final_user_count':True,'transport_handling':stats}
            with closing(sqlite3.connect(BASE/'lb-recording-cache.sqlite3')) as db:
                report['total_cached_recordings']=db.execute('SELECT COUNT(*) FROM recording_cache').fetchone()[0]
            atomic_json(BASE/'LB_METADATA_PREFETCH.json',report);print(json.dumps(report),flush=True)
    finally:http.session.close()


if __name__=='__main__':
    import argparse
    import requests
    from urllib3.exceptions import HTTPError as TransportError
    from lb_etl.io import CapacityError
    p=argparse.ArgumentParser();p.add_argument('--limit',type=int,default=200);args=p.parse_args()
    if not 1<=args.limit<=1000:p.error('This measured wave is limited to 1..1000 MBIDs')
    try:main(args.limit)
    except Exception as error:
        retry=isinstance(error,(requests.RequestException,TransportError))
        code=4 if isinstance(error,CapacityError) else 2 if retry else 3
        atomic_json(BASE/'LB_METADATA_PREFETCH_ERROR.json',{'updated_at_utc':utcnow(),'error':type(error).__name__+': '+str(error),
            'exit_code':code,'retry_after_seconds':getattr(error,'retry_after_seconds',300) if retry else None,'prior_cache_preserved':True})
        print(type(error).__name__+': '+str(error),flush=True);raise SystemExit(code)

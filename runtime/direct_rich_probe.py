"""Observe bounded whole accounts that can pass rich-user gates now.

Separate lane, no old checkpoint reset, <=9000 source listens/<=10 pages per
account. The >10000 preference belongs to the complementary full-source lane.
"""
from contextlib import closing
from datetime import datetime,timezone,timedelta
import argparse
import json
from pathlib import Path
import sqlite3
import sys
import time
from urllib.parse import quote
import uuid
from runtime_paths import collection_home,limits

BASE=collection_home()
sys.path.insert(0,str(BASE.parent/'cloud-publish/listenbrainz'))
sys.path.insert(0,str(BASE.parent/'sample5000-strict-api'))
sys.path.insert(0,str(BASE))
import requests
import single_pass
from lb_etl import quality_export as export,quality_history,policy,metadata,bulk
from lb_etl.io import Budget,GIB,MIB,CapacityError,atomic_json,atomic_bytes,utcnow,writer_lock,sha
from lb_etl.shards import Catalog,digest
from lb_etl.state import State
from lb_etl.profiles import LB,interaction_basics,collect_feedback
import rich_gates
from bounded_rich_history import fetch,normalize,IncompleteObservation

OUT=BASE/'direct-rich';ROOT=OUT/'workspace'
CONTRACT={**rich_gates.contract(),'history_scope':'Bounded whole-account API observation: <=9000 listens, <=10 pages, count and global timestamp bounds checked; not an atomic or pinned dump snapshot',
          'direct_lane_version':'rich-bounded-api/v1'}
PLAN={'pipeline_version':'rich-bounded-api/v1','policy':policy.make_policy('interactions',include_hates=True),'wikidata':True,
      'sources':{'listen_api':LB},'scope':CONTRACT['history_scope']}
COUNT_SCOPE='All deduplicated strict mapped listens in the bounded whole-account API observation; see history_evidence, not an atomic or pinned dump snapshot'


class Stop(Exception):pass


def failure_status(error):
    if isinstance(error,Stop):return 'paused',0
    full=isinstance(error,CapacityError) or isinstance(error,sqlite3.Error) and 'full' in str(error).lower()
    full=full or isinstance(error,OSError) and (getattr(error,'errno',None)==28 or getattr(error,'winerror',None)==112)
    if full:return 'stopped_capacity',4
    return 'failed',2 if isinstance(error,requests.RequestException) else 3


def write_capacity_status(error):
    # A few KiB from the free-space reserve lets the supervisor distinguish a
    # capacity stop from a network retry. Committed SQL remains source of truth.
    path=OUT/'progress.json'
    try:view=json.loads(path.read_text(encoding='utf-8'))
    except (OSError,ValueError):view={}
    view.update(updated_at_utc=utcnow(),status='stopped_capacity',exit_code=4,
                last_error=type(error).__name__+': '+str(error),committed_data_preserved=True)
    try:atomic_json(path,view)
    except OSError:pass  # A completely full volume may prevent even a tiny log.
    print(json.dumps(view,ensure_ascii=False),flush=True)


def register_archive(cat,name,uid,path,result):
    """Idempotent coordinator commit, also used after publish-before-commit crashes."""
    with cat.transaction():
        cat.db.execute('INSERT OR IGNORE INTO quality_outputs VALUES (?,?,?,?,?,?)',(uid,path.relative_to(cat.root).as_posix(),path.stat().st_size,digest(path),int(result['qualified']),result['complete_tracks']))
        stored=cat.db.execute('SELECT sha256 FROM quality_outputs WHERE numeric_id=?',(uid,)).fetchone()
        if stored[0]!=digest(path):raise ValueError('Published user archive changed')
        rich_gates.record_result(cat,{'numeric_id':uid,'name':name},result,in_transaction=True)
        cat.db.execute('UPDATE users SET status=?,data=? WHERE name=?',('accepted' if result['qualified'] else 'rejected_rich_quality',json.dumps(result.get('rich_user_assessment')),name))
        cat.set('active_direct_rich_user',None)


def publish_api(state,contract,tick):
    folder,m=rich_gates.publish(state,contract,tick)
    path=folder/'interactions.jsonl';rows=[json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()]
    for row in rows:row['count_scope']=COUNT_SCOPE
    body=''.join(json.dumps(r,ensure_ascii=False)+'\n' for r in rows).encode();atomic_bytes(path,body,state.budget)
    m['files']['interactions.jsonl']={'bytes':len(body),'rows':len(rows),'sha256':sha(body)}
    doc=folder/'README.md';text=doc.read_text(encoding='utf-8').replace('pinned dump','bounded whole-account API observation').replace('trong snapshot','trong quan sát API')
    text+='\n\nPhạm vi: toàn bộ tài khoản trong một quan sát API có đối chiếu count và timestamp bounds. Các request không nguyên tử. Tài khoản >9000 không bị cắt, mà chuyển sang làn full-source.\n'
    atomic_bytes(doc,text.encode(),state.budget);m['documentation']={'bytes':doc.stat().st_size,'sha256':digest(doc)}
    atomic_json(folder/'manifest.json',m,state.budget);return folder,m


def initialize(cat):
    quality_history.enable(cat);rich_gates.enable(cat)
    previous=cat.get('direct_rich_contract')
    if previous and previous!=CONTRACT:raise ValueError('Direct rich contract changed')
    if previous==CONTRACT and cat.db.execute('SELECT COUNT(*) FROM users').fetchone()[0]:
        return cat.db.execute('SELECT COUNT(*) FROM users').fetchone()[0]
    rows=[]
    source=BASE/'full-run/workspace/control.sqlite3'
    with closing(sqlite3.connect(source.as_uri()+'?mode=ro',uri=True)) as db:
        for name,uid,text in db.execute("SELECT name,numeric_id,data FROM users WHERE status='eligible' AND numeric_id IS NOT NULL"):
            d=json.loads(text);n=d.get('api_listen_count');pos=d.get('distinct_positive_feedback_entities',0);neg=d.get('negative_feedback_entities',0)
            if type(n) is int and 1500<=n<=9000 and type(pos) is int and 0<pos<=300:
                rows.append((name,uid,{'historical_total':n,'historical_loves':pos,'historical_hates':neg,'identity_source':d.get('identity_evidence')}))
    rows.sort(key=lambda r:(not bool(r[2]['historical_hates']),-r[2]['historical_total'],r[2]['historical_loves'],r[0]))
    with cat.transaction():
        cat.set('direct_rich_contract',CONTRACT);cat.set('plan',PLAN)
        if not cat.get('lineage'):cat.set('lineage','rich-direct-'+uuid.uuid4().hex)
        for name,uid,d in rows:cat.db.execute('INSERT OR IGNORE INTO users(name,seed_count,status,numeric_id,data) VALUES (?,1,?,?,?)',(name,'pending',uid,json.dumps(d)))
    return len(rows)


def run(*,max_candidates=3,history_only=False):
    cap,reserve=limits()
    OUT.mkdir(exist_ok=True);budget=Budget(OUT,cap,reserve);last=0;active=None;checked=0
    with writer_lock(OUT/'.writer'),closing(Catalog(ROOT,max_bytes=cap,min_free=reserve)) as cat:
        initialize(cat)
        def report(status='running',**extra):
            view={'updated_at_utc':utcnow(),'time_vn':datetime.now(timezone(timedelta(hours=7))).strftime('%d/%m %H:%M:%S'),
                'status':status,'source_lane':'bounded-complete-account-api','phase':active.view.get('phase') if active else 'candidates',
                'current_user':cat.get('active_direct_rich_user'),'candidate_statuses':dict(cat.db.execute('SELECT status,COUNT(*) FROM users GROUP BY status')),
                'verified_users':cat.db.execute('SELECT COUNT(*) FROM rich_user_metrics').fetchone()[0],
                'verified_users_with_hate':cat.db.execute('SELECT COUNT(*) FROM rich_user_metrics WHERE verified_hates>0').fetchone()[0],
                'target_users':5000,'minimum_hate_users':1000,'dataset_complete':rich_gates.reached(cat),**extra}
            atomic_json(OUT/'progress.json',view,budget);print(json.dumps(view,ensure_ascii=False),flush=True)
        def tick(*args,**kw):
            nonlocal last
            import os
            pause_path=os.environ.get('MUSIC_CHECKPOINT_PAUSE_FILE')
            if (OUT/'STOP').exists() or pause_path and Path(pause_path).exists():raise Stop('Requested pause; committed data retained')
            budget.check(8*MIB)
            if time.monotonic()-last>=60:report();last=time.monotonic()
        http=single_pass.MetadataHttp(cat,tick);export.publish=publish_api
        try:
            while checked<max_candidates and not rich_gates.reached(cat):
                tick();row=cat.db.execute("SELECT name,numeric_id,data FROM users WHERE status IN ('pending','history_observed') ORDER BY rowid LIMIT 1").fetchone()
                if not row:report('bounded_seed_pool_exhausted');break
                name=row['name'];seed_uid=row['numeric_id']
                with cat.transaction():cat.set('active_direct_rich_user',name)
                existing=cat.root/'quality-completed'/('user-'+str(seed_uid)+'.quality.bin')
                if existing.exists():
                    result=export.verify(existing,cat.get('lineage'),CONTRACT,seed_uid)
                    register_archive(cat,name,seed_uid,existing,result);checked+=1;report('recovered_published_user');continue
                data={'user_id':name,'sources':[],'demographics_requested':False}
                try:
                    count_url=f'{LB}/user/{quote(name,safe="")}/listen-count'
                    body,cs=http.bytes(count_url,max_bytes=100000);before=json.loads(body).get('payload',{}).get('count')
                    if type(before) is not int:raise ValueError('Listen count schema mismatch')
                    if not 1000<=before<=9000:
                        with cat.transaction():cat.db.execute('UPDATE users SET status=?,data=? WHERE name=?',('deferred_other_volume_lane',json.dumps({'observed_total':before,'source':cs}),name))
                        checked+=1;continue
                    _,uid=interaction_basics(http,name,data,PLAN['policy'])
                    if uid!=seed_uid:raise ValueError('Current numeric identity differs from seed; manual account reconciliation required')
                    folder=ROOT/'quality-workers'/('user-'+str(uid));active=State(folder,Budget(folder,384*MIB,reserve),256*MIB)
                    with active.transaction():
                        old=active.get('plan')
                        if old and old!=PLAN:raise ValueError('Worker plan mismatch')
                        active.set('plan',PLAN);active.set('quality_derivation_policy',CONTRACT)
                        active.db.execute('INSERT OR IGNORE INTO users VALUES (?,1,?,?,?)',(name,'eligible',uid,json.dumps(data)))
                    if not active.get('direct_history_done'):
                        events,proof=fetch(http,name,before)
                        body,after_source=http.bytes(count_url,max_bytes=100000);after=json.loads(body).get('payload',{}).get('count')
                        if before!=after:raise IncompleteObservation('Live total changed during bounded observation')
                        data.update(history_coverage=proof,sources=[cs,after_source,*proof['page_sources']])
                        with active.transaction(32*MIB):
                            active.db.executemany('INSERT OR IGNORE INTO listens VALUES (?,?,?,?,?)',[normalize(name,uid,r,i) for i,r in enumerate(events)])
                            count=active.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0]
                            if count!=before:raise IncompleteObservation('SQL event dedup does not agree with source count')
                            active.db.execute('UPDATE users SET data=? WHERE name=?',(json.dumps(data,ensure_ascii=False),name))
                            active.set('direct_history_done',True);active.set('scan_done',True);active.set('listens_stored_count',count)
                            active.set('quality_history_evidence',{'kind':'bounded_complete_account_api','history_coverage':proof,
                                'source_count_before':cs,'source_count_after':after_source,'scope':CONTRACT['history_scope']})
                    if history_only:
                        with cat.transaction():cat.db.execute("UPDATE users SET status='history_observed' WHERE name=?",(name,))
                        report('history_observed',raw_listens=active.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0]);active.close();active=None;checked+=1;break
                    collect_feedback(active,http,name,uid,data)
                    with active.transaction():
                        active.db.execute('UPDATE users SET data=json_patch(data,?) WHERE name=?',(json.dumps(data),name))
                        active.db.execute('INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM listens WHERE recording_mbid IS NOT NULL')
                        active.db.execute('INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM feedback WHERE recording_mbid IS NOT NULL')
                    metadata.resolve_local_msids(active);bulk.fill_feedback_mapping_gaps(active,http)
                    from direct_rich_metadata import enrich
                    enrich(active,http,cat,tick)
                    rich_gates.normalize_feedback_msids(active)
                    path,result=export.archive(active,cat,{'numeric_id':uid,'name':name},CONTRACT,lambda **kw:tick())
                    register_archive(cat,name,uid,path,result)
                    report('user_verified' if result['qualified'] else 'user_below_quality_gates',rich_user_metrics=result.get('rich_user_metrics'),assessment=result.get('rich_user_assessment'))
                    active.close();active=None;checked+=1
                except IncompleteObservation as error:
                    if active:active.close();active=None
                    with cat.transaction():cat.db.execute('UPDATE users SET status=?,data=? WHERE name=?',('deferred_incomplete_observation',json.dumps({'reason':str(error)}),name))
                    report('candidate_deferred',reason=str(error));checked+=1
                except requests.HTTPError as error:
                    if error.response is not None and error.response.status_code in (404,410) and active is None:
                        with cat.transaction():cat.db.execute("UPDATE users SET status='source_unavailable' WHERE name=?",(name,))
                        checked+=1;continue
                    raise
            report('bounded_probe_finished');return 0
        except Exception as error:
            status,code=failure_status(error)
            if code==4:write_capacity_status(error)
            else:report(status,last_error=type(error).__name__+': '+str(error))
            return code
        finally:
            if active:active.close()
            http.session.close()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--max-candidates',type=int,default=3);p.add_argument('--history-only',action='store_true');args=p.parse_args()
    try:code=run(max_candidates=args.max_candidates,history_only=args.history_only)
    except Exception as error:
        if failure_status(error)[1]!=4:raise
        write_capacity_status(error);code=4
    raise SystemExit(code)

"""Uncapped candidate discovery; bounded API lane + selective dump history.

The target is a verified result, never a promise that enough qualifying public
accounts exist. A drained trial queue is NOT completion.
"""
from contextlib import closing
import argparse
import json
import os
from pathlib import Path
import sqlite3
import string
import sys
import time
from urllib.parse import quote
from urllib.parse import urlsplit

from runtime_paths import collection_home,limits
BASE=collection_home()
if (BASE.parent/'cloud-publish/listenbrainz').exists():sys.path.insert(0,str(BASE.parent/'cloud-publish/listenbrainz'))
import requests
import single_pass
import direct_rich_probe as old
import expanded_history as history
import rich_gates
import direct_transport
from lb_etl import quality_history,quality_export as qe,metadata,bulk,policy
from lb_etl.io import Budget,GIB,MIB,atomic_json,atomic_bytes,sha,utcnow,writer_lock,pause
from lb_etl.profiles import LB,interaction_basics,collect_feedback
from lb_etl.shards import Catalog,digest
from lb_etl.state import State
from bounded_rich_history import fetch,IncompleteObservation

VERSION='local-expanded-5000/v1'
SCOPE='Either a complete bounded live-account observation with count/bounds proof, or every observation of the numeric user ID in the disclosed pinned full dump. Source scopes are explicit per user.'
CONTRACT={**rich_gates.contract(),'history_scope':SCOPE,'direct_lane_version':VERSION}
PLAN={'pipeline_version':VERSION,'policy':policy.make_policy('interactions',include_hates=True),
      'wikidata':True,'sources':{'listen_api':LB},'scope':SCOPE}
SCHEMA='''CREATE TABLE IF NOT EXISTS expanded_queue(name TEXT PRIMARY KEY COLLATE NOCASE,
 priority INTEGER NOT NULL,status TEXT NOT NULL DEFAULT 'queued',attempts INTEGER NOT NULL DEFAULT 0,
 retry_at REAL NOT NULL DEFAULT 0,last_error TEXT,seed TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS expanded_schedule ON expanded_queue(status,retry_at,priority);
 CREATE TABLE IF NOT EXISTS expanded_discovery(name TEXT PRIMARY KEY COLLATE NOCASE,checked INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS expanded_search(term TEXT PRIMARY KEY,checked INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS expanded_audit(at TEXT NOT NULL,name TEXT,event TEXT NOT NULL,data TEXT NOT NULL);'''


class CollectionHttp(single_pass.MetadataHttp):
    """One persisted application gate across collector subprocess restarts."""
    def __init__(self,cat,heartbeat):
        super().__init__(cat,heartbeat)
        self._user_heartbeat=heartbeat;self.heartbeat=self._service_heartbeat

    def defer_service(self,host,seconds):
        group='listenbrainz' if host in ('api.listenbrainz.org','listenbrainz.org') else host
        ledger=self.cat.root/'request_gate.json'
        value=json.loads(ledger.read_text(encoding='utf-8')) if ledger.exists() else {}
        waits=value.setdefault('_cooldown_until',{})
        waits[group]=max(waits.get(group,0),time.time()+max(0,seconds))
        atomic_json(ledger,value)

    def _service_heartbeat(self,**kw):
        if kw.get('http_status') in (429,500,502,503,504) and kw.get('retry_after_seconds',0)>0:
            self.defer_service(kw['http_host'],kw['retry_after_seconds'])
        if self._user_heartbeat:self._user_heartbeat(**kw)

    def bytes(self,url,params=None,**kwargs):
        host=urlsplit(url).netloc
        group='listenbrainz' if host in ('api.listenbrainz.org','listenbrainz.org') else host
        if host not in ('api.listenbrainz.org','listenbrainz.org','musicbrainz.org','www.wikidata.org'):
            return super().bytes(url,params,**kwargs)
        ledger=self.cat.root/'request_gate.json'
        with writer_lock(self.cat.root/'.request-gate'):
            saved=json.loads(ledger.read_text(encoding='utf-8')) if ledger.exists() else {}
            now=time.time()
            pause(max(0,1.05-(now-saved.get(group,0)),saved.get('_cooldown_until',{}).get(group,0)-now),self.heartbeat)
            try:return super().bytes(url,params,**kwargs)
            finally:
                saved=json.loads(ledger.read_text(encoding='utf-8')) if ledger.exists() else saved
                saved[group]=time.time();atomic_json(ledger,saved)


def assets():return Path(__file__).resolve().parent/'assets'


def priority(seed):
    hate=seed.get('historical_hates',0)>0;count=seed.get('historical_total') or 0
    return (0 if hate else 10)+(0 if 1000<=count<=9000 else 1 if count>10000 else 2)


def add_seed(cat,name,seed,uid=None):
    if not isinstance(name,str) or not 0<len(name)<=255:raise ValueError('Invalid candidate username')
    existing=cat.db.execute('SELECT numeric_id FROM users WHERE name=?',(name,)).fetchone()
    if uid is not None and (type(uid) is not int or uid<=0):raise ValueError('Invalid candidate numeric ID')
    if existing and existing['numeric_id'] is not None and uid is not None and existing['numeric_id']!=uid:
        raise ValueError('Candidate identity conflict; no account merge')
    if uid is not None:
        other=cat.db.execute('SELECT name FROM users WHERE numeric_id=?',(uid,)).fetchone()
        if other and other['name'].casefold()!=name.casefold():
            cat.db.execute('INSERT INTO expanded_audit VALUES (?,?,?,?)',(utcnow(),name,'identity_alias_deferred',json.dumps({'numeric_id':uid,'existing_name':other['name']})))
            return False
    cat.db.execute('INSERT OR IGNORE INTO users(name,seed_count,status,numeric_id,data) VALUES (?,1,?,?,?)',
                   (name,'queued_expanded',uid,json.dumps(seed,ensure_ascii=False)))
    cat.db.execute('INSERT OR IGNORE INTO expanded_queue(name,priority,seed) VALUES (?,?,?)',
                   (name,priority(seed),json.dumps(seed,ensure_ascii=False)))
    cat.db.execute('INSERT OR IGNORE INTO expanded_discovery VALUES (?,0)',(name,))
    return True


def initialize(cat,seed_path=None):
    quality_history.enable(cat);rich_gates.enable(cat);cat.db.executescript(SCHEMA)
    if not cat.get('direct_rich_contract'):raise ValueError('A verified local checkpoint is required; no empty restart')
    if cat.get('expanded_runtime')==VERSION and cat.get('expanded_seed_loaded'):
        return cat.db.execute('SELECT COUNT(*) FROM expanded_queue').fetchone()[0]
    with cat.transaction():
        # Existing accepted archives and their original policies remain intact.
        cat.set('expanded_runtime',VERSION);cat.set('expanded_contract',CONTRACT)
        cat.db.executemany('INSERT OR IGNORE INTO expanded_search VALUES (?,0)',
            [(a+b,) for a in string.ascii_lowercase+string.digits for b in string.ascii_lowercase+string.digits])
        for row in cat.db.execute('SELECT name,numeric_id,status,data FROM users').fetchall():
            seed=json.loads(row['data'] or '{}')
            cat.db.execute('INSERT OR IGNORE INTO expanded_queue(name,priority,status,seed) VALUES (?,?,?,?)',
                (row['name'],priority(seed),'accepted' if row['status']=='accepted' else 'queued',json.dumps(seed)))
            cat.db.execute('INSERT OR IGNORE INTO expanded_discovery VALUES (?,0)',(row['name'],))
        if not cat.get('expanded_seed_loaded'):
            package=json.loads(Path(seed_path or assets()/'expanded_candidates.json').read_text(encoding='utf-8'))
            for row in package['candidates']:add_seed(cat,row['name'],row['seed'],row.get('numeric_id'))
            cat.set('expanded_source',package['history_source']);cat.set('expanded_seed_loaded',True)
            cat.set('expanded_migration',{'at_utc':utcnow(),'preserved_verified_users':cat.db.execute('SELECT COUNT(*) FROM rich_user_metrics').fetchone()[0],
                'preserved_active_user':cat.get('active_direct_rich_user'),'no_old_archive_or_history_reset':True})
    return cat.db.execute('SELECT COUNT(*) FROM expanded_queue').fetchone()[0]


def select_next(cat,index_ready=False,now=None):
    now=time.time() if now is None else now
    active=cat.get('active_direct_rich_user')
    if active:
        row=cat.db.execute("SELECT * FROM expanded_queue WHERE name=? AND status IN ('queued','retry','processing') AND retry_at<=?",(active,now)).fetchone()
        if row:return row
    return cat.db.execute('''SELECT q.* FROM expanded_queue q WHERE retry_at<=? AND
        (status IN ('queued','retry','processing') OR (? AND status='awaiting_source_index'))
        ORDER BY CASE WHEN priority<10 AND (SELECT COUNT(*) FROM rich_user_metrics WHERE verified_hates>0)<1000 THEN 0 ELSE 1 END,
        priority,rowid LIMIT 1''',(now,int(index_ready))).fetchone()


def update(cat,name,status,reason=None,*,delay=0):
    with cat.transaction():
        cat.db.execute('UPDATE expanded_queue SET status=?,retry_at=?,last_error=? WHERE name=?',(status,time.time()+delay,reason,name))
        cat.db.execute('INSERT INTO expanded_audit VALUES (?,?,?,?)',(utcnow(),name,status,json.dumps({'reason':reason})))
        if status not in ('processing','retry'):cat.set('active_direct_rich_user',None)


def publish(state,contract,tick):
    folder,result=rich_gates.publish(state,contract,tick)
    path=folder/'interactions.jsonl';scope=state.get('quality_history_evidence')
    rows=[json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()]
    for row in rows:row['count_scope']=scope
    body=''.join(json.dumps(row,ensure_ascii=False)+'\n' for row in rows).encode()
    atomic_bytes(path,body,state.budget)
    result['files']['interactions.jsonl']={'bytes':len(body),'rows':len(rows),'sha256':sha(body)}
    result['source_history_scope']=scope
    atomic_json(folder/'manifest.json',result,state.budget)
    return folder,result


def process(cat,http,row,tick,*,index_path):
    name=row['name'];seed=json.loads(row['seed']);uid=cat.db.execute('SELECT numeric_id FROM users WHERE name=?',(name,)).fetchone()[0]
    # Recover publish-before-coordinator-commit without re-fetching any data.
    if uid is not None:
        relative='quality-completed/user-'+str(uid)+'.quality.bin'
        existing=cat.root/relative
        mounts=BASE/'EXTERNAL_ARCHIVES.json'
        if existing.exists() or mounts.exists() and 'state/direct-rich/workspace/'+relative in json.loads(mounts.read_text(encoding='utf-8')):
            existing=direct_transport.archive_path(BASE,relative)
            import zipfile
            with zipfile.ZipFile(existing) as z:contract=json.loads(z.read('QUALITY_USER.json'))['derivation_policy']
            result=qe.verify(existing,cat.get('lineage'),contract,uid)
            if existing.is_relative_to(cat.root):old.register_archive(cat,name,uid,existing,result)
            else:
                with cat.transaction():
                    cat.db.execute('INSERT OR IGNORE INTO quality_outputs VALUES (?,?,?,?,?,?)',(uid,relative,existing.stat().st_size,digest(existing),int(result['qualified']),result['complete_tracks']))
                    rich_gates.record_result(cat,{'numeric_id':uid,'name':name},result,in_transaction=True)
                    cat.db.execute('UPDATE users SET status=? WHERE name=?',('accepted' if result['qualified'] else 'rejected_rich_quality',name))
            update(cat,name,'accepted' if result['qualified'] else 'metadata_shortfall',delay=86400)
            return
    data={'user_id':name,'sources':[],'demographics_requested':False}
    identity=seed.get('identity')
    _,actual=interaction_basics(http,name,data,PLAN['policy'],**({'identity':identity} if identity else {}))
    if uid is not None and actual!=uid:raise ValueError('Numeric identity changed; no cross-account join')
    uid=actual
    with cat.transaction():
        cat.db.execute('UPDATE users SET numeric_id=? WHERE name=?',(uid,name))
        cat.set('active_direct_rich_user',name)
        cat.db.execute("UPDATE expanded_queue SET status='processing' WHERE name=?",(name,))
    folder=cat.root/'quality-workers'/('user-'+str(uid));_,reserve=limits()
    with closing(State(folder,Budget(folder,4*GIB,reserve),3*GIB)) as state:
        original=state.progress
        def progress(*args,**kw):original(*args,**kw);tick(phase=state.view.get('phase'),user=name)
        state.progress=progress
        with state.transaction():
            if state.get('plan') is None:state.set('plan',PLAN)
            if state.get('quality_derivation_policy') is None:state.set('quality_derivation_policy',CONTRACT)
            state.db.execute('INSERT OR IGNORE INTO users VALUES (?,1,?,?,?)',(name,'eligible',uid,json.dumps(data)))
        if not state.get('scan_done'):
            count_url=f'{LB}/user/{quote(name,safe="")}/listen-count'
            indexed=history.user_evidence(index_path,uid) if Path(index_path).exists() else None
            count=state.get('expanded_observed_live_count')
            if indexed is not None:
                # The complete pinned projection supplies the count/span. Do
                # not re-ask the live API for facts already proved by the dump.
                count=indexed['rows']
                with state.transaction():state.set('expanded_force_source',True)
            elif row['status']!='awaiting_source_index' or count is None:
                http.invalidate_cached(count_url)
                count_payload,count_source=http.cached(count_url,max_bytes=100000)
                count=count_payload.get('payload',{}).get('count') if isinstance(count_payload,dict) else None
            if type(count) is not int or count<0:raise ValueError('Invalid listen count')
            with state.transaction():state.set('expanded_observed_live_count',count)
            if 1000<=count<=9000 and not state.get('expanded_force_source'):
                tick(phase='bounded_api_history',user=name)
                try:history.bounded_import(state,http,name,uid,count,lambda:tick(phase='bounded_api_history',user=name))
                except IncompleteObservation as error:
                    with state.transaction():state.set('expanded_force_source',True)
                    update(cat,name,'awaiting_source_index',str(error));return
            else:
                # Large accounts are never truncated or permanently rejected.
                evidence=indexed
                if evidence is None:
                    update(cat,name,'awaiting_source_index');return
                if evidence['rows']<1000 or evidence['last_at']-evidence['first_at']<=60*86400:
                    update(cat,name,'source_activity_shortfall',reason='Pinned full source does not meet raw count/span necessary conditions');return
                tick(phase='selective_full_history',user=name)
                history.import_user(state,http,index_path,name,uid,lambda:tick(phase='selective_full_history',user=name))
        stored=state.db.execute('SELECT data FROM users WHERE name=?',(name,)).fetchone()
        data={**json.loads(stored[0]),**data}
        tick(phase='feedback',user=name);collect_feedback(state,http,name,uid,data)
        with state.transaction():
            state.db.execute('UPDATE users SET data=? WHERE name=?',(json.dumps(data,ensure_ascii=False),name))
            state.db.execute('INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM listens WHERE recording_mbid IS NOT NULL')
            state.db.execute('INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM feedback WHERE recording_mbid IS NOT NULL')
        tick(phase='mapping',user=name);metadata.resolve_local_msids(state);bulk.fill_feedback_mapping_gaps(state,http)
        from direct_rich_metadata import enrich
        tick(phase='metadata',user=name);enrich(state,http,cat,lambda:tick(phase='metadata',user=name))
        rich_gates.normalize_feedback_msids(state)
        tick(phase='export',user=name)
        path,result=qe.archive(state,cat,{'numeric_id':uid,'name':name},state.get('quality_derivation_policy'),lambda **kw:tick(phase='export',user=name))
        old.register_archive(cat,name,uid,path,result)
        update(cat,name,'accepted' if result['qualified'] else 'metadata_shortfall',delay=86400)
    # The immutable verified archive contains the complete raw worker DB too.
    import shutil
    if folder.resolve().parent==(cat.root/'quality-workers').resolve() and folder.name=='user-'+str(uid):shutil.rmtree(folder)


def discover(cat,http):
    """Persistent graph frontier; no arbitrary 282/5,000-candidate cap."""
    row=cat.db.execute('SELECT name FROM expanded_discovery WHERE checked=0 ORDER BY rowid LIMIT 1').fetchone()
    if row:
        try:page,source=http.cached(f'{LB}/user/{quote(row[0],safe="")}/similar-users')
        except requests.HTTPError as error:
            if error.response is None or error.response.status_code not in (404,410):raise
            with cat.transaction():cat.db.execute('UPDATE expanded_discovery SET checked=1 WHERE name=?',(row[0],))
            return 0
        items=page.get('payload') if isinstance(page,dict) else page
        if not isinstance(items,list):raise ValueError('Similar-users schema changed')
        with cat.transaction():
            for item in items:
                name=item.get('user_name')
                if name:add_seed(cat,name,{'discovery_source':source,'discovered_from':row[0]})
            cat.db.execute('UPDATE expanded_discovery SET checked=1 WHERE name=?',(row[0],))
        return len(items)
    row=cat.db.execute('SELECT term FROM expanded_search WHERE checked=0 ORDER BY length(term),term LIMIT 1').fetchone()
    if row:
        try:page,source=http.cached(f'{LB}/search/users/',{'search_term':row[0]})
        except requests.HTTPError as error:
            if error.response is None or error.response.status_code!=400:raise
            with cat.transaction():
                cat.db.execute('UPDATE expanded_search SET checked=1 WHERE term=?',(row[0],))
                if len(row[0])<3:
                    cat.db.executemany('INSERT OR IGNORE INTO expanded_search VALUES (?,0)',[(row[0]+c,) for c in string.ascii_lowercase+string.digits])
            return 0
        items=page.get('users') if isinstance(page,dict) else None
        if not isinstance(items,list):raise ValueError('User-search schema changed')
        with cat.transaction():
            for item in items:
                if item.get('user_name'):add_seed(cat,item['user_name'],{'discovery_source':source,'search_term':row[0]})
            cat.db.execute('UPDATE expanded_search SET checked=1 WHERE term=?',(row[0],))
            # Search returns a small top list, never an exhaustive user directory.
            if len(items)>=10 and len(row[0])<6:
                cat.db.executemany('INSERT OR IGNORE INTO expanded_search VALUES (?,0)',[(row[0]+c,) for c in string.ascii_lowercase+string.digits])
        return len(items)
    return 0


def run(*,max_candidates=1,index_only=False,max_index_members=None):
    cap,reserve=limits();out=BASE/'direct-rich';root=out/'workspace';out.mkdir(exist_ok=True)
    budget=Budget(BASE,cap,reserve);last=0;view={};code=0
    def tick(**kw):
        nonlocal last
        view.update(kw)
        pause=os.environ.get('MUSIC_CHECKPOINT_PAUSE_FILE')
        if (out/'STOP').exists() or pause and Path(pause).exists():raise old.Stop('Checkpoint pause')
        budget.check(32*MIB)
        if time.monotonic()-last>=30:
            atomic_json(out/('index-worker.json' if index_only else 'expanded-worker.json'),{'at_utc':utcnow(),**view});last=time.monotonic()
    with writer_lock(BASE/('.expanded-index' if index_only else 'direct-rich/.writer')):
        if index_only:
            with closing(sqlite3.connect(root/'control.sqlite3')) as db:
                row=db.execute("SELECT value FROM meta WHERE key='expanded_source'").fetchone()
                if row is None:raise ValueError('Initialize expanded collection first')
                source=json.loads(row[0])
            from lb_etl.io import Http
            http=Http(root/'source-api-cache',budget,lambda **kw:tick(phase='source_index'))
            try:return history.run(BASE,source,http,lambda:tick(phase='source_index'),max_members=max_index_members)
            except old.Stop:return 0
            except Exception as error:
                _,code=old.failure_status(error)
                atomic_json(out/'index-worker.json',{'at_utc':utcnow(),'last_error':type(error).__name__+': '+str(error),'exit_code':code})
                return code
            finally:http.session.close()
        with closing(Catalog(root,max_bytes=cap,min_free=reserve,max_control_bytes=GIB)) as cat:
            initialize(cat);http=CollectionHttp(cat,lambda **kw:tick(**kw))
            qe.publish=publish;checked=0
            try:
                while checked<max_candidates and not rich_gates.reached(cat):
                    tick();path=root/'source-index.sqlite3';ready=False
                    if path.exists():
                        with closing(history.connect(path)) as db:ready=bool(history.get(db,'done'))
                    row=select_next(cat,ready)
                    if row is None:
                        found=discover(cat,http)
                        if not found:return 75  # Waiting for index/new evidence, NOT complete.
                        continue
                    with cat.transaction():cat.db.execute('UPDATE expanded_queue SET attempts=attempts+1 WHERE name=?',(row['name'],))
                    try:process(cat,http,row,tick,index_path=path)
                    except IncompleteObservation as error:update(cat,row['name'],'retry',str(error),delay=3600)
                    except requests.HTTPError as error:
                        status=error.response.status_code if error.response is not None else None
                        if status in (404,410):update(cat,row['name'],'source_unavailable',str(error))
                        else:
                            if cat.db.execute('SELECT attempts FROM expanded_queue WHERE name=?',(row['name'],)).fetchone()[0]>=3:
                                update(cat,row['name'],'retry',str(error),delay=3600)
                            raise
                    except requests.RequestException as error:
                        if cat.db.execute('SELECT attempts FROM expanded_queue WHERE name=?',(row['name'],)).fetchone()[0]>=3:
                            update(cat,row['name'],'retry',str(error),delay=3600)
                        raise
                    except ValueError as error:
                        update(cat,row['name'],'needs_review',str(error),delay=3600)
                        # One damaged account does not abort unrelated candidates.
                    checked+=1
                return 0
            except old.Stop:return 0
            except Exception as error:
                _,code=old.failure_status(error)
                atomic_json(out/'expanded-worker.json',{'at_utc':utcnow(),'last_error':type(error).__name__+': '+str(error),'exit_code':code,**view})
                return code
            finally:http.session.close()


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--index-only',action='store_true');parser.add_argument('--max-candidates',type=int,default=1)
    args=parser.parse_args();raise SystemExit(run(max_candidates=args.max_candidates,index_only=args.index_only))

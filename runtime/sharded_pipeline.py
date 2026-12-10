"""Bounded user cohorts: collect, process history/metadata, checkpoint, resume."""
import argparse
from contextlib import closing
from datetime import datetime,timezone,timedelta
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import time
from urllib.parse import quote
import uuid
import zipfile

import requests

from lb_etl import __version__, policy, profiles, metadata, scan
from lb_etl.dump import pin
from lb_etl.export import publish, check_manifest
from lb_etl.io import Budget,Http,GIB,MIB,CapacityError,atomic_json,sha,utcnow,writer_lock,pause
from lb_etl.shards import Catalog,FORMAT,digest,migrate_database,snapshot,restore_bundle,verify_bundle
from lb_etl.state import State


class SessionLimit(KeyboardInterrupt):pass


def committed_marker(cat):
    active=cat.get('active_job');worker=None
    path=cat.root/'workers'/active/'state.sqlite3' if active else None
    if path and path.exists():
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=5)) as db:
            worker=list(db.execute("SELECT key,value FROM meta WHERE key IN ('data_revision','scan_cursor') ORDER BY key"))
    return (cat.db.execute('SELECT COUNT(*) FROM parts').fetchone()[0],
            cat.db.execute("SELECT COUNT(*) FROM users WHERE status!='pending'").fetchone()[0],active,worker)


def initial_catalog(root,with_demographics=False):
    """Use the existing source discovery/seeding once; never create a second plan."""
    import pipeline
    root=Path(root).resolve()
    seed=root.parent/('.seed-'+uuid.uuid4().hex)
    mode='demographic' if with_demographics else 'interactions'
    code=pipeline.main(['init','--state',str(seed),'--mode',mode,'--include-hates'])
    if code:raise RuntimeError('Source initialization failed; retry without resetting an existing catalog')
    budget=Budget(seed,512*MIB,5*GIB);s=State(seed,budget,128*MIB);h=Http(seed,budget,s.progress)
    try:
        profiles.seed_users(s,h,s.get('plan')['sources']['feedback'])
        report=migrate_database(seed/'state.sqlite3',root,source_marker={'first_start':True})
    finally:h.session.close();s.close()
    # Exact owned init directory contains no history and has been verified/migrated.
    if seed.parent==root.parent and seed.name.startswith('.seed-'):shutil.rmtree(seed)
    return report


def normalized_page(rows,name,numeric,source,allowed):
    out=[]
    for item in rows:
        owner=item.get('user_id');score=item.get('score')
        if owner is not None and not ((isinstance(owner,str) and owner.casefold()==name.casefold()) or (type(owner) is int and owner==numeric)):
            raise ValueError('Feedback owner mismatch; page and cursor not committed')
        if type(score) is not int or score not in allowed:raise ValueError('Feedback score schema mismatch')
        if score==0:continue
        mid,msid=profiles.valid_id(item.get('recording_mbid')),profiles.valid_id(item.get('recording_msid'))
        ident='mbid:'+mid if mid else 'msid:'+msid if msid else 'unresolved:'+sha(json.dumps(item,sort_keys=True).encode())
        if score==-1:ident='-1:'+ident
        out.append([name,ident,mid,msid,score,profiles.timestamp(item['created']),json.dumps({**item,'source':source},ensure_ascii=False)])
    return out


def collect_user(cat,http,tick,*,identity=None,skip_feedback=False,feedback_metadata=None):
    user=cat.db.execute("SELECT * FROM users WHERE status='pending' ORDER BY name LIMIT 1").fetchone()
    if not user:return False
    name=user['name'];data=json.loads(user['data']) if user['data'] else {'user_id':name,'sources':[]}
    data.setdefault('sources',[]);contract=cat.get('plan')['policy']
    try:
        opts={'identity':identity} if identity is not None else {}
        status,numeric=(profiles.modern_profile_basics(http,name,data,contract,**opts) if contract['mode']=='demographic' else
                        profiles.interaction_basics(http,name,data,contract,**opts))
        if status=='eligible' and not skip_feedback:
            # Imported cursor names and offsets keep their original query method.
            separate=cat.get('feedback_cursor:'+name) is not None or cat.get('feedback_cursor:-1:'+name) is not None
            methods=[1,-1] if separate else [None]
            for score in methods:
                key=('feedback_cursor:all:' if score is None else 'feedback_cursor:' if score==1 else 'feedback_cursor:-1:')+name
                cursor=cat.get(key,{'offset':0,'total':None,'sources':[]})
                offset,total=cursor['offset'],cursor['total'];sources=cursor['sources']
                size=cursor.get('page_size',1000 if score in (None,1) else 200)
                if type(offset) is not int or offset<0:raise ValueError('Invalid imported page cursor')
                while total is None or offset<total:
                    cat.progress(phase='users',current_user=name,feedback_offset=offset,feedback_total=total)
                    params={'count':size,'offset':offset,'metadata':'false' if score==1 else 'true'}
                    if feedback_metadata is not None:params['metadata']='true' if feedback_metadata else 'false'
                    if score is not None:params={'score':score,**params}
                    try:page,source=http.cached(f'{profiles.LB}/feedback/user/{quote(name,safe="")}/get-feedback',params)
                    except ValueError as error:
                        if size==1000 and 'Refusing response larger' in str(error):size=200;continue
                        raise
                    rows,new_total=page.get('feedback'),page.get('total_count');owner=page.get('user_name',name)
                    if (not isinstance(rows,list) or type(new_total) is not int or new_total<0 or not isinstance(owner,str)
                            or owner.casefold()!=name.casefold() or offset+len(rows)>new_total):raise ValueError('Feedback pagination schema mismatch')
                    if total is not None and total!=new_total:raise ValueError('Feedback total changed between pages; previous committed data retained')
                    total=new_total
                    if not rows and offset<total:raise ValueError('Feedback page ended prematurely')
                    normalized=normalized_page(rows,name,numeric,source,(1,-1,0) if score is None else (score,))
                    parts=cat.write_parts(name,normalized)
                    # Immutable parts exist and are verified before cursor advances.
                    with cat.transaction():
                        cat.register_parts(parts);offset+=len(rows);sources.append(source)
                        cat.set(key,{'offset':offset,'total':total,'sources':sources,'page_size':size})
                        cat.db.execute('UPDATE users SET numeric_id=?,data=? WHERE name=?',(numeric,json.dumps(data,ensure_ascii=False),name))
                    http.prune_cache(128*MIB);tick(force_progress=False)
                data['sources'].extend(sources)
            data.update(reason='identity_and_feedback_observed_no_item_gate_yet',feedback_scores_requested=[1,-1],
                        feedback_pagination_semantics='Immutable saved page observations; not an atomic live snapshot')
        elif status=='eligible':
            data['sources'].append(data['bulk_feedback_source'])
            data.update(reason='bulk_snapshot_feedback_and_verified_identity_no_item_gate_yet',feedback_scores_requested=[1,-1],
                        feedback_pagination_semantics='Full checksum-verified recording-feedback dump snapshot; no per-user API pagination')
    except requests.HTTPError as error:
        if error.response is None or error.response.status_code not in (404,410):raise
        status,numeric='unavailable',None;data['reason']=f'public_account_or_profile_http_{error.response.status_code}'
    with cat.transaction():
        cat.db.execute('UPDATE users SET status=?,numeric_id=?,data=? WHERE name=?',(status,numeric,json.dumps(data,ensure_ascii=False),name))
        for prefix in ('feedback_cursor:','feedback_cursor:-1:','feedback_cursor:all:'):
            cat.db.execute('DELETE FROM meta WHERE key=?',(prefix+name,))
    cat.progress(phase='users',current_user=name,status='running');tick()
    return True


class Inventory:
    """Shared only inside this pinned lineage; never use another dump's bounds."""
    def __init__(self,cat,source):
        self.cat=cat
        if source!=cat.get('plan')['sources']['listens']:raise ValueError('Inventory source identity mismatch')
    def get(self,offset):
        row=self.cat.db.execute('SELECT data FROM inventory WHERE offset=?',(offset,)).fetchone()
        return json.loads(row[0]) if row else None
    def put(self,offset,data):
        with self.cat.transaction(256*1024):
            self.cat.db.execute('INSERT INTO inventory VALUES (?,?) ON CONFLICT(offset) DO UPDATE SET data=excluded.data',(offset,json.dumps(data)))


def materialize_job(cat,job,state):
    expected={**cat.get('plan'),'cohort':{'id':job['id'],'lineage':cat.get('lineage'),'users':job['users']}}
    if state.get('plan'):
        if state.get('plan')!=expected:raise ValueError('Worker source/cohort mismatch; no reset')
    else:
        with state.transaction():
            state.set('plan',expected);state.set('feedback_seed_done',True);state.set('profiles_done',True)
            for name in job['users']:
                row=cat.db.execute('SELECT * FROM users WHERE name=?',(name,)).fetchone()
                if not row or row['status']!='eligible':raise ValueError('Unsealed/incomplete user in job')
                state.db.execute('INSERT INTO users VALUES (?,?,?,?,?)',tuple(row))
    for part in job['parts']:
        key='import_part:'+part['id']
        if state.get(key):continue
        with state.transaction(32*MIB):
            for row in cat.iter_part(part):
                state.db.execute('''INSERT INTO feedback VALUES (?,?,?,?,?,?,?) ON CONFLICT(name,ident) DO UPDATE SET
                    recording_mbid=excluded.recording_mbid,recording_msid=excluded.recording_msid,score=excluded.score,
                    created=excluded.created,data=excluded.data WHERE excluded.created>feedback.created''',row)
            state.set(key,True)
    with state.transaction():
        state.set('feedback_loves_stored',state.db.execute('SELECT COUNT(*) FROM feedback WHERE score=1').fetchone()[0])
        state.set('feedback_hates_stored',state.db.execute('SELECT COUNT(*) FROM feedback WHERE score=-1').fetchone()[0])


def verify_completed(path,job,lineage):
    """Recover an archive published immediately before a coordinator crash."""
    from lb_etl.export import HATE_TABLES
    with zipfile.ZipFile(path) as z:
        if z.getinfo('JOB.json').file_size>16*MIB or z.getinfo('dataset/manifest.json').file_size>4*MIB:
            raise ValueError('Completed archive manifest too large')
        info=json.loads(z.read('JOB.json'));m=json.loads(z.read('dataset/manifest.json'))
        if info['lineage']!=lineage or info['job']!=job or m.get('cohort',{}).get('id')!=job['id']:
            raise ValueError('Completed job scope mismatch')
        expected={name:{'sha256':f['sha256'],'bytes':f['bytes']} for name,f in m['files'].items()}
        expected['README.md']={k:m['documentation'][k] for k in ('sha256','bytes')}
        if set(m['files'])!={n+'.jsonl' for n in HATE_TABLES}:raise ValueError('Incomplete completed dataset')
        wanted={'JOB.json','raw/state.sqlite3','dataset/manifest.json'}|{'dataset/'+n for n in expected}
        retained=info.get('retained_evidence_files',{})
        if retained and set(retained)!={'raw/README.md','raw/RETENTION.json'}:raise ValueError('Unexpected retained evidence inventory')
        wanted.update(retained)
        if set(z.namelist())!=wanted or len(z.namelist())!=len(wanted):raise ValueError('Completed archive inventory mismatch')
        for name,f in expected.items():
            h=hashlib.sha256();count=0
            with z.open('dataset/'+name) as source:
                for b in iter(lambda:source.read(MIB),b''):h.update(b);count+=len(b)
            if count!=f['bytes'] or h.hexdigest()!=f['sha256']:raise ValueError('Completed dataset checksum mismatch')
        h=hashlib.sha256()
        with z.open('raw/state.sqlite3') as f:
            for b in iter(lambda:f.read(MIB),b''):h.update(b)
        if h.hexdigest()!=info['raw_database_sha256']:raise ValueError('Completed raw database checksum mismatch')
        for name,entry in retained.items():
            if z.getinfo(name).file_size>16*MIB:raise ValueError('Retained evidence document too large')
            body=z.read(name)
            if len(body)!=entry['bytes'] or sha(body)!=entry['sha256']:raise ValueError('Retained evidence checksum mismatch')
        return m


def mark_complete(cat,job,final):
    with cat.transaction():
        cat.db.execute("UPDATE jobs SET status='complete',completed_file=?,completed_sha256=? WHERE id=?",
            (final.relative_to(cat.root).as_posix(),digest(final),job['id']))
        cat.set('active_job',None)


def complete_job(cat,job,state,*,archive_suffix='.zip'):
    if archive_suffix not in ('.zip','.job.bin'):raise ValueError('Unsupported completed archive encoding')
    manifest=publish(state);source=(state.root/state.get('published_manifest')).parent
    check_manifest(source/'manifest.json')
    folder=cat.root/'completed';folder.mkdir(exist_ok=True)
    final=folder/(job['id']+archive_suffix);partial=folder/('.'+job['id']+archive_suffix+'.part')
    cat.budget.check((state.root/'state.sqlite3').stat().st_size+sum(p.stat().st_size for p in source.iterdir() if p.is_file())+MIB)
    if partial.exists():partial.unlink()  # Exact unpublished file for this job, never a source archive.
    try:
        with zipfile.ZipFile(partial,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=3,allowZip64=True) as z:
            # All raw events/feedback, metadata and provenance remain available to refilter.
            z.write(state.root/'state.sqlite3',arcname='raw/state.sqlite3')
            for p in source.iterdir():
                if p.is_file():z.write(p,arcname='dataset/'+p.name)
            retained={}
            if state.get('retain_incomplete'):
                from lb_etl.retention import README,inventory
                for name,body in {'raw/README.md':README.encode('utf-8'),
                                  'raw/RETENTION.json':json.dumps(inventory(state),ensure_ascii=False,indent=2).encode('utf-8')}.items():
                    z.writestr(name,body);retained[name]={'bytes':len(body),'sha256':sha(body)}
            z.writestr('JOB.json',json.dumps({'job':job,'lineage':cat.get('lineage'),
                        'users_qualified':manifest['users_qualified'],'raw_database_sha256':digest(state.root/'state.sqlite3'),
                        'retained_evidence_files':retained,
                        'dataset_complete_scope':'This cohort only; see coordinator for global completion'},ensure_ascii=False))
        verify_completed(partial,job,cat.get('lineage'))
        if final.exists():raise ValueError('Existing completed archive was not recovered; no overwrite')
        os.replace(partial,final)
        if hasattr(cat.budget,'published'):cat.budget.published(final)
        mark_complete(cat,job,final)
        return manifest
    finally:partial.unlink(missing_ok=True)


def process_job(cat,tick):
    active=cat.get('active_job')
    row=(cat.db.execute('SELECT * FROM jobs WHERE id=?',(active,)).fetchone() if active else
         cat.db.execute("SELECT * FROM jobs WHERE status='ready' ORDER BY id LIMIT 1").fetchone())
    if not row:return False
    if row['status']=='complete':
        with cat.transaction():cat.set('active_job',None)
        return True
    job=json.loads(row['data']);root=cat.root/'workers'/job['id']
    completed=cat.root/'completed'/(job['id']+'.zip')
    if completed.exists():
        verify_completed(completed,job,cat.get('lineage'));mark_complete(cat,job,completed)
        if root.exists() and root.resolve().parent==(cat.root/'workers').resolve():shutil.rmtree(root)
        return True
    with cat.transaction():cat.set('active_job',job['id'])
    budget=Budget(root,4*GIB,5*GIB);state=State(root,budget,2*GIB)
    original_progress=state.progress
    def progress(*args,**fields):
        original_progress(*args,**fields)
        tick(worker=state)
    state.progress=progress
    http=Http(cat.root/'api-cache',cat.budget,progress)
    try:
        materialize_job(cat,job,state)
        plan=state.get('plan');pinned=plan['sources']['listens']
        if not state.get('scan_done'):
            now=pin(http,pinned['url'])
            if any(now.get(k)!=pinned.get(k) for k in ('bytes','etag','last_modified')):raise ValueError('Pinned source changed; no cursor reset')
        scan.scan(state,http,pinned,inventory=Inventory(cat,pinned))
        metadata.enrich(state,http,release_limit=plan.get('release_checks',10),wikidata=plan.get('wikidata',False))
        complete_job(cat,job,state)
    finally:http.session.close();state.close()
    # All raw data is in the verified immutable completed ZIP. Remove only this
    # owned worker directory after coordinator commit, on the same runner thread.
    if root.resolve().parent==(cat.root/'workers').resolve() and root.name==job['id']:shutil.rmtree(root)
    cat.progress(phase='cohort_complete',last_completed_job=job['id'],status='running');tick()
    return True


def run(root,store,*,stage='auto',hours=10,max_new_users=None,max_jobs=None,checkpoint_seconds=180,progress_seconds=600):
    root,store=Path(root).resolve(),Path(store).resolve()
    if stage not in ('auto','users','process') or not 0<hours<=10:raise ValueError('Invalid stage/session duration')
    with writer_lock(root/'.runner'):
        cat=Catalog(root);deadline=time.monotonic()+hours*3600
        if cat.get('execution_engine') == 'single-pass/v1':
            cat.close()
            raise ValueError('Single-pass checkpoint requires the single-pass notebook; no cohort rescan allowed')
        saved=0;printed=0;active_state=None;last_saved=None
        def tick(*args,worker=None,force_progress=False,**kwargs):
            nonlocal saved,printed,active_state,last_saved
            if worker:active_state=worker
            if active_state is not None:
                try:active_state.db.in_transaction
                except sqlite3.ProgrammingError:active_state=None
            now=time.monotonic()
            if now>=deadline:raise SessionLimit('Session time budget reached; checkpoint follows')
            busy=cat.db.in_transaction or active_state is not None and active_state.db.in_transaction
            if not busy and now-saved>=checkpoint_seconds:
                current=cat.get('active_job');db=root/'workers'/current/'state.sqlite3' if current else None
                last_saved=snapshot(cat,store,active_database=db);saved=time.monotonic()
            if now-printed>=progress_seconds or force_progress:
                worker_view=active_state.view if active_state else {}
                view=cat.progress(phase='process' if cat.get('active_job') else 'users',
                    active_job=cat.get('active_job'),worker_phase=worker_view.get('phase'),
                    worker_scan_percent=worker_view.get('scan_percent'),worker_listens=worker_view.get('listens_stored'),
                    last_saved_file=last_saved.name if last_saved else None,status='running')
                print(json.dumps(view,ensure_ascii=False),flush=True);printed=now
        http=Http(root/'api-cache',cat.budget,lambda **kw:tick())
        users_done=jobs_done=0;stalled=0;code=0;problem=None
        try:
            while True:
                active_state=None
                tick()
                marker=committed_marker(cat)
                try:
                    cat.progress(status='running',last_error=None)
                    # Seal finished users before any new API work; pending cursor is excluded.
                    cat.seal_jobs(flush=False)
                    ready=cat.get('active_job') or cat.db.execute("SELECT 1 FROM jobs WHERE status='ready' LIMIT 1").fetchone()
                    pending=cat.db.execute("SELECT 1 FROM users WHERE status='pending' LIMIT 1").fetchone()
                    prefer_users=stage=='auto' and cat.get('auto_users_since_job',20)<20 and pending
                    if stage!='users' and ready and not prefer_users and (max_jobs is None or jobs_done<max_jobs):
                        process_job(cat,tick);active_state=None;jobs_done+=1
                        with cat.transaction():cat.set('auto_users_since_job',0)
                    elif stage!='process' and pending and (max_new_users is None or users_done<max_new_users):
                        collect_user(cat,http,tick);users_done+=1
                        with cat.transaction():cat.set('auto_users_since_job',cat.get('auto_users_since_job',20)+1)
                        # Alternate one newly completed cohort with one history job.
                        cat.seal_jobs(flush=False)
                    else:break
                    stalled=0
                except requests.RequestException as error:
                    status=getattr(getattr(error,'response',None),'status_code',None)
                    if status is not None and status not in (429,500,502,503,504):raise
                    after=committed_marker(cat)
                    stalled=stalled+1 if after==marker else 0
                    if stalled>=12:raise
                    delay=getattr(error,'retry_after_seconds',300)
                    cat.progress(status='waiting_for_source',last_error=str(error),retry_seconds=delay)
                    print(json.dumps({'event':'source_retry','retry_seconds':delay,'stalled':stalled,'error':str(error)}),flush=True)
                    active_state=None  # Closed worker remains on disk and is captured below.
                    pause(delay,lambda:tick())
            cat.seal_jobs()
        except SessionLimit:code=0
        except KeyboardInterrupt:code=130;problem='Stopped by user; last successful checkpoint retained'
        except (CapacityError,sqlite3.OperationalError) as error:code=4;problem=f'{type(error).__name__}: {error}'
        except Exception as error:code=3;problem=f'{type(error).__name__}: {error}'
        finally:
            active_state=None;http.session.close()
            current=cat.get('active_job');db=root/'workers'/current/'state.sqlite3' if current else None
            try:last_saved=snapshot(cat,store,active_database=db)
            except Exception as error:code=1;problem=(problem or '')+'; checkpoint: '+str(error)
            complete=not cat.db.execute("SELECT 1 FROM users WHERE status='pending' LIMIT 1").fetchone() and not cat.db.execute("SELECT 1 FROM jobs WHERE status!='complete' LIMIT 1").fetchone()
            summary=cat.progress(status='complete' if complete else 'stopped_capacity' if code==4 else 'failed' if code not in (0,130) else 'paused',
                last_error=problem,dataset_complete=complete,exit_code=code,last_saved_file=last_saved.name if last_saved else None,
                new_users_this_session=users_done,jobs_completed_this_session=jobs_done)
            atomic_json(store/'SHARDED_SESSION.json',summary)
            print(json.dumps(summary,ensure_ascii=False),flush=True);cat.close()
        return code


def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__);sub=ap.add_subparsers(dest='command',required=True)
    m=sub.add_parser('migrate');m.add_argument('--checkpoint',type=Path,required=True);m.add_argument('--root',type=Path,required=True);m.add_argument('--store',type=Path,required=True)
    m.add_argument('--resume-stage',type=Path,help='Resume only the exact owned unpublished migration from the same source')
    r=sub.add_parser('run');r.add_argument('--root',type=Path,required=True);r.add_argument('--store',type=Path,required=True)
    r.add_argument('--stage',choices=('auto','users','process'),default='auto');r.add_argument('--hours',type=float,default=10)
    r.add_argument('--max-new-users',type=int);r.add_argument('--max-jobs',type=int)
    a=ap.parse_args(argv)
    if a.command=='migrate':
        # Legacy transport is authenticated before expanding the one original DB.
        from tempfile import TemporaryDirectory
        import cloud
        with TemporaryDirectory(prefix='lb-shard-migrate-') as temporary:
            temp=Path(temporary);pairs=temp/'pair';cloud.import_bundle(a.checkpoint,pairs,max_bundle_bytes=3*GIB)
            marker=cloud.records(pairs)[0];database=temp/'source.sqlite3'
            if shutil.disk_usage(temp).free<marker['database_bytes']+6*GIB:raise ValueError('Migration disk reserve reached')
            with gzip.open(pairs/marker['file'],'rb') as f,database.open('xb') as out:shutil.copyfileobj(f,out,MIB)
            if database.stat().st_size!=marker['database_bytes'] or digest(database)!=marker['database_sha256']:raise ValueError('Source database checksum mismatch')
            report=migrate_database(database,a.root,source_marker=marker,resume_stage=a.resume_stage)
        cat=Catalog(a.root)
        try:path=snapshot(cat,a.store)
        finally:cat.close()
        print(json.dumps({'migration':report,'checkpoint':str(path)},ensure_ascii=False,indent=2));return 0
    return run(a.root,a.store,stage=a.stage,hours=a.hours,max_new_users=a.max_new_users,max_jobs=a.max_jobs)


if __name__=='__main__':raise SystemExit(main())

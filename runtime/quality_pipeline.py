"""Resume retained evidence, complete one user at a time, stop at verified target."""
from datetime import datetime,timezone,timedelta
import json
from pathlib import Path
import shutil
import sqlite3
import time

import requests

import single_pass
import sharded_pipeline as cohorts
from lb_etl import bulk,metadata,shared_history as history,single_checkpoint as cp,segmented
from lb_etl import quality_history as qh,quality_spec as spec,quality_export as qe
from lb_etl.dump import pin
from lb_etl.io import GIB,MIB,CapacityError,atomic_json,writer_lock,pause,utcnow
from lb_etl.shards import Catalog,digest
from lb_etl.state import State


def install(cat,*,target=5000,min_tracks=1):
    if type(target) is not int or not 1<=target<=100000:raise ValueError('Invalid user target')
    contract=spec.make(min_tracks=min_tracks);old=cat.get('quality_policy')
    if old and old!=contract:raise ValueError('Quality rules changed; explicit separate derivation required, no source reset')
    qh.enable(cat)
    evidence=qh.validate_source(cat.get('history_source') or cat.get('plan')['sources']['listens'])
    accepted=cat.db.execute('SELECT COUNT(*) FROM quality_outputs WHERE accepted=1').fetchone()[0]
    if target<accepted:raise ValueError('Target is below already verified users; no implicit trimming')
    with cat.transaction():
        cat.set('quality_policy',contract);cat.set('quality_target',target)
        cat.set('quality_source_contract',evidence)
        cat.set('storage_layout',segmented.STORAGE);cat.set('retain_incomplete',True)


def prepare(root,store,inputs,*,target=5000,min_tracks=1,with_demographics=False):
    summary=single_pass.prepare(root,store,inputs,first_run=False,with_demographics=with_demographics,bulk=True,partitioned=True,quality=True)
    cat=Catalog(root,max_bytes=segmented.WORKSPACE_LIMIT,max_control_bytes=GIB)
    try:
        install(cat,target=target,min_tracks=min_tracks)
        marker=cp.snapshot(cat,store)
        summary=progress(cat,phase='quality_prepared',status='ready',last_saved_manifest=marker.relative_to(Path(store).parent).as_posix())
        print(json.dumps(summary,ensure_ascii=False),flush=True)
    finally:cat.close()
    return summary


def progress(cat,**fields):
    counts=dict(cat.db.execute('SELECT status,COUNT(*) FROM quality_users GROUP BY status'))
    accepted=cat.db.execute('SELECT COUNT(*) FROM quality_outputs WHERE accepted=1').fetchone()[0]
    target=cat.get('quality_target')
    cursor=cat.get('shared_scan:scan_cursor') or {}
    source=cat.get('history_source') or cat.get('plan')['sources']['listens']
    return cat.progress(**{**segmented.usage(cat),
        'time_vn':datetime.now(timezone(timedelta(hours=7))).strftime('%d/%m %H:%M:%S'),
        'quality_target':target,'quality_users_accepted':accepted,'quality_percent':100*accepted/target,
        'quality_user_statuses':counts,'dataset_complete':accepted>=target,'target_reached':accepted>=target,
        'source_scan_complete':bool(cat.get('shared_scan:scan_done')),
        'source_index_complete':bool(cat.get('quality_source_index_done')),
        'source_index_percent':100*cat.get('quality_source_index_cursor',0)/source['bytes'],
        'global_scan_percent':100 if cat.get('shared_scan:scan_done') else 100*cursor.get('tar_offset',0)/source['bytes'],
        'history_observations':cat.get('shared_scan:listens_stored_count',0),**fields})


def next_user(cat,*,allow_expensive=False):
    active=cat.get('active_quality_user')
    if active is not None:return cat.db.execute('SELECT * FROM quality_users WHERE numeric_id=?',(active,)).fetchone()
    # Preference, not a final eligibility condition: avoid exhausting a session
    # on million-event accounts while more ordinary users remain unread.
    return cat.db.execute('''SELECT * FROM quality_users WHERE status='ready' AND (? OR observations<=50000)
        ORDER BY CASE WHEN observations BETWEEN 100 AND 20000 THEN 0 ELSE 1 END,
        CAST(mapped_observations AS REAL)/MAX(observations,1) DESC,observations,numeric_id LIMIT 1''',(int(allow_expensive),)).fetchone()


def job_for(cat,user):
    name=user['name']
    return {'id':'quality-user-'+str(user['numeric_id']),'users':[name],
            'parts':[dict(r) for r in cat.db.execute('SELECT * FROM parts WHERE user_name=? ORDER BY id',(name,))],
            'bulk_part_ids':[r[0] for r in cat.db.execute('SELECT part_id FROM bulk_feedback_index WHERE name=? ORDER BY part_id',(name,))]}


def finish_user(cat,user,path,result):
    uid=user['numeric_id'];relative='quality-completed/'+path.name
    with cat.transaction():
        cat.db.execute('INSERT INTO quality_outputs VALUES (?,?,?,?,?,?)',(uid,relative,path.stat().st_size,digest(path),int(result['qualified']),result['complete_tracks']))
        cat.db.execute('UPDATE quality_users SET status=?,complete_tracks=? WHERE numeric_id=?',
                       ('accepted' if result['qualified'] else 'rejected_metadata',result['complete_tracks'],uid))
        cat.set('active_quality_user',None)


def process_user(cat,http,tick,user):
    uid=user['numeric_id'];contract=cat.get('quality_policy')
    already=cat.db.execute('SELECT * FROM quality_outputs WHERE numeric_id=?',(uid,)).fetchone()
    if already:
        qe.verify(history.authenticated(cat,already['file'],already['sha256']),cat.get('lineage'),contract,uid)
        with cat.transaction():cat.set('active_quality_user',None)
        return
    relative='quality-completed/user-'+str(uid)+'.quality.bin';local=cat.root/relative
    mounts=getattr(cat,'_input_mounts',None)
    if mounts is None and (cat.root/segmented.MOUNTS).exists():
        mounts=json.loads((cat.root/segmented.MOUNTS).read_text(encoding='utf-8'));cat._input_mounts=mounts
    if local.exists() or relative in (mounts or {}).get('files',{}):
        path=local if local.exists() else history.authenticated(cat,relative,mounts['files'][relative]['sha256'])
        result=qe.verify(path,cat.get('lineage'),contract,uid);finish_user(cat,user,path,result);return
    with cat.transaction():
        cat.set('active_quality_user',uid);cat.db.execute("UPDATE quality_users SET status='processing' WHERE numeric_id=?",(uid,))
    root=cat.root/'quality-workers'/('user-'+str(uid))
    state=State(root,single_pass.WorkerBudget(root,cat),6*GIB)
    original=state.progress
    def notify(*args,**kw):original(*args,**kw);tick(worker=state)
    state.progress=notify
    try:
        cohorts.materialize_job(cat,job_for(cat,user),state)
        with state.transaction():state.set('retain_incomplete',True);state.set('quality_derivation_policy',contract)
        bulk.materialize(cat,job_for(cat,user),state)
        cat.view.update(phase='quality_user_history',current_quality_user=user['name'])
        qh.materialize(cat,user,state,tick)
        metadata.resolve_local_msids(state);bulk.fill_feedback_mapping_gaps(state,http)
        cat.view['phase']='quality_user_metadata'
        plan=state.get('plan');metadata.enrich(state,http,release_limit=plan.get('release_checks',10),wikidata=plan.get('wikidata',False))
        cat.view['phase']='quality_user_export'
        path,result=qe.archive(state,cat,user,contract,tick)
        finish_user(cat,user,path,result)
    finally:state.close()
    if root.resolve().parent==(cat.root/'quality-workers').resolve() and root.name=='user-'+str(uid):shutil.rmtree(root)
    tick()


def run(root,store,*,hours=10,checkpoint_seconds=180,progress_seconds=600,max_members=None,max_users=None):
    if not 0<hours<=10:raise ValueError('Session hours must be <=10')
    root,store=Path(root).resolve(),Path(store).resolve()
    if root.parent!=store.parent or root==store:raise ValueError('Keep workspace and checkpoints in one saved Output')
    with writer_lock(root/'.runner'):
        cat=Catalog(root,max_bytes=segmented.WORKSPACE_LIMIT,max_control_bytes=GIB)
        qh.enable(cat)
        if not cat.get('quality_policy'):cat.close();raise ValueError('Run quality prepare first')
        deadline=time.monotonic()+hours*3600;saved=printed=float('-inf');active=None;last_saved=None
        cat.view.update(status='running',rollover_required=False,last_error=None)
        def tick(*args,worker=None,**kw):
            nonlocal saved,printed,active,last_saved
            if worker is not None:active=worker
            if active is not None:
                try:active.db.in_transaction
                except sqlite3.ProgrammingError:active=None
            now=time.monotonic();busy=cat.db.in_transaction or active is not None and active.db.in_transaction
            if now>=deadline:raise cohorts.SessionLimit('Session time limit')
            if not busy and now-saved>=checkpoint_seconds:
                last_saved=cp.snapshot(cat,store);saved=time.monotonic();cat.view['last_saved_at_utc']=utcnow()
                bulk.garbage_collect_sources(cat,store)
            if not busy and segmented.stop_for_rollover(cat):
                cat.view['rollover_required']=True;raise cohorts.SessionLimit('Save Output and attach all prior dependencies')
            if now-printed>=progress_seconds:
                view=active.view if active is not None else {}
                s=progress(cat,worker_phase=view.get('phase'),recordings_checked=view.get('recordings_checked'),artists_checked=view.get('artists_checked'),
                    last_saved_manifest=last_saved.relative_to(store.parent).as_posix() if last_saved else None)
                print(json.dumps(s,ensure_ascii=False),flush=True);printed=time.monotonic()
        http=single_pass.MetadataHttp(cat,lambda **kw:tick());code=0;problem=None;members=processed=stalled=0;source_pinned=False
        try:
            while True:
                active=None;tick()
                if cat.db.execute('SELECT COUNT(*) FROM quality_outputs WHERE accepted=1').fetchone()[0]>=cat.get('quality_target'):break
                marker=committed(cat)
                try:
                    cat.view.update(status='running',last_error=None)
                    pending=cat.db.execute("SELECT 1 FROM users WHERE status='pending' LIMIT 1").fetchone()
                    if pending:
                        if cat.get('history_universe_sha256'):raise ValueError('Frozen user universe cannot add pending accounts')
                        cat.view['phase']='quality_finish_legacy_users'
                        if not cat.get('bulk_sources_ready'):bulk.prepare_sources(cat,http,tick)
                        name=cat.db.execute("SELECT name FROM users WHERE status='pending' ORDER BY name LIMIT 1").fetchone()[0]
                        cohorts.collect_user(cat,http,tick,**bulk.user_options(cat,name));continue
                    history.freeze_users(cat)
                    if not source_pinned:
                        pinned=cat.get('history_source');seen=pin(http,pinned['url'])
                        if any(seen.get(k)!=pinned.get(k) for k in ('bytes','etag','last_modified')):raise ValueError('Pinned source changed; no reset')
                        source_pinned=True
                    if not cat.get('shared_scan:scan_done') and not cat.get('quality_source_index_done'):
                        cat.view['phase']='quality_source_index'
                        qh.index_source(cat,http,tick,max_members=1);continue
                    qh.index_parts(cat,http,tick)
                    user=next_user(cat,allow_expensive=bool(cat.get('shared_scan:scan_done')))
                    if user:
                        if max_users is not None and processed>=max_users:break
                        process_user(cat,http,tick,user);processed+=1
                    elif cat.get('shared_scan:scan_done'):break
                    else:
                        if max_members is not None and members>=max_members:break
                        cat.view['phase']='quality_source_history'
                        history.scan_all(cat,http,tick,max_members=1,inventory=cohorts.Inventory(cat,cat.get('history_source')))
                        members+=1
                    stalled=0
                except requests.RequestException as error:
                    status=getattr(getattr(error,'response',None),'status_code',None)
                    if status is not None and status not in (429,500,502,503,504):raise
                    stalled=stalled+1 if marker==committed(cat) else 0
                    if stalled>=12:raise
                    delay=getattr(error,'retry_after_seconds',300)
                    cat.view.update(status='waiting_for_source',last_error=str(error));active=None
                    print(json.dumps({'event':'source_retry','seconds':delay,'reason':str(error),'stalled':stalled}),flush=True)
                    pause(delay,lambda:tick())
        except cohorts.SessionLimit:code=0
        except KeyboardInterrupt:code=130;problem='Stopped; committed evidence/checkpoint retained'
        except (CapacityError,sqlite3.OperationalError) as error:code=4;problem=str(error)
        except Exception as error:code=3;problem=type(error).__name__+': '+str(error)
        finally:
            active=None;http.session.close()
            try:last_saved=cp.snapshot(cat,store)
            except Exception as error:code=1;problem=(problem or '')+'; checkpoint: '+str(error)
            done=cat.db.execute('SELECT COUNT(*) FROM quality_outputs WHERE accepted=1').fetchone()[0]>=cat.get('quality_target')
            status='failed' if code not in (0,130,4) else 'complete' if done else 'rollover_required' if cat.view.get('rollover_required') else 'stopped_capacity' if code==4 else 'source_exhausted_below_target' if cat.get('shared_scan:scan_done') and not next_user(cat,allow_expensive=True) else 'paused'
            s=progress(cat,status=status,exit_code=code,last_error=problem,last_saved_manifest=last_saved.relative_to(store.parent).as_posix() if last_saved else None)
            atomic_json(store/'QUALITY_SESSION.json',s)
            outputs=[dict(r) for r in cat.db.execute('SELECT * FROM quality_outputs WHERE accepted=1 ORDER BY numeric_id')]
            atomic_json(store/'QUALITY_DATASET.json',{'format':'listenbrainz-quality-dataset/v1','target':cat.get('quality_target'),'users_verified':len(outputs),
                'target_reached':done,'source_scan_complete':bool(cat.get('shared_scan:scan_done')),'lineage':cat.get('lineage'),
                'derivation_policy':cat.get('quality_policy'),'outputs':outputs,'dependencies':'SINGLE_PASS.json files + external_files; keep all supplying Outputs'})
            print(json.dumps(s,ensure_ascii=False),flush=True);cat.close()
        return code


def committed(cat):
    return (single_pass.committed(cat),
            cat.get('quality_source_index_cursor'),cat.get('quality_source_index_done'),
            cat.db.execute('SELECT COUNT(*) FROM quality_indexed_parts').fetchone()[0],
            cat.db.execute('SELECT COUNT(*) FROM quality_outputs').fetchone()[0],
            cat.get('active_quality_user'))

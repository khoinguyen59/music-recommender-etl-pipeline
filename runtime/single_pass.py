"""Kaggle runner: candidates -> one shared history scan -> local cohort exports."""
from contextlib import closing
from datetime import datetime,timezone,timedelta
import gzip
import json
import os
from pathlib import Path
import shutil
import sqlite3
import time
from urllib.parse import urlsplit
import uuid
import zipfile

import requests

from lb_etl import metadata,policy,bulk as bulk_data
from lb_etl.dump import pin
from lb_etl.io import Budget,CapacityError,GIB,MIB,Http,UnexpectedResponse,atomic_json,pause,sha,writer_lock,utcnow,regular_files
from lb_etl.profiles import valid_id
from lb_etl.shards import Catalog,digest,restore_bundle
from lb_etl import shared_history as history,single_checkpoint as checkpoint
from lb_etl import segmented
from lb_etl.state import State
import sharded_pipeline as cohorts
import sharded_kaggle


class MetadataHttp(Http):
    """Persist successful metadata API representations across all cohorts/sessions."""
    def __init__(self,cat,heartbeat):
        super().__init__(cat.root/'api-cache',cat.budget,heartbeat);self.cat=cat
    def cached(self,url,params=None,*,method='GET',text=False,max_bytes=4_000_000):
        shared=not text and method=='GET' and urlsplit(url).netloc in ('musicbrainz.org','www.wikidata.org')
        if not shared:return super().cached(url,params,method=method,text=text,max_bytes=max_bytes)
        key=sha(json.dumps([url,params,method],sort_keys=True).encode())
        found=self.cat.db.execute('SELECT * FROM shared_responses WHERE key=?',(key,)).fetchone()
        if found:
            path=history.authenticated(self.cat,found['file'],found['sha256'])
            with gzip.open(path,'rb') as f:
                body=f.read(16*MIB+1)
            if len(body)>16*MIB:raise ValueError('Shared metadata response exceeds bound')
            saved=json.loads(body);self.cache_hits+=1;return saved['data'],saved['source']
        data,source=super().cached(url,params,method=method,text=text,max_bytes=max_bytes)
        path=urlsplit(url).path
        if not isinstance(data,dict) or (urlsplit(url).netloc=='musicbrainz.org' and '/ws/2/' in path and not valid_id(data.get('id'))):
            self.invalidate_cached(url,params,method=method)
            raise UnexpectedResponse('Metadata JSON has no valid entity identity; response not retained',retry_after_seconds=30)
        body=json.dumps({'data':data,'source':source},ensure_ascii=False).encode()
        if len(body)>16*MIB:raise ValueError('Shared metadata representation exceeds bound')
        folder=self.cat.root/'metadata-parts';folder.mkdir(exist_ok=True)
        ident=sha(body);target=folder/(ident+'.metadata.bin');temp=folder/('.write-'+uuid.uuid4().hex+'.part')
        self.cat.budget.check(len(body)+MIB)
        try:
            if not target.exists():
                with temp.open('xb') as raw:
                    with gzip.GzipFile(fileobj=raw,mode='wb',filename='',mtime=0,compresslevel=1) as out:out.write(body)
                    raw.flush();os.fsync(raw.fileno())
                os.replace(temp,target)
            with gzip.open(target,'rb') as f:
                if f.read(16*MIB+1)!=body:raise ValueError('Metadata orphan content mismatch')
            self.cat.budget.published(target)
            with self.cat.transaction():
                self.cat.db.execute('INSERT INTO shared_responses VALUES (?,?,?,?)',
                    (key,target.relative_to(self.cat.root).as_posix(),target.stat().st_size,digest(target)))
            # The durable representation is now referenced. Drop only its exact
            # derivative HTTP cache key, avoiding two metadata copies per request.
            self.invalidate_cached(url,params,method=method)
        finally:temp.unlink(missing_ok=True)
        return data,source

    def prune_cache(self,max_bytes=128*MIB):
        super().prune_cache(max_bytes)
        folder=self.root/'http-cache'
        if not folder.exists():return
        files=[(p,info) for p,info in regular_files(folder,recursive=False) if Path(p).suffix=='.json']
        # Many tiny listen-count responses can stay below the byte limit while
        # making every disk-budget check expensive. Bound the inode count too.
        for path,info in sorted(files,key=lambda row:row[1].st_mtime)[:-2048]:Path(path).unlink()


class WorkerBudget(Budget):
    """Admission checks cover both this worker and the whole saved workspace."""
    def __init__(self,root,cat):
        super().__init__(root,8*GIB,5*GIB);self.cat=cat
    def check(self,growth=0):
        super().check(growth);self.cat.budget.check(growth)


def prepare(root,store,inputs,*,first_run=False,with_demographics=False,bulk=False,partitioned=False,quality=False):
    root,store,inputs=(Path(p).resolve() for p in (root,store,inputs))
    if root.parent!=store.parent or root==store:raise ValueError('Use sibling workspace/checkpoints inside one saved Output folder')
    root.parent.mkdir(parents=True,exist_ok=True)
    expected=policy.make_policy('demographic' if with_demographics else 'interactions',include_hates=True)
    action='continued_existing_single_pass_workspace'
    if not (root/'control.sqlite3').exists():
        choices=[]
        for origin in (inputs,store):
            if not origin.exists():continue
            for p in origin.rglob('SINGLE_PASS.json'):
                if p.is_symlink() or '.building-' in str(p) or p.stat().st_size>64*MIB:continue
                try:
                    m=json.loads(p.read_text(encoding='utf-8'))
                    if m.get('format') in (checkpoint.FORMAT,checkpoint.LEGACY_FORMAT,segmented.FORMAT,segmented.QUALITY_FORMAT):choices.append((m['created_at_utc'],'quality' if m['format']==segmented.QUALITY_FORMAT else 'segmented' if m['format']==segmented.FORMAT else 'single',p,m['lineage']))
                except (KeyError,ValueError,OSError):continue
            for pattern in ('single-pass-output-*.zip','results*.zip'):
                for p in origin.rglob(pattern):
                    if p.is_symlink():continue
                    try:
                        with zipfile.ZipFile(p) as archive:
                            for entry in archive.infolist():
                                if not entry.filename.endswith('/SINGLE_PASS.json') or entry.file_size>64*MIB:continue
                                m=json.loads(archive.read(entry.filename))
                                if m.get('format') in (checkpoint.FORMAT,checkpoint.LEGACY_FORMAT,segmented.FORMAT,segmented.QUALITY_FORMAT):
                                    choices.append((m['created_at_utc'],'segmented_zip' if m['format'] in (segmented.FORMAT,segmented.QUALITY_FORMAT) else 'single_zip',(p,entry.filename),m['lineage']))
                    except (KeyError,ValueError,OSError,zipfile.BadZipFile):continue
        for _,kind,p,m in sharded_kaggle.candidates(inputs)+sharded_kaggle.candidates(store):
            choices.append((m['created_at_utc'],kind,p,m['lineage']))
        if len(choices)>256:raise ValueError('Attach only recent checkpoint versions')
        if len({c[3] for c in choices})>1:raise ValueError('Different lineages attached; no automatic merge')
        if choices:
            restored=False
            for _,kind,p,_ in sorted(choices,key=lambda r:r[0],reverse=True):
                try:
                    if kind=='segmented_zip':raise ValueError('Extract the latest v3 Output ZIP keeping its directory tree, attach its payloads and all prior required Outputs; no rollback')
                    if kind=='quality' and not quality:raise ValueError('Use the quality-users notebook; refusing downgrade')
                    if kind=='segmented' and not partitioned:raise ValueError('Use the segmented v3 notebook; no downgrade')
                    if kind in ('segmented','quality') or kind=='single' and partitioned:segmented.restore(p,root,inputs,expected_policy=expected)
                    elif kind=='single':checkpoint.restore(p,root,expected_policy=expected)
                    elif kind=='single_zip':checkpoint.restore_zip(p[0],p[1],root,expected_policy=expected)
                    elif kind=='zip':restore_bundle(p,root,expected_policy=expected)
                    else:sharded_kaggle.restore_expanded(p,root,expected)
                    action='restored_segmented_checkpoint' if partitioned and kind in ('single','segmented','quality') else 'restored_single_pass_checkpoint' if kind in ('single','single_zip') else 'imported_sharded_checkpoint_without_reset'
                    restored=True;break
                except (OSError,ValueError,sqlite3.Error,zipfile.BadZipFile) as error:
                    if kind in ('segmented','segmented_zip','quality') or partitioned:raise ValueError('Latest checkpoint unavailable; attach all required Outputs; refusing rollback: '+str(error)) from error
                    print('Invalid checkpoint, trying previous:',type(error).__name__,str(error),flush=True)
            if not restored:raise ValueError('No valid checkpoint restored; Inputs retained, collection not restarted')
        elif first_run and not any(inputs.rglob('checkpoint*')) and not any(inputs.rglob('SINGLE_PASS.json')) and not any(inputs.rglob('SHARDED.json')) and not (store.exists() and any(store.iterdir())):
            cohorts.initial_catalog(root,with_demographics);action='initialized_new_single_pass_collection'
        else:raise ValueError('Missing checkpoint: Add Input with migrated sharded ZIP or entire saved single-pass Output; keep FIRST_RUN=False')
    cat=Catalog(root,max_bytes=segmented.WORKSPACE_LIMIT if partitioned else checkpoint.WORKSPACE_LIMIT,max_control_bytes=GIB if bulk else 512*MIB)
    try:
        if cat.get('quality_policy') and not quality:raise ValueError('Use the quality-users notebook; no downgrade')
        if cat.get('plan')['policy']!=expected:raise ValueError('Checkpoint policy mismatch; no reset')
        history.enable(cat)
        if partitioned:
            with cat.transaction():
                cat.set('storage_layout',segmented.STORAGE);cat.set('retain_incomplete',True)
        elif cat.get('storage_layout')==segmented.STORAGE:raise ValueError('Use the segmented v3 notebook; no downgrade')
        if bulk:
            with cat.transaction():cat.set('bulk_first_enabled',True)
        elif cat.get('bulk_first_enabled'):raise ValueError('Bulk checkpoint requires the bulk Kaggle notebook; no downgrade')
        if partitioned:
            for relative,expected_hash in checkpoint.references(cat.db).items():
                history.authenticated(cat,relative,expected_hash)
            source=cat.get('history_source') or cat.get('plan')['sources'].get('listens') or {}
            cursor=cat.get('shared_scan:scan_cursor') or {}
            cat.view.update(history_observations=cat.get('shared_scan:listens_stored_count',0),
                global_scan_done=cat.get('shared_scan:scan_done',False),
                global_scan_percent=100 if cat.get('shared_scan:scan_done') else 100*cursor.get('tar_offset',0)/source['bytes'] if source.get('bytes') else 0)
        summary=cat.progress(status='ready',phase='prepared',action=action,execution_engine=history.ENGINE,
            **(segmented.usage(cat) if partitioned else {}))
        print(json.dumps(summary,ensure_ascii=False),flush=True)
    finally:cat.close()
    return summary


def process_job(cat,http,tick):
    if not cat.get('shared_scan:scan_done'):raise ValueError('Global scan must finish before local history processing')
    active=cat.get('active_job')
    row=cat.db.execute('SELECT * FROM jobs WHERE id=?',(active,)).fetchone() if active else cat.db.execute("SELECT * FROM jobs WHERE status='ready' ORDER BY id LIMIT 1").fetchone()
    if not row:return False
    if row['status']=='complete':
        with cat.transaction():cat.set('active_job',None)
        return True
    job=json.loads(row['data']);root=cat.root/'workers'/job['id']
    suffix='.job.bin' if cat.get('bulk_first_enabled') else '.zip'
    completed=cat.root/'completed'/(job['id']+suffix)
    legacy=cat.root/'completed'/(job['id']+'.zip')
    if not completed.exists() and legacy.exists():completed=legacy
    mounts=getattr(cat,'_input_mounts',None)
    if mounts is None and (cat.root/segmented.MOUNTS).exists():
        mounts=json.loads((cat.root/segmented.MOUNTS).read_text(encoding='utf-8'));cat._input_mounts=mounts
    for candidate_suffix in ('.job.bin','.zip'):
        relative='completed/'+job['id']+candidate_suffix
        if not completed.exists() and relative in (mounts or {}).get('files',{}):
            info=mounts['files'][relative];completed=history.authenticated(cat,relative,info['sha256'])
    if completed.exists():
        cohorts.verify_completed(completed,job,cat.get('lineage'))
        relative='completed/'+completed.name
        with cat.transaction():
            cat.db.execute("UPDATE jobs SET status='complete',completed_file=?,completed_sha256=? WHERE id=?",(relative,digest(completed),job['id']))
            cat.set('active_job',None)
        if root.exists() and root.resolve().parent==(cat.root/'workers').resolve():shutil.rmtree(root)
        return True
    with cat.transaction():cat.set('active_job',job['id'])
    budget=WorkerBudget(root,cat);state=State(root,budget,6*GIB)
    original=state.progress
    def progress(*args,**kw):original(*args,**kw);tick(worker=state)
    state.progress=progress
    try:
        cohorts.materialize_job(cat,job,state)
        if cat.get('retain_incomplete'):
            with state.transaction():state.set('retain_incomplete',True)
        if job.get('bulk_part_ids'):bulk_data.materialize(cat,job,state)
        state.snapshot('history_import',status='running')
        history.materialize_history(cat,job,state,tick)
        if cat.get('bulk_first_enabled'):
            metadata.resolve_local_msids(state)
            bulk_data.fill_feedback_mapping_gaps(state,http)
        plan=state.get('plan')
        metadata.enrich(state,http,release_limit=plan.get('release_checks',10),wikidata=plan.get('wikidata',False))
        cohorts.complete_job(cat,job,state,archive_suffix=suffix)
    finally:state.close()
    if root.resolve().parent==(cat.root/'workers').resolve() and root.name==job['id']:shutil.rmtree(root)
    cat.view.update(phase='cohort_complete',last_completed_job=job['id'])
    tick();return True


def committed(cat):
    return (cohorts.committed_marker(cat),cat.get('shared_scan:scan_cursor'),cat.get('shared_scan:scan_done'),
            cat.db.execute("SELECT COUNT(*) FROM jobs WHERE status='complete'").fetchone()[0],
            cat.db.execute('SELECT COUNT(*) FROM shared_responses').fetchone()[0],
            [tuple(r) for r in cat.db.execute('SELECT id,downloaded,cursor,processed FROM bulk_sources ORDER BY id')])


def run(root,store,*,stage='auto',hours=10,max_new_users=None,max_jobs=None,max_batches=None,
        checkpoint_seconds=180,progress_seconds=600,bulk=False,partitioned=False):
    if stage not in ('auto','users','history','process') or not 0<hours<=10:raise ValueError('Invalid stage/session hours')
    root,store=Path(root).resolve(),Path(store).resolve()
    if root.parent!=store.parent or root==store:raise ValueError('Keep workspace and checkpoints in one saved Output')
    with writer_lock(root/'.runner'):
        cat=Catalog(root,max_bytes=segmented.WORKSPACE_LIMIT if partitioned else checkpoint.WORKSPACE_LIMIT,max_control_bytes=GIB if bulk else 512*MIB);history.enable(cat)
        if cat.get('quality_policy'):
            cat.close();raise ValueError('Use quality_pipeline.run for this checkpoint')
        if bool(cat.get('storage_layout')==segmented.STORAGE)!=bool(partitioned):
            cat.close();raise ValueError('Storage layout mismatch; use matching notebook, no reset')
        if cat.get('bulk_first_enabled') and not bulk:
            cat.close();raise ValueError('Use the bulk notebook to resume this checkpoint')
        if bulk:
            with cat.transaction():cat.set('bulk_first_enabled',True)
        cat.view.update(status='running')
        deadline=time.monotonic()+hours*3600;saved=printed=float('-inf');active_state=None;last_saved=None
        def tick(*args,worker=None,**kw):
            nonlocal saved,printed,active_state,last_saved
            if worker:active_state=worker
            if active_state is not None:
                try:active_state.db.in_transaction
                except sqlite3.ProgrammingError:active_state=None
            now=time.monotonic()
            if now>=deadline:raise cohorts.SessionLimit('Session budget reached')
            busy=cat.db.in_transaction or active_state is not None and active_state.db.in_transaction
            if not busy and now-saved>=checkpoint_seconds:
                last_saved=checkpoint.snapshot(cat,store);saved=time.monotonic();cat.view['last_saved_at_utc']=utcnow()
                if bulk:bulk_data.garbage_collect_sources(cat,store)
            if partitioned and not busy and segmented.stop_for_rollover(cat):
                cat.view['rollover_required']=True
                raise cohorts.SessionLimit('Save this Output and attach all dependent Outputs to the next session')
            if now-printed>=progress_seconds:
                view=active_state.view if active_state else {}
                summary=cat.progress(status=cat.view.get('status','running'),execution_engine=history.ENGINE,
                    time_vn=datetime.now(timezone(timedelta(hours=7))).strftime('%d/%m %H:%M:%S'),
                    global_scan_done=cat.get('shared_scan:scan_done',False),
                    history_observations=cat.get('shared_scan:listens_stored_count',0),
                    global_scan_percent=100 if cat.get('shared_scan:scan_done') else cat.view.get('global_scan_percent',0),
                    worker_phase=view.get('phase'),worker_listens=view.get('listens_stored'),
                    recordings_checked=view.get('recordings_checked'),artists_checked=view.get('artists_checked'),
                    last_saved_manifest=str(last_saved.relative_to(store.parent)) if last_saved else None)
                if partitioned:summary.update(segmented.usage(cat));atomic_json(cat.root/'progress.json',summary)
                print(json.dumps(summary,ensure_ascii=False),flush=True);printed=time.monotonic()
        http=MetadataHttp(cat,lambda **kw:tick());users_done=jobs_done=stalled=0;code=0;problem=None
        try:
            while True:
                active_state=None;tick();marker=committed(cat)
                try:
                    cat.view.update(status='running',last_error=None)
                    if bulk and not cat.get('bulk_sources_ready'):
                        bulk_data.prepare_sources(cat,http,tick)
                    pending=cat.db.execute("SELECT 1 FROM users WHERE status='pending' LIMIT 1").fetchone()
                    if pending:
                        if stage not in ('auto','users'):raise ValueError('Finish pending users first; history universe is not frozen')
                        if max_new_users is not None and users_done>=max_new_users:break
                        cat.view.update(phase='users',last_error=None)
                        options=bulk_data.user_options(cat,cat.db.execute("SELECT name FROM users WHERE status='pending' ORDER BY name LIMIT 1").fetchone()[0]) if bulk else {}
                        cohorts.collect_user(cat,http,tick,**options);users_done+=1
                        if users_done%20==0:cat.seal_jobs(flush=False)
                    elif stage=='users':break
                    elif not cat.get('shared_scan:scan_done'):
                        if stage=='process':raise ValueError('Global history scan is incomplete; run auto/history first')
                        history.freeze_users(cat)
                        http.prune_cache(0)  # Regenerable API cache; raw feedback parts remain untouched.
                        pinned=cat.get('history_source');observed=pin(http,pinned['url'])
                        if any(observed.get(k)!=pinned.get(k) for k in ('bytes','etag','last_modified')):raise ValueError('Pinned dump changed; no cursor reset')
                        cat.view.update(phase='global_history',last_error=None)
                        done=history.scan_all(cat,http,tick,max_batches=max_batches)
                        if not done:break
                    elif stage=='history':break
                    elif max_jobs is not None and jobs_done>=max_jobs:break
                    else:
                        cat.view.update(phase='local_processing',last_error=None)
                        if not process_job(cat,http,tick):break
                        active_state=None;jobs_done+=1
                    stalled=0
                except requests.RequestException as error:
                    status=getattr(getattr(error,'response',None),'status_code',None)
                    if status is not None and status not in (429,500,502,503,504):raise
                    stalled=stalled+1 if committed(cat)==marker else 0
                    if stalled>=12:raise
                    delay=getattr(error,'retry_after_seconds',300)
                    cat.view.update(status='waiting_for_source',last_error=str(error))
                    print(json.dumps({'event':'source_retry','stalled':stalled,'retry_seconds':delay,'error':str(error)}),flush=True)
                    active_state=None;pause(delay,lambda:tick())
            cat.seal_jobs()
        except cohorts.SessionLimit:code=0
        except KeyboardInterrupt:code=130;problem='Stopped; last successful checkpoint retained'
        except (CapacityError,sqlite3.OperationalError) as error:code=4;problem=f'{type(error).__name__}: {error}'
        except Exception as error:code=3;problem=f'{type(error).__name__}: {error}'
        finally:
            active_state=None;http.session.close()
            try:
                last_saved=checkpoint.snapshot(cat,store)
                if bulk:bulk_data.garbage_collect_sources(cat,store)
            except Exception as error:code=1;problem=(problem or '')+'; checkpoint: '+str(error)
            complete=not cat.db.execute("SELECT 1 FROM users WHERE status='pending' LIMIT 1").fetchone() and bool(cat.get('shared_scan:scan_done')) and not cat.db.execute("SELECT 1 FROM jobs WHERE status!='complete' LIMIT 1").fetchone()
            summary=cat.progress(status='failed' if code not in (0,130,4) else 'complete' if complete else 'rollover_required' if cat.view.get('rollover_required') else 'stopped_capacity' if code==4 else 'paused',
                time_vn=datetime.now(timezone(timedelta(hours=7))).strftime('%d/%m %H:%M:%S'),
                execution_engine=history.ENGINE,global_scan_done=cat.get('shared_scan:scan_done',False),
                history_observations=cat.get('shared_scan:listens_stored_count',0),dataset_complete=complete,exit_code=code,
                last_error=problem,last_saved_manifest=str(last_saved.relative_to(store.parent)) if last_saved else None,
                new_users_this_session=users_done,jobs_completed_this_session=jobs_done)
            if partitioned:summary.update(segmented.usage(cat))
            atomic_json(store/'SINGLE_PASS_SESSION.json',summary)
            print(json.dumps(summary,ensure_ascii=False),flush=True);cat.close()
        return code

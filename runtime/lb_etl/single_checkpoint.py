"""Incremental directory checkpoints for Kaggle saved Outputs.

Immutable data already lives in Output: checkpointing copies only SQLite state,
not all history again. Two manifests share immutable files. Restore copies only
declared, authenticated files; uncommitted Output files are ignored.
"""
from contextlib import closing
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory
import time
import uuid
import zipfile

from .io import Budget,CapacityError,GIB,MIB,atomic_json,utcnow
from .shards import digest,safe_relative
from .shared_history import ENGINE,authenticated

FORMAT='listenbrainz-single-pass/v2'
LEGACY_FORMAT='listenbrainz-single-pass/v1'
OUTPUT_LIMIT=18*GIB
WORKSPACE_LIMIT=14*GIB


def references(db):
    result={}
    for table in ('parts','history_parts','shared_responses'):
        result.update(dict(db.execute(f'SELECT file,sha256 FROM {table}')))
    result.update(dict(db.execute("SELECT completed_file,completed_sha256 FROM jobs WHERE status='complete'")))
    tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if 'quality_outputs' in tables:result.update(dict(db.execute('SELECT file,sha256 FROM quality_outputs')))
    if 'bulk_feedback_parts' in tables:result.update(dict(db.execute('SELECT file,sha256 FROM bulk_feedback_parts')))
    if 'bulk_chunks' in tables:
        result.update(dict(db.execute('SELECT c.file,c.sha256 FROM bulk_chunks c JOIN bulk_sources s ON s.id=c.source_id WHERE s.processed=0')))
    return result


def backup(source,target):
    started=time.monotonic()
    def progress(status,left,total):
        if time.monotonic()-started>900:raise TimeoutError('SQLite backup exceeded 15 minutes; previous checkpoint retained')
    with closing(sqlite3.connect(Path(source).resolve().as_uri()+'?mode=ro',uri=True,timeout=120)) as src:
        with closing(sqlite3.connect(target)) as dst:src.backup(dst,pages=512,progress=progress)
    with closing(sqlite3.connect(target)) as db:
        if db.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('Snapshot SQLite integrity check failed')


def gzip_database(source,target):
    with Path(source).open('rb') as src,Path(target).open('xb') as raw:
        with gzip.GzipFile(fileobj=raw,mode='wb',filename='',mtime=0,compresslevel=1) as out:
            shutil.copyfileobj(src,out,MIB)
        raw.flush();os.fsync(raw.fileno())
    return {'raw_bytes':Path(source).stat().st_size,'raw_sha256':digest(source)}


def snapshot(cat,store,*,active_database=None):
    from . import segmented
    if cat.get('storage_layout')==segmented.STORAGE:
        return segmented.snapshot(cat,store,active_database=active_database)
    store=Path(store).resolve();base=store.parent
    if cat.root.parent!=base or cat.root==store:raise ValueError('Workspace and checkpoint directory must be siblings inside one saved Output')
    store.mkdir(parents=True,exist_ok=True)
    budget=Budget(base,OUTPUT_LIMIT,5*GIB);budget.check(16*MIB)
    ident='checkpoint-'+uuid.uuid4().hex;stage=store/('.building-'+ident);final=store/ident
    stage.mkdir()
    try:
        with TemporaryDirectory(prefix='lb-single-snapshot-') as scratch:
            scratch=Path(scratch);control=scratch/'control.sqlite3'
            backup(cat.root/'control.sqlite3',control)
            control_size=control.stat().st_size
            budget.check(control_size+8*MIB)
            # Opaque suffix prevents Kaggle recursively expanding uploaded gzip.
            control_info=gzip_database(control,stage/'control.sqlite.bin')
            with closing(sqlite3.connect(control)) as frozen:
                refs=references(frozen)
                lineage=json.loads(frozen.execute("SELECT value FROM meta WHERE key='lineage'").fetchone()[0])
                row=frozen.execute("SELECT value FROM meta WHERE key='active_job'").fetchone()
                active=json.loads(row[0]) if row else None
            files={}
            for name,expected in refs.items():
                p=authenticated(cat,name,expected)
                files[cat.root.name+'/'+name]={'bytes':p.stat().st_size,'sha256':expected}
            for name in ('MIGRATION.json',):
                p=cat.root/name
                if p.is_file():
                    if p.stat().st_size>4*MIB:raise ValueError('Migration provenance exceeds bound')
                    files[cat.root.name+'/'+name]={'bytes':p.stat().st_size,'sha256':digest(p)}
            worker_info=None
            if active:
                source=Path(active_database) if active_database else cat.root/'workers'/active/'state.sqlite3'
                # The assignment can commit before the worker file is created.
                if source.is_file():
                    required=source.stat().st_size
                    if shutil.disk_usage(scratch).free<required+5*GIB:raise CapacityError('Worker backup scratch reserve reached')
                    budget.check(required+8*MIB)
                    worker=scratch/'worker.sqlite3';backup(source,worker)
                    worker_info=gzip_database(worker,stage/'worker.sqlite.bin')
                    worker_info['job_id']=active
                for suffix in ('.zip','.job.bin'):
                    completed=cat.root/'completed'/(active+suffix)
                    if completed.is_file():files[cat.root.name+'/completed/'+completed.name]={'bytes':completed.stat().st_size,'sha256':digest(completed)}
            for p in stage.iterdir():
                if p.is_file():files['checkpoints/'+ident+'/'+p.name]={'bytes':p.stat().st_size,'sha256':digest(p)}
            is_bulk=cat.get('bulk_first_enabled') or bool(cat.db.execute('SELECT 1 FROM bulk_sources LIMIT 1').fetchone())
            manifest={'format':FORMAT if is_bulk else LEGACY_FORMAT,'execution_engine':ENGINE,'created_at_utc':utcnow(),'lineage':lineage,
                      'required_features':['bulk-sources','bulk-feedback-parts','gap-enrichment'] if is_bulk else [],
                      'workspace_name':cat.root.name,'control':control_info,'worker':worker_info,'files':files,
                      'database_encoding':'gzip under opaque .sqlite.bin suffix',
                      'durability':'Durable only after Kaggle successfully saves this Output version'}
            atomic_json(stage/'SINGLE_PASS.json',manifest)
            budget.check()
            os.replace(stage,final)
            marker=final/'SINGLE_PASS.json'
            atomic_json(store/'LATEST_SINGLE_PASS.json',{'manifest':marker.relative_to(base).as_posix(),
                        'sha256':digest(marker),'created_at_utc':manifest['created_at_utc'],'lineage':lineage})
        # Only snapshots owned by this store; immutable workspace data is shared.
        owned=sorted((p for p in store.glob('checkpoint-*') if p.is_dir() and (p/'SINGLE_PASS.json').is_file()),key=lambda p:p.stat().st_mtime,reverse=True)
        for old in owned[2:]:
            if old.resolve().parent!=store or old.is_symlink():raise ValueError('Unsafe old snapshot path')
            prior=json.loads((old/'SINGLE_PASS.json').read_text(encoding='utf-8'))
            if prior.get('format') in (FORMAT,LEGACY_FORMAT) and prior.get('lineage')==lineage:shutil.rmtree(old)
        return marker
    finally:
        if stage.exists() and stage.resolve().parent==store and stage.name.startswith('.building-checkpoint-'):shutil.rmtree(stage)


def inspect(marker):
    marker=Path(marker).resolve()
    if marker.is_symlink() or marker.name!='SINGLE_PASS.json' or marker.stat().st_size>64*MIB:raise ValueError('Invalid single-pass manifest')
    m=json.loads(marker.read_text(encoding='utf-8'))
    if m.get('format') not in (FORMAT,LEGACY_FORMAT) or m.get('execution_engine')!=ENGINE:raise ValueError('Unsupported single-pass format')
    if marker.parent.parent.name!='checkpoints':raise ValueError('Single-pass manifest must keep its checkpoint directory structure')
    base=marker.parents[2]
    name=m['workspace_name']
    if str(safe_relative(name))!=name or '/' in name:raise ValueError('Invalid workspace name')
    if len(m['files'])>200000 or sum(f['bytes'] for f in m['files'].values())>OUTPUT_LIMIT:raise ValueError('Checkpoint exceeds saved Output budget')
    prefix='checkpoints/'+marker.parent.name+'/'
    required={prefix+'control.sqlite.bin'}
    if m['worker']:required.add(prefix+'worker.sqlite.bin')
    if not required.issubset(m['files']):raise ValueError('Missing SQLite snapshot')
    for relative,f in m['files'].items():
        safe_relative(relative)
        if not relative.startswith((name+'/',prefix)):raise ValueError('Unexpected checkpoint path')
        p=base/relative
        if p.is_symlink() or not p.resolve().is_relative_to(base) or not p.is_file() or p.stat().st_size!=f['bytes'] or digest(p)!=f['sha256']:
            raise ValueError('Single-pass checkpoint file checksum mismatch')
    return m,base


def expand_database(source,target,expected):
    size=0;h=hashlib.sha256()
    if expected['raw_bytes']>8*GIB:raise ValueError('Database snapshot exceeds worker limit')
    with gzip.open(source,'rb') as src,Path(target).open('xb') as out:
        for block in iter(lambda:src.read(MIB),b''):
            size+=len(block)
            if size>expected['raw_bytes']:raise ValueError('Database expanded beyond declared size')
            out.write(block);h.update(block)
    if size!=expected['raw_bytes'] or h.hexdigest()!=expected['raw_sha256']:raise ValueError('Database snapshot checksum mismatch')
    with closing(sqlite3.connect(target)) as db:
        if db.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('Restored SQLite integrity failure')


def restore(marker,root,*,expected_policy):
    root=Path(root).resolve()
    if root.exists() and any(root.iterdir()):raise FileExistsError('Never overwrite an active workspace')
    m,base=inspect(marker);marker=Path(marker).resolve()
    root.parent.mkdir(parents=True,exist_ok=True)
    stage=root.parent/('.restoring-single-'+uuid.uuid4().hex);stage.mkdir()
    try:
        needed=sum(f['bytes'] for n,f in m['files'].items() if n.startswith(m['workspace_name']+'/'))+m['control']['raw_bytes']+(m['worker']['raw_bytes'] if m['worker'] else 0)
        if needed>WORKSPACE_LIMIT or shutil.disk_usage(stage).free<needed+5*GIB:raise CapacityError('Restore workspace/free-space budget reached')
        expand_database(marker.parent/'control.sqlite.bin',stage/'control.sqlite3',m['control'])
        with closing(sqlite3.connect(stage/'control.sqlite3')) as db:
            meta={k:json.loads(v) for k,v in db.execute('SELECT key,value FROM meta')}
            if meta.get('execution_engine')!=ENGINE or meta.get('lineage')!=m['lineage'] or meta['plan']['policy']!=expected_policy:raise ValueError('Wrong engine, lineage or policy; no reset')
            if m['format']==FORMAT and not meta.get('bulk_first_enabled'):raise ValueError('Bulk snapshot is missing its execution capability flag')
            refs=references(db)
            workspace_entries={n[len(m['workspace_name'])+1:] for n in m['files'] if n.startswith(m['workspace_name']+'/')}
            allowed=set(refs)|{'MIGRATION.json'}
            active=meta.get('active_job')
            if active:allowed.update('completed/'+active+suffix for suffix in ('.zip','.job.bin'))
            if not workspace_entries.issubset(allowed) or not set(refs).issubset(workspace_entries):
                raise ValueError('Unexpected/missing immutable workspace files')
            for name,expected in refs.items():
                entry=m['files'].get(m['workspace_name']+'/'+name)
                if not entry or entry['sha256']!=expected:raise ValueError('Coordinator/immutable reference mismatch')
            if meta.get('shared_scan:scan_done') and not meta.get('history_universe_sha256'):raise ValueError('Completed scan has no frozen user universe')
            for relative,info in m['files'].items():
                if not relative.startswith(m['workspace_name']+'/'):continue
                name=relative[len(m['workspace_name'])+1:];target=stage/str(safe_relative(name));target.parent.mkdir(parents=True,exist_ok=True)
                shutil.copyfile(base/relative,target)
            if m['worker']:
                job=m['worker']['job_id']
                if job!=meta.get('active_job') or '/' in job or '\\' in job:raise ValueError('Worker snapshot scope mismatch')
                target=stage/'workers'/job/'state.sqlite3';target.parent.mkdir(parents=True,exist_ok=True)
                expand_database(marker.parent/'worker.sqlite.bin',target,m['worker'])
                with closing(sqlite3.connect(target)) as worker:
                    with worker:worker.execute("DELETE FROM meta WHERE key IN ('published_manifest','export_attempt')")
        if root.exists():root.rmdir()
        os.replace(stage,root)
        return m
    finally:
        if stage.exists() and stage.resolve().parent==root.parent and stage.name.startswith('.restoring-single-'):shutil.rmtree(stage)


def restore_zip(path,marker_name,root,*,expected_policy):
    """Accept a whole Output ZIP even if Kaggle does not auto-extract it."""
    with zipfile.ZipFile(path) as archive:
        names=archive.namelist()
        if len(names)!=len(set(names)) or len(names)>200000:raise ValueError('Invalid Output ZIP inventory')
        safe_relative(marker_name)
        if archive.getinfo(marker_name).file_size>64*MIB:raise ValueError('Output manifest too large')
        m=json.loads(archive.read(marker_name))
        if not isinstance(m,dict) or m.get('format') not in (FORMAT,LEGACY_FORMAT) or not isinstance(m.get('files'),dict):raise ValueError('Invalid Output manifest')
        # PurePosixPath is required: ZIP names always use '/', including Windows.
        from pathlib import PurePosixPath
        if PurePosixPath(marker_name).parent.parent.name!='checkpoints':raise ValueError('Invalid Output checkpoint layout')
        prefix=PurePosixPath(marker_name).parents[2]
        wanted={str(prefix/n):f for n,f in m['files'].items()}
        wanted[marker_name]={'bytes':archive.getinfo(marker_name).file_size}
        if any(not isinstance(f,dict) or type(f.get('bytes')) is not int or f['bytes']<0 for f in wanted.values()):raise ValueError('Invalid Output byte accounting')
        total=sum(f['bytes'] for f in wanted.values())
        if total>OUTPUT_LIMIT:raise ValueError('Output ZIP exceeds quota')
        with TemporaryDirectory(prefix='lb-single-input-') as scratch:
            scratch=Path(scratch)
            if shutil.disk_usage(scratch).free<2*total+5*GIB:raise CapacityError('Output ZIP restore reserve reached')
            for name,expected in wanted.items():
                safe_relative(name)
                if name not in archive.NameToInfo:raise ValueError('Output ZIP is missing a referenced member')
                info=archive.getinfo(name)
                if info.file_size!=expected['bytes'] or info.external_attr>>16&0o170000==0o120000:raise ValueError('Invalid Output ZIP member')
                target=scratch/name;target.parent.mkdir(parents=True,exist_ok=True)
                with archive.open(name) as source,target.open('xb') as out:shutil.copyfileobj(source,out,MIB)
            return restore(scratch/marker_name,root,expected_policy=expected_policy)

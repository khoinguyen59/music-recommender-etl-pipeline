"""Read immutable payloads from saved Inputs; write only this session's delta.

The logical file namespace and SQLite cursors do not change. A v3 checkpoint
lists every dependency by size and SHA256, never by a VM-specific absolute path.
Missing dependencies are fatal: never silently roll back to an older cursor.
"""
from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory
import uuid
from functools import lru_cache

from .io import Budget, CapacityError, GIB, MIB, atomic_json, utcnow
from .shards import digest, safe_relative

FORMAT = 'listenbrainz-single-pass/v3'
QUALITY_FORMAT = 'listenbrainz-single-pass/v4'
STORAGE = 'segmented-inputs/v1'
MOUNTS = 'INPUT_MOUNTS.json'
OUTPUT_LIMIT = 18_000_000_000
SOFT_LIMIT = 12_000_000_000
WORKSPACE_LIMIT = 13_000_000_000


@lru_cache(maxsize=200000)
def _immutable_digest(path,size,mtime_ns,ctime_ns,ino):
    return digest(path)


def immutable_digest(path):
    """Share immutable hash proofs across restore/prepare/run in this VM only."""
    p=Path(path);s=p.stat()
    return _immutable_digest(str(p),s.st_size,s.st_mtime_ns,s.st_ctime_ns,s.st_ino)


class MissingInput(ValueError):
    """An older saved Output containing required payloads is not attached."""


def resolve(cat, relative, expected):
    relative = str(safe_relative(relative))
    local = cat.root / relative
    if local.is_symlink():
        raise ValueError('Immutable symlink refused')
    if local.is_file():
        if not local.resolve().is_relative_to(cat.root):
            raise ValueError('Immutable path leaves workspace')
        return local
    mounts = getattr(cat, '_input_mounts', None)
    if mounts is None:
        p = cat.root / MOUNTS
        mounts = json.loads(p.read_text(encoding='utf-8')) if p.exists() else {'files': {}}
        cat._input_mounts = mounts
    item = mounts['files'].get(relative)
    if not item or item['sha256'] != expected:
        raise MissingInput('Missing saved Input for ' + relative + '; attach all required prior Outputs; do not reset')
    path = Path(item['path'])
    allowed = Path(mounts['inputs_root']).resolve()
    if path.is_symlink() or not path.resolve().is_relative_to(allowed) or not path.is_file() or path.stat().st_size != item['bytes']:
        raise MissingInput('Saved Input unavailable or changed: ' + relative)
    return path


def _manifest(marker):
    from . import single_checkpoint as cp
    marker = Path(marker).resolve()
    if marker.name != 'SINGLE_PASS.json' or marker.parent.parent.name != 'checkpoints' or marker.stat().st_size > 64*MIB:
        raise ValueError('Invalid checkpoint manifest layout/size')
    m = json.loads(marker.read_text(encoding='utf-8'))
    if m.get('format') not in (FORMAT, QUALITY_FORMAT, cp.FORMAT, cp.LEGACY_FORMAT) or m.get('execution_engine') != 'single-pass/v1':
        raise ValueError('Unsupported checkpoint')
    name = m['workspace_name']
    if str(safe_relative(name)) != name or '/' in name:
        raise ValueError('Invalid workspace name')
    entries = {**m.get('external_files', {}), **m['files']}
    if set(m.get('external_files', {})) & set(m['files']) or len(entries) > 200000:
        raise ValueError('Duplicate/oversized dependency inventory')
    prefix = 'checkpoints/' + marker.parent.name + '/'
    if prefix+'control.sqlite.bin' not in m['files'] or m.get('worker') and prefix+'worker.sqlite.bin' not in m['files']:
        raise ValueError('Missing database snapshot')
    if m.get('quality_worker') and prefix+'quality-worker.sqlite.bin' not in m['files']:raise ValueError('Missing quality worker snapshot')
    if m.get('format')!=QUALITY_FORMAT and m.get('quality_worker'):raise ValueError('Quality worker requires v4 transport')
    for relative, info in entries.items():
        safe_relative(relative)
        if not relative.startswith((name+'/', prefix)) or not isinstance(info, dict) or type(info.get('bytes')) is not int or info['bytes'] < 0:
            raise ValueError('Invalid dependency path/accounting')
        if not isinstance(info.get('sha256'), str) or len(info['sha256']) != 64 or any(c not in '0123456789abcdef' for c in info['sha256']):
            raise ValueError('Invalid dependency checksum')
        if relative in m.get('external_files', {}) and not relative.startswith(name+'/'):
            raise ValueError('Database backups must be local')
    if sum(i['bytes'] for i in m['files'].values()) > cp.OUTPUT_LIMIT:
        raise ValueError('Local Output exceeds supported size')
    return m, marker.parents[2]


def locate(marker, inputs):
    """Resolve the full flattened dependency set against authenticated manifests."""
    m, base = _manifest(marker)
    inputs = Path(inputs).resolve()
    if not base.is_relative_to(inputs):
        raise ValueError('Restore source must be inside attached Inputs')
    index = {}
    # Only publisher manifests in the same lineage can supply dependencies.
    for p in inputs.rglob('SINGLE_PASS.json'):
        try:
            other, origin = _manifest(p)
        except (ValueError, OSError, KeyError):
            continue
        if other.get('lineage') != m['lineage']:
            continue
        for name, info in other['files'].items():
            if not name.startswith(other['workspace_name']+'/'):
                continue
            relative = name[len(other['workspace_name'])+1:]
            index.setdefault((relative, info['sha256'], info['bytes']), []).append(origin/name)
    resolved = {}
    for name, info in m['files'].items():
        p = base/name
        if p.is_symlink() or not p.resolve().is_relative_to(base) or not p.is_file() or p.stat().st_size != info['bytes'] or immutable_digest(p) != info['sha256']:
            raise ValueError('Local checkpoint checksum mismatch: '+name)
        resolved[name] = p
    missing = []
    for name, info in m.get('external_files', {}).items():
        relative = name[len(m['workspace_name'])+1:]
        candidates = index.get((relative, info['sha256'], info['bytes']), [])
        for p in candidates:
            if not p.is_symlink() and p.resolve().is_relative_to(inputs) and p.is_file() and p.stat().st_size == info['bytes'] and immutable_digest(p) == info['sha256']:
                resolved[name] = p; break
        else:
            missing.append(name)
    if missing:
        raise MissingInput('Attach prior saved Outputs: '+str(len(missing))+' missing payloads; examples: '+', '.join(missing[:5]))
    return m, resolved


def restore(marker, root, inputs, *, expected_policy):
    from . import single_checkpoint as cp
    root = Path(root).resolve()
    if root.exists() and any(root.iterdir()):
        raise FileExistsError('Never overwrite an active workspace')
    m, paths = locate(marker, inputs)
    stage = root.parent/('.restoring-segmented-'+uuid.uuid4().hex)
    stage.mkdir(parents=True)
    try:
        needed = m['control']['raw_bytes'] + (m['worker']['raw_bytes'] if m.get('worker') else 0) + (m['quality_worker']['raw_bytes'] if m.get('quality_worker') else 0) + 32*MIB
        if needed > WORKSPACE_LIMIT or shutil.disk_usage(stage).free < needed+5*GIB:
            raise CapacityError('Mutable restore/free-space budget reached')
        prefix = 'checkpoints/'+Path(marker).parent.name+'/'
        cp.expand_database(paths[prefix+'control.sqlite.bin'], stage/'control.sqlite3', m['control'])
        with closing(sqlite3.connect(stage/'control.sqlite3')) as db:
            meta = {k: json.loads(v) for k,v in db.execute('SELECT key,value FROM meta')}
            if meta.get('execution_engine') != 'single-pass/v1' or meta.get('lineage') != m['lineage'] or meta['plan']['policy'] != expected_policy:
                raise ValueError('Wrong engine, lineage or policy; no reset')
            if bool(meta.get('quality_policy'))!=(m['format']==QUALITY_FORMAT):raise ValueError('Quality capability flag/format mismatch')
            refs = cp.references(db)
            all_files = {**m.get('external_files', {}), **m['files']}
            mounts = {}
            for relative, expected in refs.items():
                key = m['workspace_name']+'/'+relative
                if key not in all_files or all_files[key]['sha256'] != expected:
                    raise ValueError('Database/dependency mismatch: '+relative)
                mounts[relative] = {**all_files[key], 'path': str(paths[key])}
            if meta.get('shared_scan:scan_done') and not meta.get('history_universe_sha256'):
                raise ValueError('Completed scan lacks frozen universe')
            # Provenance is immutable too. Completed orphan publication is recoverable.
            for key, info in all_files.items():
                if key.startswith(m['workspace_name']+'/'):
                    relative = key[len(m['workspace_name'])+1:]
                    allowed = relative in refs or relative == 'MIGRATION.json' or (meta.get('active_job') and relative in ('completed/'+meta['active_job']+'.zip', 'completed/'+meta['active_job']+'.job.bin')) or (meta.get('active_quality_user') and relative=='quality-completed/user-'+str(meta['active_quality_user'])+'.quality.bin')
                    if not allowed: raise ValueError('Unexpected immutable dependency')
                    mounts[relative] = {**info, 'path': str(paths[key])}
            with db:
                db.execute("INSERT OR REPLACE INTO meta VALUES ('storage_layout',?)", (json.dumps(STORAGE),))
                db.execute("INSERT OR REPLACE INTO meta VALUES ('retain_incomplete', 'true')")
        atomic_json(stage/MOUNTS, {'format': STORAGE, 'inputs_root': str(Path(inputs).resolve()), 'files': mounts})
        if m.get('worker'):
            job = m['worker']['job_id']
            if job != meta.get('active_job') or '/' in job or '\\' in job:
                raise ValueError('Active worker scope mismatch')
            target = stage/'workers'/job/'state.sqlite3'; target.parent.mkdir(parents=True)
            cp.expand_database(paths[prefix+'worker.sqlite.bin'], target, m['worker'])
            with closing(sqlite3.connect(target)) as db:
                with db: db.execute("DELETE FROM meta WHERE key IN ('published_manifest','export_attempt')")
        if m.get('quality_worker'):
            uid=m['quality_worker']['numeric_id']
            if type(uid) is not int or uid<=0 or uid!=meta.get('active_quality_user'):raise ValueError('Quality worker scope mismatch')
            target=stage/'quality-workers'/('user-'+str(uid))/'state.sqlite3';target.parent.mkdir(parents=True)
            cp.expand_database(paths[prefix+'quality-worker.sqlite.bin'],target,m['quality_worker'])
        if root.exists(): root.rmdir()
        os.replace(stage, root)
        return m
    finally:
        if stage.exists() and stage.resolve().parent == root.parent and stage.name.startswith('.restoring-segmented-'):
            shutil.rmtree(stage)


def snapshot(cat, store, *, active_database=None):
    from . import single_checkpoint as cp
    from .shared_history import authenticated
    store = Path(store).resolve(); base = store.parent
    if cat.root.parent != base or cat.root == store:
        raise ValueError('Workspace/checkpoints must be siblings')
    store.mkdir(parents=True, exist_ok=True)
    budget = Budget(base, OUTPUT_LIMIT, 5*GIB)
    budget.check(16*MIB)
    ident = 'checkpoint-'+uuid.uuid4().hex
    stage = store/('.building-'+ident); final = store/ident; stage.mkdir()
    try:
        with TemporaryDirectory(prefix='lb-segmented-snapshot-') as scratch:
            scratch = Path(scratch); control = scratch/'control.sqlite3'
            cp.backup(cat.root/'control.sqlite3', control)
            budget.check(control.stat().st_size+16*MIB)
            info = cp.gzip_database(control, stage/'control.sqlite.bin')
            with closing(sqlite3.connect(control)) as db: refs = cp.references(db)
            local, external = {}, {}
            for relative, expected in refs.items():
                p = authenticated(cat, relative, expected)
                entry = {'bytes':p.stat().st_size, 'sha256':expected}
                (local if p.is_relative_to(cat.root) else external)[cat.root.name+'/'+relative] = entry
            mounts = getattr(cat, '_input_mounts', None)
            if mounts is None and (cat.root/MOUNTS).exists():
                mounts=json.loads((cat.root/MOUNTS).read_text(encoding='utf-8'));cat._input_mounts=mounts
            mounts=mounts or {}
            if (cat.root/'MIGRATION.json').exists():
                p = cat.root/'MIGRATION.json'; local[cat.root.name+'/MIGRATION.json'] = {'bytes':p.stat().st_size,'sha256':digest(p)}
            elif 'MIGRATION.json' in mounts.get('files', {}):
                external[cat.root.name+'/MIGRATION.json'] = {k: mounts['files']['MIGRATION.json'][k] for k in ('bytes','sha256')}
            active = cat.get('active_job'); worker = None
            if active:
                p = Path(active_database) if active_database else cat.root/'workers'/active/'state.sqlite3'
                if p.is_file():
                    if shutil.disk_usage(scratch).free < p.stat().st_size+5*GIB:
                        raise CapacityError('Worker backup scratch reserve reached')
                    budget.check(p.stat().st_size+16*MIB)
                    cp.backup(p, scratch/'worker.sqlite3')
                    worker = cp.gzip_database(scratch/'worker.sqlite3', stage/'worker.sqlite.bin'); worker['job_id'] = active
                for suffix in ('.zip','.job.bin'):
                    relative = 'completed/'+active+suffix
                    if (cat.root/relative).exists():
                        p=cat.root/relative; local[cat.root.name+'/'+relative]={'bytes':p.stat().st_size,'sha256':digest(p)}
                    elif relative in mounts.get('files', {}):
                        external[cat.root.name+'/'+relative]={k:mounts['files'][relative][k] for k in ('bytes','sha256')}
            quality_worker=None;quality_uid=cat.get('active_quality_user')
            if quality_uid is not None:
                if type(quality_uid) is not int or quality_uid<=0:raise ValueError('Invalid quality worker identity')
                source=cat.root/'quality-workers'/('user-'+str(quality_uid))/'state.sqlite3'
                if source.is_file():
                    if shutil.disk_usage(scratch).free<source.stat().st_size+5*GIB:raise CapacityError('Quality backup scratch reserve reached')
                    budget.check(source.stat().st_size+16*MIB)
                    cp.backup(source,scratch/'quality-worker.sqlite3')
                    quality_worker=cp.gzip_database(scratch/'quality-worker.sqlite3',stage/'quality-worker.sqlite.bin')
                    quality_worker['numeric_id']=quality_uid
                relative='quality-completed/user-'+str(quality_uid)+'.quality.bin'
                if (cat.root/relative).is_file():
                    p=cat.root/relative;local[cat.root.name+'/'+relative]={'bytes':p.stat().st_size,'sha256':digest(p)}
                elif relative in mounts.get('files',{}):
                    external[cat.root.name+'/'+relative]={k:mounts['files'][relative][k] for k in ('bytes','sha256')}
            for p in stage.iterdir():
                local['checkpoints/'+ident+'/'+p.name] = {'bytes':p.stat().st_size, 'sha256':digest(p)}
            manifest = {'format':QUALITY_FORMAT if cat.get('quality_policy') else FORMAT,'execution_engine':'single-pass/v1','storage_layout':STORAGE,
                        'created_at_utc':utcnow(),'lineage':cat.get('lineage'),'workspace_name':cat.root.name,
                        'required_features':['segmented-inputs','retain-incomplete','bulk-sources']+(['quality-users-v1'] if cat.get('quality_policy') else []),
                        'control':info,'worker':worker,'quality_worker':quality_worker,'files':local,'external_files':external,
                        'durability':'Keep this Output AND all prior Outputs supplying external_files; save Kaggle version successfully'}
            atomic_json(stage/'SINGLE_PASS.json', manifest)
            atomic_json(stage/'REQUIRED_INPUTS.json', {'external_files':external,'external_bytes':sum(x['bytes'] for x in external.values()),
                        'source_path_hints':sorted({str(Path(i['path']).parent) for i in mounts.get('files',{}).values()}),
                        'instruction':'Attach ALL saved Output versions containing these payloads; do not attach only the latest delta.'})
            budget.check(); os.replace(stage, final)
            marker = final/'SINGLE_PASS.json'
            atomic_json(store/'LATEST_SINGLE_PASS.json', {'manifest':marker.relative_to(base).as_posix(),'sha256':digest(marker),
                        'created_at_utc':manifest['created_at_utc'],'lineage':cat.get('lineage')})
        # Remove only mutable backups owned by this Output, never source parts.
        owned = sorted((p for p in store.glob('checkpoint-*') if p.is_dir() and (p/'SINGLE_PASS.json').is_file()), key=lambda p:p.stat().st_mtime, reverse=True)
        for old in owned[2:]:
            prior=json.loads((old/'SINGLE_PASS.json').read_text(encoding='utf-8'))
            if old.is_symlink() or old.resolve().parent!=store or prior.get('lineage')!=cat.get('lineage'):
                raise ValueError('Unsafe snapshot retention')
            shutil.rmtree(old)
        return marker
    finally:
        if stage.exists() and stage.resolve().parent==store and stage.name.startswith('.building-checkpoint-'):
            shutil.rmtree(stage)


def usage(cat):
    mounts = getattr(cat, '_input_mounts', None)
    if mounts is None and (cat.root/MOUNTS).exists():
        mounts = json.loads((cat.root/MOUNTS).read_text(encoding='utf-8')); cat._input_mounts = mounts
    items = (mounts or {}).get('files', {})
    return {'storage_layout':STORAGE, 'input_payload_files':len(items),
            'input_payload_bytes':sum(i['bytes'] for i in items.values()),
            'local_workspace_bytes':cat.budget.used(), 'session_soft_limit_bytes':SOFT_LIMIT}


def stop_for_rollover(cat):
    """Leave headroom for mutable worker backups and the final checkpoint."""
    return cat.budget.used() >= SOFT_LIMIT

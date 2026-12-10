"""Kaggle preparation for self-contained sharded checkpoints; no legacy reset."""
from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
import sqlite3
import zipfile

from lb_etl import policy
from lb_etl.io import atomic_json
from lb_etl.shards import Catalog,FORMAT,restore_bundle,verify_bundle,snapshot,digest
import sharded_pipeline


def candidates(inputs):
    root=Path(inputs).resolve();result=[];seen=set();count=0
    if not root.exists():return result
    for pattern in ('sharded-checkpoint-*.zip','SHARDED.json'):
        for p in root.rglob(pattern):
            count+=1
            if count>256:raise ValueError('Too many checkpoint candidates; attach only recent private Dataset versions')
            if p.is_symlink() or not p.resolve().is_relative_to(root):continue
            try:
                if p.name=='SHARDED.json':
                    if p.stat().st_size>32*1024**2:continue
                    m=json.loads(p.read_text(encoding='utf-8'));kind='expanded'
                else:
                    if p.stat().st_size>5*1024**3:continue
                    with zipfile.ZipFile(p) as z:
                        if z.getinfo('SHARDED.json').file_size>32*1024**2:continue
                        m=json.loads(z.read('SHARDED.json'))
                    kind='zip'
                if m.get('format')!=FORMAT:continue
                key=(m['lineage'],m['created_at_utc'],p.parent if kind=='expanded' else p)
                if key in seen:continue
                seen.add(key);result.append((datetime.fromisoformat(m['created_at_utc']).timestamp(),kind,p,m))
            except (ValueError,KeyError,OSError,zipfile.BadZipFile):continue
    return sorted(result,key=lambda r:r[0],reverse=True)


def restore_expanded(marker,root,expected):
    """Kaggle may expose uploaded ZIP contents instead of the original ZIP."""
    import tempfile,shutil
    from lb_etl.shards import safe_relative
    from lb_etl.io import GIB
    marker=Path(marker).resolve();m=json.loads(marker.read_text(encoding='utf-8'))
    source=marker.parent
    total=sum(v['bytes'] for v in m['files'].values())
    if total>16*GIB or shutil.disk_usage(Path(root).parent).free<total+5*GIB:raise ValueError('Expanded Input exceeds restore quota')
    # Repack only authenticated, declared files; no arbitrary extractall/copytree.
    with tempfile.TemporaryDirectory(prefix='lb-expanded-shards-') as t:
        archive=Path(t)/'input.zip'
        with zipfile.ZipFile(archive,'w',compression=zipfile.ZIP_STORED) as z:
            z.writestr('SHARDED.json',json.dumps(m))
            for name,expected_file in m['files'].items():
                path=source/str(safe_relative(name))
                if path.is_symlink() or not path.resolve().is_relative_to(source) or path.stat().st_size!=expected_file['bytes'] or digest(path)!=expected_file['sha256']:
                    raise ValueError('Expanded Input checksum mismatch')
                z.write(path,arcname=name)
        return restore_bundle(archive,root,expected_policy=expected)


def prepare(root,store,inputs,*,first_run=False,with_demographics=False):
    root,store,inputs=(Path(p).resolve() for p in (root,store,inputs))
    if root==store or root.is_relative_to(store) or store.is_relative_to(root):raise ValueError('Separate active workspace and Output/checkpoint directory')
    expected=policy.make_policy('demographic' if with_demographics else 'interactions',include_hates=True)
    if (root/'control.sqlite3').exists():
        with closing(sqlite3.connect((root/'control.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
            row=db.execute("SELECT value FROM meta WHERE key='plan'").fetchone()
            if not row or json.loads(row[0])['policy']!=expected:raise ValueError('Existing workspace has a different policy; no reset')
        action='continued_existing_workspace'
    else:
        choices=candidates(store)+candidates(inputs);choices.sort(key=lambda r:r[0],reverse=True)
        if choices:
            lineages={r[3]['lineage'] for r in choices}
            if len(lineages)>1:raise ValueError('Different collection lineages attached. Attach only versions of this dataset; no automatic merge.')
            restored=False
            for _,kind,path,_ in choices:
                try:
                    if kind=='zip':restore_bundle(path,root,expected_policy=expected)
                    else:
                        root.parent.mkdir(parents=True,exist_ok=True)
                        restore_expanded(path,root,expected)
                    restored=True;break
                except (OSError,ValueError,sqlite3.Error,zipfile.BadZipFile) as error:
                    print('Invalid checkpoint; trying previous:',type(error).__name__,flush=True)
            if not restored:raise ValueError('No valid sharded checkpoint restored; existing Inputs retained, collection not restarted')
            action='restored_verified_sharded_checkpoint'
        else:
            suspicious=any(inputs.rglob('checkpoint*')) if inputs.exists() else False
            if store.exists():suspicious=suspicious or any(store.iterdir())
            if not first_run or suspicious:
                raise ValueError('Missing sharded checkpoint. Add the migrated sharded-checkpoint-*.zip private Dataset; do not use the old 2-GiB checkpoint or reset FIRST_RUN.')
            sharded_pipeline.initial_catalog(root,with_demographics);action='initialized_new_sharded_collection'
    cat=Catalog(root)
    try:
        plan=cat.get('plan')
        if plan['policy']!=expected:raise ValueError('Prepared policy mismatch')
        summary=cat.progress(status='ready',phase='prepared',action=action)
        print(json.dumps(summary,ensure_ascii=False),flush=True)
    finally:cat.close()
    return summary


def run(root,store,*,stage='auto',hours=10,max_new_users=None,max_jobs=None):
    return sharded_pipeline.run(root,store,stage=stage,hours=hours,max_new_users=max_new_users,max_jobs=max_jobs)

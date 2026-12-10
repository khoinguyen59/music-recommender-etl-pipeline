"""Self-contained, checksummed direct-account handoff; no old dump dependency."""
from contextlib import closing,ExitStack
import hashlib,json,os,re,shutil,sqlite3,sys,time,uuid,zipfile
from pathlib import Path
from tempfile import TemporaryDirectory
BASE=Path(__file__).resolve().parent
if (BASE.parent/'cloud-publish/listenbrainz').exists():sys.path.insert(0,str(BASE.parent/'cloud-publish/listenbrainz'))
from lb_etl.io import atomic_json,writer_lock,utcnow,regular_files,Budget,GIB,MIB,ephemeral_path

FORMAT='music-direct-state/v1'
def digest(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda:f.read(MIB),b''):h.update(b)
    return h.hexdigest()
def fingerprint(files):return hashlib.sha256(json.dumps(files,sort_keys=True,separators=(',',':')).encode()).hexdigest()
def stats(home):
    with closing(sqlite3.connect((Path(home)/'direct-rich/workspace/control.sqlite3').resolve().as_uri()+'?mode=ro',uri=True)) as c:
        meta={k:json.loads(v) for k,v in c.execute('SELECT key,value FROM meta')}
        return {'lineage':meta['lineage'],'contract':meta['direct_rich_contract'],
            'candidate_statuses':dict(c.execute('SELECT status,COUNT(*) FROM users GROUP BY status')),
            'verified_users':c.execute('SELECT COUNT(*) FROM rich_user_metrics').fetchone()[0],
            'verified_hate_users':c.execute('SELECT COUNT(*) FROM rich_user_metrics WHERE verified_hates>0').fetchone()[0],
            'active_user':meta.get('active_direct_rich_user')}
def payloads(home,*,live=False):
    home=Path(home).resolve();items={}
    for name in ['catalog.sqlite3','lb-recording-cache.sqlite3']:
        p=home/name
        if not p.is_file() or p.is_symlink():raise ValueError('Required metadata state missing: '+name)
        items['state/'+name]=p
    for directory in ['direct-rich/workspace','batch-metadata']:
        if directory=='batch-metadata' and not (home/directory).exists():continue
        for path,info in regular_files(home/directory,allow_disappearing=live):
            p=Path(path);relative=p.relative_to(home)
            if any(v.startswith('.') or v=='__pycache__' for v in relative.parts):continue
            if p.name=='EXTERNAL_ARCHIVES.json':continue  # Rebuilt from authenticated Input locations.
            if p.name.endswith(('-wal','-shm','-journal','.tmp','.part')):continue
            if not p.resolve().is_relative_to(home):raise ValueError('State payload leaves collection directory')
            items['state/'+relative.as_posix()]=p
    return items
def check_database(path):
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True)) as c:
        if c.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('SQLite integrity failure: '+str(path))


def mutable_headroom(home):
    """Live size estimate tolerates pruning of derivative cache, never data loss."""
    home=Path(home).resolve();total=largest=0
    for name in ('catalog.sqlite3','lb-recording-cache.sqlite3'):
        size=(home/name).stat().st_size;total+=size;largest=max(largest,size)
    if not (home/'direct-rich/workspace/control.sqlite3').is_file():raise ValueError('Coordinator is missing')
    for directory in ('direct-rich/workspace','batch-metadata'):
        if directory=='batch-metadata' and not (home/directory).exists():continue
        for name,info in regular_files(home/directory,allow_disappearing=True):
            path=Path(name);relative=path.relative_to(home)
            if 'quality-completed' in relative.parts or any(p.startswith('.') or p=='__pycache__' for p in relative.parts):continue
            if path.name.endswith(('-wal','-shm','-journal','.tmp','.part')):continue
            total+=info.st_size
            if path.suffix=='.sqlite3':largest=max(largest,info.st_size)
    return total+largest+256*MIB
def manifest(source):
    source=Path(source)
    if source.is_dir():raw=(source/'DIRECT_STATE.json').read_bytes()
    else:
        with zipfile.ZipFile(source) as z:
            if z.getinfo('DIRECT_STATE.json').file_size>64*MIB:raise ValueError('Oversized handoff manifest')
            raw=z.read('DIRECT_STATE.json')
    m=json.loads(raw)
    if m.get('format')!=FORMAT or not isinstance(m.get('files'),dict):raise ValueError('Unknown direct checkpoint format')
    codes={n:v for n,v in m['files'].items() if n.startswith('code/')}
    if fingerprint(codes)!=m.get('code_fingerprint'):raise ValueError('Code fingerprint mismatch')
    for n in m['files']:
        if '\\' in n or not n.startswith(('code/','state/')) or '..' in Path(n).parts or Path(n).is_absolute():raise ValueError('Unsafe checkpoint member')
    return m
def external_sources(source,entries,inputs=None):
    """Resolve sealed user archives by checksum, never by an absolute saved path."""
    source=Path(source).resolve();base=source.parent.parent if source.is_file() else source.parent
    search=Path(inputs or os.environ.get('MUSIC_INPUT_ROOT','/kaggle/input'))
    by_name=None;result={}
    for name,info in entries.items():
        if not name.startswith('state/direct-rich/workspace/quality-completed/') or not name.endswith('.quality.bin') or '..' in Path(name).parts:
            raise ValueError('Unsafe sealed archive key')
        relative=Path(info['output_relative'])
        if relative.is_absolute() or '..' in relative.parts or '\\' in info['output_relative']:raise ValueError('Unsafe external archive reference')
        candidate=(base/relative).resolve();candidates=[]
        if candidate.is_relative_to(base) and candidate.is_file():candidates.append(candidate)
        if by_name is None and not candidates:
            by_name={}
            if search.is_dir():
                for p in search.rglob('*.quality.bin'):
                    if p.is_file() and not p.is_symlink():by_name.setdefault(p.name,[]).append(p)
        candidates.extend((by_name or {}).get(relative.name,[]))
        selected=next((p for p in candidates if not p.is_symlink() and p.stat().st_size==info['bytes'] and digest(p)==info['sha256']),None)
        if selected is None:raise ValueError('Missing sealed archive; attach its supplying Output, no restart: '+name)
        result[name]=selected
    return result


def archive_path(home,relative):
    home=Path(home).resolve();local=home/'direct-rich/workspace'/relative
    if local.is_file():return local
    index=home/'EXTERNAL_ARCHIVES.json'
    if not index.exists():raise ValueError('Missing local/archive Input: '+relative)
    value=json.loads(index.read_text(encoding='utf-8')).get('state/direct-rich/workspace/'+relative)
    if not value:raise ValueError('Missing archive reference: '+relative)
    p=Path(value['path'])
    if not p.is_file() or p.is_symlink() or p.stat().st_size!=value['bytes']:raise ValueError('Archive Input changed')
    return p


def snapshot(home,target,code_files,*,reason='checkpoint',min_free=5*GIB,segmented=False):
    home=Path(home).resolve();target=Path(target).resolve();target.parent.mkdir(parents=True,exist_ok=True)
    with writer_lock(home/'direct-rich/.writer'),writer_lock(home/'.metadata-lock'):
        observed=stats(home);items=payloads(home);items.update(code_files);external={}
        mounts=home/'EXTERNAL_ARCHIVES.json'
        if mounts.exists():
            for n,info in json.loads(mounts.read_text(encoding='utf-8')).items():
                p=Path(info['path'])
                if not p.is_file() or digest(p)!=info['sha256']:raise ValueError('Sealed Input unavailable: '+n)
                if segmented:external[n]={k:v for k,v in info.items() if k!='path'}
                else:items[n]=p
        if segmented:
            for n,p in list(items.items()):
                if n.startswith('state/direct-rich/workspace/quality-completed/') and p.name.endswith('.quality.bin'):
                    if not p.resolve().is_relative_to(home):raise ValueError('Unsafe sealed archive')
                    external[n]={'bytes':p.stat().st_size,'sha256':digest(p),
                                 'output_relative':p.relative_to(home.parent).as_posix()}
                    del items[n]
        raw_size=sum(p.stat().st_size for p in items.values());largest_db=max(p.stat().st_size for p in items.values() if p.suffix=='.sqlite3')
        budget_root=target.parent.parent if target.parent.name=='checkpoints' else target.parent
        Budget(budget_root,18_000_000_000,min_free).check(raw_size+largest_db+32*MIB)
        files={};partial=target.parent/('.write-'+uuid.uuid4().hex+'.part')
        try:
            with TemporaryDirectory(dir=target.parent,prefix='.sql-snapshot-') as temp:
                scratch=Path(temp).resolve();assert scratch.parent==target.parent and scratch.name.startswith('.sql-snapshot-')
                with zipfile.ZipFile(partial,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=1,allowZip64=True) as z:
                    for n,p in sorted(items.items()):
                        selected=p
                        if p.suffix=='.sqlite3':
                            selected=scratch/'database.sqlite3'
                            with closing(sqlite3.connect(p.resolve().as_uri()+'?mode=ro',uri=True)) as src,closing(sqlite3.connect(selected)) as dst:src.backup(dst,pages=512)
                            check_database(selected)
                        h=hashlib.sha256();size=0
                        with selected.open('rb') as inp,z.open(n,'w',force_zip64=True) as out:
                            for chunk in iter(lambda:inp.read(MIB),b''):h.update(chunk);size+=len(chunk);out.write(chunk)
                        files[n]={'bytes':size,'sha256':h.hexdigest()}
                        if selected!=p:selected.unlink()
                    m={'format':FORMAT,'id':'direct-checkpoint-'+uuid.uuid4().hex,'created_at_utc':utcnow(),
                       'reason':reason,**observed,'files':files,'code_fingerprint':fingerprint({n:v for n,v in files.items() if n.startswith('code/')}),
                       'state_scope':'Complete direct local lane, metadata/catalog/cache and frozen candidate queue. No full dump checkpoint is required.',
                       'pause_flags_excluded':True}
                    if external:
                        m['external_files']=external
                        m['state_scope']='Mutable direct state + sealed user archives in this or prior saved Outputs. Keep all supplying Outputs.'
                    z.writestr('DIRECT_STATE.json',json.dumps(m,ensure_ascii=False).encode())
            with partial.open('r+b') as f:os.fsync(f.fileno())
            verify(partial);os.replace(partial,target)
            return m
        finally:partial.unlink(missing_ok=True)
def verify(source):
    m=manifest(source);source=Path(source)
    with ExitStack() as stack:
        z=stack.enter_context(zipfile.ZipFile(source)) if source.is_file() else None
        if z and (set(z.namelist())!=set(m['files'])|{'DIRECT_STATE.json'} or len(z.namelist())!=len(set(z.namelist()))):raise ValueError('Checkpoint inventory mismatch')
        for name,info in m['files'].items():
            path=(source/name).resolve() if not z else None
            if path and (not path.is_relative_to(source.resolve()) or path.is_symlink()):raise ValueError('Unsafe expanded payload')
            h=hashlib.sha256();size=0
            with (z.open(name) if z else path.open('rb')) as f:
                for b in iter(lambda:f.read(MIB),b''):h.update(b);size+=len(b)
            if size!=info['bytes'] or h.hexdigest()!=info['sha256']:raise ValueError('Checksum mismatch: '+name)
    external_sources(source,m.get('external_files',{}))
    return m
def restore(source,home):
    home=Path(home).resolve();m=verify(source)
    if home.exists():
        current=stats(home)
        if current['lineage']!=m['lineage'] or current['contract']!=m['contract']:raise ValueError('Existing local workspace belongs to another collection')
        return current  # Never overwrite live progress with an older Input.
    stage=home.parent/('.restore-'+uuid.uuid4().hex);stage.mkdir(parents=True)
    try:
        with ExitStack() as stack:
            z=stack.enter_context(zipfile.ZipFile(source)) if Path(source).is_file() else None
            for name in m['files']:
                if not name.startswith('state/'):continue
                target=stage/name[6:]
                if not target.resolve().is_relative_to(stage.resolve()):raise ValueError('State extraction leaves stage')
                target.parent.mkdir(parents=True,exist_ok=True)
                with (z.open(name) if z else (Path(source)/name).open('rb')) as inp,target.open('xb') as out:shutil.copyfileobj(inp,out,MIB)
        for path in stage.rglob('*.sqlite3'):check_database(path)
        external=external_sources(source,m.get('external_files',{}))
        if external:
            atomic_json(stage/'EXTERNAL_ARCHIVES.json',{n:{**m['external_files'][n],'path':str(p.resolve())} for n,p in external.items()})
        observed=stats(stage)
        for key in ['lineage','contract','candidate_statuses','verified_users','verified_hate_users','active_user']:
            if observed[key]!=m[key]:raise ValueError('Restored coordinator differs from checkpoint: '+key)
        os.replace(stage,home);return observed
    finally:
        if stage.exists():
            if stage.resolve().parent!=home.parent or not stage.name.startswith('.restore-'):raise ValueError('Unsafe owned restore cleanup')
            shutil.rmtree(stage)
def code_payloads(root):
    root=Path(root).resolve();names=json.loads((root/'CODE_FILES.json').read_text())
    result={}
    for name in names:
        p=(root/name).resolve()
        if not p.is_relative_to(root) or not p.is_file() or p.is_symlink():raise ValueError('Missing or unsafe packaged code')
        result['code/'+name]=p
    return result

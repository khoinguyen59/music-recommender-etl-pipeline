"""Immutable compressed feedback parts + a small transactional coordinator.

Original SQL column values are preserved, including raw JSON/provenance strings.
Files publish before their references/cursors commit; unreferenced files are inert.
"""
from contextlib import closing, contextmanager
import gzip
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import sqlite3
from tempfile import TemporaryDirectory
import time
import uuid
import zipfile

from .io import Budget, GIB, MIB, atomic_json, sha, utcnow,regular_files

FORMAT = 'listenbrainz-shards/v1'
PART_LIMIT = 16*MIB
DB_LIMIT = 512*MIB
SCHEMA = '''
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS users(name TEXT PRIMARY KEY COLLATE NOCASE,seed_count INTEGER NOT NULL DEFAULT 0,
 status TEXT NOT NULL DEFAULT 'pending',numeric_id INTEGER UNIQUE,data TEXT);
CREATE INDEX IF NOT EXISTS users_status_name ON users(status,name);
CREATE TABLE IF NOT EXISTS parts(id TEXT PRIMARY KEY,file TEXT UNIQUE NOT NULL,user_name TEXT NOT NULL,
 bytes INTEGER NOT NULL,raw_bytes INTEGER NOT NULL,rows INTEGER NOT NULL,sha256 TEXT NOT NULL,
 logical_sha256 TEXT NOT NULL,loves INTEGER NOT NULL,hates INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS parts_user ON parts(user_name,id);
CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,data TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'ready',
 completed_file TEXT,completed_sha256 TEXT);
CREATE INDEX IF NOT EXISTS jobs_status_id ON jobs(status,id);
CREATE TABLE IF NOT EXISTS assigned(name TEXT PRIMARY KEY COLLATE NOCASE,job_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS inventory(offset INTEGER PRIMARY KEY,data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS migration_users(name TEXT PRIMARY KEY,rows INTEGER NOT NULL,logical_sha256 TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS history_users(numeric_id INTEGER PRIMARY KEY,name TEXT UNIQUE NOT NULL,job_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS history_parts(id TEXT PRIMARY KEY,file TEXT UNIQUE NOT NULL,bytes INTEGER NOT NULL,
 sha256 TEXT NOT NULL,rows INTEGER NOT NULL,logical_sha256 TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS history_jobs(job_id TEXT NOT NULL,part_id TEXT NOT NULL,rows INTEGER NOT NULL,
 PRIMARY KEY(job_id,part_id));
CREATE TABLE IF NOT EXISTS history_batches(member INTEGER NOT NULL,row_group INTEGER NOT NULL,batch INTEGER NOT NULL,
 rows INTEGER NOT NULL,logical_sha256 TEXT NOT NULL,PRIMARY KEY(member,row_group,batch));
CREATE TABLE IF NOT EXISTS shared_responses(key TEXT PRIMARY KEY,file TEXT UNIQUE NOT NULL,bytes INTEGER NOT NULL,sha256 TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS bulk_sources(id TEXT PRIMARY KEY,kind TEXT NOT NULL,source TEXT NOT NULL,expected_sha256 TEXT NOT NULL,
 downloaded INTEGER NOT NULL DEFAULT 0,verified INTEGER NOT NULL DEFAULT 0,cursor INTEGER NOT NULL DEFAULT 0,processed INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS bulk_chunks(source_id TEXT NOT NULL,ordinal INTEGER NOT NULL,file TEXT UNIQUE NOT NULL,
 bytes INTEGER NOT NULL,sha256 TEXT NOT NULL,PRIMARY KEY(source_id,ordinal));
CREATE TABLE IF NOT EXISTS bulk_targets(name TEXT PRIMARY KEY COLLATE NOCASE);
CREATE TABLE IF NOT EXISTS bulk_identities(name TEXT PRIMARY KEY COLLATE NOCASE,numeric_id INTEGER NOT NULL,evidence TEXT NOT NULL,conflict INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS bulk_identity_numeric ON bulk_identities(numeric_id);
CREATE TABLE IF NOT EXISTS bulk_feedback_parts(id TEXT PRIMARY KEY,file TEXT UNIQUE NOT NULL,bytes INTEGER NOT NULL,sha256 TEXT NOT NULL,rows INTEGER NOT NULL,loves INTEGER NOT NULL,hates INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS bulk_feedback_index(name TEXT NOT NULL,part_id TEXT NOT NULL,rows INTEGER NOT NULL,PRIMARY KEY(name,part_id));
CREATE TABLE IF NOT EXISTS bulk_feedback_users(name TEXT PRIMARY KEY COLLATE NOCASE,rows INTEGER NOT NULL,raw_bytes INTEGER NOT NULL,missing_ids INTEGER NOT NULL DEFAULT 0);
'''


class ShardBudget(Budget):
    """Count immutable file sizes once; rescan only mutable/small directories.

    The runner is a single writer. New immutable files must be registered here
    immediately on publication, before their coordinator reference can commit.
    """
    def __init__(self,root,max_bytes,min_free):
        super().__init__(root,max_bytes,min_free);self.immutable={}
        for folder in ('parts','completed','history-parts','metadata-parts','bulk-sources','bulk-feedback','quality-completed'):
            p=self.root/folder
            if p.exists():
                for path,info in regular_files(p):self.immutable[str(Path(path).resolve())]=info.st_size
    def published(self,path):
        p=Path(path).resolve()
        if p.parent not in tuple(self.root/n for n in ('parts','completed','history-parts','metadata-parts','bulk-sources','bulk-feedback','quality-completed')):raise ValueError('Unexpected immutable publication path')
        self.immutable[str(p)]=p.stat().st_size
    def used(self):
        total=sum(self.immutable.values())
        for p in self.root.iterdir():
            if p.name in ('parts','completed','history-parts','metadata-parts','bulk-sources','bulk-feedback','quality-completed'):continue
            if p.is_symlink():raise ValueError('Workspace symlink refused')
            if p.is_file():
                try:total+=p.stat().st_size
                except FileNotFoundError:continue  # Live budget estimate; checkpoint inventory stays strict.
            elif p.is_dir():total+=sum(info.st_size for _,info in regular_files(p,allow_disappearing=True))
        return total


def digest(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda:f.read(MIB),b''):h.update(block)
    return h.hexdigest()


def encode(row):
    return (json.dumps(list(row),ensure_ascii=False,separators=(',',':'))+'\n').encode('utf-8')


def safe_relative(name):
    p=PurePosixPath(name)
    if not name or '\\' in name or ':' in name or p.is_absolute() or any(s in ('','..','.') for s in p.parts):
        raise ValueError('Unsafe shard path')
    return p


class Catalog:
    def __init__(self,root,*,max_bytes=12*GIB,min_free=5*GIB,max_control_bytes=DB_LIMIT):
        self.root=Path(root).resolve();self.budget=Budget(self.root,max_bytes,min_free)
        self.db=sqlite3.connect(self.root/'control.sqlite3',timeout=120)
        self.db.row_factory=sqlite3.Row
        self.db.execute('PRAGMA synchronous=FULL');self.db.execute('PRAGMA journal_mode=DELETE')
        page_size=self.db.execute('PRAGMA page_size').fetchone()[0]
        self.db.execute(f'PRAGMA max_page_count={max_control_bytes//page_size}')
        self.db.execute('PRAGMA temp_store=MEMORY');self.db.executescript(SCHEMA)
        self.budget=ShardBudget(self.root,max_bytes,min_free);self.budget.check()
        try:self.view=json.loads((self.root/'progress.json').read_text(encoding='utf-8'))
        except (OSError,ValueError):self.view={}
        if not isinstance(self.view,dict):self.view={}

    def close(self):self.db.close()

    def get(self,key,default=None):
        r=self.db.execute('SELECT value FROM meta WHERE key=?',(key,)).fetchone()
        return json.loads(r[0]) if r else default

    def set(self,key,value):
        self.db.execute('INSERT INTO meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',
                        (key,json.dumps(value,ensure_ascii=False)))

    @contextmanager
    def transaction(self,reserve=8*MIB):
        self.budget.check(reserve)
        with self.db:yield

    def progress(self,**fields):
        view=self.view
        view.update(fields,updated_at_utc=utcnow())
        view.update(users_checked=self.db.execute("SELECT COUNT(*) FROM users WHERE status!='pending'").fetchone()[0],
                    users_total=self.db.execute('SELECT COUNT(*) FROM users').fetchone()[0],
                    feedback_observations=self.db.execute('SELECT COALESCE(SUM(rows),0) FROM parts').fetchone()[0],
                    loves=self.db.execute('SELECT COALESCE(SUM(loves),0) FROM parts').fetchone()[0],
                    hates=self.db.execute('SELECT COALESCE(SUM(hates),0) FROM parts').fetchone()[0],
                    jobs_ready=self.db.execute("SELECT COUNT(*) FROM jobs WHERE status='ready'").fetchone()[0],
                    jobs_complete=self.db.execute("SELECT COUNT(*) FROM jobs WHERE status='complete'").fetchone()[0],
                    free_gib=round(shutil.disk_usage(self.root).free/GIB,2))
        bulk_rows,bulk_loves,bulk_hates=self.db.execute('SELECT COALESCE(SUM(rows),0),COALESCE(SUM(loves),0),COALESCE(SUM(hates),0) FROM bulk_feedback_parts').fetchone()
        view['bulk_feedback_observations']=bulk_rows
        view['feedback_observations']+=bulk_rows;view['loves']+=bulk_loves;view['hates']+=bulk_hates
        atomic_json(self.root/'progress.json',view,self.budget)
        return view

    def write_parts(self,name,rows,*,limit=PART_LIMIT):
        """Create bounded parts. No coordinator mutation until caller commits."""
        directory=self.root/'parts';directory.mkdir(exist_ok=True)
        pending=[];raw=0;chunk=[]
        def flush():
            nonlocal raw,chunk
            if not chunk:return
            logical=hashlib.sha256();loves=hates=0
            temp=directory/('.write-'+uuid.uuid4().hex+'.gz.part')
            try:
                with temp.open('xb') as f:
                    with gzip.GzipFile(fileobj=f,mode='wb',filename='',mtime=0,compresslevel=3) as zipped:
                        for row,b in chunk:
                            zipped.write(b);logical.update(b);loves+=row[4]==1;hates+=row[4]==-1
                    f.flush();os.fsync(f.fileno())
                item_id=sha((name+'|'+logical.hexdigest()).encode())
                # Opaque extension prevents Kaggle recursively expanding gzip.
                # The payload encoding is still gzip JSONL.
                target=directory/(item_id+'.feedback.bin')
                prior=self.db.execute('SELECT file,sha256 FROM parts WHERE id=?',(item_id,)).fetchone()
                if prior:
                    from .shared_history import authenticated
                    target=authenticated(self,prior['file'],prior['sha256'])
                actual=digest(temp)
                if target.exists():
                    # Gzip bytes can differ across platforms/zlib versions.
                    # The logical digest below is the content identity; keep
                    # and authenticate the existing compressed representation.
                    actual=digest(target)
                    temp.unlink()
                else:os.replace(temp,target)
                if isinstance(self.budget,ShardBudget) and target.is_relative_to(self.root):self.budget.published(target)
                # Verify the logical rows before the part can become referenced.
                check=hashlib.sha256();n=0
                with gzip.open(target,'rb') as f:
                    for b in f:
                        row=json.loads(b);assert row[0].casefold()==name.casefold() and len(row)==7
                        check.update(b);n+=1
                assert check.hexdigest()==logical.hexdigest() and n==len(chunk)
                pending.append({'id':item_id,'file':prior['file'] if prior else target.relative_to(self.root).as_posix(),
                                'user_name':name,'bytes':target.stat().st_size,'raw_bytes':raw,
                                'rows':n,'sha256':actual,'logical_sha256':logical.hexdigest(),
                                'loves':loves,'hates':hates})
            finally:temp.unlink(missing_ok=True)
            raw=0;chunk=[]
        for row in rows:
            row=list(row);b=encode(row)
            if row[0].casefold()!=name.casefold() or len(row)!=7:raise ValueError('Shard owner/schema mismatch')
            if len(b)>2*MIB:raise ValueError('Individual feedback row exceeds 2 MiB')
            if chunk and raw+len(b)>limit:flush()
            if not chunk:self.budget.check(limit+MIB)
            chunk.append((row,b));raw+=len(b)
        flush();return pending

    def register_parts(self,parts):
        for p in parts:
            self.db.execute('INSERT OR IGNORE INTO parts VALUES (?,?,?,?,?,?,?,?,?,?)',
                tuple(p[k] for k in ('id','file','user_name','bytes','raw_bytes','rows','sha256','logical_sha256','loves','hates')))

    def seal_jobs(self,*,max_users=20,max_raw=32*MIB,flush=True):
        users=self.db.execute("SELECT name,numeric_id FROM users WHERE status='eligible' AND name NOT IN (SELECT name FROM assigned) ORDER BY name").fetchall()
        group=[];size=0
        def seal():
            nonlocal group,size
            if not group:return
            names=[r['name'] for r in group]
            parts=[]
            for name in names:parts.extend(dict(p) for p in self.db.execute('SELECT * FROM parts WHERE user_name=? ORDER BY id',(name,)))
            core={'lineage':self.get('lineage'),'users':names,'part_ids':[p['id'] for p in parts]}
            bulk_parts=sorted({p[0] for name in names for p in self.db.execute('SELECT part_id FROM bulk_feedback_index WHERE name=?',(name,))})
            if bulk_parts:core['bulk_part_ids']=bulk_parts
            job_id='job-'+sha(json.dumps(core,sort_keys=True).encode())[:24]
            item={**core,'id':job_id,'parts':parts,'created_at_utc':utcnow(),
                  'scope':'Exactly this sealed user cohort; source histories use the original pinned snapshot'}
            with self.transaction():
                self.db.execute('INSERT OR IGNORE INTO jobs(id,data) VALUES (?,?)',(job_id,json.dumps(item,ensure_ascii=False)))
                self.db.executemany('INSERT INTO assigned VALUES (?,?)',[(name,job_id) for name in names])
            group=[];size=0
        for user in users:
            n=self.db.execute('SELECT COALESCE(SUM(raw_bytes),0) FROM parts WHERE user_name=?',(user['name'],)).fetchone()[0]
            bulk_size=self.db.execute('SELECT raw_bytes FROM bulk_feedback_users WHERE name=?',(user['name'],)).fetchone()
            if bulk_size:n+=bulk_size[0]
            if group and (len(group)>=max_users or size+n>max_raw):seal()
            group.append(user);size+=n
        if flush or len(group)>=max_users or size>=max_raw:seal()

    def iter_part(self,p):
        from .shared_history import authenticated
        path=authenticated(self,p['file'],p['sha256'])
        if path.stat().st_size!=p['bytes'] or digest(path)!=p['sha256']:raise ValueError('Part checksum mismatch')
        n=0;h=hashlib.sha256()
        with gzip.open(path,'rb') as f:
            for b in f:
                if len(b)>2*MIB:raise ValueError('Oversized part row')
                h.update(b);n+=1;yield json.loads(b)
        if n!=p['rows'] or h.hexdigest()!=p['logical_sha256']:raise ValueError('Part logical checksum mismatch')


def migrate_database(database,destination,*,source_marker=None,resume_stage=None):
    """Only pre-history v4 checkpoints; original DB is opened immutable/read-only."""
    destination=Path(destination).resolve()
    if destination.exists():raise FileExistsError('Migration destination exists; no overwrite')
    stage=Path(resume_stage).resolve() if resume_stage else destination.parent/('.migrating-'+uuid.uuid4().hex)
    if resume_stage:
        if stage.parent!=destination.parent or not stage.name.startswith('.migrating-') or not (stage/'control.sqlite3').is_file():
            raise ValueError('Invalid owned migration staging directory')
    else:stage.mkdir(parents=True)
    cat=Catalog(stage);published=False
    try:
        with closing(sqlite3.connect(Path(database).resolve().as_uri()+'?mode=ro&immutable=1',uri=True)) as old:
            old.row_factory=sqlite3.Row
            if old.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('Source SQLite integrity failure')
            for table in ('listens','recordings','artists','batches','candidate_metrics','retained_pairs','user_preferences'):
                if old.execute(f'SELECT 1 FROM {table} LIMIT 1').fetchone():
                    raise ValueError('Migration supports pre-history checkpoint only; no source rows were discarded')
            meta=dict(old.execute('SELECT key,value FROM meta'))
            plan=json.loads(meta['plan'])
            if not plan.get('policy',{}).get('include_hates'):raise ValueError('Expected v4 love/hate checkpoint')
            signature=sha(json.dumps({'plan':plan,'marker':source_marker},sort_keys=True).encode())
            if resume_stage:
                if cat.get('lineage')!=signature or cat.get('plan')!=plan:raise ValueError('Migration resume source mismatch')
            else:
                with cat.transaction():
                    cat.db.executemany('INSERT INTO meta VALUES (?,?)',meta.items())
                    cat.set('lineage',signature);cat.set('layout',FORMAT)
                    cat.db.executemany('INSERT INTO users VALUES (?,?,?,?,?)',old.execute('SELECT * FROM users ORDER BY name'))
            source_count=0;logical=hashlib.sha256();target_count=0
            nonempty={r[0].casefold() for r in old.execute('SELECT DISTINCT name FROM feedback')}
            for user in cat.db.execute('SELECT name FROM users ORDER BY name').fetchall():
                name=user['name'];user_hash=hashlib.sha256();n=0
                if name.casefold() not in nonempty:continue
                def incoming():
                    nonlocal n,source_count
                    for row in old.execute('SELECT * FROM feedback WHERE name=? ORDER BY ident',(name,)):
                        body=encode(row);logical.update(body);user_hash.update(body);n+=1;source_count+=1
                        yield row
                done=cat.db.execute('SELECT * FROM migration_users WHERE name=?',(name,)).fetchone()
                if done:
                    for _ in incoming():pass
                    if n!=done['rows'] or user_hash.hexdigest()!=done['logical_sha256']:raise ValueError('Previously migrated user differs from source')
                    parts=[dict(r) for r in cat.db.execute('SELECT * FROM parts WHERE user_name=?',(name,))]
                    def first_ident(p):
                        with gzip.open(cat.root/p['file'],'rb') as f:return json.loads(f.readline())[1]
                    parts.sort(key=first_ident)
                else:
                    parts=cat.write_parts(name,incoming())
                    with cat.transaction():
                        cat.register_parts(parts)
                        cat.db.execute('INSERT INTO migration_users VALUES (?,?,?)',(name,n,user_hash.hexdigest()))
                # Independent replay; verify every original SQL value including raw JSON.
                check=hashlib.sha256();observed=0
                for part in parts:
                    for row in cat.iter_part(part):check.update(encode(row));observed+=1
                if observed!=n or check.hexdigest()!=user_hash.hexdigest():raise ValueError('Migration row mismatch')
                target_count+=observed
                if source_count and source_count%50000<n:print(json.dumps({'event':'migration','feedback_rows':source_count}),flush=True)
            if source_count!=old.execute('SELECT COUNT(*) FROM feedback').fetchone()[0] or target_count!=source_count:
                raise ValueError('Feedback count mismatch')
            for table in ('users','meta'):
                # Original values/cursors remain byte-identical, not re-serialized.
                for row in old.execute(f'SELECT * FROM {table}'):
                    key=row[0];found=cat.db.execute(f'SELECT * FROM {table} WHERE '+('name' if table=='users' else 'key')+'=?',(key,)).fetchone()
                    if tuple(row)!=tuple(found):raise ValueError(f'{table} preservation failure')
            cat.seal_jobs()
            report={'format':FORMAT,'valid':True,'created_at_utc':utcnow(),'source_checkpoint':source_marker,
                    'lineage':signature,'source_feedback_rows':source_count,'target_feedback_rows':target_count,
                    'original_columns_and_raw_json_preserved':True,'original_meta_and_cursors_preserved':True,
                    'source_logical_sha256':logical.hexdigest(),'users':cat.db.execute('SELECT COUNT(*) FROM users').fetchone()[0],
                    'users_checked':cat.db.execute("SELECT COUNT(*) FROM users WHERE status!='pending'").fetchone()[0],
                    'parts':cat.db.execute('SELECT COUNT(*) FROM parts').fetchone()[0],
                    'ready_jobs':cat.db.execute('SELECT COUNT(*) FROM jobs').fetchone()[0],
                    'feedback_counts':{str(score):n for score,n in old.execute('SELECT score,COUNT(*) FROM feedback GROUP BY score')},
                    'history_rows':0,'note':'No rows removed from source; pending user observations retained but not sealed until completion.'}
            atomic_json(stage/'MIGRATION.json',report,cat.budget)
            cat.set('migration_report',report);cat.db.commit();cat.progress(phase='migrated',status='ready')
        cat.close();cat=None
        os.replace(stage,destination);published=True
        return report
    finally:
        if cat:cat.close()
        # Preserve an unfinished migration for diagnosis; never touch source files.
        if not published:print('Unpublished migration retained:',stage,flush=True)


def snapshot(cat,store,*,active_database=None):
    """Self-contained ZIP: frozen coordinator + immutable referenced files."""
    if cat.get('execution_engine')=='single-pass/v1':raise ValueError('Use the single-pass directory checkpoint; legacy ZIP omits global/bulk data')
    store=Path(store).resolve();store.mkdir(parents=True,exist_ok=True)
    if store.is_relative_to(cat.root):raise ValueError('Checkpoint store must be outside active workspace')
    cat.budget.check(64*MIB)
    token='sharded-checkpoint-'+uuid.uuid4().hex
    partial=store/(token+'.zip.part');output=store/(token+'.zip')
    try:
        with TemporaryDirectory(prefix='lb-sharded-save-') as scratch:
            scratch=Path(scratch);control=scratch/'control.sqlite3'
            with closing(sqlite3.connect(control)) as target:cat.db.backup(target)
            with closing(sqlite3.connect(control)) as frozen:
                refs={r[0]:r[1] for r in frozen.execute('SELECT file,sha256 FROM parts')}
                refs.update({r[0]:r[1] for r in frozen.execute("SELECT completed_file,completed_sha256 FROM jobs WHERE status='complete'") if r[0]})
                lineage=json.loads(frozen.execute("SELECT value FROM meta WHERE key='lineage'").fetchone()[0])
            files={'control.sqlite3':control}
            for name,expected_hash in refs.items():
                p=cat.root/str(safe_relative(name))
                if digest(p)!=expected_hash:raise ValueError('Immutable referenced file changed; previous checkpoint retained')
                files[name]=p
            for name in ('MIGRATION.json','progress.json'):
                if (cat.root/name).exists():files[name]=cat.root/name
            current=cat.get('active_job')
            if current and active_database and Path(active_database).is_file():
                copy=scratch/'worker.sqlite3'
                with closing(sqlite3.connect(Path(active_database).resolve().as_uri()+'?mode=ro',uri=True,timeout=120)) as src:
                    with closing(sqlite3.connect(copy)) as target:src.backup(target)
                files['workers/'+current+'/state.sqlite3']=copy
                # A completed archive may have published before the status commit.
                completed=cat.root/'completed'/(current+'.zip')
                if completed.exists():files[completed.relative_to(cat.root).as_posix()]=completed
            expected={}
            with zipfile.ZipFile(partial,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=3,allowZip64=True) as z:
                for name,p in sorted(files.items()):
                    safe_relative(name)
                    size=p.stat().st_size
                    if shutil.disk_usage(store).free<size+5*GIB:raise ValueError('Checkpoint reserve reached; prior ZIP retained')
                    expected[name]={'bytes':size,'sha256':digest(p)}
                    # Already-compressed immutable parts/results must not inflate.
                    z.write(p,arcname=name,compress_type=zipfile.ZIP_STORED if name.endswith(('.gz','.zip','.bin')) else zipfile.ZIP_DEFLATED)
                manifest={'format':FORMAT,'created_at_utc':utcnow(),'lineage':lineage,'files':expected}
                z.writestr('SHARDED.json',json.dumps(manifest,ensure_ascii=False,indent=2))
            verify_bundle(partial)
            if partial.stat().st_size>5*GIB:raise ValueError('Checkpoint exceeds 5 GiB transfer quota; prior ZIP retained')
            os.replace(partial,output)
            atomic_json(store/'LATEST_SHARDED.json',{'file':output.name,'sha256':digest(output),
                        'bytes':output.stat().st_size,'created_at_utc':manifest['created_at_utc'],'lineage':lineage})
        for old in sorted(store.glob('sharded-checkpoint-*.zip'),key=lambda p:p.stat().st_mtime,reverse=True)[2:]:old.unlink()
        return output
    finally:partial.unlink(missing_ok=True)


def verify_bundle(path,*,destination=None,max_raw_bytes=16*GIB):
    """Bounded safe extraction with full hashes; immutable Input is never altered."""
    with zipfile.ZipFile(path) as z:
        infos=z.infolist();names=[i.filename for i in infos]
        if len(names)>100000 or len(names)!=len(set(names)) or 'SHARDED.json' not in names:raise ValueError('Invalid shard ZIP inventory')
        if z.getinfo('SHARDED.json').file_size>32*MIB:raise ValueError('Manifest exceeds limit')
        manifest=json.loads(z.read('SHARDED.json'))
        if manifest.get('format')!=FORMAT or set(names)!=set(manifest['files'])|{'SHARDED.json'}:raise ValueError('Shard ZIP manifest mismatch')
        if sum(i.file_size for i in infos)>max_raw_bytes:raise ValueError('Restored bundle exceeds workspace quota')
        if 'control.sqlite3' not in manifest['files']:raise ValueError('Missing coordinator')
        for name,expected in manifest['files'].items():
            safe_relative(name);info=z.getinfo(name)
            if info.file_size!=expected['bytes'] or info.external_attr>>16&0o170000==0o120000:raise ValueError('Invalid bundle file')
            target=None;stream=None
            try:
                if destination:
                    target=Path(destination)/name;target.parent.mkdir(parents=True,exist_ok=True)
                    stream=target.open('xb')
                else:stream=None
                h=hashlib.sha256();n=0
                with z.open(name) as f:
                    for b in iter(lambda:f.read(MIB),b''):
                        n+=len(b);h.update(b)
                        if stream:stream.write(b)
                if n!=expected['bytes'] or h.hexdigest()!=expected['sha256']:raise ValueError('Bundle checksum mismatch')
            finally:
                if destination and stream:stream.close()
        return manifest


def restore_bundle(path,root,*,expected_policy=None):
    root=Path(root).resolve()
    if root.exists() and any(root.iterdir()):raise FileExistsError('Active workspace exists; never overwrite it')
    root.parent.mkdir(parents=True,exist_ok=True)
    stage=root.parent/('.restoring-'+uuid.uuid4().hex);stage.mkdir()
    try:
        with zipfile.ZipFile(path) as z:
            declared=sum(i.file_size for i in z.infolist())
        if shutil.disk_usage(stage).free<declared+5*GIB:raise ValueError('Restore reserve reached')
        m=verify_bundle(path,destination=stage)
        with closing(sqlite3.connect(stage/'control.sqlite3')) as db:
            if db.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('Coordinator SQLite corrupt')
            plan=json.loads(db.execute("SELECT value FROM meta WHERE key='plan'").fetchone()[0])
            lineage=json.loads(db.execute("SELECT value FROM meta WHERE key='lineage'").fetchone()[0])
            if lineage!=m['lineage'] or expected_policy is not None and plan['policy']!=expected_policy:raise ValueError('Wrong lineage or policy')
            for table,column in (('parts','file'),('jobs','completed_file')):
                for name, in db.execute(f'SELECT {column} FROM {table} WHERE {column} IS NOT NULL'):
                    if name not in m['files']:raise ValueError('Coordinator references missing immutable data')
            for name,expected_hash in db.execute('SELECT file,sha256 FROM parts'):
                if m['files'][name]['sha256']!=expected_hash:raise ValueError('Part/coordinator hash disagreement')
            for name,expected_hash in db.execute("SELECT completed_file,completed_sha256 FROM jobs WHERE status='complete'"):
                if m['files'][name]['sha256']!=expected_hash:raise ValueError('Completed job/coordinator hash disagreement')
        for worker in stage.glob('workers/*/state.sqlite3'):
            with closing(sqlite3.connect(worker)) as db:
                if db.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('Worker SQLite corrupt')
                with db:db.execute("DELETE FROM meta WHERE key IN ('published_manifest','export_attempt')")
        if root.exists():root.rmdir()
        os.replace(stage,root);return m
    except BaseException:
        # Only this owned unpublished staging tree; original checkpoint untouched.
        if stage.resolve().parent==root.parent and stage.name.startswith('.restoring-'):shutil.rmtree(stage)
        raise

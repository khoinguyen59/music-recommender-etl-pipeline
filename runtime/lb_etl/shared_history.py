"""One pinned source cursor; bounded immutable Parquet output for all frozen users.

Files publish before references and cursor commit together. Source observations
remain auditable; the existing worker event primary key performs final dedup.
"""
from collections import Counter
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import uuid

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import scan
from .io import MIB, sha, utcnow
from .shards import digest, encode, safe_relative

ENGINE = 'single-pass/v1'
SCHEMA = pa.schema([('job_id',pa.string()),('event_key',pa.string()),('user_id',pa.int64()),
                    ('listened_at',pa.int64()),('recording_mbid',pa.string()),('data',pa.string())])


def enable(cat):
    """Add execution metadata only. Never discard old feedback, jobs or workers."""
    engine=cat.get('execution_engine')
    if engine not in (None,ENGINE):raise ValueError('Unsupported execution engine; no reset')
    with cat.transaction():
        cat.set('execution_engine',ENGINE)
        if not cat.get('single_pass_enabled_at'):cat.set('single_pass_enabled_at',utcnow())


def freeze_users(cat):
    if cat.db.execute("SELECT 1 FROM users WHERE status='pending' LIMIT 1").fetchone():
        raise ValueError('Finish candidate collection before freezing the one-pass user universe')
    cat.seal_jobs()
    rows=[tuple(r) for r in cat.db.execute('''SELECT u.numeric_id,u.name,a.job_id FROM users u
        JOIN assigned a ON a.name=u.name WHERE u.status='eligible' ORDER BY u.numeric_id''')]
    eligible=cat.db.execute("SELECT COUNT(*) FROM users WHERE status='eligible'").fetchone()[0]
    if len(rows)!=eligible or any(type(r[0]) is not int for r in rows):raise ValueError('Eligible user assignment/identity incomplete')
    signature=sha(json.dumps({'users':rows,'source':cat.get('plan')['sources']['listens']},sort_keys=True).encode())
    frozen=cat.get('history_universe_sha256')
    if frozen:
        actual=[tuple(r) for r in cat.db.execute('SELECT numeric_id,name,job_id FROM history_users ORDER BY numeric_id')]
        if frozen!=signature or actual!=rows:raise ValueError('Frozen user universe changed; explicit backfill required, never reset cursor')
        return len(rows)
    with cat.transaction():
        cat.db.executemany('INSERT INTO history_users VALUES (?,?,?)',rows)
        cat.set('history_universe_sha256',signature)
        cat.set('history_source',cat.get('plan')['sources']['listens'])
    return len(rows)


def authenticated(cat,relative,expected):
    """Hash once per unchanged immutable file per runner, not per cohort."""
    from .segmented import resolve
    path=resolve(cat,relative,expected);info=path.stat()
    key=(str(path),relative,info.st_size,info.st_mtime_ns,info.st_ctime_ns,info.st_ino)
    cache=getattr(cat,'_immutable_verified',None)
    if cache is None:cache=cat._immutable_verified={}
    if cache.get(key)!=expected:
        from .segmented import immutable_digest
        if immutable_digest(path)!=expected:raise ValueError('Shared immutable file checksum mismatch')
        cache[key]=expected
    return path


class ScanState:
    """The existing source reader, with coordinator-backed global scan metadata."""
    def __init__(self,cat,tick):
        self.cat=cat;self.db=cat.db;self.tick=tick;self.sink=None
    def get(self,key,default=None):
        return self.cat.get(key if key=='plan' else 'shared_scan:'+key,default)
    def set(self,key,value):self.cat.set('shared_scan:'+key,value)
    @contextmanager
    def transaction(self,reserve=8*MIB):
        # A skip/end cursor may not jump over uncommitted buffered observations.
        if self.sink:self.sink.flush()
        with self.cat.transaction(reserve):yield
    def snapshot(self,phase,**fields):self.progress(**fields)
    def progress(self,**fields):
        fields.pop('phase',None);fields.pop('status',None)
        self.cat.view.update(phase='global_history',global_scan_percent=fields.pop('scan_percent',self.cat.view.get('global_scan_percent',0)),
                             history_observations=self.cat.get('shared_scan:listens_stored_count',0),**fields)
        self.tick()


class HistorySink:
    def __init__(self,cat,state,*,buffer_bytes=16*MIB):
        self.cat,self.state=cat,state;state.sink=self
        self.users={r['numeric_id']:r['name'] for r in cat.db.execute('SELECT * FROM history_users')}
        self.jobs={r['numeric_id']:r['job_id'] for r in cat.db.execute('SELECT * FROM history_users')}
        self.limit=buffer_bytes;self.events=[];self.markers=[];self.raw=0;self.cursor=None

    def commit_batch(self,state,member,group,batch,rows,users,next_cursor,*,source_rows=None,row_offsets=None):
        source_rows=len(rows) if source_rows is None else source_rows
        offsets=list(range(len(rows))) if row_offsets is None else row_offsets
        if len(offsets)!=len(rows) or any(type(i) is not int or not 0<=i<source_rows for i in offsets) or any(a>=b for a,b in zip(offsets,offsets[1:])):
            raise ValueError('Invalid source row offsets')
        values=[];raw=0;logical=hashlib.sha256()
        for offset,row in zip(offsets,rows):
            uid=row['user_id']
            if uid not in self.users:continue
            event,value,data=scan.normalize(row,self.users[uid],member['name'],group,batch*scan.BATCH_SIZE+offset)
            item=[self.jobs[uid],event,uid,value['listened_at'],value['recording_mbid'],data]
            body=encode(item);logical.update(body);raw+=len(body);values.append(item)
        key=(member['header_offset'],group,batch)
        mark=(*key,source_rows,logical.hexdigest())
        prior=self.cat.db.execute('SELECT rows,logical_sha256 FROM history_batches WHERE member=? AND row_group=? AND batch=?',key).fetchone()
        if prior:
            if tuple(prior)!=mark[3:]:raise ValueError('Source batch replay differs from committed observations')
            return
        for existing in self.markers:
            if existing[:3]==key:
                if existing!=mark:raise ValueError('Buffered batch replay differs')
                return
        if self.events and self.raw+raw>self.limit:self.flush()
        self.events.extend(values);self.raw+=raw;self.markers.append(mark);self.cursor=dict(next_cursor)
        if self.raw>=self.limit or len(self.markers)>=256:self.flush()

    def flush(self):
        if not self.markers:return
        part=None
        if self.events:
            self.cat.budget.check(self.raw+MIB)
            logical=hashlib.sha256()
            for row in self.events:logical.update(encode(row))
            ident=sha(json.dumps([self.cat.get('history_universe_sha256'),self.markers,logical.hexdigest()],sort_keys=True).encode())
            folder=self.cat.root/'history-parts';folder.mkdir(exist_ok=True)
            path=folder/(ident+'.history.parquet');temp=folder/('.write-'+uuid.uuid4().hex+'.part')
            try:
                if not path.exists():
                    # Stable grouping permits local row-group pruning by job.
                    records=[dict(zip(SCHEMA.names,r)) for r in sorted(self.events,key=lambda r:r[0])]
                    pq.write_table(pa.Table.from_pylist(records,schema=SCHEMA),temp,compression='zstd',row_group_size=512)
                    with temp.open('r+b') as f:os.fsync(f.fileno())
                    os.replace(temp,path)
                # An orphan from an interrupted publication is reused only if exact.
                observed=pq.read_table(path).to_pylist()
                actual=hashlib.sha256()
                for r in observed:actual.update(encode([r[n] for n in SCHEMA.names]))
                sorted_hash=hashlib.sha256()
                for r in sorted(self.events,key=lambda r:r[0]):sorted_hash.update(encode(r))
                if actual.hexdigest()!=sorted_hash.hexdigest():raise ValueError('Orphan history part differs; refusing overwrite')
                part=(ident,path.relative_to(self.cat.root).as_posix(),path.stat().st_size,digest(path),len(self.events),actual.hexdigest())
                self.cat.budget.published(path)
            finally:temp.unlink(missing_ok=True)
        with self.cat.transaction(8*MIB):
            if part:
                self.cat.db.execute('INSERT INTO history_parts VALUES (?,?,?,?,?,?)',part)
                self.cat.db.executemany('INSERT INTO history_jobs VALUES (?,?,?)',[(job,part[0],count) for job,count in Counter(r[0] for r in self.events).items()])
            self.cat.db.executemany('INSERT INTO history_batches VALUES (?,?,?,?,?)',self.markers)
            self.state.set('scan_cursor',self.cursor)
            self.state.set('listens_stored_count',self.state.get('listens_stored_count',0)+len(self.events))
        self.events=[];self.markers=[];self.raw=0;self.cursor=None


def scan_all(cat,http,tick,*,max_batches=None,max_members=None,inventory=None,buffer_bytes=16*MIB):
    freeze_users(cat)
    if cat.get('shared_scan:scan_done'):return True
    if cat.get('history_source')!=cat.get('plan')['sources']['listens']:raise ValueError('Pinned history source changed')
    state=ScanState(cat,tick);sink=HistorySink(cat,state,buffer_bytes=buffer_bytes)
    complete=scan.scan(state,http,cat.get('history_source'),history_sink=sink,max_batches=max_batches,max_members=max_members,inventory=inventory)
    sink.flush()
    return complete


def materialize_history(cat,job,state,tick):
    if not cat.get('shared_scan:scan_done'):raise ValueError('Cannot derive counts from an incomplete global scan')
    if state.get('shared_history_import_done'):return
    users={r['numeric_id'] for r in cat.db.execute('SELECT numeric_id FROM history_users WHERE job_id=?',(job['id'],))}
    for p in cat.db.execute('''SELECT p.* FROM history_parts p JOIN history_jobs j ON j.part_id=p.id
                              WHERE j.job_id=? ORDER BY p.rowid''',(job['id'],)):
        key='import_history_part:'+p['id']
        if state.get(key):continue
        path=authenticated(cat,p['file'],p['sha256']);remote=pq.ParquetFile(path)
        groups=[];column=remote.schema.names.index('job_id')
        for group in range(remote.num_row_groups):
            stats=remote.metadata.row_group(group).column(column).statistics
            if stats is None or not stats.has_min_max or stats.min<=job['id']<=stats.max:groups.append(group)
        # Part is bounded; import marker and all its rows commit atomically.
        with state.transaction(64*MIB):
            added=0
            for batch in remote.iter_batches(batch_size=2000,row_groups=groups):
                matches=batch.filter(pc.equal(batch.column('job_id'),job['id'])).to_pylist()
                if any(r['user_id'] not in users for r in matches):raise ValueError('Shared history ownership mismatch')
                events=[tuple(r[n] for n in SCHEMA.names[1:]) for r in matches]
                result=state.db.executemany('INSERT OR IGNORE INTO listens VALUES (?,?,?,?,?)',events)
                added+=max(0,result.rowcount)
            if added:state.bump_revision()
            state.set(key,True)
        tick(worker=state)
    with state.transaction(16*MIB):
        state.db.execute('INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM listens WHERE recording_mbid IS NOT NULL')
        state.db.execute('INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM feedback WHERE recording_mbid IS NOT NULL')
        state.set('listens_stored_count',state.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0])
        state.set('scan_done',True);state.set('shared_history_import_done',True)
    state.snapshot('history_import',scan_percent=100)

"""One resumable, source-wide two-column index; selective full user imports.

This process talks only to the public dump host, independently of the one
ListenBrainz API collector. Never infer a complete user from a partial member.
"""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import time
import uuid
from urllib.parse import quote

import pyarrow.compute as pc
import pyarrow.parquet as pq
from lb_etl.dump import RangeFile, next_member, pin
from lb_etl.io import MIB, atomic_json, utcnow, writer_lock
from lb_etl.quality_history import accumulate
from lb_etl import scan
from lb_etl.profiles import LB
from bounded_rich_history import normalize,IncompleteObservation

SCHEMA = '''CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS members(offset INTEGER PRIMARY KEY,data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS observations(numeric_id INTEGER NOT NULL,member INTEGER NOT NULL,
 first_at INTEGER NOT NULL,last_at INTEGER NOT NULL,rows INTEGER NOT NULL,
 PRIMARY KEY(numeric_id,member));
CREATE INDEX IF NOT EXISTS observations_user ON observations(numeric_id,member);'''


def connect(path):
    db=sqlite3.connect(path,timeout=30);db.row_factory=sqlite3.Row
    db.execute('PRAGMA synchronous=FULL');db.execute('PRAGMA journal_mode=DELETE')
    db.executescript(SCHEMA)
    return db


def get(db,key,default=None):
    r=db.execute('SELECT value FROM meta WHERE key=?',(key,)).fetchone()
    return json.loads(r[0]) if r else default


def put(db,key,value):
    db.execute('INSERT INTO meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',
               (key,json.dumps(value)))


def commit_member(db,member,aggregate):
    """Counts and cursor commit together; crash/replay cannot double count."""
    with db:
        previous=db.execute('SELECT data FROM members WHERE offset=?',(member['header_offset'],)).fetchone()
        if previous:
            if json.loads(previous[0])!=member:raise ValueError('Indexed source member changed')
        else:
            db.executemany('INSERT INTO observations VALUES (?,?,?,?,?)',
                [(uid,member['header_offset'],*value) for uid,value in aggregate.items()])
            db.execute('INSERT INTO members VALUES (?,?)',(member['header_offset'],json.dumps(member)))
        put(db,'cursor',member['next_offset'])


def index_one(db,http,source,tick):
    if get(db,'done'):return True
    member=next_member(http,source,get(db,'cursor',0))
    if member is None:
        if not db.execute('SELECT 1 FROM members LIMIT 1').fetchone():raise ValueError('No source Parquet members')
        with db:put(db,'done',True);put(db,'cursor',source['bytes'])
        return True
    aggregate={}
    if member['regular'] and member['name'].endswith('.parquet'):
        with RangeFile(http,source,member['data_offset'],member['size'],block_size=MIB,cache_blocks=32) as remote:
            reader=pq.ParquetFile(remote,pre_buffer=False,buffer_size=0)
            for batch in reader.iter_batches(batch_size=65536,columns=['user_id','listened_at'],use_threads=True):
                accumulate(aggregate,batch);tick()
        commit_member(db,member,aggregate)
    else:
        with db:put(db,'cursor',member['next_offset'])
    tick()
    return False


def user_evidence(path,uid):
    with closing(connect(path)) as db:
        if not get(db,'done'):return None
        rows=db.execute('SELECT member,first_at,last_at,rows FROM observations WHERE numeric_id=? ORDER BY member',(uid,)).fetchall()
        if not rows:return {'rows':0,'members':[],'source':get(db,'source')}
        return {'rows':sum(r['rows'] for r in rows),'first_at':min(r['first_at'] for r in rows),
                'last_at':max(r['last_at'] for r in rows),'members':[dict(r) for r in rows],'source':get(db,'source')}


def import_user(state,http,path,name,uid,tick):
    if state.get('expanded_source_history_done'):return
    evidence=user_evidence(path,uid)
    if evidence is None:raise ValueError('Full source index is not complete')
    if not evidence['rows']:raise ValueError('User has no observations in pinned full source')
    prior=state.get('expanded_source_pin')
    if prior is not None and prior!=evidence['source']:raise ValueError('Worker source changed; no cursor reset')
    with state.transaction():state.set('expanded_source_pin',evidence['source'])
    with closing(connect(path)) as index:
        for entry in evidence['members']:
            member=json.loads(index.execute('SELECT data FROM members WHERE offset=?',(entry['member'],)).fetchone()[0])
            key='expanded_import:'+str(entry['member'])
            checkpoint=state.get(key,{'group':0,'batch':0,'rows':0,'done':False})
            if checkpoint['done']:continue
            with RangeFile(http,evidence['source'],member['data_offset'],member['size'],block_size=MIB,cache_blocks=32) as remote:
                reader=pq.ParquetFile(remote,pre_buffer=False,buffer_size=0)
                if set(reader.schema_arrow.names)!=scan.EXPECTED_COLUMNS:raise ValueError('Dump schema changed')
                col=reader.schema.names.index('user_id')
                for group in range(checkpoint['group'],reader.num_row_groups):
                    stats=reader.metadata.row_group(group).column(col).statistics
                    if stats is not None and stats.has_min_max and not stats.min<=uid<=stats.max:continue
                    for number,batch in enumerate(reader.iter_batches(batch_size=8192,row_groups=[group],use_threads=True)):
                        if group==checkpoint['group'] and number<checkpoint['batch']:continue
                        indices=pc.indices_nonzero(pc.equal(batch.column('user_id'),uid)).to_pylist()
                        values=batch.filter(pc.equal(batch.column('user_id'),uid)).to_pylist()
                        events=[]
                        for offset,row in zip(indices,values):
                            event,value,data=scan.normalize(row,name,member['name'],group,number*8192+offset)
                            value['source'].update(source=evidence['source'],kind='pinned_full_source')
                            events.append((event,uid,value['listened_at'],value['recording_mbid'],json.dumps(value,ensure_ascii=False)))
                        with state.transaction(32*MIB):
                            state.db.executemany('INSERT OR IGNORE INTO listens VALUES (?,?,?,?,?)',events)
                            checkpoint={'group':group,'batch':number+1,'rows':checkpoint['rows']+len(values),'done':False}
                            state.set(key,checkpoint);state.bump_revision()
                        tick()
            if checkpoint['rows']!=entry['rows']:raise ValueError('Imported rows disagree with full-source projection')
            with state.transaction():state.set(key,{**checkpoint,'done':True})
    with state.transaction():
        state.set('expanded_source_history_done',True);state.set('scan_done',True)
        state.set('quality_history_evidence',{'kind':'complete_pinned_user_history','source':evidence['source'],
            'source_projection_complete':True,'projected_user_bounds':evidence,
            'scope':'All observations of this numeric user ID in every member of the disclosed pinned full dump'})
        state.set('listens_stored_count',state.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0])


def bounded_import(state,http,name,uid,total,tick):
    """Stage one API page + cursor atomically; promote only proven full history.

Changed live observations remain in separate attempts, never mixed into a
pinned dump import or falsely counted as complete.
"""
    if state.get('scan_done'):return
    if not 1000<=total<=9000:raise IncompleteObservation('Use full-source lane for this account volume')
    state.db.execute('''CREATE TABLE IF NOT EXISTS expanded_api_rows(attempt TEXT NOT NULL,event_key TEXT NOT NULL,
        user_id INTEGER NOT NULL,listened_at INTEGER NOT NULL,recording_mbid TEXT,data TEXT NOT NULL,
        PRIMARY KEY(attempt,event_key))''');state.db.commit()
    url=f'{LB}/user/{quote(name,safe="")}/listens';cursor=state.get('expanded_api_cursor')
    if cursor is None or cursor['expected']!=total:
        cursor={'attempt':uuid.uuid4().hex,'expected':total,'params':{'count':1000},'pages':0,'sources':[],
                'bounds':None,'prior_oldest':None}
        http.invalidate_cached(url,{'count':1000})
        with state.transaction():state.set('expanded_api_cursor',cursor)
    while cursor['pages']<10:
        tick();page,source=http.cached(url,cursor['params']);p=page.get('payload') or {};rows=p.get('listens')
        if not isinstance(p.get('user_id'),str) or p['user_id'].casefold()!=name.casefold():raise ValueError('History owner mismatch')
        if not isinstance(rows,list) or not rows or len(rows)>1000:raise IncompleteObservation('Empty or invalid bounded page')
        bounds=[p.get('oldest_listen_ts'),p.get('latest_listen_ts')]
        if any(type(x) is not int for x in bounds):raise ValueError('Global timestamp bounds missing')
        if cursor['bounds'] is not None and cursor['bounds']!=bounds:raise IncompleteObservation('Live account bounds changed')
        values=[]
        for i,raw in enumerate(rows):
            raw={**raw,'_collection_source':{**source,'response_index':i,'page_index':cursor['pages']}}
            values.append(normalize(name,uid,raw,i))
        oldest=min(row['listened_at'] for row in rows)
        before=state.db.execute('SELECT COUNT(*) FROM expanded_api_rows WHERE attempt=?',(cursor['attempt'],)).fetchone()[0]
        with state.transaction(16*MIB):
            state.db.executemany('INSERT OR IGNORE INTO expanded_api_rows VALUES (?,?,?,?,?,?)',[(cursor['attempt'],*r) for r in values])
            n=state.db.execute('SELECT COUNT(*) FROM expanded_api_rows WHERE attempt=?',(cursor['attempt'],)).fetchone()[0]
            if n>total:raise IncompleteObservation('Bounded observation exceeds count')
            cursor={**cursor,'pages':cursor['pages']+1,'sources':cursor['sources']+[source],'bounds':bounds,
                    'prior_oldest':oldest,'params':{'count':1000,'max_ts':oldest+1},'rows':n}
            state.set('expanded_api_cursor',cursor);state.bump_revision()
        tick()
        if n==total:
            times=state.db.execute('SELECT MIN(listened_at),MAX(listened_at) FROM expanded_api_rows WHERE attempt=?',(cursor['attempt'],)).fetchone()
            if list(times)!=bounds:raise IncompleteObservation('Bounded observation does not cover global bounds')
            if bounds[1]-bounds[0]<=60*86400:raise IncompleteObservation('Activity span is not over 60 days')
            body,after=http.bytes(f'{LB}/user/{quote(name,safe="")}/listen-count',max_bytes=100000)
            if json.loads(body).get('payload',{}).get('count')!=total:raise IncompleteObservation('Live count changed during observation')
            with state.transaction(32*MIB):
                state.db.execute('''INSERT OR IGNORE INTO listens SELECT event_key,user_id,listened_at,recording_mbid,data
                    FROM expanded_api_rows WHERE attempt=?''',(cursor['attempt'],))
                state.set('scan_done',True);state.set('direct_history_done',True);state.set('listens_stored_count',n)
                state.set('quality_history_evidence',{'kind':'bounded_complete_account_api',
                    'history_coverage':{'api_total_count':total,'deduplicated_events':n,'first_at':bounds[0],
                        'last_at':bounds[1],'span_days':(bounds[1]-bounds[0])/86400,'pages':cursor['pages'],
                        'count_and_global_bounds_agree':True,'atomic_snapshot_guaranteed':False,'page_sources':cursor['sources']},
                    'source_count_after':after,'scope':'Complete bounded live-account observation with count and global bounds checks; not an atomic snapshot'})
            return
        if n==before:raise IncompleteObservation('Timestamp boundary stalled; no events skipped')
    raise IncompleteObservation('Page budget exhausted; no partial account accepted')


def run(home,source,http,tick,*,max_members=None):
    path=Path(home)/'direct-rich/workspace/source-index.sqlite3'
    with writer_lock(Path(home)/'.source-index-writer'),closing(connect(path)) as db:
        prior=get(db,'source')
        if prior and prior!=source:raise ValueError('Source pin changed; existing index retained')
        current=pin(http,source['url'])
        if any(current.get(k)!=source.get(k) for k in ('bytes','etag','last_modified')):raise ValueError('Source changed; index not reset')
        with db:put(db,'source',source)
        count=0
        while not get(db,'done') and (max_members is None or count<max_members):
            tick();index_one(db,http,source,tick);count+=1
            atomic_json(path.with_suffix('.progress.json'),{'updated_at_utc':utcnow(),
                'index_percent':100*get(db,'cursor',0)/source['bytes'],'index_complete':bool(get(db,'done')),
                'indexed_members':db.execute('SELECT COUNT(*) FROM members').fetchone()[0]})
    return 0

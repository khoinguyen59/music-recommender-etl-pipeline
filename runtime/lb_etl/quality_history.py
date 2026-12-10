"""Index two source columns, then close a user after their LAST source member.

Spark exports can split a user across files. Never infer completeness from a
single member or user ordering. Projection counts certify retained observations.
"""
from collections import defaultdict
import json
from pathlib import PurePosixPath
from urllib.parse import urlsplit

import pyarrow.compute as pc
import pyarrow as pa
import pyarrow.parquet as pq

from . import shared_history as history
from .dump import next_member,RangeFile
from .io import MIB
from .profiles import timestamp

SCHEMA='''
CREATE TABLE IF NOT EXISTS quality_users(numeric_id INTEGER PRIMARY KEY,name TEXT UNIQUE NOT NULL,
 member TEXT NOT NULL,first_at INTEGER NOT NULL,last_at INTEGER NOT NULL,observations INTEGER NOT NULL,
 mapped_observations INTEGER NOT NULL,status TEXT NOT NULL DEFAULT 'observed',complete_tracks INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS quality_users_status ON quality_users(status,observations,numeric_id);
CREATE TABLE IF NOT EXISTS quality_indexed_parts(id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS quality_user_parts(numeric_id INTEGER NOT NULL,part_id TEXT NOT NULL,PRIMARY KEY(numeric_id,part_id));
CREATE TABLE IF NOT EXISTS quality_outputs(numeric_id INTEGER PRIMARY KEY,file TEXT UNIQUE NOT NULL,bytes INTEGER NOT NULL,
 sha256 TEXT NOT NULL,accepted INTEGER NOT NULL,tracks INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS quality_source_users(numeric_id INTEGER PRIMARY KEY,first_at INTEGER NOT NULL,last_at INTEGER NOT NULL,
 observations INTEGER NOT NULL,last_offset INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS quality_source_members(offset INTEGER PRIMARY KEY,name TEXT NOT NULL,rows INTEGER NOT NULL);
'''


def validate_source(source):
    url=urlsplit(source['url']);name=PurePosixPath(url.path).name
    if url.hostname not in ('ftp.musicbrainz.org','data.metabrainz.org') or not name.startswith('listenbrainz-spark-dump-') or not name.endswith('-full.tar'):
        raise ValueError('Quality derivation requires a documented pinned full Spark dump; no assumption for incremental/unknown sources')
    return {'kind':'listenbrainz-projected-full/v1','source':source,
            'documentation':'https://listenbrainz.readthedocs.io/en/latest/users/listenbrainz-dumps.html',
            'writer':'https://github.com/metabrainz/listenbrainz-server/blob/4674a186e6a4b3c666b6d69467feefa2ac10dd9c/listenbrainz/listenstore/dump_listenstore.py',
            'checked_invariants':['source-wide user_id/listened_at projection','last member and observation counts per user','source URL/ETag/size pinned'],
            'does_not_assume':'A user may occur in multiple files; Spark rows need not be user-ID ordered'}


def enable(cat):
    cat.db.executescript(SCHEMA)


def accumulate(aggregate,batch):
    """Arrow reductions for numeric/timestamp columns; preserve legacy semantics.

    String timestamps must still be parsed individually (lexical order is not
    chronological order when source UTC offsets differ). Nulls are errors just
    as in the reference timestamp normalizer, never silently dropped by count.
    """
    if not batch.num_rows:return
    dates=batch.column('listened_at')
    if dates.null_count:raise ValueError('Null source listen timestamp')
    if pa.types.is_integer(dates.type) or pa.types.is_timestamp(dates.type):
        grouped=pa.Table.from_batches([batch]).group_by('user_id',use_threads=False).aggregate(
            [('listened_at','min'),('listened_at','max'),('listened_at','count')])
        for row in grouped.to_pylist():
            uid=row['user_id'];first=timestamp(row['listened_at_min']);last=timestamp(row['listened_at_max']);n=row['listened_at_count']
            old=aggregate.get(uid)
            if old:old[0]=min(old[0],first);old[1]=max(old[1],last);old[2]+=n
            else:aggregate[uid]=[first,last,n]
    else:
        for row in batch.to_pylist():
            uid=row['user_id'];at=timestamp(row['listened_at']);old=aggregate.get(uid)
            if old:old[0]=min(old[0],at);old[1]=max(old[1],at);old[2]+=1
            else:aggregate[uid]=[at,at,1]


def project_member(http,source,member,ids,tick,*,block_size=MIB,batch_size=65536,vectorized=True):
    if not 65536<=block_size<=4*MIB or not 1<=batch_size<=262144:raise ValueError('Unsafe projection buffer configuration')
    aggregate={};total=0
    with RangeFile(http,source,member['data_offset'],member['size'],block_size=block_size,cache_blocks=32) as remote:
        parquet=pq.ParquetFile(remote,pre_buffer=False,buffer_size=0)
        if not {'user_id','listened_at'}.issubset(parquet.schema_arrow.names):raise ValueError('Source projection schema changed')
        column=parquet.schema.names.index('user_id');ranges=[]
        for g in range(parquet.num_row_groups):
            st=parquet.metadata.row_group(g).column(column).statistics
            ranges.append([st.min,st.max] if st and st.has_min_max else None)
        for batch in parquet.iter_batches(batch_size=batch_size,columns=['user_id','listened_at'],use_threads=False):
            total+=batch.num_rows;batch=batch.filter(pc.is_in(batch.column('user_id'),value_set=ids))
            if vectorized:accumulate(aggregate,batch)
            else:
                for row in batch.to_pylist():
                    uid=row['user_id'];at=timestamp(row['listened_at']);old=aggregate.get(uid)
                    if old:old[0]=min(old[0],at);old[1]=max(old[1],at);old[2]+=1
                    else:aggregate[uid]=[at,at,1]
            tick()
    return aggregate,total,ranges


def index_source(cat,http,tick,*,max_members=None):
    """Small-column pass only; atomic member aggregates + its independent cursor.

    No raw listen cursor is reset. A killed projection replays only its current
    member. Bounds are immutable source evidence, not a claim about API all-time.
    """
    if cat.get('quality_source_index_done'):return True
    source=cat.get('history_source');cursor=cat.get('quality_source_index_cursor',0);members=0
    ids=pa.array([r[0] for r in cat.db.execute('SELECT numeric_id FROM history_users')],type=pa.int64())
    while cursor<source['bytes']:
        cached=cat.db.execute('SELECT data FROM inventory WHERE offset=?',(cursor,)).fetchone()
        cached=json.loads(cached[0]) if cached else {}
        member=cached.get('member') if cached else next_member(http,source,cursor)
        if member is None:
            if not cat.db.execute('SELECT 1 FROM quality_source_members LIMIT 1').fetchone():raise ValueError('No projected Parquet members')
            with cat.transaction():cat.set('quality_source_index_done',True);cat.set('quality_source_index_cursor',source['bytes'])
            return True
        aggregate={};total=0
        if member['regular'] and member['name'].endswith('.parquet'):
            cat.view.update(phase='quality_source_index',projection_member=member['name'])
            aggregate,total,ranges=project_member(http,source,member,ids,tick)
            with cat.transaction(16*MIB):
                # The member cursor and its counts publish in one transaction.
                if not cat.db.execute('SELECT 1 FROM quality_source_members WHERE offset=?',(cursor,)).fetchone():
                    cat.db.executemany('''INSERT INTO quality_source_users VALUES (?,?,?,?,?) ON CONFLICT(numeric_id) DO UPDATE SET
                        first_at=MIN(first_at,excluded.first_at),last_at=MAX(last_at,excluded.last_at),
                        observations=observations+excluded.observations,last_offset=MAX(last_offset,excluded.last_offset)''',
                        [(uid,*values,member['header_offset']) for uid,values in aggregate.items()])
                    cat.db.execute('INSERT INTO quality_source_members VALUES (?,?,?)',(cursor,member['name'],total))
                cat.db.execute('INSERT INTO inventory VALUES (?,?) ON CONFLICT(offset) DO UPDATE SET data=excluded.data',
                    (cursor,json.dumps({'member':member,'user_ranges':ranges})))
                cat.set('quality_source_index_cursor',member['next_offset'])
        else:
            with cat.transaction():cat.set('quality_source_index_cursor',member['next_offset'])
        cursor=member['next_offset'];members+=1;tick()
        if max_members is not None and members>=max_members:return False
    raise ValueError('Projection reached source size without a TAR end marker')


def index_parts(cat,http,tick):
    """Markers, ownership and per-user aggregates commit atomically per part."""
    identities={r['numeric_id']:r['name'] for r in cat.db.execute('SELECT * FROM history_users')}
    pending=cat.db.execute('SELECT * FROM history_parts WHERE id NOT IN (SELECT id FROM quality_indexed_parts) ORDER BY rowid').fetchall()
    cat.view['phase']='quality_history_index'
    for part in pending:
        path=history.authenticated(cat,part['file'],part['sha256']);aggregate={}
        for batch in pq.ParquetFile(path).iter_batches(batch_size=2000,columns=['user_id','listened_at','recording_mbid','data']):
            for row in batch.to_pylist():
                uid=row['user_id'];value=json.loads(row['data']);member=value['source']['member'];at=row['listened_at']
                if uid not in identities or value['user_id']!=identities[uid]:raise ValueError('History user identity mismatch')
                prior=aggregate.get(uid)
                if prior:
                    if prior[0]!=member:prior[0]='multiple-source-members'
                    prior[1]=min(prior[1],at);prior[2]=max(prior[2],at);prior[3]+=1;prior[4]+=bool(row['recording_mbid'])
                else:aggregate[uid]=[member,at,at,1,int(bool(row['recording_mbid']))]
        with cat.transaction(16*MIB):
            for uid,(member,first,last,rows,mapped) in aggregate.items():
                old=cat.db.execute('SELECT member,status FROM quality_users WHERE numeric_id=?',(uid,)).fetchone()
                if old and old['status'] in ('accepted','rejected_metadata'):raise ValueError('Previously completed user received extra history; completeness proof violated')
                cat.db.execute('''INSERT INTO quality_users(numeric_id,name,member,first_at,last_at,observations,mapped_observations)
                    VALUES (?,?,?,?,?,?,?) ON CONFLICT(numeric_id) DO UPDATE SET first_at=MIN(first_at,excluded.first_at),
                    last_at=MAX(last_at,excluded.last_at),observations=observations+excluded.observations,
                    mapped_observations=mapped_observations+excluded.mapped_observations,
                    member=CASE WHEN member=excluded.member THEN member ELSE 'multiple-source-members' END''',
                    (uid,identities[uid],member,first,last,rows,mapped))
                cat.db.execute('INSERT INTO quality_user_parts VALUES (?,?)',(uid,part['id']))
            cat.db.execute('INSERT INTO quality_indexed_parts VALUES (?)',(part['id'],))
        tick()
    source=cat.get('history_source');cursor=cat.get('shared_scan:scan_cursor')
    if not cursor:return
    done=cat.get('shared_scan:scan_done')
    if not done and not cat.get('quality_source_index_done'):return
    with cat.transaction():
        if not done:
            closed=cat.db.execute('''SELECT q.numeric_id,q.observations,q.first_at,q.last_at,s.observations expected,s.first_at f,s.last_at l
                FROM quality_users q JOIN quality_source_users s USING(numeric_id)
                WHERE q.status='observed' AND s.last_offset<?''',(cursor['tar_offset'],)).fetchall()
            if any(r['observations']!=r['expected'] or r['first_at']!=r['f'] or r['last_at']!=r['l'] for r in closed):
                raise ValueError('Retained user history does not match complete source projection counts/span')
        else:closed=cat.db.execute("SELECT numeric_id FROM quality_users WHERE status='observed'").fetchall()
        cat.db.executemany("UPDATE quality_users SET status=CASE WHEN (last_at-first_at)>60*86400 THEN 'ready' ELSE 'rejected_activity' END WHERE numeric_id=?",[(r['numeric_id'],) for r in closed])


def materialize(cat,user,state,tick):
    if user['status'] not in ('ready','processing'):raise ValueError('User source history is not complete')
    uid=user['numeric_id']
    if state.get('quality_history_import_done'):return
    for p in cat.db.execute('''SELECT p.* FROM history_parts p JOIN quality_user_parts q ON q.part_id=p.id
                              WHERE q.numeric_id=? ORDER BY p.rowid''',(uid,)):
        marker='quality_import:'+p['id']
        if state.get(marker):continue
        remote=pq.ParquetFile(history.authenticated(cat,p['file'],p['sha256']));column=remote.schema.names.index('user_id');groups=[]
        for g in range(remote.num_row_groups):
            stats=remote.metadata.row_group(g).column(column).statistics
            if stats is None or not stats.has_min_max or stats.min<=uid<=stats.max:groups.append(g)
        with state.transaction(64*MIB):
            for batch in remote.iter_batches(batch_size=2000,row_groups=groups):
                values=batch.filter(pc.equal(batch.column('user_id'),uid)).to_pylist()
                state.db.executemany('INSERT OR IGNORE INTO listens VALUES (?,?,?,?,?)',
                    [tuple(r[n] for n in history.SCHEMA.names[1:]) for r in values])
            state.set(marker,True);state.bump_revision()
        tick(worker=state)
    with state.transaction(16*MIB):
        state.db.execute('INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM listens WHERE recording_mbid IS NOT NULL')
        state.db.execute('INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM feedback WHERE recording_mbid IS NOT NULL')
        state.set('scan_done',True);state.set('quality_history_import_done',True)
        projected=cat.db.execute('SELECT * FROM quality_source_users WHERE numeric_id=?',(uid,)).fetchone()
        state.set('quality_history_evidence',{'source':cat.get('history_source'),'source_scan_complete':bool(cat.get('shared_scan:scan_done')),
            'source_projection_complete':bool(cat.get('quality_source_index_done')),'projected_user_bounds':dict(projected) if projected else None,
            'retained_source_observations':user['observations'],'scope':'all user source members, possibly multiple; never a current partial member'})
        state.set('listens_stored_count',state.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0])

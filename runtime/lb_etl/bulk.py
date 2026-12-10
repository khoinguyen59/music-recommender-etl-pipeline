"""Bulk snapshot feedback and public dump identity evidence, API only for gaps.

Incremental listens here supply identity evidence ONLY. They are never inserted
into the pinned full-history dataset or used to calculate listening features.
"""
from collections import Counter
from contextlib import closing
from datetime import datetime,timezone
from io import RawIOBase
import hashlib
import json
import os
from pathlib import Path
import re
import tarfile
import uuid
from urllib.parse import quote

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import zstandard
import requests

from .dump import BASE,links,pin,range_bytes
from .io import MIB,GIB,sha
from .profiles import valid_id
from .shards import digest,encode
from .shared_history import authenticated

VERSION='bulk-first/v1'
FEEDBACK_SCHEMA=pa.schema([('name',pa.string()),('ident',pa.string()),('recording_mbid',pa.string()),
    ('recording_msid',pa.string()),('score',pa.int8()),('created',pa.int64()),('data',pa.string())])


def utc_timestamp(value):
    if type(value) is int:return value
    if not isinstance(value,str):raise ValueError('Invalid dump feedback timestamp')
    at=datetime.fromisoformat(value.replace('Z','+00:00'))
    return int((at if at.tzinfo else at.replace(tzinfo=timezone.utc)).timestamp())


def checksum(http,source):
    body,_=http.bytes(source['url']+'.sha256',max_bytes=4096)
    value=body.decode('ascii').split()[0].lower()
    if not re.fullmatch('[0-9a-f]{64}',value):raise ValueError('Invalid official dump SHA256')
    return value


def register_source(cat,http,kind,source):
    ident=sha(json.dumps([kind,{k:source.get(k) for k in ('url','bytes','etag','last_modified')}],sort_keys=True).encode())
    if not cat.db.execute('SELECT 1 FROM bulk_sources WHERE id=?',(ident,)).fetchone():
        expected=checksum(http,source)
        with cat.transaction():cat.db.execute('INSERT INTO bulk_sources(id,kind,source,expected_sha256) VALUES (?,?,?,?)',(ident,kind,json.dumps(source),expected))
    return ident


def initialize(cat,http,tick,*,identity_max_bytes=1536*MIB,identity_max_file=GIB):
    if cat.get('bulk_plan'):return cat.get('bulk_plan')
    if cat.get('history_universe_sha256'):
        # The old user universe/finished histories may not be widened in place.
        with cat.transaction():cat.set('bulk_plan',{'version':VERSION,'skipped':'history_user_universe_already_frozen','sources':[]})
        return cat.get('bulk_plan')
    if not cat.get('bulk_targets_initialized'):
        rows=[]
        for row in cat.db.execute("SELECT name FROM users WHERE status='pending' ORDER BY name"):
            name=row[0]
            if not any(cat.get(prefix+name) is not None for prefix in ('feedback_cursor:','feedback_cursor:-1:','feedback_cursor:all:')):rows.append((name,))
        with cat.transaction():
            cat.db.executemany('INSERT OR IGNORE INTO bulk_targets VALUES (?)',rows)
            cat.set('bulk_targets_initialized',True)
    if not cat.db.execute('SELECT 1 FROM bulk_targets LIMIT 1').fetchone():
        with cat.transaction():cat.set('bulk_plan',{'version':VERSION,'skipped':'no_new_bulk_targets','sources':[]})
        return cat.get('bulk_plan')
    feedback=cat.get('plan')['sources']['feedback']
    if feedback['bytes']>256*MIB:raise ValueError('Pinned feedback dump exceeds 256 MiB bulk admission limit')
    feedback_id=register_source(cat,http,'feedback',feedback)
    # Public database tables are not currently distributed on this FTP tree.
    # Raw incremental listen exports contain publisher-supplied name/id pairs.
    cutoff=re.search(r'feedback-(\d{8})-',feedback['url'])
    cutoff=cutoff[1] if cutoff else '99999999'
    folders=[u for u in links(http,BASE+'incremental/') if re.search(r'listenbrainz-dump-\d+-(\d{8})-\d+-incremental/$',u)
             and re.search(r'-(\d{8})-\d+-incremental/$',u)[1]<=cutoff]
    folders.sort(key=lambda u:re.search(r'-(\d{8}-\d+)-incremental/$',u)[1],reverse=True)
    identities=[];used=0;skipped=[]
    for folder in folders[:12]:
        if len(identities)>=2:break
        candidates=[u for u in links(http,folder) if u.endswith('.tar.zst') and '/listenbrainz-listens-dump-' in u]
        if len(candidates)!=1:continue
        source=pin(http,candidates[0]);size=source['bytes']
        if size<4096 or size>identity_max_file or used+size>identity_max_bytes:
            skipped.append({'url':source['url'],'bytes':size,'reason':'bounded_identity_source_selection'});continue
        identities.append(register_source(cat,http,'identity',source));used+=size
        cat.view.update(phase='bulk_discovery',bulk_identity_sources=len(identities),bulk_identity_source_bytes=used);tick()
    result={'version':VERSION,'sources':[feedback_id]+identities,'feedback_source':feedback_id,
            'identity_sources':identities,'identity_max_bytes':identity_max_bytes,'identity_sources_skipped':skipped,
            'semantics':'Pinned feedback snapshot for untouched pending users; preexisting API observations/cursors preserved; incremental files supply identities only'}
    with cat.transaction():cat.set('bulk_plan',result)
    return result


class ChunkReader(RawIOBase):
    def __init__(self,cat,source_id):
        super().__init__();self.cat=cat
        self.paths=iter([tuple(r) for r in cat.db.execute('SELECT file,sha256 FROM bulk_chunks WHERE source_id=? ORDER BY ordinal',(source_id,))])
        self.current=None
    def readable(self):return True
    def read(self,size=-1):
        if size<0:raise ValueError('Bulk source reader requires bounded reads')
        out=bytearray()
        while len(out)<size:
            if self.current is None:
                try:name,expected=next(self.paths)
                except StopIteration:break
                self.current=authenticated(self.cat,name,expected).open('rb')
            piece=self.current.read(size-len(out))
            if piece:out.extend(piece)
            else:self.current.close();self.current=None
        return bytes(out)
    def readinto(self,target):
        body=self.read(len(target));target[:len(body)]=body;return len(body)
    def close(self):
        if self.current:self.current.close()
        super().close()


def download(cat,http,source_id,tick):
    row=cat.db.execute('SELECT * FROM bulk_sources WHERE id=?',(source_id,)).fetchone()
    if row['processed'] or row['verified']:return
    source=json.loads(row['source']);done=row['downloaded'];folder=cat.root/'bulk-sources';folder.mkdir(exist_ok=True)
    while done<source['bytes']:
        size=min(4*MIB,source['bytes']-done);cat.budget.check(size+MIB)
        body=range_bytes(http,source,done,size);ordinal=done//(4*MIB)
        path=folder/(source_id+'-'+str(ordinal)+'.source.bin');temp=folder/('.write-'+uuid.uuid4().hex+'.part')
        expected=sha(body)
        try:
            if path.exists():
                if digest(path)!=expected:raise ValueError('Bulk source orphan differs from pinned bytes')
            else:
                with temp.open('xb') as f:f.write(body);f.flush();os.fsync(f.fileno())
                os.replace(temp,path)
            cat.budget.published(path)
            with cat.transaction():
                cat.db.execute('INSERT INTO bulk_chunks VALUES (?,?,?,?,?)',(source_id,ordinal,path.relative_to(cat.root).as_posix(),size,expected))
                done+=size;cat.db.execute('UPDATE bulk_sources SET downloaded=? WHERE id=?',(done,source_id))
        finally:temp.unlink(missing_ok=True)
        cat.view.update(phase='bulk_download',bulk_source_kind=row['kind'],bulk_download_bytes=done,bulk_source_bytes=source['bytes']);tick()
    h=hashlib.sha256()
    with ChunkReader(cat,source_id) as raw:
        for block in iter(lambda:raw.read(MIB),b''):h.update(block)
    if h.hexdigest()!=row['expected_sha256']:raise ValueError('Official bulk source checksum mismatch; no rows imported')
    with cat.transaction():cat.db.execute('UPDATE bulk_sources SET verified=1 WHERE id=?',(source_id,))


def json_rows(cat,source_id,kind):
    row=cat.db.execute('SELECT * FROM bulk_sources WHERE id=?',(source_id,)).fetchone()
    if not row['verified']:raise ValueError('Cannot import unverified dump')
    ordinal=0;members=0
    with ChunkReader(cat,source_id) as stream,zstandard.ZstdDecompressor(max_window_size=128*MIB).stream_reader(stream) as raw:
        with tarfile.open(fileobj=raw,mode='r|') as archive:
            for member in archive:
                wanted=member.isfile() and (('/listens/' in member.name and member.name.endswith('.json')) if kind=='feedback' else member.name.endswith('.listens'))
                if not wanted:continue
                members+=1
                data=archive.extractfile(member)
                while True:
                    line=data.readline(128*1024+1)
                    if not line:break
                    if len(line)>128*1024:raise ValueError('Dump JSON row exceeds bound')
                    if not line.strip():continue
                    ordinal+=1
                    if ordinal<=row['cursor']:continue
                    value=json.loads(line)
                    if not isinstance(value,dict):raise ValueError('Dump row is not an object')
                    yield ordinal,member.name,value,sha(line)
    if members==0:raise ValueError('No expected recording-feedback/listens members in bulk dump')


def feedback_row(name,row,source):
    score=row.get('feedback')
    if type(score) is not int or score not in (-1,0,1):raise ValueError('Recording feedback score schema mismatch')
    if score==0:return None
    mid,msid=valid_id(row.get('recording_mbid')),valid_id(row.get('recording_msid'))
    ident='mbid:'+mid if mid else 'msid:'+msid if msid else 'unresolved:'+sha(json.dumps(row,sort_keys=True).encode())
    if score==-1:ident='-1:'+ident
    evidence={**row,'user_id':name,'score':score,'source':source,'feedback_collection':'bulk_snapshot',
              'recording_mbid':row.get('recording_mbid'),'recording_msid':row.get('recording_msid')}
    return [name,ident,mid,msid,score,utc_timestamp(row['created']),json.dumps(evidence,ensure_ascii=False)]


def import_feedback(cat,source_id,tick,*,batch_rows=10000,max_batches=None):
    source=cat.db.execute('SELECT * FROM bulk_sources WHERE id=?',(source_id,)).fetchone()
    if source['processed']:return True
    names={r[0].casefold():r[0] for r in cat.db.execute('SELECT name FROM bulk_targets')}
    rows=[];row_sizes=[];raw_bytes=0;cursor=source['cursor'];batches=0;seen=0;logical=hashlib.sha256()
    source_metadata=json.loads(source['source'])
    def commit():
        nonlocal rows,row_sizes,raw_bytes,batches,seen,logical
        part=None;stats={}
        for r,size in zip(rows,row_sizes):
            item=stats.setdefault(r[0],[0,0,0]);item[0]+=1;item[1]+=size;item[2]+=not bool(r[2] or r[3])
        if rows:
            ident=sha((source_id+'|'+str(cursor)+'|'+logical.hexdigest()).encode());folder=cat.root/'bulk-feedback';folder.mkdir(exist_ok=True)
            path=folder/(ident+'.feedback.parquet');temp=folder/('.write-'+uuid.uuid4().hex+'.part')
            cat.budget.check(raw_bytes+MIB)
            try:
                values=sorted(rows,key=lambda r:r[0])
                if not path.exists():
                    pq.write_table(pa.Table.from_pylist([dict(zip(FEEDBACK_SCHEMA.names,r)) for r in values],schema=FEEDBACK_SCHEMA),temp,compression='zstd',row_group_size=512)
                    with temp.open('r+b') as f:os.fsync(f.fileno())
                    os.replace(temp,path)
                    with pq.ParquetFile(path) as check:
                        if check.metadata.num_rows!=len(values) or check.schema_arrow!=FEEDBACK_SCHEMA:raise ValueError('Published bulk part schema/count mismatch')
                else:
                    # Only crash-orphan recovery needs a full logical readback.
                    actual=pq.read_table(path).to_pylist()
                    if [[r[k] for k in FEEDBACK_SCHEMA.names] for r in actual]!=values:raise ValueError('Bulk feedback orphan logical mismatch')
                part=(ident,path.relative_to(cat.root).as_posix(),path.stat().st_size,digest(path),len(rows),sum(r[4]==1 for r in rows),sum(r[4]==-1 for r in rows));cat.budget.published(path)
            finally:temp.unlink(missing_ok=True)
        with cat.transaction():
            if part:
                cat.db.execute('INSERT INTO bulk_feedback_parts VALUES (?,?,?,?,?,?,?)',part)
                cat.db.executemany('INSERT INTO bulk_feedback_index VALUES (?,?,?)',[(name,part[0],s[0]) for name,s in stats.items()])
                cat.db.executemany('''INSERT INTO bulk_feedback_users VALUES (?,?,?,?) ON CONFLICT(name) DO UPDATE SET
                  rows=rows+excluded.rows,raw_bytes=raw_bytes+excluded.raw_bytes,missing_ids=missing_ids+excluded.missing_ids''',[(name,*s) for name,s in stats.items()])
            cat.db.execute('UPDATE bulk_sources SET cursor=? WHERE id=?',(cursor,source_id))
        rows=[];row_sizes=[];raw_bytes=0;seen=0;batches+=1;logical=hashlib.sha256()
        cat.view.update(phase='bulk_feedback',bulk_feedback_rows=cat.db.execute('SELECT COALESCE(SUM(rows),0) FROM bulk_feedback_parts').fetchone()[0],bulk_source_row_cursor=cursor);tick()
    for cursor,member,row,row_hash in json_rows(cat,source_id,'feedback'):
        name=row.get('user_name')
        if not isinstance(name,str):raise ValueError('Feedback dump username missing')
        canonical=names.get(name.casefold())
        if canonical:
            provenance={**source_metadata,'sha256':source['expected_sha256'],'member':member,'row':cursor,'raw_row_sha256':row_hash}
            normalized=feedback_row(canonical,row,provenance)
            if normalized:
                body=encode(normalized);logical.update(body);rows.append(normalized);row_sizes.append(len(body));raw_bytes+=len(body)
        seen+=1
        if seen>=batch_rows or raw_bytes>=16*MIB:
            commit()
            if max_batches is not None and batches>=max_batches:return False
    if seen:commit()
    with cat.transaction():cat.db.execute('UPDATE bulk_sources SET processed=1 WHERE id=?',(source_id,))
    return True


def import_identities(cat,source_id,tick,*,batch_rows=10000,max_batches=None):
    source=cat.db.execute('SELECT * FROM bulk_sources WHERE id=?',(source_id,)).fetchone()
    if source['processed']:return True
    names={r[0].casefold():r[0] for r in cat.db.execute('SELECT name FROM bulk_targets')}
    known={r['name'].casefold():(r['numeric_id'],bool(r['conflict'])) for r in cat.db.execute('SELECT * FROM bulk_identities')}
    occupied={r['numeric_id']:r['name'] for r in cat.db.execute('SELECT name,numeric_id FROM users WHERE numeric_id IS NOT NULL')}
    pending={};seen=0;cursor=source['cursor'];batches=0
    def commit():
        nonlocal pending,seen,batches
        with cat.transaction():
            for name,(uid,evidence,conflict) in pending.items():
                cat.db.execute('''INSERT INTO bulk_identities VALUES (?,?,?,?) ON CONFLICT(name) DO UPDATE SET
                    conflict=MAX(conflict,excluded.conflict)''',(name,uid,json.dumps(evidence),int(conflict)))
                peers=cat.db.execute('SELECT name FROM bulk_identities WHERE numeric_id=? AND name!=? COLLATE NOCASE',(uid,name)).fetchall()
                if peers:
                    cat.db.execute('UPDATE bulk_identities SET conflict=1 WHERE numeric_id=?',(uid,))
            cat.db.execute('UPDATE bulk_sources SET cursor=? WHERE id=?',(cursor,source_id))
        pending={};seen=0;batches+=1
        cat.view.update(phase='bulk_identities',bulk_verified_identities=cat.db.execute('SELECT COUNT(*) FROM bulk_identities WHERE conflict=0').fetchone()[0],bulk_source_row_cursor=cursor);tick()
    for cursor,member,row,row_hash in json_rows(cat,source_id,'identity'):
        name=row.get('user_name');uid=row.get('user_id')
        if not isinstance(name,str) or type(uid) is not int or uid<=0:raise ValueError('Incremental identity schema mismatch')
        name=names.get(name.casefold())
        if name:
            old=known.get(name.casefold());conflict=old is not None and old[0]!=uid or uid in occupied and occupied[uid].casefold()!=name.casefold()
            if old is None or conflict:
                evidence={'username':name,'numeric_id':uid,'source':{**json.loads(source['source']),'sha256':source['expected_sha256'],
                          'member':member,'row':cursor,'raw_row_sha256':row_hash},'kind':'publisher_dump_name_id_pair'}
                first_id=old[0] if old else uid
                pending[name]=(first_id,evidence,bool(conflict or old and old[1]));known[name.casefold()]=(first_id,bool(conflict or old and old[1]))
        seen+=1
        if seen>=batch_rows:
            commit()
            if max_batches is not None and batches>=max_batches:return False
    if seen:commit()
    with cat.transaction():cat.db.execute('UPDATE bulk_sources SET processed=1 WHERE id=?',(source_id,))
    return True


def prepare_sources(cat,http,tick):
    plan=initialize(cat,http,tick)
    for ident in plan['sources']:
        row=cat.db.execute('SELECT * FROM bulk_sources WHERE id=?',(ident,)).fetchone()
        if row['processed']:continue
        download(cat,http,ident,tick)
        (import_feedback if row['kind']=='feedback' else import_identities)(cat,ident,tick)
    with cat.transaction():cat.set('bulk_sources_ready',True)


def user_options(cat,name):
    if not cat.get('bulk_sources_ready') or not cat.db.execute('SELECT 1 FROM bulk_targets WHERE name=?',(name,)).fetchone():return {}
    row=cat.db.execute('SELECT * FROM bulk_identities WHERE name=? AND conflict=0',(name,)).fetchone()
    identity=json.loads(row['evidence']) if row else None
    stats=cat.db.execute('SELECT * FROM bulk_feedback_users WHERE name=?',(name,)).fetchone()
    skip=not stats or stats['missing_ids']==0
    existing=cat.db.execute('SELECT data FROM users WHERE name=?',(name,)).fetchone()[0]
    data=json.loads(existing) if existing else {'user_id':name,'sources':[]}
    feedback_id=cat.get('bulk_plan').get('feedback_source')
    source=cat.db.execute('SELECT source,expected_sha256 FROM bulk_sources WHERE id=?',(feedback_id,)).fetchone()
    data.update(feedback_collection='bulk_snapshot' if skip else 'bulk_snapshot_plus_api_missing_identifiers',
        bulk_feedback_rows=stats['rows'] if stats else 0,bulk_identity_available=bool(identity),
        bulk_feedback_source={**json.loads(source[0]),'sha256':source[1]},
        feedback_observation_semantics='Dump snapshot plus separately timestamped preexisting API observations; no claim of one live snapshot')
    with cat.transaction():cat.db.execute('UPDATE users SET data=? WHERE name=?',(json.dumps(data,ensure_ascii=False),name))
    return {'identity':identity,'skip_feedback':skip,'feedback_metadata':False}


def materialize(cat,job,state):
    names=set(job['users'])
    for part_id in job.get('bulk_part_ids',[]):
        key='import_bulk_feedback:'+part_id
        if state.get(key):continue
        part=cat.db.execute('SELECT * FROM bulk_feedback_parts WHERE id=?',(part_id,)).fetchone()
        if not part:raise ValueError('Job references missing bulk feedback part')
        path=authenticated(cat,part['file'],part['sha256'])
        with pq.ParquetFile(path) as parquet:
            column=parquet.schema.names.index('name');groups=[]
            for group in range(parquet.num_row_groups):
                stats=parquet.metadata.row_group(group).column(column).statistics
                if stats is None or not stats.has_min_max or any(stats.min<=name<=stats.max for name in names):groups.append(group)
            with state.transaction(64*MIB):
                for batch in parquet.iter_batches(batch_size=2000,row_groups=groups):
                    filtered=batch.filter(pc.is_in(batch.column('name'),value_set=pa.array(sorted(names)))).to_pylist()
                    state.db.executemany('''INSERT INTO feedback VALUES (?,?,?,?,?,?,?) ON CONFLICT(name,ident) DO UPDATE SET
                      recording_mbid=excluded.recording_mbid,recording_msid=excluded.recording_msid,score=excluded.score,
                      created=excluded.created,data=excluded.data WHERE excluded.created>feedback.created''',
                      [tuple(r[k] for k in FEEDBACK_SCHEMA.names) for r in filtered])
                state.set(key,True)
    with state.transaction():
        state.set('feedback_loves_stored',state.db.execute('SELECT COUNT(*) FROM feedback WHERE score=1').fetchone()[0])
        state.set('feedback_hates_stored',state.db.execute('SELECT COUNT(*) FROM feedback WHERE score=-1').fetchone()[0])


def garbage_collect_sources(cat,store):
    """Remove only consumed source chunks absent from both retained snapshots."""
    protected=set()
    for marker in Path(store).glob('checkpoint-*/SINGLE_PASS.json'):
        m=json.loads(marker.read_text(encoding='utf-8'))
        if m.get('lineage')!=cat.get('lineage'):raise ValueError('Foreign snapshot in owned store')
        protected.update(m['files'])
    for row in cat.db.execute('SELECT c.* FROM bulk_chunks c JOIN bulk_sources s ON s.id=c.source_id WHERE s.processed=1'):
        if cat.root.name+'/'+row['file'] in protected:continue
        path=cat.root/row['file']
        if path.resolve().parent!=cat.root/'bulk-sources' or path.is_symlink():raise ValueError('Unsafe source cleanup path')
        if path.exists():
            if digest(path)!=row['sha256']:raise ValueError('Consumed source chunk changed')
            path.unlink();cat.budget.immutable.pop(str(path.resolve()),None)


def fill_feedback_mapping_gaps(state,http):
    """Use exact same-user MSIDs, preserving dump score/time and primary source.

    A compact exact lookup comes first. Only MSIDs still unresolved then need
    rich feedback pages (metadata=true) for that user/score. No title guessing.
    """
    if state.get('bulk_feedback_mapping_done'):return
    state.snapshot('feedback_mapping',status='running')
    def remaining(name,score=None):
        sql='SELECT DISTINCT recording_msid FROM feedback WHERE name=? AND recording_mbid IS NULL AND recording_msid IS NOT NULL'
        args=[name]
        if score is not None:sql+=' AND score=?';args.append(score)
        return {r[0] for r in state.db.execute(sql,args) if valid_id(r[0])}
    def apply(name,numeric,rows,wanted,source,marker,value):
        found={}
        if not isinstance(rows,list):raise ValueError('Feedback mapping API schema mismatch')
        for item in rows:
            if not isinstance(item,dict):raise ValueError('Invalid feedback mapping row')
            owner=item.get('user_id')
            if owner is not None and not (type(owner) is int and owner==numeric or isinstance(owner,str) and owner.casefold()==name.casefold()):
                raise ValueError('Feedback mapping owner mismatch')
            msid,mid=valid_id(item.get('recording_msid')),valid_id(item.get('recording_mbid'))
            if msid in wanted and mid:found.setdefault(msid,set()).add(mid)
        updates=[(msid,next(iter(mids))) for msid,mids in found.items() if len(mids)==1]
        with state.transaction(16*MIB):
            for msid,mid in updates:
                state.db.execute('''UPDATE feedback SET recording_mbid=?,data=json_set(data,
                  '$.resolved_recording_mbid',?,'$.mapping_resolution','same_user_feedback_api_msid',
                  '$.mapping_evidence',json(?)) WHERE name=? AND recording_msid=? AND recording_mbid IS NULL''',
                  (mid,mid,json.dumps(source),name,msid))
                state.db.execute('INSERT OR IGNORE INTO recordings(mbid) VALUES (?)',(mid,))
            if updates:
                state.set('metadata_done',False);state.set('metadata_selection_done',False);state.bump_revision()
                state.db.execute("DELETE FROM meta WHERE key IN ('published_manifest','export_attempt')")
            state.set(marker,value)
        if updates:(state.root/'LATEST.json').unlink(missing_ok=True)  # Derived export pointer only.
        state.progress(feedback_mapping_user=name,feedback_mapping_remaining=len(remaining(name)))
    for user in state.db.execute("SELECT name,numeric_id FROM users WHERE status='eligible' ORDER BY numeric_id"):
        name,numeric=user['name'],user['numeric_id'];url='https://api.listenbrainz.org/1/feedback/user/'+quote(name,safe='')
        msids=sorted(remaining(name))
        for start in range(0,len(msids),50):
            batch=msids[start:start+50];marker='feedback_gap_exact:'+sha(json.dumps([name,batch]).encode())
            if state.get(marker):continue
            try:data,source=http.cached(url+'/get-feedback-for-recordings',{'recording_msids':','.join(batch)})
            except requests.HTTPError as error:
                if error.response is None or error.response.status_code not in (404,410):raise
                data={'feedback':[]};source={'url':url,'status':error.response.status_code}
            apply(name,numeric,data.get('feedback'),set(batch),source,marker,True)
        for score in (-1,1):
            marker='feedback_gap_rich:'+sha(json.dumps([name,score]).encode());cursor=state.get(marker,{'offset':0,'done':False})
            while remaining(name,score) and not cursor['done']:
                try:data,source=http.cached(url+'/get-feedback',{'score':score,'count':200,'offset':cursor['offset'],'metadata':'true'})
                except requests.HTTPError as error:
                    if error.response is None or error.response.status_code not in (404,410):raise
                    data={'feedback':[],'total_count':0};source={'url':url,'status':error.response.status_code}
                rows,total=data.get('feedback'),data.get('total_count')
                if not isinstance(rows,list) or type(total) is not int or total<0 or len(rows)>200:raise ValueError('Rich feedback mapping pagination schema mismatch')
                owner=data.get('user_name',name)
                if not isinstance(owner,str) or owner.casefold()!=name.casefold():raise ValueError('Rich feedback mapping page owner mismatch')
                if not rows and cursor['offset']<total:raise ValueError('Rich feedback mapping page ended prematurely')
                cursor={'offset':cursor['offset']+len(rows),'done':cursor['offset']+len(rows)>=total}
                apply(name,numeric,rows,remaining(name,score),source,marker,cursor)
    with state.transaction():state.set('bulk_feedback_mapping_done',True)

"""All complete-metadata tracks; independent feedback/frequency flags, no OR gate."""
from collections import Counter
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import shutil
import uuid
import zipfile
import re

from . import quality_spec as spec
from .export import JsonLines
from .io import MIB, atomic_json, sha
from .metadata import match_listen
from .retention import README as RAW_README, inventory
from .shards import digest

TABLES=('users','listens','feedback','interactions','recordings','artists','listen-audit','feedback-audit','metadata-audit')
README='''# Quality users: mọi bài đủ metadata

Không lọc bài theo love hoặc ngưỡng 500. Mỗi cặp user/bản thu có is_loved,
is_hated, is_high_frequency (>500 lượt sạch trong snapshot), no_feedback_observed.
Love và hate có thể cùng true ở các mốc khác nhau; feedback.jsonl giữ từng phản hồi
đủ trường. feedback-audit.jsonl giữ phản hồi còn thiếu trường. Các cờ love/hate
có thể dựa vào audit khi có MBID/score thật nhưng thiếu MSID; không giả lập MSID.
no_feedback_observed không có nghĩa score=0 hoặc chưa từng đánh giá trên mọi nguồn.
Mọi lượt nghe sạch có đủ các trường yêu cầu được giữ, không cắt còn 500 lượt.
Count là số sự kiện dedup, mapping đúng và đủ trường listen; xem count_scope.

Metadata recording yêu cầu mọi trường trong derivation_policy. Ngày có thể chỉ
có năm/tháng thật từ nguồn, kèm precision; không tự điền tháng/ngày. Artist yêu
cầu ID/tên/type/country/area/genres/tags; Person cần gender/birth_date, Group/Choir/
Orchestra cần formed_date. Aliases có thể là [] (nguồn không có alias). Các trường
không áp dụng có field_applicability, không giả lập giới tính/ngày sinh cho nhóm.
Nối recording_mbid -> recordings, artist_mbids -> artists cho mọi nghệ sĩ ghi công.

Khoảng hoạt động user >60 ngày tính trên TOÀN BỘ lịch sử trước lọc. history_complete
chỉ có phạm vi user trong pinned dump, không phải lịch sử live tới hôm nay. Không
cần nhân khẩu người nghe ở mode interactions. Dữ liệu thiếu vẫn ở raw/state.sqlite3
và source parts trong các Output phụ thuộc; bộ final này chỉ giữ dòng đạt.
Đây là mẫu ưu tiên nguồn/chi phí, không phải mẫu ngẫu nhiên đại diện toàn ListenBrainz.
'''


def publish(state,contract,tick):
    if not state.get('scan_done') or not state.get('metadata_done') or not state.get('quality_history_evidence'):
        raise ValueError('Complete user history and metadata tasks required')
    users=state.db.execute('SELECT * FROM users').fetchall()
    if len(users)!=1:raise ValueError('Quality worker must contain exactly one user')
    user=users[0];uid=user['numeric_id'];name=user['name']
    first,last=state.db.execute('SELECT MIN(listened_at),MAX(listened_at) FROM listens WHERE user_id=?',(uid,)).fetchone()
    if first is None or (last-first)<=60*86400:raise ValueError('User activity <=60 days')
    @lru_cache(maxsize=512)
    def artist(mid):
        r=state.db.execute("SELECT data FROM artists WHERE mbid=? AND status='done'",(mid,)).fetchone()
        return json.loads(r[0]) if r and r[0] else {}
    @lru_cache(maxsize=512)
    def recording(mid):
        r=state.db.execute("SELECT data FROM recordings WHERE mbid=? AND status='done'",(mid,)).fetchone()
        return json.loads(r[0]) if r and r[0] else {}
    @lru_cache(maxsize=4096)
    def missing(mid):
        r=recording(mid);bad=spec.recording_missing(r)
        if r.get('recording_mbid')!=mid:bad.append('recording_identity_mismatch')
        for aid in r.get('artist_mbids',[]):
            bad.extend('artist:'+aid+':'+f for f in spec.artist_missing(artist(aid),contract))
            if artist(aid).get('artist_mbid')!=aid:bad.append('artist:'+aid+':identity_mismatch')
        return bad
    def listen(row):
        v=json.loads(row['data']);v['recording_mbid']=row['recording_mbid']
        bad=[f for f in spec.LISTEN_FIELDS if v.get(f) is None or v.get(f)=='']
        mid=v.get('recording_mbid')
        if mid:
            bad+=missing(mid)
            if not bad and not match_listen(v,recording(mid)):bad.append('mapping_metadata_conflict')
        else:bad.append('recording_unmapped')
        if v.get('user_id')!=name:raise ValueError('Listen owner mismatch')
        return v,list(dict.fromkeys(bad))
    counts=Counter();checked=0
    for row in state.db.execute('SELECT * FROM listens ORDER BY listened_at,event_key'):
        v,bad=listen(row)
        if not bad:counts[v['recording_mbid']]+=1
        checked+=1
        if checked%2000==0:tick(worker=state)
    def feedbacks():
        for row in state.db.execute('SELECT * FROM feedback ORDER BY ident'):
            if row['name']!=name:raise ValueError('Feedback owner mismatch')
            data=json.loads(row['data'])
            yield {'user_id':name,'recording_mbid':row['recording_mbid'],'recording_msid':row['recording_msid'],
                   'score':row['score'],'created':row['created'],'source':data.get('source'),'source_data':data,'ident':row['ident']}
    scores={}
    for item in feedbacks():
        mid=item['recording_mbid']
        # Source scores remain true even if the separate MSID field is missing.
        if mid and item['score'] in (1,-1) and not missing(mid):scores.setdefault(mid,set()).add(item['score'])
    kept=set(counts)|set(scores)
    qualified=len(counts)>=contract['min_complete_recordings_per_user']
    parent=state.root/'quality-exports';parent.mkdir(exist_ok=True)
    for old in parent.iterdir():
        if old.is_symlink() or old.resolve().parent!=parent.resolve() or not re.fullmatch('[0-9a-f]{32}',old.name):raise ValueError('Unsafe quality export cleanup path')
        if old.is_dir():shutil.rmtree(old)
    folder=parent/uuid.uuid4().hex;folder.mkdir()
    streams={key:JsonLines(folder/(key+'.jsonl'),state.budget) for key in TABLES}
    try:
        for row in state.db.execute('SELECT * FROM listens ORDER BY listened_at,event_key'):
            v,bad=listen(row)
            if bad:streams['listen-audit'].add({'event_key':row['event_key'],'user_id':name,'recording_mbid':row['recording_mbid'],'missing_or_rejected':bad})
            elif qualified:streams['listens'].add({**v,'event_key':row['event_key'],'mapping_validation':'source_names_and_recording_artist_join_verified'})
            checked+=1
            if checked%2000==0:tick(worker=state)
        for item in feedbacks():
            bad=[f for f in spec.FEEDBACK_FIELDS if item.get(f) is None or item.get(f)=='']
            if item['score'] not in (1,-1):bad.append('source_score_not_love_or_hate')
            if item['recording_mbid']:bad+=missing(item['recording_mbid'])
            audit={**item,'missing_fields':bad,'included_in_verified_feedback':bool(qualified and not bad)}
            streams['feedback-audit'].add(audit)
            if qualified and not bad:streams['feedback'].add({k:v for k,v in item.items() if k!='source_data'})
        artist_ids=set()
        if qualified:
            profile=json.loads(user['data'])
            value={'user_id':name,'listenbrainz_numeric_id':uid,'history_first_listened_at':first,'history_last_listened_at':last,
                'history_span_days':(last-first)/86400,'history_complete':True,'history_evidence':state.get('quality_history_evidence'),
                'complete_listened_recordings':len(counts),'retained_listens':sum(counts.values()),'demographics_required':state.get('plan')['policy']['mode']=='demographic'}
            if value['demographics_required']:value.update({k:profile.get(k) for k in ('age','gender','country')})
            streams['users'].add(value)
            for mid in sorted(kept):
                r={**recording(mid),'quality_metadata_complete':True,'quality_missing_fields':[]};streams['recordings'].add(r);artist_ids.update(r['artist_mbids'])
                loved=1 in scores.get(mid,set());hated=-1 in scores.get(mid,set());n=counts[mid]
                streams['interactions'].add({'user_id':name,'recording_mbid':mid,'user_recording_listen_count':n,
                    'is_loved':loved,'is_hated':hated,'is_high_frequency':n>500,'no_feedback_observed':not(loved or hated),
                    'feedback_status':'both_observed' if loved and hated else 'love_observed' if loved else 'hate_observed' if hated else 'no_feedback_observed',
                    'count_scope':'all deduplicated, mapped listens with required listen fields in complete pinned user history',
                    'selection_reason':'metadata_complete','feedback_applies_at_listen_time':'not_assumed'})
            for aid in sorted(artist_ids):
                a=dict(artist(aid));kind=a.get('type')
                a['field_applicability']={k:'applicable' if kind=='Person' else 'not_applicable_to_artist_type' for k in ('gender','birth_date')}
                a['field_applicability']['formed_date']='applicable' if kind in ('Group','Choir','Orchestra') else 'not_applicable_to_artist_type'
                streams['artists'].add(a)
        for row in state.db.execute('SELECT mbid,status FROM recordings ORDER BY mbid'):
            bad=missing(row['mbid'])
            if bad:streams['metadata-audit'].add({'recording_mbid':row['mbid'],'lookup_status':row['status'],'missing_fields':bad})
    finally:
        for stream in streams.values():stream.close()
    files={key+'.jsonl':{'bytes':s.path.stat().st_size,'rows':s.rows,'sha256':digest(s.path)} for key,s in streams.items()}
    (folder/'README.md').write_text(README,encoding='utf-8',newline='\n')
    result={'format':'listenbrainz-quality-user/v1','qualified':qualified,'user_id':name,'numeric_id':uid,
            'complete_tracks':len(counts),'retained_listens':sum(counts.values()) if qualified else 0,'files':files,
            'history_complete':True,'history_evidence':state.get('quality_history_evidence'),
            'source_plan':state.get('plan'),'derivation_policy':contract,
            'documentation':{'bytes':(folder/'README.md').stat().st_size,'sha256':digest(folder/'README.md')}}
    atomic_json(folder/'manifest.json',result,state.budget)
    return folder,result


def archive(state,cat,user,contract,tick):
    folder,result=publish(state,contract,tick)
    target=cat.root/'quality-completed'/('user-'+str(user['numeric_id'])+'.quality.bin');target.parent.mkdir(exist_ok=True)
    partial=target.parent/('.write-'+uuid.uuid4().hex+'.part')
    cat.budget.check((state.root/'state.sqlite3').stat().st_size+sum(p.stat().st_size for p in folder.iterdir())+16*MIB)
    try:
        with zipfile.ZipFile(partial,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=1,allowZip64=True) as z:
            for p in folder.iterdir():z.write(p,'dataset/'+p.name)
            z.write(state.root/'state.sqlite3','raw/state.sqlite3')
            raw_docs={'raw/README.md':RAW_README.encode('utf-8'),
                      'raw/RETENTION.json':json.dumps(inventory(state),ensure_ascii=False).encode('utf-8')}
            for name,body in raw_docs.items():z.writestr(name,body)
            z.writestr('QUALITY_USER.json',json.dumps({'numeric_id':user['numeric_id'],'name':user['name'],'lineage':cat.get('lineage'),
                'derivation_policy':contract,'raw_database_sha256':digest(state.root/'state.sqlite3'),
                'raw_documents':{n:{'bytes':len(b),'sha256':sha(b)} for n,b in raw_docs.items()}},ensure_ascii=False))
        verify(partial,cat.get('lineage'),contract,user['numeric_id'])
        if target.exists():raise ValueError('Quality archive exists; recover before publishing')
        with partial.open('r+b') as f:os.fsync(f.fileno())
        os.replace(partial,target);cat.budget.published(target)
        return target,result
    finally:partial.unlink(missing_ok=True)


def verify(path,lineage,contract,uid):
    with zipfile.ZipFile(path) as z:
        for name in ('QUALITY_USER.json','dataset/manifest.json'):
            if z.getinfo(name).file_size>16*MIB:raise ValueError('Quality manifest too large')
        owner=json.loads(z.read('QUALITY_USER.json'));m=json.loads(z.read('dataset/manifest.json'))
        if owner['lineage']!=lineage or owner['numeric_id']!=uid or owner['derivation_policy']!=contract or m['numeric_id']!=uid or m['derivation_policy']!=contract:
            raise ValueError('Quality archive scope mismatch')
        required={'QUALITY_USER.json','raw/state.sqlite3','raw/README.md','raw/RETENTION.json','dataset/README.md','dataset/manifest.json'}|{'dataset/'+t+'.jsonl' for t in TABLES}
        if set(z.namelist())!=required or len(z.namelist())!=len(required):raise ValueError('Quality archive inventory mismatch')
        if set(m['files'])!={t+'.jsonl' for t in TABLES}:raise ValueError('Quality table inventory mismatch')
        if set(owner.get('raw_documents',{}))!={'raw/README.md','raw/RETENTION.json'}:raise ValueError('Quality raw document inventory mismatch')
        for name,entry in owner['raw_documents'].items():
            body=z.read(name)
            if len(body)!=entry['bytes'] or sha(body)!=entry['sha256']:raise ValueError('Quality raw document checksum mismatch')
        expected={**m['files'],'README.md':m['documentation']}
        for name,entry in expected.items():
            h=hashlib.sha256();size=0;rows=0
            with z.open('dataset/'+name) as f:
                for block in iter(lambda:f.read(MIB),b''):h.update(block);size+=len(block);rows+=block.count(b'\n')
            if h.hexdigest()!=entry['sha256'] or size!=entry['bytes'] or 'rows' in entry and rows!=entry['rows']:raise ValueError('Quality dataset checksum/count mismatch')
        h=hashlib.sha256()
        with z.open('raw/state.sqlite3') as f:
            for block in iter(lambda:f.read(MIB),b''):h.update(block)
        if h.hexdigest()!=owner['raw_database_sha256']:raise ValueError('Quality raw database checksum mismatch')
        if m['qualified']!=(m['files']['users.jsonl']['rows']==1):raise ValueError('Quality user count mismatch')
        return m

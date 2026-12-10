"""Bounded small-volume complete-account observations (<=9000, <=10 pages).

Follow ListenBrainz's small-request guidance; never unboundedly scrape a large
account. Count and endpoint timestamp bounds must cover the whole observation.
"""
import json
from urllib.parse import quote
from lb_etl.io import sha
from lb_etl.profiles import LB,valid_id


class IncompleteObservation(ValueError):pass


def event_identity(raw):
    tm=raw.get('track_metadata') or {};ai=tm.get('additional_info') or {}
    msid=valid_id(raw.get('recording_msid')) or valid_id(ai.get('recording_msid'))
    at=raw.get('listened_at')
    if type(at) is not int:raise ValueError('Invalid listen timestamp')
    return sha(json.dumps([at,msid or [tm.get('track_name'),tm.get('artist_name')]],ensure_ascii=False).encode())


def fetch(http,name,total,*,max_pages=10):
    if type(total) is not int or not 1000<=total<=9000:raise IncompleteObservation('Outside this bounded lane; use full-source lane')
    seen={};sources=[];params={'count':1000};global_bounds=None;prior_oldest=None
    for page in range(max_pages):
        response,source=http.cached(f'{LB}/user/{quote(name,safe="")}/listens',params)
        p=response.get('payload') or {};owner=p.get('user_id');rows=p.get('listens')
        if not isinstance(owner,str) or owner.casefold()!=name.casefold():raise ValueError('History owner mismatch')
        if not isinstance(rows,list) or not rows or len(rows)>1000:raise IncompleteObservation('Empty/invalid page before covering total')
        bounds=(p.get('oldest_listen_ts'),p.get('latest_listen_ts'))
        if any(type(v) is not int for v in bounds):raise ValueError('Global timestamp bounds missing')
        if global_bounds is None:global_bounds=bounds
        elif bounds!=global_bounds:raise IncompleteObservation('Global history bounds changed during observation')
        before=len(seen)
        for index,raw in enumerate(rows):
            key=event_identity(raw)
            seen.setdefault(key,{**raw,'_collection_source':{**source,'response_index':index,'page_index':page}})
        sources.append(source);oldest=min(row['listened_at'] for row in rows)
        if len(seen)>total:raise IncompleteObservation('More events than observed count; source changed or identity mismatch')
        if len(seen)==total:
            times=[v['listened_at'] for v in seen.values()]
            if (min(times),max(times))!=global_bounds:raise IncompleteObservation('Events do not cover global oldest/latest timestamps')
            if global_bounds[1]-global_bounds[0]<=60*86400:raise IncompleteObservation('Activity span is not over 60 days')
            return list(seen.values()),{'api_total_count':total,'deduplicated_events':len(seen),
                'first_at':global_bounds[0],'last_at':global_bounds[1],
                'span_days':(global_bounds[1]-global_bounds[0])/86400,
                'pages':len(sources),'page_limit':max_pages,'account_volume_limit':9000,
                'count_and_global_bounds_agree':True,'atomic_snapshot_guaranteed':False,
                'scope':'Bounded whole-account API observation with count/bounds checks, not an atomic or pinned dump snapshot',
                'page_sources':sources}
        if len(seen)==before or prior_oldest is not None and oldest>=prior_oldest:
            raise IncompleteObservation('Timestamp boundary stalled; cannot prove complete history')
        # Endpoint max_ts is exclusive. Include the boundary timestamp again,
        # deduplicate by actual source event identity, never skip tied events.
        params={'count':1000,'max_ts':oldest+1};prior_oldest=oldest
    raise IncompleteObservation('Bounded page budget exhausted; history not counted as complete')


def normalize(name,uid,raw,index):
    tm=raw.get('track_metadata') or {};ai=tm.get('additional_info') or {};mapping=tm.get('mbid_mapping') or {}
    mid=valid_id(mapping.get('recording_mbid')) or valid_id(ai.get('recording_mbid'))
    msid=valid_id(raw.get('recording_msid')) or valid_id(ai.get('recording_msid'))
    ids=mapping.get('artist_mbids') or ai.get('artist_mbids') or []
    value={'user_id':name,'listenbrainz_numeric_id':uid,'recording_mbid':mid,'source_recording_mbid':mid,
        'recording_msid':msid,'listened_at':raw['listened_at'],'track_name':tm.get('track_name'),
        'artist_name':tm.get('artist_name'),'release_name':tm.get('release_name'),
        'source_release_mbid':valid_id(mapping.get('release_mbid')) or valid_id(ai.get('release_mbid')),
        'source_artist_mbids':[v for item in ids if (v:=valid_id(item))],
        'mapping_source':'listenbrainz_mapping' if mapping.get('recording_mbid') else 'client_submission' if mid else 'unmapped',
        'source':raw.get('_collection_source'),'dedup_key_strength':'user_timestamp_msid' if msid else 'user_timestamp_source_names'}
    key=sha(json.dumps([uid,raw['listened_at'],msid or [value['track_name'],value['artist_name']]],ensure_ascii=False).encode())
    return key,uid,raw['listened_at'],mid,json.dumps(value,ensure_ascii=False)

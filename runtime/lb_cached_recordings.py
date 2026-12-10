"""Exact-MBID recording metadata from the official ListenBrainz MB cache.

This cache is a distinct representation, never filed under a MusicBrainz lookup
URL. Canonical release relation and year precision retain the actual source.
Artist metadata is NOT inferred from credited names or release tags.
"""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys
from runtime_paths import collection_home,genre_vocabulary

BASE=collection_home()
sys.path.insert(0,str(BASE.parent/'cloud-publish/listenbrainz'))
from lb_etl.profiles import valid_id
from lb_etl import quality_spec as spec
from lb_etl.io import atomic_json,utcnow

SCHEMA='''CREATE TABLE IF NOT EXISTS recording_cache(mbid TEXT PRIMARY KEY,data TEXT NOT NULL,
 raw TEXT NOT NULL,source TEXT NOT NULL,missing TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS responses(sha256 TEXT PRIMARY KEY,data TEXT NOT NULL,source TEXT NOT NULL);'''
SCHEMA+='CREATE TABLE IF NOT EXISTS lookup_attempts(mbid TEXT PRIMARY KEY,status TEXT NOT NULL,source TEXT NOT NULL);'


def normalize(mid,raw,source,vocabulary,vocabulary_source):
    if not valid_id(mid) or not isinstance(raw,dict):raise ValueError('Invalid cached recording identity/schema')
    recording=raw.get('recording') or {};artist=raw.get('artist') or {};release=raw.get('release') or {};tag=raw.get('tag') or {}
    credits=artist.get('artists') or [];ids=[valid_id(p.get('artist_mbid')) for p in credits]
    if any(x is None for x in ids):ids=[]
    tags=[r['tag'] for r in tag.get('recording',[]) if isinstance(r.get('tag'),str) and type(r.get('count')) in (int,float) and r['count']>0]
    genres=[r['tag'] for r in tag.get('recording',[]) if r.get('tag') in tags and type(r.get('count')) in (int,float)
            and r['count']>0 and (valid_id(r.get('genre_mbid')) or r['tag'] in vocabulary)]
    year=release.get('year');date=str(year) if type(year) is int and 1<=year<=9999 else None
    if spec.date_valid(release.get('date')):date=release['date']
    rid=valid_id(release.get('mbid'))
    value={'recording_mbid':mid,'requested_recording_mbid':mid,'title':recording.get('name'),
        'artist_credit':artist.get('name'),'artist_mbids':ids,'artist_credit_parts':credits,
        'genres':list(dict.fromkeys(genres)),'tags':list(dict.fromkeys(tags)),
        'duration_ms':recording.get('length'),'isrcs':recording.get('isrcs',[]),
        'release_mbid':rid,'release_name':release.get('name'),'release_date':date,
        'release_date_precision':{4:'year',7:'month',10:'day'}.get(len(date or ''),'unknown'),
        'release_relation_verified':rid is not None,
        'release_validation_method':'listenbrainz_musicbrainz_metadata_cache_canonical_recording_release',
        'release_tracklist_verified':False,'release_list_completeness':'not_assumed',
        'release_source':{**source,'relation_path':'response[requested_recording_mbid].release.mbid'},
        'first_release_date':recording.get('first_release_date'),
        'genre_entity_type':'recording','sources':[source],
        'field_sources':{'metadata_representation':'MusicBrainz metadata cached by ListenBrainz',
            'genre_derivation':{'entity_type':'recording','entity_mbid':mid,
                'method':'positive_recording_tag_with_genre_mbid_or_official_genre_name','vocabulary_source':vocabulary_source},
            'release_date':{'source':source,'field':'release.date' if release.get('date') else 'release.year','no_month_or_day_invented':True}}}
    value['missing_fields']=spec.recording_missing(value)
    if not credits or not ids:value['missing_fields'].append('all_credited_artist_ids')
    value['metadata_complete']=not value['missing_fields']
    return value


def load(mid,*,complete_only=True):
    path=BASE/'lb-recording-cache.sqlite3'
    if not path.exists():return None
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as db:
        row=db.execute('SELECT data,missing FROM recording_cache WHERE mbid=?',(mid,)).fetchone()
    if not row:return None
    if complete_only and json.loads(row[1]):return None
    return json.loads(row[0])


def validate_response(value,requested):
    if not isinstance(value,dict):raise ValueError('Recording metadata cache did not return a mapping')
    for mid,row in value.items():
        if mid not in requested or not valid_id(mid) or not isinstance(row,dict):raise ValueError('Unexpected cached metadata entity')
    return value


def save_response(value,source,requested):
    validate_response(value,set(requested))
    vocab=json.loads(genre_vocabulary().read_text(encoding='utf-8'))
    with closing(sqlite3.connect(BASE/'lb-recording-cache.sqlite3')) as db:
        db.executescript(SCHEMA)
        with db:
            db.execute('INSERT OR IGNORE INTO responses VALUES (?,?,?)',(source['sha256'],json.dumps(value,ensure_ascii=False),json.dumps(source,ensure_ascii=False)))
            for mid,raw in value.items():
                data=normalize(mid,raw,source,set(vocab['names']),vocab['source'])
                db.execute('INSERT OR REPLACE INTO recording_cache VALUES (?,?,?,?,?)',
                    (mid,json.dumps(data,ensure_ascii=False),json.dumps(raw,ensure_ascii=False),json.dumps(source,ensure_ascii=False),json.dumps(data['missing_fields'])))
            for mid in requested:
                db.execute('INSERT OR REPLACE INTO lookup_attempts VALUES (?,?,?)',(mid,'returned' if mid in value else 'not_in_cache_response',json.dumps(source,ensure_ascii=False)))
    return len(value)


if __name__=='__main__':
    probe=json.loads((BASE/'metadata-cache-probe/LB_BATCH_RESPONSE.json').read_text(encoding='utf-8'))
    count=save_response(probe['data'],probe['source'],probe['requested_mbids'])
    print(json.dumps({'imported_real_probe_recordings':count,'complete_recording_fields':sum(load(mid) is not None for mid in probe['requested_mbids'])}))

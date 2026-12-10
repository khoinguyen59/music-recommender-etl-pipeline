"""Exact-ID indexed MusicBrainz batches; strict rows only, individual fallback.

Search responses retain their real search URL. They are never inserted into the
lookup response cache. Genres are positive entity tags in the official genre
vocabulary, not genres borrowed from an artist or a different recording.
"""
import copy
import gzip
import json
import random
import time
from pathlib import Path
from urllib.parse import urlsplit

import requests

from lb_etl import metadata, quality_spec
from lb_etl.io import MIB, atomic_bytes, atomic_json, sha,pause,utcnow
from lb_etl.profiles import MB, valid_id

PARAMS={'recording':{'fmt':'json','inc':'artist-credits+releases+genres+tags+isrcs'},
        'artist':{'fmt':'json','inc':'aliases+genres+tags+url-rels'}}


def positive_genres(raw, vocabulary):
    return [{'name':t['name'],'count':t['count']} for t in raw.get('tags',[])
            if isinstance(t,dict) and isinstance(t.get('count'),(int,float))
            and t['count']>0 and t.get('name') in vocabulary]


def validate_results(value, entity, requested):
    if not isinstance(value,dict) or not isinstance(value.get(entity+'s'),list):
        raise ValueError('Batch search response schema changed')
    rows=value[entity+'s'];seen=set()
    for row in rows:
        mid=valid_id(row.get('id')) if isinstance(row,dict) else None
        if mid not in requested or mid in seen:
            raise ValueError('Batch search returned an unexpected or duplicate entity ID')
        seen.add(mid)
    # Missing IDs go to individual lookup; do not treat search absence as deletion.
    return rows


class OneRepresentation:
    def __init__(self,entity,raw,source):self.entity,self.raw,self.source=entity,raw,source
    def cached(self,url,params=None,**kwargs):
        if url!=MB+'/'+self.entity+'/'+self.raw['id']:
            raise ValueError('A search representation cannot satisfy another entity lookup')
        return copy.deepcopy(self.raw),copy.deepcopy(self.source)


class Batches:
    def __init__(self,http,folder,vocab_file,tick):
        self.http,self.folder,self.tick=http,Path(folder),tick
        vocab=json.loads(Path(vocab_file).read_text(encoding='utf-8'))
        if not isinstance(vocab.get('names'),list) or len(vocab['names'])<100:
            raise ValueError('Official genre vocabulary is missing')
        self.vocabulary=set(vocab['names']);self.genre_source=vocab['source']
        self.stats={'batch_requests':0,'batch_cache_hits':0,'batch_recordings_committed':0,'batch_artists_committed':0}

    def service_policy(self,entity):
        path=self.folder/'ADAPTIVE_BATCHES.json'
        value=json.loads(path.read_text(encoding='utf-8')) if path.exists() else {'version':'adaptive-exact-id/v1','entities':{}}
        row=value['entities'].setdefault(entity,{'batch_limit':25 if entity=='artist' else 5,
            'consecutive_503':0,'retry_at':0,'search_disabled_until':0,'reductions':0})
        if type(row['batch_limit']) is not int or not 1<=row['batch_limit']<=25:raise ValueError('Invalid adaptive batch state')
        return value,row

    def save_policy(self,value):
        atomic_json(self.folder/'ADAPTIVE_BATCHES.json',value,self.http.budget)

    def backoff(self,value,row,seconds):
        row['retry_at']=time.time()+seconds;self.save_policy(value)
        defer=getattr(self.http,'defer_service',None)
        if callable(defer):defer(urlsplit(MB).netloc,seconds)
        pause(seconds,self.tick)

    def path(self,entity,mid):
        if entity not in PARAMS or not valid_id(mid):raise ValueError('Invalid batch cache identity')
        return self.folder/entity/(mid+'.json.gz')

    def load(self,entity,mid):
        path=self.path(entity,mid)
        if not path.exists():return None
        with gzip.open(path,'rb') as stream:body=stream.read(4*MIB+1)
        if len(body)>4*MIB:raise ValueError('Batch entity cache exceeds bound')
        entry=json.loads(body)
        data=entry['data'];digest=sha(json.dumps(data,sort_keys=True,ensure_ascii=False).encode())
        if data.get('id')!=mid or entry.get('entity')!=entity or entry.get('data_sha256')!=digest:
            raise ValueError('Batch entity cache identity/checksum mismatch')
        if entry['source'].get('representation')!='musicbrainz_exact_id_indexed_search':
            raise ValueError('Batch cache provenance mismatch')
        self.stats['batch_cache_hits']+=1
        return data,entry['source']

    def save(self,entity,row,source):
        entry={'entity':entity,'data':row,'source':source,
               'data_sha256':sha(json.dumps(row,sort_keys=True,ensure_ascii=False).encode())}
        body=json.dumps(entry,ensure_ascii=False).encode()
        if len(body)>4*MIB:raise ValueError('Batch entity exceeds cache bound')
        atomic_bytes(self.path(entity,row['id']),gzip.compress(body,compresslevel=1,mtime=0),self.http.budget)

    def known_lookup(self,entity,mid):
        cat=getattr(self.http,'cat',None)
        if cat is None:return False
        key=sha(json.dumps([MB+'/'+entity+'/'+mid,PARAMS[entity],'GET'],sort_keys=True).encode())
        return cat.db.execute('SELECT 1 FROM shared_responses WHERE key=?',(key,)).fetchone() is not None

    def fetch(self,entity,mids):
        # A completed child batch survives parent failure/restart. Never ask
        # again for those exact IDs while replaying the remaining parent batch.
        mids=[mid for mid in dict.fromkeys(mids) if not self.known_lookup(entity,mid) and self.load(entity,mid) is None]
        if not mids:return
        value,adaptive=self.service_policy(entity)
        if adaptive['search_disabled_until']>time.time():return  # Individual lookup fallback, never an absent-entity claim.
        wait=max(0,adaptive['retry_at']-time.time())
        if wait:pause(wait,self.tick)
        limit=adaptive['batch_limit']
        if len(mids)>limit:
            for start in range(0,len(mids),limit):self.tick();self.fetch(entity,mids[start:start+limit])
            return
        field='rid' if entity=='recording' else 'arid'
        try:
            body,source=self.http.bytes(MB+'/'+entity,
                {'query':field+':('+' OR '.join(mids)+')','fmt':'json','limit':len(mids)},max_bytes=4*MIB,attempts=1)
        except requests.HTTPError as error:
            status=error.response.status_code if error.response is not None else None
            if status not in (500,502,503,504):raise  # 429 remains a service cooldown, not a size error.
            value,adaptive=self.service_policy(entity)
            adaptive['consecutive_503']+=1;adaptive['last_status']=status;adaptive['last_failure_at_utc']=utcnow()
            adaptive['batch_limit']=min(adaptive['batch_limit'],max(1,len(mids)//2));adaptive['reductions']+=1
            self.stats['adaptive_reductions']=self.stats.get('adaptive_reductions',0)+1
            if len(mids)==1 or adaptive['consecutive_503']>=4:
                # An unavailable search service must not prevent an individual
                # entity lookup. The lookup retains its own retries/rate gate.
                adaptive['search_disabled_until']=time.time()+900
                adaptive['last_action']='individual_lookup_fallback'
                self.stats['individual_fallbacks']=self.stats.get('individual_fallbacks',0)+len(mids)
            else:adaptive['last_action']='reduce_batch'
            delay=min(120,5*2**min(5,adaptive['consecutive_503']-1))+random.uniform(0,.5)
            self.backoff(value,adaptive,delay)  # State commits before interruptible waiting.
            if adaptive['last_action']=='individual_lookup_fallback':return
            self.fetch(entity,mids);return
        except ValueError as error:
            if 'Refusing response larger' not in str(error):raise
            if len(mids)==1:return  # Individual bounded lookup is the fallback.
            middle=len(mids)//2;self.fetch(entity,mids[:middle]);self.fetch(entity,mids[middle:]);return
        self.stats['batch_requests']+=1
        try:value=json.loads(body)
        except (ValueError,UnicodeDecodeError) as error:
            # HTML/challenges are never cached as metadata.
            from lb_etl.io import UnexpectedResponse
            raise UnexpectedResponse('Indexed metadata search did not return JSON; retry after cooldown',retry_after_seconds=300) from error
        rows=validate_results(value,entity,set(mids))
        for row in rows:
            self.save(entity,row,{**source,'representation':'musicbrainz_exact_id_indexed_search',
                'indexed_snapshot_may_lag_live_database':True,'requested_exact_mbids':mids,
                'entity_id':row['id'],'response_entity_count':len(rows)})
        policy,adaptive=self.service_policy(entity)
        adaptive.update(consecutive_503=0,retry_at=0,last_success_at_utc=utcnow(),last_action='batch_succeeded')
        self.save_policy(policy)

    def prepare(self,entity,mids):
        missing=[mid for mid in mids if not self.known_lookup(entity,mid) and self.load(entity,mid) is None]
        for start in range(0,len(missing),5):
            self.tick();self.fetch(entity,missing[start:start+5])

    def representation(self,entity,mid):
        # Prefer an already cached individual representation over the index.
        if self.known_lookup(entity,mid):return None
        saved=self.load(entity,mid)
        if saved is None:return None
        raw,source=saved;raw=copy.deepcopy(raw)
        raw['genres']=positive_genres(raw,self.vocabulary)
        source={**source,'genre_derivation':{'method':'positive_entity_tags_intersect_official_genre_names',
                'entity_type':entity,'entity_id':mid,'vocabulary_source':self.genre_source,
                'definition_source':'https://musicbrainz.org/doc/MusicBrainz_API'}}
        return raw,source


def prefill(state,http,tick,contract,*,folder,vocab_file):
    """Commit complete exact-ID search rows; released enrichment fills the rest."""
    if state.get('metadata_done'):return
    batches=Batches(http,folder,vocab_file,tick)
    mids=[r[0] for r in state.db.execute("SELECT mbid FROM recordings WHERE status='pending' ORDER BY mbid")]
    batches.prepare('recording',mids)
    for mid in mids:
        tick();saved=batches.representation('recording',mid)
        if saved is None:continue
        raw,source=saved
        # Never reconstruct an absent credited spelling from an artist name.
        if not raw.get('artist-credit') or any(not c.get('name') for c in raw['artist-credit']):continue
        value=metadata.recording(OneRepresentation('recording',raw,source),state,mid,release_validation='recording')
        value['release_validation_method']='musicbrainz_recording_search_release_membership'
        if quality_spec.recording_missing(value):continue
        with state.transaction(16*MIB):
            state.db.execute("UPDATE recordings SET status='done',data=? WHERE mbid=?",(json.dumps(value,ensure_ascii=False),mid))
            state.db.executemany('INSERT OR IGNORE INTO artists(mbid) VALUES (?)',[(aid,) for aid in value['artist_mbids']])
            state.bump_revision()
        batches.stats['batch_recordings_committed']+=1
    # Individual cached/missing recordings still need the released normalizer;
    # stop its loop at the end of recordings, before individual artist lookups.
    pending=state.db.execute("SELECT COUNT(*) FROM recordings WHERE status='pending'").fetchone()[0]
    if pending:metadata.enrich(state,http,max_items=pending,release_limit=10,wikidata=True)
    mids=[r[0] for r in state.db.execute("SELECT mbid FROM artists WHERE status='pending' ORDER BY mbid")]
    batches.prepare('artist',mids)
    for mid in mids:
        tick();saved=batches.representation('artist',mid)
        if saved is None:continue
        raw,source=saved
        # Omission in a search result is not proof of an empty alias collection.
        if 'aliases' not in raw or 'life-span' not in raw:continue
        value=metadata.artist(OneRepresentation('artist',raw,source),mid,wikidata=False)
        if quality_spec.artist_missing(value,contract):continue
        with state.transaction(16*MIB):
            state.db.execute("UPDATE artists SET status='done',data=? WHERE mbid=?",(json.dumps(value,ensure_ascii=False),mid))
            state.bump_revision()
        batches.stats['batch_artists_committed']+=1
    with state.transaction():state.set('direct_batch_metrics',batches.stats)

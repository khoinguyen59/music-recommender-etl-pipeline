"""Final rich-user gates on real event exports, never on aggregate statistics."""
import json
from pathlib import Path
import sqlite3
from contextlib import closing,nullcontext

from quality_rules import RULES,assess_user,select_dataset
from lb_etl import quality_spec as spec,quality_export as qe,metadata
from lb_etl.io import MIB,atomic_bytes,atomic_json,sha
from lb_etl.profiles import valid_id

BASE=Path(__file__).resolve().parent
CATALOG_PATH=BASE/'catalog.sqlite3'
GENRE_VOCAB_PATH=BASE.parent/'sample5000-strict-api/batch-search-probe/genre-vocabulary.json'
ORIGINAL_PUBLISH=qe.publish


def contract(*,min_tracks=20):
    if min_tracks!=20:raise ValueError('Rich-user contract requires >=20 distinct complete listened recordings')
    return {**spec.make(min_tracks=20),'rich_user_rules':RULES,'rich_gate_version':'rich-event-export/v1'}


def enable(cat):
    cat.db.execute('''CREATE TABLE IF NOT EXISTS rich_user_metrics(numeric_id INTEGER PRIMARY KEY,
        user_id TEXT UNIQUE NOT NULL,clean_listens INTEGER NOT NULL,distinct_recordings INTEGER NOT NULL,
        verified_loves INTEGER NOT NULL,verified_hates INTEGER NOT NULL,data TEXT NOT NULL)''')
    cat.db.commit()


def metrics(cat):
    return [json.loads(r[0]) for r in cat.db.execute('SELECT data FROM rich_user_metrics')]


def selection(cat):
    return select_dataset(metrics(cat),target=RULES['target_users'],hate_users=RULES['minimum_users_with_verified_hate_in_final_dataset'])


def reached(cat):
    # Every row is inserted only after the complete event export passes assess_user.
    row=cat.db.execute('SELECT COUNT(*),COALESCE(SUM(verified_hates>0),0) FROM rich_user_metrics').fetchone()
    return row[0]>=5000 and row[1]>=1000


def selected_outputs(cat):
    selected={u['user_id'] for u in selection(cat)['users']}
    return [dict(row) for row in cat.db.execute('''SELECT o.* FROM quality_outputs o JOIN rich_user_metrics r USING(numeric_id)
        WHERE o.accepted=1 ORDER BY o.numeric_id''') if cat.db.execute('SELECT user_id FROM rich_user_metrics WHERE numeric_id=?',(row['numeric_id'],)).fetchone()[0] in selected]


def record_result(cat,user,result,*,in_transaction=False):
    value=result.get('rich_user_metrics')
    if result.get('qualified'):
        if not value or value['user_id']!=user['name'] or not assess_user(value)['eligible']:
            raise ValueError('Cannot count a user without real rich-user gate evidence')
        with nullcontext() if in_transaction else cat.transaction():
            cat.db.execute('INSERT OR REPLACE INTO rich_user_metrics VALUES (?,?,?,?,?,?,?)',
                (user['numeric_id'],value['user_id'],value['clean_listens'],value['distinct_recordings'],value['verified_loves'],value['verified_hates'],json.dumps(value,ensure_ascii=False)))


def publish(state,quality_contract,tick):
    if quality_contract.get('rich_user_rules')!=RULES:raise ValueError('Rich rules mismatch')
    folder,result=ORIGINAL_PUBLISH(state,quality_contract,tick)
    def rows(table):return [json.loads(line) for line in (folder/(table+'.jsonl')).read_text(encoding='utf-8').splitlines()]
    users=rows('users');feedback=rows('feedback');listen_count=0;listened_ids=set()
    with (folder/'listens.jsonl').open(encoding='utf-8') as stream:
        for line in stream:
            listened_ids.add(json.loads(line)['recording_mbid']);listen_count+=1
    if users:
        user=users[0]
        # Counts come from exported, deduplicated event rows after every field gate.
        value={'user_id':user['user_id'],'history_complete':user['history_complete'],
            'event_counts_verified':True,'retained_metadata_verified':True,
            'clean_listens':listen_count,'distinct_recordings':len(listened_ids),
            'first_at':user['history_first_listened_at'],'last_at':user['history_last_listened_at'],
            'verified_loves':sum(f['score']==1 for f in feedback),'verified_hates':sum(f['score']==-1 for f in feedback)}
        # Every recording in final feedback already has complete recording+artist metadata.
        if len(listened_ids)!=user['complete_listened_recordings'] or listen_count!=user['retained_listens']:
            raise ValueError('Event export/counts disagree')
        assessment=assess_user(value)
    else:
        value=None;assessment={'eligible':False,'reasons':['fewer_than_20_complete_listened_recordings']}
    result.update(qualified=bool(assessment['eligible']),rich_user_metrics=value,rich_user_assessment=assessment)
    changed=[]
    if not result['qualified']:
        # Preserve raw DB and audits; do not leave rejected final rows in this archive.
        for table in ('users','listens','feedback','interactions','recordings','artists'):
            atomic_bytes(folder/(table+'.jsonl'),b'',state.budget);changed.append(table)
        result['retained_listens']=0
    else:
        users[0].update(rich_user_quality_verified=True,rich_user_metrics=value,rich_user_rules=RULES)
        atomic_bytes(folder/'users.jsonl',(json.dumps(users[0],ensure_ascii=False)+'\n').encode(),state.budget);changed.append('users')
        # Keep original feedback MSID and normalized join provenance distinct.
        for row in feedback:
            source=state.db.execute('SELECT data FROM feedback WHERE name=? AND ident=?',(row['user_id'],row['ident'])).fetchone()
            raw=json.loads(source[0]);join=raw.get('msid_normalization')
            row['recording_msid_original']=raw.get('recording_msid')
            row['recording_msid_origin']='unique_same_user_recording_join' if join else 'source'
            if join:row['recording_msid_join_evidence']=join
        atomic_bytes(folder/'feedback.jsonl',''.join(json.dumps(r,ensure_ascii=False)+'\n' for r in feedback).encode(),state.budget);changed.append('feedback')
    for table in changed:
        body=(folder/(table+'.jsonl')).read_bytes()
        result['files'][table+'.jsonl']={'bytes':len(body),'rows':len(body.splitlines()),'sha256':sha(body)}
    atomic_json(folder/'manifest.json',result,state.budget)
    return folder,result


def normalize_feedback_msids(state):
    """Unique observed MSID for same user+canonical recording, with source proof."""
    links={};proofs={}
    for row in state.db.execute('SELECT event_key,user_id,recording_mbid,data FROM listens WHERE recording_mbid IS NOT NULL'):
        value=json.loads(row['data']);msid=valid_id(value.get('recording_msid'));mid=row['recording_mbid']
        if not msid:continue
        key=(row['user_id'],mid);links.setdefault(key,set()).add(msid)
        record=state.db.execute("SELECT data FROM recordings WHERE mbid=? AND status='done'",(mid,)).fetchone()
        if record and metadata.match_listen(value,json.loads(record[0])):
            evidence=proofs.setdefault(key,[])
            if len(evidence)<5:evidence.append({'event_key':row['event_key'],'recording_msid':msid,'source':value.get('source')})
    with state.transaction(16*MIB):
        for row in state.db.execute('''SELECT f.*,u.numeric_id FROM feedback f JOIN users u ON u.name=f.name
            WHERE f.recording_msid IS NULL AND f.recording_mbid IS NOT NULL''').fetchall():
            key=(row['numeric_id'],row['recording_mbid']);values=links.get(key,set());evidence=proofs.get(key,[])
            if len(values)!=1 or not evidence:continue
            msid=next(iter(values));value=json.loads(row['data'])
            value['msid_normalization']={'method':'unique_same_user_recording_join','user_id':row['name'],
                'numeric_id':row['numeric_id'],'recording_mbid':row['recording_mbid'],'recording_msid':msid,
                'source_msid_original':value.get('recording_msid'),'matching_listen_evidence':evidence,
                'does_not_assert_original_feedback_submission_msid':True}
            state.db.execute('UPDATE feedback SET recording_msid=?,data=? WHERE name=? AND ident=?',(msid,json.dumps(value,ensure_ascii=False),row['name'],row['ident']))
        state.bump_revision()


def enrich(state,http,cat,tick):
    # Reuse strict catalog values only. Everything else remains queued for enrichment.
    with closing(sqlite3.connect(CATALOG_PATH.resolve().as_uri()+'?mode=ro',uri=True)) as catalog:
        pending=[r[0] for r in state.db.execute("SELECT mbid FROM recordings WHERE status='pending'")]
        for start in range(0,len(pending),100):
            with state.transaction(16*MIB):
                for mid in pending[start:start+100]:
                    row=catalog.execute('SELECT data FROM recordings WHERE mbid=?',(mid,)).fetchone()
                    if not row:continue
                    record=json.loads(row[0])
                    if spec.recording_missing(record):raise ValueError('Catalog record no longer satisfies strict fields')
                    for aid in record['artist_mbids']:
                        a=catalog.execute('SELECT data FROM artists WHERE mbid=?',(aid,)).fetchone()
                        if not a or spec.artist_missing(json.loads(a[0]),quality_contract(state)):raise ValueError('Incomplete artist in shared catalog')
                        state.db.execute('INSERT OR REPLACE INTO artists VALUES (?,?,?)',(aid,'done',a[0]))
                    state.db.execute("UPDATE recordings SET status='done',data=? WHERE mbid=?",(row[0],mid))
            tick(worker=state)
    import batch_metadata
    batch_metadata.prefill(state,http,lambda:tick(worker=state),quality_contract(state),folder=cat.root/'rich-batch-metadata',
        vocab_file=GENRE_VOCAB_PATH)
    plan=state.get('plan');metadata.enrich(state,http,release_limit=plan.get('release_checks',10),wikidata=True)
    normalize_feedback_msids(state)


def quality_contract(state):return state.get('quality_derivation_policy')

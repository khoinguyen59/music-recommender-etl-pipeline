"""Kaggle supervisor: API collector + independent dump index, one API client.

Periodic checkpoints pause both writers; sealed user archives are referenced,
not re-compressed every ten minutes. Ordinary worker faults preserve progress.
"""
from contextlib import closing
from datetime import datetime,timezone,timedelta
import json
import os
from pathlib import Path
import subprocess
import sqlite3
import sys
import time
import uuid

import direct_transport as transport
from lb_etl.io import atomic_json,Budget,GIB,MIB,CapacityError,utcnow
from lb_etl.shards import Catalog
import expanded_history as history


def summary(home):
    home=Path(home);value=transport.stats(home)
    with closing(sqlite3.connect((home/'direct-rich/workspace/control.sqlite3').resolve().as_uri()+'?mode=ro',uri=True,timeout=30)) as db:
        value['expanded_candidate_statuses']=dict(db.execute('SELECT status,COUNT(*) FROM expanded_queue GROUP BY status'))
        value['candidate_pool']=db.execute('SELECT COUNT(*) FROM expanded_queue').fetchone()[0]
    p=home/'direct-rich/workspace/source-index.progress.json'
    if p.exists():value.update(json.loads(p.read_text(encoding='utf-8')))
    for file,label in [('expanded-worker.json','collection'),('index-worker.json','source_index')]:
        p=home/'direct-rich'/file
        if p.exists():value[label+'_worker']=json.loads(p.read_text(encoding='utf-8'))
    return {k:v for k,v in value.items() if k!='contract'}


def run(home,code_root,*,hours=9.5,checkpoint_seconds=600,progress_seconds=600):
    if not 0<hours<=10:raise ValueError('Session budget must be positive and <=10 hours')
    home=Path(home).resolve();code_root=Path(code_root).resolve();base=home.parent
    store=base/'checkpoints';store.mkdir(exist_ok=True);pause=home/'.checkpoint-pause'
    jobs={};logs={};cooldowns={};lane_errors={};codes=transport.code_payloads(code_root)
    start=saved=printed=time.monotonic();marker=None;problem=None;code=0;headroom=64*MIB;measured=0
    budget=Budget(base,18_000_000_000,4*GIB)
    env={**os.environ,'MUSIC_COLLECTION_HOME':str(home),'MUSIC_GENRE_VOCAB':str(code_root/'assets/genre-vocabulary.json'),
         'MUSIC_DIRECT_MAX_GIB':'14','MUSIC_FREE_RESERVE_GIB':'4','MUSIC_CHECKPOINT_PAUSE_FILE':str(pause)}
    def stop_all():
        pause.write_text('Pause all writers for checkpoint',encoding='utf-8')
        for name,child in list(jobs.items()):
            if child.poll() is None:
                try:child.wait(timeout=120)
                except subprocess.TimeoutExpired:
                    child.terminate();child.wait(timeout=15)
                    raise RuntimeError('Writer did not stop gracefully: '+name)
            logs.pop(name).close();jobs.pop(name)
    def save(reason):
        nonlocal marker,saved
        stop_all();path=store/('direct-checkpoint-'+uuid.uuid4().hex+'.bin')
        m=transport.snapshot(home,path,codes,reason=reason,min_free=4*GIB,segmented=True)
        marker=path.name
        atomic_json(store/'LATEST_DIRECT.json',{'file':marker,'sha256':transport.digest(path),'created_at_utc':m['created_at_utc'],
            'verified_users':m['verified_users'],'external_archives':len(m.get('external_files',{})),
            'dependencies':'Keep the entire saved Output and all prior Outputs supplying sealed archives.'})
        saved=time.monotonic();pause.unlink(missing_ok=True)
        for old in sorted(store.glob('direct-checkpoint-*.bin'),key=lambda p:p.stat().st_mtime,reverse=True)[2:]:
            if old.is_symlink() or old.resolve().parent!=store or transport.manifest(old)['lineage']!=m['lineage']:raise ValueError('Unsafe checkpoint retention')
            old.unlink()
    def report(status):
        nonlocal printed
        value=summary(home)
        complete=value['verified_users']>=5000 and value['verified_hate_users']>=1000
        view={'event':'expanded_direct_progress','time_utc':utcnow(),
              'time_vn':datetime.now(timezone(timedelta(hours=7))).strftime('%d/%m %H:%M:%S'),
              'status':'complete' if complete else status,**value,
              'target_users':5000,'minimum_hate_users':1000,
              'dataset_complete':complete,
              'last_saved_checkpoint':marker,'elapsed_seconds':round(time.monotonic()-start),'last_error':problem or ('; '.join(lane_errors.values()) or None),
              'worker_lanes':list(jobs),'lanes_in_cooldown':{k:round(max(0,v-time.monotonic())) for k,v in cooldowns.items() if v>time.monotonic()},
              'snapshot_interval_seconds':checkpoint_seconds,'progress_interval_seconds':progress_seconds}
        atomic_json(base/'EXPANDED_SESSION.json',view);print(json.dumps(view,ensure_ascii=False),flush=True);printed=time.monotonic()
        return view
    try:
        save('session_start');report('starting')
        while time.monotonic()-start<hours*3600 and not (home/'direct-rich/STOP').exists():
            if time.monotonic()-measured>=30:
                headroom=transport.mutable_headroom(home)
                measured=time.monotonic()
            # Reserve the next backup's scratch space BEFORE the volume fills.
            budget.check(headroom)
            value=summary(home)
            if value['verified_users']>=5000 and value['verified_hate_users']>=1000:break
            for name,child in list(jobs.items()):
                result=child.poll()
                if result is None:continue
                logs.pop(name).close();jobs.pop(name)
                if result==4:code=4;raise CapacityError('Worker reached its capacity reserve; save and resume from Output')
                if result not in (0,75):
                    cooldowns[name]=time.monotonic()+300
                    lane_errors[name]=f'{name} exit {result}; see {name}.log; committed state retained'
                elif result==75:cooldowns[name]=time.monotonic()+30
                else:lane_errors.pop(name,None)
            if time.monotonic()-saved>=checkpoint_seconds:save('periodic')
            for name,index_only in [('collection',False),('source-index',True)]:
                if name in jobs or time.monotonic()<cooldowns.get(name,0):continue
                if index_only and value.get('index_complete'):continue
                log=(base/(name+'.log')).open('a',encoding='utf-8')
                command=[sys.executable,'-X','utf8','-B',str(code_root/'expanded_direct.py')]
                if index_only:command+=['--index-only']
                else:command+=['--max-candidates','20']
                logs[name]=log;jobs[name]=subprocess.Popen(command,cwd=code_root,env=env,stdout=log,stderr=subprocess.STDOUT)
            if time.monotonic()-printed>=progress_seconds:report('running')
            time.sleep(1)
    except KeyboardInterrupt:code=130;problem='Requested interrupt; saving committed progress'
    except CapacityError as error:code=4;problem=str(error)
    except Exception as error:code=3;problem=type(error).__name__+': '+str(error)
    finally:
        try:save('session_end')
        except Exception as error:code=4 if isinstance(error,CapacityError) else 3;problem=(problem or '')+'; checkpoint: '+str(error)
        finally:
            try:stop_all()
            except Exception:pass
        final=report('paused' if code in (0,130) else 'stopped_capacity' if code==4 else 'stopped_error')
        if final['dataset_complete']:
            from quality_rules import select_dataset
            with closing(Catalog(home/'direct-rich/workspace',max_bytes=16*GIB,min_free=0,max_control_bytes=GIB)) as cat:
                selected=select_dataset([json.loads(r[0]) for r in cat.db.execute('SELECT data FROM rich_user_metrics')])
                names={v['user_id'] for v in selected['users']}
                outputs=[dict(r) for r in cat.db.execute('SELECT o.*,u.name FROM quality_outputs o JOIN users u USING(numeric_id) WHERE accepted=1') if r['name'] in names]
            atomic_json(base/'DATASET_5000.json',{'dataset_complete':selected['complete'],'users':selected['users'],
                'users_selected':selected['users_selected'],'users_with_hate':selected['users_with_hate'],
                'outputs':outputs,'dependencies':'Resolve archive paths from checkpoint + supplying Inputs; no need to re-collect users.'})
        print('Session exit code:',code,'; keep all saved Output:',base,flush=True)
    return code

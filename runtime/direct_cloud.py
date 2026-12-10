"""Run the SAME direct collector on Kaggle; pause briefly for atomic checkpoints."""
import json,os,subprocess,sys,time,uuid
from pathlib import Path
from direct_transport import snapshot,stats,digest,code_payloads,manifest
from lb_etl.io import atomic_json,GIB,Budget,utcnow,CapacityError


def run(home,code_root,*,hours=9.5,checkpoint_seconds=180,progress_seconds=600):
    home=Path(home).resolve();base=home.parent;store=base/'checkpoints';store.mkdir(exist_ok=True)
    pause=home/'.checkpoint-pause';manual=home/'direct-rich/STOP';child=None;log=None
    start=time.monotonic();saved=start;printed=0;last_marker=None;cooldown=0;stalled=0;code=0;problem=None;last_attempt=None
    budget=Budget(base,18_000_000_000,5*GIB);codes=code_payloads(code_root)
    env={**os.environ,'MUSIC_COLLECTION_HOME':str(home),'MUSIC_GENRE_VOCAB':str(Path(code_root)/'assets/genre-vocabulary.json'),
         'MUSIC_DIRECT_MAX_GIB':'10','MUSIC_FREE_RESERVE_GIB':'5','MUSIC_CHECKPOINT_PAUSE_FILE':str(pause)}
    def stop_child():
        nonlocal child,log
        if child is not None:
            if child.poll() is None:
                pause.write_text('Consistent checkpoint requested',encoding='utf-8')
                try:child.wait(timeout=120)
                except subprocess.TimeoutExpired:
                    child.terminate();child.wait(timeout=15)
                    raise RuntimeError('Worker did not stop gracefully; previous checkpoint retained')
            if log:log.close();log=None
            child=None
    def save(reason):
        nonlocal last_marker,saved
        stop_child();target=store/('direct-checkpoint-'+uuid.uuid4().hex+'.bin')
        m=snapshot(home,target,codes,reason=reason)
        atomic_json(store/'LATEST_DIRECT.json',{'file':target.name,'sha256':digest(target),'created_at_utc':m['created_at_utc'],'verified_users':m['verified_users']})
        last_marker=target.name;saved=time.monotonic();pause.unlink(missing_ok=True)
        # Only remove older VERIFIED snapshots created inside this exact store.
        old=sorted(store.glob('direct-checkpoint-*.bin'),key=lambda p:p.stat().st_mtime,reverse=True)
        for p in old[2:]:
            if p.resolve().parent!=store.resolve() or p.is_symlink() or manifest(p)['lineage']!=m['lineage']:raise ValueError('Unsafe snapshot retention path')
            p.unlink()
    def report(status):
        nonlocal printed
        now=stats(home)
        view={'event':'direct_progress','time_utc':utcnow(),'status':status,**{k:v for k,v in now.items() if k!='contract'},
              'last_saved_checkpoint':last_marker,'elapsed_seconds':round(time.monotonic()-start),
              'target_users':5000,'candidate_pool':sum(now['candidate_statuses'].values()),'last_error':problem}
        atomic_json(base/'DIRECT_SESSION.json',view);print(json.dumps(view,ensure_ascii=False),flush=True);printed=time.monotonic()
    try:
        save('session_start');report('running')
        while time.monotonic()-start<hours*3600 and not manual.exists():
            budget.check(32*1024**2)
            if time.monotonic()-printed>=progress_seconds:report('source_cooldown' if time.monotonic()<cooldown else 'running')
            if child is not None and child.poll() is not None:
                result=child.returncode;stop_child();pause.unlink(missing_ok=True)
                p=home/'direct-rich/progress.json'
                detail=json.loads(p.read_text(encoding='utf-8')) if p.exists() else {}
                if result==2:
                    marker=(detail.get('current_user'),json.dumps(detail.get('candidate_statuses'),sort_keys=True))
                    stalled=stalled+1 if marker==last_attempt else 1;last_attempt=marker;cooldown=time.monotonic()+300
                    if stalled>=12:problem=detail.get('last_error');code=2;break
                elif result:
                    problem=detail.get('last_error','Worker exit '+str(result));code=result;break
                else:stalled=0
            if time.monotonic()-saved>=checkpoint_seconds:save('periodic')
            if child is None and time.monotonic()>=cooldown:
                s=stats(home)['candidate_statuses']
                if not s.get('pending',0) and not s.get('history_observed',0):break
                log=(base/'collection.log').open('a',encoding='utf-8')
                child=subprocess.Popen([sys.executable,'-X','utf8','-B',str(Path(code_root)/'direct_rich_probe.py'),'--max-candidates','1'],env=env,cwd=code_root,stdout=log,stderr=subprocess.STDOUT)
            time.sleep(1)
    except KeyboardInterrupt:problem='Requested interrupt; saving committed state';code=130
    except CapacityError as e:problem=str(e);code=4
    except Exception as e:problem=type(e).__name__+': '+str(e);code=3
    finally:
        try:save('session_end')
        except Exception as e:
            problem=(problem or '')+'; final checkpoint: '+str(e);code=4 if isinstance(e,CapacityError) else 3
        finally:
            try:stop_child()
            except Exception:pass
        report('complete' if stats(home)['verified_users']>=5000 and stats(home)['verified_hate_users']>=1000 else 'paused' if code in (0,130) else 'stopped_capacity' if code==4 else 'stopped_error')
        print('Session exit code:',code,'; keep the entire saved Output:',base,flush=True)
    return code

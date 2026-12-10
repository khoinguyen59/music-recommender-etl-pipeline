"""Pinned patch code + newest authenticated v1/v2 state; no seed rollback."""
import hashlib
import json
from pathlib import Path
import stat
import zipfile


def load_patch(inputs,entry,bundle_sha,manifest_sha):
    inputs=Path(inputs).resolve();entry=Path(entry).resolve();manifest=None
    packages=list(inputs.rglob('music_503fix_code.bin'))+list(inputs.rglob('music_503fix_code.zip'))
    selected=next((p for p in packages if p.is_file() and not p.is_symlink() and hashlib.sha256(p.read_bytes()).hexdigest()==bundle_sha),None)
    def publish(name,body,info):
        target=(entry/name).resolve()
        if not target.is_relative_to(entry) or '\\' in name:raise ValueError('Unsafe patch path')
        if len(body)!=info['bytes'] or hashlib.sha256(body).hexdigest()!=info['sha256']:raise ValueError('Patch checksum mismatch: '+name)
        target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(body)
    if selected:
        with zipfile.ZipFile(selected) as archive:
            raw=archive.read('CODE_PACKAGE.json')
            if hashlib.sha256(raw).hexdigest()!=manifest_sha:raise ValueError('Patch manifest checksum mismatch')
            manifest=json.loads(raw)
            if set(archive.namelist())!=set(manifest['files'])|{'CODE_PACKAGE.json'} or len(archive.namelist())!=len(set(archive.namelist())):raise ValueError('Patch inventory mismatch')
            for name,info in manifest['files'].items():
                if stat.S_ISLNK(archive.getinfo(name).external_attr>>16):raise ValueError('Patch symlink refused')
                publish(name,archive.read(name),info)
    else:
        for path in inputs.rglob('CODE_PACKAGE.json'):
            if path.is_symlink() or path.stat().st_size>1048576:continue
            raw=path.read_bytes()
            if hashlib.sha256(raw).hexdigest()!=manifest_sha:continue
            manifest=json.loads(raw);origin=path.parent.resolve()
            for name,info in manifest['files'].items():
                source=(origin/name).resolve()
                if not source.is_relative_to(origin) or source.is_symlink():raise ValueError('Unsafe expanded patch')
                publish(name,source.read_bytes(),info)
            break
    if manifest is None:raise ValueError('Add Input gói music_503fix_code.bin đi kèm notebook mới.')
    codes={'code/'+n:v for n,v in manifest['files'].items()}
    fingerprint=hashlib.sha256(json.dumps(codes,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    if fingerprint!=manifest['code_fingerprint']:raise ValueError('Patch code fingerprint mismatch')
    return manifest


def select_checkpoint(inputs,lineage,allowed_codes,*,allow_seed=False):
    inputs=Path(inputs).resolve();choices=[]
    def add(source,raw):
        m=json.loads(raw)
        if m.get('format')!='music-direct-state/v1' or m.get('lineage')!=lineage:return
        seed=m.get('reason') in ('expanded_local_to_kaggle','local_to_kaggle_handoff')
        if seed and not allow_seed:return
        choices.append((m['created_at_utc'],str(source),source,m))
    for path in list(inputs.rglob('direct-checkpoint-*.bin'))+list(inputs.rglob('local_direct_transfer.bin')):
        if path.is_symlink():continue
        with zipfile.ZipFile(path) as archive:
            if archive.getinfo('DIRECT_STATE.json').file_size>67108864:raise ValueError('Oversized state manifest')
            add(path,archive.read('DIRECT_STATE.json'))
    for path in inputs.rglob('DIRECT_STATE.json'):
        if path.is_symlink() or path.stat().st_size>67108864:continue
        add(path.parent,path.read_bytes())
    if not choices:raise ValueError('Add Input Output checkpoint mới nhất của phiên Kaggle cũ đã lưu thành công, cùng các Output cung cấp archive. Không tự quay về gói 5 user ban đầu.')
    _,_,source,m=max(choices,key=lambda r:r[:2])
    codes={n:v for n,v in m['files'].items() if n.startswith('code/')}
    actual=hashlib.sha256(json.dumps(codes,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    if actual!=m.get('code_fingerprint') or actual not in allowed_codes:raise ValueError('Newest checkpoint has unknown/tampered code; no rollback to an older checkpoint')
    return source,m

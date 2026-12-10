"""Notebook-embedded stdlib bootstrap. Code is pinned, state is checksummed."""
import hashlib,json,stat,zipfile
from pathlib import Path

def bootstrap(inputs,entry,expected_lineage,expected_code):
    inputs=Path(inputs).resolve();entry=Path(entry).resolve();choices=[]
    files=list(inputs.rglob('local_direct_transfer.bin'))+list(inputs.rglob('direct-checkpoint-*.bin'))
    for p in files:
        if p.is_symlink():continue
        with zipfile.ZipFile(p) as z:
            if z.getinfo('DIRECT_STATE.json').file_size>67108864:raise ValueError('Oversized manifest')
            m=json.loads(z.read('DIRECT_STATE.json'))
        if m.get('format')=='music-direct-state/v1' and m.get('lineage')==expected_lineage:choices.append((m['created_at_utc'],p,m,False))
    for p in inputs.rglob('DIRECT_STATE.json'):
        if p.is_symlink() or p.stat().st_size>67108864:continue
        m=json.loads(p.read_text())
        if m.get('format')=='music-direct-state/v1' and m.get('lineage')==expected_lineage:choices.append((m['created_at_utc'],p.parent,m,True))
    if not choices:raise ValueError('Add Input private Dataset chứa local_direct_transfer.bin hoặc Output DIRECT mới nhất. Không dùng checkpoint dump v9/v10 cho notebook này.')
    _,source,m,expanded=max(choices,key=lambda v:v[0])
    codes={n:v for n,v in m['files'].items() if n.startswith('code/')}
    fingerprint=hashlib.sha256(json.dumps(codes,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    if fingerprint!=expected_code or fingerprint!=m['code_fingerprint']:raise ValueError('Checkpoint code khác phiên bản notebook. Không rollback về bản cũ.')
    entry.mkdir(parents=True,exist_ok=True)
    with zipfile.ZipFile(source) if not expanded else _Directory(source) as z:
        for name,info in codes.items():
            target=(entry/name[5:]).resolve()
            if not target.is_relative_to(entry) or '\\' in name:raise ValueError('Unsafe code path')
            body=z.read(name)
            if len(body)!=info['bytes'] or hashlib.sha256(body).hexdigest()!=info['sha256']:raise ValueError('Code checksum mismatch: '+name)
            target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(body)
    return source,m

class _Directory:
    def __init__(self,root):self.root=Path(root).resolve()
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def read(self,name):
        path=(self.root/name).resolve()
        if not path.is_relative_to(self.root) or path.is_symlink():raise ValueError('Unsafe expanded code')
        return path.read_bytes()

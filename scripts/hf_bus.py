"""Hugging Face Dataset branch transfer helper for parallel Colab notebooks (zero git lock conflicts via per-shard branches)."""
import json
import os
from pathlib import Path
import subprocess
import time

CFG_PATH = Path("/content/.hf_cfg.json")


def load_cfg() -> dict:
    return json.loads(CFG_PATH.read_text(encoding="utf-8"))


def upload_files(file_pairs: list[tuple[str | Path, str]], revision: str, *, repo_id: str | None = None, commit_msg: str = "etl sync", retries: int = 6):
    """Upload one or more (local_path, path_in_repo) files in a single commit on `revision`."""
    os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
    from huggingface_hub import CommitOperationAdd, HfApi

    cfg = load_cfg()
    repo = repo_id or cfg["staging_repo"]
    api = HfApi(token=cfg["token"])
    ops = [CommitOperationAdd(path_in_repo=str(dst), path_or_fileobj=str(src)) for src, dst in file_pairs]
    for att in range(retries):
        try:
            t0 = time.time()
            api.create_commit(
                repo_id=repo,
                repo_type="dataset",
                revision=revision,
                operations=ops,
                commit_message=commit_msg,
            )
            tot_mb = sum(Path(src).stat().st_size for src, _ in file_pairs) / 1e6
            el = max(0.1, time.time() - t0)
            print(f"[HF-UP] {repo}@{revision} ({len(ops)} files, {tot_mb:.1f} MB) in {el:.1f}s ({tot_mb/el:.1f} MB/s)", flush=True)
            return
        except Exception as exc:
            if att + 1 == retries:
                raise
            wait = min(30, 3 * (att + 1))
            print(f"[HF-UP] retry {att+1}/{retries} {repo}@{revision}: {str(exc)[:140]} (sleep {wait}s)", flush=True)
            time.sleep(wait)


def download_file(path_in_repo: str, revision: str, dest: str | Path, *, repo_id: str | None = None, retries: int = 8) -> Path:
    """Download a file from Hugging Face Dataset using official hf_hub_download with HTTP/1.1 resumable curl fallback."""
    os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
    import shutil
    from huggingface_hub import hf_hub_download

    cfg = load_cfg()
    repo = repo_id or cfg["staging_repo"]
    dest_p = Path(dest)
    dest_p.parent.mkdir(parents=True, exist_ok=True)
    tmp_p = dest_p.with_name(dest_p.name + ".part")
    url = f"https://huggingface.co/datasets/{repo}/resolve/{revision}/{path_in_repo}"
    for att in range(retries):
        try:
            if att < 4:
                ldir = dest_p.parent / f"_hf_dl_{revision}_{dest_p.stem}"
                cached = hf_hub_download(
                    repo_id=repo,
                    repo_type="dataset",
                    revision=revision,
                    filename=path_in_repo,
                    token=cfg["token"],
                    local_dir=str(ldir),
                )
                cp = Path(cached)
                if cp.exists() and cp.stat().st_size > 0:
                    cp.replace(dest_p)
                    shutil.rmtree(ldir, ignore_errors=True)
                    return dest_p
                raise IOError("hf_hub_download returned empty file")
            else:
                r = subprocess.run(
                    ["curl", "--http1.1", "-fsSL", "-C", "-", "--retry", "3", "-H", f"Authorization: Bearer {cfg['token']}", "-o", str(tmp_p), url],
                    capture_output=True, text=True, timeout=600,
                )
                if r.returncode == 0 and tmp_p.exists() and tmp_p.stat().st_size > 0:
                    tmp_p.replace(dest_p)
                    return dest_p
                raise IOError(f"curl http1.1 rc={r.returncode}: {r.stderr[:120]}")
        except Exception as exc:
            if att + 1 == retries:
                raise
            wait = min(20, 2 * (att + 1))
            print(f"[HF-DL] retry {att+1}/{retries} {revision}/{path_in_repo}: {type(exc).__name__} (sleep {wait}s)", flush=True)
            time.sleep(wait)
    return dest_p

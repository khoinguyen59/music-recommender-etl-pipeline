"""Global merge, 100% strict acceptance verification, and clean data-only ZIP publisher.

Pulls all worker shard tarballs from Hugging Face staging branches, independently verifies every
user-*.quality.bin archive (SHA256, inventory, lineage, policy), merges all qualified users, checks:
  - 0 duplicate users / listenbrainz_numeric_id
  - 100% FK joinability (listens/feedback/interactions -> recordings -> artists)
  - 100% field completeness on listens, feedback, recordings, and every credited artist by type
  - >= 1 verified love per user, > 60d full-history span, > 1,000 clean listens, >= 20 clean recs
  - Exact manifest.json SHA256 + row counts + byte sizes
  - Clean data-only deliverable ZIP (no logs or debug artifacts)
"""
import argparse
from collections import Counter
import concurrent.futures
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import time
import zipfile

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "runtime"))
sys.path.insert(0, str(REPO_ROOT / "scripts"))
sys.path.insert(0, "/content/fd/runtime")
sys.path.insert(0, "/content/fd")
from lb_etl import quality_spec as spec
from quality_rules import RULES, assess_user

LINEAGE = "rich-direct-07556c2cbbb84342ab7c90fa0ddcdf62"
FINAL_TABLES = ("users", "listens", "feedback", "interactions", "recordings", "artists")
AUDIT_TABLES = ("listen-audit", "feedback-audit", "metadata-audit")
ALL_TABLES = FINAL_TABLES + AUDIT_TABLES


def drive_download(file_id: str, dest: Path, retries: int = 6):
    url = f"https://drive.usercontent.google.com/download?id={file_id}&export=download&confirm=t"
    for att in range(retries):
        try:
            r = subprocess.run(["curl", "-fsSL", "--retry", "3", "-o", str(dest), url],
                               capture_output=True, text=True, timeout=600)
            if r.returncode == 0 and dest.exists() and dest.stat().st_size > 100:
                hdr = dest.open("rb").read(64)
                if not hdr.lstrip().startswith(b"<"):
                    return dest
                raise IOError(f"HTML response from Drive fid={file_id}")
            raise IOError(f"curl rc={r.returncode}: {r.stderr[:120]}")
        except Exception as exc:
            if att + 1 == retries:
                raise
            print(f"[MERGE-DRIVE] retry {att+1} fid={file_id}: {exc}", flush=True)
            time.sleep(3 * (att + 1))


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_archive(path: Path):
    with zipfile.ZipFile(path) as z:
        owner = json.loads(z.read("QUALITY_USER.json"))
        manifest = json.loads(z.read("dataset/manifest.json"))
        if owner["lineage"] != LINEAGE:
            raise ValueError(f"{path.name}: lineage mismatch")
        if owner["numeric_id"] != manifest["numeric_id"]:
            raise ValueError(f"{path.name}: numeric_id mismatch")
        if owner["derivation_policy"] != manifest["derivation_policy"]:
            raise ValueError(f"{path.name}: derivation_policy mismatch")
        required = {
            "QUALITY_USER.json", "raw/state.sqlite3", "raw/README.md", "raw/RETENTION.json",
            "dataset/README.md", "dataset/manifest.json",
        } | {f"dataset/{t}.jsonl" for t in ALL_TABLES}
        if set(z.namelist()) != required:
            raise ValueError(f"{path.name}: inventory mismatch")
        for name, entry in {**manifest["files"], "README.md": manifest["documentation"]}.items():
            h = hashlib.sha256()
            size = 0
            rows = 0
            with z.open("dataset/" + name) as f:
                for block in iter(lambda: f.read(1024 * 1024), b""):
                    h.update(block)
                    size += len(block)
                    rows += block.count(b"\n")
            if h.hexdigest() != entry["sha256"] or size != entry["bytes"] or ("rows" in entry and rows != entry["rows"]):
                raise ValueError(f"{path.name}: checksum/count mismatch on dataset/{name}")
        return owner, manifest


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--worker-fids", default="", help="JSON list of {worker_idx, file_id} (Drive mode)")
    ap.add_argument("--hf-shards", default="", help="Shard spec: count ('b3:26') or explicit index list ('b3:0,1,2,...,25'); separate multiple specs with ';'")
    ap.add_argument("--hf-shards-repo", default="", help="Optional HF repo holding shards (defaults to staging_repo)")
    ap.add_argument("--hf-publish-clean", action="store_true", help="Upload clean team zip + manifest to HF clean repo!")
    ap.add_argument("--skip-raw-tar", action="store_true", help="Skip building & uploading duplicate raw archives tarball (saves 50+ GB SSD & HF Private quota!)")
    ap.add_argument("--out-dir", default="/content/p2_final")
    ap.add_argument("--batch-tag", default="BATCH1")
    ap.add_argument("--extra-archives-dir", action="append", default=[])
    ap.add_argument("--max-users", type=int, default=0, help="0 = keep ALL verified users")
    args = ap.parse_args()

    t0 = time.time()
    out_root = Path(args.out_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    stage_arch = out_root / "_incoming_archives"
    dataset_dir = out_root / "dataset"
    for d in (stage_arch, dataset_dir):
        if d.exists():
            shutil.rmtree(d)
        d.mkdir(parents=True)

    # 1. Pull all worker shards from HF (or Google Drive Vault) in parallel!
    if args.hf_shards:
        import hf_bus
        tasks = []
        for spec_s in args.hf_shards.split(";"):
            for part in spec_s.split("|"):
                part = part.strip()
                if not part or ":" not in part:
                    continue
                tag, rest = part.split(":", 1)
                tag = tag.strip()
                rest = rest.strip()
                if "," in rest:
                    for idx_s in rest.split(","):
                        if idx_s.strip():
                            tasks.append((tag, int(idx_s.strip())))
                else:
                    for i in range(int(rest)):
                        tasks.append((tag, i))

        srepo = args.hf_shards_repo or None

        def pull_hf_shard(pair):
            tag, widx = pair
            tar_p = stage_arch / f"{tag}_shard_w{widx:02d}.tar"
            hf_bus.download_file(f"{tag}/shard_w{widx:02d}.tar", f"w{widx:02d}", tar_p, repo_id=srepo)
            cnt = 0
            with tarfile.open(tar_p, "r") as tf:
                for m in tf.getmembers():
                    if m.isfile() and m.name.endswith(".quality.bin"):
                        tf.extract(m, stage_arch)
                        cnt += 1
            tar_p.unlink(missing_ok=True)
            return f"{tag}/w{widx:02d}", cnt

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            for lbl, cnt in ex.map(pull_hf_shard, tasks):
                print(f"[MERGE] Pulled {lbl} from HF: {cnt} archives", flush=True)
    else:
        wfids = json.loads(Path(args.worker_fids).read_text(encoding="utf-8"))

        def pull_shard(wt):
            widx = wt["worker_idx"]
            tar_p = stage_arch / f"shard_w{widx:02d}.tar"
            drive_download(wt["file_id"], tar_p)
            cnt = 0
            with tarfile.open(tar_p, "r") as tf:
                for m in tf.getmembers():
                    if m.isfile() and m.name.endswith(".quality.bin"):
                        tf.extract(m, stage_arch)
                        cnt += 1
            tar_p.unlink(missing_ok=True)
            return widx, cnt

        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            for widx, cnt in ex.map(pull_shard, wfids):
                print(f"[MERGE] Pulled worker {widx:02d} from Drive: {cnt} archives", flush=True)

    # Include any extra archives dir (e.g. existing 17 users if requested)
    for d in args.extra_archives_dir:
        dp = Path(d)
        if dp.exists():
            for p in dp.glob("user-*.quality.bin"):
                dst = stage_arch / p.name
                if not dst.exists():
                    shutil.copy2(p, dst)

    # 2. Independently verify every archive in parallel
    arch_files = sorted(stage_arch.glob("user-*.quality.bin"))
    print(f"[MERGE] Verifying {len(arch_files)} archives independently...", flush=True)

    def ver_one(p):
        owner, manifest = verify_archive(p)
        return p, owner, manifest

    verified = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        for p, owner, manifest in ex.map(ver_one, arch_files):
            if manifest.get("qualified"):
                verified.append((p, owner, manifest))

    # Deduplicate by numeric_id, rank highest quality first (hate + clean_listens desc)
    by_uid = {}
    for p, owner, manifest in verified:
        uid = owner["numeric_id"]
        if uid not in by_uid:
            by_uid[uid] = (p, owner, manifest)

    items = list(by_uid.values())
    items.sort(key=lambda x: (
        -(1 if (x[2].get("rich_user_metrics") or {}).get("verified_hates", 0) > 0 else 0),
        -((x[2].get("rich_user_metrics") or {}).get("clean_listens", 0)),
        x[1]["numeric_id"],
    ))
    if args.max_users > 0:
        items = items[: args.max_users]
    items.sort(key=lambda x: x[1]["numeric_id"])
    print(f"[MERGE] Merging {len(items)} 100%-verified users into clean JSONL tables...", flush=True)

    users_seen = set()
    uids_seen = set()
    recordings_map = {}
    artists_map = {}
    contract = None
    row_counts = Counter()
    hate_users = 0
    gt10k_users = 0
    listen_hist = Counter()
    readme_bytes = None

    writers = {t: (dataset_dir / f"{t}.jsonl").open("w", encoding="utf-8", newline="\n") for t in ALL_TABLES}
    try:
        for idx, (path, owner, manifest) in enumerate(items):
            contract = contract or manifest["derivation_policy"]
            with zipfile.ZipFile(path) as z:
                if readme_bytes is None:
                    readme_bytes = z.read("dataset/README.md")
                urows = [json.loads(l) for l in z.read("dataset/users.jsonl").decode("utf-8").splitlines() if l.strip()]
                assert len(urows) == 1
                u = urows[0]
                uname = u["user_id"]
                uid = u["listenbrainz_numeric_id"]
                assert uname not in users_seen and uid not in uids_seen, f"Duplicate user {uname}/{uid}"
                users_seen.add(uname)
                uids_seen.add(uid)

                m = u["rich_user_metrics"]
                assert assess_user(m)["eligible"], f"User {uname} failed assess_user"
                if m["verified_hates"] > 0:
                    hate_users += 1
                if m["clean_listens"] > 10000:
                    gt10k_users += 1
                for th in (10000, 9000, 8000, 7000, 6000, 5000, 4000, 3000, 2000, 1000):
                    if m["clean_listens"] > th:
                        listen_hist[f">{th}"] += 1

                writers["users"].write(json.dumps(u, ensure_ascii=False) + "\n")
                row_counts["users"] += 1

                # Load per-user recordings & artists into global dedup maps & verify 100% fields!
                local_recs = set()
                for ln in z.read("dataset/recordings.jsonl").decode("utf-8").splitlines():
                    if not ln.strip():
                        continue
                    r = json.loads(ln)
                    mid = r["recording_mbid"]
                    assert not spec.recording_missing(r), f"Incomplete recording {mid}"
                    local_recs.add(mid)
                    if mid not in recordings_map:
                        recordings_map[mid] = r

                local_arts = set()
                for ln in z.read("dataset/artists.jsonl").decode("utf-8").splitlines():
                    if not ln.strip():
                        continue
                    a = json.loads(ln)
                    aid = a["artist_mbid"]
                    assert not spec.artist_missing(a, contract), f"Incomplete artist {aid}"
                    local_arts.add(aid)
                    if aid not in artists_map:
                        artists_map[aid] = a

                for mid in local_recs:
                    for aid in recordings_map[mid]["artist_mbids"]:
                        assert aid in local_arts, f"FK error recording {mid} -> artist {aid}"

                # Stream listens, feedback, interactions, audits + verify FK!
                l_cnt = 0
                for ln in z.read("dataset/listens.jsonl").decode("utf-8").splitlines():
                    if not ln.strip():
                        continue
                    ev = json.loads(ln)
                    assert ev["user_id"] == uname and ev["recording_mbid"] in local_recs
                    writers["listens"].write(ln + "\n")
                    l_cnt += 1
                assert l_cnt == m["clean_listens"]
                row_counts["listens"] += l_cnt

                fb_loves = 0
                fb_hates = 0
                for ln in z.read("dataset/feedback.jsonl").decode("utf-8").splitlines():
                    if not ln.strip():
                        continue
                    fb = json.loads(ln)
                    assert fb["user_id"] == uname and fb["recording_mbid"] in local_recs
                    if fb["score"] == 1:
                        fb_loves += 1
                    elif fb["score"] == -1:
                        fb_hates += 1
                    writers["feedback"].write(ln + "\n")
                    row_counts["feedback"] += 1
                assert fb_loves == m["verified_loves"] and fb_hates == m["verified_hates"] and fb_loves >= 1

                for ln in z.read("dataset/interactions.jsonl").decode("utf-8").splitlines():
                    if not ln.strip():
                        continue
                    inter = json.loads(ln)
                    assert inter["user_id"] == uname and inter["recording_mbid"] in local_recs
                    assert inter["is_high_frequency"] == (inter["user_recording_listen_count"] > 500)
                    writers["interactions"].write(ln + "\n")
                    row_counts["interactions"] += 1

                for at in AUDIT_TABLES:
                    raw_a = z.read(f"dataset/{at}.jsonl").decode("utf-8")
                    if raw_a:
                        writers[at].write(raw_a)
                        row_counts[at] += raw_a.count("\n")

            if (idx + 1) % 200 == 0 or (idx + 1) == len(items):
                print(f"[MERGE] Verified & wrote {idx+1}/{len(items)} users ({row_counts['listens']:,} listens, {len(recordings_map):,} recs, {len(artists_map):,} arts)", flush=True)

        # Write deduplicated global recordings.jsonl & artists.jsonl
        for mid in sorted(recordings_map):
            writers["recordings"].write(json.dumps(recordings_map[mid], ensure_ascii=False) + "\n")
        row_counts["recordings"] = len(recordings_map)

        for aid in sorted(artists_map):
            writers["artists"].write(json.dumps(artists_map[aid], ensure_ascii=False) + "\n")
        row_counts["artists"] = len(artists_map)
    finally:
        for w in writers.values():
            w.close()

    if readme_bytes:
        (dataset_dir / "README.md").write_bytes(readme_bytes)

    # Build clean manifest.json with exact SHA256 + row counts + byte sizes
    files_meta = {}
    for t in ALL_TABLES:
        p = dataset_dir / f"{t}.jsonl"
        files_meta[f"{t}.jsonl"] = {
            "bytes": p.stat().st_size,
            "rows": row_counts[t],
            "sha256": sha256_file(p),
        }
    if (dataset_dir / "README.md").exists():
        rp = dataset_dir / "README.md"
        files_meta["README.md"] = {"bytes": rp.stat().st_size, "sha256": sha256_file(rp)}

    manifest_out = {
        "format": "listenbrainz-quality-dataset/v1",
        "lineage": LINEAGE,
        "verification_status": "ACCEPTANCE_VERIFICATION_100PCT_PASSED",
        "users_count": row_counts["users"],
        "users_with_verified_hate": hate_users,
        "users_clean_listens_gt_10k": gt10k_users,
        "clean_listens_threshold_counts": dict(listen_hist),
        "total_clean_listens": row_counts["listens"],
        "total_verified_feedback": row_counts["feedback"],
        "total_interactions": row_counts["interactions"],
        "unique_recordings": row_counts["recordings"],
        "unique_artists": row_counts["artists"],
        "derivation_policy": contract,
        "files": files_meta,
    }
    (dataset_dir / "manifest.json").write_text(json.dumps(manifest_out, indent=2, ensure_ascii=False), encoding="utf-8")

    # Pack CLEAN TEAM ZIP (DATA ONLY - ZERO benchmark/debug files!)
    n_users = row_counts["users"]
    if args.skip_raw_tar:
        # Free incoming .quality.bin archives BEFORE zipping to keep peak SSD low on 2,500+ user batches!
        shutil.rmtree(stage_arch, ignore_errors=True)
    clean_zip = out_root / f"DATA_{args.batch_tag}_{n_users}_USERS.zip"
    print(f"[MERGE] Packing clean team deliverable {clean_zip.name}...", flush=True)
    with zipfile.ZipFile(clean_zip, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=4, allowZip64=True) as zf:
        for fn in sorted(dataset_dir.iterdir()):
            zf.write(fn, arcname=fn.name)

    arch_tar_name = None
    arch_tar_gb = 0.0
    arch_tar = None
    if not args.skip_raw_tar:
        arch_tar = out_root / f"DATA_{args.batch_tag}_{n_users}_USERS_RAW_ARCHIVES.tar"
        with tarfile.open(arch_tar, "w") as tf:
            for p, _, _ in items:
                tf.add(p, arcname=f"archives/{p.name}")
        arch_tar_name = arch_tar.name
        arch_tar_gb = round(arch_tar.stat().st_size / 1e9, 2)
        shutil.rmtree(stage_arch, ignore_errors=True)

    final_summary = {
        "verification_status": "ACCEPTANCE_VERIFICATION_100PCT_PASSED",
        "users_count": n_users,
        "users_with_verified_hate": hate_users,
        "users_clean_listens_gt_10k": gt10k_users,
        "clean_listens_threshold_counts": dict(listen_hist),
        "total_clean_listens": row_counts["listens"],
        "total_verified_feedback": row_counts["feedback"],
        "total_interactions": row_counts["interactions"],
        "unique_recordings": row_counts["recordings"],
        "unique_artists": row_counts["artists"],
        "clean_zip_name": clean_zip.name,
        "clean_zip_mb": round(clean_zip.stat().st_size / 1e6, 2),
        "clean_zip_sha256": sha256_file(clean_zip),
        "raw_archives_tar_name": arch_tar_name,
        "raw_archives_tar_gb": arch_tar_gb,
        "wall_sec": round(time.time() - t0, 1),
    }
    sum_p = out_root / "final_merge_summary.json"
    sum_p.write_text(json.dumps(final_summary, indent=2, ensure_ascii=False), encoding="utf-8")
    if args.hf_publish_clean:
        import hf_bus
        cfg = hf_bus.load_cfg()
        clean_pairs = [
            (clean_zip, f"{args.batch_tag}/{clean_zip.name}"),
            (dataset_dir / "manifest.json", f"{args.batch_tag}/manifest.json"),
        ]
        if (dataset_dir / "README.md").exists():
            clean_pairs.append((dataset_dir / "README.md", f"{args.batch_tag}/README.md"))
        hf_bus.upload_files(
            clean_pairs,
            "main",
            repo_id=cfg["clean_repo"],
            commit_msg=f"Publish clean verified dataset {args.batch_tag} ({n_users} users)",
        )
        meta_pairs = [(sum_p, f"{args.batch_tag}/final_merge_summary.json")]
        if arch_tar is not None and arch_tar.exists():
            meta_pairs.insert(0, (arch_tar, f"{args.batch_tag}/{arch_tar.name}"))
        hf_bus.upload_files(
            meta_pairs,
            "meta",
            repo_id=args.hf_shards_repo or cfg.get("staging_repo_2") or cfg["staging_repo"],
            commit_msg=f"Record merge summary {args.batch_tag} ({n_users} users)",
        )
    print("=== P2_FINAL_MERGE_DONE === " + json.dumps(final_summary), flush=True)


if __name__ == "__main__":
    main()

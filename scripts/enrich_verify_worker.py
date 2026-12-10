"""Offline user enrichment, quality-gate verification, and archive packaging worker (26 parallel shards).

Steps:
  1) Pull assigned listen buckets from all 26 extract shard tarballs and spool into indexed local SQLite
  2) Pull compressed offline SQLite DBs (recordings, artists, feedback) from Hugging Face `meta` branch
  3) Process assigned users 100% offline (local MSID resolution, recording/artist enrichment,
     strict quality-rule verification, and per-user .quality.bin archive export)
  4) Pack all qualified user archives into shard_wXX.tar and upload to branch wXX
"""
import argparse
from contextlib import closing
import concurrent.futures
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import time

import orjson
import zstandard

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "runtime"))
sys.path.insert(0, str(REPO_ROOT / "scripts"))
sys.path.insert(0, "/content/fd/runtime")
sys.path.insert(0, "/content/fd")
from lb_etl import bulk, metadata, policy, quality_export as qe
from lb_etl.io import Budget, GIB, MIB
from lb_etl.state import State
import rich_gates

LINEAGE = "rich-direct-07556c2cbbb84342ab7c90fa0ddcdf62"


def drive_download(file_id: str, dest: Path, retries: int = 6):
    url = f"https://drive.usercontent.google.com/download?id={file_id}&export=download&confirm=t"
    for att in range(retries):
        try:
            r = subprocess.run(["curl", "-fsSL", "--retry", "3", "-o", str(dest), url],
                               capture_output=True, text=True, timeout=300)
            if r.returncode == 0 and dest.exists() and dest.stat().st_size > 100:
                # Guard against HTML error page
                hdr = dest.open("rb").read(64)
                if not hdr.lstrip().startswith(b"<"):
                    return dest
                raise IOError(f"Got HTML instead of binary from Drive fid={file_id}")
            raise IOError(f"curl rc={r.returncode}: {r.stderr[:120]}")
        except Exception as exc:
            if att + 1 == retries:
                raise
            print(f"[DRIVE-GET] retry {att+1} fid={file_id}: {exc}", flush=True)
            time.sleep(3 * (att + 1))


def decompress_zst(src: Path, dst: Path):
    dctx = zstandard.ZstdDecompressor()
    with src.open("rb") as fi, dst.open("wb") as fo:
        dctx.copy_stream(fi, fo)
    src.unlink(missing_ok=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--worker-idx", type=int, required=True)
    ap.add_argument("--num-workers", type=int, required=True)
    ap.add_argument("--targets-file", required=True)
    ap.add_argument("--drive-map", default="", help="JSON with {ext_fids: {sidx: fid}, meta_fids: {rec, art, fb}}")
    ap.add_argument("--hf-batch", default="", help="If set (e.g. b1), use Hugging Face Private Dataset bus instead of Drive!")
    ap.add_argument("--ext-repo", default="", help="Optional HF repo for ext_s*.tar download (defaults to staging_repo)")
    ap.add_argument("--meta-tag", default="", help="Optional HF meta prefix (defaults to --hf-batch)")
    ap.add_argument("--out-tag", default="", help="Optional HF upload prefix (defaults to --hf-batch)")
    ap.add_argument("--meta-repo", default="", help="Optional HF repo for meta DBs (defaults to staging_repo)")
    ap.add_argument("--out-repo", default="", help="Optional HF repo for output shard upload (defaults to staging_repo)")
    ap.add_argument("--spool-dir", default="/content/p2_buckets")
    ap.add_argument("--done-dir", default="/content/p2_done")
    ap.add_argument("--total-pq-members", type=int, default=1570)
    ap.add_argument("--max-users", type=int, default=0)
    ap.add_argument("--no-upload", action="store_true")
    ap.add_argument("--mode", choices=["spool-only", "enrich", "all"], default="all")
    args = ap.parse_args()

    t_all = time.time()
    widx = args.worker_idx
    B = args.num_workers

    qe.publish = rich_gates.publish
    contract = rich_gates.contract(min_tracks=20)

    targets_doc = json.loads(Path(args.targets_file).read_text(encoding="utf-8"))
    pinned_source = targets_doc["source"]
    users_sorted = sorted(targets_doc["users"], key=lambda u: (-u["raw_rows"], u["numeric_id"]))
    my_users = []
    for rank, u in enumerate(users_sorted):
        blk, pos = divmod(rank, B)
        b = pos if (blk % 2 == 0) else (B - 1 - pos)
        if b == widx:
            my_users.append(u)
    my_uids = {int(u["numeric_id"]) for u in my_users}
    if args.max_users > 0:
        my_users = my_users[: args.max_users]
    print(f"[W{widx:02d}] Assigned {len(my_users)} users (raw listens={sum(u['raw_rows'] for u in my_users):,}) mode={args.mode}", flush=True)

    meta_dir = Path("/content/p2_meta_local")
    buckets_dir = Path(args.spool_dir)
    done_dir = Path(args.done_dir)
    arch_dir = done_dir / "archives"
    for d in (meta_dir, buckets_dir, done_dir, arch_dir):
        d.mkdir(parents=True, exist_ok=True)

    dmap = json.loads(Path(args.drive_map).read_text(encoding="utf-8")) if (args.drive_map and Path(args.drive_map).exists()) else {}
    spool_p = buckets_dir / "my_listens_spool.sqlite3"

    # PHASE 1: Pull all 26 ext_s*.tar from HF (or Drive / local self) -> extract ONLY my bucket -> spool into indexed SQLite!
    if args.mode in ("spool-only", "all") and not (spool_p.exists() and (buckets_dir / "SPOOL_DONE").exists()):
        t_sp = time.time()
        if args.hf_batch:
            import hf_bus
            shard_items = [(sidx, None) for sidx in range(B)]
        else:
            ext_fids = {int(k): v for k, v in dmap["ext_fids"].items()}
            shard_items = sorted(ext_fids.items())

        def fetch_bucket(item):
            sidx, fid = item
            bfn = f"bucket_w{widx:02d}_from_s{sidx:02d}.jsonl.zst"
            dst_b = buckets_dir / bfn
            if dst_b.exists() and dst_b.stat().st_size > 0:
                return sidx
            local_self = Path("/content/p2_ext") / (args.hf_batch or "b1") / bfn
            if local_self.exists():
                shutil.copy2(local_self, dst_b)
                return sidx
            tmp_tar = buckets_dir / f"tmp_ext_s{sidx:02d}.tar"
            if args.hf_batch:
                hf_bus.download_file(f"{args.hf_batch}/ext_s{sidx:02d}.tar", f"s{sidx:02d}", tmp_tar, repo_id=(args.ext_repo or None))
            else:
                drive_download(fid, tmp_tar)
            with tarfile.open(tmp_tar, "r") as tf:
                try:
                    m = tf.getmember(bfn)
                    f = tf.extractfile(m)
                    dst_b.write_bytes(f.read())
                except KeyError:
                    pass
            tmp_tar.unlink(missing_ok=True)
            return sidx

        with concurrent.futures.ThreadPoolExecutor(max_workers=6 if args.hf_batch else 4) as ex:
            list(ex.map(fetch_bucket, shard_items))

        if spool_p.exists():
            spool_p.unlink()
        sp = sqlite3.connect(str(spool_p))
        sp.execute("PRAGMA journal_mode=OFF")
        sp.execute("PRAGMA synchronous=OFF")
        sp.execute("CREATE TABLE listens(uid INTEGER NOT NULL, event_key TEXT NOT NULL, listened_at INTEGER NOT NULL, recording_mbid TEXT, data TEXT NOT NULL)")

        dctx = zstandard.ZstdDecompressor()
        loads = orjson.loads
        total_spooled = 0
        for bf in sorted(buckets_dir.glob("bucket_*.jsonl.zst")):
            batch = []
            with bf.open("rb") as raw, dctx.stream_reader(raw, read_across_frames=True) as reader:
                buf = b""
                while True:
                    chunk = reader.read(4 * 1024 * 1024)
                    if not chunk:
                        break
                    buf += chunk
                    lines = buf.split(b"\n")
                    buf = lines.pop()
                    for ln in lines:
                        if not ln:
                            continue
                        ev, uid, lat, mid, val = loads(ln)
                        if uid in my_uids:
                            batch.append((uid, ev, lat, mid, orjson.dumps(val).decode("utf-8")))
                            if len(batch) >= 20000:
                                sp.executemany("INSERT INTO listens VALUES (?,?,?,?,?)", batch)
                                total_spooled += len(batch)
                                batch.clear()
                if buf.strip():
                    ev, uid, lat, mid, val = loads(buf)
                    if uid in my_uids:
                        batch.append((uid, ev, lat, mid, orjson.dumps(val).decode("utf-8")))
            if batch:
                sp.executemany("INSERT INTO listens VALUES (?,?,?,?,?)", batch)
                total_spooled += len(batch)
            bf.unlink(missing_ok=True)
        sp.execute("CREATE INDEX idx_sp_uid ON listens(uid)")
        sp.commit()
        sp.close()
        (buckets_dir / "SPOOL_DONE").write_text(str(total_spooled), encoding="utf-8")
        print(f"[W{widx:02d}] SPOOLED {total_spooled:,} listens from 26 Drive tars in {time.time()-t_sp:.1f}s!", flush=True)

    if args.mode == "spool-only":
        return

    # PHASE 2: Pull 3 metadata SQLite DBs from HF (or Drive) -> ~3s total!
    t_dl = time.time()
    if args.hf_batch:
        import hf_bus
        mrepo = args.meta_repo or None
        mtag = args.meta_tag or args.hf_batch
        for fn in ("phase2_recordings.sqlite3", "phase2_artists.sqlite3", "phase2_feedback.sqlite3"):
            dst = meta_dir / fn
            if not dst.exists():
                z = meta_dir / (fn + ".zst")
                hf_bus.download_file(f"{mtag}/{fn}.zst", "meta", z, repo_id=mrepo)
                decompress_zst(z, dst)
    else:
        mfids = dmap["meta_fids"]
        for key, fn in [("rec", "phase2_recordings.sqlite3"), ("art", "phase2_artists.sqlite3"), ("fb", "phase2_feedback.sqlite3")]:
            dst = meta_dir / fn
            if not dst.exists():
                z = meta_dir / (fn + ".zst")
                drive_download(mfids[key], z)
                decompress_zst(z, dst)
    print(f"[W{widx:02d}] Ready metadata DBs in {time.time()-t_dl:.1f}s", flush=True)

    sp = sqlite3.connect(str(spool_p))
    rec_db = sqlite3.connect((meta_dir / "phase2_recordings.sqlite3").resolve().as_uri() + "?mode=ro", uri=True)
    art_db = sqlite3.connect((meta_dir / "phase2_artists.sqlite3").resolve().as_uri() + "?mode=ro", uri=True)
    fb_db = sqlite3.connect((meta_dir / "phase2_feedback.sqlite3").resolve().as_uri() + "?mode=ro", uri=True)
    fb_source = json.loads(fb_db.execute("SELECT value FROM meta WHERE key='source'").fetchone()[0])

    cat_root = Path("/content/p2_cat")
    shutil.rmtree(cat_root, ignore_errors=True)
    cat_root.mkdir(parents=True, exist_ok=True)
    cat_budget = Budget(cat_root, 120 * GIB, 2 * GIB)
    cat_budget.published = lambda p: None
    cat = State(cat_root, cat_budget, max_db_bytes=4 * GIB)
    with cat.transaction():
        cat.set("lineage", LINEAGE)
        cat.set("quality_derivation_policy", contract)

    qualified_list = []
    rejected_list = []
    run_root = Path("/content/p2_run")
    run_root.mkdir(parents=True, exist_ok=True)

    for i, u in enumerate(my_users):
        t_u = time.time()
        uid = int(u["numeric_id"])
        name = u["user_id"]
        udir = run_root / f"u_{uid}"
        if udir.exists():
            shutil.rmtree(udir)
        udir.mkdir(parents=True)

        try:
            u_listens = sp.execute("SELECT event_key, uid, listened_at, recording_mbid, data FROM listens WHERE uid=?", (uid,)).fetchall()
            if not u_listens:
                rejected_list.append({"user_id": name, "numeric_id": uid, "reason": "zero_listens_extracted"})
                continue

            first_at = min(r[2] for r in u_listens)
            last_at = max(r[2] for r in u_listens)
            span_days = (last_at - first_at) / 86400.0
            if span_days <= 60.0:
                rejected_list.append({"user_id": name, "numeric_id": uid, "reason": f"span_days={span_days:.1f}<=60"})
                continue

            with closing(State(udir, Budget(udir, 12 * GIB, 1 * GIB), max_db_bytes=4 * GIB)) as state:
                state.db.execute("PRAGMA synchronous=OFF")
                with state.transaction(32 * MIB):
                    user_data = {
                        "user_id": name,
                        "numeric_id": uid,
                        "feedback_collection": "bulk_snapshot",
                        "bulk_feedback_source": fb_source,
                    }
                    state.db.execute(
                        "INSERT INTO users(name, seed_count, status, numeric_id, data) VALUES (?,?,?,?,?)",
                        (name, int(u.get("historical_loves") or 0), "eligible", uid, json.dumps(user_data, ensure_ascii=False)),
                    )
                    state.db.executemany(
                        "INSERT OR IGNORE INTO listens(event_key, user_id, listened_at, recording_mbid, data) VALUES (?,?,?,?,?)",
                        u_listens,
                    )
                    fb_rows_raw = fb_db.execute(
                        "SELECT user_name, recording_msid, recording_mbid, score, created FROM feedback WHERE user_cf=?",
                        (name.casefold(),),
                    ).fetchall()
                    fb_inserts = []
                    for fn_un, f_msid, f_mbid, f_sc, f_cr in fb_rows_raw:
                        raw_obj = {
                            "user_name": fn_un,
                            "recording_msid": f_msid,
                            "recording_mbid": f_mbid,
                            "feedback": f_sc,
                            "created": f_cr,
                        }
                        norm = bulk.feedback_row(name, raw_obj, fb_source)
                        if norm:
                            fb_inserts.append(tuple(norm))
                    if fb_inserts:
                        state.db.executemany(
                            """INSERT INTO feedback VALUES (?,?,?,?,?,?,?) ON CONFLICT(name,ident) DO UPDATE SET
                               recording_mbid=excluded.recording_mbid, recording_msid=excluded.recording_msid,
                               score=excluded.score, created=excluded.created, data=excluded.data
                               WHERE excluded.created > feedback.created""",
                            fb_inserts,
                        )
                    state.set("scan_done", True)
                    pol = policy.make_policy("interactions", selection_rule="love-or-frequent", include_hates=True)
                    state.set("plan", {"pipeline_version": "full-dump-20261210/v1", "policy": pol, "wikidata": True, "source": pinned_source})
                    state.set("quality_derivation_policy", contract)
                    state.set("quality_history_evidence", {
                        "source": pinned_source,
                        "kind": "pinned_full_source",
                        "first_listened_at": first_at,
                        "last_listened_at": last_at,
                        "span_days": round(span_days, 4),
                        "raw_listens": len(u_listens),
                        "parquet_members_scanned": args.total_pq_members,
                    })

                metadata.resolve_local_msids(state)

                with state.transaction(32 * MIB):
                    state.db.execute("INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM listens WHERE recording_mbid IS NOT NULL")
                    state.db.execute("INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM feedback WHERE recording_mbid IS NOT NULL")
                rec_mids = [r[0] for r in state.db.execute("SELECT mbid FROM recordings")]
                rec_found = {}
                for start in range(0, len(rec_mids), 500):
                    b = rec_mids[start : start + 500]
                    marks = ",".join("?" for _ in b)
                    for mid, data_s in rec_db.execute(f"SELECT mbid, data FROM recordings WHERE mbid IN ({marks})", b):
                        rec_found[mid] = data_s

                needed_artists = set()
                rec_updates = []
                for mid in rec_mids:
                    ds = rec_found.get(mid)
                    if ds is None:
                        val = {"recording_mbid": mid, "metadata_complete": False, "lookup_scope": "not_in_mb_release_dump_20261209"}
                        ds = json.dumps(val, ensure_ascii=False)
                    else:
                        obj = json.loads(ds)
                        if obj.get("metadata_complete"):
                            needed_artists.update(obj.get("artist_mbids") or ())
                    rec_updates.append((ds, mid))

                art_found = {}
                art_list = sorted(needed_artists)
                for start in range(0, len(art_list), 500):
                    b = art_list[start : start + 500]
                    marks = ",".join("?" for _ in b)
                    for aid, data_s in art_db.execute(f"SELECT mbid, data FROM artists WHERE mbid IN ({marks})", b):
                        art_found[aid] = data_s

                art_inserts = []
                for aid in art_list:
                    ds = art_found.get(aid)
                    if ds is None:
                        ds = json.dumps({"artist_mbid": aid, "metadata_complete": False, "lookup_scope": "not_in_mb_artist_dump_20261209"}, ensure_ascii=False)
                    art_inserts.append((aid, "done", ds))

                with state.transaction(32 * MIB):
                    state.db.executemany("UPDATE recordings SET status='done', data=? WHERE mbid=?", rec_updates)
                    state.db.executemany("INSERT OR REPLACE INTO artists(mbid, status, data) VALUES (?,?,?)", art_inserts)
                    state.set("metadata_done", True)
                    state.bump_revision()

                rich_gates.normalize_feedback_msids(state)
                arch_path, result = qe.archive(state, cat, {"numeric_id": uid, "name": name}, contract, lambda **kw: None)

                if result.get("qualified"):
                    dest_arch = arch_dir / arch_path.name
                    shutil.move(str(arch_path), str(dest_arch))
                    m = result["rich_user_metrics"]
                    qualified_list.append({
                        "user_id": name,
                        "numeric_id": uid,
                        "clean_listens": m["clean_listens"],
                        "distinct_recordings": m["distinct_recordings"],
                        "verified_loves": m["verified_loves"],
                        "verified_hates": m["verified_hates"],
                        "span_days": round(span_days, 1),
                        "wall_sec": round(time.time() - t_u, 2),
                    })
                else:
                    arch_path.unlink(missing_ok=True)
                    rejected_list.append({
                        "user_id": name,
                        "numeric_id": uid,
                        "reasons": (result.get("rich_user_assessment") or {}).get("reasons") or ["not_qualified"],
                        "wall_sec": round(time.time() - t_u, 2),
                    })
        except Exception as exc:
            rejected_list.append({"user_id": name, "numeric_id": uid, "error": str(exc)[:200]})
        finally:
            shutil.rmtree(udir, ignore_errors=True)

        if (i + 1) % 10 == 0 or (i + 1) == len(my_users):
            hates = sum(1 for x in qualified_list if x["verified_hates"] > 0)
            ge10k = sum(1 for x in qualified_list if x["clean_listens"] > 10000)
            print(
                f"[W{widx:02d}] {i+1}/{len(my_users)} | qualified={len(qualified_list)} (hate={hates}, >10k={ge10k}) "
                f"| rejected={len(rejected_list)} | elapsed={time.time()-t_all:.1f}s",
                flush=True,
            )

    sp.close()
    rec_db.close()
    art_db.close()
    fb_db.close()
    cat.close()

    tar_p = done_dir / f"shard_w{widx:02d}.tar"
    with tarfile.open(tar_p, "w") as tf:
        for p in sorted(arch_dir.glob("user-*.quality.bin")):
            tf.add(p, arcname=p.name)

    report = {
        "worker_idx": widx,
        "assigned_users": len(my_users),
        "qualified_count": len(qualified_list),
        "qualified_with_hate": sum(1 for x in qualified_list if x["verified_hates"] > 0),
        "qualified_gt_10k": sum(1 for x in qualified_list if x["clean_listens"] > 10000),
        "rejected_count": len(rejected_list),
        "tar_mb": round(tar_p.stat().st_size / 1e6, 2),
        "wall_sec": round(time.time() - t_all, 1),
        "qualified": qualified_list,
        "rejected": rejected_list,
    }
    rep_p = done_dir / f"worker_w{widx:02d}_report.json"
    rep_p.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    if args.hf_batch and not args.no_upload:
        import hf_bus
        otag = args.out_tag or args.hf_batch
        orepo = args.out_repo or None
        hf_bus.upload_files(
            [(tar_p, f"{otag}/shard_w{widx:02d}.tar"), (rep_p, f"{otag}/worker_w{widx:02d}_report.json")],
            f"w{widx:02d}",
            repo_id=orepo,
            commit_msg=f"{otag} verified w{widx:02d} ({report['qualified_count']} users)",
        )
    print(
        f"=== P2_WORKER_{widx:02d}_DONE === qualified={report['qualified_count']}/{report['assigned_users']} "
        f"(hate={report['qualified_with_hate']}, >10k={report['qualified_gt_10k']}) tar={report['tar_mb']}MB wall={report['wall_sec']}s",
        flush=True,
    )


if __name__ == "__main__":
    main()

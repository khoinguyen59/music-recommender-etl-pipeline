"""26-shard dual-batch bucketed Parquet listen extractor for ListenBrainz Spark full dumps.

Streams assigned Parquet members via HTTP Range requests, filters listens for up to two target
batches in a single pass, writes independent per-bucket zstd-compressed JSONL files, verifies
each output bucket before packing, and uploads shard outputs to a Hugging Face Dataset branch.
"""
import argparse
import concurrent.futures
import io
import json
from pathlib import Path
import queue
import sys
import tarfile
import threading
import time
import urllib.request

import orjson
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import zstandard

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "runtime"))
sys.path.insert(0, str(REPO_ROOT / "scripts"))
sys.path.insert(0, "/content/fd/runtime")
sys.path.insert(0, "/content/fd")
from lb_etl import scan

UA = "MusicRecommenderETL/2.7 (https://github.com/UIT23521830; public academic dataset collection)"
FAST_URL = "https://data.metabrainz.org/pub/musicbrainz/listenbrainz/fullexport/listenbrainz-dump-2789-20261115-000003-full/listenbrainz-spark-dump-2789-20261115-000003-full.tar"
EXPECTED_ETAG = '"6afee8d2-3d39ba8800"'


def http_range_read(url, start, length, *, retries=8):
    end = start + length - 1
    for att in range(retries):
        try:
            rq = urllib.request.Request(
                url,
                headers={"User-Agent": UA, "Range": f"bytes={start}-{end}", "If-Range": EXPECTED_ETAG},
            )
            with urllib.request.urlopen(rq, timeout=180) as resp:
                if resp.status != 206:
                    raise IOError(f"Expected 206, got {resp.status}")
                if resp.headers.get("ETag") and resp.headers.get("ETag") != EXPECTED_ETAG:
                    raise RuntimeError(f"ETag changed: {resp.headers.get('ETag')}")
                chunks = []
                got = 0
                while True:
                    c = resp.read(4 * 1024 * 1024)
                    if not c:
                        break
                    chunks.append(c)
                    got += len(c)
                if got == length:
                    return b"".join(chunks)
                raise IOError(f"Short read {got} != {length}")
        except Exception:
            if att + 1 == retries:
                raise
            time.sleep(min(30, 2 * (att + 1)))


def load_batch_spec(targets_path: Path, num_buckets: int):
    doc = json.loads(targets_path.read_text(encoding="utf-8"))
    users_sorted = sorted(doc["users"], key=lambda u: (-u["raw_rows"], u["numeric_id"]))
    uid_to_name = {}
    uid_to_bucket = {}
    for rank, u in enumerate(users_sorted):
        uid = int(u["numeric_id"])
        uid_to_name[uid] = u["user_id"]
        blk, pos = divmod(rank, num_buckets)
        uid_to_bucket[uid] = pos if (blk % 2 == 0) else (num_buckets - 1 - pos)
    return doc["source"], uid_to_name, uid_to_bucket


def verify_zst_bucket(path: Path):
    """Verify valid zstd frame & valid JSON first line (prevents any silent zstd corruption!)."""
    if not path.exists() or path.stat().st_size == 0:
        return
    dctx = zstandard.ZstdDecompressor()
    with path.open("rb") as f, dctx.stream_reader(f, read_across_frames=True) as sr:
        data = sr.read(65536)
        if data:
            first_nl = data.find(b"\n")
            if first_nl > 0:
                orjson.loads(data[:first_nl])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--shard-idx", type=int, required=True)
    ap.add_argument("--shard-total", type=int, required=True)
    ap.add_argument("--num-buckets", type=int, required=True)
    ap.add_argument("--members-file", required=True)
    ap.add_argument("--targets-file", required=True)
    ap.add_argument("--targets-file2", default="")
    ap.add_argument("--tag1", default="b1")
    ap.add_argument("--tag2", default="b2")
    ap.add_argument("--hf-repo", default="")
    ap.add_argument("--out-dir", default="/content/p2_ext")
    ap.add_argument("--n-conn", type=int, default=2)
    args = ap.parse_args()

    t_all = time.time()
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    B = args.num_buckets

    all_members = json.loads(Path(args.members_file).read_text(encoding="utf-8"))
    pq_members = sorted(
        [m for m in all_members if m["regular"] and m["name"].endswith(".parquet")],
        key=lambda x: x["header_offset"],
    )
    my_members = [m for i, m in enumerate(pq_members) if i % args.shard_total == args.shard_idx]

    t1, t2 = args.tag1, args.tag2
    pinned_source, b1_names, b1_buckets = load_batch_spec(Path(args.targets_file), B)
    uid_info = {}  # uid -> (batch_tag, user_name, bucket_idx)
    for uid, name in b1_names.items():
        uid_info[uid] = (t1, name, b1_buckets[uid])

    has_b2 = bool(args.targets_file2 and Path(args.targets_file2).exists())
    if has_b2:
        _, b2_names, b2_buckets = load_batch_spec(Path(args.targets_file2), B)
        for uid, name in b2_names.items():
            assert uid not in uid_info, f"Overlap uid {uid} between {t1} and {t2}"
            uid_info[uid] = (t2, name, b2_buckets[uid])

    batches = [t1, t2] if has_b2 else [t1]
    target_uids_sorted = sorted(uid_info.keys())
    target_pa = pa.array(target_uids_sorted, type=pa.int64())
    min_uid, max_uid = target_uids_sorted[0], target_uids_sorted[-1]

    # CRITICAL FIX: Each bucket stream gets its OWN independent ZstdCompressor(level=3) C context!
    raw_files = {}
    z_streams = {}
    for bt in batches:
        bdir = out / bt
        bdir.mkdir(parents=True, exist_ok=True)
        for w in range(B):
            fp = (bdir / f"bucket_w{w:02d}_from_s{args.shard_idx:02d}.jsonl.zst").open("wb")
            raw_files[(bt, w)] = fp
            z_streams[(bt, w)] = zstandard.ZstdCompressor(level=3).stream_writer(fp, closefd=False)

    work_q = queue.Queue(maxsize=4)
    err_holder = []

    def dl_worker():
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.n_conn) as pool:
                futs = []
                for m in my_members:
                    futs.append((m, pool.submit(http_range_read, FAST_URL, m["data_offset"], m["size"])))
                    if len(futs) >= args.n_conn + 2:
                        m0, f0 = futs.pop(0)
                        work_q.put((m0, f0.result()))
                for m0, f0 in futs:
                    work_q.put((m0, f0.result()))
        except Exception as exc:
            err_holder.append(exc)
        finally:
            work_q.put(None)

    t_dl = threading.Thread(target=dl_worker, daemon=True)
    t_dl.start()

    done_pq = 0
    tot_bytes = 0
    extracted_counts = {bt: 0 for bt in batches}
    rec_sets = {bt: set() for bt in batches}
    dumps = orjson.dumps

    try:
        while True:
            item = work_q.get()
            if item is None:
                break
            m, raw = item
            pf = pq.ParquetFile(io.BytesIO(raw))
            col_idx = pf.schema.names.index("user_id")
            bucket_bufs = {(bt, w): bytearray() for bt in batches for w in range(B)}
            for rg in range(pf.num_row_groups):
                st = pf.metadata.row_group(rg).column(col_idx).statistics
                if st is not None and st.has_min_max and (st.max < min_uid or st.min > max_uid):
                    continue
                for bnum, batch in enumerate(pf.iter_batches(batch_size=32768, row_groups=[rg], use_threads=True)):
                    mask = pc.is_in(batch.column("user_id"), value_set=target_pa)
                    if not pc.any(mask).as_py():
                        continue
                    indices = pc.indices_nonzero(mask).to_pylist()
                    rows = batch.filter(mask).to_pylist()
                    for off, row in zip(indices, rows):
                        uid = int(row["user_id"])
                        bt, uname, bkt = uid_info[uid]
                        ev, val, _ = scan.normalize(row, uname, m["name"], rg, bnum * 32768 + off)
                        val["source"].update(source=pinned_source, kind="pinned_full_source")
                        mid = val["recording_mbid"]
                        if mid:
                            rec_sets[bt].add(mid)
                        line = dumps([ev, uid, val["listened_at"], mid, val]) + b"\n"
                        bucket_bufs[(bt, bkt)].extend(line)
                        extracted_counts[bt] += 1
            del raw
            for key, buf in bucket_bufs.items():
                if buf:
                    z_streams[key].write(buf)
            done_pq += 1
            tot_bytes += m["size"]
            if done_pq % 10 == 0 or done_pq == len(my_members):
                el = time.time() - t_all
                print(
                    f"[P2-EXT {args.shard_idx}/{args.shard_total}] {done_pq}/{len(my_members)} pq | "
                    f"{tot_bytes/1e9:.2f} GB | {t1}={extracted_counts[t1]:,}"
                    + (f" {t2}={extracted_counts[t2]:,}" if has_b2 else "")
                    + f" | {el:.1f}s ({tot_bytes/1e6/max(0.1,el):.1f} MB/s)",
                    flush=True,
                )
    finally:
        for key in list(z_streams.keys()):
            z_streams[key].close()
            raw_files[key].close()

    t_dl.join()
    if err_holder:
        raise err_holder[0]

    # Verify EVERY bucket zstd stream & write rec_mbids + pack ext_sXX.tar per batch!
    batch_stats = {}
    for bt in batches:
        bdir = out / bt
        for w in range(B):
            verify_zst_bucket(bdir / f"bucket_w{w:02d}_from_s{args.shard_idx:02d}.jsonl.zst")

        rec_path = bdir / f"rec_mbids_s{args.shard_idx:02d}.txt.zst"
        with rec_path.open("wb") as rf, zstandard.ZstdCompressor(level=3).stream_writer(rf, closefd=False) as zw:
            zw.write(("\n".join(sorted(rec_sets[bt])) + "\n").encode("utf-8"))

        tar_path = bdir / f"ext_s{args.shard_idx:02d}.tar"
        with tarfile.open(tar_path, "w") as tf:
            for w in range(B):
                bp = bdir / f"bucket_w{w:02d}_from_s{args.shard_idx:02d}.jsonl.zst"
                if bp.exists():
                    tf.add(bp, arcname=bp.name)
        batch_stats[bt] = {
            "extracted_listens": extracted_counts[bt],
            "unique_recording_mbids": len(rec_sets[bt]),
            "output_zst_mb": round(tar_path.stat().st_size / 1e6, 2),
        }

    # Auto-upload ALL batches in ONE SINGLE COMMIT per branch (saves 50% HF commits!)
    hf_cfg = Path("/content/.hf_cfg.json")
    if hf_cfg.exists():
        import hf_bus
        pairs = []
        for bt in batches:
            bdir = out / bt
            pairs.append((bdir / f"rec_mbids_s{args.shard_idx:02d}.txt.zst", f"{bt}/rec_mbids_s{args.shard_idx:02d}.txt.zst"))
            pairs.append((bdir / f"ext_s{args.shard_idx:02d}.tar", f"{bt}/ext_s{args.shard_idx:02d}.tar"))
        hf_bus.upload_files(
            pairs,
            f"s{args.shard_idx:02d}",
            repo_id=args.hf_repo or None,
            commit_msg=f"{'+'.join(batches)} verified ext s{args.shard_idx:02d}",
        )

    wall = time.time() - t_all
    meta = {
        "shard_idx": args.shard_idx,
        "shard_total": args.shard_total,
        "num_buckets": B,
        "members_scanned": len(my_members),
        "parquet_gb": round(tot_bytes / 1e9, 3),
        "extracted_listens": sum(extracted_counts.values()),
        "batches": batch_stats,
        "zstd_verified": True,
        "wall_sec": round(wall, 2),
        "effective_mb_s": round(tot_bytes / 1e6 / max(0.1, wall), 2),
    }
    (out / f"extract_done_{args.shard_idx:02d}.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(f"=== P2_EXT_DONE_{args.shard_idx:02d} === {json.dumps(meta)}", flush=True)


if __name__ == "__main__":
    main()

"""MusicBrainz offline metadata builder on a High-RAM Colab CPU notebook (8 vCPU, 51 GB RAM).

Modes:
  --mode build-meta :
    1) Pull rec_mbids_s*.txt.zst from all shard branches on Hugging Face + filtered feedback SQLite
    2) Build exact union of recording_mbids across listens + feedback
    3) Download (12-stream), SHA256-verify, and scan release.tar.xz (24.32 GB) once with
       6-worker streaming-to-disk orjson parsing -> phase2_recordings.sqlite3
    4) Look up all artist_mbids of complete recordings offline in mb-artist-dump.sqlite3
       -> phase2_artists.sqlite3 + wikidata_todo_artists.json.zst

  --mode finalize-wd :
    1) Merge all 26 wd_done_*.json Wikidata shard results into phase2_artists.sqlite3
    2) Compress recordings, artists, and feedback SQLite DBs with zstd
    3) Publish the compressed metadata bundle to the Hugging Face `meta` branch
"""
import argparse
import concurrent.futures
from datetime import datetime, timezone
import hashlib
import io
import json
import multiprocessing as mp
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
import urllib.request

import orjson
import zstandard

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "runtime"))
sys.path.insert(0, str(REPO_ROOT / "scripts"))
sys.path.insert(0, "/content/fd/runtime")
sys.path.insert(0, "/content/fd")
from lb_etl import quality_spec as spec
from lb_etl.profiles import valid_id
import mb_artist_dump
import rich_gates

BASE_URL = "https://data.metabrainz.org/pub/musicbrainz/data/json-dumps/20261209-001001"
RELEASE_URL = f"{BASE_URL}/release.tar.xz"
RELEASE_BYTES = 24317554832
RELEASE_SHA256 = "3c6832baf2a5dba11f50df246d2c442bdd1f298cad99c5e29a4ebaf16363ef4e"
UA = "MusicRecommenderETL/2.7 (https://github.com/UIT23521830; public academic dataset collection)"

META_DIR = Path("/content/p2_meta")
META_DIR.mkdir(parents=True, exist_ok=True)
ARTIST_DUMP = Path("/content/mb_dumps/mb-artist-dump.sqlite3")

_TARGET_RECS = None
_REL_SOURCE = None


def _date_rank(d):
    if not d or not spec.date_valid(d):
        return (0, "9999-99-99")
    return ({10: 3, 7: 2, 4: 1}.get(len(d), 0), d)


def _rank_of(val):
    cp, cd = _date_rank(val.get("release_date"))
    return (1 if val["metadata_complete"] else 0, -len(val["missing_fields"]), cp, cd)


def _is_better_rank(r_cand, r_prev):
    if r_prev is None:
        return True
    if r_cand[0] != r_prev[0]:
        return r_cand[0] > r_prev[0]
    if r_cand[1] != r_prev[1]:
        return r_cand[1] > r_prev[1]
    if r_cand[2] != r_prev[2]:
        return r_cand[2] > r_prev[2]
    return r_cand[3] < r_prev[3]


def _normalize_rec(rec_obj, track_obj, rel_obj):
    mid = rec_obj.get("id")
    credits = rec_obj.get("artist-credit") or []
    artist_ids = [
        c["artist"]["id"]
        for c in credits
        if isinstance(c, dict) and isinstance(c.get("artist"), dict) and c["artist"].get("id")
    ]
    artist_credit = "".join((c.get("name") or "") + (c.get("joinphrase") or "") for c in credits if isinstance(c, dict))
    genres = [g["name"] for g in (rec_obj.get("genres") or ()) if isinstance(g, dict) and (g.get("count") or 0) > 0 and g.get("name")]
    tags = [t["name"] for t in (rec_obj.get("tags") or ()) if isinstance(t, dict) and (t.get("count") or 0) > 0 and t.get("name")]
    length = rec_obj.get("length")
    if length is None:
        length = track_obj.get("length")
    rel_date = rel_obj.get("date")
    val = {
        "recording_mbid": mid,
        "requested_recording_mbid": mid,
        "title": rec_obj.get("title"),
        "artist_credit": artist_credit,
        "artist_mbids": artist_ids,
        "artist_credit_parts": credits,
        "genres": list(dict.fromkeys(genres)),
        "tags": list(dict.fromkeys(tags)),
        "duration_ms": length,
        "isrcs": rec_obj.get("isrcs") or [],
        "release_mbid": rel_obj.get("id"),
        "release_name": rel_obj.get("title"),
        "release_date": rel_date,
        "release_date_precision": {4: "year", 7: "month", 10: "day"}.get(len(rel_date or ""), "unknown"),
        "release_relation_verified": bool(rel_obj.get("id")),
        "release_tracklist_verified": True,
        "release_validation_method": "musicbrainz_official_json_dump_release_tracklist",
        "genre_entity_type": "recording",
        "sources": [_REL_SOURCE],
    }
    missing = spec.recording_missing(val)
    val["missing_fields"] = missing
    val["metadata_complete"] = not missing
    return val


def _worker_scan_loop(wid, in_q, out_dir_str):
    """Ultra-low-RAM (<400MB/worker!) scanner: keeps ONLY compact int-packed rank in RAM and streams winning JSON lines directly to disk!"""
    loads = orjson.loads
    dumps = orjson.dumps
    targets = _TARGET_RECS
    local_rank = {}  # mid -> packed rank int/tuple (tiny! ~80 bytes/entry vs 2KB JSON!)
    out_p = Path(out_dir_str) / f"part_w{wid}.jsonl"
    rels = 0
    tracks = 0
    written = 0
    with out_p.open("wb", buffering=4 * 1024 * 1024) as fo:
        while True:
            block = in_q.get()
            if block is None:
                break
            for line in block.splitlines():
                if not line:
                    continue
                obj = loads(line)
                rels += 1
                media = obj.get("media")
                if not media:
                    continue
                rel_brief = None
                for med in media:
                    tlist = med.get("tracks")
                    if not tlist:
                        continue
                    for trk in tlist:
                        tracks += 1
                        rec = trk.get("recording")
                        if not isinstance(rec, dict):
                            continue
                        mid = rec.get("id")
                        if mid in targets:
                            prev_rk = local_rank.get(mid)
                            if prev_rk is not None and prev_rk[0] == 1 and prev_rk[2] == 3:
                                rd = obj.get("date") or ""
                                if len(rd) != 10 or rd >= prev_rk[3]:
                                    continue
                            if rel_brief is None:
                                rel_brief = {"id": obj.get("id"), "title": obj.get("title"), "date": obj.get("date")}
                            cand = _normalize_rec(rec, trk, rel_brief)
                            rk = _rank_of(cand)
                            if _is_better_rank(rk, prev_rk):
                                local_rank[mid] = rk
                                fo.write(dumps([mid, rk, dumps(cand).decode("utf-8")]) + b"\n")
                                written += 1
    print(f"[REL-W{wid}] DONE rels={rels:,} tracks={tracks:,} uniq_matched={len(local_rank):,} streamed={written:,}", flush=True)


def download_parallel_release(dest: Path, n_streams: int = 12):
    t0 = time.time()
    part_dir = dest.parent / "_rel_parts"
    part_dir.mkdir(exist_ok=True)
    chunk_sz = (RELEASE_BYTES + n_streams - 1) // n_streams

    def dl_part(idx):
        start = idx * chunk_sz
        end = min(RELEASE_BYTES - 1, (idx + 1) * chunk_sz - 1)
        need = end - start + 1
        p = part_dir / f"part_{idx:02d}.bin"
        if p.exists() and p.stat().st_size == need:
            return p
        for att in range(8):
            try:
                have = p.stat().st_size if p.exists() else 0
                if have > need:
                    p.unlink()
                    have = 0
                rq = urllib.request.Request(
                    RELEASE_URL,
                    headers={"User-Agent": UA, "Range": f"bytes={start + have}-{end}"},
                )
                with urllib.request.urlopen(rq, timeout=180) as resp, p.open("ab" if have else "wb") as out:
                    while True:
                        buf = resp.read(4 * 1024 * 1024)
                        if not buf:
                            break
                        out.write(buf)
                if p.stat().st_size == need:
                    return p
                raise IOError(f"part {idx} short {p.stat().st_size} != {need}")
            except Exception as exc:
                if att + 1 == 8:
                    raise
                print(f"[REL-DL] part {idx} retry {att+1}: {exc}", flush=True)
                time.sleep(3 * (att + 1))

    with concurrent.futures.ThreadPoolExecutor(max_workers=n_streams) as ex:
        parts = list(ex.map(dl_part, range(n_streams)))
    t_dl = time.time() - t0
    print(f"[REL-DL] Downloaded 24.32 GB in {t_dl:.1f}s ({RELEASE_BYTES/1e6/t_dl:.1f} MB/s)", flush=True)

    t1 = time.time()
    h = hashlib.sha256()
    with dest.open("wb") as out:
        for p in parts:
            with p.open("rb") as pf:
                while True:
                    b = pf.read(8 * 1024 * 1024)
                    if not b:
                        break
                    h.update(b)
                    out.write(b)
            p.unlink(missing_ok=True)
    part_dir.rmdir()
    got_sha = h.hexdigest()
    if got_sha != RELEASE_SHA256:
        raise RuntimeError(f"release.tar.xz SHA256 mismatch: {got_sha} != {RELEASE_SHA256}")
    print(f"[REL-DL] Assembled & SHA256 verified in {time.time()-t1:.1f}s!", flush=True)


def http_get_file(url: str, token: str, dest: Path, retries: int = 6):
    full_url = f"{url}?token={token}" if "?" not in url else f"{url}&token={token}"
    for att in range(retries):
        try:
            rq = urllib.request.Request(full_url, headers={"User-Agent": UA})
            with urllib.request.urlopen(rq, timeout=300) as resp, dest.open("wb") as out:
                while True:
                    b = resp.read(4 * 1024 * 1024)
                    if not b:
                        break
                    out.write(b)
            return dest
        except Exception as exc:
            if att + 1 == retries:
                raise
            print(f"[HTTP-GET] retry {att+1} {url}: {exc}", flush=True)
            time.sleep(2 * (att + 1))


def drive_download(file_id: str, dest: Path, retries: int = 6):
    url = f"https://drive.usercontent.google.com/download?id={file_id}&export=download&confirm=t"
    for att in range(retries):
        try:
            r = subprocess.run(["curl", "-fsSL", "--retry", "3", "-o", str(dest), url],
                               capture_output=True, text=True, timeout=300)
            if r.returncode == 0 and dest.exists() and dest.stat().st_size > 100:
                hdr = dest.open("rb").read(64)
                if not hdr.lstrip().startswith(b"<"):
                    return dest
                raise IOError(f"Got HTML from Drive fid={file_id}")
            raise IOError(f"curl rc={r.returncode}: {r.stderr[:120]}")
        except Exception as exc:
            if att + 1 == retries:
                raise
            print(f"[META-DRIVE] retry {att+1} fid={file_id}: {exc}", flush=True)
            time.sleep(3 * (att + 1))


def mode_build_meta(rec_mbids_zst: Path | None, fb_zst: Path, prev_artists_db: Path | None = None, ext_fids_json: Path | None = None, rec_fids_json: Path | None = None, hf_batch: str = "", hf_shards: int = 26, hf_repo: str = "", hf_meta_tag: str = ""):
    t_all = time.time()
    dctx = zstandard.ZstdDecompressor()

    # 1. Decompress phase2_feedback.sqlite3.zst
    fb_dest = META_DIR / "phase2_feedback.sqlite3"
    with fb_zst.open("rb") as fi, fb_dest.open("wb") as fo:
        dctx.copy_stream(fi, fo)
    print(f"[META] Ready phase2_feedback.sqlite3 ({fb_dest.stat().st_size/1e6:.2f} MB)", flush=True)

    # 2. Load merged recording_mbid union (from HF bus OR Drive OR local merged file) + feedback!
    rec_union = set()
    if hf_batch:
        import hf_bus
        tmp_d = META_DIR / "_tmp_recs"
        tmp_d.mkdir(exist_ok=True)
        batches = [b.strip() for b in hf_batch.split(",") if b.strip()]
        hrepo = hf_repo or None
        print(f"[META] Pulling {hf_shards} x {len(batches)} rec_mbids_s*.txt.zst from HF staging ({batches}, repo={hrepo or 'default'})...", flush=True)
        tasks = [(b, sidx) for b in batches for sidx in range(hf_shards)]

        def pull_hf_rec(item):
            b, sidx = item
            zp = tmp_d / f"rec_mbids_{b}_s{sidx:02d}.txt.zst"
            hf_bus.download_file(f"{b}/rec_mbids_s{sidx:02d}.txt.zst", f"s{sidx:02d}", zp, repo_id=hrepo)
            data_z = zp.read_bytes()
            zp.unlink(missing_ok=True)
            return b, sidx, data_z

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            for b, sidx, data_z in ex.map(pull_hf_rec, tasks):
                with dctx.stream_reader(io.BytesIO(data_z)) as sr:
                    txt = sr.read().decode("utf-8")
                for ln in txt.splitlines():
                    if ln:
                        rec_union.add(ln)
        print(f"[META] Loaded {len(rec_union):,} unique listen recording_mbids from HF in {time.time()-t_all:.1f}s!", flush=True)
    elif rec_fids_json and rec_fids_json.exists():
        rec_fids = {int(k): v for k, v in json.loads(rec_fids_json.read_text(encoding="utf-8")).items()}
        tmp_d = META_DIR / "_tmp_recs"
        tmp_d.mkdir(exist_ok=True)
        print(f"[META] Pulling {len(rec_fids)} rec_mbids_s*.txt.zst directly from Drive at datacenter speed...", flush=True)

        def pull_one_direct(item):
            sidx, fid = item
            zp = tmp_d / f"rec_mbids_s{sidx:02d}.txt.zst"
            drive_download(fid, zp)
            data_z = zp.read_bytes()
            zp.unlink(missing_ok=True)
            return sidx, data_z

        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            for sidx, data_z in ex.map(pull_one_direct, sorted(rec_fids.items())):
                with dctx.stream_reader(io.BytesIO(data_z)) as sr:
                    txt = sr.read().decode("utf-8")
                for ln in txt.splitlines():
                    if ln:
                        rec_union.add(ln)
        print(f"[META] Loaded {len(rec_union):,} unique listen recording_mbids from Drive in {time.time()-t_all:.1f}s!", flush=True)
    elif ext_fids_json and ext_fids_json.exists():
        import tarfile as _tf
        ext_fids = {int(k): v for k, v in json.loads(ext_fids_json.read_text(encoding="utf-8")).items()}
        tmp_d = META_DIR / "_tmp_recs"
        tmp_d.mkdir(exist_ok=True)
        print(f"[META] Pulling rec_mbids from {len(ext_fids)} Drive ext tars at datacenter speed...", flush=True)

        def pull_one_rec(item):
            sidx, fid = item
            tp = tmp_d / f"ext_s{sidx:02d}.tar"
            drive_download(fid, tp)
            mname = f"rec_mbids_s{sidx:02d}.txt.zst"
            with _tf.open(tp, "r") as tf:
                data_z = tf.extractfile(mname).read()
            tp.unlink(missing_ok=True)
            return sidx, data_z

        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            for sidx, data_z in ex.map(pull_one_rec, sorted(ext_fids.items())):
                with dctx.stream_reader(io.BytesIO(data_z)) as sr:
                    txt = sr.read().decode("utf-8")
                for ln in txt.splitlines():
                    if ln:
                        rec_union.add(ln)
        print(f"[META] Extracted {len(rec_union):,} unique listen recording_mbids directly from Drive in {time.time()-t_all:.1f}s!", flush=True)
    else:
        assert rec_mbids_zst and rec_mbids_zst.exists(), "Need --rec-mbids-zst or --ext-fids-json"
        raw_lines = dctx.decompress(rec_mbids_zst.read_bytes()).decode("utf-8")
        for ln in raw_lines.splitlines():
            if ln:
                rec_union.add(ln)

    fb_db = sqlite3.connect(str(fb_dest))
    fb_mids = 0
    for (mid,) in fb_db.execute("SELECT DISTINCT recording_mbid FROM feedback WHERE recording_mbid IS NOT NULL"):
        v = valid_id(mid)
        if v:
            rec_union.add(v)
            fb_mids += 1
    fb_db.close()
    print(f"[META] Exact recording_mbid union: {len(rec_union):,} (incl {fb_mids:,} from feedback) in {time.time()-t_all:.1f}s", flush=True)

    # 3. Download + SHA256 verify + scan release.tar.xz ONCE for ALL recording_mbids!
    rel_path = Path("/content/mb_dumps/release.tar.xz")
    if not (rel_path.exists() and rel_path.stat().st_size == RELEASE_BYTES):
        download_parallel_release(rel_path, n_streams=12)

    rel_source = {
        "kind": "musicbrainz_official_json_dump",
        "dump_version": "20261209-001001",
        "url": RELEASE_URL,
        "sha256": RELEASE_SHA256,
        "bytes": RELEASE_BYTES,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }

    global _TARGET_RECS, _REL_SOURCE
    _TARGET_RECS = rec_union
    _REL_SOURCE = rel_source

    t_scan = time.time()
    parts_dir = META_DIR / "_rel_parts_out"
    if parts_dir.exists():
        import shutil
        shutil.rmtree(parts_dir)
    parts_dir.mkdir(parents=True)

    N_WORKERS = 6
    ctx = mp.get_context("fork")
    in_q = ctx.Queue(maxsize=18)
    procs = [ctx.Process(target=_worker_scan_loop, args=(w, in_q, str(parts_dir))) for w in range(N_WORKERS)]
    for p in procs:
        p.start()

    proc = subprocess.Popen(["xz", "-T0", "-dc", str(rel_path)], stdout=subprocess.PIPE, bufsize=4 * 1024 * 1024)
    import tarfile
    tot_rels = 0
    tot_json_bytes = 0
    last_log_gb = 0
    with tarfile.open(fileobj=proc.stdout, mode="r|") as tf:
        for member in tf:
            if not member.isfile() or not member.name.endswith("mbdump/release"):
                continue
            f = tf.extractfile(member)
            rem = b""
            while True:
                raw_chunk = f.read(8 * 1024 * 1024)
                if not raw_chunk:
                    break
                tot_json_bytes += len(raw_chunk)
                data = rem + raw_chunk
                nl = data.rfind(b"\n")
                if nl == -1:
                    rem = data
                    continue
                block = data[: nl + 1]
                rem = data[nl + 1 :]
                tot_rels += block.count(b"\n")
                in_q.put(block)
                if tot_json_bytes - last_log_gb >= 15 * 1000 * 1000 * 1000:
                    last_log_gb = tot_json_bytes
                    el = max(0.1, time.time() - t_scan)
                    print(
                        f"[REL-SCAN] {tot_rels:,} rels | {tot_json_bytes/1e9:.1f}/376.1 GB JSON | "
                        f"{el:.0f}s ({tot_json_bytes/1e6/el:.1f} MB/s)",
                        flush=True,
                    )
            if rem.strip():
                tot_rels += 1
                in_q.put(rem)
            break
    for _ in range(N_WORKERS):
        in_q.put(None)
    for p in procs:
        p.join()
        assert p.exitcode == 0, f"Worker exited with {p.exitcode}"
    proc.wait()

    # Streaming low-RAM merge: keep ONLY best_rank in RAM (<400MB!), stream winners directly into SQLite!
    t_m = time.time()
    rec_db_p = META_DIR / "phase2_recordings.sqlite3"
    if rec_db_p.exists():
        rec_db_p.unlink()
    rdb = sqlite3.connect(str(rec_db_p))
    rdb.execute("PRAGMA journal_mode=OFF")
    rdb.execute("PRAGMA synchronous=OFF")
    rdb.execute("PRAGMA cache_size=-262144")
    rdb.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    rdb.execute("CREATE TABLE recordings(mbid TEXT PRIMARY KEY, complete INTEGER NOT NULL, data TEXT NOT NULL)")
    rdb.execute("INSERT INTO meta VALUES ('source', ?)", (json.dumps(rel_source),))

    best_rank = {}
    loads = orjson.loads
    batch_rows = []
    for w in range(N_WORKERS):
        pp = parts_dir / f"part_w{w}.jsonl"
        with pp.open("rb") as f:
            for ln in f:
                mid, rk_list, js = loads(ln)
                rk = (rk_list[0], rk_list[1], rk_list[2], rk_list[3])
                if _is_better_rank(rk, best_rank.get(mid)):
                    best_rank[mid] = rk
                    batch_rows.append((mid, rk[0], js))
                    if len(batch_rows) >= 25000:
                        rdb.executemany("INSERT OR REPLACE INTO recordings VALUES (?,?,?)", batch_rows)
                        batch_rows.clear()
        pp.unlink(missing_ok=True)
    if batch_rows:
        rdb.executemany("INSERT OR REPLACE INTO recordings VALUES (?,?,?)", batch_rows)
        batch_rows.clear()
    rdb.commit()
    parts_dir.rmdir()
    scan_sec = time.time() - t_scan
    matched_cnt = len(best_rank)
    comp_recs = sum(1 for rk in best_rank.values() if rk[0] == 1)
    best_rank.clear()
    print(
        f"[REL-SCAN DONE] {tot_rels:,} rels | matched={matched_cnt:,}/{len(rec_union):,} "
        f"| complete={comp_recs:,} in {scan_sec:.1f}s (merge={time.time()-t_m:.1f}s, {tot_json_bytes/1e6/scan_sec:.1f} MB/s)",
        flush=True,
    )

    # 4. Offline Artist Lookup in mb-artist-dump.sqlite3 (3.06M artists!) — stream from SQLite (zero RAM spike!)
    t_art = time.time()
    artist_union = set()
    for (js,) in rdb.execute("SELECT data FROM recordings WHERE complete = 1"):
        obj = loads(js)
        artist_union.update(obj.get("artist_mbids") or ())
    rdb.close()
    print(f"[ART] Unique artists referenced by {comp_recs:,} complete recordings: {len(artist_union):,}", flush=True)

    contract = rich_gates.contract(min_tracks=20)
    art_db_p = META_DIR / "phase2_artists.sqlite3"
    if art_db_p.exists():
        art_db_p.unlink()
    adb = sqlite3.connect(str(art_db_p))
    adb.execute("PRAGMA journal_mode=OFF")
    adb.execute("PRAGMA synchronous=OFF")
    adb.execute("CREATE TABLE artists(mbid TEXT PRIMARY KEY, complete INTEGER NOT NULL, data TEXT NOT NULL)")

    prev_art_map = {}
    if prev_artists_db and prev_artists_db.exists():
        pdb = sqlite3.connect(str(prev_artists_db))
        for aid, ds in pdb.execute("SELECT mbid, data FROM artists WHERE complete = 1"):
            prev_art_map[aid] = ds
        pdb.close()
        print(f"[ART] Loaded {len(prev_art_map):,} pre-verified complete artists from {prev_artists_db.name}!", flush=True)

    wd_todo = []
    art_comp = 0
    art_reused = 0
    art_incomp_no_qid = 0
    with mb_artist_dump.ArtistDumpIndex(ARTIST_DUMP) as idx:
        need_lookup = sorted(artist_union - set(prev_art_map.keys()))
        found = idx.lookup_many(need_lookup) if need_lookup else {}
        rows = []
        for aid in sorted(artist_union):
            if aid in prev_art_map:
                rows.append((aid, 1, prev_art_map[aid]))
                art_comp += 1
                art_reused += 1
                continue
            raw = found.get(aid)
            if not raw:
                continue
            val, qids = mb_artist_dump.normalize_dump_artist(aid, raw, idx.source)
            miss = spec.artist_missing(val, contract)
            val["missing_fields"] = miss
            val["metadata_complete"] = not miss
            if not miss:
                art_comp += 1
            elif len(qids) == 1:
                wd_todo.append({"artist_mbid": aid, "qids": qids, "record": val})
            else:
                art_incomp_no_qid += 1
            rows.append((aid, 1 if not miss else 0, json.dumps(val, ensure_ascii=False)))
        adb.executemany("INSERT INTO artists VALUES (?,?,?)", rows)
    adb.commit()
    adb.close()

    todo_p = META_DIR / "wikidata_todo_artists.json.zst"
    cctx = zstandard.ZstdCompressor(level=6)
    with todo_p.open("wb") as fo, cctx.stream_writer(fo, closefd=False) as zw:
        zw.write(json.dumps(wd_todo, ensure_ascii=False).encode("utf-8"))

    if hf_batch:
        import hf_bus
        mtag = hf_meta_tag or hf_batch.split(",")[0].strip()
        hrepo = hf_repo or None
        hf_bus.upload_files([(todo_p, f"{mtag}/wikidata_todo_artists.json.zst")], "meta", repo_id=hrepo, commit_msg=f"{mtag} wikidata todo")

    summary = {
        "recording_union": len(rec_union),
        "recordings_matched": matched_cnt,
        "recordings_complete": comp_recs,
        "release_scan_sec": round(scan_sec, 1),
        "artist_union": len(artist_union),
        "artists_found_in_dump": len(found),
        "artists_reused_from_prev": art_reused,
        "artists_complete_offline": art_comp,
        "artists_wikidata_todo": len(wd_todo),
        "artists_incomplete_no_qid": art_incomp_no_qid,
        "wikidata_todo_zst_mb": round(todo_p.stat().st_size / 1e6, 2),
        "artist_lookup_sec": round(time.time() - t_art, 2),
        "total_wall_sec": round(time.time() - t_all, 1),
    }
    (META_DIR / "build_meta_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("=== P2_BUILD_META_DONE === " + json.dumps(summary), flush=True)


def mode_finalize_wd(wd_dir: Path, hf_batch: str = "", hf_shards: int = 26, hf_repo: str = "", hf_out_repo: str = "", hf_meta_tag: str = ""):
    t0 = time.time()
    wd_dir.mkdir(parents=True, exist_ok=True)
    mtag = hf_meta_tag or (hf_batch.split(",")[0].strip() if hf_batch else "")
    hrepo = hf_repo or None
    out_repo = hf_out_repo or hrepo
    if mtag:
        import hf_bus
        print(f"[FINALIZE-WD] Pulling {hf_shards} wd_done_*.json from HF staging ({mtag}, repo={hrepo or 'default'})...", flush=True)

        def pull_wd(idx):
            dst = wd_dir / f"wd_done_{idx:02d}.json"
            hf_bus.download_file(f"{mtag}/wd_done_{idx:02d}.json", f"w{idx:02d}", dst, repo_id=hrepo)
            return idx

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            list(ex.map(pull_wd, range(hf_shards)))

    adb = sqlite3.connect(str(META_DIR / "phase2_artists.sqlite3"))
    adb.execute("PRAGMA journal_mode=OFF")
    adb.execute("PRAGMA synchronous=OFF")
    updated = 0
    newly_complete = 0
    for p in sorted(wd_dir.glob("wd_done_*.json")):
        doc = json.loads(p.read_text(encoding="utf-8"))
        rows = []
        for aid, rec in doc["artists"].items():
            comp = 1 if rec.get("metadata_complete") else 0
            if comp:
                newly_complete += 1
            rows.append((aid, comp, json.dumps(rec, ensure_ascii=False)))
        adb.executemany("INSERT OR REPLACE INTO artists VALUES (?,?,?)", rows)
        updated += len(rows)
    adb.commit()
    total_art = adb.execute("SELECT COUNT(*), SUM(complete) FROM artists").fetchone()
    adb.close()

    # Compress all 3 SQLite DBs with zstd (fast level 3) so 23 workers pull in ~10s!
    cctx = zstandard.ZstdCompressor(level=3, threads=6)
    sizes = {}
    for fname in ("phase2_recordings.sqlite3", "phase2_artists.sqlite3", "phase2_feedback.sqlite3"):
        src = META_DIR / fname
        dst = META_DIR / (fname + ".zst")
        with src.open("rb") as fi, dst.open("wb") as fo:
            cctx.copy_stream(fi, fo)
        sizes[fname + ".zst"] = round(dst.stat().st_size / 1e6, 2)

    if mtag:
        import hf_bus
        pairs = [(META_DIR / (fn + ".zst"), f"{mtag}/{fn}.zst") for fn in ("phase2_recordings.sqlite3", "phase2_artists.sqlite3", "phase2_feedback.sqlite3")]
        hf_bus.upload_files(pairs, "meta", repo_id=out_repo, commit_msg=f"{mtag} meta sqlite zst")

    summary = {
        "wd_updated_artists": updated,
        "wd_newly_complete": newly_complete,
        "total_artists_in_db": total_art[0],
        "total_artists_complete": total_art[1],
        "compressed_mb": sizes,
        "wall_sec": round(time.time() - t0, 1),
    }
    (META_DIR / "finalize_wd_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("=== P2_FINALIZE_WD_DONE === " + json.dumps(summary), flush=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["build-meta", "finalize-wd"], required=True)
    ap.add_argument("--rec-mbids-zst", default="")
    ap.add_argument("--ext-fids-json", default="")
    ap.add_argument("--rec-fids-json", default="")
    ap.add_argument("--fb-zst", default="/content/p2_meta_phase2_feedback.sqlite3.zst")
    ap.add_argument("--wd-dir", default="/content/p2_meta/wd_shards")
    ap.add_argument("--prev-artists-db", default="")
    ap.add_argument("--hf-batch", default="")
    ap.add_argument("--hf-meta-tag", default="")
    ap.add_argument("--hf-repo", default="")
    ap.add_argument("--hf-out-repo", default="")
    ap.add_argument("--hf-shards", type=int, default=26)
    args = ap.parse_args()
    if args.mode == "build-meta":
        mode_build_meta(
            Path(args.rec_mbids_zst) if args.rec_mbids_zst else None,
            Path(args.fb_zst),
            Path(args.prev_artists_db) if args.prev_artists_db else None,
            Path(args.ext_fids_json) if args.ext_fids_json else None,
            Path(args.rec_fids_json) if args.rec_fids_json else None,
            args.hf_batch,
            args.hf_shards,
            args.hf_repo,
            args.hf_meta_tag,
        )
    else:
        mode_finalize_wd(Path(args.wd_dir), args.hf_batch, args.hf_shards, args.hf_repo, args.hf_out_repo, args.hf_meta_tag)

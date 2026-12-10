"""Batched Wikidata wbgetentities enrichment (up to 50 QIDs/request).

Enforces the exact same strict P434 == artist_mbid backlink verification,
Gregorian calendar precision rules (P569), genre label resolution (P136),
and alias provenance as lb_etl.metadata.artist().
"""
from contextlib import closing
import json
from pathlib import Path
import re
import sqlite3
import zlib

import requests

from lb_etl.io import UnexpectedResponse, representation_diagnostic
from lb_etl.metadata import wd_values
from mb_artist_dump import finalize_artist_status

WD_API = "https://www.wikidata.org/w/api.php"
SCHEMA = """
CREATE TABLE IF NOT EXISTS entities(
    qid TEXT PRIMARY KEY,
    data BLOB NOT NULL,
    source TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS genre_labels(
    qid TEXT PRIMARY KEY,
    label TEXT,
    source TEXT NOT NULL
);
"""


def _open_cache(path):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(str(p), timeout=30)
    db.executescript(SCHEMA)
    return db


def _fetch_wbgetentities(http, qids, *, props, languages=None):
    params = {
        "action": "wbgetentities",
        "ids": "|".join(qids),
        "format": "json",
        "props": props,
    }
    if languages:
        params["languages"] = languages
    body, source = http.bytes(WD_API, params, max_bytes=16_000_000, attempts=4)
    try:
        payload = json.loads(body)
    except ValueError as err:
        diag = representation_diagnostic(body, source)
        raise UnexpectedResponse(
            f"Wikidata wbgetentities did not return JSON: {diag}",
            diagnostic=diag,
            retry_after_seconds=60,
        ) from err
    if not isinstance(payload, dict) or not isinstance(payload.get("entities"), dict):
        raise UnexpectedResponse(
            "Wikidata wbgetentities schema unexpected",
            retry_after_seconds=60,
        )
    batch_source = {
        **source,
        "representation": "wikidata_wbgetentities_batch",
        "requested_qids": list(qids),
    }
    return payload["entities"], batch_source


def _load_cached_entities(db, qids):
    out = {}
    for start in range(0, len(qids), 500):
        batch = qids[start:start + 500]
        marks = ",".join("?" for _ in batch)
        for qid, blob, src in db.execute(
            f"SELECT qid, data, source FROM entities WHERE qid IN ({marks})", batch
        ):
            out[qid] = (json.loads(zlib.decompress(blob).decode("utf-8")), json.loads(src))
    return out


def _load_cached_labels(db, qids):
    out = {}
    for start in range(0, len(qids), 500):
        batch = qids[start:start + 500]
        marks = ",".join("?" for _ in batch)
        for qid, label, src in db.execute(
            f"SELECT qid, label, source FROM genre_labels WHERE qid IN ({marks})", batch
        ):
            out[qid] = (label, json.loads(src))
    return out


def enrich_artists_batch(http, entries, *, cache_path, tick=None):
    """Supplement a list of (value_dict, qids_list) in-place using batched Wikidata.

    Only artists that actually need birth_date (Person), genres, or aliases AND
    have exactly 1 MusicBrainz wikidata relation QID are queried.
    """
    stats = {
        "wd_artists_needing": 0,
        "wd_artist_cache_hits": 0,
        "wd_artist_api_batches": 0,
        "wd_artist_qids_fetched": 0,
        "wd_genre_qids_needed": 0,
        "wd_genre_cache_hits": 0,
        "wd_genre_api_batches": 0,
        "wd_verified_p434": 0,
        "wd_rejected_p434": 0,
        "wd_birth_dates_filled": 0,
        "wd_genres_filled": 0,
        "wd_aliases_filled": 0,
    }
    targets = []
    for value, qids in entries:
        kind = value.get("type")
        needs_wd = (
            (kind == "Person" and not value.get("birth_date"))
            or not value.get("genres")
            or not value.get("aliases")
        )
        if needs_wd and len(qids) == 1 and re.fullmatch(r"Q\d+", qids[0]):
            targets.append((value, qids[0]))
    stats["wd_artists_needing"] = len(targets)
    if not targets:
        return stats

    needed_qids = list(dict.fromkeys(qid for _, qid in targets))
    with closing(_open_cache(cache_path)) as db:
        cached = _load_cached_entities(db, needed_qids)
        stats["wd_artist_cache_hits"] = len(cached)
        missing_qids = [q for q in needed_qids if q not in cached]
        for start in range(0, len(missing_qids), 50):
            if tick:
                tick()
            chunk = missing_qids[start:start + 50]
            try:
                entities, batch_source = _fetch_wbgetentities(
                    http, chunk, props="claims|aliases"
                )
            except requests.HTTPError as err:
                status = err.response.status_code if err.response is not None else None
                if status in (404, 410):
                    continue
                raise
            stats["wd_artist_api_batches"] += 1
            stats["wd_artist_qids_fetched"] += len(chunk)
            rows = []
            for q in chunk:
                ent = entities.get(q)
                if not isinstance(ent, dict) or "missing" in ent:
                    ent = {"_missing": True}
                # Strip bulky unused claims to keep cache tiny: keep P434, P569, P136 + aliases + id
                slim = {
                    "id": ent.get("id", q),
                    "_missing": bool(ent.get("_missing")),
                    "claims": {
                        p: ent.get("claims", {}).get(p, [])
                        for p in ("P434", "P569", "P136")
                        if p in (ent.get("claims") or {})
                    },
                    "aliases": ent.get("aliases") or {},
                }
                blob = zlib.compress(
                    json.dumps(slim, ensure_ascii=False, separators=(",", ":")).encode("utf-8"), 1
                )
                rows.append((q, blob, json.dumps(batch_source, ensure_ascii=False)))
                cached[q] = (slim, batch_source)
            with db:
                db.executemany("INSERT OR REPLACE INTO entities VALUES (?,?,?)", rows)

        # Pass 1: Verify P434 backlink and collect all needed genre QIDs (P136)
        verified_items = []
        genre_qids_needed = []
        for value, qid in targets:
            pair = cached.get(qid)
            if not pair:
                value["wikidata_join_status"] = "not_found"
                continue
            entity, wd_source = pair
            if entity.get("_missing"):
                value["wikidata_join_status"] = "not_found"
                continue
            mid = value["artist_mbid"]
            canonical_mid = value.get("canonical_artist_mbid", mid)
            p434 = wd_values(entity, "P434")
            if mid in p434 or canonical_mid in p434:
                canonical_qid = entity.get("id") or qid
                stats["wd_verified_p434"] += 1
                value["wikidata_id"] = canonical_qid
                if canonical_qid != qid:
                    value["wikidata_requested_id"] = qid
                    value["wikidata_join_status"] = "returned_entity_verified_by_musicbrainz_backlink"
                value["sources"].append(wd_source)
                if value.get("type") == "Person" and not value.get("birth_date"):
                    dates = set()
                    for x in wd_values(entity, "P569"):
                        if (
                            isinstance(x, dict)
                            and x.get("precision", 0) >= 9
                            and x.get("calendarmodel", "").endswith("/Q1985727")
                            and re.match(r"^\+\d{4}-\d{2}-\d{2}T", x.get("time", ""))
                        ):
                            dates.add(x["time"][1:{9: 5, 10: 8}.get(x["precision"], 11)])
                    if len(dates) == 1:
                        value["birth_date"] = dates.pop()
                        value["field_sources"]["birth_date"] = {**wd_source, "property": "P569"}
                        stats["wd_birth_dates_filled"] += 1
                    elif len(dates) > 1:
                        value["birth_date_conflicts"] = sorted(dates)
                if not value.get("aliases"):
                    aliases = [
                        {"name": a["value"], "locale": lang}
                        for lang, items in (entity.get("aliases") or {}).items()
                        for a in items
                        if isinstance(a, dict) and a.get("value")
                    ]
                    if aliases:
                        value["aliases"] = aliases
                        value["field_sources"]["aliases"] = wd_source
                        stats["wd_aliases_filled"] += 1
                gids = []
                if not value.get("genres"):
                    for x in wd_values(entity, "P136"):
                        gid = x.get("id", "") if isinstance(x, dict) else ""
                        if re.fullmatch(r"Q\d+", gid):
                            gids.append(gid)
                            genre_qids_needed.append(gid)
                verified_items.append((value, wd_source, gids))
            else:
                stats["wd_rejected_p434"] += 1
                value["wikidata_join_status"] = "identifier_conflict_no_supplement_applied"

        # Pass 2: Batch-fetch all missing genre QID labels (50/req)
        unique_gids = list(dict.fromkeys(genre_qids_needed))
        stats["wd_genre_qids_needed"] = len(unique_gids)
        if unique_gids:
            cached_labels = _load_cached_labels(db, unique_gids)
            stats["wd_genre_cache_hits"] = len(cached_labels)
            missing_gids = [g for g in unique_gids if g not in cached_labels]
            for start in range(0, len(missing_gids), 50):
                if tick:
                    tick()
                chunk = missing_gids[start:start + 50]
                entities, label_source = _fetch_wbgetentities(
                    http, chunk, props="labels", languages="en"
                )
                stats["wd_genre_api_batches"] += 1
                rows = []
                for g in chunk:
                    ent = entities.get(g) or {}
                    label = ((ent.get("labels") or {}).get("en") or {}).get("value")
                    rows.append((g, label, json.dumps(label_source, ensure_ascii=False)))
                    cached_labels[g] = (label, label_source)
                with db:
                    db.executemany("INSERT OR REPLACE INTO genre_labels VALUES (?,?,?)", rows)

            for value, wd_source, gids in verified_items:
                if not gids or value.get("genres"):
                    continue
                genres = []
                seen_src_sha = {s.get("sha256") for s in value["sources"] if isinstance(s, dict)}
                for gid in gids:
                    label, lsrc = cached_labels.get(gid, (None, None))
                    if label:
                        genres.append(label)
                        if lsrc and lsrc.get("sha256") not in seen_src_sha:
                            value["sources"].append(lsrc)
                            seen_src_sha.add(lsrc.get("sha256"))
                if genres:
                    value["genres"] = list(dict.fromkeys(genres))
                    value["field_sources"]["genres"] = {**wd_source, "property": "P136"}
                    stats["wd_genres_filled"] += 1

        for value, _ in targets:
            finalize_artist_status(value)

    return stats

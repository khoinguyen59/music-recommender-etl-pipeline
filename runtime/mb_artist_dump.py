"""Offline MusicBrainz official artist JSON dump index reader.

Provides exact-MBID artist representations from the verified official
MusicBrainz JSON dump (artist.tar.xz -> mb-artist-dump.sqlite3) with full
source provenance. Missing MBIDs (e.g. redirects or post-dump creations) return
None so callers fall back to live MusicBrainz API lookups.
"""
from contextlib import closing
import json
import os
from pathlib import Path
import re
import sqlite3
import zlib

from lb_etl.profiles import valid_id


def default_dump_path(base):
    env_path = os.environ.get("MUSIC_MB_ARTIST_DUMP")
    if env_path:
        p = Path(env_path)
        return p if p.exists() else None
    p = Path(base) / "mb-artist-dump.sqlite3"
    return p if p.exists() else None


class ArtistDumpIndex:
    """Read-only exact-MBID reader over mb-artist-dump.sqlite3."""

    def __init__(self, db_path):
        self.db_path = Path(db_path)
        self.conn = sqlite3.connect(self.db_path.resolve().as_uri() + "?mode=ro", uri=True)
        row = self.conn.execute("SELECT value FROM meta WHERE key='source'").fetchone()
        if not row:
            raise ValueError("Artist dump index missing source provenance metadata")
        self.source = json.loads(row[0])

    def close(self):
        self.conn.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    def lookup_many(self, mbids):
        """Return {mbid: raw_dict} for all exact-ID matches in the dump."""
        found = {}
        clean = [m for m in dict.fromkeys(mbids) if valid_id(m)]
        for start in range(0, len(clean), 500):
            batch = clean[start:start + 500]
            marks = ",".join("?" for _ in batch)
            for mid, blob in self.conn.execute(
                f"SELECT mbid, data FROM artists WHERE mbid IN ({marks})", batch
            ):
                raw = json.loads(zlib.decompress(blob).decode("utf-8"))
                if raw.get("id") != mid:
                    raise ValueError(f"Artist dump identity mismatch for {mid}")
                found[mid] = raw
        return found


def normalize_dump_artist(mid, raw, dump_source):
    """Normalize an official MusicBrainz artist dump JSON object.

    Produces the exact same schema as lb_etl.metadata.artist() prior to any
    Wikidata supplementation, plus returns extracted wikidata QIDs.
    """
    if raw.get("id") != mid:
        raise ValueError(f"Artist identity conflict: requested={mid} raw={raw.get('id')}")
    life = raw.get("life-span") or {}
    kind = raw.get("type")
    source = {
        **dump_source,
        "entity_type": "artist",
        "entity_id": mid,
    }
    value = {
        "artist_mbid": mid,
        "canonical_artist_mbid": raw["id"],
        "name": raw.get("name"),
        "type": kind,
        "country": raw.get("country"),
        "area": raw.get("area"),
        "gender": raw.get("gender"),
        "aliases": raw.get("aliases", []),
        "life_span": life,
        "birth_date": life.get("begin") if kind == "Person" else None,
        "formed_date": life.get("begin") if kind in ("Group", "Orchestra", "Choir") else None,
        "genres": [g["name"] for g in raw.get("genres", []) if g.get("count", 0) > 0],
        "tags": [g["name"] for g in raw.get("tags", []) if g.get("count", 0) > 0],
        "sources": [source],
        "field_sources": {"musicbrainz_fields": source},
        "country_semantics": "primary artist area, not verified citizenship",
    }
    qids = list(
        dict.fromkeys(
            q
            for r in raw.get("relations", [])
            if r.get("type") == "wikidata"
            for q in re.findall(r"/wiki/(Q\d+)$", (r.get("url") or {}).get("resource", ""))
        )
    )
    finalize_artist_status(value)
    return value, qids


def finalize_artist_status(value):
    kind = value.get("type")
    for field in ("birth_date", "formed_date"):
        value[field + "_precision"] = {4: "year", 7: "month", 10: "day"}.get(
            len(value.get(field) or ""), "unknown"
        )
    value["core_complete"] = all(value.get(k) for k in ("artist_mbid", "name", "type", "country"))
    value["field_status"] = {
        "gender": "known" if value.get("gender") else "unknown" if kind == "Person" else "not_applicable",
        "birth_date": "known" if value["birth_date"] else "unknown" if kind == "Person" else "not_applicable",
        "formed_date": "known" if value["formed_date"] else "unknown" if kind in ("Group", "Orchestra", "Choir") else "not_applicable",
    }
    return value

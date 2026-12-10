"""Verify recording/release membership and preserve unknown metadata explicitly."""

from datetime import date
import json
import re
import unicodedata

import requests

from .io import MIB
from .profiles import MB, valid_id
from . import policy


RECORD_FIELDS = ("recording_mbid", "title", "artist_credit", "artist_mbids", "genres", "tags", "duration_ms", "release_mbid", "release_name", "release_date")


def norm(value):
    return " ".join(re.findall(r"\w+", unicodedata.normalize("NFKC", value or "").casefold()))


def full_date(value):
    try:
        return isinstance(value, str) and len(value) == 10 and bool(date.fromisoformat(value))
    except ValueError:
        return False


def not_found(error):
    return error.response is not None and error.response.status_code in (404, 410)


def recording(http, state, requested, release_limit=10, *, release_validation='tracklist'):
    try:
        raw, source = http.cached(f"{MB}/recording/{requested}", {"fmt": "json", "inc": "artist-credits+releases+genres+tags+isrcs"})
    except requests.HTTPError as error:
        if not not_found(error):
            raise
        value = {field: ([] if field in ('artist_mbids','genres','tags') else None) for field in RECORD_FIELDS}
        return {**value, "recording_mbid": requested, "metadata_complete": False, "missing_fields": ["musicbrainz_recording"], "lookup_status": "not_found"}
    canonical = valid_id(raw.get("id"))
    if not canonical:
        raise ValueError("Invalid recording response identity")
    credits = raw.get("artist-credit") or []
    artist_ids = [c["artist"]["id"] for c in credits if c.get("artist")]
    value = {"recording_mbid": canonical, "requested_recording_mbid": requested, "title": raw.get("title"),
             "artist_credit": "".join(c.get("name", "") + c.get("joinphrase", "") for c in credits),
             "artist_mbids": artist_ids, "artist_credit_parts": credits,
             "genres": [g["name"] for g in raw.get("genres", []) if g.get("count", 0) > 0],
             "tags": [g["name"] for g in raw.get("tags", []) if g.get("count", 0) > 0],
             "duration_ms": raw.get("length"), "isrcs": raw.get("isrcs", []),
             "first_release_date": raw.get("first-release-date"), "sources": [source],
             "genre_entity_type": "recording", "release_relation_verified": False}
    # Prefer the source release, then other real releases named by MusicBrainz.
    source_ids = state.db.execute("SELECT DISTINCT json_extract(data,'$.source_release_mbid') FROM listens WHERE recording_mbid=? LIMIT 30", (requested,)).fetchall()
    candidates = [r[0] for r in source_ids if valid_id(r[0])]
    releases = sorted(raw.get("releases", []), key=lambda r: (not full_date(r.get("date")), r.get("date") or "9999"))
    candidates = list(dict.fromkeys(candidates + [r["id"] for r in releases]))
    value["release_candidates_available"] = len(candidates)
    value["release_candidates_checked"] = 0
    value["release_search_limited"] = len(candidates) > release_limit
    fallback = None
    if release_validation == 'recording':
        # MusicBrainz's recording lookup returns releases linked to this recording.
        # This verifies the relation, without claiming a separate tracklist lookup.
        by_id = {r['id']: r for r in releases}
        selected_id = next((mid for mid in candidates if mid in by_id), None)
        if selected_id:
            selected = by_id[selected_id]
            fallback = {'release_mbid': selected_id, 'release_name': selected.get('title'),
                        'release_date': selected.get('date'), 'release_relation_verified': True,
                        'release_source': source}
        value['release_validation_method'] = 'recording_lookup_releases'
        value['release_tracklist_verified'] = False
        value['release_search_limited'] = bool(len(releases) >= 25 or raw.get('release-count', len(releases)) > len(releases))
        value['release_list_completeness'] = 'not_assumed'
    elif release_validation != 'tracklist':
        raise ValueError('Unsupported release validation method')
    for release_id in candidates[:release_limit] if release_validation == 'tracklist' else []:
        try:
            release, release_source = http.cached(f"{MB}/release/{release_id}", {"fmt": "json", "inc": "recordings+artist-credits"})
        except requests.HTTPError as error:
            if not not_found(error):
                raise
            continue
        except ValueError as error:
            if "Refusing response larger" not in str(error):
                raise
            value.setdefault("release_warnings", []).append({"release_mbid": release_id, "reason": "response_exceeds_limit"})
            continue
        value["release_candidates_checked"] += 1
        matches = [t for medium in release.get("media", []) for t in medium.get("tracks", []) if (t.get("recording") or {}).get("id") == canonical]
        if not matches:
            continue
        selected = {"release_mbid": release["id"], "release_name": release.get("title"),
                    "release_date": release.get("date"), "release_relation_verified": True,
                    "release_source": release_source, 'release_tracklist_verified': True,
                    'release_validation_method': 'release_tracklist'}
        if value.get("duration_ms") is None:
            length = (matches[0].get("recording") or {}).get("length") or matches[0].get("length")
            if length:
                value["duration_ms"] = length
                value["duration_source"] = release_source
        fallback = fallback or selected
        if full_date(selected["release_date"]):
            fallback = selected
            break
    if fallback:
        value.update(fallback)
        value["sources"].append(fallback["release_source"])
    value["release_date_precision"] = {4: "year", 7: "month", 10: "day"}.get(len(value.get("release_date") or ""), "unknown")
    missing = [f for f in RECORD_FIELDS if not value.get(f)]
    if value.get("release_date") and not full_date(value["release_date"]):
        missing.append("release_date_full_day_precision")
    if not value["release_relation_verified"]:
        missing.append("verified_recording_release_membership")
    value["missing_fields"] = missing
    value["metadata_complete"] = not missing
    for field in RECORD_FIELDS:
        value.setdefault(field, [] if field in ('artist_mbids', 'genres', 'tags') else None)
    return value


def wd_values(entity, prop):
    rows = [r for r in entity.get("claims", {}).get(prop, []) if r.get("rank") != "deprecated" and r.get("mainsnak", {}).get("snaktype") == "value"]
    preferred = [r for r in rows if r.get("rank") == "preferred"]
    return [r["mainsnak"]["datavalue"]["value"] for r in preferred or rows]


def wd_artist_entity(response,qid,mbids):
    entities=response.get('entities',{})
    if not isinstance(entities,dict):raise ValueError('Wikidata entities schema changed')
    if isinstance(entities.get(qid),dict):return entities[qid],qid
    # Special:EntityData may return a canonical entity under another key. Only
    # accept it when its own P434 links back to the exact MusicBrainz artist.
    matches=[(v,k) for k,v in entities.items() if isinstance(v,dict) and re.fullmatch(r'Q\d+',k)
             and v.get('id',k)==k and set(wd_values(v,'P434'))&set(mbids)]
    return matches[0] if len(matches)==1 else ({},None)


def artist(http, mid, wikidata=True):
    try:
        raw, source = http.cached(f"{MB}/artist/{mid}", {"fmt": "json", "inc": "aliases+genres+tags+url-rels"})
    except requests.HTTPError as error:
        if not not_found(error):
            raise
        return {"artist_mbid": mid, "core_complete": False, "lookup_status": "not_found"}
    life, kind = raw.get("life-span") or {}, raw.get("type")
    value = {"artist_mbid": mid, "canonical_artist_mbid": raw["id"], "name": raw.get("name"), "type": kind,
             "country": raw.get("country"), "area": raw.get("area"), "gender": raw.get("gender"),
             "aliases": raw.get("aliases", []), "life_span": life,
             "birth_date": life.get("begin") if kind == "Person" else None,
             "formed_date": life.get("begin") if kind in ("Group", "Orchestra", "Choir") else None,
             "genres": [g["name"] for g in raw.get("genres", []) if g.get("count", 0) > 0],
             "tags": [g["name"] for g in raw.get("tags", []) if g.get("count", 0) > 0],
             "sources": [source], "field_sources": {"musicbrainz_fields": source},
             "country_semantics": "primary artist area, not verified citizenship"}
    needs_wd = kind == "Person" and not value["birth_date"] or not value["genres"] or not value["aliases"]
    qids = list(dict.fromkeys(q for r in raw.get("relations", []) if r.get("type") == "wikidata" for q in re.findall(r"/wiki/(Q\d+)$", (r.get("url") or {}).get("resource", ""))))
    if wikidata and needs_wd and len(qids) == 1:
        qid = qids[0]
        try:
            response, wd_source = http.cached(f"https://www.wikidata.org/wiki/Special:EntityData/{qid}.json")
            entity,canonical_qid = wd_artist_entity(response,qid,(mid,raw['id']))
            if mid in wd_values(entity, "P434") or raw["id"] in wd_values(entity, "P434"):
                value["wikidata_id"] = canonical_qid
                if canonical_qid!=qid:
                    value['wikidata_requested_id']=qid
                    value['wikidata_join_status']='returned_entity_verified_by_musicbrainz_backlink'
                value["sources"].append(wd_source)
                if kind == "Person" and not value["birth_date"]:
                    dates = set()
                    for x in wd_values(entity, "P569"):
                        if x.get("precision", 0) >= 9 and x.get("calendarmodel", "").endswith("/Q1985727") and re.match(r"^\+\d{4}-\d{2}-\d{2}T", x.get("time", "")):
                            dates.add(x["time"][1:{9: 5, 10: 8}.get(x["precision"], 11)])
                    if len(dates) == 1:
                        value["birth_date"] = dates.pop()
                        value["field_sources"]["birth_date"] = {**wd_source, "property": "P569"}
                    elif len(dates) > 1:
                        value["birth_date_conflicts"] = sorted(dates)
                if not value["genres"]:
                    genres = []
                    for x in wd_values(entity, "P136"):
                        gid = x.get("id", "")
                        if re.fullmatch(r"Q\d+", gid):
                            item, item_source = http.cached(f"https://www.wikidata.org/wiki/Special:EntityData/{gid}.json")
                            returned=(item.get('entities') or {}).get(gid) or {}
                            label = (returned.get("labels", {}).get("en") or {}).get("value")
                            if label:
                                genres.append(label)
                                value["sources"].append(item_source)
                    if genres:
                        value["genres"] = list(dict.fromkeys(genres))
                        value["field_sources"]["genres"] = {**wd_source, "property": "P136"}
                if not value["aliases"]:
                    value["aliases"] = [{"name": a["value"], "locale": lang} for lang, aliases in entity.get("aliases", {}).items() for a in aliases]
                    if value["aliases"]:
                        value["field_sources"]["aliases"] = wd_source
            else:
                value["wikidata_join_status"] = "identifier_conflict_no_supplement_applied" if entity else 'entity_unavailable_or_ambiguous_no_supplement_applied'
        except requests.HTTPError as error:
            if not not_found(error):
                raise
            value["wikidata_join_status"] = "not_found"
    for field in ("birth_date", "formed_date"):
        value[field + "_precision"] = {4: "year", 7: "month", 10: "day"}.get(len(value.get(field) or ""), "unknown")
    value["core_complete"] = all(value.get(k) for k in ("artist_mbid", "name", "type", "country"))
    value["field_status"] = {
        "gender": "known" if value.get("gender") else "unknown" if kind == "Person" else "not_applicable",
        "birth_date": "known" if value["birth_date"] else "unknown" if kind == "Person" else "not_applicable",
        "formed_date": "known" if value["formed_date"] else "unknown" if kind in ("Group", "Orchestra", "Choir") else "not_applicable",
    }
    return value


def resolve_local_msids(state):
    """Recover only unambiguous same-account MSID links, never a name guess."""
    if state.get('msid_resolution_done'):
        return
    state.snapshot('mapping', status='running')
    for user in state.db.execute("SELECT name,numeric_id FROM users WHERE status='eligible' ORDER BY numeric_id"):
        uid, name = user['numeric_id'], user['name']
        targets = {r[0] for r in state.db.execute("SELECT DISTINCT json_extract(data,'$.recording_msid') FROM listens WHERE user_id=? AND recording_mbid IS NULL", (uid,)) if r[0]}
        targets.update(r[0] for r in state.db.execute('SELECT recording_msid FROM feedback WHERE name=? AND recording_mbid IS NULL', (name,)) if r[0])
        if not targets:
            continue
        links = {msid: set() for msid in targets}
        for row in state.db.execute("SELECT recording_mbid,json_extract(data,'$.recording_msid') AS msid FROM listens WHERE user_id=? AND recording_mbid IS NOT NULL", (uid,)):
            if row['msid'] in links and len(links[row['msid']]) < 2:
                links[row['msid']].add(row['recording_mbid'])
        with state.transaction(16 * MIB):
            # Indexed temporary links update each user's rows once, rather than
            # rescanning their whole history for every missing MSID.
            state.db.execute('CREATE TEMP TABLE IF NOT EXISTS msid_resolution(msid TEXT PRIMARY KEY, mid TEXT NOT NULL)')
            state.db.execute('DELETE FROM msid_resolution')
            state.db.executemany('INSERT INTO msid_resolution VALUES (?,?)',
                                [(msid,next(iter(ids))) for msid,ids in links.items() if len(ids)==1])
            # Source fields stay unchanged; normalized IDs carry the derivation.
            state.db.execute("""UPDATE listens SET
                recording_mbid=(SELECT mid FROM msid_resolution WHERE msid=json_extract(listens.data,'$.recording_msid')),
                data=json_set(data,'$.recording_mbid',(SELECT mid FROM msid_resolution WHERE msid=json_extract(listens.data,'$.recording_msid')),
                              '$.mapping_source','same_user_unique_msid')
                WHERE user_id=? AND recording_mbid IS NULL AND json_extract(data,'$.recording_msid') IN (SELECT msid FROM msid_resolution)""", (uid,))
            state.db.execute("""UPDATE feedback SET
                recording_mbid=(SELECT mid FROM msid_resolution WHERE msid=feedback.recording_msid),
                data=json_set(data,'$.resolved_recording_mbid',(SELECT mid FROM msid_resolution WHERE msid=feedback.recording_msid),
                              '$.mapping_resolution','same_user_unique_msid')
                WHERE name=? AND recording_mbid IS NULL AND recording_msid IN (SELECT msid FROM msid_resolution)""", (name,))
            state.db.execute('INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT mid FROM msid_resolution')
            state.db.execute('DELETE FROM msid_resolution')
            state.bump_revision()
        state.progress(current_user=name, msid_targets=len(targets),
                       msid_unambiguous=sum(len(ids)==1 for ids in links.values()),
                       msid_ambiguous=sum(len(ids)>1 for ids in links.values()))
    with state.transaction(8 * MIB):
        state.set('msid_resolution_done', True)


def select_metadata_candidates(state):
    """Necessary preconditions only; keep all raw rows for later audit/refiltering."""
    if state.get('metadata_selection_done'):
        return
    if not state.get('scan_done'):
        raise ValueError('Cannot select metadata before the full history scan completes')
    contract = policy.current(state)
    state.snapshot('metadata_selection', status='running')
    with state.transaction(16 * MIB):
        state.db.execute('DELETE FROM candidate_metrics')
        query = """INSERT INTO candidate_metrics
            SELECT l.user_id,COUNT(*),MIN(l.listened_at),MAX(l.listened_at),
                   COUNT(DISTINCT date(l.listened_at,'unixepoch')),0
            FROM listens l JOIN users u ON u.numeric_id=l.user_id
            WHERE u.status='eligible' AND l.recording_mbid IS NOT NULL GROUP BY l.user_id"""
        if policy.preference_or(contract):
            # All timestamps establish user activity, including unmapped/rejected
            # events. Do not discard a love-only item due to a count prefilter.
            query = query.replace('COUNT(*),MIN','SUM(l.recording_mbid IS NOT NULL),MIN').replace(' AND l.recording_mbid IS NOT NULL GROUP',' GROUP')
        state.db.execute(query)
        metric = '(last_at-first_at)/86400.0' if contract['activity_metric'] == 'span' else 'active_days'
        if policy.preference_or(contract):
            state.db.execute(f'UPDATE candidate_metrics SET passes=({metric}>?)',(contract['min_activity_days_exclusive'],))
        else:
            state.db.execute(f'UPDATE candidate_metrics SET passes=(mapped_listens>? AND {metric}>?)',
                             (contract['min_listens_exclusive'], contract['min_activity_days_exclusive']))
        # Every referenced recording is retained if any potentially qualified user
        # listened to it or loved it. No normalized evidence is deleted.
        query = """UPDATE recordings SET status='deferred_history'
          WHERE status='pending' AND mbid NOT IN (
            SELECT l.recording_mbid FROM listens l JOIN candidate_metrics m ON m.user_id=l.user_id
              WHERE m.passes=1 AND l.recording_mbid IS NOT NULL
            UNION
            SELECT f.recording_mbid FROM feedback f JOIN users u ON u.name=f.name
              JOIN candidate_metrics m ON m.user_id=u.numeric_id
              WHERE m.passes=1 AND f.score=1 AND f.recording_mbid IS NOT NULL)"""
        if contract.get('include_hates'):
            query = query.replace('f.score=1', 'f.score IN (1,-1)')
        state.db.execute(query)
        state.set('metadata_selection_done', True)
        state.bump_revision()
    state.snapshot('metadata_selection', users_history_candidates=state.db.execute('SELECT COUNT(*) FROM candidate_metrics WHERE passes=1').fetchone()[0],
                   recordings_deferred=state.db.execute("SELECT COUNT(*) FROM recordings WHERE status='deferred_history'").fetchone()[0])


def enrich(state, http, max_items=None, release_limit=10, wikidata=True):
    if state.get("metadata_done"):
        return True
    contract = policy.current(state)
    if policy.modern(contract):
        resolve_local_msids(state)
        select_metadata_candidates(state)
    handled = 0
    for table in ("recordings", "artists"):
        state.snapshot(table, status="running")
        while row := state.db.execute(f"SELECT mbid FROM {table} WHERE status='pending' ORDER BY mbid LIMIT 1").fetchone():
            requested = row["mbid"]
            state.progress(force=True, current_mbid=requested)
            if table == 'recordings':
                data = (recording(http, state, requested, release_limit, release_validation=contract['release_validation'])
                        if policy.modern(contract) else recording(http, state, requested, release_limit))
            else:
                data = artist(http, requested, wikidata)
            canonical = data.get("recording_mbid", requested) if table == "recordings" else requested
            with state.transaction(16 * MIB):
                if canonical != requested:
                    state.db.execute("INSERT INTO recordings VALUES (?,?,?) ON CONFLICT(mbid) DO UPDATE SET status=excluded.status,data=excluded.data", (canonical, "done", json.dumps(data, ensure_ascii=False)))
                    state.db.execute("UPDATE recordings SET status='redirect',data=? WHERE mbid=?", (json.dumps({"canonical_id": canonical}), requested))
                    state.db.execute("UPDATE listens SET recording_mbid=?,data=json_set(data,'$.recording_mbid',?) WHERE recording_mbid=?", (canonical, canonical, requested))
                    state.db.execute("UPDATE feedback SET recording_mbid=? WHERE recording_mbid=?", (canonical, requested))
                else:
                    state.db.execute(f"UPDATE {table} SET status='done',data=? WHERE mbid=?", (json.dumps(data, ensure_ascii=False), requested))
                if table == "recordings":
                    # A strict quality derivation cannot export a recording that
                    # already lacks required recording fields. Preserve its raw
                    # metadata but avoid artist API requests that cannot qualify it.
                    needed=True
                    if state.get('quality_derivation_policy'):
                        from .quality_spec import recording_missing
                        needed=not recording_missing(data)
                    if needed:state.db.executemany("INSERT OR IGNORE INTO artists(mbid) VALUES (?)", [(mid,) for mid in data.get("artist_mbids", [])])
                state.bump_revision()
            http.prune_cache()
            state.snapshot(table)
            handled += 1
            if max_items and handled >= max_items:
                state.snapshot(table, status="bounded_stop")
                return False
    with state.transaction(8 * MIB):
        state.set("metadata_done", True)
    return True


def match_listen(listen, record):
    if norm(listen.get("track_name")) != norm(record.get("title")):
        return False
    ids = listen.get("source_artist_mbids") or []
    if ids:
        return set(ids) == set(record.get("artist_mbids") or [])
    return bool(norm(listen.get("artist_name"))) and norm(listen["artist_name"]) == norm(record.get("artist_credit"))

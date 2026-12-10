"""Discover love-positive public accounts, then verify profile and numeric identity."""

from collections import Counter
from datetime import datetime, timezone
import json
import re
import tarfile
from urllib.parse import quote, unquote, urljoin, urlsplit

from bs4 import BeautifulSoup
import requests
import zstandard

from .dump import download_feedback
from .io import MIB, utcnow, sha
from . import policy


LB = "https://api.listenbrainz.org/1"
MB = "https://musicbrainz.org/ws/2"
UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.I)


class ProfileAccessTemporarilyUnavailable(requests.RequestException):
    """A verification interstitial is neither a profile nor missing user data."""


def valid_id(value):
    return value.lower() if isinstance(value, str) and UUID.fullmatch(value) else None


def timestamp(value):
    if isinstance(value, bool):
        raise ValueError("Boolean timestamp")
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, datetime):
        return int(value.replace(tzinfo=timezone.utc).timestamp()) if value.tzinfo is None else int(value.timestamp())
    if isinstance(value, str):
        return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp())
    raise ValueError("Unsupported timestamp")


def seed_users(state, http, source, max_feedback_mib=256, max_lines=None):
    if state.get("feedback_seed_done"):
        return True
    state.snapshot("feedback_download", status="running")
    path, digest = download_feedback(http, source, state.root, state.progress, max_feedback_mib * MIB)
    state.snapshot("feedback_users")
    cursor = state.get("feedback_seed_cursor", 0)
    ordinal, pending = 0, Counter()
    or_rule = policy.preference_or(policy.current(state))

    def commit():
        with state.transaction(8 * MIB):
            state.db.executemany("INSERT INTO users(name,seed_count) VALUES (?,?) ON CONFLICT(name) DO UPDATE SET seed_count=seed_count+excluded.seed_count", pending.items())
            state.set("feedback_seed_cursor", ordinal)
            state.set("feedback_source_sha256", digest)
            if pending:
                state.bump_revision()
        pending.clear()
        state.snapshot("feedback_users", feedback_rows_read=ordinal)

    with path.open("rb") as raw, zstandard.ZstdDecompressor(max_window_size=128 * MIB).stream_reader(raw) as decompressed:
        with tarfile.open(fileobj=decompressed, mode="r|") as archive:
            for member in archive:
                if not member.isfile() or not member.name.endswith(".json"):
                    continue
                stream = archive.extractfile(member)
                while True:
                    line = stream.readline(64 * 1024 + 1)
                    if not line:
                        break
                    if len(line) > 64 * 1024:
                        raise ValueError("Feedback row exceeds 64 KiB")
                    if not line.strip():
                        continue
                    ordinal += 1
                    if ordinal <= cursor:
                        if ordinal % 5000 == 0:
                            state.progress(feedback_resume_skipped_rows=ordinal)
                        continue
                    row = json.loads(line)
                    if not isinstance(row, dict) or "user_name" not in row or "feedback" not in row:
                        raise ValueError("Unsupported feedback dump schema; checkpoint preserved")
                    name = row["user_name"]
                    if (or_rule or row["feedback"] == 1) and isinstance(name, str) and 0 < len(name) <= 255:
                        pending[name] += 1
                    if ordinal % 5000 == 0:
                        commit()
                    state.progress(feedback_rows_read=ordinal)
                    if max_lines and ordinal - cursor >= max_lines:
                        commit()
                        state.snapshot("feedback_users", status="bounded_stop")
                        return False
    commit()
    with state.transaction(8 * MIB):
        state.set("feedback_seed_done", True)
    path.unlink()  # Checksum, usernames and cursor are committed before cleanup.
    state.snapshot("feedback_users", feedback_rows_read=ordinal)
    return True


def parse_profile(html, url):
    soup = BeautifulSoup(html, "html.parser")
    title = soup.title.get_text(" ", strip=True).casefold() if soup.title else ""
    if title == "verifying your browser":
        raise ProfileAccessTemporarilyUnavailable(
            f"MusicBrainz requested browser verification for {url}; account remains pending. "
            "Wait before retrying; if it persists, check access manually in a browser."
        )
    table = soup.select_one("table.profileinfo")
    if table is None:
        page = soup.select_one("#page")
        heading = page.find("h1") if page else None
        notice = page.find("h2", string="Blocked spam account") if page else None
        explanation = notice.find_next_sibling("p") if notice else None
        target = urlsplit(url)
        expected_name = unquote(target.path[len("/user/"):]) if target.path.startswith("/user/") else ""
        if (target.hostname == "musicbrainz.org" and expected_name and heading and
                heading.get_text(" ", strip=True).casefold() == expected_name.casefold() and explanation and
                explanation.get_text(" ", strip=True).startswith("This user was blocked and their profile is hidden")):
            return {"profile_unavailable_reason": "musicbrainz_blocked_spam_account", "profile_hidden": True}
        raise ValueError(f"MusicBrainz profile layout changed or response is not a profile; url={url}; title={title[:160]!r}")
    fields, places = {}, []
    for row in table.select("tr"):
        heading, value = row.find("th"), row.find("td")
        if heading is None or value is None:
            continue
        key = heading.get_text(" ", strip=True).rstrip(":").casefold()
        if key in ("age", "gender", "location"):
            fields[key] = value.get_text(" ", strip=True)
        if key == "location":
            places = [urljoin(url, a["href"]) for a in value.select("a[href]")]
    age = int(fields["age"]) if re.fullmatch(r"\d{1,3}", fields.get("age", "")) else None
    gender = fields.get("gender")
    if gender and gender.casefold() in ("not specified", "unknown", "n/a", "none", "-"):
        gender = None
    return {"age": age, "gender": gender, "location_links": places}


def profile_basics(http, name, data):
    # Most candidates have no public demographics. Check that cheap gate before
    # requesting their listen count, numeric identity or feedback.
    profile_url = "https://musicbrainz.org/user/" + quote(name, safe="")
    html, source = http.cached(profile_url, text=True, max_bytes=1_000_000)
    data["sources"].append(source)
    try:
        profile = parse_profile(html, profile_url)
    except ProfileAccessTemporarilyUnavailable:
        http.invalidate_cached(profile_url)
        raise
    data.update(profile)
    data["profile_url"] = profile_url
    data["profile_observed_at_utc"] = source["fetched_at_utc"]
    if profile.get("profile_unavailable_reason"):
        data["reason"] = profile["profile_unavailable_reason"]
        return "unavailable", None
    if profile["age"] is None or not profile["gender"] or not profile["location_links"]:
        data["reason"] = "public_demographic_field_missing"
        return "ineligible", None
    count, source = http.cached(f"{LB}/user/{quote(name, safe='')}/listen-count")
    data["sources"].append(source)
    data["api_listen_count"] = count["payload"]["count"]
    if type(data["api_listen_count"]) is not int:
        raise ValueError("Invalid API listen count schema")
    if data["api_listen_count"] <= 500:
        data["reason"] = "api_listen_count_not_over_500"
        return "ineligible", None
    area_id = valid_id(profile["location_links"][-1].rstrip("/").split("/")[-1])
    if not area_id:
        raise ValueError("Profile country link is not an area MBID")
    area, source = http.cached(f"{MB}/area/{area_id}", {"fmt": "json"})
    data["sources"].append(source)
    data["country"] = (area.get("iso-3166-1-codes") or [None])[0]
    data["country_area_mbid"] = area["id"]
    if not data["country"]:
        data["reason"] = "country_unresolved"
        return "ineligible", None
    # Read-only public frontend data route; does not modify the account.
    identity, source = http.cached(f"https://listenbrainz.org/user/{quote(name, safe='')}/stats/", method="POST")
    data["sources"].append(source)
    account = identity["user"]
    if account["name"].casefold() != name.casefold() or type(account["id"]) is not int or account["id"] <= 0:
        raise ValueError("Numeric account identity did not match username")
    numeric = account["id"]
    data["listenbrainz_numeric_id"] = numeric
    data["identity_evidence"] = {"username": account["name"], "numeric_id": numeric, "source": source}
    data["gender"] = data["gender"].casefold()
    return "eligible", numeric


def interaction_basics(http, name, data, contract, *, identity=None):
    """Only account identity and activity; never request a MusicBrainz profile."""
    # OR does not gate on live total count. The pinned history provides the
    # authoritative activity/count later; older contracts keep their API gate.
    if not contract.get('include_hates'):
        count, source = http.cached(f"{LB}/user/{quote(name, safe='')}/listen-count")
        data['sources'].append(source)
        total = count.get('payload', {}).get('count')
        if type(total) is not int or total < 0:
            raise ValueError('Invalid API listen count schema')
        data['api_listen_count'] = total
        if not policy.preference_or(contract) and total <= contract['min_listens_exclusive']:
            data['reason'] = 'api_listen_count_below_policy'
            return 'ineligible', None
    if contract.get('include_hates'):
        data['api_count_gate_semantics'] = 'Live count request omitted: OR eligibility and activity are evaluated from pinned history'
    elif policy.preference_or(contract):
        data['api_count_gate_semantics'] = 'Observed only; low listen count cannot reject love-only items'
    elif policy.per_user_recording(contract):
        data['api_count_gate_semantics'] = 'Necessary total-count prefilter only; final threshold is per user and canonical recording after cleaning'
    if identity is not None:
        if (identity.get('kind')!='publisher_dump_name_id_pair' or not isinstance(identity.get('username'),str)
                or identity['username'].casefold()!=name.casefold() or type(identity.get('numeric_id')) is not int
                or identity['numeric_id']<=0 or not isinstance(identity.get('source'),dict)):
            raise ValueError('Invalid bulk numeric identity evidence')
        account={'name':identity['username'],'id':identity['numeric_id']};source=identity['source']
        data['identity_collection']='publisher_dump_name_id_pair'
    else:
        result, source = http.cached(f"https://listenbrainz.org/user/{quote(name, safe='')}/stats/", method='POST')
        account = result.get('user') or {}
        data['identity_collection']='api_missing_identity'
    if (not isinstance(account.get('name'), str) or account['name'].casefold() != name.casefold()
            or type(account.get('id')) is not int or account['id'] <= 0):
        raise ValueError('Numeric account identity did not match username')
    data.update({'listenbrainz_numeric_id': account['id'], 'demographics_requested': False,
                 'identity_evidence': {'username': account['name'], 'numeric_id': account['id'], 'source': source}})
    data['sources'].append(source)
    return 'eligible', account['id']


def modern_profile_basics(http, name, data, contract, *, identity=None):
    """V4 adds public demographics without changing song/activity thresholds."""
    url = 'https://musicbrainz.org/user/' + quote(name, safe='')
    html, source = http.cached(url, text=True, max_bytes=1_000_000)
    data['sources'].append(source)
    try:
        profile = parse_profile(html, url)
    except ProfileAccessTemporarilyUnavailable:
        http.invalidate_cached(url)
        raise
    data.update(profile, profile_url=url, profile_observed_at_utc=source['fetched_at_utc'], demographics_requested=True)
    if profile.get('profile_unavailable_reason'):
        data['reason'] = profile['profile_unavailable_reason']
        return 'unavailable', None
    if profile['age'] is None or not profile['gender'] or not profile['location_links']:
        data['reason'] = 'public_demographic_field_missing'
        return 'ineligible', None
    area_id = valid_id(profile['location_links'][-1].rstrip('/').split('/')[-1])
    if not area_id:
        raise ValueError('Profile country link is not an area MBID')
    area, source = http.cached(f'{MB}/area/{area_id}', {'fmt': 'json'})
    if area.get('id') != area_id:
        raise ValueError('Profile country area identity mismatch')
    data['sources'].append(source)
    data.update(country=(area.get('iso-3166-1-codes') or [None])[0], country_area_mbid=area['id'])
    if not data['country']:
        data['reason'] = 'country_unresolved'
        return 'ineligible', None
    status, numeric = interaction_basics(http, name, data, contract,**({'identity':identity} if identity is not None else {}))
    data.update(demographics_requested=True, gender=data['gender'].casefold())
    return status, numeric


def collect_feedback(state, http, name, numeric, data):
    contract = policy.current(state)
    combined_key = 'feedback_cursor:all:' + name
    # Never reuse a score-specific offset in an unfiltered endpoint. Finish the
    # old method for any account that already has committed per-score evidence.
    separate_started = (state.get('feedback_cursor:' + name) is not None
                        or state.get('feedback_cursor:-1:' + name) is not None
                        or state.db.execute('SELECT 1 FROM feedback WHERE name=? LIMIT 1',(name,)).fetchone() is not None)
    combined = bool(contract.get('include_hates')) and (state.get(combined_key) is not None or not separate_started)
    if combined:
        collect_feedback_combined(state, http, name, numeric, data)
        data['feedback_collection_method'] = 'combined-scores-v1'
    else:
        for score in contract.get('feedback_scores', [1]):
            collect_feedback_score(state, http, name, numeric, data, score, modern=bool(contract.get('include_hates')))
        data['feedback_collection_method'] = 'separate-score-cursors'
    loved = state.db.execute('SELECT COUNT(DISTINCT recording_mbid) FROM feedback WHERE name=? AND score=1', (name,)).fetchone()[0]
    data['distinct_loved_recordings_with_mbid'] = loved
    data['distinct_positive_feedback_entities'] = state.db.execute('SELECT COUNT(*) FROM feedback WHERE name=? AND score=1', (name,)).fetchone()[0]
    if contract.get('include_hates'):
        data['negative_feedback_entities'] = state.db.execute('SELECT COUNT(*) FROM feedback WHERE name=? AND score=-1', (name,)).fetchone()[0]
        data['feedback_scores_requested'] = [1,-1]
    data['feedback_pagination_semantics'] = 'Live API with per-page observation times; not an atomic snapshot'
    return loved


def store_feedback_rows(state, rows, name, numeric, source, allowed_scores, *, strict=False):
    """Caller owns the page/cursor transaction; all scores share one validator."""
    counters = {}
    if strict:
        for score, key in ((1,'feedback_loves_stored'),(-1,'feedback_hates_stored')):
            total = state.get(key)
            if total is None:
                total = state.db.execute('SELECT COUNT(*) FROM feedback WHERE score=?',(score,)).fetchone()[0]
            before = state.db.execute('SELECT COUNT(*) FROM feedback WHERE name=? AND score=?',(name,score)).fetchone()[0]
            counters[score] = (key,total,before)
    for item in rows:
        owner = item.get('user_id')
        if owner is not None and not ((isinstance(owner,str) and owner.casefold()==name.casefold()) or
                                      (type(owner) is int and owner==numeric)):
            raise ValueError('Feedback owner did not match the requested account')
        score = item.get('score')
        if strict and (type(score) is not int or score not in allowed_scores):
            raise ValueError('Feedback score did not match requested love/hate filter')
        if score not in (1,-1) or score not in allowed_scores:
            continue  # Neutral observations do not become negative training labels.
        mid,msid = valid_id(item.get('recording_mbid')),valid_id(item.get('recording_msid'))
        if not mid and not msid and not strict:
            continue
        ident = 'mbid:'+mid if mid else 'msid:'+msid if msid else 'unresolved:'+sha(json.dumps(item,sort_keys=True).encode())
        if score == -1:
            ident = '-1:' + ident
        created = timestamp(item['created'])
        state.db.execute('''INSERT INTO feedback VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(name,ident) DO UPDATE SET data=excluded.data,created=excluded.created,
            recording_msid=excluded.recording_msid,recording_mbid=excluded.recording_mbid,score=excluded.score
            WHERE feedback.created IS NOT excluded.created OR feedback.recording_msid IS NOT excluded.recording_msid
               OR feedback.recording_mbid IS NOT excluded.recording_mbid OR feedback.score IS NOT excluded.score''',
            (name,ident,mid,msid,score,created,json.dumps({**item,'source':source},ensure_ascii=False)))
    for score,(key,total,before) in counters.items():
        after = state.db.execute('SELECT COUNT(*) FROM feedback WHERE name=? AND score=?',(name,score)).fetchone()[0]
        state.set(key,total+after-before)


def collect_feedback_combined(state,http,name,numeric,data):
    key = 'feedback_cursor:all:' + name
    cursor = state.get(key,{'offset':0,'total':None,'sources':[],'page_size':1000})
    offset,total,sources = cursor['offset'],cursor['total'],cursor['sources']
    page_size = cursor.get('page_size',1000)
    if type(offset) is not int or offset<0 or not isinstance(sources,list) or page_size not in (200,1000):
        raise ValueError('Invalid combined feedback checkpoint')
    while total is None or offset<total:
        try:
            page,source = http.cached(f"{LB}/feedback/user/{quote(name,safe='')}/get-feedback",
                                     {'count':page_size,'offset':offset,'metadata':'true'})
        except ValueError as error:
            if page_size!=1000 or 'Refusing response larger' not in str(error):
                raise
            page_size = 200  # Same uncommitted offset; never truncate rich rows.
            continue
        rows,new_total,owner = page.get('feedback'),page.get('total_count'),page.get('user_name',name)
        if (not isinstance(rows,list) or type(new_total) is not int or new_total<0 or
                not isinstance(owner,str) or owner.casefold()!=name.casefold() or offset+len(rows)>new_total):
            raise ValueError('Combined feedback schema, owner or pagination mismatch')
        if total is not None and total!=new_total:
            raise ValueError('Feedback total changed between pages; checkpoint retained for source review')
        total = new_total
        if not rows and offset<total:
            raise ValueError('Feedback pagination stopped before total_count')
        with state.transaction(8*MIB):
            store_feedback_rows(state,rows,name,numeric,source,(1,-1,0),strict=True)
            offset += len(rows)
            sources.append(source)
            state.set(key,{'offset':offset,'total':total,'sources':sources,'page_size':page_size})
            state.bump_revision()
        http.prune_cache(128*MIB)
        state.progress(force=True,feedback_user=name,feedback_score='combined',feedback_items_read=offset,feedback_items_total=total)
    data['sources'].extend(sources)


def collect_feedback_score(state, http, name, numeric, data, score, *, modern=False):
    key = ('feedback_cursor:' if score == 1 else 'feedback_cursor:-1:') + name
    cursor = state.get(key, {"offset": 0, "total": None, "sources": []})
    offset, total, sources = cursor["offset"], cursor["total"], cursor["sources"]
    if type(offset) is not int or offset < 0 or not isinstance(sources, list):
        raise ValueError("Invalid feedback checkpoint")
    while total is None or offset < total:
        # Keep source names for stale negative MBIDs without an extra lookup.
        page, source = http.cached(f"{LB}/feedback/user/{quote(name, safe='')}/get-feedback",
            {"score": score, "count": 200 if modern and score == -1 else 1000,
             "offset": offset, "metadata": "true" if modern and score == -1 else "false"})
        rows = page.get("feedback", [])
        new_total = page.get("total_count")
        if type(new_total) is not int or new_total < 0 or not isinstance(rows, list):
            raise ValueError("Feedback schema changed")
        if modern and total is not None and new_total != total:
            raise ValueError('Feedback total changed between pages; checkpoint retained for source review')
        total = new_total
        page_owner = page.get('user_name', name)
        if modern and (offset + len(rows) > total or not isinstance(page_owner, str) or page_owner.casefold() != name.casefold()):
            raise ValueError('Feedback pagination/owner mismatch')
        if not rows and offset < total:
            raise ValueError("Feedback pagination stopped before total_count")
        sources.append(source)
        with state.transaction(8 * MIB):
            store_feedback_rows(state,rows,name,numeric,source,(score,),strict=modern)
            offset += len(rows)
            state.set(key, {"offset": offset, "total": total, "sources": sources})
            state.bump_revision()
        http.prune_cache(128*MIB)
        state.progress(force=True, feedback_user=name, feedback_score=score, feedback_items_read=offset, feedback_items_total=total)
    data["sources"].extend(sources)


def prepare_profiles(state, http, max_users=None):
    if state.get("profiles_done"):
        return True
    contract = policy.current(state)
    new_mode = policy.modern(contract)
    phase = 'candidates' if contract['mode'] == 'interactions' else 'profiles'
    seed_minimum = 1 if new_mode else 2
    state.snapshot(phase, status="running")
    checked = 0
    while True:
        user = state.db.execute("SELECT name FROM users WHERE status='pending' AND seed_count>=? ORDER BY name LIMIT 1", (seed_minimum,)).fetchone()
        if user is None:
            with state.transaction(8 * MIB):
                state.db.execute("UPDATE users SET status='insufficient_seed_feedback' WHERE status='pending' AND seed_count<?", (seed_minimum,))
                state.set("profiles_done", True)
                state.bump_revision()
            state.snapshot(phase)
            return True
        name = user["name"]
        state.progress(force=True, current_user=name, feedback_user=None, feedback_items_read=None, feedback_items_total=None)
        data = {"user_id": name, "checked_at_utc": utcnow(), "sources": []}
        status, numeric = "ineligible", None
        try:
            status, numeric = (modern_profile_basics(http, name, data, contract) if contract.get('include_hates') and contract['mode'] == 'demographic' else
                               interaction_basics(http, name, data, contract) if new_mode else profile_basics(http, name, data))
            if status == "eligible":
                count = collect_feedback(state, http, name, numeric, data)
                preliminary_loves = data['distinct_positive_feedback_entities'] if new_mode else count
                status = "eligible" if preliminary_loves >= contract['min_distinct_loves_inclusive'] else "ineligible"
                data["reason"] = (("identity_and_feedback_observed_no_item_gate_yet" if policy.preference_or(contract) else "activity_and_love_gate_passed" if new_mode else "profile_and_love_gate_passed")
                                  if status == "eligible" else
                                  ('insufficient_distinct_feedback_entities' if new_mode else 'fewer_than_two_distinct_mapped_loves'))
        except requests.HTTPError as error:
            if error.response is None or error.response.status_code not in (404, 410):
                raise
            status = "unavailable"
            data["reason"] = f"public_account_or_profile_http_{error.response.status_code}"
        with state.transaction(8 * MIB):
            state.db.execute("UPDATE users SET status=?,numeric_id=?,data=? WHERE name=?", (status, numeric, json.dumps(data, ensure_ascii=False), name))
            state.db.execute("DELETE FROM meta WHERE key=?", ("feedback_cursor:" + name,))
            state.db.execute("DELETE FROM meta WHERE key=?", ("feedback_cursor:-1:" + name,))
            state.db.execute("DELETE FROM meta WHERE key=?", ("feedback_cursor:all:" + name,))
            state.bump_revision()
        http.prune_cache()
        state.snapshot(phase, current_user=name)
        checked += 1
        if max_users and checked >= max_users:
            state.snapshot(phase, status="bounded_stop")
            return False

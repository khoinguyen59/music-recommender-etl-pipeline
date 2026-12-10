"""Publish a checked generation last; preserve the previous published dataset on error."""

from collections import Counter
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import shutil
import uuid
import re

from .io import MIB, atomic_json, atomic_bytes, utcnow
from .metadata import match_listen
from . import policy


TABLES = ("users", "users-all-candidates", "listens", "listens-all-mapped", "feedback", "recordings", "artists")
PREFERENCE_TABLES = TABLES + ('preferences',)
HATE_TABLES = PREFERENCE_TABLES + ('hates', 'listens-hated', 'hate-audit', 'hate-user-coverage')
FLAG_DEFINITIONS = {
    'is_loved':'True only when positive feedback (score=1) by this user resolves to this recording.',
    'is_high_frequency':'True when this user has >500 cleaned mapped listens of this canonical recording (or the pinned threshold).',
    'selection_reason':{'love_only':'Love observed; listen count <= threshold.',
                        'high_frequency_only':'Listen count > threshold; no positive feedback observed.',
                        'both':'Love observed AND listen count > threshold.'},
    'observed_feedback_score':'1 for observed love, null otherwise. Null does NOT mean 0, -1, or verified absence of all feedback.',
    'user_recording_listen_count':'All clean mapped events in the pinned snapshot, after deduplication and canonical recording redirects.',
    'activity_history':'User first/last timestamps come from ALL collected snapshot listens before filtering songs or mapping.',
}
PREFERENCES_README = '''# Bộ dữ liệu yêu thích — quy tắc OR

Giữ bài khi: (feedback của chính user có score = 1) HOẶC (user nghe bản thu đó hơn 500 lần hợp lệ).
Mapping recording/nghệ sĩ vẫn bắt buộc. Không có trần 500 lượt; giữ mọi lượt hợp lệ của bài được chọn.

| selection_reason | is_loved | is_high_frequency | Nghĩa |
| --- | --- | --- | --- |
| love_only | true | false | Có love; số lượt nghe <=500 |
| high_frequency_only | false | true | >500 lượt; chưa quan sát love |
| both | true | true | Có love và >500 lượt |

Ngưỡng thực tế nằm trong manifest.source_plan.policy.min_listens_exclusive (mặc định 500).
observed_feedback_score là 1 hoặc null; null không phải 0/-1. Collector chỉ yêu cầu feedback dương,
nên không kết luận bài không có đánh giá hoặc không bị hate chỉ từ is_loved=false.

preferences.jsonl là bảng một dòng/user–canonical recording, gồm cờ và số lượt.
listens.jsonl là từng sự kiện nghe thật của bài được giữ; feedback.jsonl là love đã nối metadata.
Love không có sự kiện trong listens snapshot vẫn có thể nằm ở preferences/feedback với count=0;
không có lượt nghe giả. Ba bảng cùng nối recordings.jsonl bằng recording_mbid, rồi artist_mbids nối artists.jsonl.
users.jsonl chứa khoảng hoạt động: history_first_listened_at đến history_last_listened_at
trên TẤT CẢ lịch sử đã thu trong snapshot, trước lọc bài; yêu cầu >60 ngày mặc định.
retained_history_span_days chỉ mô tả lượt giữ lại, không dùng cho điều kiện hoạt động của policy này.
Không còn điều kiện user phải love ít nhất hai bài; user cần >=1 bài đạt OR và đạt khoảng hoạt động.

available cho phép descriptor thiếu được ghi null/[]; complete yêu cầu đủ trường theo policy.
Nguồn feedback và lịch sử có mốc quan sát khác nhau. Phạm vi user là các tài khoản xuất hiện
trong feedback dump đã ghim, không phải mọi tài khoản ListenBrainz; không yêu cầu nhân khẩu học.
Xem field_definitions, source_plan, mapping_evidence và checksum trong manifest.json.
'''

HATE_README = '''# Music recommendation data — love, nghe nhiều và hate

User phải có khoảng từ lượt đầu đến lượt cuối >60 ngày, tính trên TOÀN BỘ lịch sử đã thu
trước khi lọc bài hoặc mapping, và có ít nhất một bài đạt điều kiện dương bên dưới.
Không yêu cầu tổng lượt của user >500 hoặc ít nhất hai love. Ngưỡng chính xác nằm trong policy.

preferences.jsonl là các cặp user–bản thu dương: love (score=1) HOẶC chính user nghe >500 lần
hợp lệ sau làm sạch và gộp redirect. Giữ mọi lượt hợp lệ, không cắt lịch sử ở 500 dòng.
is_loved / is_high_frequency / selection_reason lần lượt phân biệt love_only,
high_frequency_only và both. observed_feedback_score trên preference dương là 1 hoặc null;
null không có nghĩa score=0, không có nghĩa hate hoặc xác nhận chưa đánh giá.

Hate là phản hồi score=-1 thật của những user đạt điều kiện, không áp ngưỡng >500 cho bài hate:
- feedback.jsonl gồm cả love và hate đã nối metadata; lọc theo score/feedback_label.
- hates.jsonl: một dòng/user–canonical recording, is_hated=true, score=-1,
  feedback_label=hate và selection_reason=explicit_hate. Gộp trùng ID lấy created mới nhất.
- listens.jsonl: sự kiện nghe thật của bài dương; listens-hated.jsonl: sự kiện thật của bài hate.
  Không có lượt trong snapshot vẫn giữ feedback với count=0, không tạo lượt giả.
  Hai bảng có thể giao nhau khi cùng cặp có love và hate ở những mốc quan sát khác nhau.
- hate-audit.jsonl: mọi hate nguồn của user đạt điều kiện, cả dòng chưa mapping được.
- hate-user-coverage.jsonl: đủ user đạt điều kiện, kể cả observed_hate_rows=0;
  0 nghĩa chưa quan sát hate trong nguồn đã hỏi, không phải thích hoặc negative sampling.
- also_in_positive_preferences cảnh báo cặp hate cũng có trong tập dương. Không tự áp
  một nhãn cho cả lịch sử. feedback_applies_at_listen_time=not_assumed.

Nối recording_mbid với recordings.jsonl rồi artist_mbids với artists.jsonl. Chỉ nhận recording
và nghệ sĩ có thật; lượt nghe còn phải khớp tên bản thu/nghệ sĩ nguồn. MSID chỉ được nối bằng
bằng chứng duy nhất trong cùng user đã qua kiểm tra, không đoán fuzzy theo tên.
Metadata available để null/[] khi nguồn thiếu genre/tag/ngày/MSID; không bịa dữ liệu.
complete là tùy chọn nghiêm ngặt hơn. Release relation dùng phương pháp ghi trong manifest.
User country/gender/age (nếu mode demographic) là hồ sơ công khai tự khai ở lúc quan sát;
country/gender trong artists là của nghệ sĩ. Không dùng quốc gia để xác định ngôn ngữ nhạc.

Phạm vi là user được phát hiện trong feedback dump đã ghim, không phải mọi tài khoản ListenBrainz.
Dump lịch sử và các trang API feedback/hồ sơ có thời điểm riêng; không phải snapshot nguyên tử.
Giới hạn dung lượng là điểm dừng an toàn, không bảo đảm toàn nguồn vừa trong SQLite quota.
Manifest chứa policy, nguồn, trạng thái chất lượng, định nghĩa trường và SHA-256 từng file.
https://listenbrainz.readthedocs.io/en/latest/users/api/recordings.html
'''


class JsonLines:
    def __init__(self, path, budget):
        self.path, self.budget = path, budget
        self.stream = path.open("wb", buffering=0)
        self.buffer = bytearray()
        self.digest = hashlib.sha256()
        self.rows = 0

    def add(self, value):
        line = (json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        if self.buffer and len(self.buffer) + len(line) > MIB:
            self.flush()
        if len(line) > 4 * MIB:
            raise ValueError("Export row exceeds 4 MiB")
        self.buffer.extend(line)
        self.rows += 1

    def flush(self):
        if self.buffer:
            self.budget.check(len(self.buffer))
            remaining = memoryview(self.buffer)
            while remaining:
                written = self.stream.write(remaining)
                if not written:
                    raise OSError("Export write made no progress")
                remaining = remaining[written:]
            del remaining
            self.digest.update(self.buffer)
            self.buffer.clear()

    def close(self):
        if self.stream.closed:
            return
        self.flush()
        os.fsync(self.stream.fileno())
        self.stream.close()


def check_manifest(path, expected_signature=None):
    path = Path(path).resolve()
    manifest = json.loads(path.read_text(encoding="utf-8"))
    tables = HATE_TABLES if manifest.get('version') == 4 else PREFERENCE_TABLES if manifest.get('version') == 3 else TABLES
    if manifest.get("version") not in (2,3,4) or set(manifest.get("files", {})) != {name + ".jsonl" for name in tables}:
        raise ValueError("Export manifest is incomplete or has an unsupported version")
    if expected_signature is not None and manifest.get("input_signature") != expected_signature:
        raise ValueError("Export input revision differs; use export --rebuild for changed input")
    for name, expected in manifest["files"].items():
        file = (path.parent / name).resolve()
        if file.parent != path.parent:
            raise ValueError("Manifest path leaves the export directory")
        digest, rows = hashlib.sha256(), 0
        with file.open("rb") as stream:
            for line in stream:
                digest.update(line)
                value = json.loads(line)
                if not isinstance(value, dict):
                    raise ValueError("Export contains a non-object row")
                rows += 1
        if digest.hexdigest() != expected["sha256"] or rows != expected["rows"] or file.stat().st_size != expected["bytes"]:
            raise ValueError(f"Export checksum/count mismatch: {name}")
    if manifest["files"]["users.jsonl"]["rows"] != manifest["users_qualified"]:
        raise ValueError("Qualified user count differs from users.jsonl")
    if manifest.get('version') in (3,4):
        info = manifest.get('documentation') or {}
        if info.get('file') != 'README.md':
            raise ValueError('Preferences dataset is missing its portable field documentation')
        readme=path.parent/'README.md'
        content=readme.read_bytes()
        if len(content)!=info['bytes'] or hashlib.sha256(content).hexdigest()!=info['sha256']:
            raise ValueError('Preferences README checksum mismatch')
    return manifest


def generation_paths(state, token):
    if not re.fullmatch(r"[0-9a-f]{32}", token):
        raise ValueError("Invalid owned export generation token")
    parent = (state.root / "exports").resolve()
    paths = [parent / (".building-" + token), parent / token]
    if any(p.resolve().parent != parent or p.is_symlink() for p in paths):
        raise ValueError("Export generation path leaves the intended directory")
    return paths


def finish_publication(state, manifest_path, result):
    relative = manifest_path.relative_to(state.root).as_posix()
    atomic_json(state.root / "LATEST.json", {"manifest": relative}, state.budget)
    with state.transaction(256 * 1024):
        state.set("published_manifest", relative)
        state.set("export_attempt", None)
    state.snapshot("complete", status="complete", users_qualified=result["users_qualified"], published_manifest=relative, last_error=None)
    return result


def recover_attempt(state, signature):
    attempt = state.get("export_attempt")
    if not attempt:
        return None
    building, final = generation_paths(state, attempt["token"])
    candidate = final if final.exists() else building
    if candidate.exists() and attempt.get("input_signature") == signature:
        try:
            result = check_manifest(candidate / "manifest.json", signature)
        except (OSError, ValueError, KeyError):
            result = None
        if result is not None:
            if candidate == building:
                os.replace(building, final)
            return finish_publication(state, final / "manifest.json", result)
    # Delete only an owned, unfinished attempt, never the published dataset.
    published = state.get("published_manifest")
    pointer = state.root / "LATEST.json"
    latest = json.loads(pointer.read_text(encoding="utf-8")).get("manifest") if pointer.exists() else None
    for path in (building, final):
        relative = (path / "manifest.json").relative_to(state.root).as_posix()
        if path.exists():
            if relative in (published, latest):
                raise ValueError("An attempted export is published but invalid; refusing to delete it")
            shutil.rmtree(path)
    with state.transaction(256 * 1024):
        state.set("export_attempt", None)
    return None


def publish(state, force=False):
    if not state.get("scan_done") or not state.get("metadata_done") or not state.get("profiles_done"):
        raise ValueError("Full scan and metadata tasks must finish before publishing a final dataset")
    contract = policy.current(state)
    new_mode = policy.modern(contract)
    include_hates = bool(contract.get('include_hates'))
    available = new_mode and contract['metadata_policy'] == 'available'
    accepted = 'mapped' if available else 'complete'
    pair_scope = policy.per_user_recording(contract)
    or_rule = policy.preference_or(contract)
    signature = state.input_signature()
    recovered = recover_attempt(state, signature)
    if recovered is not None:
        return recovered
    previous = state.get("published_manifest")
    pointer = state.root / "LATEST.json"
    if pointer.exists() and not force:
        previous = json.loads(pointer.read_text(encoding="utf-8"))["manifest"]
    if previous and not force:
        target = (state.root / previous).resolve()
        if not target.is_relative_to((state.root / "exports").resolve()):
            raise ValueError("Published export pointer leaves the state directory")
        result = check_manifest(target, signature)
        return finish_publication(state, target, result)
    state.snapshot("export", status="running")

    @lru_cache(maxsize=512)
    def get_artist(mid):
        row = state.db.execute("SELECT data FROM artists WHERE mbid=? AND status='done'", (mid,)).fetchone()
        return json.loads(row[0]) if row else {}

    @lru_cache(maxsize=512)
    def get_record(mid):
        row = state.db.execute("SELECT data,status FROM recordings WHERE mbid=?", (mid,)).fetchone()
        if row and row['status'] == 'done':
            return json.loads(row['data'])
        return {'lookup_status': 'deferred_history'} if row and row['status'] == 'deferred_history' else {}

    def complete_record(rec):
        return rec.get("metadata_complete") and bool(rec.get("artist_mbids")) and all(get_artist(a).get("core_complete") for a in rec["artist_mbids"])

    def linked_record(rec):
        # Optional descriptors do not gate a valid entity join. Every credited
        # artist must resolve, so accepted events cannot point to absent artists.
        return (all(rec.get(k) for k in ('recording_mbid', 'title', 'artist_credit', 'artist_mbids'))
                and all(get_artist(mid).get('name') for mid in rec['artist_mbids']))

    def quality(listen):
        mid = listen.get("recording_mbid")
        if not mid:
            return "unmapped"
        rec = get_record(mid)
        if rec.get('lookup_status') == 'deferred_history':
            return 'metadata_deferred_history'
        if not rec or rec.get("lookup_status") == "not_found":
            return "recording_not_found"
        if not match_listen(listen, rec):
            return "mapping_metadata_conflict"
        fields = (("user_id", "recording_mbid", "listened_at", "track_name", "artist_name") if available else
                  ("user_id", "recording_mbid", "recording_msid", "listened_at", "track_name", "artist_name", "release_name"))
        if any(listen.get(f) is None or listen.get(f) == "" for f in fields):
            return "listen_field_missing"
        if available:
            return 'mapped' if linked_record(rec) else 'artist_or_recording_core_missing'
        return "complete" if complete_record(rec) else "metadata_incomplete"

    @lru_cache(maxsize=512)
    def verified_msid_evidence(name, msid, mid):
        # A link we derived must have a source-mapped listen that survived the
        # same quality checks; an unverified or circular derived link is not proof.
        for row in state.db.execute("""SELECT l.data FROM listens l JOIN users u ON u.numeric_id=l.user_id
                WHERE u.name=? AND l.recording_mbid=? AND json_extract(l.data,'$.recording_msid')=?
                  AND json_extract(l.data,'$.source_recording_mbid') IS NOT NULL""", (name,mid,msid)):
            if quality(json.loads(row[0])) == accepted:
                return True
        return False

    def complete_feedback(name, score=1):
        selected = None
        for row in state.db.execute("SELECT * FROM feedback WHERE name=? AND score=? ORDER BY recording_mbid,created DESC", (name,score)):
            mid = row["recording_mbid"]
            if mid == selected:
                continue
            rec = get_record(mid)
            evidence = json.loads(row['data'])
            if (new_mode and evidence.get('mapping_resolution') == 'same_user_unique_msid'
                    and not verified_msid_evidence(name,row['recording_msid'],mid)):
                continue
            if (mid and (available or row["recording_msid"]) and row["created"] is not None
                    and (linked_record(rec) if available else complete_record(rec))):
                selected = mid
                item = {"user_id": name, "recording_mbid": mid, "recording_msid": row["recording_msid"],
                        "score": score, "created": row["created"], "source": evidence["source"]}
                if new_mode:
                    item.update(mapping_validation='feedback_mbid_resolves_to_recording_and_artists',
                                source_recording_mbid=evidence.get('recording_mbid'),
                                mapping_resolution=evidence.get('mapping_resolution', 'feedback_recording_mbid'),
                                missing_fields=['recording_msid'] if not row['recording_msid'] else [])
                yield item

    @lru_cache(maxsize=128)
    def negative_feedback(name):
        return {item['recording_mbid']: item for item in complete_feedback(name, -1)}

    profiles, qualified = [], set()
    if pair_scope:
        with state.transaction(8*MIB):
            state.db.execute('DELETE FROM retained_pairs')
            if or_rule:
                state.db.execute('DELETE FROM user_preferences')
    for user in state.db.execute("SELECT * FROM users WHERE status='eligible' ORDER BY numeric_id"):
        profile = json.loads(user["data"])
        counts, raw_first, raw_last, first, last = Counter(), None, None, None, None
        active_dates = set()
        raw_active_dates = set()
        pair_counts = Counter()
        for row in state.db.execute("SELECT data FROM listens WHERE user_id=? ORDER BY listened_at", (user["numeric_id"],)):
            listen = json.loads(row[0])
            status = quality(listen)
            counts[status] += 1
            at = listen["listened_at"]
            raw_first = at if raw_first is None else min(raw_first, at)
            raw_last = at if raw_last is None else max(raw_last, at)
            if or_rule:
                raw_active_dates.add(at//86400)
            if status == accepted:
                pair_counts[listen['recording_mbid']] += 1
                first = at if first is None else min(first, at)
                last = at if last is None else max(last, at)
                active_dates.add(at // 86400)
        mapped_before_pair_filter = counts[accepted]
        passing_pairs = {mid:n for mid,n in pair_counts.items() if n > contract['min_listens_exclusive']}
        user_loves = {item['recording_mbid']:item for item in complete_feedback(user['name'])} if or_rule else {}
        if or_rule:
            # Include loved recordings even with zero historical listens in this
            # snapshot: preferences/feedback expose them without fake events.
            passing_pairs.update({mid:pair_counts.get(mid,0) for mid in user_loves})
        if pair_scope:
            # Count after mapping/quality and canonical redirect, then retain all
            # events of passing pairs. No top-500 truncation is ever applied.
            with state.transaction(8*MIB):
                state.db.executemany('INSERT INTO retained_pairs VALUES (?,?,?)',
                    [(user['numeric_id'],mid,n) for mid,n in passing_pairs.items()])
                if or_rule:
                    items=[]
                    for mid,n in sorted(passing_pairs.items()):
                        loved = mid in user_loves
                        frequent = n > contract['min_listens_exclusive']
                        value={'user_id':user['name'],'listenbrainz_numeric_id':user['numeric_id'],
                               'recording_mbid':mid,'user_recording_listen_count':n,
                               'is_loved':loved,'is_high_frequency':frequent,
                               'selection_reason':'both' if loved and frequent else 'love_only' if loved else 'high_frequency_only',
                               'selection_rule':'love-or-frequent','listen_threshold_exclusive':contract['min_listens_exclusive'],
                               'observed_feedback_score':1 if loved else None,
                               'feedback_status':'love_observed' if loved else 'no_positive_feedback_observed',
                               'count_scope':'cleaned events in pinned listens snapshot',
                               'feedback_source':user_loves[mid]['source'] if loved else None}
                        items.append((user['numeric_id'],mid,json.dumps(value,ensure_ascii=False)))
                    state.db.executemany('INSERT INTO user_preferences VALUES (?,?,?)',items)
            retained = sum(passing_pairs.values())
            counts['not_selected_by_preference_rule' if or_rule else 'below_user_recording_threshold'] = counts[accepted]-retained
            counts[accepted] = retained
            first, last, active_dates = None, None, set()
            for row in state.db.execute('SELECT data FROM listens WHERE user_id=? ORDER BY listened_at',(user['numeric_id'],)):
                listen = json.loads(row[0])
                if listen.get('recording_mbid') not in passing_pairs or quality(listen) != accepted:
                    continue
                at = listen['listened_at']
                first = at if first is None else min(first,at)
                last = at if last is None else max(last,at)
                active_dates.add(at//86400)
        love_count = sum(1 for _ in complete_feedback(user["name"]))
        span = (last - first) / 86400 if first is not None else 0
        raw_span = (raw_last-raw_first)/86400 if raw_first is not None else 0
        demographics = profile.get("age") is not None and bool(profile.get("gender")) and bool(profile.get("country")) and profile.get("listenbrainz_numeric_id") == user["numeric_id"]
        activity = span if contract['activity_metric'] == 'span' else len(active_dates)
        if or_rule:
            activity = raw_span if contract['activity_metric']=='span' else len(raw_active_dates)
        listen_gate = bool(passing_pairs) if pair_scope else counts[accepted] > contract['min_listens_exclusive']
        passed = bool((contract['mode'] != 'demographic' or demographics) and listen_gate
                      and activity > contract['min_activity_days_exclusive']
                      and love_count >= contract['min_distinct_loves_inclusive'])
        stats = {"listen_quality_counts": dict(counts), "complete_listens": counts["complete"],
                        "complete_history_span_days": span, "distinct_complete_loved_recordings": love_count,
                        "qualified": passed, "snapshot_history_scanned": True,
                        "span_definition": "UTC first-to-last retained listen, not distinct active days",
                        "age_semantics": "Public age at profile observation, not age at historical listening time"}
        if new_mode:
            stats = {'listen_quality_counts': dict(counts), 'retained_listens': counts[accepted],
                     'retained_history_span_days': span, 'retained_active_days_utc': len(active_dates),
                     'distinct_retained_loved_recordings': love_count, 'qualified': passed,
                     'snapshot_history_scanned': True, 'demographics_required': contract['mode'] == 'demographic',
                     'activity_metric': contract['activity_metric'], 'policy': contract,
                     'span_definition': 'UTC first-to-last retained listen; active_days is a separate count'}
            if pair_scope:
                stats.update(listen_threshold_scope='user-recording',
                             mapped_listens_before_pair_filter=mapped_before_pair_filter,
                             retained_user_recording_pairs=len(passing_pairs))
            if or_rule:
                stats.update(activity_history='all-before-item-filter',history_first_listened_at=raw_first,
                             history_last_listened_at=raw_last,history_span_days=raw_span,
                             history_active_days_utc=len(raw_active_dates),selection_rule='love-or-frequent',
                             span_definition='Qualification uses first-to-last of ALL collected snapshot listens before item filtering',
                             preferred_recordings=len(passing_pairs),
                             selection_reason_counts=dict(Counter('both' if mid in user_loves and n>contract['min_listens_exclusive'] else
                                                                  'love_only' if mid in user_loves else 'high_frequency_only'
                                                                  for mid,n in passing_pairs.items())))
        profiles.append((user["name"], stats))
        if passed:
            qualified.add(user["numeric_id"])
        state.progress(current_user=user["name"], users_qualified=len(qualified))

    exports = state.root / "exports"
    exports.mkdir(exist_ok=True)
    token = uuid.uuid4().hex
    building, final = generation_paths(state, token)
    with state.transaction(256 * 1024):
        state.set("export_attempt", {"token": token, "input_signature": signature})
    writers = {}
    totals = Counter()
    hate_counts = Counter()
    @lru_cache(maxsize=1024)
    def preference(uid,mid):
        row = state.db.execute('SELECT data FROM user_preferences WHERE user_id=? AND recording_mbid=?',(uid,mid)).fetchone()
        return json.loads(row[0]) if row else None
    @lru_cache(maxsize=1024)
    def retained_pair_count(uid,mid):
        row = state.db.execute('SELECT listen_count FROM retained_pairs WHERE user_id=? AND recording_mbid=?',(uid,mid)).fetchone()
        return row[0] if row else 0
    try:
        building.mkdir()
        for name in HATE_TABLES if include_hates else PREFERENCE_TABLES if or_rule else TABLES:
            writers[name] = JsonLines(building / (name + ".jsonl"), state.budget)
        for name, stats in profiles:
            profile = {**json.loads(state.db.execute("SELECT data FROM users WHERE name=?", (name,)).fetchone()[0]), **stats}
            writers["users-all-candidates"].add(profile)
            if profile["qualified"]:
                writers["users"].add(profile)
        for row in state.db.execute("SELECT user_id,data FROM listens ORDER BY user_id,listened_at,event_key"):
            listen = json.loads(row["data"])
            status = quality(listen)
            mapping_status = status
            pair_count = retained_pair_count(row['user_id'],listen.get('recording_mbid')) if pair_scope else None
            selected = preference(row['user_id'],listen.get('recording_mbid')) if or_rule else None
            if pair_scope and status == accepted and (selected is None if or_rule else not pair_count):
                status = 'not_selected_by_preference_rule' if or_rule else 'below_user_recording_threshold'
            totals[status] += 1
            if listen.get("recording_mbid"):
                writers["listens-all-mapped"].add({**listen, "quality_status": status,
                    **({k:selected[k] for k in ('is_loved','is_high_frequency','selection_reason','user_recording_listen_count')} if selected else {})})
            if row["user_id"] in qualified and status == accepted:
                if new_mode:
                    listen = {**listen, 'quality_status': status,
                              'mapping_validation': 'recording_title_and_artist_agreement',
                              'missing_fields': [k for k in ('recording_msid', 'release_name') if not listen.get(k)]}
                    if pair_scope:
                        listen.update(user_recording_listen_count=pair_count,listen_threshold_scope='user-recording')
                    if selected:
                        listen.update({k:selected[k] for k in ('is_loved','is_high_frequency','selection_reason','selection_rule','observed_feedback_score','feedback_status')})
                writers["listens"].add(listen)
            if include_hates and row['user_id'] in qualified and mapping_status == accepted:
                negative = negative_feedback(listen['user_id']).get(listen.get('recording_mbid'))
                if negative:
                    hate_counts[(listen['user_id'], listen['recording_mbid'])] += 1
                    writers['listens-hated'].add({**listen, 'is_hated': True, 'feedback_label': 'hate',
                        'observed_feedback_score': -1, 'selection_reason': 'explicit_hate',
                        'selection_rule': 'explicit-hate', 'feedback_status': 'hate_observed',
                        'feedback_created': negative['created'], 'feedback_source': negative['source'],
                        'feedback_applies_at_listen_time': 'not_assumed',
                        'also_in_positive_preferences': selected is not None})
            if sum(totals.values()) % 2000 == 0:
                state.progress(exported_listens=sum(totals.values()))
        for name, stats in profiles:
            if stats["qualified"]:
                for item in complete_feedback(name):
                    if or_rule:
                        uid=state.db.execute('SELECT numeric_id FROM users WHERE name=?',(name,)).fetchone()[0]
                        item.update({k:preference(uid,item['recording_mbid'])[k] for k in
                                     ('is_loved','is_high_frequency','selection_reason','selection_rule','user_recording_listen_count')})
                    if include_hates:
                        item['feedback_label'] = 'love'
                    writers["feedback"].add(item)
                if include_hates:
                    uid = state.db.execute('SELECT numeric_id FROM users WHERE name=?', (name,)).fetchone()[0]
                    negatives = negative_feedback(name)
                    for mid, negative in negatives.items():
                        item = {**negative, 'is_hated': True, 'feedback_label': 'hate',
                                'selection_reason': 'explicit_hate',
                                'selection_rule': 'explicit-hate',
                                'user_recording_listen_count': hate_counts[(name,mid)],
                                'also_in_positive_preferences': preference(uid,mid) is not None,
                                'feedback_applies_at_listen_time': 'not_assumed'}
                        writers['hates'].add(item)
                        writers['feedback'].add(item)
                    audit_count = 0
                    for raw in state.db.execute('SELECT * FROM feedback WHERE name=? AND score=-1 ORDER BY ident', (name,)):
                        evidence = json.loads(raw['data'])
                        mid = raw['recording_mbid']
                        status = 'mapped' if mid in negatives else 'unresolved_or_metadata_validation_failed'
                        writers['hate-audit'].add({**evidence, 'user_id': name,
                            'source_recording_mbid': evidence.get('recording_mbid'), 'recording_mbid': mid,
                            'is_hated': True, 'feedback_label': 'hate', 'mapping_status': status,
                            'recording_lookup_status': get_record(mid).get('lookup_status') if mid else 'unresolved_id'})
                        audit_count += 1
                    profile = json.loads(state.db.execute('SELECT data FROM users WHERE name=?', (name,)).fetchone()[0])
                    writers['hate-user-coverage'].add({'user_id':name, 'observed_hate_rows': audit_count,
                        'mapped_hate_recordings':len(negatives), 'feedback_scores_requested': profile.get('feedback_scores_requested',[1,-1]),
                        'observation_semantics':'Separately timestamped API pages; 0 means no explicit hate observed, not implicit love or negative sampling'})
        if or_rule:
            for row in state.db.execute('SELECT user_id,data FROM user_preferences ORDER BY user_id,recording_mbid'):
                if row['user_id'] in qualified:
                    writers['preferences'].add(json.loads(row['data']))
        for table in ("recordings", "artists"):
            for row in state.db.execute(f"SELECT data FROM {table} WHERE status='done' ORDER BY mbid"):
                writers[table].add(json.loads(row[0]))
        for writer in writers.values():
            writer.close()
        manifest = {"created_at_utc": utcnow(), "version": 4 if include_hates else 3 if or_rule else 2,
                    "input_signature": signature,
                    "scope": "Pinned public full listens snapshot; public profiles and feedback separately timestamped",
                    "source_plan": state.get("plan"), "feedback_source_sha256": state.get("feedback_source_sha256"),
                    "all_source_members_scanned": True, "users_qualified": len(qualified),
                    "listen_quality_counts": dict(totals),
                    "strict_user_rules": (contract if new_mode else "public age/gender/country, >500 complete listens, >60-day retained span, >=2 distinct complete loved recordings"),
                    'collection_mode': contract['mode'], 'data_contract_version': 4 if include_hates else 3 if or_rule else 2 if pair_scope else 1,
                    'listen_threshold_scope':contract.get('listen_threshold_scope','user'),
                    "all_mapped_semantics": "Source-mapped candidate listens of profile/love-eligible users, including rows flagged incomplete or conflicting; use listens.jsonl for the strict dataset",
                    "verification_limit": "Spark can contain canonical mapped names; matching metadata is not independent audio verification. Full archive SHA-256 is not claimed for selective range reads.",
                    "files": {w.path.name: {"rows": w.rows, "sha256": w.digest.hexdigest(), "bytes": w.path.stat().st_size} for w in writers.values()}}
        if new_mode:
            manifest['scope'] = 'Pinned full listens snapshot of positive-feedback-seeded accounts; no demographic filtering'
            manifest['all_mapped_semantics'] = ('Source-MBID candidate events, including conflicts/deferred metadata; '
                                                'not all confirmed. See quality_status and listens.jsonl for accepted events.')
            manifest['mapping_evidence'] = {'listens': 'MBID resolves; normalized title and credited artist agree; credited artists resolve',
                                            'feedback': 'User-supplied feedback MBID resolves; no independent evidence of intended version',
                                            'unmapped': 'Retained in SQLite, excluded from accepted events; no automatic fuzzy guesses',
                                            'release': contract['release_validation']}
        if or_rule:
            readme=(HATE_README if include_hates else PREFERENCES_README).encode('utf-8')
            atomic_bytes(building/'README.md',readme,state.budget)
            manifest.update(scope='Pinned snapshot histories of feedback-dump-seeded accounts; not all ListenBrainz accounts',
                            selection_rule='love-or-frequent',activity_history='all-before-item-filter',
                            flag_documentation='README.md',field_definitions=FLAG_DEFINITIONS,
                            documentation={'file':'README.md','bytes':len(readme),'sha256':hashlib.sha256(readme).hexdigest()},
                            preference_semantics='Every mapped loved OR high-frequency recording; zero-listen loves appear in preferences and feedback, never invented listens',
                            feedback_observation_limit='Only score=1 was requested; null does not mean score=0 or score=-1')
        if include_hates:
            manifest.update(demographics_required=contract['mode']=='demographic',
                scope='Pinned snapshot histories of feedback-dump-seeded accounts; public demographics required' if contract['mode']=='demographic' else
                      'Pinned snapshot histories of feedback-dump-seeded accounts; no demographic filtering',
                feedback_observation_limit='Both score=1 and score=-1 requested with independent resumable cursors; not an atomic snapshot',
                feedback_scores=[1,-1],
                hate_semantics='Explicit negative feedback for qualified users; failed joins remain in hate-audit; hate is separate from positive OR preferences',
                field_definitions={**FLAG_DEFINITIONS,
                    'is_hated':'True only on a source score=-1 feedback or its separately observed history events.',
                    'feedback_label':'love for score=1; hate for score=-1. No implicit negative sampling.',
                    'also_in_positive_preferences':'This hate pair also satisfies the positive OR rule in separately timestamped observations.',
                    'feedback_applies_at_listen_time':'not_assumed: later feedback is not a label for the feeling at an earlier listen.'})
        cohort=(state.get('plan') or {}).get('cohort')
        if cohort:
            manifest.update(collection_kind='sealed-user-cohort',cohort=cohort,
                scope='All pinned source members considered for exactly this sealed user cohort; not a complete global collection',
                global_collection_complete=False)
            text=(building/'README.md').read_text(encoding='utf-8')
            text='## Phạm vi lô đã niêm phong\n\nBộ này chỉ gồm user của cohort '+cohort['id']+'. Không phải toàn bộ user của bộ thu. Các bảng recordings/artists có thể trùng giữa lô; ghép theo MBID, không cộng số bài giữa lô. Phạm vi được ghi trong manifest.cohort.\n\n'+text
            content=text.encode('utf-8');atomic_bytes(building/'README.md',content,state.budget)
            manifest['documentation']={'file':'README.md','bytes':len(content),'sha256':hashlib.sha256(content).hexdigest()}
        atomic_json(building / "manifest.json", manifest, state.budget)
        check_manifest(building / "manifest.json", signature)
        os.replace(building, final)
        return finish_publication(state, final / "manifest.json", manifest)
    except BaseException:
        for writer in writers.values():
            if not writer.stream.closed:
                writer.stream.close()
        if building.exists() and building.resolve().parent == exports.resolve() and building.name == ".building-" + token:
            shutil.rmtree(building)  # Exact owned, unpublished generation; previous export is untouched.
        raise

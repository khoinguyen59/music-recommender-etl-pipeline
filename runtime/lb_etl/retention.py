"""Portable inventory of unfiltered SQL evidence; final exports are separate."""
import json

README = '''# Dữ liệu trước lọc cuối

state.sqlite3 là SQLite chứa mọi sự kiện nghe sạch đã nhập của lô (kể cả
chưa mapping/thiếu trường), feedback nguồn, metadata đã tra và trạng thái tra.
Không dùng dataset/listens.jsonl để kết luận những dòng không xuất đã bị mất.
Quan sát nguồn trước dedup vẫn nằm ở history-parts/ và parts/bulk-feedback
trong các Output được SINGLE_PASS.json tham chiếu; giữ tất cả các Output đó.

Các bảng SQL: users, listens, feedback, recordings, artists. Cột data là JSON
chứa trường mô tả và bằng chứng nguồn; cột recording_mbid/mbid là ID làm việc
có thể đã được giải redirect. Giữ source_recording_mbid và mapping_resolution.
Nối feedback.name -> users.name; listens.user_id -> users.numeric_id;
recording_mbid -> recordings.mbid; data.artist_mbids -> artists.mbid.

Ví dụ: SELECT event_key,user_id,listened_at,recording_mbid,data FROM listens;
SELECT name,ident,recording_mbid,recording_msid,score,created,data FROM feedback;
SELECT mbid,status,data FROM recordings; SELECT mbid,status,data FROM artists;

NULL/[] là thiếu giá trị, không tự suy diễn. deferred_history là chưa tra do
phạm vi metadata, không phải MusicBrainz xác nhận không tồn tại. pending chưa
xong; done vẫn phải xem lookup_status/missing_fields trong JSON. Không có ID
thì vẫn giữ sự kiện nhưng chưa nối được; không đoán ID từ tên bài/nghệ sĩ.
Metadata của mọi bài đã quan sát không được bảo đảm đầy đủ trên nguồn.

dataset/ là phép lọc cuối theo policy của lô; raw/ giữ chứng cứ để lọc lại.
Lượt nghe gồm từng listened_at; created của feedback không phải thời gian nghe.
Thông tin nguồn phản ánh snapshot đã ghim và mốc API, không phải all-time live.
'''


def inventory(state):
    db=state.db
    return {'format':'listenbrainz-retained-evidence/v1', 'filter_stage':'final-export-only; raw source evidence retained',
            'tables':{t:db.execute('SELECT COUNT(*) FROM '+t).fetchone()[0] for t in ('users','listens','feedback','recordings','artists')},
            'unmapped_listens':db.execute('SELECT COUNT(*) FROM listens WHERE recording_mbid IS NULL').fetchone()[0],
            'unmapped_feedback':db.execute('SELECT COUNT(*) FROM feedback WHERE recording_mbid IS NULL').fetchone()[0],
            'recording_statuses':dict(db.execute('SELECT status,COUNT(*) FROM recordings GROUP BY status')),
            'artist_statuses':dict(db.execute('SELECT status,COUNT(*) FROM artists GROUP BY status')),
            'feedback_scores':{str(k):v for k,v in db.execute('SELECT score,COUNT(*) FROM feedback GROUP BY score')},
            'source_observations':'See all immutable source parts in SINGLE_PASS.json; SQL events are deduplicated',
            'source_plan':state.get('plan'), 'schema_sql':{r[0]:r[1] for r in db.execute("SELECT name,sql FROM sqlite_master WHERE type='table'")}}

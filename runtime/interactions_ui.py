"""Start or restore the independent, non-demographic Colab/Kaggle workflow."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3

import cloud
import kaggle_ui
import pipeline
from lb_etl import policy


def validate(state, expected):
    database = Path(state).resolve() / 'state.sqlite3'
    with closing(sqlite3.connect(database.as_uri() + '?mode=ro', uri=True)) as db:
        row = db.execute("SELECT value FROM meta WHERE key='plan'").fetchone()
    plan = json.loads(row[0]) if row else None
    if not plan or plan.get('policy') != expected:
        raise ValueError('Sai policy hoặc phiên bản checkpoint. Bản đếm theo user–recording không dùng ngầm cursor của bộ tổng user v1 hoặc demographic; dữ liệu hiện có được giữ nguyên.')
    return plan


def prepare(state, store, *, inputs=None, start_new=False, metadata_policy='available',
            release_validation='recording', min_listens=500, min_span_days=60,
            min_loves=0, activity_metric='span', listen_scope='user-recording',selection_rule='love-or-frequent'):
    state, store = Path(state).resolve(), Path(store).resolve()
    if state == store or state.is_relative_to(store) or store.is_relative_to(state):
        raise ValueError('State và checkpoint store phải là hai thư mục độc lập')
    expected = policy.make_policy('interactions', metadata_policy, release_validation,
                                  min_listens, min_span_days, min_loves, activity_metric,listen_scope,selection_rule=selection_rule)
    def initialize():
        args = ['init', '--state', str(state), '--mode', 'interactions', '--metadata-policy', metadata_policy,
                '--release-validation', release_validation, '--min-listens', str(min_listens),
                '--min-span-days', str(min_span_days), '--min-loves', str(min_loves),
                '--activity-metric', activity_metric, '--listen-scope',listen_scope,'--selection-rule',selection_rule]
        if pipeline.main(args) != 0:
            raise RuntimeError('Khởi tạo nguồn chưa thành công; chưa bắt đầu quét. Có thể chạy lại cell để thử tiếp.')
        validate(state, expected)
    if (state / 'state.sqlite3').exists():
        if cloud.ready(state):
            validate(state, expected)
        else:
            # A failed first source lookup may leave an empty schema. Retry init
            # in that same empty DB; never clear data or replace a real plan.
            with closing(sqlite3.connect((state/'state.sqlite3').as_uri()+'?mode=ro', uri=True)) as db:
                empty = (not db.execute('SELECT 1 FROM meta LIMIT 1').fetchone()
                         and all(not db.execute(f'SELECT 1 FROM {table} LIMIT 1').fetchone()
                                 for table in ('users','feedback','listens','recordings','artists','batches')))
            if not start_new or not empty or (store.exists() and any(store.iterdir())):
                raise ValueError('Database hiện có chưa có plan hợp lệ; dữ liệu được giữ, không reset hoặc ghi đè. Dùng runtime mới để khôi phục checkpoint.')
            initialize()
    elif inputs is not None and (kaggle_ui._candidates(Path(inputs)) or cloud.records(store)):
        kaggle_ui.prepare_store(state, store, Path(inputs), expected_policy=expected)
        validate(state, expected)
    elif inputs is None and cloud.records(store):
        cloud.restore(store, state, require_plan=True, expected_policy=expected)
        validate(state, expected)
    else:
        # Files/markers with no valid candidate must not silently start over.
        suspicious = (store.exists() and any(store.iterdir()))
        if inputs is not None and Path(inputs).exists():
            suspicious = suspicious or any(Path(inputs).rglob('checkpoint*'))
        if suspicious or not start_new:
            raise ValueError('Chưa có checkpoint interactions hợp lệ. Gắn Output/Dataset của lần chạy mới nhất để resume; chỉ dùng notebook start cho lần đầu. Không tự chạy lại từ đầu.')
        initialize()
    if not cloud.records(store):
        cloud.snapshot(state, store)
    print('Interactions đã sẵn sàng; không lọc tuổi/giới tính/quốc gia. Policy:', json.dumps(expected), flush=True)
    return expected

"""Two v4 Kaggle modes; first run and verified restore share one entrypoint."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys

import cloud
import kaggle_ui
import pipeline
from lb_etl import policy
from lb_etl.io import atomic_json, utcnow


def validate(state, expected):
    database = Path(state).resolve() / 'state.sqlite3'
    with closing(sqlite3.connect(database.as_uri() + '?mode=ro', uri=True)) as db:
        row = db.execute("SELECT value FROM meta WHERE key='plan'").fetchone()
    if not row or json.loads(row[0]).get('policy') != expected:
        raise ValueError('Checkpoint khác chế độ/phiên bản love-hate. Giữ dữ liệu nguyên vẹn; dùng đúng notebook và checkpoint v4. Không chuyển ngầm checkpoint v1/v2/v3.')


def prepare(state, store, inputs, *, with_demographics=False, first_run=False):
    if type(with_demographics) is not bool or type(first_run) is not bool:
        raise ValueError('WITH_DEMOGRAPHICS và FIRST_RUN phải là True hoặc False')
    state, store, inputs = (Path(p).resolve() for p in (state, store, inputs))
    if state == store or state.is_relative_to(store) or store.is_relative_to(state):
        raise ValueError('Active state và checkpoint store phải độc lập')
    mode = 'demographic' if with_demographics else 'interactions'
    expected = policy.make_policy(mode, include_hates=True)
    candidates = kaggle_ui._candidates(inputs) + kaggle_ui._candidates(store)

    def initialize():
        code = pipeline.main(['init', '--state', str(state), '--mode', mode, '--include-hates'])
        if code:
            raise RuntimeError('Khởi tạo nguồn chưa thành công. Dữ liệu được giữ; chạy lại ô chuẩn bị để thử tiếp, chưa có collector chạy.')
        validate(state, expected)

    if (state / 'state.sqlite3').exists():
        if cloud.ready(state):
            validate(state, expected)
            action = 'continued_existing_vm_database'
        else:
            # Init may fail before any source plan is pinned. Only retry a truly
            # empty schema; never delete/overwrite a DB with committed work.
            with closing(sqlite3.connect((state / 'state.sqlite3').as_uri() + '?mode=ro', uri=True)) as db:
                empty = not db.execute('SELECT 1 FROM meta LIMIT 1').fetchone() and all(
                    not db.execute(f'SELECT 1 FROM {table} LIMIT 1').fetchone()
                    for table in ('users', 'feedback', 'listens', 'recordings', 'artists', 'batches'))
            if not empty or not first_run or candidates or store.exists() and any(store.iterdir()):
                raise ValueError('Database chưa sẵn sàng, được giữ nguyên. Không reset. Dùng runtime mới và gắn checkpoint hợp lệ nếu có.')
            initialize(); action = 'retried_empty_first_initialization'
    elif candidates:
        kaggle_ui.prepare_store(state, store, inputs, expected_policy=expected)
        validate(state, expected)
        action = 'restored_verified_checkpoint'
    else:
        suspicious = store.exists() and any(store.iterdir())
        if inputs.is_dir():
            suspicious = suspicious or any(inputs.rglob('checkpoint*'))
        if suspicious:
            raise ValueError('Có file checkpoint nhưng không hợp lệ. Không chạy lại từ đầu. Gắn đúng checkpoint-latest.zip hoặc cặp .sqlite3.gz + .json; giữ nguyên tên.')
        if not first_run:
            raise ValueError('FIRST_RUN=False nhưng chưa có checkpoint. Tạo private Dataset từ Output phiên trước, Add Input rồi Save & Run All. Không tự bắt đầu lại.')
        initialize(); action = 'initialized_new_collection'
    if not cloud.records(store):
        cloud.snapshot(state, store)
    atomic_json(store.parent / 'RUN_CONFIG.json', {'prepared_at_utc': utcnow(), 'action': action,
                'policy': expected, 'first_run_requested': first_run,
                'checkpoint_seconds': 180, 'progress_seconds': 600, 'session_hours': 10,
                'storage_limits_gib': {'active_state': 4, 'database': 2, 'checkpoints': 4, 'results': 4, 'free_reserve': 5}})
    print(json.dumps({'event': 'prepared', 'action': action, 'mode': mode, 'policy_version': 4,
                      'feedback_scores': [1,-1], 'checkpoint_seconds': 180, 'progress_seconds': 600}, ensure_ascii=False), flush=True)
    return expected


def run(state, store, *, with_demographics=False):
    expected = policy.make_policy('demographic' if with_demographics else 'interactions', include_hates=True)
    validate(state, expected)
    command = [sys.executable, '-X', 'utf8', '-B', str(cloud.ROOT / 'pipeline.py'), 'run', '--state', str(Path(state).resolve())]
    return kaggle_ui.run(state, store, hours=10, command=command)

"""SQLite is the source of truth. Progress JSON is a replaceable display snapshot."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import sqlite3
import shutil
import time

from .io import GIB, MIB, atomic_json, sha, utcnow


SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS users(name TEXT PRIMARY KEY COLLATE NOCASE, seed_count INTEGER NOT NULL DEFAULT 0,
 status TEXT NOT NULL DEFAULT 'pending', numeric_id INTEGER UNIQUE, data TEXT);
CREATE TABLE IF NOT EXISTS feedback(name TEXT NOT NULL, ident TEXT NOT NULL, recording_mbid TEXT,
 recording_msid TEXT, score INTEGER, created INTEGER, data TEXT, PRIMARY KEY(name,ident));
CREATE TABLE IF NOT EXISTS listens(event_key TEXT PRIMARY KEY, user_id INTEGER NOT NULL, listened_at INTEGER NOT NULL,
 recording_mbid TEXT, data TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS listens_user_order ON listens(user_id,listened_at,event_key);
CREATE INDEX IF NOT EXISTS listens_recording ON listens(recording_mbid);
CREATE TABLE IF NOT EXISTS recordings(mbid TEXT PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending', data TEXT);
CREATE TABLE IF NOT EXISTS artists(mbid TEXT PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending', data TEXT);
CREATE TABLE IF NOT EXISTS batches(member_offset INTEGER, row_group INTEGER, batch INTEGER,
 source_rows INTEGER NOT NULL, PRIMARY KEY(member_offset,row_group,batch));
CREATE INDEX IF NOT EXISTS users_status_name ON users(status,name);
CREATE INDEX IF NOT EXISTS recordings_status_mbid ON recordings(status,mbid);
CREATE INDEX IF NOT EXISTS artists_status_mbid ON artists(status,mbid);
CREATE INDEX IF NOT EXISTS feedback_user_recording_time ON feedback(name,recording_mbid,created DESC);
CREATE TABLE IF NOT EXISTS candidate_metrics(user_id INTEGER PRIMARY KEY,
 mapped_listens INTEGER NOT NULL, first_at INTEGER, last_at INTEGER,
 active_days INTEGER NOT NULL, passes INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS retained_pairs(user_id INTEGER NOT NULL, recording_mbid TEXT NOT NULL,
 listen_count INTEGER NOT NULL, PRIMARY KEY(user_id,recording_mbid));
CREATE TABLE IF NOT EXISTS user_preferences(user_id INTEGER NOT NULL,recording_mbid TEXT NOT NULL,
 data TEXT NOT NULL, PRIMARY KEY(user_id,recording_mbid));
"""


class State:
    def __init__(self, root, budget, max_db_bytes=2 * GIB):
        # Windows temp paths may use an 8.3 alias (RUNNER~1) while resolved
        # export paths use the full name. Compare canonical paths consistently.
        self.root, self.budget = Path(root).resolve(), budget
        budget.check(8 * MIB)
        # A consistent checkpoint may hold a read lock while copying up to the
        # bounded DB size. Wait through it instead of aborting a scan transaction.
        self.db = sqlite3.connect(self.root / "state.sqlite3", timeout=120)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=DELETE")
        self.db.execute("PRAGMA synchronous=FULL")
        page_size = self.db.execute("PRAGMA page_size").fetchone()[0]
        self.db.execute(f"PRAGMA max_page_count={int(max_db_bytes) // page_size}")
        self.db.execute("PRAGMA cache_size=-16384")
        self.db.execute("PRAGMA temp_store=MEMORY")
        # Admission guard for an older state's index migration. SQLite's own
        # page limit remains active; nothing spills into an uncontrolled temp dir.
        existing_bytes = (self.root / "state.sqlite3").stat().st_size
        if not self.db.execute("SELECT 1 FROM sqlite_master WHERE name='listens_user_order'").fetchone():
            budget.check(max(8 * MIB, existing_bytes // 3))
        for name in ("listens_user", "users_status", "recordings_status", "artists_status"):
            self.db.execute(f"DROP INDEX IF EXISTS {name}")
        self.db.executescript(SCHEMA)
        self.last_publish = 0
        self.view = self.get("progress", {})
        self.owner_pid = os.getpid()

    def close(self):
        self.db.close()

    def get(self, key, default=None):
        row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def set(self, key, value):
        self.db.execute("INSERT INTO meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, json.dumps(value, ensure_ascii=False)))

    def bump_revision(self):
        self.set("data_revision", self.get("data_revision", 0) + 1)

    def input_signature(self):
        return sha(json.dumps({"plan": self.get("plan"), "data_revision": self.get("data_revision", 0)}, sort_keys=True).encode())

    @contextmanager
    def transaction(self, reserve=32 * MIB):
        self.budget.check(reserve)
        with self.db:
            yield

    def progress(self, force=False, **fields):
        self.view.update(fields)
        now = time.monotonic()
        if not force and now - self.last_publish < 5:
            return
        self.last_publish = now
        self.view["updated_at_utc"] = utcnow()
        self.view["pid"] = self.owner_pid
        self.view["state_bytes"] = self.budget.used()
        self.view["state_limit_bytes"] = self.budget.max_bytes
        self.view["disk_free_bytes"] = shutil.disk_usage(self.root).free
        self.view["disk_reserve_bytes"] = self.budget.min_free
        atomic_json(self.root / "progress.json", self.view, self.budget)

    def snapshot(self, phase, **fields):
        stored = self.get("listens_stored_count")
        if stored is None:
            stored = self.db.execute("SELECT COUNT(*) FROM listens").fetchone()[0]
        values = {
            "phase": phase,
            "users_discovered": self.db.execute("SELECT COUNT(*) FROM users").fetchone()[0],
            "users_checked": self.db.execute("SELECT COUNT(*) FROM users WHERE status!='pending'").fetchone()[0],
            "users_profile_eligible": self.db.execute("SELECT COUNT(*) FROM users WHERE status='eligible'").fetchone()[0],
            "listens_stored": stored,
            "recordings_total": self.db.execute("SELECT COUNT(*) FROM recordings").fetchone()[0],
            "recordings_checked": self.db.execute("SELECT COUNT(*) FROM recordings WHERE status!='pending'").fetchone()[0],
            "artists_total": self.db.execute("SELECT COUNT(*) FROM artists").fetchone()[0],
            "artists_checked": self.db.execute("SELECT COUNT(*) FROM artists WHERE status!='pending'").fetchone()[0],
        }
        from .policy import current, modern
        contract = current(self)
        values.update(collection_mode=contract['mode'], metadata_policy=contract['metadata_policy'],
                      release_validation=contract['release_validation'],
                      listen_threshold_scope=contract.get('listen_threshold_scope','user'))
        values['selection_rule'] = contract.get('selection_rule','listen-threshold')
        if contract.get('include_hates'):
            values.update(feedback_loves_stored=self.get('feedback_loves_stored', 0),
                          feedback_hates_stored=self.get('feedback_hates_stored', 0))
        if modern(contract):
            values.update(recordings_total=self.db.execute("SELECT COUNT(*) FROM recordings WHERE status!='deferred_history'").fetchone()[0],
                          recordings_checked=self.db.execute("SELECT COUNT(*) FROM recordings WHERE status IN ('done','redirect')").fetchone()[0],
                          recordings_deferred=self.db.execute("SELECT COUNT(*) FROM recordings WHERE status='deferred_history'").fetchone()[0],
                          users_history_candidates=self.db.execute('SELECT COUNT(*) FROM candidate_metrics WHERE passes=1').fetchone()[0])
        values.update(fields)
        with self.db:
            self.set("progress", {**self.view, **values})
        self.progress(force=True, **values)

"""控制面 SQLite 持久层。

约定：
- WAL 是库级设置，只在初始化时设置一次；`synchronous=NORMAL`、`busy_timeout` 是每连接设置。
- 进程级 `RLock` + `BEGIN IMMEDIATE` 把写事务串行化；一次状态变更与它产生的事件、审计、
  幂等记录在同一事务里原子提交；`write()` 可嵌套。
- 每线程复用一个连接（`check_same_thread=False`），避免 Windows 上每次建连的 PRAGMA 开销。
- 部分唯一索引 `idx_one_active_release` 在库层强制「每个目标同时至多一个活跃发布单」。
"""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
  k TEXT PRIMARY KEY,
  v TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS targets (
  id                   TEXT PRIMARY KEY,
  name                 TEXT NOT NULL UNIQUE,
  file_name            TEXT NOT NULL,
  note                 TEXT NOT NULL DEFAULT '',
  created_by           TEXT NOT NULL DEFAULT '',
  created_at           REAL NOT NULL,
  baseline_fingerprint TEXT NOT NULL,
  expected_fingerprint TEXT NOT NULL,
  expected_snapshot    TEXT NOT NULL DEFAULT '{"tables":{}}',
  observed_fingerprint TEXT NOT NULL,
  last_checked_at      REAL,
  drifted              INTEGER NOT NULL DEFAULT 0,
  drift_detail         TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS changesets (
  id                TEXT PRIMARY KEY,
  target_id         TEXT NOT NULL,
  version           INTEGER NOT NULL,
  title             TEXT NOT NULL,
  description       TEXT NOT NULL DEFAULT '',
  steps             TEXT NOT NULL,
  allow_destructive INTEGER NOT NULL DEFAULT 0,
  checksum          TEXT NOT NULL,
  created_by        TEXT NOT NULL DEFAULT '',
  created_by_id     TEXT NOT NULL DEFAULT '',
  created_at        REAL NOT NULL,
  lint_findings     TEXT NOT NULL DEFAULT '[]',
  UNIQUE(target_id, version)
);
CREATE INDEX IF NOT EXISTS idx_changesets_target ON changesets(target_id, version);

CREATE TABLE IF NOT EXISTS releases (
  id                   TEXT PRIMARY KEY,
  target_id            TEXT NOT NULL,
  changeset_id         TEXT NOT NULL,
  changeset_version    INTEGER NOT NULL,
  state                TEXT NOT NULL,
  base_fingerprint     TEXT NOT NULL,
  note                 TEXT NOT NULL DEFAULT '',
  created_by           TEXT NOT NULL DEFAULT '',
  created_by_id        TEXT NOT NULL DEFAULT '',
  created_at           REAL NOT NULL,
  approved_by          TEXT,
  approved_by_id       TEXT,
  approved_at          REAL,
  rejected_by          TEXT,
  rejected_reason      TEXT,
  cancel_requested     INTEGER NOT NULL DEFAULT 0,
  cancelled_by         TEXT,
  started_at           REAL,
  finished_at          REAL,
  error_code           TEXT,
  error_message        TEXT,
  error_detail         TEXT NOT NULL DEFAULT '{}',
  rollback_requested_by TEXT,
  rollback_force       INTEGER NOT NULL DEFAULT 0,
  rollback_report      TEXT NOT NULL DEFAULT '{}'
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_release ON releases(target_id)
  WHERE state IN ('pending_approval','queued','running','rolling_back');
CREATE INDEX IF NOT EXISTS idx_releases_target ON releases(target_id, created_at);

CREATE TABLE IF NOT EXISTS step_runs (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  release_id  TEXT NOT NULL,
  step_index  INTEGER NOT NULL,
  step_key    TEXT NOT NULL,
  op          TEXT NOT NULL,
  status      TEXT NOT NULL,
  attempts    INTEGER NOT NULL DEFAULT 0,
  detail      TEXT NOT NULL DEFAULT '{}',
  inverse     TEXT,
  started_at  REAL,
  finished_at REAL,
  UNIQUE(release_id, step_index)
);
CREATE INDEX IF NOT EXISTS idx_step_runs_release ON step_runs(release_id, step_index);

CREATE TABLE IF NOT EXISTS jobs (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  kind         TEXT NOT NULL,
  release_id   TEXT NOT NULL,
  state        TEXT NOT NULL,
  attempts     INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL,
  lease_owner  TEXT NOT NULL DEFAULT '',
  lease_token  INTEGER NOT NULL DEFAULT 0,
  lease_until  REAL,
  visible_at   REAL NOT NULL,
  last_error   TEXT NOT NULL DEFAULT '',
  created_at   REAL NOT NULL,
  updated_at   REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_claim ON jobs(state, visible_at);
CREATE INDEX IF NOT EXISTS idx_jobs_release ON jobs(release_id);

CREATE TABLE IF NOT EXISTS backfill_state (
  target_id      TEXT NOT NULL,
  checkpoint_key TEXT NOT NULL,
  table_name     TEXT NOT NULL,
  key_col        TEXT NOT NULL,
  last_key       TEXT,
  rows_scanned   INTEGER NOT NULL DEFAULT 0,
  rows_changed   INTEGER NOT NULL DEFAULT 0,
  batches        INTEGER NOT NULL DEFAULT 0,
  state          TEXT NOT NULL,
  created_at     REAL NOT NULL,
  updated_at     REAL NOT NULL,
  PRIMARY KEY (target_id, checkpoint_key)
);

CREATE TABLE IF NOT EXISTS api_keys (
  id         TEXT PRIMARY KEY,
  prefix     TEXT NOT NULL UNIQUE,
  key_hash   TEXT NOT NULL,
  name       TEXT NOT NULL,
  scopes     TEXT NOT NULL,
  created_at REAL NOT NULL,
  disabled   INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS idempotency (
  key_id     TEXT NOT NULL,
  idem_key   TEXT NOT NULL,
  method     TEXT NOT NULL,
  path       TEXT NOT NULL,
  body_sha   TEXT NOT NULL,
  status     INTEGER NOT NULL,
  response   TEXT NOT NULL,
  created_at REAL NOT NULL,
  PRIMARY KEY (key_id, idem_key)
);

CREATE TABLE IF NOT EXISTS audit_log (
  id        INTEGER PRIMARY KEY AUTOINCREMENT,
  ts        REAL NOT NULL,
  actor     TEXT NOT NULL,
  action    TEXT NOT NULL,
  target    TEXT NOT NULL,
  detail    TEXT NOT NULL DEFAULT '{}',
  prev_hash TEXT NOT NULL,
  hash      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_ts ON audit_log(ts);
"""


class Database:
    def __init__(self, path: str, timeout: float = 10.0) -> None:
        self.path = str(path)
        self.timeout = float(timeout)
        self._local = threading.local()
        self._write_lock = threading.RLock()
        parent = Path(self.path).expanduser().resolve().parent
        parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _raw_connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=self.timeout, isolation_level=None,
                               check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=%d" % int(self.timeout * 1000))
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def _init_schema(self) -> None:
        conn = sqlite3.connect(self.path, timeout=self.timeout, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.executescript(SCHEMA)
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("INSERT OR IGNORE INTO meta(k, v) VALUES ('schema_version', '1')")
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def conn(self) -> sqlite3.Connection:
        cached: sqlite3.Connection | None = getattr(self._local, "conn", None)
        if cached is None:
            cached = self._raw_connect()
            self._local.conn = cached
            self._local.depth = 0
        return cached

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        with self._write_lock:
            conn = self.conn()
            depth = int(getattr(self._local, "depth", 0))
            if depth > 0:
                self._local.depth = depth + 1
                try:
                    yield conn
                finally:
                    self._local.depth = depth
                return
            conn.execute("BEGIN IMMEDIATE")
            self._local.depth = 1
            try:
                yield conn
            except BaseException:
                self._local.depth = 0
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            else:
                self._local.depth = 0
                conn.execute("COMMIT")

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        conn = self.conn()
        if conn.in_transaction:
            yield conn
            return
        conn.execute("BEGIN")
        try:
            yield conn
        finally:
            if conn.in_transaction:
                conn.execute("ROLLBACK")

    def close(self) -> None:
        conn: sqlite3.Connection | None = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            finally:
                self._local.conn = None

    def query_one(self, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Row | None:
        with self.read() as conn:
            return conn.execute(sql, params).fetchone()

    def query_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        with self.read() as conn:
            return conn.execute(sql, params).fetchall()

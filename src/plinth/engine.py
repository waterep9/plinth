"""Plinth 领域内核：目标库治理、变更集护栏、发布单状态机、可恢复执行引擎与回滚。

分层：
- `Database` 只负责连接与事务；本模块的 `*_locked` 方法假定调用方已持有写事务；
- 所有公开写方法经 `_mutate()`：同一 SQLite 写事务内完成「幂等查重 + 业务状态 + 审计 + 响应落库」；
- 执行引擎采用 **租约 + 围栏令牌（lease_token）**：worker 每次推进检查点/步骤状态都用
  `UPDATE jobs ... WHERE id=? AND lease_token=? AND state='leased'` 做围栏，旧持有者一旦被抢占即 LeaseLost；
- 双写（目标库 DDL/批量更新 vs 控制面进度）通过「操作幂等探测 + 先记 inverse 再改目标」保证崩溃后可恢复：
  重试时若发现目标库已体现该步效果，直接视为 already_applied 并补记进度。
"""

from __future__ import annotations

import json
import os
import re
import secrets
import sqlite3
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable

from . import plan, schema
from .audit import AuditLog
from .clock import Clock
from .config import Settings
from .db import Database
from .errors import ApiError, CancelledDuringStep, DomainFailure, LeaseLost, RetryableFailure
from .metrics import Metrics, MetricsRenderer
from .security import (
    Principal,
    RateLimiter,
    digest_matches,
    generate_key,
    normalize_scopes,
    parse_token,
)
from .util import canonical, new_id, sql_ident

ACTIVE_RELEASE_STATES = ("pending_approval", "queued", "running", "rolling_back")
REQUESTABLE_ROLLBACK_STATES = ("succeeded", "failed", "cancelled", "rollback_failed")
TERMINAL_RELEASE_STATES = ("succeeded", "failed", "cancelled", "rejected",
                           "rolled_back", "rollback_failed")
TARGET_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{1,47}$")
MAX_IDEM_KEY = 128

COUNTER_NAMES = (
    "plinth_http_requests_total",
    "plinth_auth_failures_total",
    "plinth_rate_limited_total",
    "plinth_idempotent_replays_total",
    "plinth_targets_created_total",
    "plinth_changesets_linted_total",
    "plinth_changesets_published_total",
    "plinth_releases_created_total",
    "plinth_releases_succeeded_total",
    "plinth_releases_failed_total",
    "plinth_releases_cancelled_total",
    "plinth_rollbacks_requested_total",
    "plinth_rollbacks_total",
    "plinth_steps_total",
    "plinth_backfill_chunks_total",
    "plinth_backfill_rows_scanned_total",
    "plinth_backfill_rows_changed_total",
    "plinth_jobs_claimed_total",
    "plinth_jobs_retried_total",
    "plinth_jobs_dead_total",
    "plinth_lease_expired_total",
    "plinth_lease_lost_total",
    "plinth_drift_detected_total",
)


def _is_busy_error(exc: BaseException) -> bool:
    text = str(exc).lower()
    return "locked" in text or "busy" in text


def _loads(text: str | None, default: Any) -> Any:
    if text is None or text == "":
        return default
    try:
        return json.loads(text)
    except (ValueError, TypeError):
        return default


def _exec(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> int:
    conn.execute("BEGIN IMMEDIATE")
    try:
        cur = conn.execute(sql, params)
        rc = int(cur.rowcount) if cur.rowcount is not None else 0
        conn.execute("COMMIT")
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    return rc


@dataclass(frozen=True)
class Lease:
    job_id: int
    token: int
    release_id: str
    kind: str
    owner: str
    attempts: int


class Engine:
    def __init__(self, db: Database, settings: Settings, clock: Clock | None = None) -> None:
        self.db = db
        self.settings = settings
        self.clock = clock or Clock()
        self.audit = AuditLog()
        self.metrics = Metrics()
        for name in COUNTER_NAMES:
            self.metrics.inc(name, value=0.0)
        self.limiter = RateLimiter(settings.rate_capacity, settings.rate_refill)
        self.worker_id = f"pw-{os.getpid()}-{secrets.token_hex(3)}"
        self._run_serial = threading.RLock()
        self._sleep: Callable[[float], None] = time.sleep
        self._last_tick_at: float | None = None
        # 测试/演练用故障注入钩子：在指定阶段（目标库已提交、控制面未落库）抛出模拟崩溃
        self.fault_hook: Callable[[str, dict[str, Any]], None] | None = None
        os.makedirs(settings.resolved_targets_dir, exist_ok=True)

    # ------------------------------------------------------------------
    # 基础设施：统一变更包装、围栏写入、目标库访问
    # ------------------------------------------------------------------

    def _mutate(self, work: Callable[[sqlite3.Connection, float], tuple[int, dict[str, Any]]],
                idem: dict[str, Any] | None = None) -> tuple[int, dict[str, Any], bool]:
        now = self.clock.now()
        with self.db.write() as c:
            if idem is not None:
                row = c.execute(
                    "SELECT * FROM idempotency WHERE key_id=? AND idem_key=?",
                    (idem["key_id"], idem["idem_key"]),
                ).fetchone()
                if row is not None:
                    if (row["method"] != idem["method"] or row["path"] != idem["path"]
                            or row["body_sha"] != idem["body_sha"]):
                        raise ApiError(409, "idempotency_conflict",
                                       "Idempotency-Key 已用于不同的请求方法、路径或请求体")
                    self.metrics.inc("plinth_idempotent_replays_total")
                    return int(row["status"]), _loads(row["response"], {}), True
            status, payload = work(c, now)
            if idem is not None:
                c.execute(
                    "INSERT INTO idempotency(key_id, idem_key, method, path, body_sha, status, response, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (idem["key_id"], idem["idem_key"], idem["method"], idem["path"],
                     idem["body_sha"], int(status), canonical(payload), now),
                )
            return int(status), payload, False

    def _fenced(self, lease: Lease, work: Callable[[sqlite3.Connection], Any]) -> Any:
        """围栏写入：只有仍持有该 lease_token 的 worker 才能落库；否则 LeaseLost。"""
        now = self.clock.now()
        with self.db.write() as c:
            cur = c.execute(
                "UPDATE jobs SET updated_at=? WHERE id=? AND lease_token=? AND state='leased'",
                (now, lease.job_id, lease.token),
            )
            if cur.rowcount == 0:
                raise LeaseLost()
            return work(c)

    def _fault(self, kind: str, **ctx: Any) -> None:
        hook = self.fault_hook
        if hook is not None:
            hook(kind, ctx)

    def _worker_actor(self, lease: Lease) -> str:
        return f"worker:{lease.owner}"

    def _target_path(self, row: Any) -> str:
        return os.path.join(self.settings.resolved_targets_dir, str(row["file_name"]))

    def _target_row(self, c: sqlite3.Connection, target_id: str) -> Any:
        row = c.execute("SELECT * FROM targets WHERE id=?", (target_id,)).fetchone()
        if row is None:
            raise ApiError(404, "target_not_found", f"目标库不存在: {target_id}")
        return row

    def _release_row(self, c: sqlite3.Connection, release_id: str) -> Any:
        row = c.execute("SELECT * FROM releases WHERE id=?", (release_id,)).fetchone()
        if row is None:
            raise ApiError(404, "release_not_found", f"发布单不存在: {release_id}")
        return row

    def _changeset_row(self, c: sqlite3.Connection, changeset_id: str) -> Any:
        row = c.execute("SELECT * FROM changesets WHERE id=?", (changeset_id,)).fetchone()
        if row is None:
            raise ApiError(404, "changeset_not_found", f"变更集不存在: {changeset_id}")
        return row

    def _live_snapshot(self, target_row: Any) -> dict[str, Any]:
        """API/发布路径读取实时快照；文件缺失或不可读映射为 ApiError。"""
        path = self._target_path(target_row)
        if not os.path.exists(path):
            raise ApiError(409, "target_missing", "目标库文件不存在")
        try:
            return schema.snapshot_file(path, self.settings.target_timeout)
        except FileNotFoundError as exc:
            raise ApiError(409, "target_missing", "目标库文件不存在") from exc
        except sqlite3.Error as exc:
            raise ApiError(503, "target_unavailable", f"无法读取目标库: {exc}") from exc

    def _with_target(self, target_path: str, fn: Callable[[sqlite3.Connection], Any]) -> Any:
        """在目标库连接上执行 fn；SQLite 锁竞争转 RetryableFailure，其余 SQL 错误转 DomainFailure。"""
        if not os.path.exists(target_path):
            raise DomainFailure("target_missing", "目标库文件不存在")
        try:
            conn = schema.connect_target(target_path, self.settings.target_timeout)
        except sqlite3.Error as exc:
            raise DomainFailure("target_unavailable", f"无法打开目标库: {exc}") from exc
        try:
            return fn(conn)
        except DomainFailure:
            raise
        except RetryableFailure:
            raise
        except CancelledDuringStep:
            raise
        except sqlite3.OperationalError as exc:
            if _is_busy_error(exc):
                raise RetryableFailure(f"目标库繁忙: {exc}") from exc
            raise DomainFailure("step_sql_error", f"目标库执行失败: {exc}", {"error": str(exc)}) from exc
        except sqlite3.Error as exc:
            raise DomainFailure("step_sql_error", f"目标库执行失败: {exc}", {"error": str(exc)}) from exc
        finally:
            conn.close()

    def _refresh_target_locked(self, c: sqlite3.Connection, target_row: Any, target_path: str,
                               now: float) -> dict[str, Any] | None:
        """按目标库当前状态刷新 observed/drifted（不改 expected）。"""
        try:
            snap = schema.snapshot_file(target_path, self.settings.target_timeout)
        except Exception:
            return None
        expected_tables = (_loads(target_row["expected_snapshot"], {"tables": {}}) or {}).get("tables", {})
        diff = schema.diff_tables(expected_tables, snap["tables"])
        drifted = 0 if diff["identical"] else 1
        c.execute(
            "UPDATE targets SET observed_fingerprint=?, last_checked_at=?, drifted=?, drift_detail=? WHERE id=?",
            (snap["fingerprint"], now, drifted, canonical(diff), target_row["id"]),
        )
        return {"snapshot": snap, "diff": diff, "drifted": bool(drifted)}

    # ------------------------------------------------------------------
    # 鉴权与 API Key
    # ------------------------------------------------------------------

    def authenticate(self, token: str) -> Principal | None:
        parsed = parse_token(token)
        if parsed is None:
            return None
        prefix, secret = parsed
        row = self.db.query_one("SELECT * FROM api_keys WHERE prefix=?", (prefix,))
        if row is None or int(row["disabled"]):
            return None
        if not digest_matches(str(row["key_hash"]), secret):
            return None
        return Principal(id=str(row["id"]), prefix=str(row["prefix"]), name=str(row["name"]),
                         scopes=frozenset(_loads(row["scopes"], [])))

    def _key_view(self, row: Any) -> dict[str, Any]:
        return {
            "id": row["id"], "prefix": row["prefix"], "name": row["name"],
            "scopes": _loads(row["scopes"], []), "created_at": row["created_at"],
            "disabled": bool(row["disabled"]),
        }

    def create_key(self, name: str, scopes: list[str], actor: str) -> tuple[dict[str, Any], str]:
        try:
            norm = normalize_scopes(scopes)
        except ValueError as exc:
            raise ApiError(400, "invalid_scopes", str(exc)) from exc

        def work(c: sqlite3.Connection, now: float) -> tuple[int, dict[str, Any]]:
            key_id, prefix, digest, token, _secret = generate_key()
            c.execute(
                "INSERT INTO api_keys(id, prefix, key_hash, name, scopes, created_at, disabled) "
                "VALUES (?, ?, ?, ?, ?, ?, 0)",
                (key_id, prefix, digest, name, canonical(norm), now),
            )
            self.audit.append(c, now, actor, "key.created", key_id,
                              {"name": name, "scopes": norm, "prefix": prefix})
            row = c.execute("SELECT * FROM api_keys WHERE id=?", (key_id,)).fetchone()
            return 201, {"key": self._key_view(row), "token": token}

        status, payload, _ = self._mutate(work)
        assert status == 201
        return payload["key"], payload["token"]

    def disable_key(self, key_id: str, actor: str, actor_key_id: str = "",
                    idem: dict[str, Any] | None = None) -> tuple[int, dict[str, Any], bool]:
        def work(c: sqlite3.Connection, now: float) -> tuple[int, dict[str, Any]]:
            row = c.execute("SELECT * FROM api_keys WHERE id=?", (key_id,)).fetchone()
            if row is None:
                raise ApiError(404, "key_not_found", f"API Key 不存在: {key_id}")
            if actor_key_id and actor_key_id == key_id:
                raise ApiError(403, "cannot_disable_self", "不能停用当前正在使用的 API Key")
            if int(row["disabled"]):
                raise ApiError(409, "already_disabled", "API Key 已停用")
            c.execute("UPDATE api_keys SET disabled=1 WHERE id=?", (key_id,))
            self.audit.append(c, now, actor, "key.disabled", key_id, {"name": row["name"]})
            new_row = c.execute("SELECT * FROM api_keys WHERE id=?", (key_id,)).fetchone()
            return 200, {"key": self._key_view(new_row)}

        return self._mutate(work, idem=idem)

    def list_keys(self) -> dict[str, Any]:
        rows = self.db.query_all("SELECT * FROM api_keys ORDER BY created_at ASC")
        return {"items": [self._key_view(r) for r in rows]}

    # ------------------------------------------------------------------
    # 目标库
    # ------------------------------------------------------------------

    def _target_view(self, row: Any) -> dict[str, Any]:
        return {
            "id": row["id"],
            "name": row["name"],
            "note": row["note"],
            "file_name": row["file_name"],
            "created_by": row["created_by"],
            "created_at": row["created_at"],
            "baseline_fingerprint": row["baseline_fingerprint"],
            "expected_fingerprint": row["expected_fingerprint"],
            "observed_fingerprint": row["observed_fingerprint"],
            "last_checked_at": row["last_checked_at"],
            "drifted": bool(row["drifted"]),
            "drift_detail": _loads(row["drift_detail"], {}),
        }

    def register_target(self, name: str, note: str = "", actor: str = "",
                        idem: dict[str, Any] | None = None) -> tuple[int, dict[str, Any], bool]:
        if not isinstance(name, str) or not TARGET_NAME_RE.match(name):
            raise ApiError(400, "invalid_name",
                           "目标名必须 2..48 位字母数字/下划线/点/连字符，且以字母或数字开头")
        if not isinstance(note, str) or len(note) > 200:
            raise ApiError(400, "invalid_note", "note 必须是不超过 200 字符的字符串")

        def work(c: sqlite3.Connection, now: float) -> tuple[int, dict[str, Any]]:
            if c.execute("SELECT 1 FROM targets WHERE name=?", (name,)).fetchone():
                raise ApiError(409, "target_name_taken", f"目标名已存在: {name}")
            tid = new_id("t")
            file_name = f"{tid}.db"
            os.makedirs(self.settings.resolved_targets_dir, exist_ok=True)
            path = os.path.join(self.settings.resolved_targets_dir, file_name)
            conn = schema.connect_target(path, self.settings.target_timeout)
            conn.close()
            snap = schema.snapshot_file(path, self.settings.target_timeout)
            fp = snap["fingerprint"]
            c.execute(
                "INSERT INTO targets(id, name, file_name, note, created_by, created_at, "
                "baseline_fingerprint, expected_fingerprint, expected_snapshot, observed_fingerprint, "
                "last_checked_at, drifted, drift_detail) VALUES (?,?,?,?,?,?,?,?,?,?,?,0,?)",
                (tid, name, file_name, note, actor, now, fp, fp,
                 canonical({"tables": snap["tables"]}), fp, now, "{}"),
            )
            self.audit.append(c, now, actor, "target.registered", tid,
                              {"name": name, "baseline_fingerprint": fp, "note": note})
            self.metrics.inc("plinth_targets_created_total")
            row = c.execute("SELECT * FROM targets WHERE id=?", (tid,)).fetchone()
            return 201, {"target": self._target_view(row)}

        return self._mutate(work, idem=idem)

    def list_targets(self) -> dict[str, Any]:
        rows = self.db.query_all("SELECT * FROM targets ORDER BY created_at ASC")
        items = []
        for row in rows:
            view = self._target_view(row)
            items.append(view)
        return {"items": items}

    def get_target(self, target_id: str) -> dict[str, Any]:
        with self.db.read() as c:
            row = self._target_row(c, target_id)
        snap = self._live_snapshot(row)
        expected_tables = _loads(row["expected_snapshot"], {"tables": {}}).get("tables", {})
        diff = schema.diff_tables(expected_tables, snap["tables"])
        return {
            "target": self._target_view(row),
            "schema": {"fingerprint": snap["fingerprint"], "tables": snap["tables"]},
            "drift": {
                "drifted": not diff["identical"],
                "expected_fingerprint": row["expected_fingerprint"],
                "live_fingerprint": snap["fingerprint"],
                "diff": diff,
            },
        }

    def get_target_schema(self, target_id: str) -> dict[str, Any]:
        with self.db.read() as c:
            row = self._target_row(c, target_id)
        snap = self._live_snapshot(row)
        return {"target_id": target_id, "fingerprint": snap["fingerprint"], "tables": snap["tables"]}

    def drift_report(self, target_id: str) -> dict[str, Any]:
        with self.db.read() as c:
            row = self._target_row(c, target_id)
        snap = self._live_snapshot(row)
        expected_tables = _loads(row["expected_snapshot"], {"tables": {}}).get("tables", {})
        diff = schema.diff_tables(expected_tables, snap["tables"])
        return {
            "target_id": target_id,
            "drifted": not diff["identical"],
            "expected_fingerprint": row["expected_fingerprint"],
            "live_fingerprint": snap["fingerprint"],
            "diff": diff,
            "cached_drifted": bool(row["drifted"]),
            "last_checked_at": row["last_checked_at"],
        }

    def check_drift(self, target_id: str, actor: str = "",
                    idem: dict[str, Any] | None = None) -> tuple[int, dict[str, Any], bool]:
        def work(c: sqlite3.Connection, now: float) -> tuple[int, dict[str, Any]]:
            row = self._target_row(c, target_id)
            snap = self._live_snapshot(row)
            expected_tables = _loads(row["expected_snapshot"], {"tables": {}}).get("tables", {})
            diff = schema.diff_tables(expected_tables, snap["tables"])
            drifted = 0 if diff["identical"] else 1
            c.execute(
                "UPDATE targets SET observed_fingerprint=?, last_checked_at=?, drifted=?, drift_detail=? WHERE id=?",
                (snap["fingerprint"], now, drifted, canonical(diff), target_id),
            )
            self.audit.append(c, now, actor or "system", "target.drift_checked", target_id, {
                "drifted": bool(drifted), "live_fingerprint": snap["fingerprint"],
                "expected_fingerprint": row["expected_fingerprint"],
            })
            if drifted:
                self.metrics.inc("plinth_drift_detected_total")
            return 200, {
                "target_id": target_id,
                "drifted": bool(drifted),
                "expected_fingerprint": row["expected_fingerprint"],
                "live_fingerprint": snap["fingerprint"],
                "diff": diff,
                "checked_at": now,
            }

        return self._mutate(work, idem=idem)

    def adopt_drift(self, target_id: str, actor: str = "",
                    idem: dict[str, Any] | None = None) -> tuple[int, dict[str, Any], bool]:
        def work(c: sqlite3.Connection, now: float) -> tuple[int, dict[str, Any]]:
            row = self._target_row(c, target_id)
            snap = self._live_snapshot(row)
            expected_tables = _loads(row["expected_snapshot"], {"tables": {}}).get("tables", {})
            diff = schema.diff_tables(expected_tables, snap["tables"])
            if diff["identical"]:
                raise ApiError(409, "no_drift", "目标库与期望 Schema 一致，无需采纳")
            fp = snap["fingerprint"]
            c.execute(
                "UPDATE targets SET expected_fingerprint=?, expected_snapshot=?, observed_fingerprint=?, "
                "last_checked_at=?, drifted=0, drift_detail=? WHERE id=?",
                (fp, canonical({"tables": snap["tables"]}), fp, now, canonical(diff), target_id),
            )
            self.audit.append(c, now, actor or "system", "drift.adopted", target_id, {
                "from_fingerprint": row["expected_fingerprint"], "to_fingerprint": fp, "diff": diff,
            })
            new_row = c.execute("SELECT * FROM targets WHERE id=?", (target_id,)).fetchone()
            return 200, {"target": self._target_view(new_row), "adopted_diff": diff}

        return self._mutate(work, idem=idem)

    # ------------------------------------------------------------------
    # 变更集（不可变发布 + 静态护栏）
    # ------------------------------------------------------------------

    def _changeset_view(self, row: Any) -> dict[str, Any]:
        findings = _loads(row["lint_findings"], [])
        return {
            "id": row["id"],
            "target_id": row["target_id"],
            "version": row["version"],
            "title": row["title"],
            "description": row["description"],
            "steps": _loads(row["steps"], []),
            "allow_destructive": bool(row["allow_destructive"]),
            "checksum": row["checksum"],
            "created_by": row["created_by"],
            "created_by_id": row["created_by_id"],
            "created_at": row["created_at"],
            "findings": findings,
            "finding_counts": plan.summarize_findings(findings),
        }

    def lint_draft(self, target_id: str, steps_raw: Any, allow_destructive: bool = False) -> dict[str, Any]:
        if not isinstance(allow_destructive, bool):
            raise ApiError(400, "invalid_request", "allow_destructive 必须是布尔值")
        steps = plan.normalize_steps(steps_raw)
        with self.db.read() as c:
            row = self._target_row(c, target_id)
        snap = self._live_snapshot(row)
        findings = plan.lint_steps(snap["tables"], steps, allow_destructive)
        return {
            "ok": not plan.has_blocks(findings),
            "findings": findings,
            "counts": plan.summarize_findings(findings),
            "step_count": len(steps),
            "base_fingerprint": snap["fingerprint"],
            "normalized_steps": steps,
        }

    def publish_changeset(self, target_id: str, title: str, description: str, steps_raw: Any,
                          allow_destructive: bool, actor: str, actor_id: str = "",
                          idem: dict[str, Any] | None = None) -> tuple[int, dict[str, Any], bool]:
        if not isinstance(title, str) or not title.strip() or len(title) > 120:
            raise ApiError(400, "invalid_title", "title 必须是 1..120 字符的非空字符串")
        if not isinstance(description, str) or len(description) > 4000:
            raise ApiError(400, "invalid_description", "description 必须是不超过 4000 字符的字符串")
        if not isinstance(allow_destructive, bool):
            raise ApiError(400, "invalid_request", "allow_destructive 必须是布尔值")
        steps = plan.normalize_steps(steps_raw)

        def work(c: sqlite3.Connection, now: float) -> tuple[int, dict[str, Any]]:
            row = self._target_row(c, target_id)
            snap = self._live_snapshot(row)
            findings = plan.lint_steps(snap["tables"], steps, allow_destructive)
            if plan.has_blocks(findings):
                self.metrics.inc("plinth_changesets_linted_total", {"result": "blocked"})
                raise ApiError(422, "lint_failed", "静态护栏未通过，无法发布变更集", extra={
                    "findings": findings,
                    "counts": plan.summarize_findings(findings),
                })
            self.metrics.inc("plinth_changesets_linted_total", {"result": "ok"})
            version = int(c.execute(
                "SELECT COALESCE(MAX(version), 0) AS v FROM changesets WHERE target_id=?", (target_id,)
            ).fetchone()["v"]) + 1
            cs_id = new_id("cs")
            checksum = plan.checksum_for(target_id, steps, allow_destructive)
            c.execute(
                "INSERT INTO changesets(id, target_id, version, title, description, steps, "
                "allow_destructive, checksum, created_by, created_by_id, created_at, lint_findings) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (cs_id, target_id, version, title.strip(), description, canonical(steps),
                 int(allow_destructive), checksum, actor, actor_id, now, canonical(findings)),
            )
            counts = plan.summarize_findings(findings)
            self.audit.append(c, now, actor, "changeset.published", cs_id, {
                "target_id": target_id, "version": version, "title": title.strip(),
                "step_count": len(steps), "checksum": checksum,
                "allow_destructive": allow_destructive, "warnings": counts["warn"],
            })
            self.metrics.inc("plinth_changesets_published_total")
            cs_row = c.execute("SELECT * FROM changesets WHERE id=?", (cs_id,)).fetchone()
            return 201, {"changeset": self._changeset_view(cs_row)}

        return self._mutate(work, idem=idem)

    def list_changesets(self, target_id: str | None = None) -> dict[str, Any]:
        with self.db.read() as c:
            if target_id is not None:
                self._target_row(c, target_id)
                rows = c.execute(
                    "SELECT * FROM changesets WHERE target_id=? ORDER BY version DESC", (target_id,)
                ).fetchall()
            else:
                rows = c.execute("SELECT * FROM changesets ORDER BY created_at DESC LIMIT 200").fetchall()
        return {"items": [self._changeset_view(r) for r in rows]}

    def get_changeset(self, changeset_id: str) -> dict[str, Any]:
        with self.db.read() as c:
            row = self._changeset_row(c, changeset_id)
        return {"changeset": self._changeset_view(row)}

    # ------------------------------------------------------------------
    # 发布单
    # ------------------------------------------------------------------

    def _job_view(self, row: Any) -> dict[str, Any]:
        return {
            "id": row["id"], "kind": row["kind"], "release_id": row["release_id"],
            "state": row["state"], "attempts": row["attempts"], "max_attempts": row["max_attempts"],
            "lease_owner": row["lease_owner"], "lease_until": row["lease_until"],
            "visible_at": row["visible_at"], "last_error": row["last_error"],
            "created_at": row["created_at"], "updated_at": row["updated_at"],
        }

    def _release_view_locked(self, c: sqlite3.Connection, row: Any,
                             with_steps: bool = False) -> dict[str, Any]:
        error = None
        if row["error_code"]:
            error = {
                "code": row["error_code"], "message": row["error_message"] or "",
                "detail": _loads(row["error_detail"], {}),
            }
        job = c.execute(
            "SELECT * FROM jobs WHERE release_id=? ORDER BY id DESC LIMIT 1", (row["id"],)
        ).fetchone()
        view: dict[str, Any] = {
            "id": row["id"],
            "target_id": row["target_id"],
            "changeset_id": row["changeset_id"],
            "changeset_version": row["changeset_version"],
            "state": row["state"],
            "base_fingerprint": row["base_fingerprint"],
            "note": row["note"],
            "created_by": row["created_by"],
            "created_by_id": row["created_by_id"],
            "created_at": row["created_at"],
            "approved_by": row["approved_by"],
            "approved_by_id": row["approved_by_id"],
            "approved_at": row["approved_at"],
            "rejected_by": row["rejected_by"],
            "rejected_reason": row["rejected_reason"],
            "cancel_requested": bool(row["cancel_requested"]),
            "cancelled_by": row["cancelled_by"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
            "error": error,
            "rollback_requested_by": row["rollback_requested_by"],
            "rollback_force": bool(row["rollback_force"]),
            "rollback_report": _loads(row["rollback_report"], {}),
            "job": self._job_view(job) if job is not None else None,
        }
        if with_steps:
            step_rows = c.execute(
                "SELECT * FROM step_runs WHERE release_id=? ORDER BY step_index ASC", (row["id"],)
            ).fetchall()
            view["steps"] = [{
                "step_index": sr["step_index"],
                "step_key": sr["step_key"],
                "op": sr["op"],
                "status": sr["status"],
                "attempts": sr["attempts"],
                "detail": _loads(sr["detail"], {}),
                "inverse": _loads(sr["inverse"], None),
                "started_at": sr["started_at"],
                "finished_at": sr["finished_at"],
            } for sr in step_rows]
            cs = c.execute("SELECT * FROM changesets WHERE id=?", (row["changeset_id"],)).fetchone()
            cs_steps = _loads(cs["steps"], []) if cs is not None else []
            view["plan_steps"] = [
                {"step_index": i, "step_key": s["key"], "op": s["op"],
                 "summary": self._step_summary(s)}
                for i, s in enumerate(cs_steps)
            ]
            if cs is not None:
                view["changeset"] = {
                    "id": cs["id"], "version": cs["version"], "title": cs["title"],
                    "allow_destructive": bool(cs["allow_destructive"]),
                }
        return view

    @staticmethod
    def _step_summary(step: dict[str, Any]) -> str:
        op = step["op"]
        t = step.get("table", "")
        if op == "create_table":
            return f"create_table {t} ({len(step['columns'])} 列)"
        if op == "add_column":
            return f"add_column {t}.{step['column']['name']} {step['column']['type']}"
        if op == "create_index":
            return f"create_index {step['name']} ON {t}({', '.join(step['columns'])})"
        if op == "drop_index":
            return f"drop_index {step['name']} ON {t}"
        if op == "drop_column":
            return f"drop_column {t}.{step['column']}"
        if op == "drop_table":
            return f"drop_table {t}"
        if op == "backfill":
            return f"backfill {t} ({len(step['set'])} 列, batch={step['batch_size']})"
        if op == "verify":
            return f"verify {t} {step['check']}"
        return op

    def create_release(self, target_id: str, changeset_id: str, note: str, actor: str,
                       actor_id: str = "", idem: dict[str, Any] | None = None
                       ) -> tuple[int, dict[str, Any], bool]:
        if not isinstance(note, str) or len(note) > 500:
            raise ApiError(400, "invalid_note", "note 必须是不超过 500 字符的字符串")

        def work(c: sqlite3.Connection, now: float) -> tuple[int, dict[str, Any]]:
            target = self._target_row(c, target_id)
            cs = self._changeset_row(c, changeset_id)
            if cs["target_id"] != target_id:
                raise ApiError(409, "changeset_target_mismatch", "变更集不属于该目标库")
            active = c.execute(
                f"SELECT id FROM releases WHERE target_id=? AND state IN ({','.join('?' * len(ACTIVE_RELEASE_STATES))})",
                (target_id, *ACTIVE_RELEASE_STATES),
            ).fetchone()
            if active is not None:
                raise ApiError(409, "target_busy", "目标库已有活跃发布单",
                               extra={"active_release_id": active["id"]})
            snap = self._live_snapshot(target)
            steps = _loads(cs["steps"], [])
            findings = plan.lint_steps(snap["tables"], steps, bool(cs["allow_destructive"]))
            if plan.has_blocks(findings):
                raise ApiError(409, "plan_invalid",
                               "按目标库当前 Schema 重新校验未通过，请基于最新结构发布新版本变更集",
                               extra={"findings": findings})
            rid = new_id("r")
            c.execute(
                "INSERT INTO releases(id, target_id, changeset_id, changeset_version, state, "
                "base_fingerprint, note, created_by, created_by_id, created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?)",
                (rid, target_id, changeset_id, cs["version"], "pending_approval",
                 snap["fingerprint"], note, actor, actor_id, now),
            )
            self.audit.append(c, now, actor, "release.created", rid, {
                "target_id": target_id, "changeset_id": changeset_id,
                "changeset_version": cs["version"], "base_fingerprint": snap["fingerprint"],
            })
            self.metrics.inc("plinth_releases_created_total")
            row = c.execute("SELECT * FROM releases WHERE id=?", (rid,)).fetchone()
            return 201, {"release": self._release_view_locked(c, row, with_steps=True)}

        return self._mutate(work, idem=idem)

    def _enqueue_job_locked(self, c: sqlite3.Connection, kind: str, release_id: str, now: float) -> int:
        cur = c.execute(
            "INSERT INTO jobs(kind, release_id, state, attempts, max_attempts, lease_owner, "
            "lease_token, lease_until, visible_at, last_error, created_at, updated_at) "
            "VALUES (?,?,'queued',0,?,'',0,NULL,?,'',?,?)",
            (kind, release_id, self.settings.max_attempts, now, now, now),
        )
        return int(cur.lastrowid)

    def approve_release(self, release_id: str, actor: str, actor_id: str,
                        idem: dict[str, Any] | None = None) -> tuple[int, dict[str, Any], bool]:
        def work(c: sqlite3.Connection, now: float) -> tuple[int, dict[str, Any]]:
            row = self._release_row(c, release_id)
            if row["state"] != "pending_approval":
                raise ApiError(409, "invalid_state", f"发布单当前状态 {row['state']} 不可审批")
            if actor_id and row["created_by_id"] and actor_id == row["created_by_id"]:
                raise ApiError(403, "self_approval_forbidden", "提交人不能审批自己创建的发布单")
            upd = c.execute(
                "UPDATE releases SET state='queued', approved_by=?, approved_by_id=?, approved_at=? "
                "WHERE id=? AND state='pending_approval'",
                (actor, actor_id, now, release_id),
            )
            if upd.rowcount != 1:
                raise ApiError(409, "invalid_state", "发布单状态已变化，请刷新后重试")
            job_id = self._enqueue_job_locked(c, "migrate", release_id, now)
            self.audit.append(c, now, actor, "release.approved", release_id, {
                "job_id": job_id, "changeset_version": row["changeset_version"],
            })
            new_row = c.execute("SELECT * FROM releases WHERE id=?", (release_id,)).fetchone()
            return 200, {"release": self._release_view_locked(c, new_row, with_steps=True)}

        return self._mutate(work, idem=idem)

    def reject_release(self, release_id: str, reason: str, actor: str, actor_id: str = "",
                       idem: dict[str, Any] | None = None) -> tuple[int, dict[str, Any], bool]:
        if not isinstance(reason, str) or len(reason) > 500:
            raise ApiError(400, "invalid_reason", "reason 必须是不超过 500 字符的字符串")

        def work(c: sqlite3.Connection, now: float) -> tuple[int, dict[str, Any]]:
            row = self._release_row(c, release_id)
            if row["state"] != "pending_approval":
                raise ApiError(409, "invalid_state", f"发布单当前状态 {row['state']} 不可驳回")
            c.execute(
                "UPDATE releases SET state='rejected', rejected_by=?, rejected_reason=?, finished_at=? "
                "WHERE id=? AND state='pending_approval'",
                (actor, reason, now, release_id),
            )
            self.audit.append(c, now, actor, "release.rejected", release_id, {"reason": reason})
            new_row = c.execute("SELECT * FROM releases WHERE id=?", (release_id,)).fetchone()
            return 200, {"release": self._release_view_locked(c, new_row, with_steps=True)}

        return self._mutate(work, idem=idem)

    def cancel_release(self, release_id: str, actor: str, actor_id: str = "",
                       idem: dict[str, Any] | None = None) -> tuple[int, dict[str, Any], bool]:
        def work(c: sqlite3.Connection, now: float) -> tuple[int, dict[str, Any]]:
            row = self._release_row(c, release_id)
            state = row["state"]
            if state in ("pending_approval", "queued"):
                c.execute(
                    "UPDATE releases SET state='cancelled', cancelled_by=?, finished_at=?, "
                    "cancel_requested=1, error_code='cancelled', error_message='发布单被取消' "
                    "WHERE id=? AND state IN ('pending_approval','queued')",
                    (actor, now, release_id),
                )
                c.execute(
                    "UPDATE jobs SET state='cancelled', updated_at=? WHERE release_id=? AND state='queued'",
                    (now, release_id),
                )
                self.audit.append(c, now, actor, "release.cancelled", release_id,
                                  {"previous_state": state, "during": "pre_run"})
                self.metrics.inc("plinth_releases_cancelled_total")
                action = "cancelled"
            elif state == "running":
                c.execute("UPDATE releases SET cancel_requested=1, cancelled_by=? WHERE id=?", (actor, release_id))
                self.audit.append(c, now, actor, "release.cancel_requested", release_id,
                                  {"during": "running"})
                action = "cancel_requested"
            else:
                raise ApiError(409, "invalid_state", f"发布单当前状态 {state} 不可取消")
            new_row = c.execute("SELECT * FROM releases WHERE id=?", (release_id,)).fetchone()
            return 200, {
                "action": action,
                "release": self._release_view_locked(c, new_row, with_steps=True),
            }

        return self._mutate(work, idem=idem)

    def request_rollback(self, release_id: str, force: bool, actor: str, actor_id: str = "",
                         idem: dict[str, Any] | None = None) -> tuple[int, dict[str, Any], bool]:
        if not isinstance(force, bool):
            raise ApiError(400, "invalid_request", "force 必须是布尔值")

        def work(c: sqlite3.Connection, now: float) -> tuple[int, dict[str, Any]]:
            row = self._release_row(c, release_id)
            if row["state"] not in REQUESTABLE_ROLLBACK_STATES:
                raise ApiError(409, "invalid_state", f"发布单当前状态 {row['state']} 不可回滚")
            done_steps = c.execute(
                "SELECT step_index, step_key, op FROM step_runs WHERE release_id=? AND status='succeeded' "
                "ORDER BY step_index ASC", (release_id,)
            ).fetchall()
            if not done_steps:
                raise ApiError(409, "nothing_to_rollback", "没有已成功执行的步骤可回滚")
            irreversible = [
                {"step_key": s["step_key"], "op": s["op"]}
                for s in done_steps if s["op"] in plan.IRREVERSIBLE_OPS
            ]
            if irreversible and not force:
                raise ApiError(409, "irreversible_steps",
                               "存在不可逆步骤（drop_column/drop_table/backfill），需要 force=true 才能部分回滚",
                               extra={"irreversible_steps": irreversible})
            other = c.execute(
                f"SELECT id FROM releases WHERE target_id=? AND id<>? AND state IN "
                f"({','.join('?' * len(ACTIVE_RELEASE_STATES))})",
                (row["target_id"], release_id, *ACTIVE_RELEASE_STATES),
            ).fetchone()
            if other is not None:
                raise ApiError(409, "target_busy", "目标库上存在其他活跃发布单，无法回滚",
                               extra={"active_release_id": other["id"]})
            try:
                c.execute(
                    "UPDATE releases SET state='rolling_back', rollback_requested_by=?, rollback_force=?, "
                    "rollback_report='{}' WHERE id=?",
                    (actor, int(force), release_id),
                )
            except sqlite3.IntegrityError as exc:
                raise ApiError(409, "target_busy", "目标库上存在其他活跃发布单，无法回滚") from exc
            job_id = self._enqueue_job_locked(c, "rollback", release_id, now)
            self.audit.append(c, now, actor, "release.rollback_requested", release_id, {
                "force": force, "job_id": job_id, "irreversible_steps": irreversible,
                "previous_state": row["state"],
            })
            self.metrics.inc("plinth_rollbacks_requested_total")
            new_row = c.execute("SELECT * FROM releases WHERE id=?", (release_id,)).fetchone()
            return 200, {"release": self._release_view_locked(c, new_row, with_steps=True)}

        return self._mutate(work, idem=idem)

    def list_releases(self, target_id: str | None = None, state: str | None = None,
                      limit: int = 100) -> dict[str, Any]:
        clauses: list[str] = []
        params: list[Any] = []
        if target_id:
            clauses.append("target_id=?")
            params.append(target_id)
        if state:
            clauses.append("state=?")
            params.append(state)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        with self.db.read() as c:
            rows = c.execute(
                f"SELECT * FROM releases{where} ORDER BY created_at DESC, id DESC LIMIT ?",
                tuple(params) + (int(limit),),
            ).fetchall()
            items = [self._release_view_locked(c, r) for r in rows]
        return {"items": items}

    def get_release(self, release_id: str) -> dict[str, Any]:
        with self.db.read() as c:
            row = self._release_row(c, release_id)
            view = self._release_view_locked(c, row, with_steps=True)
        return {"release": view}

    def list_backfills(self, target_id: str | None = None) -> dict[str, Any]:
        with self.db.read() as c:
            if target_id:
                rows = c.execute(
                    "SELECT * FROM backfill_state WHERE target_id=? ORDER BY updated_at DESC", (target_id,)
                ).fetchall()
            else:
                rows = c.execute("SELECT * FROM backfill_state ORDER BY updated_at DESC LIMIT 200").fetchall()
        items = [{
            "target_id": r["target_id"], "checkpoint_key": r["checkpoint_key"],
            "table": r["table_name"], "key_column": r["key_col"],
            "last_key": _loads(r["last_key"], None),
            "rows_scanned": r["rows_scanned"], "rows_changed": r["rows_changed"],
            "batches": r["batches"], "state": r["state"],
            "created_at": r["created_at"], "updated_at": r["updated_at"],
        } for r in rows]
        return {"items": items}

    def list_jobs(self, limit: int = 100) -> dict[str, Any]:
        with self.db.read() as c:
            rows = c.execute("SELECT * FROM jobs ORDER BY id DESC LIMIT ?", (int(limit),)).fetchall()
        return {"items": [self._job_view(r) for r in rows]}

    # ------------------------------------------------------------------
    # 作业队列：认领（租约 + 围栏令牌）
    # ------------------------------------------------------------------

    def _claim_job(self, owner: str, now: float) -> dict[str, Any] | None:
        with self.db.write() as c:
            while True:
                row = c.execute(
                    "SELECT * FROM jobs WHERE (state='queued' AND visible_at<=?) "
                    "OR (state='leased' AND lease_until IS NOT NULL AND lease_until<=?) "
                    "ORDER BY id ASC LIMIT 1",
                    (now, now),
                ).fetchone()
                if row is None:
                    return None
                if row["state"] == "leased":
                    # 上一个持有者租约到期：留下审计，必要时直接判死信
                    self.metrics.inc("plinth_lease_expired_total", {"kind": row["kind"]})
                    self.audit.append(c, now, "system", "job.lease_expired", row["release_id"], {
                        "job_id": row["id"], "kind": row["kind"], "attempts": row["attempts"],
                        "max_attempts": row["max_attempts"], "lease_owner": row["lease_owner"],
                    })
                    if int(row["attempts"]) >= int(row["max_attempts"]):
                        self._exhaust_locked(c, row, now, row["last_error"] or "lease_expired")
                        continue
                token = int(row["lease_token"]) + 1
                attempts = int(row["attempts"]) + 1
                c.execute(
                    "UPDATE jobs SET state='leased', lease_owner=?, lease_token=?, lease_until=?, "
                    "attempts=?, updated_at=? WHERE id=? AND state=? AND lease_token=?",
                    (owner, token, now + self.settings.lease_ttl, attempts, now,
                     row["id"], row["state"], row["lease_token"]),
                )
                self.metrics.inc("plinth_jobs_claimed_total", {"kind": row["kind"]})
                job = dict(row)
                job.update({"state": "leased", "lease_owner": owner, "lease_token": token,
                            "attempts": attempts})
                return job

    def tick(self, worker_id: str | None = None, max_jobs: int = 1,
             now: float | None = None) -> dict[str, Any]:
        owner = worker_id or self.worker_id
        processed: list[dict[str, Any]] = []
        with self._run_serial:
            for _ in range(max(0, int(max_jobs))):
                claim_now = self.clock.now() if now is None else now
                job = self._claim_job(owner, claim_now)
                if job is None:
                    break
                result = self._execute_job(job)
                processed.append(result)
            self._last_tick_at = self.clock.now()
            with self.db.read() as c:
                remaining = int(c.execute(
                    "SELECT COUNT(*) AS n FROM jobs WHERE state IN ('queued','leased')"
                ).fetchone()["n"])
        return {"worker": owner, "processed": processed, "remaining": remaining}

    def _execute_job(self, job: dict[str, Any]) -> dict[str, Any]:
        lease = Lease(job_id=int(job["id"]), token=int(job["lease_token"]),
                      release_id=str(job["release_id"]), kind=str(job["kind"]),
                      owner=str(job["lease_owner"]), attempts=int(job["attempts"]))
        try:
            if lease.kind == "migrate":
                return self._run_migrate(lease)
            return self._run_rollback(lease)
        except LeaseLost:
            self.metrics.inc("plinth_lease_lost_total")
            return {"job_id": lease.job_id, "kind": lease.kind, "result": "lease_lost"}

    # ------------------------------------------------------------------
    # 迁移执行
    # ------------------------------------------------------------------

    def _get_step_run(self, release_id: str, idx: int) -> Any:
        return self.db.query_one(
            "SELECT * FROM step_runs WHERE release_id=? AND step_index=?", (release_id, idx)
        )

    def _get_step_inverse(self, release_id: str, idx: int) -> Any:
        row = self.db.query_one(
            "SELECT inverse FROM step_runs WHERE release_id=? AND step_index=?", (release_id, idx)
        )
        if row is None:
            return None
        return _loads(row["inverse"], None)

    def _cancel_requested(self, release_id: str) -> bool:
        row = self.db.query_one("SELECT cancel_requested FROM releases WHERE id=?", (release_id,))
        return bool(row is not None and int(row["cancel_requested"]))

    def _mark_running(self, lease: Lease, first_start: bool) -> tuple[bool, str | None]:
        now = self.clock.now()
        outcome: dict[str, Any] = {"runnable": True, "state": None}

        def work(c: sqlite3.Connection) -> None:
            c.execute("UPDATE jobs SET lease_until=?, updated_at=? WHERE id=?",
                      (now + self.settings.lease_ttl, now, lease.job_id))
            row = c.execute("SELECT * FROM releases WHERE id=?", (lease.release_id,)).fetchone()
            if row is None or row["state"] not in ("queued", "running"):
                outcome["runnable"] = False
                outcome["state"] = None if row is None else row["state"]
                if row is not None and row["state"] == "cancelled":
                    c.execute("UPDATE jobs SET state='done', lease_owner='', updated_at=? WHERE id=?",
                              (now, lease.job_id))
                return
            c.execute(
                "UPDATE releases SET state='running', started_at=COALESCE(started_at, ?), "
                "error_code=NULL, error_message=NULL, error_detail='{}' WHERE id=?",
                (now, lease.release_id),
            )
            if first_start:
                self.audit.append(c, now, self._worker_actor(lease), "release.started",
                                  lease.release_id, {
                                      "changeset_version": row["changeset_version"],
                                      "base_fingerprint": row["base_fingerprint"],
                                  })

        self._fenced(lease, work)
        return bool(outcome["runnable"]), outcome["state"]

    def _run_migrate(self, lease: Lease) -> dict[str, Any]:
        with self.db.read() as c:
            rel = c.execute("SELECT * FROM releases WHERE id=?", (lease.release_id,)).fetchone()
            if rel is None:
                raise LeaseLost()
            target = c.execute("SELECT * FROM targets WHERE id=?", (rel["target_id"],)).fetchone()
            cs = c.execute("SELECT * FROM changesets WHERE id=?", (rel["changeset_id"],)).fetchone()
        target_path = self._target_path(target)
        steps = _loads(cs["steps"], [])

        # 目标状态守卫：已被外部取消/驳回
        if rel["state"] in ("cancelled", "rejected"):
            return {"job_id": lease.job_id, "kind": lease.kind, "result": "cancelled"}

        first_start = rel["started_at"] is None
        if first_start:
            # 漂移门禁：基线与当前实时 Schema 不一致则拒绝执行（fail-closed）
            try:
                gate = self._drift_gate(rel, target, target_path)
            except RetryableFailure as exc:
                return self._requeue_or_exhaust(lease, rel, None, exc.message)
            except sqlite3.OperationalError as exc:
                return self._requeue_or_exhaust(lease, rel, None, f"控制面繁忙: {exc}")
            if gate is not None:
                return self._fail_step_release(lease, rel, target, target_path, None, None, gate)

        runnable, state = self._mark_running(lease, first_start)
        if not runnable:
            return {"job_id": lease.job_id, "kind": lease.kind,
                    "result": "cancelled" if state == "cancelled" else "skipped"}

        last_idx: int | None = None
        try:
            for idx, step in enumerate(steps):
                if self._cancel_requested(rel["id"]):
                    return self._finish_cancelled(lease, rel)
                sr = self._get_step_run(rel["id"], idx)
                if sr is not None and sr["status"] == "succeeded":
                    continue
                last_idx = idx
                self._prepare_step_run(lease, rel, step, idx)
                try:
                    detail, inverse = self._apply_step(lease, rel, target, target_path, step, idx)
                except CancelledDuringStep as cexc:
                    return self._finish_cancelled(lease, rel, step_index=idx, step_detail=cexc.detail)
                except DomainFailure as df:
                    return self._fail_step_release(lease, rel, target, target_path, step, idx, df)
                self._complete_step(lease, rel, step, idx, detail, inverse)
            return self._finish_success(lease, rel, target, target_path, len(steps))
        except sqlite3.OperationalError as exc:
            if _is_busy_error(exc):
                return self._requeue_or_exhaust(lease, rel, last_idx, f"控制面繁忙: {exc}")
            return self._requeue_or_exhaust(lease, rel, last_idx, f"OperationalError: {exc}")
        except RetryableFailure as exc:
            return self._requeue_or_exhaust(lease, rel, last_idx, exc.message)
        except LeaseLost:
            raise
        except Exception as exc:  # noqa: BLE001 - 意外异常按可重试处理，超过上限判死信
            return self._requeue_or_exhaust(lease, rel, last_idx, f"{type(exc).__name__}: {exc}")

    def _drift_gate(self, rel: Any, target: Any, target_path: str) -> DomainFailure | None:
        if not os.path.exists(target_path):
            return DomainFailure("target_missing", "目标库文件不存在")
        try:
            snap = schema.snapshot_file(target_path, self.settings.target_timeout)
        except sqlite3.OperationalError as exc:
            if _is_busy_error(exc):
                raise RetryableFailure(f"目标库繁忙: {exc}") from exc
            return DomainFailure("target_unavailable", f"无法读取目标库: {exc}")
        except sqlite3.Error as exc:
            return DomainFailure("target_unavailable", f"无法读取目标库: {exc}")
        if snap["fingerprint"] == rel["base_fingerprint"]:
            return None
        expected_tables = _loads(target["expected_snapshot"], {"tables": {}}).get("tables", {})
        diff = schema.diff_tables(expected_tables, snap["tables"])
        return DomainFailure(
            "drift_detected",
            "目标库 Schema 在发布单创建后发生了漂移，拒绝执行（基线指纹已过期）",
            {"base_fingerprint": rel["base_fingerprint"], "live_fingerprint": snap["fingerprint"],
             "diff_vs_expected": diff},
        )

    def _prepare_step_run(self, lease: Lease, rel: Any, step: dict[str, Any], idx: int) -> None:
        now = self.clock.now()

        def work(c: sqlite3.Connection) -> None:
            c.execute("UPDATE jobs SET lease_until=?, updated_at=? WHERE id=?",
                      (now + self.settings.lease_ttl, now, lease.job_id))
            existing = c.execute(
                "SELECT id FROM step_runs WHERE release_id=? AND step_index=?", (rel["id"], idx)
            ).fetchone()
            if existing is None:
                c.execute(
                    "INSERT INTO step_runs(release_id, step_index, step_key, op, status, attempts, "
                    "detail, started_at) VALUES (?,?,?,?,'running',1,'{}',?)",
                    (rel["id"], idx, step["key"], step["op"], now),
                )
            else:
                c.execute(
                    "UPDATE step_runs SET status='running', attempts=attempts+1, "
                    "started_at=COALESCE(started_at, ?), finished_at=NULL WHERE id=?",
                    (now, existing["id"]),
                )

        self._fenced(lease, work)

    def _record_step_inverse(self, lease: Lease, release_id: str, idx: int, inverse: dict[str, Any]) -> None:
        def work(c: sqlite3.Connection) -> None:
            c.execute(
                "UPDATE step_runs SET inverse=? WHERE release_id=? AND step_index=?",
                (canonical(inverse), release_id, idx),
            )

        self._fenced(lease, work)

    def _complete_step(self, lease: Lease, rel: Any, step: dict[str, Any], idx: int,
                       detail: dict[str, Any], inverse: dict[str, Any] | None) -> None:
        now = self.clock.now()

        def work(c: sqlite3.Connection) -> None:
            c.execute("UPDATE jobs SET lease_until=?, updated_at=? WHERE id=?",
                      (now + self.settings.lease_ttl, now, lease.job_id))
            c.execute(
                "UPDATE step_runs SET status='succeeded', detail=?, "
                "inverse=COALESCE(?, inverse), finished_at=? WHERE release_id=? AND step_index=?",
                (canonical(detail), None if inverse is None else canonical(inverse),
                 now, rel["id"], idx),
            )
            self.audit.append(c, now, self._worker_actor(lease), "step.succeeded", rel["id"], {
                "step_index": idx, "step_key": step["key"], "op": step["op"], "detail": detail,
            })

        self._fenced(lease, work)
        self.metrics.inc("plinth_steps_total", {"op": step["op"], "status": "succeeded"})

    # ------------------------------------------------------------------
    # 单步执行（DDL / 回填 / 校验）
    # ------------------------------------------------------------------

    def _apply_step(self, lease: Lease, rel: Any, target: Any, target_path: str,
                    step: dict[str, Any], idx: int) -> tuple[dict[str, Any], dict[str, Any] | None]:
        op = step["op"]
        if op == "create_table":
            return self._op_create_table(target_path, step), None
        if op == "add_column":
            return self._op_add_column(target_path, step), None
        if op == "create_index":
            return self._op_create_index(target_path, step), None
        if op == "drop_index":
            return self._op_drop_index(lease, rel, target_path, step, idx)
        if op == "drop_column":
            return self._op_drop_column(target_path, step), None
        if op == "drop_table":
            return self._op_drop_table(target_path, step), None
        if op == "verify":
            return self._op_verify(target_path, step), None
        if op == "backfill":
            detail, inverse = self._run_backfill(lease, rel, target, target_path, step, idx)
            return detail, inverse
        raise DomainFailure("unknown_op", f"未知操作: {op}")

    def _op_create_table(self, target_path: str, step: dict[str, Any]) -> dict[str, Any]:
        table = step["table"]
        expected = plan.table_from_create(step)

        def fn(conn: sqlite3.Connection) -> dict[str, Any]:
            snap = schema.introspect_conn(conn)
            if table in snap["tables"]:
                cur = snap["tables"][table]
                if cur["columns"] == expected["columns"] and not cur["indexes"]:
                    return {"table": table, "columns": len(expected["columns"]), "already_applied": True}
                raise DomainFailure("step_conflict", f"表 {table} 已存在且结构与计划不一致",
                                    {"table": table})
            _exec(conn, plan.render_create_table(step))
            return {"table": table, "columns": len(expected["columns"]), "already_applied": False}

        detail = self._with_target(target_path, fn)
        self._fault("after_ddl_commit", op="create_table", table=table)
        return detail

    def _op_add_column(self, target_path: str, step: dict[str, Any]) -> dict[str, Any]:
        table = step["table"]
        expected_col = plan.column_from_add(step)

        def fn(conn: sqlite3.Connection) -> dict[str, Any]:
            snap = schema.introspect_conn(conn)
            tdef = snap["tables"].get(table)
            if tdef is None:
                raise DomainFailure("step_conflict", f"表 {table} 不存在", {"table": table})
            existing = next((c for c in tdef["columns"] if c["name"] == expected_col["name"]), None)
            if existing is not None:
                if existing == expected_col:
                    return {"table": table, "column": expected_col["name"], "already_applied": True}
                raise DomainFailure("step_conflict",
                                    f"表 {table} 已存在列 {expected_col['name']} 且定义不同", {"table": table})
            _exec(conn, plan.render_add_column(step))
            return {"table": table, "column": expected_col["name"], "already_applied": False}

        detail = self._with_target(target_path, fn)
        self._fault("after_ddl_commit", op="add_column", table=table,
                    column=expected_col["name"])
        return detail

    def _op_create_index(self, target_path: str, step: dict[str, Any]) -> dict[str, Any]:
        table = step["table"]
        expected_idx = plan.index_from_create(step)

        def fn(conn: sqlite3.Connection) -> dict[str, Any]:
            snap = schema.introspect_conn(conn)
            tdef = snap["tables"].get(table)
            if tdef is None:
                raise DomainFailure("step_conflict", f"表 {table} 不存在", {"table": table})
            for tname, other in snap["tables"].items():
                for ix in other["indexes"]:
                    if ix["name"] == expected_idx["name"]:
                        if tname == table and ix == expected_idx:
                            return {"index": expected_idx["name"], "table": table,
                                    "already_applied": True}
                        raise DomainFailure("step_conflict",
                                            f"索引名 {expected_idx['name']} 已存在于表 {tname}",
                                            {"table": tname})
            missing = [c for c in expected_idx["columns"]
                       if not any(x["name"] == c for x in tdef["columns"])]
            if missing:
                raise DomainFailure("step_conflict", f"表 {table} 缺少列 {missing}", {"missing": missing})
            _exec(conn, plan.render_create_index(step))
            return {"index": expected_idx["name"], "table": table,
                    "columns": expected_idx["columns"], "unique": expected_idx["unique"],
                    "already_applied": False}

        detail = self._with_target(target_path, fn)
        self._fault("after_ddl_commit", op="create_index", name=expected_idx["name"])
        return detail

    def _op_drop_index(self, lease: Lease, rel: Any, target_path: str,
                       step: dict[str, Any], idx: int) -> tuple[dict[str, Any], Any]:
        table = step["table"]
        name = step["name"]

        def probe(conn: sqlite3.Connection) -> tuple[str, dict[str, Any] | None]:
            snap = schema.introspect_conn(conn)
            for ix in snap["tables"].get(table, {}).get("indexes", []):
                if ix["name"] == name:
                    return "present", ix
            for other_name, tdef in snap["tables"].items():
                if any(ix["name"] == name for ix in tdef.get("indexes", [])):
                    raise DomainFailure("step_conflict",
                                        f"索引 {name} 属于表 {other_name}，不能从 {table} 删除")
            return "absent", None

        state, here = self._with_target(target_path, probe)
        existing_inverse = self._get_step_inverse(rel["id"], idx)
        if state == "absent":
            return {"table": table, "index": name, "already_applied": True}, existing_inverse
        assert here is not None
        # 先落库 inverse，再改目标库：保证崩溃重试后回滚仍能重建索引
        self._record_step_inverse(lease, rel["id"], idx, here)

        def drop(conn: sqlite3.Connection) -> dict[str, Any]:
            _exec(conn, f"DROP INDEX {sql_ident(name)}")
            return {"table": table, "index": name, "already_applied": False,
                    "unique": here["unique"], "columns": here["columns"]}

        detail = self._with_target(target_path, drop)
        self._fault("after_ddl_commit", op="drop_index", name=name)
        return detail, here

    def _op_drop_column(self, target_path: str, step: dict[str, Any]) -> dict[str, Any]:
        table = step["table"]
        column = step["column"]

        def fn(conn: sqlite3.Connection) -> dict[str, Any]:
            snap = schema.introspect_conn(conn)
            tdef = snap["tables"].get(table)
            if tdef is None:
                raise DomainFailure("step_conflict", f"表 {table} 不存在", {"table": table})
            if not any(c["name"] == column for c in tdef["columns"]):
                return {"table": table, "column": column, "already_applied": True}
            _exec(conn, f"ALTER TABLE {sql_ident(table)} DROP COLUMN {sql_ident(column)}")
            return {"table": table, "column": column, "already_applied": False}

        detail = self._with_target(target_path, fn)
        self._fault("after_ddl_commit", op="drop_column", table=table, column=column)
        return detail

    def _op_drop_table(self, target_path: str, step: dict[str, Any]) -> dict[str, Any]:
        table = step["table"]

        def fn(conn: sqlite3.Connection) -> dict[str, Any]:
            snap = schema.introspect_conn(conn)
            if table not in snap["tables"]:
                return {"table": table, "already_applied": True}
            _exec(conn, f"DROP TABLE {sql_ident(table)}")
            return {"table": table, "already_applied": False}

        detail = self._with_target(target_path, fn)
        self._fault("after_ddl_commit", op="drop_table", table=table)
        return detail

    def _op_verify(self, target_path: str, step: dict[str, Any]) -> dict[str, Any]:
        table = step["table"]

        def fn(conn: sqlite3.Connection) -> dict[str, Any]:
            snap = schema.introspect_conn(conn)
            if table not in snap["tables"]:
                raise DomainFailure("step_conflict", f"表 {table} 不存在", {"table": table})
            check = step["check"]
            cond = step.get("condition")
            base = f"SELECT COUNT(*) FROM {sql_ident(table)}"
            sql = base + (f" WHERE ({cond})" if cond else "")
            cnt = int(conn.execute(sql).fetchone()[0])
            if check == "zero_rows":
                if cnt != 0:
                    raise DomainFailure(
                        "verify_failed",
                        f"数据契约未通过：表 {table} 上有 {cnt} 行满足 ({cond})",
                        {"check": "zero_rows", "table": table, "condition": cond,
                         "actual": cnt, "expected": 0},
                    )
                return {"table": table, "check": "zero_rows", "condition": cond, "actual": 0}
            min_rows = int(step["min_rows"])
            if cnt < min_rows:
                raise DomainFailure(
                    "verify_failed",
                    f"数据契约未通过：表 {table} 只有 {cnt} 行（要求 ≥ {min_rows}）",
                    {"check": "min_rows", "table": table, "condition": cond,
                     "actual": cnt, "expected": min_rows},
                )
            return {"table": table, "check": "min_rows", "condition": cond,
                    "actual": cnt, "expected": min_rows}

        return self._with_target(target_path, fn)

    # ------------------------------------------------------------------
    # 在线分批回填（检查点续跑 / 限速 / 取消）
    # ------------------------------------------------------------------

    def _run_backfill(self, lease: Lease, rel: Any, target: Any, target_path: str,
                      step: dict[str, Any], idx: int) -> tuple[dict[str, Any], Any]:
        rid = rel["id"]
        tid = target["id"]
        ck_key = plan.backfill_checkpoint_key(step)
        table = step["table"]
        key_col = step["key_column"]
        batch = step["batch_size"]
        rate = step["rate_per_sec"]
        max_rows = step["max_rows"]

        ck = self.db.query_one(
            "SELECT * FROM backfill_state WHERE target_id=? AND checkpoint_key=?", (tid, ck_key)
        )
        if ck is not None and step.get("restart"):
            def reset(c: sqlite3.Connection) -> None:
                c.execute("DELETE FROM backfill_state WHERE target_id=? AND checkpoint_key=?",
                          (tid, ck_key))

            self._fenced(lease, reset)
            ck = None
        if ck is not None and ck["state"] == "completed":
            return {
                "table": table, "checkpoint_key": ck_key, "resumed": "completed",
                "rows_scanned": int(ck["rows_scanned"]), "rows_changed": int(ck["rows_changed"]),
                "batches": int(ck["batches"]), "rows_scanned_run": 0, "rows_changed_run": 0,
            }, None

        resumed = ck is not None
        ck_last = _loads(ck["last_key"], None) if ck is not None else None
        state = {
            "last_key": ck_last,
            "scanned": int(ck["rows_scanned"]) if ck is not None else 0,
            "changed": int(ck["rows_changed"]) if ck is not None else 0,
            "batches": int(ck["batches"]) if ck is not None else 0,
        }
        scanned_start = state["scanned"]
        changed_start = state["changed"]
        now = self.clock.now()

        def init_ck(c: sqlite3.Connection) -> None:
            c.execute(
                "INSERT INTO backfill_state(target_id, checkpoint_key, table_name, key_col, last_key, "
                "rows_scanned, rows_changed, batches, state, created_at, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,'running',?,?) "
                "ON CONFLICT(target_id, checkpoint_key) DO UPDATE SET state='running', updated_at=excluded.updated_at",
                (tid, ck_key, table, key_col,
                 None if state["last_key"] is None else json.dumps(state["last_key"]),
                 state["scanned"], state["changed"], state["batches"], now, now),
            )
            c.execute("UPDATE jobs SET lease_until=?, updated_at=? WHERE id=?",
                      (now + self.settings.lease_ttl, now, lease.job_id))

        self._fenced(lease, init_ck)

        def work(conn: sqlite3.Connection) -> dict[str, Any]:
            while True:
                select_sql = plan.render_backfill_select(step, state["last_key"] is not None)
                params: list[Any] = []
                if state["last_key"] is not None:
                    params.append(state["last_key"])
                params.append(batch)
                rows = conn.execute(select_sql, tuple(params)).fetchall()
                keys = [r[0] for r in rows]
                if not keys:
                    break
                if state["scanned"] + len(keys) > max_rows:
                    raise DomainFailure(
                        "backfill_max_rows_exceeded",
                        f"回填扫描行数将超过 max_rows={max_rows}（已扫描 {state['scanned']}，本批 {len(keys)}）",
                        {"rows_scanned": state["scanned"], "batch": len(keys),
                         "max_rows": max_rows, "checkpoint_key": ck_key},
                    )
                chunk_started = self.clock.now()
                update_sql = plan.render_backfill_update(step, len(keys))
                conn.execute("BEGIN IMMEDIATE")
                try:
                    cur = conn.execute(update_sql, tuple(keys))
                    changed = int(cur.rowcount) if cur.rowcount is not None and cur.rowcount >= 0 else len(keys)
                    conn.execute("COMMIT")
                except BaseException:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK")
                    raise
                state["scanned"] += len(keys)
                state["changed"] += changed
                state["batches"] += 1
                state["last_key"] = keys[-1]
                self._fault("after_chunk_commit", checkpoint_key=ck_key,
                            batch=state["batches"], last_key=keys[-1])
                save_now = self.clock.now()

                def save_ck(c: sqlite3.Connection) -> None:
                    c.execute(
                        "UPDATE backfill_state SET last_key=?, rows_scanned=?, rows_changed=?, "
                        "batches=?, updated_at=? WHERE target_id=? AND checkpoint_key=?",
                        (json.dumps(state["last_key"]), state["scanned"], state["changed"],
                         state["batches"], save_now, tid, ck_key),
                    )
                    c.execute("UPDATE jobs SET lease_until=?, updated_at=? WHERE id=?",
                              (save_now + self.settings.lease_ttl, save_now, lease.job_id))

                self._fenced(lease, save_ck)
                self.metrics.inc("plinth_backfill_chunks_total")
                self.metrics.inc("plinth_backfill_rows_scanned_total", value=len(keys))
                self.metrics.inc("plinth_backfill_rows_changed_total", value=changed)
                detail = {
                    "checkpoint_key": ck_key, "last_key": state["last_key"],
                    "rows_scanned": state["scanned"], "rows_changed": state["changed"],
                    "batches": state["batches"],
                }
                if self._cancel_requested(rid):
                    raise CancelledDuringStep(detail)
                if rate > 0:
                    want = len(keys) / float(rate)
                    spent = self.clock.now() - chunk_started
                    self._sleep_interruptible(max(0.0, want - spent), rid, detail)
            return {
                "table": table, "checkpoint_key": ck_key, "resumed": resumed,
                "rows_scanned": state["scanned"], "rows_changed": state["changed"],
                "batches": state["batches"],
                "rows_scanned_run": state["scanned"] - scanned_start,
                "rows_changed_run": state["changed"] - changed_start,
            }

        result = self._with_target(target_path, work)

        done_now = self.clock.now()

        def complete_ck(c: sqlite3.Connection) -> None:
            c.execute(
                "UPDATE backfill_state SET state='completed', last_key=?, rows_scanned=?, "
                "rows_changed=?, batches=?, updated_at=? WHERE target_id=? AND checkpoint_key=?",
                (None if state["last_key"] is None else json.dumps(state["last_key"]),
                 state["scanned"], state["changed"], state["batches"], done_now, tid, ck_key),
            )
            c.execute("UPDATE jobs SET lease_until=?, updated_at=? WHERE id=?",
                      (done_now + self.settings.lease_ttl, done_now, lease.job_id))

        self._fenced(lease, complete_ck)
        self._fault("after_backfill_complete", checkpoint_key=ck_key)
        return result, None

    def _sleep_interruptible(self, total: float, release_id: str, detail: dict[str, Any]) -> None:
        remaining = float(total)
        while remaining > 0:
            if self._cancel_requested(release_id):
                raise CancelledDuringStep(detail)
            slice_s = min(remaining, 0.05)
            self._sleep(slice_s)
            remaining -= slice_s

    # ------------------------------------------------------------------
    # 失败 / 重试 / 取消 / 成功收尾
    # ------------------------------------------------------------------

    def _fail_step_release(self, lease: Lease, rel: Any, target: Any, target_path: str,
                           step: dict[str, Any] | None, idx: int | None,
                           failure: DomainFailure) -> dict[str, Any]:
        now = self.clock.now()

        def work(c: sqlite3.Connection) -> None:
            if idx is not None:
                c.execute(
                    "UPDATE step_runs SET status='failed', detail=?, finished_at=? "
                    "WHERE release_id=? AND step_index=?",
                    (canonical({"error": {"code": failure.code, "message": failure.message,
                                          "detail": failure.detail}}), now, rel["id"], idx),
                )
            c.execute(
                "UPDATE releases SET state='failed', finished_at=?, error_code=?, error_message=?, "
                "error_detail=? WHERE id=?",
                (now, failure.code, failure.message, canonical(failure.detail), rel["id"]),
            )
            c.execute("UPDATE jobs SET state='done', lease_owner='', last_error=?, updated_at=? WHERE id=?",
                      (f"{failure.code}: {failure.message}", now, lease.job_id))
            self._refresh_target_locked(c, target, target_path, now)
            if step is not None:
                self.audit.append(c, now, self._worker_actor(lease), "step.failed", rel["id"], {
                    "step_index": idx, "step_key": step["key"], "op": step["op"],
                    "code": failure.code, "message": failure.message,
                })
            self.audit.append(c, now, self._worker_actor(lease), "release.failed", rel["id"], {
                "error_code": failure.code, "error_message": failure.message,
                "step_key": None if step is None else step["key"],
            })

        self._fenced(lease, work)
        if step is not None:
            self.metrics.inc("plinth_steps_total", {"op": step["op"], "status": "failed"})
        self.metrics.inc("plinth_releases_failed_total")
        return {"job_id": lease.job_id, "kind": lease.kind, "result": "failed",
                "error_code": failure.code}

    def _finish_success(self, lease: Lease, rel: Any, target: Any, target_path: str,
                        step_count: int) -> dict[str, Any]:
        if not os.path.exists(target_path):
            return self._fail_step_release(
                lease, rel, target, target_path, None, None,
                DomainFailure("target_missing", "目标库文件不存在"),
            )
        try:
            snap = schema.snapshot_file(target_path, self.settings.target_timeout)
        except sqlite3.OperationalError as exc:
            if _is_busy_error(exc):
                raise RetryableFailure(f"目标库繁忙: {exc}") from exc
            raise
        now = self.clock.now()
        clean_diff = canonical({"identical": True, "tables_added": [], "tables_removed": [],
                                "tables_changed": []})

        def work(c: sqlite3.Connection) -> None:
            c.execute(
                "UPDATE releases SET state='succeeded', finished_at=?, error_code=NULL, "
                "error_message=NULL, error_detail='{}' WHERE id=?",
                (now, rel["id"]),
            )
            c.execute(
                "UPDATE targets SET expected_fingerprint=?, expected_snapshot=?, observed_fingerprint=?, "
                "last_checked_at=?, drifted=0, drift_detail=? WHERE id=?",
                (snap["fingerprint"], canonical({"tables": snap["tables"]}), snap["fingerprint"],
                 now, clean_diff, target["id"]),
            )
            c.execute("UPDATE jobs SET state='done', lease_owner='', last_error='', updated_at=? WHERE id=?",
                      (now, lease.job_id))
            self.audit.append(c, now, self._worker_actor(lease), "release.succeeded", rel["id"], {
                "changeset_version": rel["changeset_version"], "steps": step_count,
                "fingerprint": snap["fingerprint"],
            })

        self._fenced(lease, work)
        self.metrics.inc("plinth_releases_succeeded_total")
        return {"job_id": lease.job_id, "kind": lease.kind, "result": "succeeded",
                "fingerprint": snap["fingerprint"]}

    def _finish_cancelled(self, lease: Lease, rel: Any, step_index: int | None = None,
                          step_detail: dict[str, Any] | None = None) -> dict[str, Any]:
        now = self.clock.now()

        def work(c: sqlite3.Connection) -> None:
            if step_index is not None:
                detail = {"cancelled": True, **(step_detail or {})}
                c.execute(
                    "UPDATE step_runs SET status='cancelled', detail=?, finished_at=? "
                    "WHERE release_id=? AND step_index=?",
                    (canonical(detail), now, rel["id"], step_index),
                )
            c.execute(
                "UPDATE releases SET state='cancelled', finished_at=?, cancel_requested=1, "
                "error_code='cancelled', error_message='发布单被取消' WHERE id=?",
                (now, rel["id"]),
            )
            c.execute("UPDATE jobs SET state='done', lease_owner='', updated_at=? WHERE id=?",
                      (now, lease.job_id))
            self.audit.append(c, now, self._worker_actor(lease), "release.cancelled", rel["id"], {
                "during": "step" if step_index is not None else "between_steps",
                "step_index": step_index,
            })

        self._fenced(lease, work)
        self.metrics.inc("plinth_releases_cancelled_total")
        return {"job_id": lease.job_id, "kind": lease.kind, "result": "cancelled"}

    def _exhaust_locked(self, c: sqlite3.Connection, job_row: Any, now: float,
                        error_message: str) -> dict[str, Any]:
        """重试耗尽：作业置 dead，发布单进入 failed / rollback_failed。"""
        rid = job_row["release_id"]
        c.execute("UPDATE jobs SET state='dead', lease_owner='', last_error=?, updated_at=? WHERE id=?",
                  (error_message, now, job_row["id"]))
        rel = c.execute("SELECT * FROM releases WHERE id=?", (rid,)).fetchone()
        detail = {"job_id": job_row["id"], "kind": job_row["kind"],
                  "attempts": job_row["attempts"], "last_error": error_message}
        step_rows = c.execute(
            "SELECT id FROM step_runs WHERE release_id=? AND status IN ('running','pending')", (rid,)
        ).fetchall()
        for sr in step_rows:
            c.execute(
                "UPDATE step_runs SET status='failed', detail=?, finished_at=? WHERE id=?",
                (canonical({"error": {"code": "retries_exhausted", "message": error_message}}),
                 now, sr["id"]),
            )
        if job_row["kind"] == "rollback":
            report = self._rollback_report_locked(c, rid, {
                "code": "retries_exhausted", "message": error_message, "detail": detail,
            })
            c.execute(
                "UPDATE releases SET state='rollback_failed', finished_at=?, error_code='retries_exhausted', "
                "error_message=?, error_detail=?, rollback_report=? WHERE id=?",
                (now, "作业重试次数耗尽", canonical(detail), canonical(report), rid),
            )
            self.audit.append(c, now, "system", "release.rollback_failed", rid, {
                "error_code": "retries_exhausted", "error_message": error_message, **detail,
            })
            self.metrics.inc("plinth_rollbacks_total", {"result": "failed"})
        else:
            if rel is not None and rel["state"] in ("queued", "running"):
                c.execute(
                    "UPDATE releases SET state='failed', finished_at=?, error_code='retries_exhausted', "
                    "error_message=?, error_detail=? WHERE id=?",
                    (now, "作业重试次数耗尽", canonical(detail), rid),
                )
                self.audit.append(c, now, "system", "release.failed", rid, {
                    "error_code": "retries_exhausted", "error_message": error_message, **detail,
                })
                self.metrics.inc("plinth_releases_failed_total")
        self.metrics.inc("plinth_jobs_dead_total", {"kind": job_row["kind"]})
        result = "rollback_failed" if job_row["kind"] == "rollback" else "failed"
        return {"job_id": job_row["id"], "result": result, "error_code": "retries_exhausted"}

    def _requeue_or_exhaust(self, lease: Lease, rel: Any, step_index: int | None,
                            error_message: str) -> dict[str, Any]:
        now = self.clock.now()
        with self.db.write() as c:
            job = c.execute("SELECT * FROM jobs WHERE id=?", (lease.job_id,)).fetchone()
            if job is None:
                raise LeaseLost()
            touch = c.execute(
                "UPDATE jobs SET updated_at=? WHERE id=? AND lease_token=? AND state='leased'",
                (now, lease.job_id, lease.token),
            )
            if touch.rowcount == 0:
                raise LeaseLost()
            attempts = int(job["attempts"])
            max_attempts = int(job["max_attempts"])
            if attempts >= max_attempts:
                return self._exhaust_locked(c, job, now, error_message)
            backoff = self.settings.backoff_base * (2 ** (attempts - 1))
            c.execute(
                "UPDATE jobs SET state='queued', visible_at=?, lease_owner='', last_error=?, "
                "updated_at=? WHERE id=?",
                (now + backoff, error_message, now, lease.job_id),
            )
            if step_index is not None:
                c.execute(
                    "UPDATE step_runs SET status='pending', detail=? "
                    "WHERE release_id=? AND step_index=? AND status IN ('running','pending')",
                    (canonical({"retry_scheduled": {
                        "attempt": attempts, "max_attempts": max_attempts,
                        "backoff_sec": backoff, "error": error_message,
                    }}), rel["id"], step_index),
                )
            cur_rel = c.execute("SELECT state FROM releases WHERE id=?", (rel["id"],)).fetchone()
            if cur_rel is not None and cur_rel["state"] == "running":
                c.execute("UPDATE releases SET state='queued' WHERE id=? AND state='running'",
                          (rel["id"],))
            self.audit.append(c, now, f"worker:{lease.owner}", "release.retry_scheduled", rel["id"], {
                "attempt": attempts, "max_attempts": max_attempts,
                "backoff_sec": backoff, "error": error_message,
            })
            self.metrics.inc("plinth_jobs_retried_total")
            return {"job_id": lease.job_id, "kind": lease.kind, "result": "requeued",
                    "attempt": attempts, "backoff_sec": backoff, "error": error_message}

    # ------------------------------------------------------------------
    # 回滚执行
    # ------------------------------------------------------------------

    def _rollback_report_locked(self, c: sqlite3.Connection, release_id: str,
                                error: dict[str, Any] | None = None) -> dict[str, Any]:
        rows = c.execute(
            "SELECT step_index, step_key, op, status FROM step_runs WHERE release_id=? "
            "AND status IN ('undone','rollback_skipped') ORDER BY step_index ASC", (release_id,)
        ).fetchall()
        return {
            "undone": [{"step_key": r["step_key"], "op": r["op"]}
                       for r in rows if r["status"] == "undone"],
            "skipped_irreversible": [{"step_key": r["step_key"], "op": r["op"], "reason": "irreversible"}
                                     for r in rows if r["status"] == "rollback_skipped"],
            "error": error,
        }

    def _run_rollback(self, lease: Lease) -> dict[str, Any]:
        with self.db.read() as c:
            rel = c.execute("SELECT * FROM releases WHERE id=?", (lease.release_id,)).fetchone()
            if rel is None:
                raise LeaseLost()
            target = c.execute("SELECT * FROM targets WHERE id=?", (rel["target_id"],)).fetchone()
            cs = c.execute("SELECT * FROM changesets WHERE id=?", (rel["changeset_id"],)).fetchone()
        target_path = self._target_path(target)
        plan_steps = _loads(cs["steps"], [])
        if rel["state"] != "rolling_back":
            return {"job_id": lease.job_id, "kind": lease.kind, "result": "skipped"}

        touch_now = self.clock.now()

        def touch(c: sqlite3.Connection) -> None:
            c.execute("UPDATE jobs SET lease_until=?, updated_at=? WHERE id=?",
                      (touch_now + self.settings.lease_ttl, touch_now, lease.job_id))

        self._fenced(lease, touch)

        with self.db.read() as c:
            srs = c.execute(
                "SELECT * FROM step_runs WHERE release_id=? AND status='succeeded' "
                "ORDER BY step_index DESC", (rel["id"],)
            ).fetchall()
        last_ctx: tuple[dict[str, Any] | None, int | None] = (None, None)
        try:
            for sr in srs:
                idx = int(sr["step_index"])
                step = plan_steps[idx] if idx < len(plan_steps) else None
                op = sr["op"]
                last_ctx = (step, idx)
                if op in plan.IRREVERSIBLE_OPS:
                    self._mark_rollback_skipped(lease, rel, sr, idx)
                    continue
                if step is None:
                    raise DomainFailure("rollback_error", f"缺少步骤 #{idx} 的定义")
                detail = self._undo_step(lease, rel, target_path, step, sr, idx)
                self._mark_undone(lease, rel, sr, idx, detail)
            return self._finish_rollback_success(lease, rel, target, target_path)
        except sqlite3.OperationalError as exc:
            if _is_busy_error(exc):
                return self._requeue_or_exhaust(lease, rel, last_ctx[1], f"控制面繁忙: {exc}")
            return self._requeue_or_exhaust(lease, rel, last_ctx[1], f"OperationalError: {exc}")
        except RetryableFailure as exc:
            return self._requeue_or_exhaust(lease, rel, last_ctx[1], exc.message)
        except LeaseLost:
            raise
        except DomainFailure as df:
            return self._finish_rollback_failed(lease, rel, target, target_path, df, last_ctx[0])
        except Exception as exc:  # noqa: BLE001
            return self._requeue_or_exhaust(lease, rel, last_ctx[1], f"{type(exc).__name__}: {exc}")

    def _mark_rollback_skipped(self, lease: Lease, rel: Any, sr: Any, idx: int) -> None:
        now = self.clock.now()

        def work(c: sqlite3.Connection) -> None:
            c.execute(
                "UPDATE step_runs SET status='rollback_skipped', detail=?, finished_at=? WHERE id=?",
                (canonical({"skipped": "irreversible", "op": sr["op"]}), now, sr["id"]),
            )
            self.audit.append(c, now, self._worker_actor(lease), "step.rollback_skipped", rel["id"], {
                "step_index": idx, "step_key": sr["step_key"], "op": sr["op"],
                "reason": "irreversible",
            })

        self._fenced(lease, work)

    def _mark_undone(self, lease: Lease, rel: Any, sr: Any, idx: int,
                     detail: dict[str, Any]) -> None:
        now = self.clock.now()

        def work(c: sqlite3.Connection) -> None:
            c.execute("UPDATE jobs SET lease_until=?, updated_at=? WHERE id=?",
                      (now + self.settings.lease_ttl, now, lease.job_id))
            c.execute(
                "UPDATE step_runs SET status='undone', detail=?, finished_at=? WHERE id=?",
                (canonical({"undo": detail}), now, sr["id"]),
            )
            self.audit.append(c, now, self._worker_actor(lease), "step.undone", rel["id"], {
                "step_index": idx, "step_key": sr["step_key"], "op": sr["op"], "undo": detail,
            })

        self._fenced(lease, work)
        self.metrics.inc("plinth_steps_total", {"op": sr["op"], "status": "undone"})

    def _undo_step(self, lease: Lease, rel: Any, target_path: str, step: dict[str, Any],
                   sr: Any, idx: int) -> dict[str, Any]:
        op = sr["op"]
        if op == "verify":
            return {"undo": "verify_noop"}
        table = step["table"]

        if op == "create_table":
            def fn(conn: sqlite3.Connection) -> dict[str, Any]:
                snap = schema.introspect_conn(conn)
                if table not in snap["tables"]:
                    return {"undo": "drop_table", "table": table, "already_absent": True}
                _exec(conn, f"DROP TABLE {sql_ident(table)}")
                return {"undo": "drop_table", "table": table, "already_absent": False}

            detail = self._with_target(target_path, fn)
        elif op == "add_column":
            column = step["column"]["name"]

            def fn(conn: sqlite3.Connection) -> dict[str, Any]:
                snap = schema.introspect_conn(conn)
                tdef = snap["tables"].get(table)
                if tdef is None or not any(c["name"] == column for c in tdef["columns"]):
                    return {"undo": "drop_column", "table": table, "column": column,
                            "already_absent": True}
                _exec(conn, f"ALTER TABLE {sql_ident(table)} DROP COLUMN {sql_ident(column)}")
                return {"undo": "drop_column", "table": table, "column": column,
                        "already_absent": False}

            detail = self._with_target(target_path, fn)
        elif op == "create_index":
            name = step["name"]

            def fn(conn: sqlite3.Connection) -> dict[str, Any]:
                snap = schema.introspect_conn(conn)
                present = any(ix["name"] == name
                              for tdef in snap["tables"].values() for ix in tdef["indexes"])
                if not present:
                    return {"undo": "drop_index", "index": name, "already_absent": True}
                _exec(conn, f"DROP INDEX {sql_ident(name)}")
                return {"undo": "drop_index", "index": name, "already_absent": False}

            detail = self._with_target(target_path, fn)
        elif op == "drop_index":
            inverse = _loads(sr["inverse"], None)
            if not inverse or not inverse.get("columns"):
                raise DomainFailure("rollback_error", "drop_index 缺少 inverse 记录，无法重建索引",
                                    {"step_key": step["key"]})
            name = inverse["name"]
            columns = list(inverse["columns"])
            unique = bool(inverse.get("unique"))

            def fn(conn: sqlite3.Connection) -> dict[str, Any]:
                snap = schema.introspect_conn(conn)
                if table not in snap["tables"]:
                    raise DomainFailure("rollback_error", f"表 {table} 不存在，无法重建索引 {name}",
                                        {"table": table})
                present = any(ix["name"] == name
                              for tdef in snap["tables"].values() for ix in tdef["indexes"])
                if present:
                    return {"undo": "recreate_index", "index": name, "already_present": True}
                _exec(conn, plan.render_create_index_from_parts(name, table, columns, unique))
                return {"undo": "recreate_index", "index": name, "columns": columns,
                        "unique": unique, "already_present": False}

            detail = self._with_target(target_path, fn)
            self._fault("after_undo_commit", op=op, index=name)
            return detail
        else:
            raise DomainFailure("rollback_error", f"操作 {op} 不支持回滚")
        self._fault("after_undo_commit", op=op)
        return detail

    def _finish_rollback_success(self, lease: Lease, rel: Any, target: Any,
                                 target_path: str) -> dict[str, Any]:
        if not os.path.exists(target_path):
            raise DomainFailure("target_missing", "目标库文件不存在")
        try:
            snap = schema.snapshot_file(target_path, self.settings.target_timeout)
        except sqlite3.OperationalError as exc:
            if _is_busy_error(exc):
                raise RetryableFailure(f"目标库繁忙: {exc}") from exc
            raise
        now = self.clock.now()
        clean_diff = canonical({"identical": True, "tables_added": [], "tables_removed": [],
                                "tables_changed": []})

        def work(c: sqlite3.Connection) -> None:
            report = self._rollback_report_locked(c, rel["id"], None)
            c.execute(
                "UPDATE releases SET state='rolled_back', finished_at=?, error_code=NULL, "
                "error_message=NULL, error_detail='{}', rollback_report=? WHERE id=?",
                (now, canonical(report), rel["id"]),
            )
            c.execute(
                "UPDATE targets SET expected_fingerprint=?, expected_snapshot=?, observed_fingerprint=?, "
                "last_checked_at=?, drifted=0, drift_detail=? WHERE id=?",
                (snap["fingerprint"], canonical({"tables": snap["tables"]}), snap["fingerprint"],
                 now, clean_diff, target["id"]),
            )
            c.execute("UPDATE jobs SET state='done', lease_owner='', last_error='', updated_at=? WHERE id=?",
                      (now, lease.job_id))
            self.audit.append(c, now, self._worker_actor(lease), "release.rolled_back", rel["id"], {
                "undone": [x["step_key"] for x in report["undone"]],
                "skipped_irreversible": [x["step_key"] for x in report["skipped_irreversible"]],
                "fingerprint": snap["fingerprint"],
            })

        self._fenced(lease, work)
        self.metrics.inc("plinth_rollbacks_total", {"result": "succeeded"})
        return {"job_id": lease.job_id, "kind": lease.kind, "result": "rolled_back",
                "fingerprint": snap["fingerprint"]}

    def _finish_rollback_failed(self, lease: Lease, rel: Any, target: Any, target_path: str,
                                failure: DomainFailure, step: dict[str, Any] | None) -> dict[str, Any]:
        now = self.clock.now()
        err = {"code": failure.code, "message": failure.message, "detail": failure.detail}

        def work(c: sqlite3.Connection) -> None:
            report = self._rollback_report_locked(c, rel["id"], err)
            c.execute(
                "UPDATE releases SET state='rollback_failed', finished_at=?, error_code=?, "
                "error_message=?, error_detail=?, rollback_report=? WHERE id=?",
                (now, failure.code, failure.message, canonical(failure.detail),
                 canonical(report), rel["id"]),
            )
            c.execute("UPDATE jobs SET state='done', lease_owner='', last_error=?, updated_at=? WHERE id=?",
                      (f"{failure.code}: {failure.message}", now, lease.job_id))
            self._refresh_target_locked(c, target, target_path, now)
            self.audit.append(c, now, self._worker_actor(lease), "release.rollback_failed", rel["id"], {
                "error_code": failure.code, "error_message": failure.message,
                "step_key": None if step is None else step["key"],
            })

        self._fenced(lease, work)
        self.metrics.inc("plinth_rollbacks_total", {"result": "failed"})
        return {"job_id": lease.job_id, "kind": lease.kind, "result": "rollback_failed",
                "error_code": failure.code}

    # ------------------------------------------------------------------
    # 审计 / 指标 / 总览 / 巡检
    # ------------------------------------------------------------------

    def list_audit(self, limit: int = 100, offset: int = 0, after: int | None = None,
                   action: str | None = None, target: str | None = None) -> dict[str, Any]:
        with self.db.read() as c:
            items = self.audit.list(c, limit=limit, offset=offset, after=after,
                                    action=action, target=target)
            total = self.audit.count_filtered(c, after=after, action=action, target=target)
        return {"items": items, "total": total}

    def verify_audit(self) -> dict[str, Any]:
        with self.db.read() as c:
            return self.audit.verify(c)

    def overview(self) -> dict[str, Any]:
        with self.db.read() as c:
            targets_total = int(c.execute("SELECT COUNT(*) AS n FROM targets").fetchone()["n"])
            drifted = int(c.execute("SELECT COUNT(*) AS n FROM targets WHERE drifted=1").fetchone()["n"])
            rel_rows = c.execute("SELECT state, COUNT(*) AS n FROM releases GROUP BY state").fetchall()
            releases_by_state = {str(r["state"]): int(r["n"]) for r in rel_rows}
            active = sum(releases_by_state.get(s, 0) for s in ACTIVE_RELEASE_STATES)
            job_rows = c.execute("SELECT state, COUNT(*) AS n FROM jobs GROUP BY state").fetchall()
            jobs_by_state = {str(r["state"]): int(r["n"]) for r in job_rows}
            cs_total = int(c.execute("SELECT COUNT(*) AS n FROM changesets").fetchone()["n"])
            bf_rows = c.execute("SELECT state, COUNT(*) AS n FROM backfill_state GROUP BY state").fetchall()
            backfills_by_state = {str(r["state"]): int(r["n"]) for r in bf_rows}
            audit_entries = self.audit.count(c)
            keys_active = int(c.execute("SELECT COUNT(*) AS n FROM api_keys WHERE disabled=0").fetchone()["n"])
        queued_jobs = int(jobs_by_state.get("queued", 0))
        return {
            "targets": {"total": targets_total, "drifted": drifted},
            "changesets": {"total": cs_total},
            "releases": {"active": active, "by_state": releases_by_state},
            "jobs": {"queued": queued_jobs, "by_state": jobs_by_state},
            "backfills": {"total": sum(backfills_by_state.values()), "by_state": backfills_by_state},
            "audit_entries": audit_entries,
            "keys": {"active": keys_active},
            "worker": {"id": self.worker_id, "last_tick_at": self._last_tick_at,
                       "lease_ttl": self.settings.lease_ttl,
                       "max_attempts": self.settings.max_attempts},
        }

    def metrics_text(self) -> str:
        renderer = MetricsRenderer()
        grouped: dict[str, list[tuple[dict[str, Any], float]]] = {}
        for name, labels, value in self.metrics.snapshot():
            grouped.setdefault(name, []).append((dict(labels), value))
        for name in sorted(grouped):
            if name.endswith("_total"):
                renderer.counter_family(name, f"Plinth counter {name}", grouped[name])
            else:
                renderer.gauge(name, f"Plinth gauge {name}", grouped[name])
        with self.db.read() as c:
            rel_rows = c.execute("SELECT state, COUNT(*) AS n FROM releases GROUP BY state").fetchall()
            job_rows = c.execute("SELECT state, COUNT(*) AS n FROM jobs GROUP BY state").fetchall()
            bf_rows = c.execute("SELECT state, COUNT(*) AS n FROM backfill_state GROUP BY state").fetchall()
            targets = int(c.execute("SELECT COUNT(*) AS n FROM targets").fetchone()["n"])
            drifted = int(c.execute("SELECT COUNT(*) AS n FROM targets WHERE drifted=1").fetchone()["n"])
            audit_entries = self.audit.count(c)
        rel_samples: list[tuple[dict[str, Any] | None, float]] = [
            ({"state": str(r["state"])}, float(r["n"])) for r in rel_rows
        ]
        rel_samples.append(({"state": "__any__"}, float(sum(int(r["n"]) for r in rel_rows))))
        renderer.gauge("plinth_releases", "发布单数量（按状态）", rel_samples)
        job_samples: list[tuple[dict[str, Any] | None, float]] = [
            ({"state": str(r["state"])}, float(r["n"])) for r in job_rows
        ]
        job_samples.append(({"state": "__any__"}, float(sum(int(r["n"]) for r in job_rows))))
        renderer.gauge("plinth_jobs", "作业数量（按状态）", job_samples)
        bf_samples: list[tuple[dict[str, Any] | None, float]] = [
            ({"state": str(r["state"])}, float(r["n"])) for r in bf_rows
        ]
        if bf_samples:
            renderer.gauge("plinth_backfill_checkpoints", "回填检查点（按状态）", bf_samples)
        renderer.gauge("plinth_targets", "目标库数量", [
            (None, float(targets)), ({"drifted": "true"}, float(drifted)),
        ])
        renderer.gauge("plinth_audit_entries", "审计记录数", [(None, float(audit_entries))])
        return renderer.render()

    def integrity(self) -> dict[str, Any]:
        issues: list[dict[str, Any]] = []
        drift_list: list[dict[str, Any]] = []
        now = self.clock.now()
        with self.db.read() as c:
            audit_report = self.audit.verify(c)
            targets = c.execute("SELECT * FROM targets ORDER BY id").fetchall()
            releases = c.execute("SELECT * FROM releases").fetchall()
            step_runs = c.execute("SELECT * FROM step_runs").fetchall()
            jobs = c.execute("SELECT * FROM jobs").fetchall()
            changesets = {r["id"]: r for r in c.execute("SELECT * FROM changesets").fetchall()}
            # 1) 每目标活跃发布单 ≤ 1
            active_counts: dict[str, int] = {}
            for r in releases:
                if r["state"] in ACTIVE_RELEASE_STATES:
                    active_counts[r["target_id"]] = active_counts.get(r["target_id"], 0) + 1
            for tid, n in active_counts.items():
                if n > 1:
                    issues.append({"code": "multiple_active_releases", "target_id": tid, "count": n})
            # 2) 变更集版本唯一 & 步骤一致
            by_target_ver: dict[tuple[str, int], int] = {}
            for r in releases:
                key = (r["target_id"], int(r["changeset_version"]))
                by_target_ver[key] = by_target_ver.get(key, 0) + 1
                cs = changesets.get(r["changeset_id"])
                if cs is None:
                    issues.append({"code": "release_missing_changeset", "release_id": r["id"]})
                    continue
                if cs["target_id"] != r["target_id"]:
                    issues.append({"code": "release_changeset_target_mismatch", "release_id": r["id"]})
                if int(cs["version"]) != int(r["changeset_version"]):
                    issues.append({"code": "release_changeset_version_mismatch", "release_id": r["id"]})
            # 3) 终态发布单必须有 finished_at；步运行必须在计划范围内且 op 一致
            plans = {cid: _loads(cs["steps"], []) for cid, cs in changesets.items()}
            rel_by_id = {r["id"]: r for r in releases}
            for r in releases:
                if r["state"] in TERMINAL_RELEASE_STATES and r["finished_at"] is None:
                    issues.append({"code": "terminal_release_without_finished_at", "release_id": r["id"]})
            for sr in step_runs:
                rel = rel_by_id.get(sr["release_id"])
                if rel is None:
                    issues.append({"code": "orphan_step_run", "step_run_id": sr["id"]})
                    continue
                steps = plans.get(rel["changeset_id"], [])
                idx = int(sr["step_index"])
                if idx < 0 or idx >= len(steps):
                    issues.append({"code": "step_run_out_of_plan", "release_id": rel["id"], "step_index": idx})
                elif steps[idx]["key"] != sr["step_key"] or steps[idx]["op"] != sr["op"]:
                    issues.append({"code": "step_run_plan_mismatch", "release_id": rel["id"], "step_index": idx})
            # 4) 活跃(非 pending)发布单必须有未终结作业；终态发布单不应有 queued/leased 作业
            jobs_by_release: dict[str, list[Any]] = {}
            for j in jobs:
                jobs_by_release.setdefault(j["release_id"], []).append(j)
            for r in releases:
                rjobs = jobs_by_release.get(r["id"], [])
                open_jobs = [j for j in rjobs if j["state"] in ("queued", "leased")]
                if r["state"] in ("queued", "running", "rolling_back"):
                    if not open_jobs:
                        issues.append({"code": "active_release_without_open_job", "release_id": r["id"]})
                if r["state"] in TERMINAL_RELEASE_STATES and open_jobs:
                    issues.append({"code": "terminal_release_with_open_job", "release_id": r["id"]})
                if r["state"] == "pending_approval" and rjobs:
                    issues.append({"code": "pending_release_has_job", "release_id": r["id"]})
            # 5) 目标库文件与漂移
            for t in targets:
                path = self._target_path(t)
                if not os.path.exists(path):
                    issues.append({"code": "target_file_missing", "target_id": t["id"]})
                    continue
                try:
                    snap = schema.snapshot_file(path, self.settings.target_timeout)
                except Exception as exc:  # noqa: BLE001
                    issues.append({"code": "target_unreadable", "target_id": t["id"], "error": str(exc)})
                    continue
                expected_tables = _loads(t["expected_snapshot"], {"tables": {}}).get("tables", {})
                diff = schema.diff_tables(expected_tables, snap["tables"])
                if not diff["identical"]:
                    drift_list.append({"target_id": t["id"], "name": t["name"],
                                       "live_fingerprint": snap["fingerprint"],
                                       "expected_fingerprint": t["expected_fingerprint"]})
        ok = bool(audit_report["ok"]) and not issues
        return {
            "ok": ok,
            "checked_at": now,
            "audit": audit_report,
            "issues": issues,
            "drift": drift_list,
            "stats": {
                "targets": len(targets),
                "changesets": len(changesets),
                "releases": len(releases),
                "step_runs": len(step_runs),
                "jobs": len(jobs),
            },
        }

"""执行可靠性与并发控制：租约、围栏令牌、重试退避、死信与崩溃幂等重放。"""

from __future__ import annotations

import sqlite3
import threading
import time
from typing import Any

import pytest

from conftest import make_env
from helpers import (
    approve,
    create_release,
    create_target,
    get_release,
    publish,
    run_release,
    table_names,
    target_path,
    target_sql,
    tick,
)
from plinth.api import _worker_loop
from plinth.engine import Lease
from plinth.errors import LeaseLost


def _actors(env: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    return env.actor("ops", ["read", "write"]), env.actor("approver", ["read", "approve"])


def _pending_table_release(env: Any, table: str = "a") -> tuple[str, dict[str, Any], dict[str, Any]]:
    ops, appr = _actors(env)
    t = create_target(env, "fault-db", headers=ops["headers"])
    cs = publish(env, t["id"], [{"op": "create_table", "table": table, "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True},
        {"name": "v", "type": "TEXT"},
    ]}], headers=ops["headers"])["changeset"]
    rel = create_release(env, t["id"], cs["id"], headers=ops["headers"])["release"]
    approve(env, rel["id"], appr["headers"])
    return t["id"], rel, ops


def _hold_target_lock(env: Any, target_id: str) -> sqlite3.Connection:
    path = target_path(env, target_id)
    # 目标库切到 WAL：读快照不被阻塞，但步骤里的写事务（BEGIN IMMEDIATE）会撞锁
    setup = sqlite3.connect(path)
    try:
        setup.execute("PRAGMA journal_mode=WAL")
    finally:
        setup.close()
    conn = sqlite3.connect(path, isolation_level=None, timeout=0.05)
    conn.execute("PRAGMA busy_timeout=50")
    conn.execute("BEGIN IMMEDIATE")
    return conn


def test_transient_lock_retries_with_exponential_backoff(tmp_path: Any) -> None:
    with make_env(tmp_path, target_timeout=0.05, backoff_base=0.5, max_attempts=4) as env:
        tid, rel, _ops = _pending_table_release(env)
        lock_conn = _hold_target_lock(env, tid)
        try:
            r1 = tick(env)
            p1 = r1["processed"][0]
            assert p1["result"] == "requeued" and p1["attempt"] == 1
            assert p1["backoff_sec"] == 0.5
            job = env.client.get("/api/v1/jobs", headers=env.headers).json()["items"][0]
            assert job["state"] == "queued"
            assert job["visible_at"] == env.clock.now() + 0.5
            assert job["attempts"] == 1
            mid = get_release(env, rel["id"])
            assert mid["state"] == "queued"
            assert mid["steps"][0]["status"] == "pending"
            assert mid["steps"][0]["detail"]["retry_scheduled"]["attempt"] == 1
            assert "locked" in job["last_error"].lower() or "busy" in job["last_error"].lower()

            # 退避窗口内不会被再次认领
            assert tick(env)["processed"] == []

            env.clock.advance(0.5)
            r2 = tick(env)
            p2 = r2["processed"][0]
            assert p2["result"] == "requeued" and p2["attempt"] == 2
            assert p2["backoff_sec"] == 1.0
        finally:
            lock_conn.execute("ROLLBACK")
            lock_conn.close()

        env.clock.advance(1.0)
        r3 = tick(env)
        assert r3["processed"][0]["result"] == "succeeded"
        done = get_release(env, rel["id"])
        assert done["state"] == "succeeded"
        assert done["job"]["attempts"] == 3
        assert done["steps"][0]["attempts"] == 3
        assert table_names(env, tid) == ["a"]
        assert env.engine.metrics.get("plinth_jobs_retried_total") == 2.0
        retries = env.client.get("/api/v1/audit?action=release.retry_scheduled",
                                 headers=env.headers).json()
        assert retries["total"] == 2
        assert "release.started" in [a["action"] for a in env.client.get(
            "/api/v1/audit?target=" + rel["id"], headers=env.headers).json()["items"]]


def test_retries_exhausted_marks_dead_and_failed(tmp_path: Any) -> None:
    with make_env(tmp_path, target_timeout=0.05, backoff_base=0.1, max_attempts=2) as env:
        tid, rel, _ops = _pending_table_release(env)
        lock_conn = _hold_target_lock(env, tid)
        try:
            assert tick(env)["processed"][0]["result"] == "requeued"
            env.clock.advance(0.2)
            r = tick(env)
            p = r["processed"][0]
            assert p["result"] == "failed"
            assert p["error_code"] == "retries_exhausted"
        finally:
            lock_conn.execute("ROLLBACK")
            lock_conn.close()

        done = get_release(env, rel["id"])
        assert done["state"] == "failed"
        assert done["error"]["code"] == "retries_exhausted"
        assert done["error"]["detail"]["attempts"] == 2
        assert done["job"]["state"] == "dead"
        assert done["steps"][0]["status"] == "failed"
        assert done["steps"][0]["detail"]["error"]["code"] == "retries_exhausted"
        assert env.engine.metrics.get("plinth_jobs_dead_total", {"kind": "migrate"}) == 1.0
        # 死信不再被认领
        env.clock.advance(100)
        assert tick(env)["processed"] == []
        assert table_names(env, tid) == []


def test_lease_expiry_reclaim_and_fencing(tmp_path: Any) -> None:
    with make_env(tmp_path, lease_ttl=5.0, max_attempts=4) as env:
        tid, rel, _ops = _pending_table_release(env)
        now = env.clock.now()
        job_a = env.engine._claim_job("worker-A", now)
        assert job_a is not None
        lease_a = Lease(job_a["id"], job_a["lease_token"], job_a["release_id"],
                        job_a["kind"], "worker-A", job_a["attempts"])
        assert lease_a.token == 1 and lease_a.attempts == 1

        # 租约未到期时别的 worker 抢不到
        assert env.engine._claim_job("worker-B", now + 1.0) is None

        env.clock.advance(6.0)
        job_b = env.engine._claim_job("worker-B", env.clock.now())
        assert job_b is not None
        assert job_b["id"] == job_a["id"]
        assert job_b["lease_token"] == 2
        assert job_b["attempts"] == 2
        assert job_b["lease_owner"] == "worker-B"

        # 旧持有者的任何围栏写入都失败
        with pytest.raises(LeaseLost):
            env.engine._fenced(lease_a, lambda c: None)
        lease_b = Lease(job_b["id"], job_b["lease_token"], job_b["release_id"],
                        job_b["kind"], "worker-B", job_b["attempts"])
        env.engine._fenced(lease_b, lambda c: None)

        expired_actions = env.client.get("/api/v1/audit?action=job.lease_expired",
                                         headers=env.headers).json()
        assert expired_actions["total"] == 1
        assert env.engine.metrics.get("plinth_lease_expired_total", {"kind": "migrate"}) == 1.0

        # 新持有者继续推进完成
        res = env.engine._execute_job(job_b)
        assert res["result"] == "succeeded"
        assert get_release(env, rel["id"])["state"] == "succeeded"
        assert table_names(env, tid) == ["a"]


def test_stale_worker_execute_after_takeover_is_fenced(tmp_path: Any) -> None:
    with make_env(tmp_path, lease_ttl=5.0, max_attempts=4) as env:
        tid, rel, _ops = _pending_table_release(env)
        job_a = env.engine._claim_job("worker-A", env.clock.now())
        assert job_a is not None
        env.clock.advance(6.0)
        job_b = env.engine._claim_job("worker-B", env.clock.now())
        assert job_b is not None and job_b["lease_token"] == 2

        stale = env.engine._execute_job(job_a)
        assert stale["result"] == "lease_lost"
        assert get_release(env, rel["id"])["state"] == "queued"
        assert table_names(env, tid) == []
        assert env.engine.metrics.get("plinth_lease_lost_total") == 1.0

        fresh = env.engine._execute_job(job_b)
        assert fresh["result"] == "succeeded"
        done = get_release(env, rel["id"])
        assert done["state"] == "succeeded"
        assert table_names(env, tid) == ["a"]
        actions = [a["action"] for a in env.client.get(
            "/api/v1/audit?target=" + rel["id"], headers=env.headers).json()["items"]]
        assert actions.count("release.started") == 1
        assert actions.count("step.succeeded") == 1
        assert actions.count("release.succeeded") == 1


def test_expired_lease_with_exhausted_attempts_goes_dead(tmp_path: Any) -> None:
    with make_env(tmp_path, lease_ttl=1.0, max_attempts=1) as env:
        tid, rel, _ops = _pending_table_release(env)
        job_a = env.engine._claim_job("worker-A", env.clock.now())
        assert job_a is not None and job_a["attempts"] == 1
        env.clock.advance(2.0)
        res = tick(env)
        assert res["processed"] == []
        done = get_release(env, rel["id"])
        assert done["state"] == "failed"
        assert done["error"]["code"] == "retries_exhausted"
        assert done["job"]["state"] == "dead"
        actions = [a["action"] for a in env.client.get(
            "/api/v1/audit?target=" + rel["id"], headers=env.headers).json()["items"]]
        assert "job.lease_expired" in actions
        assert "release.failed" in actions
        assert table_names(env, tid) == []


def test_crash_after_ddl_commit_replays_idempotently(tmp_path: Any) -> None:
    with make_env(tmp_path, backoff_base=0.5) as env:
        tid, rel, _ops = _pending_table_release(env, table="replay")
        fired = {"n": 0}

        def hook(kind: str, ctx: dict[str, Any]) -> None:
            if kind == "after_ddl_commit" and fired["n"] == 0:
                fired["n"] += 1
                raise RuntimeError("simulated crash after target commit")

        env.engine.fault_hook = hook
        r1 = tick(env)
        assert r1["processed"][0]["result"] == "requeued"
        # 目标库已提交建表，但步骤进度还没落库
        assert table_names(env, tid) == ["replay"]
        mid = get_release(env, rel["id"])
        assert mid["state"] == "queued"
        assert mid["steps"][0]["status"] == "pending"

        env.engine.fault_hook = None
        env.clock.advance(0.6)
        r2 = tick(env)
        assert r2["processed"][0]["result"] == "succeeded"
        done = get_release(env, rel["id"])
        assert done["state"] == "succeeded"
        assert done["steps"][0]["detail"]["already_applied"] is True
        assert done["steps"][0]["attempts"] == 2
        assert done["job"]["attempts"] == 2
        assert table_names(env, tid) == ["replay"]
        actions = [a["action"] for a in env.client.get(
            "/api/v1/audit?target=" + rel["id"], headers=env.headers).json()["items"]]
        assert actions.count("step.succeeded") == 1
        assert actions.count("release.succeeded") == 1
        assert actions.count("release.started") == 1


def test_crash_after_backfill_complete_replays_idempotently(tmp_path: Any) -> None:
    with make_env(tmp_path, backoff_base=0.5, max_attempts=3) as env:
        ops, appr = _actors(env)
        t = create_target(env, "bf-crash", headers=ops["headers"])
        tid = t["id"]
        base = run_release(env, tid, [{"op": "create_table", "table": "items", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True},
            {"name": "state", "type": "TEXT", "not_null": True},
        ]}], ops, appr)
        assert base["state"] == "succeeded"
        for i in range(1, 11):
            target_sql(env, tid, 'INSERT INTO "items"(id, state) VALUES (?, \'new\')', (i,))

        step = {"op": "backfill", "table": "items", "key_column": "id",
                "set": {"state": "'done'"}, "where": "state = 'new'", "batch_size": 4}
        cs = publish(env, tid, [step], headers=ops["headers"])["changeset"]
        rel = create_release(env, tid, cs["id"], headers=ops["headers"])["release"]
        approve(env, rel["id"], appr["headers"])

        fired = {"n": 0}

        def hook(kind: str, ctx: dict[str, Any]) -> None:
            if kind == "after_backfill_complete" and fired["n"] == 0:
                fired["n"] += 1
                raise RuntimeError("crash before marking step complete")

        env.engine.fault_hook = hook
        assert tick(env)["processed"][0]["result"] == "requeued"
        # 检查点已是 completed，但步骤未标记成功
        cp = env.client.get(f"/api/v1/backfills?target_id={tid}", headers=env.headers).json()["items"][0]
        assert cp["state"] == "completed"
        assert cp["rows_changed"] == 10

        env.engine.fault_hook = None
        env.clock.advance(0.6)
        assert tick(env)["processed"][0]["result"] == "succeeded"
        done = get_release(env, rel["id"])
        assert done["state"] == "succeeded"
        detail = done["steps"][0]["detail"]
        assert detail["resumed"] == "completed"
        assert detail["rows_scanned_run"] == 0
        assert detail["rows_scanned"] == 10
        cp = env.client.get(f"/api/v1/backfills?target_id={tid}", headers=env.headers).json()["items"][0]
        assert cp["rows_changed"] == 10
        actions = [a["action"] for a in env.client.get(
            "/api/v1/audit?target=" + rel["id"], headers=env.headers).json()["items"]]
        assert actions.count("step.succeeded") == 1


def test_background_worker_loop_drains_queue(env: Any) -> None:
    tid, rel, _ops = _pending_table_release(env)
    stop = threading.Event()
    thread = threading.Thread(target=_worker_loop, args=(env.engine, env.settings, stop),
                              daemon=True)
    thread.start()
    try:
        deadline = time.time() + 3.0
        state = "queued"
        while time.time() < deadline:
            state = get_release(env, rel["id"])["state"]
            if state == "succeeded":
                break
            time.sleep(0.02)
        assert state == "succeeded"
        assert table_names(env, tid) == ["a"]
    finally:
        stop.set()
        thread.join(timeout=2.0)
    # 退出后没有残留线程
    assert not thread.is_alive()


def test_concurrent_ticks_do_not_double_execute(env: Any) -> None:
    tid, rel, _ops = _pending_table_release(env)
    results: list[list[dict[str, Any]]] = []
    barrier = threading.Barrier(3)

    def run(worker: str) -> None:
        barrier.wait()
        results.append(env.engine.tick(worker_id=worker, max_jobs=1)["processed"])

    threads = [threading.Thread(target=run, args=(f"w{i}",)) for i in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)
    processed = [p for batch in results for p in batch]
    assert len(processed) == 1
    assert get_release(env, rel["id"])["state"] == "succeeded"
    assert table_names(env, tid) == ["a"]
    actions = [a["action"] for a in env.client.get(
        "/api/v1/audit?target=" + rel["id"], headers=env.headers).json()["items"]]
    assert actions.count("step.succeeded") == 1

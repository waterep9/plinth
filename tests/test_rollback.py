"""回滚测试：可逆步骤撤销、不可逆步骤强制跳过、索引反演重建、失败恢复与守卫。"""

from __future__ import annotations

import sqlite3
from typing import Any

from conftest import make_env
from helpers import (
    create_release,
    create_target,
    get_release,
    index_names,
    publish,
    run_release,
    table_columns,
    table_names,
    target_path,
    target_sql,
    tick,
)


def _actors(env: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    return env.actor("ops", ["read", "write"]), env.actor("approver", ["read", "approve"])


def _setup(env: Any, rows: int = 5) -> tuple[str, dict[str, Any], dict[str, Any]]:
    ops, appr = _actors(env)
    t = create_target(env, "rb-db", headers=ops["headers"])
    tid = t["id"]
    base = run_release(env, tid, [
        {"op": "create_table", "table": "items", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True},
            {"name": "state", "type": "TEXT"},
            {"name": "legacy", "type": "TEXT"},
        ]},
        {"op": "create_index", "table": "items", "name": "idx_items_state",
         "columns": ["state"]},
    ], ops, appr)
    assert base["state"] == "succeeded"
    conn = sqlite3.connect(target_path(env, tid))
    try:
        conn.executemany('INSERT INTO "items"(id, state, legacy) VALUES (?, ?, NULL)',
                         [(i, "s0") for i in range(1, rows + 1)])
        conn.commit()
    finally:
        conn.close()
    return tid, ops, appr


def _rollback(env: Any, rel_id: str, ops: dict[str, Any], force: bool = False,
              expect: int = 200) -> Any:
    r = env.client.post(f"/api/v1/releases/{rel_id}/rollback",
                        json={"force": force}, headers=ops["headers"])
    assert r.status_code == expect, r.text
    return r.json()


def test_rollback_requires_force_for_irreversible_and_skips_them(env: Any) -> None:
    tid, ops, appr = _setup(env)
    rel = run_release(env, tid, [
        {"op": "add_column", "table": "items", "column": {"name": "note", "type": "TEXT"}},
        {"op": "backfill", "table": "items", "key_column": "id",
         "set": {"note": "'x'"}, "where": "note IS NULL", "batch_size": 2},
        {"op": "verify", "table": "items", "check": "zero_rows", "condition": "note IS NULL"},
        {"op": "create_index", "table": "items", "name": "idx_items_note", "columns": ["note"]},
    ], ops, appr)
    assert rel["state"] == "succeeded", rel
    assert table_columns(env, tid, "items") == ["id", "state", "legacy", "note"]
    assert index_names(env, tid) == ["idx_items_note", "idx_items_state"]

    blocked = _rollback(env, rel["id"], ops, force=False, expect=409)
    assert blocked["error"] == "irreversible_steps"
    assert [s["op"] for s in blocked["irreversible_steps"]] == ["backfill"]
    assert get_release(env, rel["id"])["state"] == "succeeded"

    started = _rollback(env, rel["id"], ops, force=True)
    assert started["release"]["state"] == "rolling_back"
    assert started["release"]["rollback_force"] is True
    assert started["release"]["job"]["kind"] == "rollback"

    res = tick(env)
    assert res["processed"][0]["result"] == "rolled_back"
    done = get_release(env, rel["id"])
    assert done["state"] == "rolled_back"
    report = done["rollback_report"]
    assert report["error"] is None
    assert [u["op"] for u in report["undone"]] == ["add_column", "verify", "create_index"]
    assert report["skipped_irreversible"] == [
        {"step_key": "s02", "op": "backfill", "reason": "irreversible"}
    ]
    assert [s["status"] for s in done["steps"]] == [
        "undone", "rollback_skipped", "undone", "undone"]
    # Schema 回到发布前（索引 idx_items_state 保留，新增列与索引撤销）
    assert table_columns(env, tid, "items") == ["id", "state", "legacy"]
    assert index_names(env, tid) == ["idx_items_state"]
    assert target_sql(env, tid, 'SELECT COUNT(*) FROM "items"')[0][0] == 5
    detail = env.client.get(f"/api/v1/targets/{tid}", headers=env.headers).json()
    assert detail["drift"]["drifted"] is False
    assert detail["target"]["expected_fingerprint"] == detail["schema"]["fingerprint"]

    actions = [a["action"] for a in env.client.get(
        "/api/v1/audit?target=" + rel["id"], headers=env.headers).json()["items"]]
    assert actions.count("step.undone") == 3
    assert actions.count("step.rollback_skipped") == 1
    assert "release.rollback_requested" in actions and "release.rolled_back" in actions


def test_rollback_reversible_release_without_force(env: Any) -> None:
    tid, ops, appr = _setup(env)
    rel = run_release(env, tid, [
        {"op": "add_column", "table": "items", "column": {"name": "tag", "type": "TEXT"}},
        {"op": "create_index", "table": "items", "name": "idx_items_tag", "columns": ["tag"]},
        {"op": "verify", "table": "items", "check": "min_rows", "min_rows": 5},
    ], ops, appr)
    assert rel["state"] == "succeeded", rel
    assert table_columns(env, tid, "items") == ["id", "state", "legacy", "tag"]

    started = _rollback(env, rel["id"], ops, force=False)
    assert started["release"]["state"] == "rolling_back"
    tick(env)
    done = get_release(env, rel["id"])
    assert done["state"] == "rolled_back"
    assert done["rollback_report"]["skipped_irreversible"] == []
    assert [u["op"] for u in done["rollback_report"]["undone"]] == [
        "add_column", "create_index", "verify"]
    assert table_columns(env, tid, "items") == ["id", "state", "legacy"]
    assert index_names(env, tid) == ["idx_items_state"]
    # verify 的 undo 是 no-op
    verify_step = next(s for s in done["steps"] if s["op"] == "verify")
    assert verify_step["detail"]["undo"]["undo"] == "verify_noop"


def test_rollback_after_failed_release_unwinds_only_completed_steps(env: Any) -> None:
    tid, ops, appr = _setup(env)
    rel = run_release(env, tid, [
        {"op": "add_column", "table": "items", "column": {"name": "note", "type": "TEXT"}},
        {"op": "backfill", "table": "items", "key_column": "id",
         "set": {"note": "'n/a'"}, "where": "note IS NULL", "batch_size": 5},
        {"op": "verify", "table": "items", "check": "zero_rows", "condition": "note = 'n/a'"},
    ], ops, appr)
    assert rel["state"] == "failed"
    assert rel["error"]["code"] == "verify_failed"
    assert [s["status"] for s in rel["steps"]] == ["succeeded", "succeeded", "failed"]

    blocked = _rollback(env, rel["id"], ops, force=False, expect=409)
    assert blocked["error"] == "irreversible_steps"
    assert [s["op"] for s in blocked["irreversible_steps"]] == ["backfill"]

    _rollback(env, rel["id"], ops, force=True)
    tick(env)
    done = get_release(env, rel["id"])
    assert done["state"] == "rolled_back"
    assert [u["op"] for u in done["rollback_report"]["undone"]] == ["add_column"]
    assert [s["op"] for s in done["rollback_report"]["skipped_irreversible"]] == ["backfill"]
    assert table_columns(env, tid, "items") == ["id", "state", "legacy"]
    assert get_release(env, rel["id"])["error"] is None


def test_rollback_after_failed_release_with_only_reversible_steps(env: Any) -> None:
    tid, ops, appr = _setup(env)
    rel = run_release(env, tid, [
        {"op": "add_column", "table": "items", "column": {"name": "note", "type": "TEXT"}},
        {"op": "verify", "table": "items", "check": "min_rows", "min_rows": 999},
    ], ops, appr)
    assert rel["state"] == "failed"
    assert rel["error"]["code"] == "verify_failed"
    _rollback(env, rel["id"], ops, force=False)
    tick(env)
    done = get_release(env, rel["id"])
    assert done["state"] == "rolled_back"
    assert [u["op"] for u in done["rollback_report"]["undone"]] == ["add_column"]
    assert table_columns(env, tid, "items") == ["id", "state", "legacy"]


def test_rollback_drop_index_recreates_from_recorded_inverse(env: Any) -> None:
    tid, ops, appr = _setup(env)
    # 先建一个复合唯一索引并删掉，验证反演信息完整
    rel0 = run_release(env, tid, [
        {"op": "create_index", "table": "items", "name": "uq_items_state_legacy",
         "columns": ["state", "legacy"], "unique": True},
        {"op": "drop_index", "table": "items", "name": "idx_items_state"},
    ], ops, appr)
    assert rel0["state"] == "succeeded", rel0
    assert index_names(env, tid) == ["uq_items_state_legacy"]

    _rollback(env, rel0["id"], ops, force=False)
    tick(env)
    done = get_release(env, rel0["id"])
    assert done["state"] == "rolled_back", done
    assert [u["op"] for u in done["rollback_report"]["undone"]] == ["create_index", "drop_index"]
    assert index_names(env, tid) == ["idx_items_state"]
    # 被删索引按原定义重建（非唯一，列 state）；新建的唯一索引随 create_index 撤销
    drop_step = next(s for s in done["steps"] if s["op"] == "drop_index")
    assert drop_step["inverse"] == {"name": "idx_items_state", "unique": False, "columns": ["state"]}
    rows = target_sql(env, tid, 'PRAGMA index_list("items")')
    by_name = {r[1]: r for r in rows}
    assert by_name["idx_items_state"][2] == 0  # unique=false
    cols = target_sql(env, tid, 'PRAGMA index_info("idx_items_state")')
    assert [r[2] for r in cols] == ["state"]


def test_rollback_state_guards_and_target_busy(env: Any) -> None:
    tid, ops, appr = _setup(env)
    # 待审批发布单不可回滚
    cs_pending = publish(env, tid, [{"op": "create_table", "table": "x", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    pending = create_release(env, tid, cs_pending["id"], headers=ops["headers"])["release"]
    r = env.client.post(f"/api/v1/releases/{pending['id']}/rollback", json={"force": False},
                        headers=ops["headers"])
    assert r.status_code == 409
    assert r.json()["error"] == "invalid_state"
    env.client.post(f"/api/v1/releases/{pending['id']}/cancel", headers=ops["headers"])

    # 构造一张 failed 发布单（成功一步 add_column 后 verify 失败）
    failed = run_release(env, tid, [
        {"op": "add_column", "table": "items", "column": {"name": "flag", "type": "INTEGER"}},
        {"op": "verify", "table": "items", "check": "min_rows", "min_rows": 999},
    ], ops, appr)
    assert failed["state"] == "failed"

    # 目标上另有活跃发布单时，回滚被 target_busy 阻止
    cs2 = publish(env, tid, [{"op": "create_table", "table": "y", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    other = create_release(env, tid, cs2["id"], headers=ops["headers"])["release"]
    r = env.client.post(f"/api/v1/releases/{failed['id']}/rollback", json={"force": False},
                        headers=ops["headers"])
    assert r.status_code == 409
    assert r.json()["error"] == "target_busy"
    assert r.json()["active_release_id"] == other["id"]

    env.client.post(f"/api/v1/releases/{other['id']}/cancel", headers=ops["headers"])
    _rollback(env, failed["id"], ops, force=False)
    tick(env)
    done = get_release(env, failed["id"])
    assert done["state"] == "rolled_back"
    assert table_columns(env, tid, "items") == ["id", "state", "legacy"]

    # 已回滚的单不能再次回滚
    r = env.client.post(f"/api/v1/releases/{failed['id']}/rollback", json={"force": False},
                        headers=ops["headers"])
    assert r.status_code == 409
    assert r.json()["error"] == "invalid_state"
    # 回滚请求幂等重放
    r = env.client.post(f"/api/v1/releases/{done['id']}/rollback", json={"force": False},
                        headers=ops["headers"])
    assert r.status_code == 409


def test_rollback_failure_exhaustion_then_retry(tmp_path: Any) -> None:
    with make_env(tmp_path, max_attempts=1, target_timeout=0.05, backoff_base=0.1) as env:
        tid, ops, appr = _setup(env, rows=2)
        rel = run_release(env, tid, [
            {"op": "add_column", "table": "items", "column": {"name": "tag", "type": "TEXT"}},
        ], ops, appr)
        assert rel["state"] == "succeeded"

        path = target_path(env, tid)
        setup = sqlite3.connect(path)
        try:
            setup.execute("PRAGMA journal_mode=WAL")
        finally:
            setup.close()
        lock_conn = sqlite3.connect(path, isolation_level=None, timeout=0.05)
        lock_conn.execute("PRAGMA busy_timeout=50")
        lock_conn.execute("BEGIN IMMEDIATE")
        try:
            _rollback(env, rel["id"], ops, force=False)
            res = tick(env)
            assert res["processed"][0]["result"] == "rollback_failed"
        finally:
            lock_conn.execute("ROLLBACK")
            lock_conn.close()

        failed = get_release(env, rel["id"])
        assert failed["state"] == "rollback_failed"
        assert failed["error"]["code"] == "retries_exhausted"
        assert failed["job"]["state"] == "dead"
        assert failed["rollback_report"]["error"]["code"] == "retries_exhausted"
        assert failed["rollback_report"]["undone"] == []
        assert env.engine.metrics.get("plinth_rollbacks_total", {"result": "failed"}) == 1.0

        # 锁释放后允许对 rollback_failed 的发布单再次发起回滚
        started = _rollback(env, rel["id"], ops, force=False)
        assert started["release"]["state"] == "rolling_back"
        res2 = tick(env)
        assert res2["processed"][0]["result"] == "rolled_back"
        done = get_release(env, rel["id"])
        assert done["state"] == "rolled_back"
        assert done["rollback_report"]["error"] is None
        assert [u["op"] for u in done["rollback_report"]["undone"]] == ["add_column"]
        assert table_columns(env, tid, "items") == ["id", "state", "legacy"]
        assert env.engine.metrics.get("plinth_rollbacks_total", {"result": "succeeded"}) == 1.0


def test_rollback_crash_after_undo_commit_resumes_idempotently(tmp_path: Any) -> None:
    with make_env(tmp_path, backoff_base=0.5, max_attempts=3) as env:
        tid, ops, appr = _setup(env, rows=2)
        rel = run_release(env, tid, [
            {"op": "add_column", "table": "items", "column": {"name": "tag", "type": "TEXT"}},
            {"op": "create_index", "table": "items", "name": "idx_items_tag", "columns": ["tag"]},
        ], ops, appr)
        assert rel["state"] == "succeeded", rel
        assert index_names(env, tid) == ["idx_items_state", "idx_items_tag"]

        fired = {"n": 0}

        def hook(kind: str, ctx: dict[str, Any]) -> None:
            if kind == "after_undo_commit" and ctx.get("op") == "create_index" and fired["n"] == 0:
                fired["n"] += 1
                raise RuntimeError("crash after undo commit")

        env.engine.fault_hook = hook
        _rollback(env, rel["id"], ops, force=False)
        r1 = tick(env)
        assert r1["processed"][0]["result"] == "requeued"
        # 撤销已提交但未记 undone；发布单仍在 rolling_back，作业等待退避
        mid = get_release(env, rel["id"])
        assert mid["state"] == "rolling_back"
        assert mid["job"]["state"] == "queued"
        assert index_names(env, tid) == ["idx_items_state"]
        assert get_release(env, rel["id"])["steps"][1]["status"] == "succeeded"

        env.engine.fault_hook = None
        env.clock.advance(0.6)
        r2 = tick(env)
        assert r2["processed"][0]["result"] == "rolled_back"
        done = get_release(env, rel["id"])
        assert done["state"] == "rolled_back"
        assert done["job"]["attempts"] == 2
        assert [u["op"] for u in done["rollback_report"]["undone"]] == ["add_column", "create_index"]
        # 第二步第一次撤销已删掉索引，重放时看到已不存在 → already_absent
        assert done["steps"][1]["detail"]["undo"]["already_absent"] is True
        assert table_columns(env, tid, "items") == ["id", "state", "legacy"]
        assert index_names(env, tid) == ["idx_items_state"]
        actions = [a["action"] for a in env.client.get(
            "/api/v1/audit?target=" + rel["id"], headers=env.headers).json()["items"]]
        assert actions.count("step.undone") == 2
        assert actions.count("release.rolled_back") == 1
        assert table_names(env, tid) == ["items"]

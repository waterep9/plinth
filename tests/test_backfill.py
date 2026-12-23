"""在线分批回填测试：检查点、崩溃续跑、幂等跳过、restart、限速、上限与取消恢复。"""

from __future__ import annotations

import sqlite3
from typing import Any

from helpers import (
    approve,
    create_release,
    create_target,
    get_release,
    publish,
    run_release,
    target_path,
    target_sql,
    tick,
)


def _actors(env: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    return env.actor("ops", ["read", "write"]), env.actor("approver", ["read", "approve"])


def _setup_items(env: Any, n: int = 30) -> tuple[str, dict[str, Any], dict[str, Any]]:
    ops, appr = _actors(env)
    t = create_target(env, "jobs-db", headers=ops["headers"])
    tid = t["id"]
    rel = run_release(env, tid, [{"op": "create_table", "table": "items", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True},
        {"name": "state", "type": "TEXT", "not_null": True},
        {"name": "note", "type": "TEXT"},
    ]}], ops, appr)
    assert rel["state"] == "succeeded"
    conn = sqlite3.connect(target_path(env, tid))
    try:
        conn.executemany('INSERT INTO "items"(id, state, note) VALUES (?, ?, NULL)',
                         [(i, "new") for i in range(1, n + 1)])
        conn.commit()
    finally:
        conn.close()
    return tid, ops, appr


BASE_BACKFILL = {
    "op": "backfill", "key": "bf_done", "table": "items", "key_column": "id",
    "set": {"state": "'done'", "note": "COALESCE(note, 'x')"},
    "where": "state = 'new'", "batch_size": 10,
}


def test_backfill_multi_batch_counts_and_checkpoint(env: Any) -> None:
    tid, ops, appr = _setup_items(env, 45)
    rel = run_release(env, tid, [
        BASE_BACKFILL,
        {"op": "verify", "table": "items", "check": "zero_rows", "condition": "state = 'new'"},
    ], ops, appr)
    assert rel["state"] == "succeeded", rel
    detail = rel["steps"][0]["detail"]
    assert detail["rows_scanned"] == 45
    assert detail["rows_changed"] == 45
    assert detail["batches"] == 5
    assert detail["resumed"] is False
    assert detail["rows_scanned_run"] == 45
    assert target_sql(env, tid, 'SELECT COUNT(*) FROM "items" WHERE state = \'done\'')[0][0] == 45
    assert target_sql(env, tid, 'SELECT COUNT(*) FROM "items" WHERE note = \'x\'')[0][0] == 45

    cps = env.client.get("/api/v1/backfills", headers=env.headers).json()["items"]
    assert len(cps) == 1
    assert cps[0]["state"] == "completed"
    assert cps[0]["rows_scanned"] == 45 and cps[0]["batches"] == 5
    assert cps[0]["target_id"] == tid
    assert env.client.get("/api/v1/backfills?target_id=t_other",
                          headers=env.headers).json()["items"] == []


def test_backfill_crash_after_chunk_commit_resumes(env: Any) -> None:
    tid, ops, appr = _setup_items(env, 30)
    cs = publish(env, tid, [
        BASE_BACKFILL,
        {"op": "verify", "table": "items", "check": "zero_rows", "condition": "state = 'new'"},
    ], headers=ops["headers"])["changeset"]
    rel = create_release(env, tid, cs["id"], headers=ops["headers"])["release"]
    approve(env, rel["id"], appr["headers"])

    calls = {"n": 0}

    def hook(kind: str, ctx: dict[str, Any]) -> None:
        if kind == "after_chunk_commit" and ctx.get("batch") == 2 and calls["n"] == 0:
            calls["n"] += 1
            raise RuntimeError("simulated crash after chunk commit")

    env.engine.fault_hook = hook
    res = tick(env)
    assert res["processed"][0]["result"] == "requeued"
    assert res["processed"][0]["attempt"] == 1
    assert res["processed"][0]["backoff_sec"] == 0.5

    mid = get_release(env, rel["id"])
    assert mid["state"] == "queued"
    assert mid["job"]["state"] == "queued"
    assert mid["job"]["visible_at"] == env.clock.now() + 0.5
    assert mid["steps"][0]["status"] == "pending"
    assert mid["steps"][0]["detail"]["retry_scheduled"]["attempt"] == 1

    cp = env.client.get(f"/api/v1/backfills?target_id={tid}", headers=env.headers).json()["items"][0]
    assert cp["state"] == "running"
    assert cp["last_key"] == 10
    assert cp["rows_scanned"] == 10 and cp["batches"] == 1
    # 第 2 批目标库已提交（id 11..20 已更新），但检查点未落库
    assert target_sql(env, tid, 'SELECT COUNT(*) FROM "items" WHERE state = \'done\'')[0][0] == 20

    # 退避期内不会被认领
    res2 = tick(env)
    assert res2["processed"] == []
    env.clock.advance(0.6)
    env.engine.fault_hook = None
    res3 = tick(env)
    assert res3["processed"][0]["result"] == "succeeded"
    done = get_release(env, rel["id"])
    assert done["state"] == "succeeded"
    assert done["job"]["attempts"] == 2
    detail = done["steps"][0]["detail"]
    assert detail["resumed"] is True
    assert detail["rows_scanned_run"] == 10   # 崩溃批次不计入检查点口径
    assert detail["rows_scanned"] == 20
    assert detail["batches"] == 2
    # 数据完整：剩余 10 行由恢复后的批次补齐
    assert target_sql(env, tid, 'SELECT COUNT(*) FROM "items" WHERE state = \'done\'')[0][0] == 30
    cp = env.client.get(f"/api/v1/backfills?target_id={tid}", headers=env.headers).json()["items"][0]
    assert cp["state"] == "completed" and cp["last_key"] == 30
    actions = [a["action"] for a in env.client.get(
        "/api/v1/audit?target=" + rel["id"], headers=env.headers).json()["items"]]
    assert "release.retry_scheduled" in actions
    assert actions.count("step.succeeded") >= 2


def test_completed_backfill_is_skipped_idempotently(env: Any) -> None:
    tid, ops, appr = _setup_items(env, 12)
    first = run_release(env, tid, [BASE_BACKFILL], ops, appr)
    assert first["state"] == "succeeded"
    # 人为把数据改回未回填状态
    target_sql(env, tid, 'UPDATE "items" SET state = \'new\', note = NULL')

    second = run_release(env, tid, [
        BASE_BACKFILL,
        {"op": "verify", "table": "items", "check": "zero_rows", "condition": "state = 'new'"},
    ], ops, appr)
    # 回填同谓词-同集合 → 直接判定已完成并跳过；随后 verify 暴露数据被外部回退
    assert second["state"] == "failed"
    assert second["error"]["code"] == "verify_failed"
    assert second["steps"][0]["status"] == "succeeded"
    assert second["steps"][0]["detail"]["resumed"] == "completed"
    assert second["steps"][0]["detail"]["rows_scanned_run"] == 0
    assert second["steps"][0]["detail"]["rows_scanned"] == 12
    assert target_sql(env, tid, 'SELECT COUNT(*) FROM "items" WHERE state = \'new\'')[0][0] == 12


def test_restart_true_reruns_same_backfill(env: Any) -> None:
    tid, ops, appr = _setup_items(env, 12)
    first = run_release(env, tid, [BASE_BACKFILL], ops, appr)
    assert first["state"] == "succeeded"
    target_sql(env, tid, 'UPDATE "items" SET state = \'new\', note = NULL')

    restarted = dict(BASE_BACKFILL)
    restarted["restart"] = True
    second = run_release(env, tid, [restarted], ops, appr)
    assert second["state"] == "succeeded", second
    detail = second["steps"][0]["detail"]
    assert detail["resumed"] is False
    assert detail["rows_scanned_run"] == 12
    assert detail["rows_changed_run"] == 12
    assert detail["batches"] == 2
    assert target_sql(env, tid, 'SELECT COUNT(*) FROM "items" WHERE state = \'done\'')[0][0] == 12


def test_different_predicate_creates_new_checkpoint(env: Any) -> None:
    tid, ops, appr = _setup_items(env, 10)
    first = run_release(env, tid, [BASE_BACKFILL], ops, appr)
    assert first["state"] == "succeeded"
    second_step = {
        "op": "backfill", "table": "items", "key_column": "id",
        "set": {"note": "'archived'"}, "where": "note = 'x'", "batch_size": 4,
    }
    second = run_release(env, tid, [
        second_step,
        {"op": "verify", "table": "items", "check": "zero_rows", "condition": "note = 'x'"},
    ], ops, appr)
    assert second["state"] == "succeeded", second
    assert second["steps"][0]["detail"]["rows_scanned"] == 10
    assert second["steps"][0]["detail"]["batches"] == 3
    cps = env.client.get(f"/api/v1/backfills?target_id={tid}", headers=env.headers).json()["items"]
    assert len(cps) == 2
    assert {c["state"] for c in cps} == {"completed"}


def test_backfill_max_rows_exceeded_stops_release(env: Any) -> None:
    tid, ops, appr = _setup_items(env, 30)
    step = dict(BASE_BACKFILL)
    step["max_rows"] = 15
    rel = run_release(env, tid, [step], ops, appr)
    assert rel["state"] == "failed"
    assert rel["error"]["code"] == "backfill_max_rows_exceeded"
    assert rel["error"]["detail"]["rows_scanned"] == 10
    assert rel["error"]["detail"]["max_rows"] == 15
    # 第 2 批（10+10>15）被拒，只完成了第 1 批
    assert target_sql(env, tid, 'SELECT COUNT(*) FROM "items" WHERE state = \'done\'')[0][0] == 10
    cp = env.client.get(f"/api/v1/backfills?target_id={tid}", headers=env.headers).json()["items"][0]
    assert cp["state"] == "running" and cp["last_key"] == 10


def test_backfill_rate_limit_sleeps_between_chunks(env: Any) -> None:
    tid, ops, appr = _setup_items(env, 15)
    step = dict(BASE_BACKFILL)
    step["batch_size"] = 5
    step["rate_per_sec"] = 100  # 每批期望耗时 5/100 = 0.05s
    sleeps: list[float] = []
    orig = env.engine._sleep
    env.engine._sleep = lambda sec: sleeps.append(sec)
    try:
        rel = run_release(env, tid, [step], ops, appr)
    finally:
        env.engine._sleep = orig
    assert rel["state"] == "succeeded", rel
    # 手动时钟冻结：每批耗时按 0 计 → 每批各睡满 0.05s
    assert len(sleeps) == 3
    assert all(abs(s - 0.05) < 1e-9 for s in sleeps)
    # batches 3：命中的 3 批都完成后才到头，空批次不触发限速
    assert rel["steps"][0]["detail"]["batches"] == 3


def test_cancel_between_chunks_then_resume_new_release(env: Any) -> None:
    tid, ops, appr = _setup_items(env, 25)
    cs = publish(env, tid, [BASE_BACKFILL], headers=ops["headers"])["changeset"]
    rel = create_release(env, tid, cs["id"], headers=ops["headers"])["release"]
    approve(env, rel["id"], appr["headers"])

    fired = {"done": False}

    def hook(kind: str, ctx: dict[str, Any]) -> None:
        if kind == "after_chunk_commit" and ctx.get("batch") == 2 and not fired["done"]:
            fired["done"] = True
            with env.db.write() as c:
                c.execute("UPDATE releases SET cancel_requested=1 WHERE id=?", (rel["id"],))

    env.engine.fault_hook = hook
    res = tick(env)
    assert res["processed"][0]["result"] == "cancelled"
    env.engine.fault_hook = None

    cancelled = get_release(env, rel["id"])
    assert cancelled["state"] == "cancelled"
    assert cancelled["cancel_requested"] is True
    assert cancelled["steps"][0]["status"] == "cancelled"
    assert cancelled["steps"][0]["detail"]["cancelled"] is True
    assert cancelled["steps"][0]["detail"]["last_key"] == 20
    assert cancelled["steps"][0]["detail"]["rows_scanned"] == 20
    assert target_sql(env, tid, 'SELECT COUNT(*) FROM "items" WHERE state = \'done\'')[0][0] == 20

    cp = env.client.get(f"/api/v1/backfills?target_id={tid}", headers=env.headers).json()["items"][0]
    assert cp["state"] == "running" and cp["last_key"] == 20 and cp["batches"] == 2

    # 新发布单携带相同回填步骤 → 从检查点续跑剩余 5 行
    resume = run_release(env, tid, [
        BASE_BACKFILL,
        {"op": "verify", "table": "items", "check": "zero_rows", "condition": "state = 'new'"},
    ], ops, appr)
    assert resume["state"] == "succeeded", resume
    detail = resume["steps"][0]["detail"]
    assert detail["resumed"] is True
    assert detail["rows_scanned_run"] == 5
    assert detail["rows_scanned"] == 25
    assert detail["batches"] == 3
    assert target_sql(env, tid, 'SELECT COUNT(*) FROM "items" WHERE state = \'done\'')[0][0] == 25


def test_backfill_text_key_supports_keyset(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "textkey", headers=ops["headers"])
    tid = t["id"]
    rel0 = run_release(env, tid, [{"op": "create_table", "table": "codes", "columns": [
        {"name": "code", "type": "TEXT", "primary_key": True},
        {"name": "used", "type": "INTEGER", "not_null": True, "default": 0},
    ]}], ops, appr)
    assert rel0["state"] == "succeeded"
    conn = sqlite3.connect(target_path(env, tid))
    try:
        conn.executemany('INSERT INTO "codes"(code, used) VALUES (?, 0)',
                         [("c-%02d" % i,) for i in range(1, 8)])
        conn.commit()
    finally:
        conn.close()
    rel = run_release(env, tid, [{
        "op": "backfill", "table": "codes", "key_column": "code",
        "set": {"used": "1"}, "where": "used = 0", "batch_size": 3,
    }], ops, appr)
    assert rel["state"] == "succeeded", rel
    detail = rel["steps"][0]["detail"]
    assert detail["rows_scanned"] == 7 and detail["batches"] == 3
    assert detail["last_key" if "last_key" in detail else "rows_changed"] == 7
    assert target_sql(env, tid, 'SELECT COUNT(*) FROM "codes" WHERE used = 1')[0][0] == 7
    cp = env.client.get(f"/api/v1/backfills?target_id={tid}", headers=env.headers).json()["items"][0]
    assert cp["last_key"] == "c-07"

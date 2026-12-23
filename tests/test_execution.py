"""执行引擎与 DDL/校验步骤的 HTTP 端到端测试。"""

from __future__ import annotations

from typing import Any

from helpers import (
    approve,
    create_release,
    create_target,
    get_release,
    index_names,
    publish,
    run_release,
    table_columns,
    table_names,
    target_script,
    target_sql,
    tick,
)


def _actors(env: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    return env.actor("ops", ["read", "write"]), env.actor("approver", ["read", "approve"])


def _seed_table(env: Any, tid: str, ops: dict[str, Any], appr: dict[str, Any],
                table: str = "users", rows: int = 7) -> None:
    rel = run_release(env, tid, [{"op": "create_table", "table": table, "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True},
        {"name": "name", "type": "TEXT", "not_null": True},
        {"name": "legacy", "type": "TEXT"},
    ]}], ops, appr)
    assert rel["state"] == "succeeded", rel
    target_script(env, tid, "")
    conn_rows = [(i, f"u{i}", None) for i in range(1, rows + 1)]
    import sqlite3
    from helpers import target_path
    conn = sqlite3.connect(target_path(env, tid))
    try:
        conn.executemany(f'INSERT INTO "{table}"(id, name, legacy) VALUES (?, ?, ?)', conn_rows)
        conn.commit()
    finally:
        conn.close()


def test_expand_contract_release_full(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "users-db", headers=ops["headers"])
    tid = t["id"]
    _seed_table(env, tid, ops, appr)

    rel = run_release(env, tid, [
        {"op": "add_column", "key": "add_note", "table": "users",
         "column": {"name": "note", "type": "TEXT"}},
        {"op": "backfill", "key": "fill_note", "table": "users", "key_column": "id",
         "set": {"note": "'n/a'"}, "where": "note IS NULL", "batch_size": 3},
        {"op": "verify", "key": "check_note", "table": "users",
         "check": "zero_rows", "condition": "note IS NULL"},
        {"op": "create_index", "key": "idx_note", "table": "users",
         "name": "idx_users_note", "columns": ["note"]},
        {"op": "drop_column", "key": "drop_legacy", "table": "users", "column": "legacy"},
    ], ops, appr, allow_destructive=True, title="订单用户表扩展与收缩")

    assert rel["state"] == "succeeded", rel
    assert [s["status"] for s in rel["steps"]] == ["succeeded"] * 5
    assert rel["steps"][0]["detail"] == {"table": "users", "column": "note", "already_applied": False}
    bf = rel["steps"][1]["detail"]
    assert bf["rows_scanned"] == 7 and bf["rows_changed"] == 7 and bf["batches"] == 3
    assert rel["steps"][2]["detail"] == {"table": "users", "check": "zero_rows",
                                         "condition": "note IS NULL", "actual": 0}
    assert rel["steps"][3]["detail"]["columns"] == ["note"]
    assert rel["steps"][3]["detail"]["unique"] is False
    assert rel["steps"][4]["detail"] == {"table": "users", "column": "legacy",
                                         "already_applied": False}

    assert table_columns(env, tid, "users") == ["id", "name", "note"]
    assert index_names(env, tid) == ["idx_users_note"]
    rows = target_sql(env, tid, 'SELECT COUNT(*) FROM "users" WHERE note IS NULL')[0][0]
    assert rows == 0
    rows = target_sql(env, tid, 'SELECT COUNT(*) FROM "users" WHERE note = \'n/a\'')[0][0]
    assert rows == 7

    # 回填检查点完成
    bf_list = env.client.get(f"/api/v1/backfills?target_id={tid}", headers=env.headers).json()["items"]
    assert len(bf_list) == 1
    assert bf_list[0]["state"] == "completed"
    assert bf_list[0]["rows_scanned"] == 7
    assert bf_list[0]["last_key"] == 7

    # 成功后无漂移、expected 更新
    detail = env.client.get(f"/api/v1/targets/{tid}", headers=env.headers).json()
    assert detail["drift"]["drifted"] is False
    assert detail["target"]["expected_fingerprint"] == detail["schema"]["fingerprint"]


def test_verify_failure_stops_release_and_marks_step(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "evt", headers=ops["headers"])
    tid = t["id"]
    rel0 = run_release(env, tid, [{"op": "create_table", "table": "events", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True},
        {"name": "note", "type": "TEXT"},
    ]}], ops, appr)
    assert rel0["state"] == "succeeded"
    for i in range(1, 11):
        target_sql(env, tid, 'INSERT INTO "events"(id, note) VALUES (?, NULL)', (i,))
    before = env.client.get(f"/api/v1/targets/{tid}", headers=env.headers).json()

    rel = run_release(env, tid, [
        {"op": "backfill", "key": "fill_odd", "table": "events", "key_column": "id",
         "set": {"note": "'x'"}, "where": "note IS NULL AND id <= 5", "batch_size": 4},
        {"op": "verify", "key": "check_all", "table": "events",
         "check": "zero_rows", "condition": "note IS NULL"},
        {"op": "create_index", "key": "idx_note", "table": "events",
         "name": "idx_events_note", "columns": ["note"]},
    ], ops, appr, title="不完整回填被拦截")

    assert rel["state"] == "failed"
    assert rel["error"]["code"] == "verify_failed"
    assert rel["error"]["detail"]["actual"] == 5
    assert rel["error"]["detail"]["expected"] == 0
    assert rel["error"]["detail"]["check"] == "zero_rows"
    assert "5 行" in rel["error"]["message"]
    assert [s["status"] for s in rel["steps"]] == ["succeeded", "failed"]
    assert rel["job"]["state"] == "done"
    assert rel["finished_at"] is not None
    # 后续 create_index 从未执行
    assert index_names(env, tid) == []
    # 数据已部分写入，但 Schema 未变 → 无漂移
    assert target_sql(env, tid, 'SELECT COUNT(*) FROM "events" WHERE note IS NULL')[0][0] == 5
    after = env.client.get(f"/api/v1/targets/{tid}", headers=env.headers).json()
    assert after["target"]["expected_fingerprint"] == before["target"]["expected_fingerprint"]
    assert after["drift"]["drifted"] is False

    audit_actions = [a["action"] for a in env.client.get(
        "/api/v1/audit?target=" + rel["id"], headers=env.headers).json()["items"]]
    assert "step.failed" in audit_actions
    assert "release.failed" in audit_actions


def test_min_rows_verify_pass_and_fail(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "counts", headers=ops["headers"])
    tid = t["id"]
    rel0 = run_release(env, tid, [{"op": "create_table", "table": "logs", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True},
        {"name": "level", "type": "TEXT", "not_null": True},
    ]}], ops, appr)
    assert rel0["state"] == "succeeded"

    failed = run_release(env, tid, [
        {"op": "verify", "table": "logs", "check": "min_rows", "min_rows": 1},
    ], ops, appr)
    assert failed["state"] == "failed"
    assert failed["error"]["detail"] == {"check": "min_rows", "table": "logs",
                                         "condition": None, "actual": 0, "expected": 1}

    for i, lvl in enumerate(["info", "warn", "error", "info"], start=1):
        target_sql(env, tid, 'INSERT INTO "logs"(id, level) VALUES (?, ?)', (i, lvl))

    passed = run_release(env, tid, [
        {"op": "verify", "table": "logs", "check": "min_rows", "min_rows": 4},
        {"op": "verify", "table": "logs", "check": "min_rows", "min_rows": 1,
         "condition": "level = 'error'"},
    ], ops, appr)
    assert passed["state"] == "succeeded", passed
    assert passed["steps"][0]["detail"]["actual"] == 4
    assert passed["steps"][1]["detail"]["actual"] == 1

    failed_cond = run_release(env, tid, [
        {"op": "verify", "table": "logs", "check": "min_rows", "min_rows": 2,
         "condition": "level = 'error'"},
    ], ops, appr)
    assert failed_cond["state"] == "failed"
    assert failed_cond["error"]["detail"]["actual"] == 1
    assert failed_cond["error"]["detail"]["condition"] == "level = 'error'"


def test_drop_index_captures_inverse_definition(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "idx", headers=ops["headers"])
    tid = t["id"]
    rel0 = run_release(env, tid, [
        {"op": "create_table", "table": "t", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True},
            {"name": "a", "type": "TEXT"}, {"name": "b", "type": "TEXT"}]},
        {"op": "create_index", "table": "t", "name": "uq_t_ab", "columns": ["a", "b"],
         "unique": True},
    ], ops, appr)
    assert rel0["state"] == "succeeded"
    assert index_names(env, tid) == ["uq_t_ab"]

    rel = run_release(env, tid, [
        {"op": "drop_index", "table": "t", "name": "uq_t_ab"},
    ], ops, appr)
    assert rel["state"] == "succeeded", rel
    step = rel["steps"][0]
    assert step["detail"]["already_applied"] is False
    assert step["detail"]["columns"] == ["a", "b"]
    assert step["detail"]["unique"] is True
    assert step["inverse"] == {"name": "uq_t_ab", "unique": True, "columns": ["a", "b"]}
    assert index_names(env, tid) == []


def test_composite_pk_and_not_null_default_execution(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "composite", headers=ops["headers"])
    tid = t["id"]
    rel = run_release(env, tid, [
        {"op": "create_table", "table": "kv", "columns": [
            {"name": "ns", "type": "TEXT", "primary_key": True},
            {"name": "k", "type": "TEXT", "primary_key": True},
            {"name": "v", "type": "TEXT"},
        ]},
        {"op": "create_table", "table": "jobs", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True},
            {"name": "state", "type": "TEXT", "not_null": True, "default": "new"},
            {"name": "weight", "type": "REAL", "default": 1.5},
        ]},
        {"op": "add_column", "table": "jobs", "column": {
            "name": "retries", "type": "INTEGER", "not_null": True, "default": 0}},
        {"op": "add_column", "table": "jobs", "column": {
            "name": "label", "type": "TEXT", "default": "it's"}},
    ], ops, appr)
    assert rel["state"] == "succeeded", rel
    cols = {r[1]: r for r in target_sql(env, tid, 'PRAGMA table_info("jobs")')}
    assert cols["state"][4] == "'new'"
    assert cols["weight"][4] == "1.5"
    assert cols["retries"][3] == 1 and cols["retries"][4] == "0"
    assert cols["label"][4] == "'it''s'"
    pk_cols = target_sql(env, tid, 'PRAGMA table_info("kv")')
    assert sorted([r[1] for r in pk_cols if r[5] > 0]) == ["k", "ns"]


def test_partial_failure_marks_drift_and_rollback_restores(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "partial", headers=ops["headers"])
    tid = t["id"]
    rel = run_release(env, tid, [
        {"op": "create_table", "table": "new_table", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True}]},
        {"op": "verify", "table": "new_table", "check": "min_rows", "min_rows": 1},
    ], ops, appr)
    assert rel["state"] == "failed"
    assert rel["error"]["code"] == "verify_failed"
    assert table_names(env, tid) == ["new_table"]

    # 第一步已改 Schema 但发布失败 → observed 与 expected 不一致 → 缓存漂移标记
    cached = env.client.get(f"/api/v1/targets/{tid}", headers=env.headers).json()
    assert cached["target"]["drifted"] is True
    assert cached["drift"]["drifted"] is True
    assert cached["drift"]["diff"]["tables_added"] == ["new_table"]

    # 回滚（唯一成功步骤 create_table 可逆）
    r = env.client.post(f"/api/v1/releases/{rel['id']}/rollback", json={"force": False},
                        headers=ops["headers"])
    assert r.status_code == 200, r.text
    assert r.json()["release"]["state"] == "rolling_back"
    res = tick(env)
    assert res["processed"][0]["result"] == "rolled_back"
    done = get_release(env, rel["id"])
    assert done["state"] == "rolled_back"
    assert done["rollback_report"]["undone"] == [{"step_key": "s01", "op": "create_table"}]
    assert done["rollback_report"]["skipped_irreversible"] == []
    assert done["rollback_report"]["error"] is None
    assert table_names(env, tid) == []
    assert done["steps"][0]["status"] == "undone"
    assert done["steps"][1]["status"] == "failed"
    after = env.client.get(f"/api/v1/targets/{tid}", headers=env.headers).json()
    assert after["target"]["drifted"] is False
    assert after["target"]["expected_fingerprint"] == after["schema"]["fingerprint"]


def test_step_conflict_when_target_changed_between_steps(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "conflict", headers=ops["headers"])
    tid = t["id"]
    cs = publish(env, tid, [
        {"op": "create_table", "table": "a", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True}]},
        {"op": "create_table", "table": "b", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True}]},
    ], headers=ops["headers"])["changeset"]
    rel = create_release(env, tid, cs["id"], headers=ops["headers"])["release"]
    approve(env, rel["id"], appr["headers"])

    fired = {"done": False}

    def hook(kind: str, ctx: dict[str, Any]) -> None:
        if kind == "after_ddl_commit" and ctx.get("table") == "a" and not fired["done"]:
            fired["done"] = True
            # 外部在两步之间抢先建了表 b（结构不同）
            target_sql(env, tid, 'CREATE TABLE "b" ("other" TEXT)')

    env.engine.fault_hook = hook
    res = tick(env)
    assert res["processed"][0]["result"] == "failed"
    done = get_release(env, rel["id"])
    assert done["state"] == "failed"
    assert done["error"]["code"] == "step_conflict"
    assert [s["status"] for s in done["steps"]] == ["succeeded", "failed"]
    # 外部建的表没有被破坏
    assert table_columns(env, tid, "b") == ["other"]


def test_drop_table_and_column_require_optin_at_execution(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "destructive", headers=ops["headers"])
    tid = t["id"]
    rel0 = run_release(env, tid, [
        {"op": "create_table", "table": "tmp", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True},
            {"name": "junk", "type": "TEXT"}]},
    ], ops, appr)
    assert rel0["state"] == "succeeded"

    rel = run_release(env, tid, [
        {"op": "drop_column", "table": "tmp", "column": "junk"},
        {"op": "drop_table", "table": "tmp"},
    ], ops, appr, allow_destructive=True)
    assert rel["state"] == "succeeded", rel
    assert [s["detail"]["already_applied"] for s in rel["steps"]] == [False, False]
    assert table_names(env, tid) == []


def test_drift_gate_blocks_execution_with_detail(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "driftgate", headers=ops["headers"])
    tid = t["id"]
    cs = publish(env, tid, [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    rel = create_release(env, tid, cs["id"], headers=ops["headers"])["release"]
    approve(env, rel["id"], appr["headers"])

    # 审批后、执行前：外部直接建表 → 基线指纹过期
    target_sql(env, tid, 'CREATE TABLE "manual" ("id" INTEGER PRIMARY KEY)')
    res = tick(env)
    assert res["processed"][0]["result"] == "failed"

    done = get_release(env, rel["id"])
    assert done["state"] == "failed"
    assert done["error"]["code"] == "drift_detected"
    detail = done["error"]["detail"]
    assert detail["base_fingerprint"] == rel["base_fingerprint"]
    assert detail["live_fingerprint"] != detail["base_fingerprint"]
    assert detail["diff_vs_expected"]["tables_added"] == ["manual"]
    # 未执行任何步骤
    assert done["steps"] == []
    assert table_names(env, tid) == ["manual"]

    cached = env.client.get(f"/api/v1/targets/{tid}", headers=env.headers).json()
    assert cached["target"]["drifted"] is True
    assert cached["target"]["observed_fingerprint"] == detail["live_fingerprint"]
    # 未运行任何步骤的发布单不可回滚
    r = env.client.post(f"/api/v1/releases/{rel['id']}/rollback", json={"force": False},
                        headers=ops["headers"])
    assert r.status_code == 409
    assert r.json()["error"] == "nothing_to_rollback"

    actions = [a["action"] for a in env.client.get(
        "/api/v1/audit?target=" + rel["id"], headers=env.headers).json()["items"]]
    assert "release.failed" in actions

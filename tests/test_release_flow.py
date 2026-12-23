"""发布单状态机、审批职责分离、并发闸门与取消语义的 HTTP 测试。"""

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
    table_columns,
    table_names,
    target_path,
    target_sql,
    tick,
)


def _actors(env: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    return env.actor("ops", ["read", "write"]), env.actor("approver", ["read", "approve"])


def test_full_release_flow_and_audit_trail(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "orders", headers=ops["headers"])
    cs = publish(env, t["id"], [{
        "op": "create_table", "table": "items", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True},
            {"name": "name", "type": "TEXT", "not_null": True},
        ],
    }], headers=ops["headers"], title="init")["changeset"]

    rel = create_release(env, t["id"], cs["id"], headers=ops["headers"], note="首次建表")["release"]
    assert rel["state"] == "pending_approval"
    assert rel["base_fingerprint"] == t["baseline_fingerprint"]
    assert rel["created_by_id"] == ops["id"]
    assert rel["approved_by"] is None
    assert rel["job"] is None
    assert rel["plan_steps"][0]["summary"].startswith("create_table items")
    assert rel["steps"] == []

    approved = approve(env, rel["id"], appr["headers"])["release"]
    assert approved["state"] == "queued"
    assert approved["approved_by_id"] == appr["id"]
    assert approved["job"]["state"] == "queued"
    assert approved["job"]["attempts"] == 0

    # 未推进前目标库还没变
    assert table_names(env, t["id"]) == []

    res = tick(env, max_jobs=1)
    assert [p["result"] for p in res["processed"]] == ["succeeded"]
    assert res["remaining"] == 0

    done = get_release(env, rel["id"])
    assert done["state"] == "succeeded"
    assert done["started_at"] is not None and done["finished_at"] is not None
    assert done["error"] is None
    assert done["job"]["state"] == "done"
    assert len(done["steps"]) == 1
    assert done["steps"][0]["status"] == "succeeded"
    assert done["steps"][0]["detail"]["already_applied"] is False
    assert done["steps"][0]["attempts"] == 1
    assert table_names(env, t["id"]) == ["items"]
    assert table_columns(env, t["id"], "items") == ["id", "name"]

    # 成功后 expected 指纹推进到实时 Schema
    detail = env.client.get(f"/api/v1/targets/{t['id']}", headers=env.headers).json()
    assert detail["target"]["expected_fingerprint"] == detail["schema"]["fingerprint"]
    assert detail["target"]["expected_fingerprint"] != t["baseline_fingerprint"]
    assert detail["target"]["drifted"] is False
    assert detail["drift"]["drifted"] is False

    actions = [a["action"] for a in reversed(
        env.client.get("/api/v1/audit", headers=env.headers).json()["items"])]
    for expected in ("release.created", "release.approved", "release.started",
                     "step.succeeded", "release.succeeded"):
        assert expected in actions, actions
    assert actions.index("release.created") < actions.index("release.approved") < \
        actions.index("release.started") < actions.index("release.succeeded")


def test_approval_requires_scope_and_separation_of_duties(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "t1", headers=ops["headers"])
    cs = publish(env, t["id"], [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    rel = create_release(env, t["id"], cs["id"], headers=ops["headers"])["release"]

    # 只有 write 作用域不能审批
    r = env.client.post(f"/api/v1/releases/{rel['id']}/approve", headers=ops["headers"])
    assert r.status_code == 403
    assert r.json()["error"] == "insufficient_scope"

    # 提交人用管理员(带 approve)自批也被拒
    admin_rel = create_release(env, t["id"], cs["id"], headers=env.headers, expect=409)
    assert admin_rel["error"] == "target_busy"

    t2 = create_target(env, "t2", headers=env.headers)
    cs2 = publish(env, t2["id"], [{"op": "create_table", "table": "b", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=env.headers)["changeset"]
    rel2 = create_release(env, t2["id"], cs2["id"], headers=env.headers)["release"]
    r = env.client.post(f"/api/v1/releases/{rel2['id']}/approve", headers=env.headers)
    assert r.status_code == 403
    assert r.json()["error"] == "self_approval_forbidden"
    # 换人审批通过
    approve(env, rel2["id"], appr["headers"])
    assert get_release(env, rel2["id"])["state"] == "queued"


def test_reject_flow(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "rej", headers=ops["headers"])
    cs = publish(env, t["id"], [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    rel = create_release(env, t["id"], cs["id"], headers=ops["headers"])["release"]

    r = env.client.post(f"/api/v1/releases/{rel['id']}/reject",
                        json={"reason": "先别上"}, headers=appr["headers"])
    assert r.status_code == 200
    data = r.json()["release"]
    assert data["state"] == "rejected"
    assert data["rejected_reason"] == "先别上"
    assert data["rejected_by"] is not None
    assert data["finished_at"] is not None

    r = env.client.post(f"/api/v1/releases/{rel['id']}/approve", headers=appr["headers"])
    assert r.status_code == 409
    assert r.json()["error"] == "invalid_state"
    # 驳回后目标可再次建单
    rel2 = create_release(env, t["id"], cs["id"], headers=ops["headers"])["release"]
    assert rel2["state"] == "pending_approval"
    # 非法 reason 类型
    r = env.client.post(f"/api/v1/releases/{rel2['id']}/reject", json={"reason": 5}, headers=appr["headers"])
    assert r.status_code == 400


def test_double_approve_and_terminal_guards(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "guard", headers=ops["headers"])
    cs = publish(env, t["id"], [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    rel = create_release(env, t["id"], cs["id"], headers=ops["headers"])["release"]
    approve(env, rel["id"], appr["headers"])
    r = env.client.post(f"/api/v1/releases/{rel['id']}/approve", headers=appr["headers"])
    assert r.status_code == 409
    assert r.json()["error"] == "invalid_state"

    tick(env)
    assert get_release(env, rel["id"])["state"] == "succeeded"
    r = env.client.post(f"/api/v1/releases/{rel['id']}/cancel", headers=ops["headers"])
    assert r.status_code == 409
    r = env.client.post(f"/api/v1/releases/{rel['id']}/reject", json={"reason": "x"},
                        headers=appr["headers"])
    assert r.status_code == 409
    r = env.client.get("/api/v1/releases/r_nope", headers=env.headers)
    assert r.status_code == 404
    assert r.json()["error"] == "release_not_found"


def test_one_active_release_per_target(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "busy", headers=ops["headers"])
    cs = publish(env, t["id"], [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    rel = create_release(env, t["id"], cs["id"], headers=ops["headers"])["release"]

    # 另一个变更集可以发布，但建单被并发闸门拒绝
    cs2 = publish(env, t["id"], [
        {"op": "create_table", "table": "a", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True}]},
        {"op": "create_table", "table": "b", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True}]},
    ], headers=ops["headers"])["changeset"]
    r = env.client.post(f"/api/v1/targets/{t['id']}/releases",
                        json={"changeset_id": cs2["id"]}, headers=ops["headers"])
    assert r.status_code == 409
    assert r.json()["error"] == "target_busy"
    assert r.json()["active_release_id"] == rel["id"]

    # 取消待审批单后即可建新单
    r = env.client.post(f"/api/v1/releases/{rel['id']}/cancel", headers=ops["headers"])
    assert r.status_code == 200
    assert r.json()["release"]["state"] == "cancelled"
    rel2 = create_release(env, t["id"], cs2["id"], headers=ops["headers"])["release"]
    assert rel2["state"] == "pending_approval"
    # 完成并终结后，也能继续建新单
    approve(env, rel2["id"], appr["headers"])
    tick(env)
    assert get_release(env, rel2["id"])["state"] == "succeeded"
    cs3 = publish(env, t["id"], [{"op": "create_table", "table": "c", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    rel3 = create_release(env, t["id"], cs3["id"], headers=ops["headers"])["release"]
    assert rel3["state"] == "pending_approval"


def test_create_release_revalidates_against_live_schema(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "relint", headers=ops["headers"])
    cs = publish(env, t["id"], [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    # 发布后外部先建了同名表 → 建单时重新按实时 Schema 推演被拒
    target_sql(env, t["id"], 'CREATE TABLE "a" ("id" INTEGER PRIMARY KEY)')
    r = env.client.post(f"/api/v1/targets/{t['id']}/releases",
                        json={"changeset_id": cs["id"]}, headers=ops["headers"])
    assert r.status_code == 409
    assert r.json()["error"] == "plan_invalid"
    assert r.json()["findings"][0]["code"] == "E_TABLE_EXISTS"
    assert env.client.get("/api/v1/releases", headers=env.headers).json()["items"] == []


def test_changeset_target_mismatch_rejected(env: Any) -> None:
    ops, _appr = _actors(env)
    t1 = create_target(env, "one", headers=ops["headers"])
    t2 = create_target(env, "two", headers=ops["headers"])
    cs = publish(env, t1["id"], [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    r = env.client.post(f"/api/v1/targets/{t2['id']}/releases",
                        json={"changeset_id": cs["id"]}, headers=ops["headers"])
    assert r.status_code == 409
    assert r.json()["error"] == "changeset_target_mismatch"
    r = env.client.post(f"/api/v1/targets/{t1['id']}/releases",
                        json={"changeset_id": "cs_nope"}, headers=ops["headers"])
    assert r.status_code == 404
    assert r.json()["error"] == "changeset_not_found"


def test_cancel_queued_release_cancels_job(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "cancelq", headers=ops["headers"])
    cs = publish(env, t["id"], [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    rel = create_release(env, t["id"], cs["id"], headers=ops["headers"])["release"]
    approve(env, rel["id"], appr["headers"])
    r = env.client.post(f"/api/v1/releases/{rel['id']}/cancel", headers=ops["headers"])
    assert r.status_code == 200
    data = r.json()
    assert data["action"] == "cancelled"
    assert data["release"]["state"] == "cancelled"
    assert data["release"]["job"]["state"] == "cancelled"
    res = tick(env)
    assert res["processed"] == []
    assert table_names(env, t["id"]) == []


def test_cancel_running_release_stops_at_step_boundary(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "cancelrun", headers=ops["headers"])
    cs = publish(env, t["id"], [
        {"op": "create_table", "table": "a", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True}]},
        {"op": "create_table", "table": "b", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True}]},
    ], headers=ops["headers"])["changeset"]
    rel = create_release(env, t["id"], cs["id"], headers=ops["headers"])["release"]
    approve(env, rel["id"], appr["headers"])

    fired = {"done": False}

    def hook(kind: str, ctx: dict[str, Any]) -> None:
        if kind == "after_ddl_commit" and not fired["done"]:
            fired["done"] = True
            r = env.client.post(f"/api/v1/releases/{rel['id']}/cancel", headers=ops["headers"])
            assert r.status_code == 200
            assert r.json()["action"] == "cancel_requested"

    env.engine.fault_hook = hook
    res = tick(env)
    assert [p["result"] for p in res["processed"]] == ["cancelled"]

    detail = get_release(env, rel["id"])
    assert detail["state"] == "cancelled"
    assert detail["cancel_requested"] is True
    assert detail["error"]["code"] == "cancelled"
    assert [s["status"] for s in detail["steps"]] == ["succeeded"]
    # 第二步从未开始，表 b 不存在
    assert table_names(env, t["id"]) == ["a"]

    # 已取消的单还可以回滚已完成的步骤
    r = env.client.post(f"/api/v1/releases/{rel['id']}/rollback", json={"force": False},
                        headers=ops["headers"])
    assert r.status_code == 200, r.text
    assert r.json()["release"]["state"] == "rolling_back"
    tick(env)
    done = get_release(env, rel["id"])
    assert done["state"] == "rolled_back"
    assert [u["step_key"] for u in done["rollback_report"]["undone"]] == ["s01"]
    assert table_names(env, t["id"]) == []


def test_release_list_filters(env: Any) -> None:
    ops, appr = _actors(env)
    t1 = create_target(env, "l1", headers=ops["headers"])
    t2 = create_target(env, "l2", headers=ops["headers"])
    r1 = run_release(env, t1["id"], [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], ops, appr)
    cs2 = publish(env, t2["id"], [{"op": "create_table", "table": "b", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    create_release(env, t2["id"], cs2["id"], headers=ops["headers"])

    all_items = env.client.get("/api/v1/releases", headers=env.headers).json()["items"]
    assert len(all_items) == 2
    assert [x["id"] for x in env.client.get(f"/api/v1/releases?target_id={t1['id']}",
                                             headers=env.headers).json()["items"]] == [r1["id"]]
    assert len(env.client.get("/api/v1/releases?state=pending_approval",
                              headers=env.headers).json()["items"]) == 1
    assert len(env.client.get("/api/v1/releases?limit=1", headers=env.headers).json()["items"]) == 1


def test_release_missing_target_file_fails_cleanly(env: Any) -> None:
    ops, appr = _actors(env)
    t = create_target(env, "vanish", headers=ops["headers"])
    cs = publish(env, t["id"], [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}], headers=ops["headers"])["changeset"]
    rel = create_release(env, t["id"], cs["id"], headers=ops["headers"])["release"]
    approve(env, rel["id"], appr["headers"])
    path = target_path(env, t["id"])
    import os
    os.rename(path, path + ".gone")
    tick(env)
    done = get_release(env, rel["id"])
    assert done["state"] == "failed"
    assert done["error"]["code"] == "target_missing"
    assert done["job"]["state"] == "done"
    # 把文件放回去，允许后续重新建单
    os.rename(path + ".gone", path)
    sqlite3.connect(path).close()

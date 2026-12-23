"""变更集 API 测试：lint 预检、发布护栏、不可变版本与校验错误。"""

from __future__ import annotations

from typing import Any

from helpers import create_target, lint, publish, run_release


def test_lint_draft_ok_and_blocked(env: Any) -> None:
    t = create_target(env)
    ok = lint(env, t["id"], [
        {"op": "create_table", "table": "orders", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True},
            {"name": "status", "type": "TEXT", "not_null": True},
        ]},
    ])
    assert ok["ok"] is True
    assert ok["counts"] == {"block": 0, "warn": 0, "info": 0}
    assert ok["normalized_steps"][0]["key"] == "s01"
    assert ok["step_count"] == 1
    assert ok["base_fingerprint"] == t["baseline_fingerprint"]

    blocked = lint(env, t["id"], [
        {"op": "drop_table", "table": "ghost"},
        {"op": "create_table", "table": "nopk", "columns": [{"name": "a", "type": "TEXT"}]},
    ])
    assert blocked["ok"] is False
    assert blocked["counts"]["block"] == 1
    assert blocked["counts"]["warn"] == 1
    codes = [(f["step_index"], f["code"], f["severity"]) for f in blocked["findings"]]
    assert (0, "E_TABLE_MISSING", "block") in codes
    assert (1, "W_TABLE_WITHOUT_PRIMARY_KEY", "warn") in codes

    allowed = lint(env, t["id"], [{"op": "drop_table", "table": "ghost"}], allow_destructive=True)
    assert [f["code"] for f in allowed["findings"]] == ["E_TABLE_MISSING"]

    # lint 不消耗版本
    assert env.client.get(f"/api/v1/targets/{t['id']}/changesets", headers=env.headers).json()["items"] == []


def test_publish_increments_version_and_is_immutable(env: Any) -> None:
    t = create_target(env)
    steps = [{"op": "create_table", "table": "t", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True},
        {"name": "v", "type": "TEXT", "not_null": False},
    ]}]
    c1 = publish(env, t["id"], steps, title="first")["changeset"]
    assert c1["version"] == 1
    assert c1["created_by"] == "key:" + env.token[3:11]
    assert c1["checksum"] and len(c1["checksum"]) == 64
    assert c1["steps"][0]["op"] == "create_table"
    assert c1["finding_counts"] == {"block": 0, "warn": 0, "info": 0}

    steps2 = steps + [{"op": "create_index", "table": "t", "name": "idx_t_v", "columns": ["v"]}]
    c2 = publish(env, t["id"], steps2, title="second")["changeset"]
    assert c2["version"] == 2
    assert c2["checksum"] != c1["checksum"]

    # 详情可读、列表倒序
    detail = env.client.get(f"/api/v1/changesets/{c1['id']}", headers=env.headers).json()["changeset"]
    assert detail["steps"] == c1["steps"]
    listing = env.client.get(f"/api/v1/targets/{t['id']}/changesets", headers=env.headers).json()["items"]
    assert [c["version"] for c in listing] == [2, 1]
    all_cs = env.client.get("/api/v1/changesets", headers=env.headers).json()["items"]
    assert {c["id"] for c in all_cs} == {c1["id"], c2["id"]}

    r = env.client.get("/api/v1/changesets/cs_nope", headers=env.headers)
    assert r.status_code == 404
    assert r.json()["error"] == "changeset_not_found"


def test_publish_blocked_by_lint_returns_422_with_findings(env: Any) -> None:
    t = create_target(env)
    body = publish(env, t["id"], [
        {"op": "drop_table", "table": "ghost"},
        {"op": "add_column", "table": "ghost", "column": {"name": "x", "type": "TEXT"}},
    ], expect=422)
    assert body["error"] == "lint_failed"
    assert body["counts"]["block"] == 2
    assert {f["code"] for f in body["findings"]} == {"E_TABLE_MISSING"}
    assert env.engine.metrics.get("plinth_changesets_linted_total", {"result": "blocked"}) == 1.0
    # 被拒的发布不占版本
    ok_steps = [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}]
    c = publish(env, t["id"], ok_steps)["changeset"]
    assert c["version"] == 1


def test_publish_destructive_requires_optin(env: Any) -> None:
    t = create_target(env)
    ops = env.actor("ops", ["read", "write"])
    appr = env.actor("appr", ["read", "approve"])
    rel = run_release(env, t["id"], [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True},
        {"name": "x", "type": "TEXT"},
    ]}], ops, appr)
    assert rel["state"] == "succeeded"
    r = env.client.post(f"/api/v1/targets/{t['id']}/changesets", json={
        "title": "drop col", "steps": [{"op": "drop_column", "table": "a", "column": "x"}],
    }, headers=env.headers)
    assert r.status_code == 422
    assert r.json()["findings"][0]["code"] == "E_DESTRUCTIVE_NOT_ALLOWED"

    ok = publish(env, t["id"], [{"op": "drop_column", "table": "a", "column": "x"}],
                 title="drop col", allow_destructive=True)["changeset"]
    assert ok["allow_destructive"] is True
    assert [f["code"] for f in ok["findings"]] == ["I_DESTRUCTIVE_ALLOWED"]
    assert ok["finding_counts"] == {"block": 0, "warn": 0, "info": 1}


def test_publish_rejects_invalid_steps_and_metadata(env: Any) -> None:
    t = create_target(env)
    r = env.client.post(f"/api/v1/targets/{t['id']}/changesets", json={
        "title": "bad", "steps": [{"op": "explode"}],
    }, headers=env.headers)
    assert r.status_code == 422
    assert r.json()["error"] == "invalid_step"
    assert r.json()["step_index"] == 0

    r = env.client.post(f"/api/v1/targets/{t['id']}/changesets", json={
        "title": "  ", "steps": [],
    }, headers=env.headers)
    assert r.status_code == 400
    assert r.json()["error"] == "invalid_title"

    r = env.client.post(f"/api/v1/targets/{t['id']}/changesets", json={
        "title": "x", "description": "d" * 4001, "steps": [],
    }, headers=env.headers)
    assert r.status_code == 400

    r = env.client.post(f"/api/v1/targets/{t['id']}/changesets", json={
        "title": "x", "steps": [], "allow_destructive": "yes",
    }, headers=env.headers)
    assert r.status_code == 400

    r = env.client.post("/api/v1/targets/t_ghost/changesets", json={
        "title": "x", "steps": [],
    }, headers=env.headers)
    assert r.status_code == 404


def test_publish_warnings_saved_on_changeset(env: Any) -> None:
    t = create_target(env)
    ops = env.actor("ops", ["read", "write"])
    appr = env.actor("appr", ["read", "approve"])
    rel = run_release(env, t["id"], [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True},
        {"name": "v", "type": "TEXT"},
    ]}], ops, appr)
    assert rel["state"] == "succeeded"
    cs = publish(env, t["id"], [
        {"op": "backfill", "table": "a", "key_column": "v", "set": {"v": "'x'"}},
    ])["changeset"]
    codes = [f["code"] for f in cs["findings"]]
    assert "W_BACKFILL_UNINDEXED_KEY" in codes
    assert "W_BACKFILL_NULLABLE_KEY" in codes
    assert "W_BACKFILL_NO_VERIFY" in codes
    assert cs["finding_counts"]["warn"] == 3


def test_lint_endpoint_rejects_bad_steps(env: Any) -> None:
    t = create_target(env)
    r = env.client.post(f"/api/v1/targets/{t['id']}/changesets/lint",
                        json={"steps": [{"op": "add_column", "table": "a"}]}, headers=env.headers)
    assert r.status_code == 422
    assert r.json()["error"] == "invalid_step"
    r = env.client.post("/api/v1/targets/t_missing/changesets/lint",
                        json={"steps": []}, headers=env.headers)
    assert r.status_code == 404


def test_publish_idempotency(env: Any) -> None:
    t = create_target(env)
    h = {**env.headers, "Idempotency-Key": "pub-1"}
    body = {"title": "idem", "steps": [{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]}]}
    r1 = env.client.post(f"/api/v1/targets/{t['id']}/changesets", json=body, headers=h)
    r2 = env.client.post(f"/api/v1/targets/{t['id']}/changesets", json=body, headers=h)
    assert r1.status_code == 201 and r2.status_code == 201
    assert r1.json()["changeset"]["id"] == r2.json()["changeset"]["id"]
    assert r2.headers.get("Idempotent-Replay") == "true"
    listing = env.client.get(f"/api/v1/targets/{t['id']}/changesets", headers=env.headers).json()["items"]
    assert len(listing) == 1

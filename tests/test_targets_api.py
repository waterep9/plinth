"""目标库治理、漂移检测、鉴权/作用域/限流/请求体上限的 HTTP 测试。"""

from __future__ import annotations

import os
from typing import Any

from conftest import make_env
from helpers import create_target, target_path, target_sql


def test_register_list_get_target(env: Any) -> None:
    t = create_target(env, "shop-orders", note="订单库")
    assert t["id"].startswith("t_")
    assert t["name"] == "shop-orders"
    assert t["baseline_fingerprint"] == t["expected_fingerprint"] == t["observed_fingerprint"]
    assert t["drifted"] is False
    assert t["note"] == "订单库"
    assert os.path.exists(target_path(env, t["id"]))

    listing = env.client.get("/api/v1/targets", headers=env.headers).json()
    assert [x["id"] for x in listing["items"]] == [t["id"]]

    detail = env.client.get(f"/api/v1/targets/{t['id']}", headers=env.headers)
    assert detail.status_code == 200
    body = detail.json()
    assert body["target"]["id"] == t["id"]
    assert body["schema"]["tables"] == {}
    assert body["drift"]["drifted"] is False
    assert body["drift"]["diff"]["identical"] is True

    schema_resp = env.client.get(f"/api/v1/targets/{t['id']}/schema", headers=env.headers).json()
    assert schema_resp["fingerprint"] == t["baseline_fingerprint"]
    assert schema_resp["tables"] == {}


def test_register_target_validation(env: Any) -> None:
    r = env.client.post("/api/v1/targets", json={"name": "x"}, headers=env.headers)
    assert r.status_code == 400
    assert r.json()["error"] == "invalid_name"

    r = env.client.post("/api/v1/targets", json={"name": "bad name!"}, headers=env.headers)
    assert r.status_code == 400

    create_target(env, "dup")
    r = env.client.post("/api/v1/targets", json={"name": "dup"}, headers=env.headers)
    assert r.status_code == 409
    assert r.json()["error"] == "target_name_taken"

    r = env.client.post("/api/v1/targets", json={"name": "ok-1", "note": "x" * 201}, headers=env.headers)
    assert r.status_code == 400
    assert r.json()["error"] == "invalid_note"


def test_unknown_target_is_404(env: Any) -> None:
    for path in ("/api/v1/targets/t_nope", "/api/v1/targets/t_nope/schema",
                 "/api/v1/targets/t_nope/drift"):
        r = env.client.get(path, headers=env.headers)
        assert r.status_code == 404, path
        assert r.json()["error"] == "target_not_found"


def test_strict_models_reject_unknown_fields_and_wrong_types(env: Any) -> None:
    r = env.client.post("/api/v1/targets", json={"name": "abc", "unknown": 1}, headers=env.headers)
    assert r.status_code == 400
    assert r.json()["error"] == "invalid_request"
    r = env.client.post("/api/v1/targets", json={"name": 123}, headers=env.headers)
    assert r.status_code == 400
    r = env.client.post("/api/v1/admin/tick", json={"max_jobs": "1"}, headers=env.headers)
    assert r.status_code == 400
    r = env.client.post("/api/v1/admin/tick", json={"max_jobs": 99}, headers=env.headers)
    assert r.status_code == 400
    r = env.client.post("/api/v1/admin/tick", json={"max_jobs": -1}, headers=env.headers)
    assert r.status_code == 400


def test_auth_missing_invalid_and_scopes(env: Any) -> None:
    r = env.client.get("/api/v1/targets")
    assert r.status_code == 401
    assert r.json()["error"] == "unauthorized"
    r = env.client.get("/api/v1/targets", headers={"X-API-Key": "pl_12345678.nope"})
    assert r.status_code == 401
    assert r.json()["error"] == "invalid_token"

    bearer = env.actor("bearer-user", ["read"])
    r = env.client.get("/api/v1/targets", headers={"Authorization": f"Bearer {bearer['token']}"})
    assert r.status_code == 200

    viewer = env.actor("viewer", ["read"])
    r = env.client.post("/api/v1/targets", json={"name": "nope"}, headers=viewer["headers"])
    assert r.status_code == 403
    assert r.json()["error"] == "insufficient_scope"

    metrics_only = env.actor("metrics", ["metrics"])
    r = env.client.get("/api/v1/overview", headers=metrics_only["headers"])
    assert r.status_code == 403
    r = env.client.get("/metrics", headers=metrics_only["headers"])
    assert r.status_code == 200
    r = env.client.get("/metrics")
    assert r.status_code == 401

    auditor = env.actor("auditor", ["audit"])
    r = env.client.post("/api/v1/targets", json={"name": "nope"}, headers=auditor["headers"])
    assert r.status_code == 403
    assert env.engine.metrics.get("plinth_auth_failures_total") >= 2


def test_drift_detection_check_and_adopt(env: Any) -> None:
    t = create_target(env, "inventory")
    tid = t["id"]
    target_sql(env, tid, 'CREATE TABLE "stock" ("id" INTEGER PRIMARY KEY, "sku" TEXT NOT NULL)')

    # 外部改表前：实时计算不漂移
    r = env.client.get(f"/api/v1/targets/{tid}/drift", headers=env.headers).json()
    assert r["drifted"] is True  # 基线是空库，stock 是外部建的

    r = env.client.post(f"/api/v1/targets/{tid}/drift/adopt", headers=env.headers)
    assert r.status_code == 200, r.text
    adopted = r.json()
    assert adopted["adopted_diff"]["tables_added"] == ["stock"]
    assert adopted["target"]["drifted"] is False
    assert adopted["target"]["expected_fingerprint"] == adopted["target"]["observed_fingerprint"]

    # 再采纳一次：无漂移 → 409
    r = env.client.post(f"/api/v1/targets/{tid}/drift/adopt", headers=env.headers)
    assert r.status_code == 409
    assert r.json()["error"] == "no_drift"

    # 外部再加列 + 新表 → 漂移
    target_sql(env, tid, 'ALTER TABLE "stock" ADD COLUMN "manual_hotfix" TEXT')
    target_sql(env, tid, 'CREATE TABLE "temp_cleanup" ("id" INTEGER PRIMARY KEY)')

    cached = env.client.get(f"/api/v1/targets/{tid}", headers=env.headers).json()
    assert cached["target"]["drifted"] is False  # 未检查前缓存还是旧值
    live = env.client.get(f"/api/v1/targets/{tid}/drift", headers=env.headers).json()
    assert live["drifted"] is True
    assert live["diff"]["tables_added"] == ["temp_cleanup"]
    assert live["diff"]["tables_changed"][0]["table"] == "stock"
    assert live["diff"]["tables_changed"][0]["columns_added"] == ["manual_hotfix"]

    checked = env.client.post(f"/api/v1/targets/{tid}/drift/check", headers=env.headers)
    assert checked.status_code == 200
    data = checked.json()
    assert data["drifted"] is True
    assert data["diff"]["identical"] is False

    cached = env.client.get(f"/api/v1/targets/{tid}", headers=env.headers).json()
    assert cached["target"]["drifted"] is True
    assert cached["target"]["drift_detail"]["tables_added"] == ["temp_cleanup"]

    adopt = env.client.post(f"/api/v1/targets/{tid}/drift/adopt", headers=env.headers).json()
    assert adopt["target"]["drifted"] is False
    assert adopt["adopted_diff"]["tables_added"] == ["temp_cleanup"]

    audit = env.client.get("/api/v1/audit?action=drift.adopted", headers=env.headers).json()
    assert audit["total"] >= 1
    actions = [a["action"] for a in env.client.get("/api/v1/audit", headers=env.headers).json()["items"]]
    assert "target.drift_checked" in actions and "target.registered" in actions


def test_target_missing_file_maps_to_409(env: Any) -> None:
    t = create_target(env, "ghost")
    path = target_path(env, t["id"])
    os.rename(path, path + ".moved")
    r = env.client.get(f"/api/v1/targets/{t['id']}", headers=env.headers)
    assert r.status_code == 409
    assert r.json()["error"] == "target_missing"


def test_key_management_lifecycle(env: Any) -> None:
    created = env.actor("reader", ["read"])
    listing = env.client.get("/api/v1/keys", headers=env.headers).json()
    ids = [k["id"] for k in listing["items"]]
    assert created["id"] in ids
    assert all("hash" not in k and "token" not in k for k in listing["items"])

    r = env.client.post("/api/v1/keys", json={"name": "bad", "scopes": ["nope"]}, headers=env.headers)
    assert r.status_code == 400
    r = env.client.post("/api/v1/keys", json={"name": "", "scopes": ["read"]}, headers=env.headers)
    assert r.status_code == 400

    r = env.client.post(f"/api/v1/keys/{created['id']}/disable", headers=env.headers)
    assert r.status_code == 200
    assert r.json()["key"]["disabled"] is True
    r = env.client.get("/api/v1/targets", headers=created["headers"])
    assert r.status_code == 401

    r = env.client.post(f"/api/v1/keys/{created['id']}/disable", headers=env.headers)
    assert r.status_code == 409
    r = env.client.post("/api/v1/keys/k_nope/disable", headers=env.headers)
    assert r.status_code == 404
    # 不能停用自己
    r = env.client.post("/api/v1/keys/k_bootstrap/disable", headers=env.headers)
    assert r.status_code == 403
    assert r.json()["error"] == "cannot_disable_self"

    # 通配符 Key
    r = env.client.post("/api/v1/keys", json={"name": "root", "scopes": ["read", "*"]}, headers=env.headers)
    assert r.status_code == 201
    assert r.json()["key"]["scopes"] == ["*"]


def test_body_limit_returns_413(tmp_path: Any) -> None:
    with make_env(tmp_path, max_body_bytes=160) as env:
        payload = {"name": "big-target", "note": "x" * 400}
        r = env.client.post("/api/v1/targets", json=payload, headers=env.headers)
        assert r.status_code == 413
        assert r.json()["error"] == "payload_too_large"
        # 正常小请求仍可用
        r = env.client.post("/api/v1/targets", json={"name": "ok-target"}, headers=env.headers)
        assert r.status_code == 201


def test_rate_limit_returns_429_with_retry_after(tmp_path: Any) -> None:
    with make_env(tmp_path, rate_capacity=2.0, rate_refill=0.0001) as env:
        other = env.actor("other", ["read"])  # 管理员桶用掉 1 个
        assert env.client.get("/api/v1/overview", headers=env.headers).status_code == 200
        r = env.client.get("/api/v1/overview", headers=env.headers)
        assert r.status_code == 429
        assert r.json()["error"] == "rate_limited"
        assert int(r.headers["Retry-After"]) >= 1
        # 另一把 Key 有自己的桶
        assert env.client.get("/api/v1/overview", headers=other["headers"]).status_code == 200
        assert env.client.get("/api/v1/overview", headers=other["headers"]).status_code == 200
        assert env.client.get("/api/v1/overview", headers=other["headers"]).status_code == 429
    assert env.engine.metrics.get("plinth_rate_limited_total") == 2.0


def test_register_target_idempotency_replay(env: Any) -> None:
    headers = {**env.headers, "Idempotency-Key": "reg-1"}
    r1 = env.client.post("/api/v1/targets", json={"name": "idem-target"}, headers=headers)
    assert r1.status_code == 201
    assert "Idempotent-Replay" not in r1.headers
    r2 = env.client.post("/api/v1/targets", json={"name": "idem-target"}, headers=headers)
    assert r2.status_code == 201
    assert r2.headers.get("Idempotent-Replay") == "true"
    assert r2.json()["target"]["id"] == r1.json()["target"]["id"]
    # 同键异体 → 409
    r3 = env.client.post("/api/v1/targets", json={"name": "other-name"}, headers=headers)
    assert r3.status_code == 409
    assert r3.json()["error"] == "idempotency_conflict"
    targets = env.client.get("/api/v1/targets", headers=env.headers).json()["items"]
    assert [t["name"] for t in targets] == ["idem-target"]
    # 同键同体但不同路径 → 409
    t_id = r1.json()["target"]["id"]
    r4 = env.client.post(f"/api/v1/targets/{t_id}/drift/check", headers=headers)
    assert r4.status_code == 409
    assert r4.json()["error"] == "idempotency_conflict"
    # 超长键 → 400
    r5 = env.client.post("/api/v1/targets", json={"name": "long-key-target"},
                         headers={**env.headers, "Idempotency-Key": "x" * 200})
    assert r5.status_code == 400
    assert r5.json()["error"] == "invalid_idempotency_key"

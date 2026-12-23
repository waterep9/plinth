"""Plinth 端到端场景演练（经 HTTP API + 直接访问目标 SQLite 文件模拟外部改表/定时取消）。

前置：用独立空库启动服务（关闭后台 worker，由脚本调用 /admin/tick 精确驱动；
为验证限流需调低单 Key 桶容量与补充速率）：

    export PLINTH_DB=D:/tmp/plinth-sc/plinth.db
    export PLINTH_TARGETS_DIR=D:/tmp/plinth-sc/targets
    export PLINTH_WORKERS=0
    export PLINTH_RATE_CAPACITY=300 PLINTH_RATE_REFILL=1
    .venv/Scripts/python.exe -m plinth.cli serve --port 8092

运行：

    .venv/Scripts/python.exe scripts/scenarios.py \
        --base-url http://127.0.0.1:8092 \
        --token-file D:/tmp/plinth-sc/plinth.token \
        --targets-dir D:/tmp/plinth-sc/targets

脚本自建全部目标库、API Key 与变更集，不依赖 seed；所有断言累计到结尾汇总。
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import sys
import threading
import time
from pathlib import Path
from typing import Any

import httpx


class Runner:
    def __init__(self, base_url: str, admin_token: str, targets_dir: str) -> None:
        self.client = httpx.Client(base_url=base_url.rstrip("/"), timeout=30.0, trust_env=False)
        self.admin = {"X-API-Key": admin_token}
        self.targets_dir = targets_dir
        self.results: list[dict[str, Any]] = []
        self.scenario = "-"
        self.seq = 0

    # ---------- 断言/报告 ----------
    def scen(self, name: str) -> None:
        self.scenario = name
        print(f"\n▶ {name}")

    def check(self, label: str, cond: bool, detail: Any = "") -> bool:
        ok = bool(cond)
        self.results.append({"scenario": self.scenario, "label": label, "ok": ok,
                             "detail": "" if ok else str(detail)})
        print(f"  [{'PASS' if ok else 'FAIL'}] {label}" + ("" if ok else f"  -> {detail}"))
        return ok

    # ---------- 基础请求 ----------
    def req(self, method: str, path: str, *, json_body: Any = None, headers: dict[str, str] | None = None,
            params: dict[str, Any] | None = None) -> httpx.Response:
        return self.client.request(method, path, json=json_body, headers=headers or {}, params=params)

    def ok_json(self, method: str, path: str, *, json_body: Any = None,
                headers: dict[str, str] | None = None, params: dict[str, Any] | None = None,
                expect: int = 200) -> dict[str, Any]:
        r = self.req(method, path, json_body=json_body, headers=headers, params=params)
        if r.status_code != expect:
            raise RuntimeError(f"{method} {path} -> {r.status_code} {r.text[:400]}")
        return r.json()

    def mkkey(self, name: str, scopes: list[str]) -> dict[str, str]:
        data = self.ok_json("POST", "/api/v1/keys", json_body={"name": name, "scopes": scopes},
                            headers=self.admin, expect=201)
        return {"X-API-Key": data["token"]}

    def new_target(self, name: str, note: str = "") -> str:
        data = self.ok_json("POST", "/api/v1/targets", json_body={"name": name, "note": note},
                            headers=self.admin, expect=201)
        return data["target"]["id"]

    def publish(self, tid: str, steps: list[dict[str, Any]], *, title: str = "change",
                allow: bool = False, headers: dict[str, str] | None = None,
                expect: int = 201) -> httpx.Response:
        return self.req("POST", f"/api/v1/targets/{tid}/changesets",
                        json_body={"title": title, "description": "", "steps": steps,
                                   "allow_destructive": allow},
                        headers=headers or self.ops)

    def release(self, tid: str, cs_id: str, *, headers: dict[str, str] | None = None,
                expect: int = 201) -> httpx.Response:
        return self.req("POST", f"/api/v1/targets/{tid}/releases",
                        json_body={"changeset_id": cs_id, "note": ""},
                        headers=headers or self.ops)

    def get_release(self, rid: str) -> dict[str, Any]:
        return self.ok_json("GET", f"/api/v1/releases/{rid}", headers=self.ops)["release"]

    def tick(self, max_jobs: int = 1) -> dict[str, Any]:
        return self.ok_json("POST", "/api/v1/admin/tick", json_body={"max_jobs": max_jobs},
                            headers=self.admin)

    def drive(self, rid: str, max_ticks: int = 20) -> dict[str, Any]:
        for _ in range(max_ticks):
            r = self.get_release(rid)
            if r["state"] in ("succeeded", "failed", "cancelled", "rolled_back", "rollback_failed",
                              "rejected"):
                return r
            res = self.tick(1)
            if not res["processed"] and res["remaining"] == 0:
                break
        return self.get_release(rid)

    def run_release(self, tid: str, steps: list[dict[str, Any]], *, title: str = "change",
                    allow: bool = False) -> dict[str, Any]:
        pub = self.publish(tid, steps, title=title, allow=allow)
        pub.raise_for_status()
        cs = pub.json()["changeset"]
        rel = self.release(tid, cs["id"])
        rel.raise_for_status()
        rid = rel.json()["release"]["id"]
        appr = self.ok_json("POST", f"/api/v1/releases/{rid}/approve", headers=self.appr)
        assert appr["release"]["state"] == "queued", appr
        return self.drive(rid)

    def db_path(self, tid: str) -> str:
        detail = self.ok_json("GET", f"/api/v1/targets/{tid}", headers=self.ops)
        return os.path.join(self.targets_dir, detail["target"]["file_name"])

    def target_sql(self, tid: str, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
        conn = sqlite3.connect(self.db_path(tid))
        try:
            rows = conn.execute(sql, params).fetchall()
            conn.commit()
            return rows
        finally:
            conn.close()

    def target_exec(self, tid: str, sql: str, params: tuple[Any, ...] = ()) -> None:
        conn = sqlite3.connect(self.db_path(tid))
        try:
            conn.execute(sql, params)
            conn.commit()
        finally:
            conn.close()

    def columns(self, tid: str, table: str) -> list[str]:
        return [r[1] for r in self.target_sql(tid, f'PRAGMA table_info("{table}")')]

    def indexes(self, tid: str) -> list[str]:
        rows = self.target_sql(
            tid, "SELECT name FROM sqlite_master WHERE type='index' "
                 "AND name NOT LIKE 'sqlite_autoindex_%' ORDER BY name")
        return [r[0] for r in rows]

    def backfills(self, tid: str) -> list[dict[str, Any]]:
        return self.ok_json("GET", "/api/v1/backfills", params={"target_id": tid},
                            headers=self.ops)["items"]


def create_base_steps(table: str, extra_columns: list[dict[str, Any]] | None = None,
                      user_pk: bool = True) -> dict[str, Any]:
    cols: list[dict[str, Any]] = []
    if user_pk:
        cols.append({"name": "id", "type": "INTEGER", "primary_key": True})
    cols.extend([
        {"name": "name", "type": "TEXT", "not_null": True},
        {"name": "state", "type": "TEXT"},
    ])
    cols.extend(extra_columns or [])
    return {"op": "create_table", "table": table, "columns": cols}


def run(base_url: str, token_file: str, targets_dir: str, token: str = "") -> int:
    if not token:
        token = Path(token_file).read_text(encoding="utf-8").strip()
    R = Runner(base_url, token, targets_dir)
    R.ops = R.mkkey("sc-ops", ["read", "write"])
    R.appr = R.mkkey("sc-approver", ["read", "approve"])
    R.aud = R.mkkey("sc-auditor", ["read", "audit"])

    # =====================================================================
    # s01 请求校验、静态护栏与破坏性 opt-in
    # =====================================================================
    R.scen("s01 请求校验与静态护栏")
    r = R.req("GET", "/api/v1/overview")
    R.check("无 API Key 返回 401", r.status_code == 401 and r.json()["error"] == "unauthorized", r.text)
    r = R.req("GET", "/api/v1/overview", headers={"X-API-Key": "pl_deadbeef.wrong"})
    R.check("伪造 Key 返回 401 invalid_token", r.status_code == 401 and r.json()["error"] == "invalid_token", r.text)
    r = R.req("GET", "/api/v1/keys", headers=R.ops)
    R.check("非 admin 作用域访问 Key 管理返回 403",
            r.status_code == 403 and r.json()["error"] == "insufficient_scope", r.text)
    r = R.req("POST", "/api/v1/targets", json_body={"name": "bad target!", "note": ""}, headers=R.ops)
    R.check("非法目标名返回 400 invalid_name", r.status_code == 400 and r.json()["error"] == "invalid_name", r.text)
    r = R.req("POST", "/api/v1/targets", json_body={"name": "sc-lint-db", "extra": 1}, headers=R.ops)
    R.check("严格模型拒绝未知字段 400", r.status_code == 400 and r.json()["error"] == "invalid_request", r.text)

    lt = R.new_target("sc-lint-db", "静态护栏演练")
    r = R.req("POST", f"/api/v1/targets/{lt}/changesets/lint",
              json_body={"steps": [{"op": "add_column", "table": "missing",
                                    "column": {"name": "x", "type": "TEXT"}}]}, headers=R.ops)
    data = r.json()
    codes = {f["code"] for f in data["findings"]}
    R.check("对不存在表加列被阻断 E_TABLE_MISSING", data["ok"] is False and "E_TABLE_MISSING" in codes, data)
    r = R.req("POST", f"/api/v1/targets/{lt}/changesets/lint",
              json_body={"steps": [{"op": "create_table", "table": "nopk",
                                    "columns": [{"name": "v", "type": "TEXT"}]}]}, headers=R.ops)
    data = r.json()
    codes = {f["code"] for f in data["findings"]}
    R.check("无主键建表产生告警 W_TABLE_WITHOUT_PRIMARY_KEY",
            data["ok"] is True and "W_TABLE_WITHOUT_PRIMARY_KEY" in codes, data)
    r = R.req("POST", f"/api/v1/targets/{lt}/changesets/lint",
              json_body={"steps": [
                  {"op": "create_table", "table": "raw", "columns": [
                      {"name": "id", "type": "INTEGER", "primary_key": True},
                      {"name": "code", "type": "TEXT"}]},
                  {"op": "backfill", "table": "raw", "key_column": "code",
                   "set": {"code": "'x'"}, "where": "code IS NULL", "batch_size": 1500},
              ]}, headers=R.ops)
    data = r.json()
    codes = {f["code"] for f in data["findings"]}
    R.check("无索引键/大批量/无 verify 回填给出三条告警",
            {"W_BACKFILL_UNINDEXED_KEY", "W_BACKFILL_NULLABLE_KEY", "W_LARGE_BATCH",
             "W_BACKFILL_NO_VERIFY"} <= codes, sorted(codes))
    drop_plan = [{"op": "create_table", "table": "tmpdrop", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True}]},
        {"op": "drop_table", "table": "tmpdrop"}]
    r = R.req("POST", f"/api/v1/targets/{lt}/changesets/lint",
              json_body={"steps": drop_plan}, headers=R.ops)
    codes = {f["code"] for f in r.json()["findings"]}
    R.check("未 opt-in 的破坏性步骤被阻断 E_DESTRUCTIVE_NOT_ALLOWED",
            "E_DESTRUCTIVE_NOT_ALLOWED" in codes, sorted(codes))
    r = R.req("POST", f"/api/v1/targets/{lt}/changesets/lint",
              json_body={"steps": drop_plan, "allow_destructive": True}, headers=R.ops)
    data = r.json()
    codes = {f["code"] for f in data["findings"]}
    R.check("opt-in 后破坏性步骤降级为 info 提示 I_DESTRUCTIVE_ALLOWED",
            "I_DESTRUCTIVE_ALLOWED" in codes and "E_DESTRUCTIVE_NOT_ALLOWED" not in codes, sorted(codes))
    r = R.req("POST", f"/api/v1/targets/{lt}/changesets",
              json_body={"title": "空计划", "steps": []}, headers=R.ops)
    R.check("空步骤变更集被护栏拒绝 422 lint_failed",
            r.status_code == 422 and r.json()["error"] == "lint_failed", r.text)
    r = R.req("POST", f"/api/v1/targets/{lt}/changesets",
              json_body={"title": "坏步骤", "steps": [{"op": "create_table", "table": "t",
                                                       "columns": [], "bogus": 1}]}, headers=R.ops)
    R.check("步骤未知字段返回 422 invalid_step", r.status_code == 422 and r.json()["error"] == "invalid_step", r.text)

    # =====================================================================
    # s02 不可变变更集、版本递增与幂等键
    # =====================================================================
    R.scen("s02 变更集版本与幂等")
    cs1 = R.publish(lt, [create_base_steps("items")], title="初始建表").json()["changeset"]
    cs2 = R.publish(lt, [create_base_steps("items2")], title="建第二张表").json()["changeset"]
    R.check("版本按目标递增 1 → 2", cs1["version"] == 1 and cs2["version"] == 2, (cs1["version"], cs2["version"]))
    got = R.ok_json("GET", f"/api/v1/changesets/{cs1['id']}", headers=R.ops)["changeset"]
    R.check("已发布变更集内容不可变且 checksum 稳定",
            got["checksum"] == cs1["checksum"] and got["steps"][0]["key"] == "s01", got)
    r = R.req("POST", "/api/v1/targets", headers={**R.ops, "Idempotency-Key": "sc-idem-target"},
              json_body={"name": "sc-idem-db", "note": "幂等创建"})
    first = r.json()
    R.check("幂等键首次创建目标库 201", r.status_code == 201, r.text)
    r2 = R.req("POST", "/api/v1/targets", headers={**R.ops, "Idempotency-Key": "sc-idem-target"},
               json_body={"name": "sc-idem-db", "note": "幂等创建"})
    R.check("同键同体重放返回同一目标且带 Idempotent-Replay 头",
            r2.status_code == 201 and r2.json()["target"]["id"] == first["target"]["id"]
            and r2.headers.get("Idempotent-Replay") == "true", (r2.status_code, r2.headers, r2.text))
    r3 = R.req("POST", "/api/v1/targets", headers={**R.ops, "Idempotency-Key": "sc-idem-target"},
               json_body={"name": "sc-idem-other", "note": "不同请求体"})
    R.check("同键异体返回 409 idempotency_conflict",
            r3.status_code == 409 and r3.json()["error"] == "idempotency_conflict", r3.text)
    r4 = R.req("POST", "/api/v1/targets", headers={**R.ops, "Idempotency-Key": "k" * 129},
               json_body={"name": "sc-bad-idem"})
    R.check("超长幂等键返回 400 invalid_idempotency_key",
            r4.status_code == 400 and r4.json()["error"] == "invalid_idempotency_key", r4.text)

    # =====================================================================
    # s03 两阶段审批、职责分离、单活跃发布单、驳回与取消
    # =====================================================================
    R.scen("s03 审批流与职责分离")
    base = R.run_release(lt, [create_base_steps("items"), create_base_steps("base_tbl")],
                         title="基线建表")
    R.check("基线发布成功并写入 expected 指纹", base["state"] == "succeeded", base.get("error"))
    st = R.new_target("sc-self-db", "自审批禁令演练")
    R.run_release(st, [create_base_steps("t")], title="基线")
    cs_self = R.publish(st, [{"op": "add_column", "table": "t",
                              "column": {"name": "z", "type": "TEXT"}}],
                        title="管理员提交", headers=R.admin).json()["changeset"]
    rel_self = R.release(st, cs_self["id"], headers=R.admin).json()["release"]
    r = R.req("POST", f"/api/v1/releases/{rel_self['id']}/approve", headers=R.admin)
    R.check("即使拥有 approve 作用域，提交人自审批也返回 403 self_approval_forbidden",
            r.status_code == 403 and r.json()["error"] == "self_approval_forbidden", r.text)
    R.ok_json("POST", f"/api/v1/releases/{rel_self['id']}/cancel", headers=R.admin)
    cs_x = R.publish(lt, [{"op": "add_column", "table": "items",
                           "column": {"name": "x", "type": "TEXT"}}], title="加列 x").json()["changeset"]
    rel_x = R.release(lt, cs_x["id"]).json()["release"]
    R.check("建单进入 pending_approval 且未生成作业",
            rel_x["state"] == "pending_approval" and rel_x["job"] is None, rel_x["state"])
    r = R.req("POST", f"/api/v1/releases/{rel_x['id']}/approve", headers=R.ops)
    R.check("提交人无 approve 作用域返回 403 insufficient_scope",
            r.status_code == 403 and r.json()["error"] == "insufficient_scope", r.text)
    r = R.req("POST", f"/api/v1/releases/{rel_x['id']}/approve", headers=R.aud)
    R.check("无 approve 作用域审批返回 403 insufficient_scope",
            r.status_code == 403 and r.json()["error"] == "insufficient_scope", r.text)
    approved = R.ok_json("POST", f"/api/v1/releases/{rel_x['id']}/approve", headers=R.appr)["release"]
    R.check("审批人通过后进入 queued 且异步入队 job",
            approved["state"] == "queued" and approved["job"]["state"] == "queued", approved.get("job"))
    r = R.req("POST", f"/api/v1/releases/{rel_x['id']}/approve", headers=R.appr)
    R.check("重复审批返回 409 invalid_state", r.status_code == 409 and r.json()["error"] == "invalid_state", r.text)
    cs_y = R.publish(lt, [{"op": "add_column", "table": "items",
                           "column": {"name": "y", "type": "TEXT"}}], title="加列 y").json()["changeset"]
    r = R.req("POST", f"/api/v1/targets/{lt}/releases",
              json_body={"changeset_id": cs_y["id"], "note": ""}, headers=R.ops)
    R.check("同目标已有活跃发布单时返回 409 target_busy 并给出冲突单号",
            r.status_code == 409 and r.json()["error"] == "target_busy"
            and r.json().get("active_release_id") == rel_x["id"], r.text)
    done_x = R.drive(rel_x["id"])
    R.check("审批后的作业被 tick 推进到 succeeded 并应用加列",
            done_x["state"] == "succeeded" and "x" in R.columns(lt, "items") and "y" not in R.columns(lt, "items"),
            done_x.get("error"))

    tg = R.new_target("sc-approval-db", "驳回与取消演练")
    R.run_release(tg, [create_base_steps("t1")], title="基线")
    cs_r1 = R.publish(tg, [{"op": "add_column", "table": "t1",
                            "column": {"name": "z", "type": "TEXT"}}], title="将被驳回").json()["changeset"]
    rel_r1 = R.release(tg, cs_r1["id"]).json()["release"]
    rejected = R.ok_json("POST", f"/api/v1/releases/{rel_r1['id']}/reject",
                         json_body={"reason": "未评估锁表时长"}, headers=R.appr)["release"]
    R.check("驳回后终态 rejected 且记录原因",
            rejected["state"] == "rejected" and rejected["rejected_reason"] == "未评估锁表时长", rejected["state"])
    r = R.req("POST", f"/api/v1/releases/{rel_r1['id']}/approve", headers=R.appr)
    R.check("已驳回发布单不能审批 409 invalid_state", r.status_code == 409, r.text)
    cs_r2 = R.publish(tg, [{"op": "add_column", "table": "t1",
                            "column": {"name": "z", "type": "TEXT"}}], title="将被取消").json()["changeset"]
    rel_r2 = R.release(tg, cs_r2["id"]).json()["release"]
    R.ok_json("POST", f"/api/v1/releases/{rel_r2['id']}/approve", headers=R.appr)
    cancelled = R.ok_json("POST", f"/api/v1/releases/{rel_r2['id']}/cancel", headers=R.ops)
    R.check("queued 阶段取消立即进入 cancelled 并作废队列作业",
            cancelled["release"]["state"] == "cancelled" and cancelled["release"]["job"]["state"] == "cancelled",
            cancelled["release"].get("job"))
    tick_after_cancel = R.tick(1)
    R.check("被取消的作业不会被再次执行", not tick_after_cancel["processed"], tick_after_cancel)

    # =====================================================================
    # s04 expand-contract 全流程：加列 → 分批回填 → 契约校验 → 索引 → 破坏性收缩
    # =====================================================================
    R.scen("s04 expand-contract 全流程")
    shop = R.new_target("sc-shop-db", "订单扩展")
    base_shop = R.run_release(shop, [create_base_steps("customers"), create_base_steps("orders")],
                              title="初始化订单库")
    R.check("包含多个 create_table 的基线发布一次作业内完成", base_shop["state"] == "succeeded", base_shop.get("error"))
    R.target_exec(shop, "INSERT INTO customers(id,name,state) VALUES (1,'a','ok')")
    R.target_exec(shop, "ALTER TABLE orders ADD COLUMN legacy_code TEXT")
    conn = sqlite3.connect(R.db_path(shop))
    try:
        conn.executemany(
            "INSERT INTO orders(id, name, state, legacy_code) VALUES (?, ?, ?, ?)",
            [(i, f"order-{i}", "paid" if i % 2 else "pending", f"LEG-{i:03d}") for i in range(1, 121)],
        )
        conn.commit()
    finally:
        conn.close()
    drift_before = R.ok_json("GET", f"/api/v1/targets/{shop}/drift", headers=R.ops)["diff"]
    R.check("外部加列未被采纳前被识别为漂移", drift_before["identical"] is False, drift_before)
    # 把外部 legacy_code 采纳为期望，避免后续发布被漂移门禁拦截
    adopt0 = R.ok_json("POST", f"/api/v1/targets/{shop}/drift/adopt", headers=R.ops)
    R.check("采纳现状后期望指纹与现场一致",
            adopt0["target"]["expected_fingerprint"] == R.ok_json(
                "GET", f"/api/v1/targets/{shop}", headers=R.ops)["schema"]["fingerprint"], adopt0)

    expand = R.run_release(shop, [
        {"op": "add_column", "table": "orders", "column": {"name": "channel", "type": "TEXT"}},
        {"op": "backfill", "key": "bf_channel", "table": "orders", "key_column": "id",
         "set": {"channel": "'legacy'"}, "where": "channel IS NULL", "batch_size": 25},
        {"op": "verify", "key": "verify_channel", "table": "orders",
         "check": "zero_rows", "condition": "channel IS NULL"},
        {"op": "create_index", "key": "idx_channel", "table": "orders",
         "name": "idx_orders_channel", "columns": ["channel"]},
    ], title="订单渠道扩展")
    R.check("扩展发布 succeeded", expand["state"] == "succeeded", expand.get("error"))
    bf = R.backfills(shop)
    R.check("回填按 keyset 分 5 批完成（batch=25 × 120 行）",
            len(bf) == 1 and bf[0]["state"] == "completed" and bf[0]["batches"] == 5
            and bf[0]["rows_scanned"] == 120 and bf[0]["rows_changed"] == 120 and bf[0]["last_key"] == 120, bf)
    nulls = R.target_sql(shop, "SELECT COUNT(*) FROM orders WHERE channel IS NULL")[0][0]
    changed = R.target_sql(shop, "SELECT COUNT(*) FROM orders WHERE channel='legacy'")[0][0]
    R.check("回填覆盖全部 120 行且无遗漏", nulls == 0 and changed == 120, (nulls, changed))
    R.check("create_index 生效", "idx_orders_channel" in R.indexes(shop), R.indexes(shop))
    steps_of_expand = {s["step_key"]: s for s in expand["steps"]}
    R.check("回填步骤记录 checkpoint 与批次数", steps_of_expand["bf_channel"]["detail"]["batches"] == 5,
            steps_of_expand["bf_channel"]["detail"])

    bad_contract = R.publish(shop, [{"op": "drop_column", "table": "orders", "column": "legacy_code"}],
                             title="收缩遗留列（未 opt-in）")
    R.check("破坏性收缩未显式允许返回 422 lint_failed 且列出阻断码",
            bad_contract.status_code == 422 and bad_contract.json()["error"] == "lint_failed"
            and any(f["code"] == "E_DESTRUCTIVE_NOT_ALLOWED" for f in bad_contract.json()["findings"]),
            bad_contract.text[:300])
    contract = R.run_release(shop, [{"op": "drop_column", "key": "drop_legacy", "table": "orders",
                                     "column": "legacy_code"}],
                             title="收缩遗留列 legacy_code", allow=True)
    R.check("显式 opt-in 的破坏性收缩执行成功", contract["state"] == "succeeded", contract.get("error"))
    R.check("legacy_code 已移除且业务行保持 120",
            "legacy_code" not in R.columns(shop, "orders")
            and R.target_sql(shop, "SELECT COUNT(*) FROM orders")[0][0] == 120,
            R.columns(shop, "orders"))
    R.check("破坏性步骤标记已生效（already_applied=false）且记入审计",
            contract["steps"][0]["detail"].get("already_applied") is False
            and contract["steps"][0]["detail"].get("column") == "legacy_code",
            contract["steps"][0])

    # =====================================================================
    # s05 契约门禁失败与恢复计划
    # =====================================================================
    R.scen("s05 契约校验失败与恢复计划")
    ev = R.new_target("sc-events-db", "事件回填")
    R.run_release(ev, [create_base_steps("events")], title="事件表")
    conn = sqlite3.connect(R.db_path(ev))
    try:
        conn.executemany(
            "INSERT INTO events(id, name, state) VALUES (?, ?, ?)",
            [(i, "click" if i % 2 else "view", "new") for i in range(1, 61)],
        )
        conn.commit()
    finally:
        conn.close()
    # 为使回填谓词有目标列，先加一列 note
    R.run_release(ev, [{"op": "add_column", "table": "events",
                        "column": {"name": "note", "type": "TEXT"}}], title="加 note 列")
    failed = R.run_release(ev, [
        {"op": "backfill", "key": "bf_click", "table": "events", "key_column": "id",
         "set": {"note": "'click-ok'"}, "where": "note IS NULL AND state = 'new' AND name = 'click'",
         "batch_size": 20, "max_rows": 50},
        {"op": "verify", "key": "verify_notes", "table": "events",
         "check": "zero_rows", "condition": "note IS NULL"},
    ], title="只回填 click 行（遗漏 view 行）")
    R.check("verify 检出遗漏行并使发布 failed/verify_failed",
            failed["state"] == "failed" and failed["error"]["code"] == "verify_failed", failed.get("error"))
    R.check("步骤状态为 succeeded / failed",
            [s["status"] for s in failed["steps"]] == ["succeeded", "failed"],
            [s["status"] for s in failed["steps"]])
    bf_failed = R.backfills(ev)[0]
    R.check("失败前回填已按批落检查点（30 行 / 2 批 / completed）",
            bf_failed["state"] == "completed" and bf_failed["rows_scanned"] == 30
            and bf_failed["batches"] == 2, bf_failed)
    left = R.target_sql(ev, "SELECT COUNT(*) FROM events WHERE note IS NULL")[0][0]
    R.check("verify 拦截时仍有 30 行未补齐", left == 30, left)
    recovery = R.run_release(ev, [
        {"op": "backfill", "key": "bf_rest", "table": "events", "key_column": "id",
         "set": {"note": "'rest'"}, "where": "note IS NULL", "batch_size": 25, "max_rows": 100},
        {"op": "verify", "key": "verify_rest", "table": "events",
         "check": "zero_rows", "condition": "note IS NULL"},
        {"op": "create_index", "table": "events", "name": "idx_events_name", "columns": ["name"]},
    ], title="补齐剩余事件备注并建索引")
    R.check("恢复计划 succeeded", recovery["state"] == "succeeded", recovery.get("error"))
    bf_all = R.backfills(ev)
    R.check("不同谓词生成独立检查点，恢复计划只补齐剩余 30 行",
            len(bf_all) == 2 and min(b["rows_scanned"] for b in bf_all) == 30
            and max(b["rows_scanned"] for b in bf_all) == 30, bf_all)
    R.check("note 无 NULL 且索引建立",
            R.target_sql(ev, "SELECT COUNT(*) FROM events WHERE note IS NULL")[0][0] == 0
            and "idx_events_name" in R.indexes(ev), R.indexes(ev))

    # =====================================================================
    # s06 漂移检测、漂移门禁阻断与采纳
    # =====================================================================
    R.scen("s06 漂移检测与漂移门禁")
    inv = R.new_target("sc-inventory-db", "漂移演练")
    R.run_release(inv, [create_base_steps("stock")], title="库存基线")
    R.target_exec(inv, "INSERT INTO stock(id,name,state) VALUES (1,'sku-1','ok')")
    R.target_exec(inv, "ALTER TABLE stock ADD COLUMN manual_hotfix TEXT")
    R.target_exec(inv, "CREATE TABLE temp_cleanup (id INTEGER PRIMARY KEY)")
    chk = R.ok_json("POST", f"/api/v1/targets/{inv}/drift/check", headers=R.ops)
    R.check("外部改表被 check 检出 drift",
            chk["drifted"] is True
            and "temp_cleanup" in chk["diff"]["tables_added"]
            and "stock" in [c["table"] if isinstance(c, dict) else c for c in chk["diff"]["tables_changed"]],
            chk)
    R.ok_json("POST", f"/api/v1/targets/{inv}/drift/adopt", headers=R.ops)  # 先恢复基线一致
    # 建单时基线钉住现场指纹；审批后、执行前外部加列 → 基线过期被门禁阻断
    cs_track = R.publish(inv, [{"op": "add_column", "table": "stock",
                                "column": {"name": "tracking", "type": "TEXT"}}],
                         title="漂移期加列").json()["changeset"]
    rel_drift = R.release(inv, cs_track["id"]).json()["release"]
    R.target_exec(inv, "ALTER TABLE stock ADD COLUMN shadow TEXT")
    R.ok_json("POST", f"/api/v1/releases/{rel_drift['id']}/approve", headers=R.appr)
    blocked = R.drive(rel_drift["id"])
    R.check("建单后外部改表使基线过期，执行前门禁阻断 drift_detected",
            blocked["state"] == "failed" and blocked["error"]["code"] == "drift_detected"
            and blocked["steps"] == [], blocked.get("error"))
    R.check("门禁拒绝后未执行任何 DDL（tracking 未出现）",
            "tracking" not in R.columns(inv, "stock"), R.columns(inv, "stock"))
    R.check("drift_detected 错误详情包含基线与现场指纹差异",
            blocked["error"]["detail"]["base_fingerprint"] != blocked["error"]["detail"]["live_fingerprint"]
            and "stock" in [c["table"] for c in blocked["error"]["detail"]["diff_vs_expected"]["tables_changed"]],
            blocked["error"].get("detail"))
    adopted = R.ok_json("POST", f"/api/v1/targets/{inv}/drift/adopt", headers=R.ops)
    R.check("采纳漂移后目标不再标记 drifted", adopted["target"]["drifted"] is False, adopted["target"]["drifted"])
    r = R.req("POST", f"/api/v1/targets/{inv}/drift/adopt", headers=R.ops)
    R.check("无漂移时采纳返回 409 no_drift", r.status_code == 409 and r.json()["error"] == "no_drift", r.text)
    after = R.run_release(inv, [{"op": "add_column", "table": "stock",
                                 "column": {"name": "tracking", "type": "TEXT"}}],
                          title="采纳后加列")
    R.check("采纳后新发布可执行成功", after["state"] == "succeeded" and "tracking" in R.columns(inv, "stock"),
            after.get("error"))

    # =====================================================================
    # s07 回滚：force / 不可逆跳过 / 索引反演 / 失败发布单回滚
    # =====================================================================
    R.scen("s07 可验证回滚与索引反演")
    rb = R.new_target("sc-rollback-db", "回滚演练")
    base_rb = R.run_release(rb, [
        create_base_steps("items", extra_columns=[{"name": "legacy", "type": "TEXT"}]),
        {"op": "create_index", "table": "items", "name": "idx_items_state", "columns": ["state"]},
    ], title="回滚基线")
    R.check("回滚基线成功", base_rb["state"] == "succeeded", base_rb.get("error"))
    R.target_exec(rb, "INSERT INTO items(id,name,state,legacy) VALUES (1,'a','s0',NULL)")
    expand_rb = R.run_release(rb, [
        {"op": "add_column", "table": "items", "column": {"name": "tag", "type": "TEXT"}},
        {"op": "backfill", "table": "items", "key_column": "id",
         "set": {"tag": "'hot'"}, "where": "tag IS NULL", "batch_size": 2},
        {"op": "verify", "table": "items", "check": "zero_rows", "condition": "tag IS NULL"},
        {"op": "create_index", "table": "items", "name": "idx_items_tag", "columns": ["tag"]},
    ], title="加 tag 并回填")
    R.check("回滚前扩展发布成功", expand_rb["state"] == "succeeded", expand_rb.get("error"))
    r = R.req("POST", f"/api/v1/releases/{expand_rb['id']}/rollback",
              json_body={"force": False}, headers=R.ops)
    body = r.json()
    R.check("含不可逆步骤时回滚需 force，409 列出 backfill",
            r.status_code == 409 and body["error"] == "irreversible_steps"
            and [s["op"] for s in body["irreversible_steps"]] == ["backfill"], body)
    r = R.req("POST", f"/api/v1/releases/{expand_rb['id']}/rollback",
              json_body={"force": True}, headers=R.ops)
    R.check("force=true 接受回滚请求并进入 rolling_back",
            r.status_code == 200 and r.json()["release"]["state"] == "rolling_back"
            and r.json()["release"]["job"]["kind"] == "rollback", r.text)
    res = R.tick(1)
    rb_done = R.get_release(expand_rb["id"])
    report = rb_done["rollback_report"]
    R.check("回滚作业结果 rolled_back 且发布单状态一致",
            rb_done["state"] == "rolled_back"
            and res["processed"] and res["processed"][0]["result"] == "rolled_back",
            (rb_done["state"], res["processed"]))
    R.check("撤销顺序记录 add_column/verify/create_index，跳过 backfill",
            [u["op"] for u in report["undone"]] == ["add_column", "verify", "create_index"]
            and report["skipped_irreversible"] == [{"step_key": "s02", "op": "backfill", "reason": "irreversible"}],
            report)
    R.check("回滚后 Schema 回到基线（tag 列与 idx_items_tag 消失）",
            R.columns(rb, "items") == ["id", "name", "state", "legacy"]
            and R.indexes(rb) == ["idx_items_state"], (R.columns(rb, "items"), R.indexes(rb)))
    detail_rb = R.ok_json("GET", f"/api/v1/targets/{rb}", headers=R.ops)
    R.check("回滚成功后目标指纹与期望重新一致",
            detail_rb["drift"]["drifted"] is False
            and detail_rb["target"]["expected_fingerprint"] == detail_rb["schema"]["fingerprint"],
            detail_rb["drift"])
    row_count = R.target_sql(rb, "SELECT COUNT(*) FROM items")[0][0]
    R.check("回滚撤销新列后业务行仍保留（仅回填数据随列撤销）",
            row_count == 1 and R.target_sql(rb, "SELECT COUNT(*) FROM items WHERE name='a'")[0][0] == 1,
            row_count)

    # 索引反演：删除的索引按记录的定义重建
    idx_rel = R.run_release(rb, [
        {"op": "create_index", "table": "items", "name": "uq_items_state_legacy",
         "columns": ["state", "legacy"], "unique": True},
        {"op": "drop_index", "table": "items", "name": "idx_items_state"},
    ], title="换索引")
    R.check("换索引发布成功", idx_rel["state"] == "succeeded", idx_rel.get("error"))
    r = R.req("POST", f"/api/v1/releases/{idx_rel['id']}/rollback",
              json_body={"force": False}, headers=R.ops)
    R.check("仅可逆步骤的回滚无需 force", r.status_code == 200, r.text)
    R.tick(1)
    idx_done = R.get_release(idx_rel["id"])
    drop_step = next(s for s in idx_done["steps"] if s["op"] == "drop_index")
    R.check("drop_index 的 inverse 记录原索引定义",
            drop_step["inverse"] == {"name": "idx_items_state", "unique": False, "columns": ["state"]},
            drop_step.get("inverse"))
    R.check("回滚后原索引重建且新建唯一索引被撤销",
            R.indexes(rb) == ["idx_items_state"], R.indexes(rb))
    is_unique = R.target_sql(rb, 'PRAGMA index_list("items")')
    col_names = [r[2] for r in R.target_sql(rb, 'PRAGMA index_info("idx_items_state")')]
    R.check("重建的索引保持非唯一且列序为 [state]",
            [r[2] for r in is_unique if r[1] == "idx_items_state"] == [0] and col_names == ["state"],
            (is_unique, col_names))

    failed_rb = R.run_release(rb, [
        {"op": "add_column", "table": "items", "column": {"name": "flag", "type": "INTEGER"}},
        {"op": "verify", "table": "items", "check": "min_rows", "min_rows": 999},
    ], title="失败发布单回滚")
    R.check("构造失败发布单（verify min_rows 不足）",
            failed_rb["state"] == "failed" and failed_rb["error"]["code"] == "verify_failed",
            failed_rb.get("error"))
    r = R.req("POST", f"/api/v1/releases/{failed_rb['id']}/rollback",
              json_body={"force": False}, headers=R.ops)
    R.check("失败发布单回滚无需 force", r.status_code == 200, r.text)
    R.tick(1)
    failed_done = R.get_release(failed_rb["id"])
    R.check("失败发布单回滚只撤销已成功的 add_column，Schema 复原",
            failed_done["state"] == "rolled_back"
            and [u["op"] for u in failed_done["rollback_report"]["undone"]] == ["add_column"]
            and "flag" not in R.columns(rb, "items"), failed_done["rollback_report"])
    r = R.req("POST", f"/api/v1/releases/{failed_rb['id']}/rollback",
              json_body={"force": False}, headers=R.ops)
    R.check("已回滚单再次回滚返回 409 invalid_state", r.status_code == 409, r.text)

    # =====================================================================
    # s08 回填取消与断点续跑（需要时间：约 2–4 秒）
    # =====================================================================
    R.scen("s08 回填中途取消与检查点续跑")
    slow = R.new_target("sc-backfill-db", "限速回填取消")
    R.run_release(slow, [create_base_steps("rows_t")], title="基线")
    conn = sqlite3.connect(R.db_path(slow))
    try:
        conn.executemany("INSERT INTO rows_t(id,name,state) VALUES (?,?,?)",
                         [(i, f"r{i}", None) for i in range(1, 81)])
        conn.commit()
    finally:
        conn.close()
    slow_steps = [
        {"op": "backfill", "key": "slow_bf", "table": "rows_t", "key_column": "id",
         "set": {"state": "'done'"}, "where": "state IS NULL", "batch_size": 10,
         "rate_per_sec": 10},
        {"op": "verify", "key": "slow_verify", "table": "rows_t",
         "check": "zero_rows", "condition": "state IS NULL"},
    ]
    cs_slow = R.publish(slow, slow_steps, title="限速回填").json()["changeset"]
    rel_slow = R.release(slow, cs_slow["id"]).json()["release"]
    R.ok_json("POST", f"/api/v1/releases/{rel_slow['id']}/approve", headers=R.appr)
    tick_out: dict[str, Any] = {}

    def _run_tick() -> None:
        try:
            tick_out["res"] = R.tick(1)
        except Exception as exc:  # noqa: BLE001
            tick_out["err"] = repr(exc)

    th = threading.Thread(target=_run_tick, daemon=True)
    th.start()
    time.sleep(1.25)
    cancel_r = R.req("POST", f"/api/v1/releases/{rel_slow['id']}/cancel", headers=R.ops)
    R.check("回填执行中取消返回 200 cancel_requested",
            cancel_r.status_code == 200 and cancel_r.json()["action"] == "cancel_requested",
            cancel_r.text[:300])
    th.join(timeout=15)
    mid = R.get_release(rel_slow["id"])
    R.check("取消在当前批次后生效，发布单进入 cancelled",
            mid["state"] == "cancelled" and tick_out.get("res", {}).get("processed", [{}])[0].get("result") == "cancelled",
            (mid["state"], tick_out))
    bf_mid = R.backfills(slow)[0]
    R.check("取消后检查点保留已完成批次（1 ≤ batches < 8）",
            1 <= bf_mid["batches"] < 8 and bf_mid["rows_scanned"] == bf_mid["batches"] * 10,
            bf_mid)
    R.check("执行中的回填步骤被标记 cancelled",
            any(s["status"] == "cancelled" for s in mid["steps"]), mid["steps"])

    resume = R.run_release(slow, slow_steps, title="续跑剩余行")
    R.check("新发布单从同一检查点续跑并成功", resume["state"] == "succeeded", resume.get("error"))
    bf_resumed = R.backfills(slow)[0]
    R.check("续跑后总扫描 80 行且检查点 completed",
            bf_resumed["state"] == "completed" and bf_resumed["rows_scanned"] == 80
            and bf_resumed["last_key"] == 80, bf_resumed)
    R.check("续跑步骤详情标注 resumed 与本次新增扫描行数",
            resume["steps"][0]["detail"].get("resumed") is True
            and resume["steps"][0]["detail"].get("rows_scanned_run", 0) > 0, resume["steps"][0]["detail"])
    done_rows = R.target_sql(slow, "SELECT COUNT(*) FROM rows_t WHERE state='done'")[0][0]
    R.check("80 行全部补齐", done_rows == 80, done_rows)

    # =====================================================================
    # s09 请求体上限与每 Key 令牌桶限流
    # =====================================================================
    R.scen("s09 体积上限与限流")
    big = "x" * (1024 * 1024 + 64)
    r = R.req("POST", "/api/v1/targets", json_body={"name": "sc-big", "note": big}, headers=R.ops)
    R.check("超过 1 MiB 的请求体返回 413 payload_too_large",
            r.status_code == 413 and r.json()["error"] == "payload_too_large", (r.status_code, r.text[:200]))
    rl_headers = R.mkkey("sc-rate-limit", ["read"])
    hit = None
    for i in range(340):
        resp = R.req("GET", "/api/v1/overview", headers=rl_headers)
        if resp.status_code == 429:
            hit = resp
            break
        if resp.status_code != 200:
            break
    R.check("新 Key 连续读最终触发 429 rate_limited（需要服务容量约 300）",
            hit is not None and hit.json().get("error") == "rate_limited", i if hit else "340 次未触发 429",
            )
    if hit is not None:
        R.check("429 响应携带 Retry-After 头", "retry-after" in {k.lower() for k in hit.headers.keys()},
                dict(hit.headers))

    # =====================================================================
    # s10 审计链与一致性巡检
    # =====================================================================
    R.scen("s10 审计哈希链与完整性巡检")
    ver = R.ok_json("GET", "/api/v1/audit/verify", headers=R.aud)
    R.check("审计哈希链校验通过且条数自洽",
            ver["ok"] is True and ver["checked"] == ver["total"] and ver["checked"] > 40, ver)
    filtered = R.ok_json("GET", "/api/v1/audit", params={"action": "release.rolled_back"},
                         headers=R.aud)
    R.check("按 action 过滤审计时 total 为过滤后条数",
            filtered["total"] == len(filtered["items"]) and filtered["total"] >= 3,
            (filtered["total"], len(filtered["items"])))
    integrity = R.ok_json("GET", "/api/v1/admin/integrity", headers=R.admin)
    R.check("完整性巡检 ok 且无 issue", integrity["ok"] is True and integrity["issues"] == [],
            integrity.get("issues"))
    metrics_text = R.client.get("/metrics", headers=R.admin).text
    R.check("/metrics 暴露关键计数器",
            all(name in metrics_text for name in (
                "plinth_http_requests_total", "plinth_releases_created_total",
                "plinth_releases_succeeded_total", "plinth_rollbacks_total",
                "plinth_steps_total", "plinth_backfill_rows_scanned_total",
                "plinth_auth_failures_total", "plinth_rate_limited_total")), "缺少部分指标")

    # ---------------- 汇总 ----------------
    total = len(R.results)
    failed = [x for x in R.results if not x["ok"]]
    by_scen: dict[str, list[dict[str, Any]]] = {}
    for x in R.results:
        by_scen.setdefault(x["scenario"], []).append(x)
    print("\n========== 场景汇总 ==========")
    for name, items in by_scen.items():
        ok_n = sum(1 for x in items if x["ok"])
        print(f"  {name}: {ok_n}/{len(items)}")
    print(f"总断言 {total - len(failed)}/{total} 通过")
    if failed:
        print("\n失败断言：")
        for x in failed:
            print(f"  - [{x['scenario']}] {x['label']}: {x['detail']}")
    return 0 if not failed else 1


def main() -> int:
    ap = argparse.ArgumentParser(description="Plinth 端到端场景演练")
    ap.add_argument("--base-url", default="http://127.0.0.1:8092")
    ap.add_argument("--token-file", default="data/plinth.token")
    ap.add_argument("--token", default="")
    ap.add_argument("--targets-dir", default=os.environ.get("PLINTH_TARGETS_DIR", "data/targets"))
    args = ap.parse_args()
    return run(args.base_url, args.token_file, args.targets_dir, args.token)


if __name__ == "__main__":
    sys.exit(main())

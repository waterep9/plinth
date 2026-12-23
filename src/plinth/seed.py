"""演示数据：三个目标库覆盖「完整发布 / 契约门禁拦截 / 漂移检测」三条主线。

种子流程全部走真实引擎路径（变更集发布 → 发布单审批 → worker 推进），
仅在 Schema 建好后用原生 SQLite 连接灌入业务行数据（行数据不影响 Schema 指纹）。
"""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path
from typing import Any

from .engine import Engine, TERMINAL_RELEASE_STATES
from .errors import ApiError


def _run_until_done(engine: Engine, release_id: str, max_ticks: int = 30) -> dict[str, Any]:
    for _ in range(max_ticks):
        view = engine.get_release(release_id)["release"]
        if view["state"] in TERMINAL_RELEASE_STATES:
            return view
        res = engine.tick(max_jobs=2)
        if not res["processed"] and res["remaining"] == 0:
            break
    return engine.get_release(release_id)["release"]


def _apply(engine: Engine, target_id: str, title: str, steps: list[dict[str, Any]],
           ops_actor: str, ops_id: str, approver_actor: str, approver_id: str,
           *, description: str = "", allow_destructive: bool = False,
           run: bool = True) -> dict[str, Any]:
    _s, payload, _ = engine.publish_changeset(
        target_id, title, description, steps, allow_destructive,
        actor=ops_actor, actor_id=ops_id,
    )
    cs = payload["changeset"]
    _s, payload, _ = engine.create_release(
        target_id, cs["id"], "", actor=ops_actor, actor_id=ops_id,
    )
    rel = payload["release"]
    if not run:
        return {"changeset": cs, "release": rel}
    _s, payload, _ = engine.approve_release(rel["id"], actor=approver_actor, actor_id=approver_id)
    return {"changeset": cs, "release": _run_until_done(engine, rel["id"])}


def _target_path(engine: Engine, target_id: str) -> str:
    row = engine.db.query_one("SELECT * FROM targets WHERE id=?", (target_id,))
    return os.path.join(engine.settings.resolved_targets_dir, str(row["file_name"]))


def seed_demo(engine: Engine, token_file: str, tokens_file: str | None = None) -> dict[str, Any]:
    existing = int(engine.db.query_one("SELECT COUNT(*) AS n FROM targets")["n"])
    if existing > 0:
        raise ApiError(409, "already_seeded", "库内已有目标库数据，seed 仅在空库上执行")

    tokens: dict[str, str] = {}
    if token_file and Path(token_file).exists():
        tokens["admin"] = Path(token_file).read_text(encoding="utf-8").strip()

    key_specs = [
        ("ops", ["read", "write"]),
        ("release-manager", ["read", "approve"]),
        ("auditor", ["read", "audit"]),
        ("viewer", ["read", "metrics"]),
    ]
    key_info: dict[str, dict[str, Any]] = {}
    for name, scopes in key_specs:
        public, token = engine.create_key(name, scopes, actor="seed")
        key_info[name] = {"id": public["id"], "actor": f"key:{public['prefix']}", "token": token}
        tokens[name] = token
    ops = key_info["ops"]
    approver = key_info["release-manager"]

    # ------------------------------------------------------------------
    # 目标一：shop-orders —— 完整扩展发布（加列 + 分批回填 + 契约校验 + 索引），
    # 并留一张「下线遗留列」的破坏性发布单待审批。
    # ------------------------------------------------------------------
    _s, payload, _ = engine.register_target(
        "shop-orders", "订单库：扩展发布 + 待审批的破坏性清理", actor=ops["actor"],
    )
    shop_id = payload["target"]["id"]
    base = _apply(
        engine, shop_id, "初始化订单库表结构",
        [
            {"op": "create_table", "table": "customers", "columns": [
                {"name": "id", "type": "INTEGER", "primary_key": True},
                {"name": "name", "type": "TEXT", "not_null": True},
                {"name": "email", "type": "TEXT", "not_null": True},
            ]},
            {"op": "create_table", "table": "orders", "columns": [
                {"name": "id", "type": "INTEGER", "primary_key": True},
                {"name": "customer_id", "type": "INTEGER", "not_null": True},
                {"name": "status", "type": "TEXT", "not_null": True},
                {"name": "amount", "type": "INTEGER", "not_null": True},
                {"name": "legacy_code", "type": "TEXT"},
            ]},
        ],
        ops["actor"], ops["id"], approver["actor"], approver["id"],
    )
    assert base["release"]["state"] == "succeeded", base["release"]

    conn = sqlite3.connect(_target_path(engine, shop_id))
    try:
        conn.executemany(
            "INSERT INTO customers(id, name, email) VALUES (?, ?, ?)",
            [(i, f"客户{i:03d}", f"customer{i:03d}@example.com") for i in range(1, 31)],
        )
        statuses = ("paid", "pending", "refunded", "paid", "paid", "pending")
        orders_rows = []
        for i in range(1, 121):
            orders_rows.append((
                i, (i % 30) + 1, statuses[i % len(statuses)], 100 + (i * 37) % 900,
                f"LEG-{i:04d}" if i % 4 == 0 else None,
            ))
        conn.executemany(
            "INSERT INTO orders(id, customer_id, status, amount, legacy_code) VALUES (?, ?, ?, ?, ?)",
            orders_rows,
        )
        conn.commit()
    finally:
        conn.close()

    expand = _apply(
        engine, shop_id, "订单渠道字段扩展（在线回填 + 契约校验 + 索引）",
        [
            {"op": "add_column", "table": "orders",
             "column": {"name": "channel", "type": "TEXT"}},
            {"op": "backfill", "key": "bf_channel", "table": "orders", "key_column": "id",
             "set": {"channel": "'legacy'"}, "where": "channel IS NULL",
             "batch_size": 25},
            {"op": "verify", "key": "verify_channel", "table": "orders",
             "check": "zero_rows", "condition": "channel IS NULL"},
            {"op": "create_index", "key": "idx_channel", "table": "orders",
             "name": "idx_orders_channel", "columns": ["channel"]},
        ],
        ops["actor"], ops["id"], approver["actor"], approver["id"],
        description="expand-contract 模式的扩展阶段：只做可逆变更，回填以 25 行/批在线推进。",
    )
    assert expand["release"]["state"] == "succeeded", expand["release"]

    cleanup = _apply(
        engine, shop_id, "下线遗留列 legacy_code（破坏性）",
        [{"op": "drop_column", "key": "drop_legacy", "table": "orders", "column": "legacy_code"}],
        ops["actor"], ops["id"], approver["actor"], approver["id"],
        description="扩展阶段验证通过后的收缩阶段；需审批人确认后才执行。",
        allow_destructive=True, run=False,
    )

    # ------------------------------------------------------------------
    # 目标二：analytics-events —— 数据契约门禁拦截不完整回填，后续修复计划待审批。
    # ------------------------------------------------------------------
    _s, payload, _ = engine.register_target(
        "analytics-events", "事件库：契约门禁与失败恢复演示", actor=ops["actor"],
    )
    events_id = payload["target"]["id"]
    ev_base = _apply(
        engine, events_id, "初始化事件表",
        [{"op": "create_table", "table": "events", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True},
            {"name": "kind", "type": "TEXT", "not_null": True},
            {"name": "processed", "type": "INTEGER", "not_null": True, "default": 0},
            {"name": "note", "type": "TEXT"},
        ]}],
        ops["actor"], ops["id"], approver["actor"], approver["id"],
    )
    assert ev_base["release"]["state"] == "succeeded", ev_base["release"]

    conn = sqlite3.connect(_target_path(engine, events_id))
    try:
        conn.executemany(
            "INSERT INTO events(id, kind, processed, note) VALUES (?, ?, ?, NULL)",
            [(i, "click" if i % 2 == 1 else "view", 0) for i in range(1, 61)],
        )
        conn.commit()
    finally:
        conn.close()

    failed = _apply(
        engine, events_id, "事件备注补齐（遗漏 view 行，将被契约校验拦截）",
        [
            {"op": "backfill", "key": "bf_click_notes", "table": "events", "key_column": "id",
             "set": {"note": "'n/a'"}, "where": "note IS NULL AND kind = 'click'",
             "batch_size": 20},
            {"op": "verify", "key": "verify_notes", "table": "events",
             "check": "zero_rows", "condition": "note IS NULL"},
        ],
        ops["actor"], ops["id"], approver["actor"], approver["id"],
        description="回填条件只覆盖 click 行，verify 暴露遗漏的 view 行并阻断发布。",
    )
    assert failed["release"]["state"] == "failed", failed["release"]

    recovery = _apply(
        engine, events_id, "补齐剩余事件备注并建索引（恢复计划）",
        [
            {"op": "backfill", "key": "bf_remaining_notes", "table": "events", "key_column": "id",
             "set": {"note": "'n/a'"}, "where": "note IS NULL", "batch_size": 25},
            {"op": "verify", "key": "verify_notes", "table": "events",
             "check": "zero_rows", "condition": "note IS NULL"},
            {"op": "create_index", "key": "idx_kind", "table": "events",
             "name": "idx_events_kind", "columns": ["kind"]},
        ],
        ops["actor"], ops["id"], approver["actor"], approver["id"],
        description="新检查点（谓词不同）从上一次未完成处继续；审批通过后执行。",
        run=False,
    )

    # ------------------------------------------------------------------
    # 目标三：inventory —— 外部手工改表触发漂移检测。
    # ------------------------------------------------------------------
    _s, payload, _ = engine.register_target(
        "inventory", "库存库：外部直连改表造成的 Schema 漂移演示", actor=ops["actor"],
    )
    inventory_id = payload["target"]["id"]
    inv_base = _apply(
        engine, inventory_id, "初始化库存表",
        [{"op": "create_table", "table": "stock", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True},
            {"name": "sku", "type": "TEXT", "not_null": True},
            {"name": "qty", "type": "INTEGER", "not_null": True, "default": 0},
        ]}],
        ops["actor"], ops["id"], approver["actor"], approver["id"],
    )
    assert inv_base["release"]["state"] == "succeeded", inv_base["release"]

    conn = sqlite3.connect(_target_path(engine, inventory_id))
    try:
        conn.executemany(
            "INSERT INTO stock(id, sku, qty) VALUES (?, ?, ?)",
            [(i, f"SKU-{i:04d}", (i * 7) % 50) for i in range(1, 21)],
        )
        # 模拟外部直连改表（绕过 Plinth）
        conn.execute("ALTER TABLE stock ADD COLUMN manual_hotfix TEXT")
        conn.execute("CREATE TABLE temp_cleanup (id INTEGER PRIMARY KEY)")
        conn.commit()
    finally:
        conn.close()
    _s, drift, _ = engine.check_drift(inventory_id, actor=ops["actor"])

    if tokens_file:
        path = Path(tokens_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(tokens, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    return {
        "targets": {
            "shop-orders": shop_id,
            "analytics-events": events_id,
            "inventory": inventory_id,
        },
        "releases": {
            "shop_baseline": base["release"]["id"],
            "shop_expand": expand["release"]["id"],
            "shop_cleanup_pending": cleanup["release"]["id"],
            "events_failed": failed["release"]["id"],
            "events_recovery_pending": recovery["release"]["id"],
            "inventory_baseline": inv_base["release"]["id"],
        },
        "drift": {"target_id": inventory_id, "drifted": drift["drifted"]},
        "tokens": tokens,
        "token_file": token_file,
        "tokens_file": tokens_file,
        "overview": engine.overview(),
    }

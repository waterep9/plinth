"""测试辅助函数：目标/变更集/发布单/审批/推进队列。"""

from __future__ import annotations

import os
import sqlite3
from typing import Any


def target_path(env: Any, target_id: str) -> str:
    row = env.db.query_one("SELECT * FROM targets WHERE id=?", (target_id,))
    return os.path.join(env.settings.resolved_targets_dir, str(row["file_name"]))


def target_sql(env: Any, target_id: str, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    conn = sqlite3.connect(target_path(env, target_id))
    try:
        cur = conn.execute(sql, params)
        rows = cur.fetchall()
        conn.commit()
        return rows
    finally:
        conn.close()


def target_script(env: Any, target_id: str, script: str) -> None:
    conn = sqlite3.connect(target_path(env, target_id))
    try:
        conn.executescript(script)
        conn.commit()
    finally:
        conn.close()


def create_target(env: Any, name: str = "demo", headers: dict[str, str] | None = None,
                  note: str = "") -> dict[str, Any]:
    r = env.client.post("/api/v1/targets", json={"name": name, "note": note},
                        headers=headers or env.headers)
    assert r.status_code == 201, r.text
    return r.json()["target"]


def publish(env: Any, target_id: str, steps: list[dict[str, Any]], title: str = "change",
            allow_destructive: bool = False, headers: dict[str, str] | None = None,
            description: str = "", expect: int = 201) -> dict[str, Any]:
    r = env.client.post(
        f"/api/v1/targets/{target_id}/changesets",
        json={"title": title, "description": description, "steps": steps,
              "allow_destructive": allow_destructive},
        headers=headers or env.headers,
    )
    assert r.status_code == expect, r.text
    return r.json()


def lint(env: Any, target_id: str, steps: list[dict[str, Any]],
         allow_destructive: bool = False) -> dict[str, Any]:
    r = env.client.post(
        f"/api/v1/targets/{target_id}/changesets/lint",
        json={"steps": steps, "allow_destructive": allow_destructive},
        headers=env.headers,
    )
    assert r.status_code == 200, r.text
    return r.json()


def create_release(env: Any, target_id: str, changeset_id: str,
                   headers: dict[str, str] | None = None, note: str = "",
                   expect: int = 201) -> dict[str, Any]:
    r = env.client.post(
        f"/api/v1/targets/{target_id}/releases",
        json={"changeset_id": changeset_id, "note": note},
        headers=headers or env.headers,
    )
    assert r.status_code == expect, r.text
    return r.json()


def approve(env: Any, release_id: str, headers: dict[str, str],
            expect: int = 200) -> Any:
    r = env.client.post(f"/api/v1/releases/{release_id}/approve", headers=headers)
    if expect == 200:
        assert r.status_code == 200, r.text
        return r.json()
    assert r.status_code == expect, r.text
    return r.json()


def tick(env: Any, max_jobs: int = 1, headers: dict[str, str] | None = None) -> dict[str, Any]:
    r = env.client.post("/api/v1/admin/tick", json={"max_jobs": max_jobs},
                        headers=headers or env.headers)
    assert r.status_code == 200, r.text
    return r.json()


def get_release(env: Any, release_id: str) -> dict[str, Any]:
    r = env.client.get(f"/api/v1/releases/{release_id}", headers=env.headers)
    assert r.status_code == 200, r.text
    return r.json()["release"]


def run_release(env: Any, target_id: str, steps: list[dict[str, Any]],
                ops: dict[str, Any], approver: dict[str, Any], *,
                title: str = "change", allow_destructive: bool = False,
                description: str = "", max_ticks: int = 10) -> dict[str, Any]:
    """发布 → 建单 → 审批 → 推进到终态，返回发布单详情。"""
    cs = publish(env, target_id, steps, title=title, allow_destructive=allow_destructive,
                 headers=ops["headers"], description=description)["changeset"]
    rel = create_release(env, target_id, cs["id"], headers=ops["headers"])["release"]
    approve(env, rel["id"], approver["headers"])
    for _ in range(max_ticks):
        r = get_release(env, rel["id"])
        if r["state"] in ("succeeded", "failed", "cancelled", "rolled_back", "rollback_failed"):
            return r
        res = tick(env, max_jobs=1)
        if not res["processed"] and res["remaining"] == 0:
            break
    return get_release(env, rel["id"])


def make_table_ops_step(table: str = "items", pk: str = "id") -> dict[str, Any]:
    return {
        "op": "create_table",
        "table": table,
        "columns": [
            {"name": pk, "type": "INTEGER", "primary_key": True},
            {"name": "name", "type": "TEXT", "not_null": True},
            {"name": "state", "type": "TEXT"},
        ],
    }


def table_columns(env: Any, target_id: str, table: str) -> list[str]:
    rows = target_sql(env, target_id, f'PRAGMA table_info("{table}")')
    return [r[1] for r in rows]


def table_names(env: Any, target_id: str) -> list[str]:
    rows = target_sql(
        env, target_id,
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    )
    return [r[0] for r in rows]


def index_names(env: Any, target_id: str) -> list[str]:
    rows = target_sql(
        env, target_id,
        "SELECT name FROM sqlite_master WHERE type='index' AND name NOT LIKE 'sqlite_autoindex_%' ORDER BY name",
    )
    return [r[0] for r in rows]

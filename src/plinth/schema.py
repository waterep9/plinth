"""目标库 Schema 自省、规范化快照、指纹与差异计算。

快照是「可比较的规范视图」而非 SQL 原文：
- 只含用户表（跳过 sqlite_% 内部表）与显式创建的索引（PRAGMA index_list.origin='c'，跳过 UNIQUE 约束自动索引）；
- 列字段：name / type(大写) / not_null(主键列视为非空) / default(PRAGMA 原文或 null) / pk(主键序位，0 表示非主键)；
- 指纹 = sha256(canonical({"format": 1, "tables": ...}))，表名、列序、索引名全部参与。
"""

from __future__ import annotations

import sqlite3
from typing import Any

from .util import canonical, sha256_hex, sql_ident

FORMAT = 1


def _table_names(conn: sqlite3.Connection) -> list[str]:
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()
    return [str(r[0]) for r in rows]


def _columns(conn: sqlite3.Connection, table: str) -> list[dict[str, Any]]:
    rows = conn.execute(f"PRAGMA table_info({sql_ident(table)})").fetchall()
    cols: list[dict[str, Any]] = []
    for r in rows:
        # cid, name, type, notnull, dflt_value, pk
        pk = int(r[5])
        cols.append({
            "name": str(r[1]),
            "type": str(r[2] or "").upper(),
            "not_null": bool(int(r[3])) or pk > 0,
            "default": None if r[4] is None else str(r[4]),
            "pk": pk,
        })
    return cols


def _indexes(conn: sqlite3.Connection, table: str) -> list[dict[str, Any]]:
    rows = conn.execute(f"PRAGMA index_list({sql_ident(table)})").fetchall()
    indexes: list[dict[str, Any]] = []
    for r in rows:
        # seq, name, unique, origin, partial
        origin = str(r[3])
        if origin != "c":
            continue
        name = str(r[1])
        info = conn.execute(f"PRAGMA index_info({sql_ident(name)})").fetchall()
        cols = [str(x[2]) for x in sorted(info, key=lambda x: int(x[0])) if x[2] is not None]
        indexes.append({"name": name, "unique": bool(int(r[2])), "columns": cols})
    indexes.sort(key=lambda item: item["name"])
    return indexes


def introspect_conn(conn: sqlite3.Connection) -> dict[str, Any]:
    tables: dict[str, Any] = {}
    for table in _table_names(conn):
        tables[table] = {"columns": _columns(conn, table), "indexes": _indexes(conn, table)}
    return {"tables": tables}


def connect_target(path: str, timeout: float = 5.0) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path), timeout=float(timeout), isolation_level=None,
                           check_same_thread=False)
    conn.execute("PRAGMA busy_timeout=%d" % max(1, int(float(timeout) * 1000)))
    return conn


def snapshot_file(path: str, timeout: float = 5.0) -> dict[str, Any]:
    import os

    if not os.path.exists(path):
        raise FileNotFoundError(path)
    conn = connect_target(path, timeout)
    try:
        snap = introspect_conn(conn)
    finally:
        conn.close()
    snap["fingerprint"] = fingerprint(snap["tables"])
    return snap


def fingerprint(tables: dict[str, Any]) -> str:
    return sha256_hex(canonical({"format": FORMAT, "tables": tables}))


def diff_tables(expected: dict[str, Any], live: dict[str, Any]) -> dict[str, Any]:
    added_tables = sorted(set(live) - set(expected))
    removed_tables = sorted(set(expected) - set(live))
    changed: list[dict[str, Any]] = []
    for name in sorted(set(expected) & set(live)):
        exp = expected[name]
        got = live[name]
        exp_cols = {c["name"]: c for c in exp.get("columns", [])}
        got_cols = {c["name"]: c for c in got.get("columns", [])}
        cols_added = [c for c in got_cols if c not in exp_cols]
        cols_removed = [c for c in exp_cols if c not in got_cols]
        cols_changed = [
            {"name": c, "before": exp_cols[c], "after": got_cols[c]}
            for c in exp_cols if c in got_cols and exp_cols[c] != got_cols[c]
        ]
        exp_idx = {i["name"]: i for i in exp.get("indexes", [])}
        got_idx = {i["name"]: i for i in got.get("indexes", [])}
        idx_added = sorted(set(got_idx) - set(exp_idx))
        idx_removed = sorted(set(exp_idx) - set(got_idx))
        idx_changed = [
            {"name": n, "before": exp_idx[n], "after": got_idx[n]}
            for n in exp_idx if n in got_idx and exp_idx[n] != got_idx[n]
        ]
        if cols_added or cols_removed or cols_changed or idx_added or idx_removed or idx_changed:
            changed.append({
                "table": name,
                "columns_added": cols_added,
                "columns_removed": cols_removed,
                "columns_changed": cols_changed,
                "indexes_added": idx_added,
                "indexes_removed": idx_removed,
                "indexes_changed": idx_changed,
            })
    identical = not (added_tables or removed_tables or changed)
    return {
        "identical": identical,
        "tables_added": added_tables,
        "tables_removed": removed_tables,
        "tables_changed": changed,
    }

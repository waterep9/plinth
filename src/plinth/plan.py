"""变更计划：步骤模型归一化、静态护栏（lint）、内存 Schema 模拟与 SQL 渲染。

设计原则：
- 归一化阶段只处理「结构合法性」（字段、类型、标识符、表达式词法），错误直接 422；
- lint 阶段在目标库当前快照的**内存副本**上逐步推演 Schema，给出 block / warn / info：
  * block：发布必须失败（除非规则本身允许通过 allow_destructive 显式放行）；
  * warn：记录在变更集里，供审批人注意；
  * info：显式放行动作的确认留痕。
- SQL 渲染只接受已校验的标识符与字面量，表名/列名/索引名一律双引号包裹。
"""

from __future__ import annotations

import copy
from typing import Any

from .errors import ApiError
from .util import (
    ALLOWED_TYPES,
    canonical,
    check_expression,
    sha256_hex,
    sql_ident,
    sql_literal,
    valid_identifier,
)

OPS = ("create_table", "add_column", "create_index", "drop_index",
       "drop_column", "drop_table", "backfill", "verify")
DESTRUCTIVE_OPS = ("drop_column", "drop_table")
IRREVERSIBLE_OPS = ("drop_column", "drop_table", "backfill")
REVERSIBLE_OPS = ("create_table", "add_column", "create_index", "drop_index", "verify")
MAX_STEPS = 64
MAX_COLUMNS = 64
MAX_INDEX_COLUMNS = 16
MAX_SET_COLUMNS = 16


def _err(step_index: int, code: str, message: str) -> ApiError:
    return ApiError(422, "invalid_step", f"步骤 #{step_index + 1}: {message}",
                    extra={"step_index": step_index, "step_code": code})


def _check_extra(raw: dict[str, Any], allowed: set[str], step_index: int, op: str) -> None:
    extra = sorted(set(raw) - allowed)
    if extra:
        raise _err(step_index, "unknown_field", f"{op} 不支持字段 {extra}")


def _ident(value: Any, field: str, step_index: int) -> str:
    if not valid_identifier(value):
        raise _err(step_index, "invalid_identifier",
                   f"{field} 必须是合法标识符（字母/下划线开头，字母数字下划线，≤48 字符，"
                   f"且不以 sqlite_ 开头）: {value!r}")
    return str(value)


def _expr(value: Any, field: str, step_index: int) -> str:
    try:
        return check_expression(value, field)
    except ValueError as exc:
        raise _err(step_index, "invalid_expression", str(exc)) from exc


def _bool(value: Any, field: str, step_index: int) -> bool:
    if not isinstance(value, bool):
        raise _err(step_index, "invalid_type", f"{field} 必须是布尔值")
    return value


def _int(value: Any, field: str, step_index: int, lo: int, hi: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise _err(step_index, "invalid_type", f"{field} 必须是整数")
    if value < lo or value > hi:
        raise _err(step_index, "out_of_range", f"{field} 必须在 {lo}..{hi} 之间")
    return int(value)


def _type(value: Any, field: str, step_index: int) -> str:
    if not isinstance(value, str) or value.strip().upper() not in ALLOWED_TYPES:
        raise _err(step_index, "invalid_type_name",
                   f"{field} 必须是 {'/'.join(ALLOWED_TYPES)} 之一")
    return value.strip().upper()


def _default(value: Any, field: str, step_index: int) -> Any:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise _err(step_index, "invalid_default", f"{field} 只支持整数/浮点数/字符串/null")
    return value


def _column(raw: Any, step_index: int, allow_pk: bool) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise _err(step_index, "invalid_column", "column 必须是对象")
    allowed = {"name", "type", "not_null", "default"} | ({"primary_key"} if allow_pk else set())
    _check_extra(raw, allowed, step_index, "column")
    if "name" not in raw or "type" not in raw:
        raise _err(step_index, "invalid_column", "column 需要 name 与 type")
    col: dict[str, Any] = {
        "name": _ident(raw["name"], "column.name", step_index),
        "type": _type(raw["type"], "column.type", step_index),
        "not_null": _bool(raw["not_null"], "column.not_null", step_index) if "not_null" in raw else False,
        "default": _default(raw.get("default"), "column.default", step_index),
    }
    if allow_pk:
        col["primary_key"] = (_bool(raw["primary_key"], "column.primary_key", step_index)
                              if "primary_key" in raw else False)
    return col


def normalize_steps(raw_steps: Any) -> list[dict[str, Any]]:
    """把外部提交的步骤列表归一化为完整字段的规范步骤（自动补齐 key 与默认值）。"""
    if not isinstance(raw_steps, list):
        raise ApiError(400, "invalid_request", "steps 必须是数组")
    if len(raw_steps) == 0:
        return []
    if len(raw_steps) > MAX_STEPS:
        raise ApiError(422, "too_many_steps", f"单次变更集最多 {MAX_STEPS} 步")
    steps: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for idx, raw in enumerate(raw_steps):
        if not isinstance(raw, dict):
            raise _err(idx, "invalid_step", "步骤必须是对象")
        op = raw.get("op")
        if op not in OPS:
            raise _err(idx, "unknown_op", f"未知操作 {op!r}，支持: {', '.join(OPS)}")
        key = raw.get("key")
        if key is None:
            key = f"s{idx + 1:02d}"
        if not isinstance(key, str) or not key or len(key) > 40 or not all(
                ch.isalnum() or ch in "_-" for ch in key):
            raise _err(idx, "invalid_step_key", "key 必须是 1..40 位字母数字/下划线/连字符")
        if key in seen_keys:
            raise _err(idx, "duplicate_step_key", f"步骤 key 重复: {key}")
        seen_keys.add(key)

        if op == "create_table":
            _check_extra(raw, {"op", "key", "table", "columns"}, idx, op)
            cols_raw = raw.get("columns")
            if not isinstance(cols_raw, list) or not cols_raw:
                raise _err(idx, "invalid_columns", "columns 必须是非空数组")
            if len(cols_raw) > MAX_COLUMNS:
                raise _err(idx, "too_many_columns", f"单表最多 {MAX_COLUMNS} 列")
            cols = [_column(c, idx, allow_pk=True) for c in cols_raw]
            names = [c["name"] for c in cols]
            if len(set(names)) != len(names):
                raise _err(idx, "duplicate_column", "create_table 中存在同名列")
            step: dict[str, Any] = {
                "op": op, "key": key,
                "table": _ident(raw.get("table"), "table", idx),
                "columns": cols,
            }
        elif op == "add_column":
            _check_extra(raw, {"op", "key", "table", "column"}, idx, op)
            step = {
                "op": op, "key": key,
                "table": _ident(raw.get("table"), "table", idx),
                "column": _column(raw.get("column"), idx, allow_pk=False),
            }
        elif op == "create_index":
            _check_extra(raw, {"op", "key", "table", "name", "columns", "unique"}, idx, op)
            cols_raw = raw.get("columns")
            if not isinstance(cols_raw, list) or not cols_raw:
                raise _err(idx, "invalid_columns", "columns 必须是非空数组")
            if len(cols_raw) > MAX_INDEX_COLUMNS:
                raise _err(idx, "too_many_columns", f"单索引最多 {MAX_INDEX_COLUMNS} 列")
            cols = [_ident(c, "columns[]", idx) for c in cols_raw]
            if len(set(cols)) != len(cols):
                raise _err(idx, "duplicate_column", "索引列重复")
            step = {
                "op": op, "key": key,
                "table": _ident(raw.get("table"), "table", idx),
                "name": _ident(raw.get("name"), "name", idx),
                "columns": cols,
                "unique": _bool(raw["unique"], "unique", idx) if "unique" in raw else False,
            }
        elif op == "drop_index":
            _check_extra(raw, {"op", "key", "table", "name"}, idx, op)
            step = {
                "op": op, "key": key,
                "table": _ident(raw.get("table"), "table", idx),
                "name": _ident(raw.get("name"), "name", idx),
            }
        elif op == "drop_column":
            _check_extra(raw, {"op", "key", "table", "column"}, idx, op)
            step = {
                "op": op, "key": key,
                "table": _ident(raw.get("table"), "table", idx),
                "column": _ident(raw.get("column"), "column", idx),
            }
        elif op == "drop_table":
            _check_extra(raw, {"op", "key", "table"}, idx, op)
            step = {"op": op, "key": key, "table": _ident(raw.get("table"), "table", idx)}
        elif op == "backfill":
            _check_extra(raw, {"op", "key", "table", "key_column", "set", "where",
                               "batch_size", "rate_per_sec", "max_rows", "restart"}, idx, op)
            set_raw = raw.get("set")
            if not isinstance(set_raw, dict) or not set_raw:
                raise _err(idx, "invalid_set", "set 必须是非空对象（列名 → SQL 表达式）")
            if len(set_raw) > MAX_SET_COLUMNS:
                raise _err(idx, "invalid_set", f"set 最多 {MAX_SET_COLUMNS} 列")
            set_map: dict[str, str] = {}
            for col_name, expr in set_raw.items():
                cname = _ident(col_name, "set 的列名", idx)
                set_map[cname] = _expr(expr, f"set.{cname}", idx)
            where = None
            if raw.get("where") is not None:
                where = _expr(raw["where"], "where", idx)
            step = {
                "op": op, "key": key,
                "table": _ident(raw.get("table"), "table", idx),
                "key_column": _ident(raw.get("key_column"), "key_column", idx),
                "set": set_map,
                "where": where,
                "batch_size": _int(raw.get("batch_size", 500), "batch_size", idx, 1, 2000),
                "rate_per_sec": _int(raw.get("rate_per_sec", 0), "rate_per_sec", idx, 0, 100000),
                "max_rows": _int(raw.get("max_rows", 1_000_000), "max_rows", idx, 1, 100_000_000),
                "restart": _bool(raw["restart"], "restart", idx) if "restart" in raw else False,
            }
        else:  # verify
            _check_extra(raw, {"op", "key", "table", "check", "condition", "min_rows"}, idx, op)
            check = raw.get("check")
            if check not in ("zero_rows", "min_rows"):
                raise _err(idx, "invalid_check", "check 必须是 zero_rows 或 min_rows")
            condition = None
            if raw.get("condition") is not None:
                condition = _expr(raw["condition"], "condition", idx)
            min_rows = None
            if check == "zero_rows":
                if condition is None:
                    raise _err(idx, "invalid_verify", "zero_rows 必须提供 condition")
                if raw.get("min_rows") is not None:
                    raise _err(idx, "invalid_verify", "zero_rows 不接受 min_rows")
            else:
                if raw.get("min_rows") is None:
                    raise _err(idx, "invalid_verify", "min_rows 必须提供 min_rows")
                min_rows = _int(raw["min_rows"], "min_rows", idx, 0, 1_000_000_000)
            step = {
                "op": op, "key": key,
                "table": _ident(raw.get("table"), "table", idx),
                "check": check,
                "condition": condition,
                "min_rows": min_rows,
            }
        steps.append(step)
    return steps


# ---------------------------------------------------------------------------
# 步骤期望结构（供软删/幂等重放比对与 Schema 模拟）
# ---------------------------------------------------------------------------


def table_from_create(step: dict[str, Any]) -> dict[str, Any]:
    """create_table 步骤执行后，目标表在规范快照中的期望结构（不含索引）。"""
    cols: list[dict[str, Any]] = []
    pk_order = 0
    for c in step["columns"]:
        pk = 0
        if c.get("primary_key"):
            pk_order += 1
            pk = pk_order
        cols.append({
            "name": c["name"],
            "type": c["type"],
            "not_null": bool(c["not_null"]) or pk > 0,
            "default": None if c["default"] is None else sql_literal(c["default"]),
            "pk": pk,
        })
    return {"columns": cols, "indexes": []}


def column_from_add(step: dict[str, Any]) -> dict[str, Any]:
    col = step["column"]
    return {
        "name": col["name"],
        "type": col["type"],
        "not_null": bool(col["not_null"]),
        "default": None if col["default"] is None else sql_literal(col["default"]),
        "pk": 0,
    }


def index_from_create(step: dict[str, Any]) -> dict[str, Any]:
    return {"name": step["name"], "unique": bool(step["unique"]), "columns": list(step["columns"])}


def backfill_checkpoint_key(step: dict[str, Any]) -> str:
    """回填检查点身份 = 谓词 + 更新集合的摘要（与批次/限速参数无关，便于调参续跑）。"""
    spec = {"table": step["table"], "key_column": step["key_column"],
            "set": step["set"], "where": step.get("where")}
    return sha256_hex(canonical(spec))[:16]


# ---------------------------------------------------------------------------
# SQL 渲染
# ---------------------------------------------------------------------------


def render_create_table(step: dict[str, Any]) -> str:
    cols = step["columns"]
    pk_cols = [c for c in cols if c.get("primary_key")]
    single_rowid_pk = len(pk_cols) == 1 and pk_cols[0]["type"] == "INTEGER"
    parts: list[str] = []
    for c in cols:
        piece = [sql_ident(c["name"]), c["type"]]
        if c.get("primary_key") and single_rowid_pk:
            piece.append("PRIMARY KEY")
        if c.get("not_null"):
            piece.append("NOT NULL")
        if c.get("default") is not None:
            piece.append("DEFAULT " + sql_literal(c["default"]))
        parts.append(" ".join(piece))
    if pk_cols and not single_rowid_pk:
        parts.append("PRIMARY KEY (" + ", ".join(sql_ident(c["name"]) for c in pk_cols) + ")")
    return f"CREATE TABLE {sql_ident(step['table'])} (" + ", ".join(parts) + ")"


def render_add_column(step: dict[str, Any]) -> str:
    c = step["column"]
    piece = [f"ALTER TABLE {sql_ident(step['table'])} ADD COLUMN",
             sql_ident(c["name"]), c["type"]]
    if c.get("not_null"):
        piece.append("NOT NULL")
    if c.get("default") is not None:
        piece.append("DEFAULT " + sql_literal(c["default"]))
    return " ".join(piece)


def render_create_index(step: dict[str, Any]) -> str:
    unique = "UNIQUE " if step.get("unique") else ""
    cols = ", ".join(sql_ident(c) for c in step["columns"])
    return f"CREATE {unique}INDEX {sql_ident(step['name'])} ON {sql_ident(step['table'])} ({cols})"


def render_create_index_from_parts(name: str, table: str, columns: list[str], unique: bool) -> str:
    unique_sql = "UNIQUE " if unique else ""
    cols = ", ".join(sql_ident(c) for c in columns)
    return f"CREATE {unique_sql}INDEX {sql_ident(name)} ON {sql_ident(table)} ({cols})"


def render_backfill_select(step: dict[str, Any], has_last_key: bool) -> str:
    clauses: list[str] = []
    if has_last_key:
        clauses.append(f"{sql_ident(step['key_column'])} > ?")
    if step.get("where"):
        clauses.append(f"({step['where']})")
    where_sql = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    return (f"SELECT {sql_ident(step['key_column'])} FROM {sql_ident(step['table'])}"
            f"{where_sql} ORDER BY {sql_ident(step['key_column'])} ASC LIMIT ?")


def render_backfill_update(step: dict[str, Any], key_count: int) -> str:
    assignments = ", ".join(
        f"{sql_ident(col)} = ({expr})" for col, expr in step["set"].items()
    )
    placeholders = ", ".join("?" for _ in range(key_count))
    return (f"UPDATE {sql_ident(step['table'])} SET {assignments} "
            f"WHERE {sql_ident(step['key_column'])} IN ({placeholders})")


# ---------------------------------------------------------------------------
# 静态护栏与 Schema 模拟
# ---------------------------------------------------------------------------


def _finding(severity: str, code: str, message: str, step_index: int | None = None,
             step_key: str | None = None) -> dict[str, Any]:
    return {"severity": severity, "code": code, "message": message,
            "step_index": step_index, "step_key": step_key}


def _find_index(tables: dict[str, Any], name: str) -> tuple[str | None, dict[str, Any] | None]:
    for tname, tdef in tables.items():
        for ix in tdef.get("indexes", []):
            if ix["name"] == name:
                return tname, ix
    return None, None


def lint_steps(snapshot_tables: dict[str, Any], steps: list[dict[str, Any]],
               allow_destructive: bool = False) -> list[dict[str, Any]]:
    """在给定快照副本上逐步推演并返回全部发现；无 block 才能发布。"""
    findings: list[dict[str, Any]] = []
    if not steps:
        findings.append(_finding("block", "E_EMPTY_STEPS", "变更集至少需要一步"))
        return findings

    def add(severity: str, code: str, message: str, idx: int, step_key: str) -> None:
        findings.append(_finding(severity, code, message, idx, step_key))

    sim: dict[str, Any] = copy.deepcopy(snapshot_tables)
    for idx, step in enumerate(steps):
        key = step["key"]
        op = step["op"]
        table = step.get("table")
        tdef = sim.get(table) if table is not None else None

        if op == "create_table":
            if table in sim:
                add("block", "E_TABLE_EXISTS", f"表 {table} 已存在", idx, key)
            else:
                sim[table] = table_from_create(step)
                if not any(c.get("primary_key") for c in step["columns"]):
                    add("warn", "W_TABLE_WITHOUT_PRIMARY_KEY",
                        f"新表 {table} 没有主键，后续难以分页回填与精确定位行", idx, key)

        elif op == "add_column":
            if tdef is None:
                add("block", "E_TABLE_MISSING", f"表 {table} 不存在", idx, key)
                continue
            col = step["column"]
            if any(c["name"] == col["name"] for c in tdef["columns"]):
                add("block", "E_COLUMN_EXISTS", f"表 {table} 已存在列 {col['name']}", idx, key)
                continue
            if col["not_null"] and col["default"] is None:
                add("block", "E_NOT_NULL_WITHOUT_DEFAULT",
                    f"新增 NOT NULL 列 {col['name']} 必须带默认值（SQLite 对已有行无法填值）", idx, key)
            tdef["columns"].append(column_from_add(step))

        elif op == "create_index":
            if tdef is None:
                add("block", "E_TABLE_MISSING", f"表 {table} 不存在", idx, key)
                continue
            owner, _ = _find_index(sim, step["name"])
            if owner is not None:
                add("block", "E_INDEX_EXISTS", f"索引名 {step['name']} 已被表 {owner} 使用", idx, key)
                continue
            missing = [c for c in step["columns"] if not any(x["name"] == c for x in tdef["columns"])]
            if missing:
                add("block", "E_COLUMN_MISSING", f"表 {table} 缺少列 {missing}", idx, key)
                continue
            tdef["indexes"].append(index_from_create(step))
            tdef["indexes"].sort(key=lambda item: item["name"])

        elif op == "drop_index":
            if tdef is None:
                add("block", "E_TABLE_MISSING", f"表 {table} 不存在", idx, key)
                continue
            found_here = any(ix["name"] == step["name"] for ix in tdef["indexes"])
            if not found_here:
                owner, _ = _find_index(sim, step["name"])
                if owner is not None:
                    add("block", "E_INDEX_MISMATCH",
                        f"索引 {step['name']} 实际属于表 {owner}，不是 {table}", idx, key)
                else:
                    add("block", "E_INDEX_MISSING", f"表 {table} 上不存在索引 {step['name']}", idx, key)
                continue
            tdef["indexes"] = [ix for ix in tdef["indexes"] if ix["name"] != step["name"]]

        elif op == "drop_column":
            if tdef is None:
                add("block", "E_TABLE_MISSING", f"表 {table} 不存在", idx, key)
                continue
            col = next((c for c in tdef["columns"] if c["name"] == step["column"]), None)
            if col is None:
                add("block", "E_COLUMN_MISSING", f"表 {table} 不存在列 {step['column']}", idx, key)
                continue
            dependent = [ix["name"] for ix in tdef["indexes"] if step["column"] in ix["columns"]]
            if col["pk"] > 0 or dependent:
                why = []
                if col["pk"] > 0:
                    why.append("主键列")
                if dependent:
                    why.append(f"索引 {dependent}")
                add("block", "E_DROP_COLUMN_DEPENDENT",
                    f"列 {table}.{step['column']} 被 {' / '.join(why)} 依赖，需先删除依赖索引（或不可删主键）",
                    idx, key)
                continue
            if not allow_destructive:
                add("block", "E_DESTRUCTIVE_NOT_ALLOWED",
                    "drop_column 属于破坏性操作，需在变更集上声明 allow_destructive=true", idx, key)
            else:
                add("info", "I_DESTRUCTIVE_ALLOWED",
                    f"已显式放行破坏性操作 drop_column({table}.{step['column']})", idx, key)
            tdef["columns"] = [c for c in tdef["columns"] if c["name"] != step["column"]]

        elif op == "drop_table":
            if tdef is None:
                add("block", "E_TABLE_MISSING", f"表 {table} 不存在", idx, key)
                continue
            if not allow_destructive:
                add("block", "E_DESTRUCTIVE_NOT_ALLOWED",
                    "drop_table 属于破坏性操作，需在变更集上声明 allow_destructive=true", idx, key)
            else:
                add("info", "I_DESTRUCTIVE_ALLOWED",
                    f"已显式放行破坏性操作 drop_table({table})", idx, key)
            sim.pop(table, None)

        elif op == "backfill":
            if tdef is None:
                add("block", "E_TABLE_MISSING", f"表 {table} 不存在", idx, key)
                continue
            cols_by_name = {c["name"]: c for c in tdef["columns"]}
            key_col = cols_by_name.get(step["key_column"])
            missing = []
            if key_col is None:
                missing.append(step["key_column"])
            for cname in step["set"]:
                if cname not in cols_by_name:
                    missing.append(cname)
            if missing:
                add("block", "E_COLUMN_MISSING", f"表 {table} 缺少列 {missing}", idx, key)
                continue
            indexed = key_col["pk"] > 0 or any(
                ix["columns"] and ix["columns"][0] == step["key_column"] for ix in tdef["indexes"]
            ) or any(ix["columns"] == [step["key_column"]] for ix in tdef["indexes"])
            if not indexed:
                add("warn", "W_BACKFILL_UNINDEXED_KEY",
                    f"分页键 {table}.{step['key_column']} 不是主键也不是索引首列，每批需全表扫描", idx, key)
            if not key_col["not_null"]:
                add("warn", "W_BACKFILL_NULLABLE_KEY",
                    f"分页键 {table}.{step['key_column']} 可为 NULL，NULL 行不会被 keyset 扫描覆盖", idx, key)
            if step["batch_size"] > 1000:
                add("warn", "W_LARGE_BATCH",
                    f"batch_size={step['batch_size']} 偏大，长事务会放大锁持有时间", idx, key)
            later_verify = any(
                s["op"] == "verify" and s.get("table") == table for s in steps[idx + 1:]
            )
            if not later_verify:
                add("warn", "W_BACKFILL_NO_VERIFY",
                    f"回填 {table} 之后没有 verify 步骤，缺少数据契约门禁", idx, key)

        elif op == "verify":
            if tdef is None:
                add("block", "E_TABLE_MISSING", f"表 {table} 不存在", idx, key)
                continue
            # 归一化已保证 zero_rows 有 condition、min_rows 有 min_rows

    return findings


def summarize_findings(findings: list[dict[str, Any]]) -> dict[str, int]:
    counts = {"block": 0, "warn": 0, "info": 0}
    for f in findings:
        counts[f["severity"]] = counts.get(f["severity"], 0) + 1
    return counts


def has_blocks(findings: list[dict[str, Any]]) -> bool:
    return any(f["severity"] == "block" for f in findings)


def checksum_for(target_id: str, steps: list[dict[str, Any]], allow_destructive: bool) -> str:
    return sha256_hex(canonical({
        "target_id": target_id, "steps": steps, "allow_destructive": bool(allow_destructive),
    }))

"""变更计划单元测试：归一化、静态护栏规则、Schema 模拟与 SQL 渲染。"""

from __future__ import annotations

import sqlite3
from typing import Any

import pytest

from plinth import plan, schema
from plinth.errors import ApiError


def snap_tables() -> dict[str, Any]:
    return {
        "users": {
            "columns": [
                {"name": "id", "type": "INTEGER", "not_null": True, "default": None, "pk": 1},
                {"name": "email", "type": "TEXT", "not_null": False, "default": None, "pk": 0},
                {"name": "legacy", "type": "TEXT", "not_null": False, "default": None, "pk": 0},
            ],
            "indexes": [
                {"name": "idx_users_email", "unique": True, "columns": ["email"]},
            ],
        },
        "empty": {"columns": [], "indexes": []},
    }


def norm(steps: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return plan.normalize_steps(steps)


def codes(findings: list[dict[str, Any]]) -> list[str]:
    return [f["code"] for f in findings]


def severities(findings: list[dict[str, Any]], code: str) -> list[str]:
    return [f["severity"] for f in findings if f["code"] == code]


# ---------------------------------------------------------------------------
# 归一化
# ---------------------------------------------------------------------------


def test_normalize_fills_defaults_and_auto_keys() -> None:
    steps = norm([
        {"op": "add_column", "table": "users", "column": {"name": "age", "type": "integer"}},
        {"op": "backfill", "table": "users", "key_column": "id", "set": {"age": "0"}},
        {"op": "verify", "table": "users", "check": "min_rows", "min_rows": 0},
    ])
    assert steps[0]["key"] == "s01"
    assert steps[0]["column"] == {"name": "age", "type": "INTEGER", "not_null": False, "default": None}
    assert steps[1]["key"] == "s02"
    assert steps[1]["batch_size"] == 500
    assert steps[1]["rate_per_sec"] == 0
    assert steps[1]["max_rows"] == 1_000_000
    assert steps[1]["restart"] is False
    assert steps[1]["where"] is None
    assert steps[2]["key"] == "s03"
    assert steps[2]["condition"] is None


def test_normalize_empty_steps_returns_empty() -> None:
    assert norm([]) == []
    findings = plan.lint_steps(snap_tables(), [])
    assert codes(findings) == ["E_EMPTY_STEPS"]
    assert plan.has_blocks(findings)


@pytest.mark.parametrize("step,code_fragment", [
    ({"op": "vacuum"}, "未知操作"),
    ({"op": "drop_table", "table": "users", "extra": 1}, "不支持字段"),
    ({"op": "drop_table", "table": "1bad"}, "合法标识符"),
    ({"op": "drop_table", "table": "sqlite_master"}, "合法标识符"),
    ({"op": "add_column", "table": "users", "column": {"name": "x", "type": "VARCHAR"}}, "INTEGER"),
    ({"op": "add_column", "table": "users", "column": {"name": "x", "type": "TEXT", "default": True}}, "只支持整数"),
    ({"op": "add_column", "table": "users", "column": {"name": "x", "type": "TEXT", "not_null": "yes"}}, "布尔值"),
    ({"op": "add_column", "table": "users", "column": {"name": "x", "type": "TEXT", "primary_key": True}}, "不支持字段"),
    ({"op": "backfill", "table": "users", "key_column": "id", "set": {}}, "非空对象"),
    ({"op": "backfill", "table": "users", "key_column": "id", "set": {"email": "a;b"}}, "不允许"),
    ({"op": "backfill", "table": "users", "key_column": "id", "set": {"email": "a -- b"}}, "不允许"),
    ({"op": "backfill", "table": "users", "key_column": "id", "set": {"email": "'unclosed"}}, "单引号"),
    ({"op": "backfill", "table": "users", "key_column": "id", "set": {"email": "x"}, "where": "id = ?"}, "不允许"),
    ({"op": "backfill", "table": "users", "key_column": "id", "set": {"email": "x"}, "batch_size": 0}, "1..2000"),
    ({"op": "backfill", "table": "users", "key_column": "id", "set": {"email": "x"}, "batch_size": True}, "整数"),
    ({"op": "verify", "table": "users", "check": "zero_rows"}, "condition"),
    ({"op": "verify", "table": "users", "check": "zero_rows", "condition": "1=1", "min_rows": 1}, "不接受"),
    ({"op": "verify", "table": "users", "check": "min_rows"}, "min_rows"),
    ({"op": "verify", "table": "users", "check": "row_count", "condition": "1=1"}, "zero_rows"),
    ({"op": "create_table", "table": "t", "columns": []}, "非空数组"),
    ({"op": "create_table", "table": "t", "columns": [
        {"name": "a", "type": "TEXT"}, {"name": "a", "type": "TEXT"}]}, "同名列"),
], ids=lambda v: str(v)[:40])
def test_normalize_rejects_structural_errors(step: dict[str, Any], code_fragment: str) -> None:
    with pytest.raises(ApiError) as exc_info:
        norm([step])
    err = exc_info.value
    assert err.status_code == 422
    assert err.code == "invalid_step"
    assert code_fragment in err.message


def test_normalize_rejects_duplicate_step_key_and_too_many_steps() -> None:
    with pytest.raises(ApiError) as e1:
        norm([
            {"op": "drop_table", "table": "a", "key": "k"},
            {"op": "drop_table", "table": "b", "key": "k"},
        ])
    assert e1.value.extra["step_code"] == "duplicate_step_key"

    with pytest.raises(ApiError) as e2:
        plan.normalize_steps([{"op": "drop_table", "table": f"t{i}"} for i in range(65)])
    assert e2.value.code == "too_many_steps"


def test_normalize_rejects_bad_step_key_and_non_list() -> None:
    with pytest.raises(ApiError) as e1:
        norm([{"op": "drop_table", "table": "a", "key": "bad key!"}])
    assert e1.value.extra["step_code"] == "invalid_step_key"
    with pytest.raises(ApiError) as e2:
        plan.normalize_steps({"op": "drop_table"})
    assert e2.value.status_code == 400


def test_normalize_accepts_complex_expression_with_quotes() -> None:
    steps = norm([{"op": "backfill", "table": "users", "key_column": "id",
                   "set": {"email": "COALESCE(email, 'it''s ok')"},
                   "where": "email IS NULL OR email = ''"}])
    assert "'it''s ok'" in steps[0]["set"]["email"]


# ---------------------------------------------------------------------------
# 静态护栏：Schema 模拟与规则
# ---------------------------------------------------------------------------


def test_lint_create_table_and_table_without_pk_warning() -> None:
    steps = norm([
        {"op": "create_table", "table": "users", "columns": [{"name": "id", "type": "INTEGER"}]},
        {"op": "create_table", "table": "notes", "columns": [{"name": "body", "type": "TEXT"}]},
    ])
    findings = plan.lint_steps(snap_tables(), steps)
    assert "E_TABLE_EXISTS" in codes(findings)
    assert severities(findings, "W_TABLE_WITHOUT_PRIMARY_KEY") == ["warn"]
    assert plan.has_blocks(findings)


def test_lint_add_column_rules() -> None:
    steps = norm([
        {"op": "add_column", "table": "missing", "column": {"name": "x", "type": "TEXT"}},
        {"op": "add_column", "table": "users", "column": {"name": "email", "type": "TEXT"}},
        {"op": "add_column", "table": "users", "column": {"name": "req", "type": "TEXT", "not_null": True}},
        {"op": "add_column", "table": "users", "column": {
            "name": "req2", "type": "TEXT", "not_null": True, "default": "x"}},
    ])
    findings = plan.lint_steps(snap_tables(), steps)
    assert "E_TABLE_MISSING" in codes(findings)
    assert "E_COLUMN_EXISTS" in codes(findings)
    assert "E_NOT_NULL_WITHOUT_DEFAULT" in codes(findings)
    # 第 4 步合法：有默认值的 NOT NULL 新增列
    assert all(f["step_index"] != 3 for f in findings)


def test_lint_create_index_rules() -> None:
    steps = norm([
        {"op": "create_index", "table": "nope", "name": "i1", "columns": ["a"]},
        {"op": "create_index", "table": "users", "name": "idx_users_email", "columns": ["email"]},
        {"op": "create_index", "table": "users", "name": "i2", "columns": ["missing_col"]},
        {"op": "create_index", "table": "users", "name": "i3", "columns": ["email"], "unique": True},
    ])
    findings = plan.lint_steps(snap_tables(), steps)
    assert "E_TABLE_MISSING" in codes(findings)
    assert "E_INDEX_EXISTS" in codes(findings)
    assert "E_COLUMN_MISSING" in codes(findings)
    assert all(f["step_index"] != 3 for f in findings)


def test_lint_drop_index_rules() -> None:
    steps = norm([
        {"op": "drop_index", "table": "users", "name": "nope"},
        {"op": "drop_index", "table": "empty", "name": "idx_users_email"},
        {"op": "drop_index", "table": "users", "name": "idx_users_email"},
        {"op": "drop_index", "table": "users", "name": "idx_users_email"},
    ])
    findings = plan.lint_steps(snap_tables(), steps)
    assert "E_INDEX_MISSING" in codes(findings)
    assert "E_INDEX_MISMATCH" in codes(findings)
    assert "E_INDEX_MISSING" in [f["code"] for f in findings if f["step_index"] == 3]


def test_lint_drop_column_destructive_and_dependencies() -> None:
    base = snap_tables()
    disallowed = plan.lint_steps(base, norm([
        {"op": "drop_column", "table": "users", "column": "legacy"},
    ]), allow_destructive=False)
    assert "E_DESTRUCTIVE_NOT_ALLOWED" in codes(disallowed)

    allowed = plan.lint_steps(base, norm([
        {"op": "drop_column", "table": "users", "column": "legacy"},
    ]), allow_destructive=True)
    assert "I_DESTRUCTIVE_ALLOWED" in codes(allowed)
    assert not plan.has_blocks(allowed)

    dependent = plan.lint_steps(base, norm([
        {"op": "drop_column", "table": "users", "column": "email"},
        {"op": "drop_column", "table": "users", "column": "id"},
    ]), allow_destructive=True)
    assert [f["code"] for f in dependent if f["severity"] == "block"].count("E_DROP_COLUMN_DEPENDENT") == 2


def test_lint_drop_table_removes_table_for_subsequent_steps() -> None:
    steps = norm([
        {"op": "drop_table", "table": "empty"},
        {"op": "add_column", "table": "empty", "column": {"name": "x", "type": "TEXT"}},
    ])
    findings = plan.lint_steps(snap_tables(), steps, allow_destructive=True)
    assert "E_TABLE_MISSING" in codes(findings)
    assert "I_DESTRUCTIVE_ALLOWED" in codes(findings)


def test_lint_backfill_warnings() -> None:
    steps = norm([
        {"op": "add_column", "table": "users", "column": {"name": "nick", "type": "TEXT"}},
        {"op": "backfill", "table": "users", "key_column": "nick", "set": {"nick": "'a'"},
         "batch_size": 1500},
    ])
    findings = plan.lint_steps(snap_tables(), steps)
    assert "W_BACKFILL_UNINDEXED_KEY" in codes(findings)
    assert "W_BACKFILL_NULLABLE_KEY" in codes(findings)
    assert "W_LARGE_BATCH" in codes(findings)
    assert "W_BACKFILL_NO_VERIFY" in codes(findings)
    assert not plan.has_blocks(findings)


def test_lint_backfill_clean_with_pk_indexed_and_verify() -> None:
    steps = norm([
        {"op": "backfill", "table": "users", "key_column": "id", "set": {"legacy": "'x'"},
         "where": "legacy IS NULL", "batch_size": 100},
        {"op": "verify", "table": "users", "check": "zero_rows", "condition": "legacy IS NULL"},
        {"op": "backfill", "table": "users", "key_column": "id", "set": {"legacy": "'y'"}},
    ])
    findings = plan.lint_steps(snap_tables(), steps)
    # 第一条回填 key 为主键且后有 verify → 不告警
    assert [f["code"] for f in findings if f["step_index"] == 0] == []
    # 第二条回填无 verify 跟随才告警
    assert "W_BACKFILL_NO_VERIFY" in [f["code"] for f in findings if f["step_index"] == 2]


def test_lint_backfill_missing_columns_and_table() -> None:
    steps = norm([
        {"op": "backfill", "table": "users", "key_column": "id", "set": {"nope": "1"}},
        {"op": "backfill", "table": "ghost", "key_column": "id", "set": {"a": "1"}},
    ])
    findings = plan.lint_steps(snap_tables(), steps)
    assert "E_COLUMN_MISSING" in codes(findings)
    assert "E_TABLE_MISSING" in codes(findings)


def test_lint_expand_contract_full_sequence_is_clean() -> None:
    steps = norm([
        {"op": "create_table", "table": "orders", "columns": [
            {"name": "id", "type": "INTEGER", "primary_key": True},
            {"name": "state", "type": "TEXT", "not_null": True, "default": "new"},
        ]},
        {"op": "add_column", "table": "orders", "column": {"name": "note", "type": "TEXT"}},
        {"op": "backfill", "table": "orders", "key_column": "id", "set": {"note": "'x'"}},
        {"op": "verify", "table": "orders", "check": "zero_rows", "condition": "note IS NULL"},
        {"op": "create_index", "table": "orders", "name": "idx_orders_state", "columns": ["state"]},
        {"op": "drop_index", "table": "orders", "name": "idx_orders_state"},
        {"op": "drop_column", "table": "orders", "column": "note"},
        {"op": "drop_table", "table": "orders"},
    ])
    findings = plan.lint_steps(snap_tables(), steps, allow_destructive=True)
    assert not plan.has_blocks(findings)
    assert codes(findings).count("I_DESTRUCTIVE_ALLOWED") == 2


def test_summarize_and_checksum() -> None:
    findings = plan.lint_steps(snap_tables(), norm([
        {"op": "add_column", "table": "users", "column": {"name": "x", "type": "TEXT"}},
        {"op": "backfill", "table": "users", "key_column": "id", "set": {"x": "1"}},
    ]))
    summary = plan.summarize_findings(findings)
    assert summary == {"block": 0, "warn": 1, "info": 0}
    steps = norm([{"op": "drop_table", "table": "empty"}])
    assert plan.checksum_for("t1", steps, True) == plan.checksum_for("t1", steps, True)
    assert plan.checksum_for("t1", steps, True) != plan.checksum_for("t2", steps, True)
    assert plan.checksum_for("t1", steps, True) != plan.checksum_for("t1", steps, False)


# ---------------------------------------------------------------------------
# 渲染 SQL 与真实 SQLite 自省一致性（模拟视图 == 真实快照）
# ---------------------------------------------------------------------------


def _introspect_one_table(ddl: str, table: str) -> dict[str, Any]:
    conn = sqlite3.connect(":memory:")
    conn.isolation_level = None
    conn.execute(ddl)
    try:
        snap = schema.introspect_conn(conn)
    finally:
        conn.close()
    return snap["tables"][table]


def test_create_table_render_matches_introspection_single_int_pk() -> None:
    step = norm([{"op": "create_table", "table": "a", "columns": [
        {"name": "id", "type": "INTEGER", "primary_key": True},
        {"name": "name", "type": "TEXT", "not_null": True},
        {"name": "score", "type": "REAL", "default": 5.5},
        {"name": "tag", "type": "TEXT", "default": "it's"},
    ]}])[0]
    sql = plan.render_create_table(step)
    got = _introspect_one_table(sql, "a")
    assert got["columns"] == plan.table_from_create(step)["columns"]
    assert got["indexes"] == []


def test_create_table_render_matches_introspection_composite_pk() -> None:
    step = norm([{"op": "create_table", "table": "b", "columns": [
        {"name": "tenant", "type": "TEXT", "primary_key": True},
        {"name": "seq", "type": "INTEGER", "primary_key": True},
        {"name": "payload", "type": "BLOB"},
    ]}])[0]
    got = _introspect_one_table(plan.render_create_table(step), "b")
    assert got["columns"] == plan.table_from_create(step)["columns"]
    assert [c["pk"] for c in got["columns"]] == [1, 2, 0]


def test_add_column_render_matches_introspection() -> None:
    conn = sqlite3.connect(":memory:")
    conn.isolation_level = None
    conn.execute('CREATE TABLE t ("id" INTEGER PRIMARY KEY)')
    step = norm([{"op": "add_column", "table": "t", "column": {
        "name": "status", "type": "TEXT", "not_null": True, "default": "open"}}])[0]
    conn.execute(plan.render_add_column(step))
    snap = schema.introspect_conn(conn)
    conn.close()
    col = next(c for c in snap["tables"]["t"]["columns"] if c["name"] == "status")
    assert col == plan.column_from_add(step)


def test_create_index_render_matches_introspection() -> None:
    conn = sqlite3.connect(":memory:")
    conn.isolation_level = None
    conn.execute('CREATE TABLE t ("id" INTEGER PRIMARY KEY, "a" TEXT, "b" TEXT)')
    step = norm([{"op": "create_index", "table": "t", "name": "idx_t_ab",
                  "columns": ["a", "b"], "unique": True}])[0]
    conn.execute(plan.render_create_index(step))
    snap = schema.introspect_conn(conn)
    conn.close()
    assert snap["tables"]["t"]["indexes"] == [plan.index_from_create(step)]


def test_backfill_sql_rendering() -> None:
    step = norm([{"op": "backfill", "table": "orders", "key_column": "id",
                  "set": {"channel": "'legacy'", "flag": "COALESCE(flag, 0) + 1"},
                  "where": "channel IS NULL", "batch_size": 10}])[0]
    select_no_last = plan.render_backfill_select(step, False)
    assert select_no_last == ('SELECT "id" FROM "orders" WHERE (channel IS NULL) '
                              'ORDER BY "id" ASC LIMIT ?')
    select_with_last = plan.render_backfill_select(step, True)
    assert 'WHERE "id" > ? AND (channel IS NULL)' in select_with_last
    update = plan.render_backfill_update(step, 3)
    assert update == ('UPDATE "orders" SET "channel" = (\'legacy\'), '
                      '"flag" = (COALESCE(flag, 0) + 1) WHERE "id" IN (?, ?, ?)')
    no_where = norm([{"op": "backfill", "table": "orders", "key_column": "id",
                      "set": {"x": "1"}}])[0]
    assert plan.render_backfill_select(no_where, True) == ('SELECT "id" FROM "orders" '
                                                           'WHERE "id" > ? ORDER BY "id" ASC LIMIT ?')
    assert plan.render_backfill_select(no_where, False) == ('SELECT "id" FROM "orders" '
                                                            'ORDER BY "id" ASC LIMIT ?')


def test_checkpoint_key_identity_rules() -> None:
    a = norm([{"op": "backfill", "table": "t", "key_column": "id", "set": {"x": "1"},
               "where": "x IS NULL", "batch_size": 10}])[0]
    b = norm([{"op": "backfill", "table": "t", "key_column": "id", "set": {"x": "1"},
               "where": "x IS NULL", "batch_size": 999, "rate_per_sec": 50}])[0]
    c = norm([{"op": "backfill", "table": "t", "key_column": "id", "set": {"x": "1"},
               "where": "x IS NULL AND id > 5"}])[0]
    d = norm([{"op": "backfill", "table": "t", "key_column": "id", "set": {"x": "2"},
               "where": "x IS NULL"}])[0]
    assert plan.backfill_checkpoint_key(a) == plan.backfill_checkpoint_key(b)
    assert plan.backfill_checkpoint_key(a) != plan.backfill_checkpoint_key(c)
    assert plan.backfill_checkpoint_key(a) != plan.backfill_checkpoint_key(d)
    assert len(plan.backfill_checkpoint_key(a)) == 16

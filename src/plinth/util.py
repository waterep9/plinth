"""通用工具：规范化 JSON、摘要、标识符校验、SQL 字面量渲染。"""

from __future__ import annotations

import hashlib
import json
import re
import secrets
from typing import Any

IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,47}$")
INDEX_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,47}$")
ALLOWED_TYPES = ("INTEGER", "TEXT", "REAL", "BLOB")


def canonical(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def new_id(prefix: str, nbytes: int = 5) -> str:
    return f"{prefix}_{secrets.token_hex(nbytes)}"


def valid_identifier(name: Any) -> bool:
    return isinstance(name, str) and bool(IDENT_RE.match(name)) and not name.lower().startswith("sqlite_")


def sql_ident(name: str) -> str:
    """已通过 valid_identifier 校验的标识符渲染为双引号形式。"""
    return '"' + name.replace('"', '""') + '"'


def sql_literal(value: Any) -> str:
    """把 JSON 标量渲染为 SQL 字面量（不接受 bool / 容器）。"""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        raise ValueError("默认值不支持布尔类型")
    if isinstance(value, int):
        return str(int(value))
    if isinstance(value, float):
        return repr(float(value))
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    raise ValueError("默认值只支持整数、浮点数、字符串或 null")


def check_expression(expr: Any, field: str, max_len: int = 500) -> str:
    """校验用户提供的数据表达式/条件：只做防误伤与词法安全检查，不做完整 SQL 解析。

    拒绝：空串、含分号/注释符/NUL、单引号不闭合、长度超限。
    """
    if not isinstance(expr, str):
        raise ValueError(f"{field} 必须是字符串")
    text = expr.strip()
    if not text:
        raise ValueError(f"{field} 不能为空")
    if len(text) > max_len:
        raise ValueError(f"{field} 超过 {max_len} 字符")
    for bad in (";", "--", "/*", "*/", "\x00", "?"):
        if bad in text:
            raise ValueError(f"{field} 不允许包含 {bad!r}")
    # 单引号必须成对出现（逐字符扫描，'' 视为转义）
    i = 0
    in_quote = False
    while i < len(text):
        ch = text[i]
        if in_quote:
            if ch == "'":
                if i + 1 < len(text) and text[i + 1] == "'":
                    i += 2
                    continue
                in_quote = False
        else:
            if ch == "'":
                in_quote = True
        i += 1
    if in_quote:
        raise ValueError(f"{field} 单引号未闭合")
    return text

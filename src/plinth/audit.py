"""防篡改审计哈希链。

每条记录：hash = sha256(prev_hash | ts(%.6f) | actor | action | target | detail_json)
- 创世 prev_hash = 64 个 "0"；
- detail 以规范化 JSON 字符串原样落库，校验时直接对落库字符串重算；
- ts 入库前 round(ts, 6)，校验时用 "%.6f" 格式化，保证跨平台一致。
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from .util import canonical

GENESIS = "0" * 64


class AuditLog:
    def append(self, conn: Any, ts: float, actor: str, action: str, target: str,
               detail: dict[str, Any] | None = None) -> int:
        prev_row = conn.execute("SELECT hash FROM audit_log ORDER BY id DESC LIMIT 1").fetchone()
        prev = prev_row["hash"] if prev_row is not None else GENESIS
        ts_r = round(float(ts), 6)
        detail_json = canonical(detail or {})
        raw = f"{prev}|{ts_r:.6f}|{actor}|{action}|{target}|{detail_json}"
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        cur = conn.execute(
            "INSERT INTO audit_log(ts, actor, action, target, detail, prev_hash, hash) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (ts_r, actor, action, target, detail_json, prev, digest),
        )
        return int(cur.lastrowid)

    def list(self, conn: Any, limit: int = 100, offset: int = 0,
             after: int | None = None, action: str | None = None,
             target: str | None = None) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if after is not None:
            clauses.append("id > ?")
            params.append(int(after))
        if action:
            clauses.append("action = ?")
            params.append(action)
        if target:
            clauses.append("target = ?")
            params.append(target)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        rows = conn.execute(
            f"SELECT * FROM audit_log{where} ORDER BY id DESC LIMIT ? OFFSET ?",
            tuple(params) + (int(limit), int(offset)),
        ).fetchall()
        items: list[dict[str, Any]] = []
        for row in rows:
            try:
                detail = json.loads(row["detail"])
            except (ValueError, TypeError):
                detail = {}
            items.append({
                "id": row["id"],
                "ts": row["ts"],
                "actor": row["actor"],
                "action": row["action"],
                "target": row["target"],
                "detail": detail,
                "prev_hash": row["prev_hash"],
                "hash": row["hash"],
            })
        return items

    def count(self, conn: Any) -> int:
        row = conn.execute("SELECT COUNT(*) AS c FROM audit_log").fetchone()
        return int(row["c"])

    def count_filtered(self, conn: Any, after: int | None = None,
                       action: str | None = None, target: str | None = None) -> int:
        clauses: list[str] = []
        params: list[Any] = []
        if after is not None:
            clauses.append("id > ?")
            params.append(int(after))
        if action:
            clauses.append("action = ?")
            params.append(action)
        if target:
            clauses.append("target = ?")
            params.append(target)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        row = conn.execute(f"SELECT COUNT(*) AS c FROM audit_log{where}", tuple(params)).fetchone()
        return int(row["c"])

    def verify(self, conn: Any) -> dict[str, Any]:
        rows = conn.execute("SELECT * FROM audit_log ORDER BY id ASC").fetchall()
        prev = GENESIS
        checked = 0
        for row in rows:
            checked += 1
            if row["prev_hash"] != prev:
                return {"ok": False, "checked": checked, "total": len(rows), "broken_at": row["id"],
                        "reason": "prev_hash 与上一条记录不衔接", "head": prev}
            raw = (f"{prev}|{round(float(row['ts']), 6):.6f}|{row['actor']}|{row['action']}"
                   f"|{row['target']}|{row['detail']}")
            digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
            if digest != row["hash"]:
                return {"ok": False, "checked": checked, "total": len(rows), "broken_at": row["id"],
                        "reason": "记录内容与 hash 不匹配", "head": prev}
            prev = row["hash"]
        return {"ok": True, "checked": checked, "total": len(rows), "broken_at": None,
                "reason": None, "head": prev}

"""Plinth HTTP 基准压测：读路径、静态护栏、变更集发布与完整发布周期。

准备工作（独立空库 + 高限流阈值 + 后台 worker 线程，周期模式依赖 worker 执行作业）：

    export PLINTH_DB=D:/tmp/plinth-bench/plinth.db
    export PLINTH_TARGETS_DIR=D:/tmp/plinth-bench/targets
    export PLINTH_WORKERS=1 PLINTH_WORKER_INTERVAL=0.02
    export PLINTH_RATE_CAPACITY=1000000 PLINTH_RATE_REFILL=1000000
    .venv/Scripts/python.exe -m plinth.cli serve --port 8093

运行：

    .venv/Scripts/python.exe scripts/bench.py \
        --base-url http://127.0.0.1:8093 \
        --token-file D:/tmp/plinth-bench/plinth.token \
        --modes read,lint,publish,cycle --concurrency 1,4,8 --calls 20

说明：脚本通过 API 自行创建 bench 专用 Key、目标库与表，不依赖 seed。
吞吐按「全部线程都进入负载窗口」计算，线程建连与准备阶段不计入。
"""

from __future__ import annotations

import argparse
import json
import math
import threading
import time
from pathlib import Path
from typing import Any, Callable

import httpx


def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    data = sorted(values)
    idx = min(len(data) - 1, max(0, math.ceil(p / 100.0 * len(data)) - 1))
    return data[idx]


def run_load(base_url: str, headers: dict[str, str],
             task_factory: Callable[[int], Callable[[httpx.Client, int], tuple[int, float]]],
             concurrency: int, calls: int, timeout: float) -> dict[str, Any]:
    """每线程一个 httpx.Client + 独立任务；Barrier 对齐后只统计负载窗口。"""
    tasks = [task_factory(tid) for tid in range(concurrency)]
    latencies: list[list[float]] = [[] for _ in range(concurrency)]
    statuses: list[dict[int, int]] = [{} for _ in range(concurrency)]
    starts = [0.0] * concurrency
    ends = [0.0] * concurrency
    failures: list[str] = []
    barrier = threading.Barrier(concurrency + 1)

    def worker(tid: int, task: Callable[[httpx.Client, int], tuple[int, float]]) -> None:
        with httpx.Client(base_url=base_url, headers=headers, timeout=timeout, trust_env=False) as client:
            try:
                client.get("/healthz")
                barrier.wait()
                starts[tid] = time.perf_counter()
                for i in range(calls):
                    code, ms = task(client, i)
                    latencies[tid].append(ms)
                    statuses[tid][code] = statuses[tid].get(code, 0) + 1
                ends[tid] = time.perf_counter()
            except Exception as exc:  # noqa: BLE001 - 压测需汇报真实失败原因
                failures.append(f"thread-{tid}: {type(exc).__name__}: {exc}")
                barrier.abort()

    threads = [threading.Thread(target=worker, args=(tid, tasks[tid])) for tid in range(concurrency)]
    for t in threads:
        t.start()
    try:
        barrier.wait(timeout=60)
    except threading.BrokenBarrierError:
        pass
    for t in threads:
        t.join(timeout=180)

    flat = [x for row in latencies for x in row]
    total = sum(sum(s.values()) for s in statuses)
    merged: dict[int, int] = {}
    for s in statuses:
        for k, v in s.items():
            merged[k] = merged.get(k, 0) + v
    window = max(ends) - min(starts) if flat and max(ends) > 0 else 0.0
    errors = sum(v for code, v in merged.items() if code >= 500 or code == 0)
    return {
        "requests": total, "errors": errors, "seconds": round(window, 3),
        "rps": round(total / window, 1) if window > 0 else 0.0,
        "p50": round(pct(flat, 50), 2), "p95": round(pct(flat, 95), 2),
        "p99": round(pct(flat, 99), 2), "statuses": merged, "failures": failures,
    }


class Bench:
    def __init__(self, base_url: str, admin_token: str, run_id: str, timeout: float) -> None:
        self.base = base_url.rstrip("/")
        self.timeout = timeout
        self.run_id = run_id
        self.admin = {"X-API-Key": admin_token}
        self.client = httpx.Client(base_url=self.base, timeout=timeout, trust_env=False)

    def close(self) -> None:
        self.client.close()

    def post(self, path: str, body: Any = None, headers: dict[str, str] | None = None,
             expect: int | None = None) -> dict[str, Any]:
        r = self.client.post(path, json=body, headers=headers or self.admin)
        if expect is not None and r.status_code != expect:
            raise RuntimeError(f"POST {path} -> {r.status_code} {r.text[:300]}")
        r.raise_for_status()
        return r.json()

    def mkkey(self, name: str, scopes: list[str]) -> dict[str, str]:
        data = self.post("/api/v1/keys", {"name": name, "scopes": scopes}, expect=201)
        return {"X-API-Key": data["token"]}

    def mk_target(self, name: str) -> str:
        data = self.post("/api/v1/targets", {"name": name, "note": "bench"}, expect=201)
        return data["target"]["id"]

    def seed_base(self, tid: str, ops: dict[str, str], appr: dict[str, str]) -> None:
        """给目标库执行一条基线表（用于 publish/cycle 的 lint 与执行环境）。"""
        cs = self.post(f"/api/v1/targets/{tid}/changesets",
                       {"title": "bench baseline", "steps": [
                           {"op": "create_table", "table": "base", "columns": [
                               {"name": "id", "type": "INTEGER", "primary_key": True},
                               {"name": "v", "type": "TEXT"}]}
                       ]}, headers=ops, expect=201)["changeset"]
        rel = self.post(f"/api/v1/targets/{tid}/releases",
                        {"changeset_id": cs["id"], "note": "baseline"}, headers=ops, expect=201)["release"]
        self.post(f"/api/v1/releases/{rel['id']}/approve", headers=appr)
        deadline = time.time() + 15.0
        while time.time() < deadline:
            view = self.client.get(f"/api/v1/releases/{rel['id']}", headers=ops).json()["release"]
            if view["state"] == "succeeded":
                return
            if view["state"] in ("failed", "cancelled", "rollback_failed"):
                raise RuntimeError(f"基线发布失败: {view.get('error')}")
            time.sleep(0.02)
        raise RuntimeError("基线发布超时（请确认服务以 PLINTH_WORKERS=1 启动）")


def main() -> int:
    ap = argparse.ArgumentParser(description="Plinth HTTP 压测")
    ap.add_argument("--base-url", default="http://127.0.0.1:8093")
    ap.add_argument("--token-file", default="data/plinth.token")
    ap.add_argument("--token", default="")
    ap.add_argument("--modes", default="read,lint,publish,cycle")
    ap.add_argument("--concurrency", default="1,4,8")
    ap.add_argument("--calls", type=int, default=20, help="每线程每档请求数（cycle 模式为完整发布周期数）")
    ap.add_argument("--timeout", type=float, default=20.0)
    args = ap.parse_args()

    token = args.token or Path(args.token_file).read_text(encoding="utf-8").strip()
    run_id = f"{int(time.time()) % 100000}"
    bench = Bench(args.base_url, token, run_id, args.timeout)
    modes = [m.strip() for m in args.modes.split(",") if m.strip()]
    levels = [int(c) for c in args.concurrency.split(",") if c.strip()]
    max_c = max(levels)

    ops = bench.mkkey(f"bench-ops-{run_id}", ["read", "write"])
    appr = bench.mkkey(f"bench-appr-{run_id}", ["read", "approve"])
    print(f"run_id={run_id} · 创建 bench 目标与 Key ...")
    read_target = bench.mk_target(f"bench-read-{run_id}")
    bench.seed_base(read_target, ops, appr)
    lint_target = bench.mk_target(f"bench-lint-{run_id}")
    bench.seed_base(lint_target, ops, appr)
    pub_targets = [bench.mk_target(f"bench-pub-{run_id}-{tid}") for tid in range(max_c)]
    for tid in pub_targets:
        bench.seed_base(tid, ops, appr)
    cycle_targets = [bench.mk_target(f"bench-cycle-{run_id}-{tid}") for tid in range(max_c)]
    for tid in cycle_targets:
        bench.seed_base(tid, ops, appr)
    results: dict[str, Any] = {"run_id": run_id, "calls": args.calls, "modes": {}}

    # ---------------- read：overview / 目标详情 / 发布列表 轮转 ----------------
    if "read" in modes:
        def read_factory(tid: int) -> Callable[[httpx.Client, int], tuple[int, float]]:
            def task(client: httpx.Client, i: int) -> tuple[int, float]:
                path = ["/api/v1/overview", f"/api/v1/targets/{read_target}",
                        f"/api/v1/releases?target_id={read_target}"][i % 3]
                t0 = time.perf_counter()
                r = client.get(path, headers=ops)
                return r.status_code, (time.perf_counter() - t0) * 1000.0
            return task

        rows = []
        for c in levels:
            m = run_load(args.base_url, ops, read_factory, c, args.calls, args.timeout)
            rows.append({"concurrency": c, **m})
            print(f"read    c={c:2d} rps={m['rps']:8.1f} p50={m['p50']:7.2f}ms "
                  f"p99={m['p99']:7.2f}ms err={m['errors']}")
        results["modes"]["read"] = rows

    # ---------------- lint：静态护栏（内存 Schema 推演） ----------------
    if "lint" in modes:
        lint_plan = [
            {"op": "add_column", "table": "base", "column": {"name": "note", "type": "TEXT"}},
            {"op": "backfill", "table": "base", "key_column": "id",
             "set": {"note": "'x'"}, "where": "note IS NULL", "batch_size": 200},
            {"op": "verify", "table": "base", "check": "zero_rows", "condition": "note IS NULL"},
        ]

        def lint_factory(tid: int) -> Callable[[httpx.Client, int], tuple[int, float]]:
            def task(client: httpx.Client, i: int) -> tuple[int, float]:
                t0 = time.perf_counter()
                r = client.post(f"/api/v1/targets/{lint_target}/changesets/lint",
                                json={"steps": lint_plan}, headers=ops)
                return r.status_code, (time.perf_counter() - t0) * 1000.0
            return task

        rows = []
        for c in levels:
            m = run_load(args.base_url, ops, lint_factory, c, args.calls, args.timeout)
            rows.append({"concurrency": c, **m})
            print(f"lint    c={c:2d} rps={m['rps']:8.1f} p50={m['p50']:7.2f}ms "
                  f"p99={m['p99']:7.2f}ms err={m['errors']}")
        results["modes"]["lint"] = rows

    # ---------------- publish：不可变变更集版本递增写入 ----------------
    if "publish" in modes:
        def publish_factory(tid: int) -> Callable[[httpx.Client, int], tuple[int, float]]:
            target = pub_targets[tid % len(pub_targets)]
            body = {"title": f"bench publish {tid}", "steps": [
                {"op": "create_table", "table": f"bench_pub_{tid}", "columns": [
                    {"name": "id", "type": "INTEGER", "primary_key": True},
                    {"name": "v", "type": "TEXT"}]}
            ]}

            def task(client: httpx.Client, i: int) -> tuple[int, float]:
                t0 = time.perf_counter()
                r = client.post(f"/api/v1/targets/{target}/changesets", json=body, headers=ops)
                return r.status_code, (time.perf_counter() - t0) * 1000.0
            return task

        rows = []
        for c in levels:
            m = run_load(args.base_url, ops, publish_factory, c, args.calls, args.timeout)
            rows.append({"concurrency": c, **m})
            print(f"publish c={c:2d} rps={m['rps']:8.1f} p50={m['p50']:7.2f}ms "
                  f"p99={m['p99']:7.2f}ms err={m['errors']}")
        results["modes"]["publish"] = rows

    # ---------------- cycle：提交 → 建单 → 审批 → worker 执行 → 终态 ----------------
    if "cycle" in modes:
        def cycle_factory(tid: int) -> Callable[[httpx.Client, int], tuple[int, float]]:
            target = cycle_targets[tid % len(cycle_targets)]
            table = f"cyc_{tid}"

            def task(client: httpx.Client, i: int) -> tuple[int, float]:
                t0 = time.perf_counter()
                body = {"title": f"bench cycle {tid}-{i}", "steps": [
                    {"op": "create_table", "table": f"{table}_{i}", "columns": [
                        {"name": "id", "type": "INTEGER", "primary_key": True},
                        {"name": "v", "type": "TEXT"}]}
                ]}
                r = client.post(f"/api/v1/targets/{target}/changesets", json=body, headers=ops)
                if r.status_code != 201:
                    return r.status_code, (time.perf_counter() - t0) * 1000.0
                cs = r.json()["changeset"]
                r = client.post(f"/api/v1/targets/{target}/releases",
                                json={"changeset_id": cs["id"], "note": ""}, headers=ops)
                if r.status_code != 201:
                    return r.status_code, (time.perf_counter() - t0) * 1000.0
                rel = r.json()["release"]
                r = client.post(f"/api/v1/releases/{rel['id']}/approve", headers=appr)
                if r.status_code != 200:
                    return r.status_code, (time.perf_counter() - t0) * 1000.0
                deadline = time.time() + 15.0
                state = "queued"
                while time.time() < deadline:
                    rr = client.get(f"/api/v1/releases/{rel['id']}", headers=ops)
                    state = rr.json()["release"]["state"]
                    if state in ("succeeded", "failed", "cancelled", "rollback_failed"):
                        break
                    time.sleep(0.005)
                ms = (time.perf_counter() - t0) * 1000.0
                return (200 if state == "succeeded" else 500), ms
            return task

        rows = []
        for c in levels:
            m = run_load(args.base_url, ops, cycle_factory, c, args.calls, args.timeout)
            rows.append({"concurrency": c, **m})
            print(f"cycle   c={c:2d} cycles/s={m['rps']:8.1f} p50={m['p50']:7.2f}ms "
                  f"p99={m['p99']:7.2f}ms err={m['errors']}")
        results["modes"]["cycle"] = rows

    out = Path("bench-results.json")
    out.write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"\n结果已写入 {out.resolve()}")
    any_errors = any(row["errors"] for rows in results["modes"].values() for row in rows)
    return 1 if any_errors else 0


if __name__ == "__main__":
    raise SystemExit(main())

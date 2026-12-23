"""Plinth 命令行：serve / seed / verify / info / worker。"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from typing import Any

from . import __version__
from .bootstrap import ensure_admin_key
from .clock import Clock
from .config import Settings
from .db import Database
from .engine import Engine
from .errors import ApiError
from .seed import seed_demo


def _add_db_option(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--db", default=argparse.SUPPRESS,
                        help="控制面 SQLite 路径（也可写在子命令之前）")


def build_parser() -> argparse.ArgumentParser:
    default_db = os.environ.get("PLINTH_DB", "data/plinth.db")
    parser = argparse.ArgumentParser(prog="plinth", description="Plinth — 数据库 Schema 变更编排平台")
    parser.add_argument("--version", action="version", version=f"plinth {__version__}")
    parser.add_argument("--db", default=default_db,
                        help="控制面 SQLite 路径（默认 data/plinth.db 或 PLINTH_DB）")
    sub = parser.add_subparsers(dest="command", required=True)

    p_serve = sub.add_parser("serve", help="启动 API、控制台与后台 worker")
    _add_db_option(p_serve)
    p_serve.add_argument("--host", default=os.environ.get("PLINTH_HOST", "127.0.0.1"))
    p_serve.add_argument("--port", type=int, default=int(os.environ.get("PLINTH_PORT", "8080")))
    p_serve.add_argument("--no-worker", action="store_true", help="不启动进程内 worker 线程")

    p_seed = sub.add_parser("seed", help="写入演示数据（要求空库）")
    _add_db_option(p_seed)
    p_seed.add_argument("--token-file", default=None, help="管理员令牌输出路径（默认 <db>.token）")
    p_seed.add_argument("--tokens-file", default=None,
                        help="全部演示令牌输出路径（默认与 db 同目录 demo_tokens.json）")

    p_verify = sub.add_parser("verify", help="完整性与审计哈希链巡检")
    _add_db_option(p_verify)
    p_verify.add_argument("--json", action="store_true", dest="as_json", help="输出完整 JSON 报告")

    p_info = sub.add_parser("info", help="打印总览计数（JSON）")
    _add_db_option(p_info)

    p_worker = sub.add_parser("worker", help="独立 worker 进程（可多开）")
    _add_db_option(p_worker)
    p_worker.add_argument("--once", action="store_true", help="只处理一轮后退出")
    p_worker.add_argument("--max-jobs", type=int, default=1, help="--once 时最多处理几个作业")
    p_worker.add_argument("--interval", type=float, default=0.2, help="空闲轮询间隔（秒）")
    return parser


def _engine_for(db_path: str) -> tuple[Engine, Database, Settings]:
    settings = Settings.from_env()
    settings.db_path = db_path
    settings.start_worker = False
    db = Database(db_path)
    engine = Engine(db, settings, clock=Clock())
    return engine, db, settings


def _cmd_serve(args: argparse.Namespace) -> int:
    import uvicorn

    from .api import create_app

    settings = Settings.from_env()
    settings.db_path = args.db
    if args.no_worker:
        settings.start_worker = False
    app = create_app(settings=settings)
    print(f"Plinth 服务启动：http://{args.host}:{args.port}")
    print(f"控制台：http://{args.host}:{args.port}/?token=<管理员令牌>")
    print(f"管理员令牌文件：{settings.resolved_token_file}")
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")
    return 0


def _cmd_seed(args: argparse.Namespace) -> int:
    settings = Settings.from_env()
    settings.db_path = args.db
    settings.start_worker = False
    db = Database(args.db)
    engine = Engine(db, settings, clock=Clock())
    token_file = args.token_file or settings.resolved_token_file
    tokens_file = args.tokens_file or os.path.join(
        os.path.dirname(os.path.abspath(args.db)), "demo_tokens.json"
    )
    try:
        ensure_admin_key(engine, token_file, settings.admin_token)
        result = seed_demo(engine, token_file=token_file, tokens_file=tokens_file)
    except ApiError as exc:
        if exc.code == "already_seeded":
            print(exc.message)
            return 0
        print(json.dumps(exc.as_dict(), ensure_ascii=False), file=sys.stderr)
        return 1
    finally:
        db.close()
    ov = result["overview"]
    print("演示数据已写入：", args.db)
    print(f"  目标库 {ov['targets']['total']} 个（漂移 {ov['targets']['drifted']} 个）")
    print(f"  变更集 {ov['changesets']['total']} 个 · 发布单 {sum(ov['releases']['by_state'].values())} 张"
          f"（活跃 {ov['releases']['active']}）")
    print(f"  回填检查点 {ov['backfills']['total']} 个 · 审计 {ov['audit_entries']} 条")
    print(f"  目标 ID：{json.dumps(result['targets'], ensure_ascii=False)}")
    print(f"  发布单 ID：{json.dumps(result['releases'], ensure_ascii=False)}")
    print(f"管理员令牌文件：{result['token_file']}")
    print(f"全部演示令牌：{tokens_file}")
    for name, token in result["tokens"].items():
        print(f"  {name:16s} {token}")
    return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    engine, db, _settings = _engine_for(args.db)
    try:
        report = engine.integrity()
    finally:
        db.close()
    if args.as_json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(f"integrity: {'OK' if report['ok'] else 'FAILED'}  checked_at={report['checked_at']:.3f}")
        print(f"  audit: ok={report['audit']['ok']} checked={report['audit']['checked']} "
              f"broken_at={report['audit']['broken_at']}")
        stats = report["stats"]
        print(f"  targets={stats['targets']} changesets={stats['changesets']} "
              f"releases={stats['releases']} step_runs={stats['step_runs']} jobs={stats['jobs']}")
        print(f"  drift targets: {len(report['drift'])}")
        for item in report["drift"]:
            print(f"   - {item['name']} ({item['target_id']}) live={item['live_fingerprint'][:12]} "
                  f"expected={item['expected_fingerprint'][:12]}")
        if report["issues"]:
            print(f"  issues ({len(report['issues'])}):")
            for issue in report["issues"]:
                print("   -", json.dumps(issue, ensure_ascii=False))
    return 0 if report["ok"] else 1


def _cmd_info(args: argparse.Namespace) -> int:
    engine, db, _settings = _engine_for(args.db)
    try:
        overview: dict[str, Any] = engine.overview()
    finally:
        db.close()
    print(json.dumps(overview, ensure_ascii=False, indent=2))
    return 0


def _cmd_worker(args: argparse.Namespace) -> int:
    engine, db, _settings = _engine_for(args.db)
    processed_total = 0
    try:
        while True:
            res = engine.tick(max_jobs=max(1, args.max_jobs))
            processed_total += len(res["processed"])
            if args.once:
                print(json.dumps({"worker": res["worker"], "processed": res["processed"],
                                  "remaining": res["remaining"]}, ensure_ascii=False))
                return 0
            if not res["processed"]:
                time.sleep(max(0.01, args.interval))
    except KeyboardInterrupt:
        print(f"worker 退出，共处理 {processed_total} 个作业")
        return 0
    finally:
        db.close()


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "serve":
        return _cmd_serve(args)
    if args.command == "seed":
        return _cmd_seed(args)
    if args.command == "verify":
        return _cmd_verify(args)
    if args.command == "info":
        return _cmd_info(args)
    if args.command == "worker":
        return _cmd_worker(args)
    parser.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

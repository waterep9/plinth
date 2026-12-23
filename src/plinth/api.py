"""FastAPI 接口层：鉴权、作用域、限流、请求体上限、严格模型、幂等键与错误映射。

路由只做协议转换；全部领域规则在 `engine.Engine`。
- 写接口通过 `Idempotency-Key` 把「查重 + 业务变更 + 审计 + 响应落库」放进同一个 SQLite 写事务；
- 执行由后台 worker 线程或 `POST /api/v1/admin/tick` 驱动（同一套租约队列）；
- 所有响应错误统一为 `{"error": code, "message": ..., **extra}`。
"""

from __future__ import annotations

import hashlib
import logging
import math
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, ConfigDict, Field
from starlette.exceptions import HTTPException as StarletteHTTPException

from . import __version__
from .audit import canonical
from .bootstrap import ensure_admin_key
from .clock import Clock
from .config import Settings
from .db import Database
from .engine import Engine
from .errors import ApiError
from .security import Principal

log = logging.getLogger("plinth")


# ---------------------------------------------------------------------------
# 严格请求模型：拒绝 "1"→1、true→1 隐式强转与未知字段
# ---------------------------------------------------------------------------


class StrictModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")


class TargetIn(StrictModel):
    name: str
    note: str = ""


class LintIn(StrictModel):
    steps: list[Any]
    allow_destructive: bool = False


class ChangesetIn(StrictModel):
    title: str
    description: str = ""
    steps: list[Any]
    allow_destructive: bool = False


class ReleaseIn(StrictModel):
    changeset_id: str
    note: str = ""


class RejectIn(StrictModel):
    reason: str = ""


class RollbackIn(StrictModel):
    force: bool = False


class KeyIn(StrictModel):
    name: str = Field(min_length=1, max_length=64)
    scopes: list[str] = Field(min_length=1)


class TickIn(StrictModel):
    max_jobs: int = 1


# ---------------------------------------------------------------------------
# 请求体上限中间件（不预读请求体，包装 receive 累计字节）
# ---------------------------------------------------------------------------


class _PayloadTooLarge(Exception):
    pass


class BodyLimitMiddleware:
    def __init__(self, app: Any, max_bytes: int) -> None:
        self.app = app
        self.max_bytes = int(max_bytes)

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = {k.lower(): v for k, v in scope.get("headers", [])}
        raw_cl = headers.get(b"content-length")
        if raw_cl:
            try:
                if int(raw_cl) > self.max_bytes:
                    await self._reject(send)
                    return
            except ValueError:
                pass
        total = 0
        response_started = False

        async def limited_receive() -> dict[str, Any]:
            nonlocal total
            message = await receive()
            if message["type"] == "http.request":
                total += len(message.get("body", b""))
                if total > self.max_bytes:
                    raise _PayloadTooLarge()
            return message

        async def tracked_send(message: dict[str, Any]) -> None:
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self.app(scope, limited_receive, tracked_send)
        except _PayloadTooLarge:
            if not response_started:
                await self._reject(send)

    @staticmethod
    async def _reject(send: Any) -> None:
        body = canonical({"error": "payload_too_large", "message": "请求体超过大小限制"}).encode("utf-8")
        await send({
            "type": "http.response.start", "status": 413,
            "headers": [(b"content-type", b"application/json; charset=utf-8"),
                        (b"content-length", str(len(body)).encode())],
        })
        await send({"type": "http.response.body", "body": body})


# ---------------------------------------------------------------------------
# 后台 worker 线程
# ---------------------------------------------------------------------------


def _worker_loop(engine: Engine, settings: Settings, stop: threading.Event) -> None:
    interval = max(0.01, settings.worker_interval)
    while not stop.is_set():
        try:
            result = engine.tick(max_jobs=1)
            busy = bool(result["processed"])
        except Exception:
            log.exception("plinth worker tick failed")
            busy = False
        if not busy:
            stop.wait(interval)


# ---------------------------------------------------------------------------
# 应用工厂
# ---------------------------------------------------------------------------


def create_app(settings: Settings | None = None, clock: Clock | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    clock = clock or Clock()
    db = Database(settings.db_path)
    engine = Engine(db, settings, clock)
    ensure_admin_key(engine, settings.resolved_token_file, settings.admin_token)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        stop = threading.Event()
        threads: list[threading.Thread] = []
        app.state.stop_event = stop
        app.state.worker_threads = threads
        if settings.start_worker:
            t = threading.Thread(target=_worker_loop, args=(engine, settings, stop),
                                 name="plinth-worker", daemon=True)
            t.start()
            threads.append(t)
        try:
            yield
        finally:
            stop.set()
            for t in threads:
                t.join(timeout=2.0)

    app = FastAPI(
        title="Plinth — 数据库 Schema 变更编排平台",
        version=__version__,
        description=(
            "不可变变更集与静态护栏（Schema 内存推演）· 两阶段人工审批与职责分离 · "
            "租约 + 围栏令牌的可恢复执行引擎 · keyset 分页的在线分批回填（检查点续跑/限速/取消）· "
            "数据契约校验门禁 · Schema 漂移检测 · 可逆步骤自动回滚与强制部分回滚 · 防篡改审计链。"
        ),
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.clock = clock
    app.state.db = db
    app.state.engine = engine
    app.state.svc = engine

    def require(*scopes: str):
        def dep(request: Request) -> Principal:
            token = ""
            auth = request.headers.get("authorization", "")
            if auth.lower().startswith("bearer "):
                token = auth[7:].strip()
            if not token:
                token = request.headers.get("x-api-key", "").strip()
            if not token:
                engine.metrics.inc("plinth_auth_failures_total")
                raise ApiError(401, "unauthorized", "缺少 API Key（X-API-Key 或 Authorization: Bearer）")
            principal = engine.authenticate(token)
            if principal is None:
                engine.metrics.inc("plinth_auth_failures_total")
                raise ApiError(401, "invalid_token", "API Key 无效或已停用")
            ok, wait = engine.limiter.check(principal.id, engine.clock.now())
            if not ok:
                engine.metrics.inc("plinth_rate_limited_total")
                raise ApiError(429, "rate_limited", "API Key 触发限流", extra={"retry_after": wait})
            if scopes and not principal.allows(*scopes):
                raise ApiError(403, "insufficient_scope", f"缺少作用域：{' 或 '.join(scopes)}")
            return principal
        return dep

    # ---------------- 异常映射 ----------------

    @app.exception_handler(ApiError)
    async def handle_api_error(_request: Request, exc: ApiError) -> JSONResponse:
        headers: dict[str, str] = {}
        if exc.status_code == 429:
            retry = exc.extra.get("retry_after")
            headers["Retry-After"] = str(max(1, int(math.ceil(float(retry or 1.0)))))
        return JSONResponse(status_code=exc.status_code, content=exc.as_dict(), headers=headers)

    @app.exception_handler(RequestValidationError)
    async def handle_validation(_request: Request, exc: RequestValidationError) -> JSONResponse:
        details = []
        for err in exc.errors()[:20]:
            details.append({
                "loc": [str(x) for x in err.get("loc", [])],
                "msg": str(err.get("msg", "")),
                "type": str(err.get("type", "")),
            })
        return JSONResponse(status_code=400, content={
            "error": "invalid_request", "message": "请求参数校验失败", "details": details,
        })

    @app.exception_handler(StarletteHTTPException)
    async def handle_http(_request: Request, exc: StarletteHTTPException) -> JSONResponse:
        code = {404: "not_found", 405: "method_not_allowed"}.get(exc.status_code, "http_error")
        return JSONResponse(status_code=exc.status_code,
                            content={"error": code, "message": str(exc.detail)})

    @app.exception_handler(Exception)
    async def handle_unexpected(_request: Request, exc: Exception) -> JSONResponse:
        log.exception("unhandled error: %s", exc)
        return JSONResponse(status_code=500, content={"error": "internal_error", "message": "服务内部错误"})

    @app.middleware("http")
    async def metrics_middleware(request: Request, call_next: Any) -> Any:
        try:
            response = await call_next(request)
        except Exception:
            engine.metrics.inc("plinth_http_requests_total",
                               {"method": request.method, "status": "500"})
            raise
        engine.metrics.inc("plinth_http_requests_total",
                           {"method": request.method, "status": str(response.status_code)})
        return response

    # 最后注册 → 位于用户中间件最外层，才能捕获读取请求体过程中抛出的超限异常
    app.add_middleware(BodyLimitMiddleware, max_bytes=settings.max_body_bytes)

    # ---------------- 工具函数 ----------------

    def now() -> float:
        return engine.clock.now()

    def idem_for(request: Request, principal: Principal, body: Any = None) -> dict[str, Any] | None:
        raw = request.headers.get("idempotency-key")
        if raw is None:
            return None
        key = raw.strip()
        if not key or len(key) > 128:
            raise ApiError(400, "invalid_idempotency_key", "Idempotency-Key 长度必须在 1..128 之间")
        path = request.url.path + (("?" + request.url.query) if request.url.query else "")
        body_sha = hashlib.sha256(canonical(body).encode("utf-8")).hexdigest()
        return {
            "key_id": principal.id, "idem_key": key, "method": request.method,
            "path": path, "body_sha": body_sha,
        }

    def reply(result: tuple[int, dict[str, Any], bool]) -> JSONResponse:
        status, payload, replayed = result
        headers = {"Idempotent-Replay": "true"} if replayed else None
        return JSONResponse(status_code=status, content=payload, headers=headers)

    # ---------------- 基础 ----------------

    @app.get("/healthz")
    def healthz() -> dict[str, Any]:
        return {"status": "ok", "version": __version__, "time": now()}

    @app.get("/", include_in_schema=False)
    def index() -> Any:
        path = Path(settings.static_dir) / "index.html"
        if not path.exists():
            return JSONResponse(status_code=404, content={"error": "console_missing", "message": "控制台静态文件不存在"})
        return FileResponse(str(path), media_type="text/html; charset=utf-8",
                            headers={"Cache-Control": "no-cache"})

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics(principal: Principal = Depends(require("metrics"))) -> PlainTextResponse:
        return PlainTextResponse(engine.metrics_text(),
                                 media_type="text/plain; version=0.0.4; charset=utf-8")

    @app.get("/api/v1/overview")
    def overview(principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.overview()

    # ---------------- 目标库 ----------------

    @app.post("/api/v1/targets", status_code=201)
    def create_target(body: TargetIn, request: Request,
                      principal: Principal = Depends(require("write"))) -> JSONResponse:
        idem = idem_for(request, principal, body.model_dump(mode="json"))
        return reply(engine.register_target(body.name, body.note, actor=principal.actor, idem=idem))

    @app.get("/api/v1/targets")
    def list_targets(principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.list_targets()

    @app.get("/api/v1/targets/{target_id}")
    def get_target(target_id: str, principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.get_target(target_id)

    @app.get("/api/v1/targets/{target_id}/schema")
    def get_target_schema(target_id: str, principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.get_target_schema(target_id)

    @app.get("/api/v1/targets/{target_id}/drift")
    def get_drift(target_id: str, principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.drift_report(target_id)

    @app.post("/api/v1/targets/{target_id}/drift/check")
    def check_drift(target_id: str, request: Request,
                    principal: Principal = Depends(require("write"))) -> JSONResponse:
        idem = idem_for(request, principal, None)
        return reply(engine.check_drift(target_id, actor=principal.actor, idem=idem))

    @app.post("/api/v1/targets/{target_id}/drift/adopt")
    def adopt_drift(target_id: str, request: Request,
                    principal: Principal = Depends(require("write"))) -> JSONResponse:
        idem = idem_for(request, principal, None)
        return reply(engine.adopt_drift(target_id, actor=principal.actor, idem=idem))

    # ---------------- 变更集 ----------------

    @app.post("/api/v1/targets/{target_id}/changesets/lint")
    def lint_changeset(target_id: str, body: LintIn,
                       principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.lint_draft(target_id, body.steps, body.allow_destructive)

    @app.post("/api/v1/targets/{target_id}/changesets", status_code=201)
    def publish_changeset(target_id: str, body: ChangesetIn, request: Request,
                          principal: Principal = Depends(require("write"))) -> JSONResponse:
        idem = idem_for(request, principal, body.model_dump(mode="json"))
        return reply(engine.publish_changeset(
            target_id, body.title, body.description, body.steps, body.allow_destructive,
            actor=principal.actor, actor_id=principal.id, idem=idem,
        ))

    @app.get("/api/v1/targets/{target_id}/changesets")
    def list_target_changesets(target_id: str,
                               principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.list_changesets(target_id)

    @app.get("/api/v1/changesets")
    def list_changesets(principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.list_changesets()

    @app.get("/api/v1/changesets/{changeset_id}")
    def get_changeset(changeset_id: str, principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.get_changeset(changeset_id)

    # ---------------- 发布单 ----------------

    @app.post("/api/v1/targets/{target_id}/releases", status_code=201)
    def create_release(target_id: str, body: ReleaseIn, request: Request,
                       principal: Principal = Depends(require("write"))) -> JSONResponse:
        idem = idem_for(request, principal, body.model_dump(mode="json"))
        return reply(engine.create_release(
            target_id, body.changeset_id, body.note,
            actor=principal.actor, actor_id=principal.id, idem=idem,
        ))

    @app.get("/api/v1/releases")
    def list_releases(target_id: str | None = None, state: str | None = None,
                      limit: int = Query(100, ge=1, le=500),
                      principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.list_releases(target_id=target_id, state=state, limit=limit)

    @app.get("/api/v1/releases/{release_id}")
    def get_release(release_id: str, principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.get_release(release_id)

    @app.post("/api/v1/releases/{release_id}/approve")
    def approve_release(release_id: str, request: Request,
                        principal: Principal = Depends(require("approve"))) -> JSONResponse:
        idem = idem_for(request, principal, None)
        return reply(engine.approve_release(release_id, actor=principal.actor,
                                            actor_id=principal.id, idem=idem))

    @app.post("/api/v1/releases/{release_id}/reject")
    def reject_release(release_id: str, body: RejectIn, request: Request,
                       principal: Principal = Depends(require("approve"))) -> JSONResponse:
        idem = idem_for(request, principal, body.model_dump(mode="json"))
        return reply(engine.reject_release(release_id, body.reason, actor=principal.actor,
                                           actor_id=principal.id, idem=idem))

    @app.post("/api/v1/releases/{release_id}/cancel")
    def cancel_release(release_id: str, request: Request,
                       principal: Principal = Depends(require("write"))) -> JSONResponse:
        idem = idem_for(request, principal, None)
        return reply(engine.cancel_release(release_id, actor=principal.actor,
                                           actor_id=principal.id, idem=idem))

    @app.post("/api/v1/releases/{release_id}/rollback")
    def rollback_release(release_id: str, body: RollbackIn, request: Request,
                         principal: Principal = Depends(require("write"))) -> JSONResponse:
        idem = idem_for(request, principal, body.model_dump(mode="json"))
        return reply(engine.request_rollback(release_id, body.force, actor=principal.actor,
                                             actor_id=principal.id, idem=idem))

    # ---------------- 回填 / 作业 / 队列推进 ----------------

    @app.get("/api/v1/backfills")
    def list_backfills(target_id: str | None = None,
                       principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.list_backfills(target_id=target_id)

    @app.get("/api/v1/jobs")
    def list_jobs(limit: int = Query(100, ge=1, le=500),
                  principal: Principal = Depends(require("read"))) -> dict[str, Any]:
        return engine.list_jobs(limit=limit)

    @app.post("/api/v1/admin/tick")
    def admin_tick(body: TickIn, principal: Principal = Depends(require("admin"))) -> dict[str, Any]:
        if body.max_jobs < 0 or body.max_jobs > 20:
            raise ApiError(400, "invalid_request", "max_jobs 必须在 0..20 之间")
        return engine.tick(max_jobs=body.max_jobs)

    # ---------------- 审计 ----------------

    @app.get("/api/v1/audit")
    def list_audit(limit: int = Query(100, ge=1, le=500), offset: int = Query(0, ge=0),
                   after: int | None = None, action: str | None = None, target: str | None = None,
                   principal: Principal = Depends(require("audit"))) -> dict[str, Any]:
        return engine.list_audit(limit=limit, offset=offset, after=after, action=action, target=target)

    @app.get("/api/v1/audit/verify")
    def verify_audit(principal: Principal = Depends(require("audit"))) -> dict[str, Any]:
        return engine.verify_audit()

    # ---------------- API Key 管理 ----------------

    @app.get("/api/v1/keys")
    def list_keys(principal: Principal = Depends(require("admin"))) -> dict[str, Any]:
        return engine.list_keys()

    @app.post("/api/v1/keys", status_code=201)
    def create_key(body: KeyIn, principal: Principal = Depends(require("admin"))) -> dict[str, Any]:
        public, token = engine.create_key(body.name, body.scopes, actor=principal.actor)
        return {"key": public, "token": token}

    @app.post("/api/v1/keys/{key_id}/disable")
    def disable_key(key_id: str, request: Request,
                    principal: Principal = Depends(require("admin"))) -> JSONResponse:
        idem = idem_for(request, principal, None)
        return reply(engine.disable_key(key_id, actor=principal.actor,
                                        actor_key_id=principal.id, idem=idem))

    # ---------------- 运维巡检 ----------------

    @app.get("/api/v1/admin/integrity")
    def admin_integrity(principal: Principal = Depends(require("admin"))) -> dict[str, Any]:
        return engine.integrity()

    return app

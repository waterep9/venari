"""HTTP API（FastAPI）。

鉴权走 ``Authorization: Bearer <key>``，每个端点声明所需作用域；
写请求全部经由引擎的乐观并发校验与复制日志，保证"接口层无状态、语义在引擎里"。
"""

from __future__ import annotations

import json
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Callable

from fastapi import Body, Depends, FastAPI, Query, Request
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from fastapi.exceptions import RequestValidationError

from . import snapshot as snapshot_mod
from .config import Settings
from .engine import IndexEngine, Runtime
from .errors import ApiError, BadRequest, NotFound
from .query import parse_search_request
from .security import AuthService, Principal

STATIC_DIR = Path(__file__).parent / "static"


def _jsonable(value: Any) -> Any:
    return value


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        runtime = Runtime(settings)
        runtime.bootstrap()
        auth = AuthService(runtime.db, rate=settings.rate_per_sec, burst=settings.rate_burst)
        bootstrap_key = auth.ensure_bootstrap(settings.bootstrap_key or None)
        if bootstrap_key:
            token_path = settings.data_dir / "admin.token"
            token_path.write_text(bootstrap_key, encoding="utf-8")
            print(f"[venari] 已生成 admin 令牌，见 {token_path}")
        app.state.runtime = runtime
        app.state.auth = auth
        app.state.started_at = time.time()
        runtime.start_worker()
        try:
            yield
        finally:
            runtime.close()

    app = FastAPI(title="Venari 分布式检索服务", version="0.1.0", lifespan=lifespan)
    app.state.runtime = None
    app.state.auth = None

    # ------------------------------------------------------------ 错误处理
    @app.exception_handler(ApiError)
    async def api_error_handler(_: Request, exc: ApiError) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content=exc.to_dict())

    @app.exception_handler(RequestValidationError)
    async def validation_handler(_: Request, exc: RequestValidationError) -> JSONResponse:
        return JSONResponse(status_code=400, content={
            "error": {"code": "bad_request", "message": "请求参数校验失败",
                      "details": {"errors": json.loads(json.dumps(exc.errors, default=str))}},
        })

    @app.exception_handler(Exception)
    async def unhandled_handler(_: Request, exc: Exception) -> JSONResponse:
        runtime = app.state.runtime
        if runtime is not None:
            runtime.metrics.inc("venari_http_5xx_total")
            runtime.last_error = f"{type(exc).__name__}: {exc}"
        return JSONResponse(status_code=500, content={
            "error": {"code": "internal_error", "message": f"{type(exc).__name__}: {exc}"}})

    # ------------------------------------------------------------ 中间件
    @app.middleware("http")
    async def timing(request: Request, call_next):
        started = time.perf_counter()
        response = await call_next(request)
        duration = (time.perf_counter() - started) * 1000
        runtime = app.state.runtime
        if runtime is not None and request.url.path.startswith("/v1/"):
            runtime.metrics.observe_ms("venari_http_duration", duration)
            runtime.metrics.inc("venari_http_requests_total")
        response.headers["X-Venari-Took-Ms"] = f"{duration:.2f}"
        return response

    # ------------------------------------------------------------ 依赖
    def current_principal(request: Request) -> Principal:
        auth: AuthService = app.state.auth
        principal = auth.authenticate(request.headers.get("Authorization"))
        runtime: Runtime = app.state.runtime
        runtime.set_actor(principal.label)
        return principal

    def guard(scope: str) -> Callable[..., Principal]:
        def dependency(principal: Principal = Depends(current_principal)) -> Principal:
            principal.require(scope)
            return principal
        return dependency

    def get_runtime() -> Runtime:
        return app.state.runtime

    def engine_of(name: str) -> IndexEngine:
        return get_runtime().get(name)

    def body_or_empty(payload: Any) -> dict[str, Any]:
        if payload is None:
            return {}
        if not isinstance(payload, dict):
            raise BadRequest("请求体必须是 JSON 对象")
        return payload

    # ------------------------------------------------------------ 基础
    @app.get("/healthz")
    def healthz() -> dict[str, Any]:
        runtime = get_runtime()
        return {
            "status": "ok",
            "indices": len(runtime.engines),
            "uptime_s": round(time.time() - app.state.started_at, 1),
            "last_error": runtime.last_error,
        }

    @app.get("/metrics")
    def metrics() -> PlainTextResponse:
        return PlainTextResponse(get_runtime().metrics.render())

    @app.get("/v1/whoami")
    def whoami(principal: Principal = Depends(current_principal)) -> dict[str, Any]:
        runtime = get_runtime()
        return {
            "principal": principal.to_dict(),
            "indices": runtime.list_indices(),
            "cache": runtime.cache.stats(),
            "segments_on_disk": sum(
                len(engine.shards[k].segments)
                for engine in runtime.engines.values() for k in engine.primary_keys),
        }

    @app.get("/")
    def console() -> FileResponse:
        index = STATIC_DIR / "index.html"
        if not index.exists():
            raise NotFound("控制台未安装")
        return FileResponse(index, media_type="text/html; charset=utf-8")

    @app.get("/favicon.ico")
    def favicon() -> PlainTextResponse:
        return PlainTextResponse("", status_code=204)

    # ------------------------------------------------------------ 密钥
    @app.post("/v1/keys")
    def create_key(payload: Any = Body(default=None),
                   _: Principal = Depends(guard("index:admin"))) -> dict[str, Any]:
        body = body_or_empty(payload)
        meta, secret = app.state.auth.create_key(body.get("label", "unnamed"),
                                                 body.get("scopes"))
        return {"key": secret, **meta,
                "notice": "密钥只返回一次，请立即保存"}

    @app.get("/v1/keys")
    def list_keys(_: Principal = Depends(guard("index:admin"))) -> dict[str, Any]:
        return {"items": app.state.auth.list_keys()}

    @app.delete("/v1/keys/{key_id}")
    def revoke_key(key_id: str,
                   _: Principal = Depends(guard("index:admin"))) -> dict[str, Any]:
        revoked = app.state.auth.revoke_key(key_id)
        if not revoked:
            raise NotFound("密钥不存在", details={"key_id": key_id})
        return {"revoked": True, "key_id": key_id}

    # ------------------------------------------------------------ 审计
    @app.get("/v1/audit")
    def audit_list(limit: int = Query(default=50, ge=1, le=200), offset: int = Query(default=0, ge=0),
                   _: Principal = Depends(guard("stats:read"))) -> dict[str, Any]:
        return {"items": get_runtime().audit.list(limit=limit, offset=offset)}

    @app.post("/v1/audit/verify")
    def audit_verify(_: Principal = Depends(guard("stats:read"))) -> dict[str, Any]:
        return get_runtime().audit.verify()

    # ------------------------------------------------------------ 索引
    @app.get("/v1/indices")
    def list_indices(_: Principal = Depends(guard("search:read"))) -> dict[str, Any]:
        return {"items": get_runtime().list_indices()}

    @app.post("/v1/indices")
    def create_index(payload: Any = Body(default=None),
                     _: Principal = Depends(guard("index:admin"))) -> dict[str, Any]:
        body = body_or_empty(payload)
        name = body.get("name")
        if not isinstance(name, str):
            raise BadRequest("缺少索引名 name")
        runtime = get_runtime()
        runtime.set_actor("api")
        engine = runtime.create_index(name, body.get("mapping"), body.get("settings"))
        runtime.metrics.inc("venari_index_created_total")
        return {"index": name, "mapping": engine.mapping.to_dict(),
                "settings": engine.settings.to_dict()}

    @app.get("/v1/indices/{name}")
    def get_index(name: str, _: Principal = Depends(guard("search:read"))) -> dict[str, Any]:
        engine = engine_of(name)
        return {"index": name, "mapping": engine.mapping.to_dict(),
                "settings": engine.settings.to_dict(), "created_at": engine.created_at}

    @app.delete("/v1/indices/{name}")
    def delete_index(name: str, _: Principal = Depends(guard("index:admin"))) -> dict[str, Any]:
        get_runtime().drop_index(name)
        return {"deleted": True, "index": name}

    @app.get("/v1/indices/{name}/stats")
    def index_stats(name: str, _: Principal = Depends(guard("stats:read"))) -> dict[str, Any]:
        return engine_of(name).stats()

    # ------------------------------------------------------------ 文档
    @app.post("/v1/indices/{name}/docs/_bulk")
    def bulk(name: str, payload: Any = Body(default=None),
             refresh: bool = Query(default=False),
             _: Principal = Depends(guard("docs:write"))) -> dict[str, Any]:
        body = body_or_empty(payload)
        items = body.get("items")
        if items is None:
            documents = body.get("documents")
            if isinstance(documents, list):
                items = [{"id": doc.get("id"), "fields": doc.get("fields", {})}
                         if isinstance(doc, dict) else doc for doc in documents]
        return engine_of(name).bulk(items, refresh=refresh)

    @app.put("/v1/indices/{name}/docs/{doc_id}")
    def put_document(name: str, doc_id: str, payload: Any = Body(default=None),
                     refresh: bool = Query(default=False),
                     _: Principal = Depends(guard("docs:write"))) -> dict[str, Any]:
        body = body_or_empty(payload)
        fields = body.get("fields", body.get("doc", body.get("document")))
        if fields is None:
            fields = {k: v for k, v in body.items() if k not in ("version", "fields", "doc")}
        return engine_of(name).index_document(doc_id, fields, version=body.get("version"),
                                              refresh=refresh)

    @app.delete("/v1/indices/{name}/docs/{doc_id}")
    def delete_document(name: str, doc_id: str, version: int | None = Query(default=None),
                        refresh: bool = Query(default=False),
                        _: Principal = Depends(guard("docs:write"))) -> dict[str, Any]:
        return engine_of(name).delete_document(doc_id, version=version, refresh=refresh)

    @app.get("/v1/indices/{name}/docs/{doc_id}")
    def get_document(name: str, doc_id: str,
                     _: Principal = Depends(guard("search:read"))) -> dict[str, Any]:
        return engine_of(name).get_document(doc_id)

    @app.post("/v1/indices/{name}/refresh")
    def refresh(name: str, _: Principal = Depends(guard("docs:write"))) -> dict[str, Any]:
        return engine_of(name).refresh()

    # ------------------------------------------------------------ 检索
    @app.post("/v1/indices/{name}/search")
    def search(name: str, payload: Any = Body(default=None),
               _: Principal = Depends(guard("search:read"))) -> dict[str, Any]:
        engine = engine_of(name)
        request = parse_search_request(body_or_empty(payload), engine.mapping,
                                       settings=get_runtime().settings)
        return engine.search(request)

    @app.post("/v1/indices/{name}/explain")
    def explain(name: str, doc_id: str = Query(...), payload: Any = Body(default=None),
                _: Principal = Depends(guard("search:read"))) -> dict[str, Any]:
        engine = engine_of(name)
        request = parse_search_request(body_or_empty(payload), engine.mapping,
                                       settings=get_runtime().settings)
        return engine.explain(doc_id, request)

    # ------------------------------------------------------------ 运维
    @app.post("/v1/indices/{name}/merge")
    def merge(name: str, payload: Any = Body(default=None),
              _: Principal = Depends(guard("index:admin"))) -> dict[str, Any]:
        body = body_or_empty(payload)
        max_segments = body.get("max_segments")
        if max_segments is not None and (not isinstance(max_segments, int)
                                         or not 1 <= max_segments <= 64):
            raise BadRequest("max_segments 需在 1-64")
        force = bool(body.get("force", False))
        return engine_of(name).merge(max_segments=max_segments, force=force)

    @app.get("/v1/indices/{name}/snapshots")
    def snapshots(name: str,
                  _: Principal = Depends(guard("stats:read"))) -> dict[str, Any]:
        return {"items": snapshot_mod.list_snapshots(engine_of(name))}

    @app.post("/v1/indices/{name}/snapshots")
    def create_snapshot(name: str,
                        _: Principal = Depends(guard("index:admin"))) -> dict[str, Any]:
        return snapshot_mod.create_snapshot(engine_of(name))

    @app.get("/v1/indices/{name}/snapshots/{snap_id}/verify")
    def verify_snapshot(name: str, snap_id: str,
                        _: Principal = Depends(guard("stats:read"))) -> dict[str, Any]:
        return snapshot_mod.verify_snapshot(engine_of(name), snap_id)

    @app.post("/v1/indices/{name}/snapshots/{snap_id}/restore")
    def restore_snapshot(name: str, snap_id: str,
                         _: Principal = Depends(guard("index:admin"))) -> dict[str, Any]:
        return snapshot_mod.restore_snapshot(engine_of(name), snap_id)

    @app.post("/v1/indices/{name}/replicas/{action}")
    def replica_control(name: str, action: str, payload: Any = Body(default=None),
                        _: Principal = Depends(guard("index:admin"))) -> dict[str, Any]:
        if action not in ("pause", "resume"):
            raise NotFound("未知副本操作", details={"action": action})
        body = body_or_empty(payload)
        changed = engine_of(name).set_replica_paused(action == "pause", body.get("shard"))
        return {"action": action, "shards": changed}

    return app

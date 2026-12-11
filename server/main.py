"""Muse Kit — FastAPI (MUSE_PORT=8773) + Extension WebSocket Server (EX_MUSE_PORT=9773)."""
from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager

import uvicorn
import websockets
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from mcp_server import config as mcp_cfg
from mcp_server.app import app as mcp_app
from server.api.anthropic_compat import router as anthropic_router
from server.api.bridge import router as bridge_router
from server.api.jobs import router as jobs_router
from server.api.muse import router as muse_router
from server.api.openai_compat import router as openai_router
from server.config import (
    API_HOST,
    API_PORT,
    MUSE_KIT_API_KEY,
    SESSION_KEEPALIVE_INTERVAL_S,
    WS_HOST,
    WS_PORT,
)
from server.db.schema import close_db, init_db
from server.protocol.noise_client import get_noise_manager
from server.services.bridge_client import get_bridge_client
from server.services.event_bus import event_bus
from server.services.muse_api_client import MuseApiClient
from server.worker.processor import get_worker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

_PUBLIC_PATHS = {
    "/health",
    "/api/ext/callback",
    "/api/ext/session-sync",
    "/api/ext/netlog",
    "/docs",
    "/openapi.json",
}


async def ws_handler(websocket) -> None:
    """Handle one Chrome extension WebSocket connection on EX_MUSE_PORT (:9773)."""
    client = get_bridge_client()
    client.set_extension(websocket)

    await websocket.send(json.dumps({
        "type": "callback_secret",
        "secret": client.callback_secret,
    }))
    if client.capture_mode_explicit:
        await websocket.send(json.dumps({
            "type": "set_capture_mode",
            "enabled": client.capture_mode,
        }))

    try:
        async for raw in websocket:
            try:
                data = json.loads(raw)
                await client.handle_message(data, websocket)
            except json.JSONDecodeError:
                logger.warning("Invalid JSON from extension")
            except Exception as exc:
                logger.exception("Error handling extension WS message: %s", exc)
    except websockets.ConnectionClosed:
        pass
    finally:
        client.clear_extension(websocket)
        await event_bus.emit("profiles_updated", {"profiles": client.list_profiles()})


async def run_ws_server() -> None:
    """Run WebSocket server for Chrome extension connections."""
    async with websockets.serve(ws_handler, WS_HOST, WS_PORT, max_size=32 * 1024 * 1024):
        logger.info("Extension WebSocket server listening on ws://%s:%d", WS_HOST, WS_PORT)
        await asyncio.Future()


async def _session_keepalive_loop() -> None:
    """Periodically refresh /api/session for synced profiles to rotate cookies when tabs are closed."""
    if SESSION_KEEPALIVE_INTERVAL_S <= 0:
        return
    client = get_bridge_client()
    api = MuseApiClient(client)
    while True:
        await asyncio.sleep(SESSION_KEEPALIVE_INTERVAL_S)
        for prof in client.list_profiles():
            pid = prof.get("profile_id")
            if not pid or not prof.get("has_session_cookie"):
                continue
            try:
                res = await api.get_session(profile_id=pid, fallback_to_extension=False)
                logger.debug("Keepalive /api/session for %s -> ok=%s", pid, res.get("ok"))
            except Exception as exc:
                logger.debug("Keepalive /api/session failed for %s: %s", pid, exc)


@asynccontextmanager
async def lifespan(app: FastAPI):
    import os
    await init_db()
    if os.environ.get("MUSE_KIT_LOAD_PERSISTED", "1") == "1":
        await get_bridge_client().load_persisted_profiles()
    ws_enabled = os.environ.get("MUSE_KIT_ENABLE_WS", "1") == "1"
    worker_enabled = os.environ.get("MUSE_KIT_ENABLE_WORKER", "1") == "1"
    keepalive_enabled = os.environ.get("MUSE_KIT_ENABLE_KEEPALIVE", "1") == "1"
    mcp_enabled = os.environ.get("MUSE_KIT_ENABLE_MCP", "1") == "1"
    ws_task = asyncio.create_task(run_ws_server()) if ws_enabled else None
    worker = get_worker()
    worker_task = asyncio.create_task(worker.start()) if worker_enabled else None
    keepalive_task = (
        asyncio.create_task(_session_keepalive_loop())
        if (keepalive_enabled and SESSION_KEEPALIVE_INTERVAL_S > 0)
        else None
    )
    mcp_uvicorn = (
        uvicorn.Server(
            uvicorn.Config(
                mcp_app,
                host=mcp_cfg.MCP_HOST,
                port=mcp_cfg.MCP_PORT,
                log_level="info",
            )
        )
        if mcp_enabled
        else None
    )
    mcp_task = asyncio.create_task(mcp_uvicorn.serve()) if mcp_uvicorn is not None else None
    if mcp_uvicorn is not None:
        logger.info("Muse Workspace MCP server starting on http://%s:%d/mcp", mcp_cfg.MCP_HOST, mcp_cfg.MCP_PORT)
    logger.info("Muse Kit HTTP API starting on http://%s:%d", API_HOST, API_PORT)
    try:
        yield
    finally:
        if mcp_uvicorn is not None and mcp_task is not None:
            mcp_uvicorn.should_exit = True
            try:
                await mcp_task
            except asyncio.CancelledError:
                pass
        if keepalive_task is not None:
            keepalive_task.cancel()
            try:
                await keepalive_task
            except asyncio.CancelledError:
                pass
        if worker_task is not None:
            worker.request_shutdown()
            await worker.drain(timeout=10.0)
            worker_task.cancel()
            try:
                await worker_task
            except asyncio.CancelledError:
                pass
        if ws_task is not None:
            ws_task.cancel()
            try:
                await ws_task
            except asyncio.CancelledError:
                pass
        await get_noise_manager().close_all()
        await close_db()
        logger.info("Muse Kit stopped")


app = FastAPI(
    title="Muse Kit",
    version="0.1.0",
    description=(
        "Local browser-bridge & session-synced gateway for muse.ai.\n\n"
        "- HTTP API on MUSE_PORT=8773, Extension WebSocket on EX_MUSE_PORT=9773.\n"
        "- Syncs browser cookies (hatch_sess), /api/session, localStorage, and sessionStorage.\n"
        "- Generates images on muse.ai, extracts full-res original images via fs.raw lightbox, "
        "and saves them to output/assets/ (/api/assets/{id})."
    ),
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def optional_api_key_guard(request: Request, call_next):
    """Enforce MUSE_KIT_API_KEY (via Bearer or x-api-key) only when explicitly configured."""
    if MUSE_KIT_API_KEY and request.url.path not in _PUBLIC_PATHS:
        auth = request.headers.get("authorization", "")
        x_api_key = request.headers.get("x-api-key", "")
        if auth != f"Bearer {MUSE_KIT_API_KEY}" and x_api_key != MUSE_KIT_API_KEY:
            if request.url.path.startswith("/v1/messages"):
                return JSONResponse(
                    status_code=401,
                    content={
                        "type": "error",
                        "error": {"type": "authentication_error", "message": "Invalid API key"},
                    },
                )
            return JSONResponse(status_code=401, content={"detail": "Unauthorized"})
    return await call_next(request)


app.include_router(bridge_router)
app.include_router(muse_router)
app.include_router(jobs_router)
app.include_router(openai_router)
app.include_router(anthropic_router)


@app.websocket("/ws/dashboard")
async def side_panel_ws(websocket: WebSocket) -> None:
    """Real-time EventBus WebSocket for the Chrome Side Panel."""
    origin = (websocket.headers.get("origin") or "").lower()
    if origin and not any(
        origin.startswith(p)
        for p in ("http://127.0.0.1", "http://localhost", "chrome-extension://")
    ):
        await websocket.close(code=4003, reason="Origin not allowed")
        return

    await websocket.accept()
    q = event_bus.subscribe()
    try:
        client = get_bridge_client()
        await websocket.send_text(json.dumps({
            "type": "snapshot",
            "bridge": client.stats,
            "profiles": client.list_profiles(),
        }))
        while True:
            try:
                msg = await asyncio.wait_for(q.get(), timeout=30.0)
                await websocket.send_text(msg)
            except asyncio.TimeoutError:
                await websocket.send_text(json.dumps({"type": "ping"}))
    except WebSocketDisconnect:
        pass
    finally:
        event_bus.unsubscribe(q)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "server.main:app",
        host=API_HOST,
        port=API_PORT,
        reload=False,
    )

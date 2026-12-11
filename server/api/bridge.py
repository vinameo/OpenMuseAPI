"""Bridge, Health, Capabilities, Session Sync & Live Capture endpoints for Muse Kit."""
from __future__ import annotations

import base64
import logging
import mimetypes
import time
from pathlib import Path
from typing import Any, Optional

from fastapi import APIRouter, Header, HTTPException, Query, Request
from pydantic import BaseModel

from server.config import (
    API_PORT,
    ASSETS_DIR,
    AUTO_DELETE_EPHEMERAL,
    CHAT_MAX_CONCURRENT,
    CHAT_MIN_INTERVAL_S,
    DEFAULT_CREATE_IMAGE_TOOL,
    DEFAULT_IMAGE_ASPECT_RATIO,
    DEFAULT_IMAGE_QUALITY,
    DEFAULT_MODEL,
    DEFAULT_THREAD_MODE,
    IMAGE_MAX_CONCURRENT,
    IMAGE_MIN_INTERVAL_S,
    MAX_ATTACHMENT_FILES,
    MAX_ATTACHMENT_TOTAL_BYTES,
    MODELS_CONFIG,
    QUEUE_MAX_CONCURRENT,
    QUEUE_MAX_RETRIES,
    WS_PORT,
)
from server.db import crud
from server.services.asset_store import image_dimensions
from server.services.bridge_client import get_bridge_client
from server.services.capture_store import get_capture_store
from server.services.event_bus import event_bus
from server.services.muse_api_client import MuseApiClient
from server.worker.processor import get_worker

logger = logging.getLogger(__name__)

router = APIRouter(tags=["bridge"])


class CaptureModeRequest(BaseModel):
    enabled: bool


class ProbeTabRequest(BaseModel):
    profile_id: Optional[str] = None
    inspect_menus: bool = False


class DownloadImageRequest(BaseModel):
    url: str
    filename: Optional[str] = None
    profile_id: Optional[str] = None


@router.get("/health")
async def health() -> dict[str, Any]:
    client = get_bridge_client()
    worker = get_worker()
    counts = await crud.get_queue_counts()
    return {
        "status": "ok",
        "service": "muse-kit",
        "api_port": API_PORT,
        "ws_port": WS_PORT,
        "extension_connected": client.connected,
        "bridge": client.stats,
        "queue": {
            "worker_running": worker.is_running,
            "active_workers": worker.active_count,
            "pending": counts["PENDING"],
            "processing": counts["PROCESSING"],
        },
    }


@router.get("/api/profiles")
async def list_profiles() -> dict[str, Any]:
    client = get_bridge_client()
    return {"profiles": client.list_profiles()}


@router.get("/api/capabilities")
async def capabilities() -> dict[str, Any]:
    """Return defaults, available options, and AI guide for thread_mode selection."""
    return {
        "defaults": {
            "model": DEFAULT_MODEL,
            "aspect_ratio": DEFAULT_IMAGE_ASPECT_RATIO,
            "image_quality": DEFAULT_IMAGE_QUALITY,
            "create_image_tool": DEFAULT_CREATE_IMAGE_TOOL,
            "thread_mode": DEFAULT_THREAD_MODE,
            "auto_delete_ephemeral": AUTO_DELETE_EPHEMERAL,
        },
        "limits": {
            "chat_max_concurrent_per_profile": CHAT_MAX_CONCURRENT,
            "chat_min_interval_s": CHAT_MIN_INTERVAL_S,
            "image_max_concurrent_per_profile": IMAGE_MAX_CONCURRENT,
            "image_min_interval_s": IMAGE_MIN_INTERVAL_S,
            "queue_max_concurrent_workers": QUEUE_MAX_CONCURRENT,
            "queue_max_retries": QUEUE_MAX_RETRIES,
            "max_attachment_files": MAX_ATTACHMENT_FILES,
            "max_attachment_total_bytes": MAX_ATTACHMENT_TOTAL_BYTES,
        },
        "protocol_notes": {
            "rest_direct": "Direct Python HTTPS calls use Extension-synced cookies (hatch_sess), /api/session, localStorage, and sessionStorage.",
            "noise_tunnel": "Muse chat.stream & fs.raw run over Noise_XX_25519_AESGCM_SHA256 WebSocket inside the signed-in muse.ai tab; extension extracts full-res original WebP/PNG blobs.",
        },
        "models": MODELS_CONFIG.get("models", {}),
        "aspect_ratios": MODELS_CONFIG.get("aspect_ratios", {}),
        "image_qualities": MODELS_CONFIG.get("image_qualities", {}),
        "asset_lifecycle_policy": {
            "storage_role": "temporary_staging",
            "download_endpoint": "GET /api/assets/{asset_id}",
            "delete_endpoint": "DELETE /api/assets/{asset_id}",
            "batch_delete_endpoint": "POST /api/assets/delete-batch",
            "ai_instruction": (
                "Generated and uploaded files live temporarily in muse-kit's output/assets/ folder. "
                "After downloading an asset from local_url (GET /api/assets/{asset_id}), call "
                "DELETE /api/assets/{asset_id} (or POST /api/assets/delete-batch) to free staging disk space."
            ),
        },
        "thread_modes": {
            "ephemeral": {
                "description": (
                    "One-shot mode: opens a fresh side chat on muse.ai, saves outputs and downloads "
                    "generated full-res images locally, then deletes the remote side chat."
                ),
            },
            "persistent": {
                "description": (
                    "Multi-turn mode: keeps a durable thread_id pinned to the owning profile "
                    "for iterative edits. Call DELETE /api/threads/{id}?delete_remote=true when finished."
                ),
            },
        },
    }


@router.post("/api/ext/callback")
async def ext_callback(
    request: Request,
    x_callback_secret: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    """Authenticated HTTP callback used by the Chrome extension to return RPC/stream completion."""
    client = get_bridge_client()
    if not client.verify_callback_secret(x_callback_secret):
        raise HTTPException(status_code=401, detail="Invalid or missing X-Callback-Secret")

    data = await request.json()
    matched = client.resolve_callback(data)
    return {"ok": matched}


@router.post("/api/ext/session-sync")
async def ext_session_sync(
    request: Request,
    x_callback_secret: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    """Receive synced cookies, session info, localStorage, and sessionStorage from extension."""
    client = get_bridge_client()
    if not client.verify_callback_secret(x_callback_secret):
        raise HTTPException(status_code=401, detail="Invalid or missing X-Callback-Secret")
    payload = await request.json()
    pid = payload.get("profileId") or payload.get("profile_id")
    updated = client.update_session_from_http(pid, payload)
    await event_bus.emit("profiles_updated", {"profiles": client.list_profiles()})
    return {"ok": updated}


@router.get("/api/ext/session-context")
async def get_synced_session_context(
    profile_id: Optional[str] = Query(default=None),
    include_secrets: bool = Query(default=False),
) -> dict[str, Any]:
    """Inspect synced browser cookies, localStorage, sessionStorage, and /api/session state."""
    ctx = get_bridge_client().get_session_context(profile_id, include_secrets=include_secrets)
    if not ctx:
        raise HTTPException(status_code=404, detail="No connected extension profile")
    return ctx


@router.post("/api/ext/sync-session")
async def trigger_sync_session(body: ProbeTabRequest | None = None) -> dict[str, Any]:
    """Ask the extension to immediately refresh cookies, localStorage, sessionStorage, and /api/session."""
    pid = body.profile_id if body else None
    result = await get_bridge_client().sync_session(pinned_profile_id=pid)
    if result.get("error"):
        raise HTTPException(status_code=502, detail=result["error"])
    return result


@router.post("/api/ext/reload")
async def reload_extension(body: ProbeTabRequest | None = None) -> dict[str, Any]:
    """Ask connected extension(s) to self-reload via chrome.runtime.reload()."""
    pid = body.profile_id if body else None
    result = await get_bridge_client().reload_extension(pinned_profile_id=pid)
    if not result.get("ok"):
        raise HTTPException(status_code=502, detail=result.get("error") or "Extension not connected")
    return result


@router.get("/api/ext/muse-session")
async def fetch_muse_session_direct(
    profile_id: Optional[str] = Query(default=None),
    vm_state: Optional[str] = Query(default=None),
) -> dict[str, Any]:
    """Call Muse GET /api/session directly from Python using Extension-synced cookies."""
    api = MuseApiClient(get_bridge_client())
    res = await api.get_session(profile_id=profile_id, vm_state=vm_state)
    if not res.get("ok"):
        raise HTTPException(status_code=int(res.get("status") or 502), detail=res.get("error") or "Failed to fetch /api/session")
    return res


@router.post("/api/ext/wake-vm")
async def wake_muse_vm(body: ProbeTabRequest | None = None) -> dict[str, Any]:
    """Call Muse POST /api/hatch/vm/wake directly from Python using Extension-synced cookies."""
    pid = body.profile_id if body else None
    api = MuseApiClient(get_bridge_client())
    res = await api.wake_vm(profile_id=pid)
    if not res.get("ok"):
        raise HTTPException(status_code=int(res.get("status") or 502), detail=res.get("error") or "Failed to wake VM")
    return res


@router.post("/api/ext/netlog")
async def ext_netlog(request: Request) -> dict[str, Any]:
    """Receive sanitized webRequest/fetch captures when Capture Mode is enabled."""
    payload = await request.json()
    entry = get_capture_store().record(payload)
    await event_bus.emit("capture_recorded", {
        "file": entry["file"],
        "kind": entry["kind"],
        "path": entry["path"],
        "status_code": entry.get("status_code"),
    })
    logger.info("Captured %s %s -> %s", entry["kind"], entry["path"], entry["file"])
    return {"ok": True, "file": entry["file"], "kind": entry["kind"]}


@router.get("/api/ext/captures")
async def list_captures() -> dict[str, Any]:
    items = get_capture_store().list_recent()
    return {"count": len(items), "captures": items}


@router.delete("/api/ext/captures")
async def clear_captures() -> dict[str, Any]:
    cleared = get_capture_store().clear()
    return {"cleared": cleared}


@router.post("/api/ext/capture-mode")
async def set_capture_mode(body: CaptureModeRequest) -> dict[str, Any]:
    return await get_bridge_client().set_capture_mode(body.enabled)


@router.post("/api/ext/probe-tab")
async def probe_tab(body: ProbeTabRequest | None = None) -> dict[str, Any]:
    pid = body.profile_id if body else None
    result = await get_bridge_client().probe_tab(pinned_profile_id=pid)
    if result.get("error"):
        raise HTTPException(status_code=502, detail=result["error"])
    return result


@router.post("/api/ext/probe-ui")
async def probe_ui(body: ProbeTabRequest | None = None) -> dict[str, Any]:
    pid = body.profile_id if body else None
    inspect_menus = bool(body.inspect_menus) if body else False
    result = await get_bridge_client().probe_ui(pinned_profile_id=pid, inspect_menus=inspect_menus)
    if result.get("error"):
        raise HTTPException(status_code=502, detail=result["error"])
    return result


@router.post("/api/ext/scan-images")
async def scan_images(body: ProbeTabRequest | None = None) -> dict[str, Any]:
    pid = body.profile_id if body else None
    result = await get_bridge_client().scan_images(pinned_profile_id=pid)
    if result.get("error"):
        raise HTTPException(status_code=502, detail=result["error"])
    return result


@router.post("/api/ext/download-image")
async def download_image(body: DownloadImageRequest) -> dict[str, Any]:
    result = await get_bridge_client().fetch_media(body.url, pinned_profile_id=body.profile_id)
    if result.get("error"):
        raise HTTPException(status_code=502, detail=result["error"])

    data = result.get("data") or {}
    b64 = data.get("base64")
    if not b64:
        raise HTTPException(status_code=502, detail="No image payload returned")

    raw = base64.b64decode(b64)
    mime = str(data.get("mimeType") or "image/webp").split(";")[0].strip()
    ext = mimetypes.guess_extension(mime) or ".webp"
    if ext == ".jpe":
        ext = ".jpg"

    ASSETS_DIR.mkdir(parents=True, exist_ok=True)
    safe_name = Path(body.filename).name if body.filename else f"muse_{int(time.time() * 1000)}{ext}"
    out_path = ASSETS_DIR / safe_name
    out_path.write_bytes(raw)

    width, height = image_dimensions(raw)
    return {
        "ok": True,
        "requested_url": body.url,
        "mime_type": mime,
        "size_bytes": len(raw),
        "width": width,
        "height": height,
        "local_path": str(out_path),
    }

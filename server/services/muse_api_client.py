"""Direct HTTP client for Muse AI REST APIs using Extension-synced cookies & session."""
from __future__ import annotations

import asyncio
import logging
import time
import uuid
from typing import Any, Optional

import httpx

from server.config import VM_WAKE_CONFIRM_S, VM_WAKE_POLL_S
from server.services.bridge_client import BridgeClient

logger = logging.getLogger(__name__)

MUSE_BASE_URL = "https://muse.ai"
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36"
)


class MuseApiClient:
    """Calls Muse AI HTTPS endpoints directly from Python using synced browser cookies & headers."""

    def __init__(self, bridge: BridgeClient, *, base_url: str = MUSE_BASE_URL) -> None:
        self._bridge = bridge
        self._base_url = base_url.rstrip("/")

    def _build_headers(self, ctx: dict[str, Any]) -> dict[str, str]:
        headers: dict[str, str] = {
            "Accept": "application/json, text/plain, */*",
            "Origin": self._base_url,
            "Referer": f"{self._base_url}/",
            "Sec-Fetch-Site": "same-origin",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Dest": "empty",
            "User-Agent": str(ctx.get("user_agent") or DEFAULT_USER_AGENT),
        }
        if ctx.get("cookie_header"):
            headers["Cookie"] = str(ctx["cookie_header"])
        return headers

    def _merge_response_cookies(
        self,
        resp: httpx.Response,
        profile_id: Optional[str],
        *,
        session_info: dict[str, Any] | None = None,
    ) -> None:
        rotated = {c.name: c.value for c in resp.cookies.jar if c.name and c.value}
        if rotated or session_info is not None:
            self._bridge.merge_cookies_into_profile(profile_id, rotated, session_info=session_info)

    async def request_json(
        self,
        method: str,
        path: str,
        *,
        json_body: Any = None,
        params: dict[str, Any] | None = None,
        profile_id: Optional[str] = None,
        fallback_to_extension: bool = True,
        timeout: float = 20.0,
    ) -> dict[str, Any]:
        """Call a Muse HTTPS endpoint directly using synced cookies, with optional extension fallback."""
        ctx = self._bridge.get_session_context(profile_id, include_secrets=True)
        resolved_pid = ctx.get("profile_id") if ctx else profile_id
        if ctx and ctx.get("cookie_header"):
            headers = self._build_headers(ctx)
            url = f"{self._base_url}{path}" if path.startswith("/") else path
            try:
                async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
                    resp = await client.request(
                        method.upper(),
                        url,
                        headers=headers,
                        params=params,
                        json=json_body,
                    )
                parsed: Any = None
                try:
                    parsed = resp.json()
                except Exception:
                    parsed = None
                if resp.status_code < 400:
                    s_info = parsed if (path.startswith("/api/session") and isinstance(parsed, dict)) else None
                    self._merge_response_cookies(resp, resolved_pid, session_info=s_info)
                    return {
                        "ok": True,
                        "via": "direct_http",
                        "status": resp.status_code,
                        "data": parsed if parsed is not None else resp.text,
                    }
                if not fallback_to_extension or resp.status_code in (400, 404):
                    return {
                        "ok": False,
                        "via": "direct_http",
                        "status": resp.status_code,
                        "error": f"HTTP_{resp.status_code}",
                        "data": parsed if parsed is not None else resp.text[:1000],
                    }
            except Exception as exc:
                logger.debug("Direct Muse HTTP %s %s failed (%s); trying extension fallback", method, path, exc)
                if not fallback_to_extension:
                    return {"ok": False, "via": "direct_http", "error": str(exc)}

        if fallback_to_extension and self._bridge.connected:
            ext_res = await self._bridge.api_fetch(
                path,
                method=method,
                body=json_body,
                pinned_profile_id=resolved_pid,
                timeout=timeout,
            )
            data = ext_res.get("data") or {}
            if isinstance(data, dict) and data.get("ok"):
                return {
                    "ok": True,
                    "via": "extension_fetch",
                    "status": data.get("status", 200),
                    "data": data.get("json") if data.get("json") is not None else data.get("text"),
                }
            return {
                "ok": False,
                "via": "extension_fetch",
                "status": ext_res.get("status") or data.get("status"),
                "error": ext_res.get("error") or f"HTTP_{data.get('status', 502)}",
                "data": data,
            }

        return {"ok": False, "error": "NO_SYNCED_SESSION_OR_EXTENSION"}

    async def get_session(
        self,
        *,
        profile_id: Optional[str] = None,
        vm_state: str | None = None,
        fallback_to_extension: bool = True,
    ) -> dict[str, Any]:
        path = "/api/session?vm_state=live" if vm_state == "live" else "/api/session"
        return await self.request_json(
            "GET",
            path,
            profile_id=profile_id,
            fallback_to_extension=fallback_to_extension,
        )

    async def get_hatch_token(
        self,
        *,
        vm_address: str,
        vm_name: str,
        force_refresh: bool = False,
        profile_id: Optional[str] = None,
    ) -> dict[str, Any]:
        """Request Edge-to-VM admission JWT and notary token for Noise WebSocket connection."""
        body: dict[str, Any] = {"vmAddress": vm_address, "vmName": vm_name}
        if force_refresh:
            body["force_refresh"] = True
        return await self.request_json(
            "POST",
            "/api/hatch/token",
            json_body=body,
            profile_id=profile_id,
            fallback_to_extension=False,
        )

    async def wake_vm(
        self,
        *,
        vm_id: Optional[str] = None,
        profile_id: Optional[str] = None,
        confirm: bool = True,
        confirm_s: Optional[float] = None,
        poll_s: Optional[float] = None,
    ) -> dict[str, Any]:
        """Wake the VM and poll /api/session until RUNNING (ignoring HTTP 403 when already running)."""
        if not vm_id:
            ctx = self._bridge.get_session_context(profile_id, include_secrets=False)
            s_info = (ctx or {}).get("session_info") or {}
            if isinstance(s_info, dict) and s_info.get("vm_id"):
                vm_id = str(s_info["vm_id"])

        body: dict[str, Any] = (
            {"vm_id": vm_id, "retry_count": 0, "connect_attempt_id": str(uuid.uuid4())}
            if vm_id
            else {}
        )
        wake_res = await self.request_json(
            "POST",
            "/api/hatch/vm/wake",
            json_body=body,
            profile_id=profile_id,
            fallback_to_extension=False,
            timeout=15.0,
        )
        wake_http = wake_res.get("status")
        if not confirm:
            return wake_res

        wait_total = VM_WAKE_CONFIRM_S if confirm_s is None else max(0.0, float(confirm_s))
        interval = VM_WAKE_POLL_S if poll_s is None else max(0.2, float(poll_s))
        deadline = time.monotonic() + wait_total
        last_state: Optional[str] = None
        last_session: Any = None

        while True:
            sess_res = await self.get_session(
                profile_id=profile_id,
                vm_state="live",
                fallback_to_extension=False,
            )
            if sess_res.get("status") in (401, 403):
                return {
                    "ok": False,
                    "status": sess_res["status"],
                    "error": f"AUTH_REJECTED_HTTP_{sess_res['status']}",
                    "vm_wake_http": wake_http,
                    "vm_state_after": last_state,
                    "vm_wake_ok": False,
                }
            if sess_res.get("ok") and isinstance(sess_res.get("data"), dict):
                last_session = sess_res["data"]
                if last_session.get("vm_state") is not None:
                    last_state = str(last_session["vm_state"])
                    if last_state == "RUNNING":
                        return {
                            "ok": True,
                            "via": "direct_http",
                            "status": 200,
                            "vm_wake_http": wake_http,
                            "vm_state_after": last_state,
                            "vm_wake_ok": True,
                            "data": last_session,
                        }
            if time.monotonic() + interval > deadline:
                break
            await asyncio.sleep(interval)

        return {
            "ok": wake_res.get("ok") or wake_http == 403 or last_session is not None,
            "via": "direct_http",
            "status": 200 if last_session is not None else (wake_http or 502),
            "vm_wake_http": wake_http,
            "vm_state_after": last_state,
            "vm_wake_ok": (None if last_state is None else last_state == "RUNNING"),
            "data": last_session if last_session is not None else wake_res.get("data"),
        }

    async def list_sessions(self, *, profile_id: Optional[str] = None) -> dict[str, Any]:
        return await self.request_json("GET", "/api/session/list", profile_id=profile_id)

    async def delete_session(
        self,
        session_id: str,
        *,
        profile_id: Optional[str] = None,
    ) -> dict[str, Any]:
        return await self.request_json(
            "POST",
            "/api/session/delete",
            json_body={"session_id": session_id, "id": session_id},
            profile_id=profile_id,
        )

    async def delete_turn(
        self,
        *,
        session_id: str,
        message_id: Optional[str] = None,
        profile_id: Optional[str] = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"session_id": session_id}
        if message_id:
            body["message_id"] = message_id
        return await self.request_json(
            "POST",
            "/api/chat/delete-turn",
            json_body=body,
            profile_id=profile_id,
        )

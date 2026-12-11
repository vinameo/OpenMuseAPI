"""BridgeClient — WebSocket & HTTP-callback bridge to Chrome MV3 extensions for Muse AI.

Supports:
- Multi-profile extension pool with sticky-profile or automatic failover routing
- Extension-synced browser credentials & storage (cookies including HttpOnly,
  /api/session info, localStorage, sessionStorage, userAgent) for direct Muse API calls
- Unary RPCs (api_fetch, probe_tab, fetch_media, sync_session) via WS + HTTP callback
- Streaming RPCs (run_turn / muse_stream) delivering incremental chunks via WS
- Per-profile concurrency & interval guards (separate limits for chat vs image)
- Global unusual-activity & per-(profile, model) cooldowns
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
import json
import logging
import re
import secrets
import time
import uuid
from typing import Any, AsyncIterator, Optional

from server.config import (
    CHAT_MAX_CONCURRENT,
    CHAT_MIN_INTERVAL_S,
    IMAGE_MAX_CONCURRENT,
    IMAGE_MIN_INTERVAL_S,
    MUSE_CAPTURE_MODE,
    QUOTA_COOLDOWN_S,
    UNUSUAL_ACTIVITY_COOLDOWN_S,
    USE_NOISE_DIRECT,
)
from server.db import crud
from server.db import schema as db_schema
from server.services.event_bus import event_bus

logger = logging.getLogger(__name__)

_FAILOVER_MARKERS = (
    "no_muse_tab",
    "no_session",
    "not_authenticated",
    "unauthorized",
    "tab_discarded",
    "no current window",
    "no tab with id",
    "receiving end does not exist",
    "extension not connected",
    "extension disconnected",
    "quota_reached",
    "rate_limit",
    "composer_input_not_found",
    "send_button_not_ready",
    "model_response_timeout",
    "image_quota_reached",
    "limit will reset",
    "limit resets at",
)

_RESET_TIME_RE = re.compile(
    r"(?:resets?(?:\s+at)?)\s*(\d{1,2})\s*[:h]\s*(\d{2})(?:\s*(am|pm))?",
    re.IGNORECASE,
)


def _parse_quota_reset_until(blob: str) -> float:
    now_dt = datetime.now()
    m = _RESET_TIME_RE.search(blob or "")
    if m:
        hour = int(m.group(1))
        minute = int(m.group(2))
        ampm = (m.group(3) or "").lower()
        if ampm == "pm" and hour < 12:
            hour += 12
        elif ampm == "am" and hour == 12:
            hour = 0
        if 0 <= hour <= 23 and 0 <= minute <= 59:
            target = now_dt.replace(hour=hour, minute=minute, second=0, microsecond=0)
            if target <= now_dt:
                target += timedelta(days=1)
            delta_s = (target - now_dt).total_seconds() + 60.0
            delta_s = max(60.0, min(delta_s, 24.0 * 3600.0))
            return time.time() + delta_s
    return time.time() + QUOTA_COOLDOWN_S


def _is_image_quota_message(blob: str, rate_kind: str | None) -> bool:
    low = (blob or "").lower()
    if "image_quota_reached" in low or "image generation limit" in low:
        return True
    if rate_kind == "image" and any(
        k in low for k in ("limit will reset", "limit resets at", "insufficient tokens", "out of tokens")
    ):
        return True
    return False


def _build_cookie_header(cookies: list[dict[str, Any]] | dict[str, str] | None) -> str:
    if not cookies:
        return ""
    if isinstance(cookies, dict):
        return "; ".join(f"{k}={v}" for k, v in cookies.items() if k)
    pairs = []
    for c in cookies:
        name = c.get("name")
        value = c.get("value")
        if name is not None and value is not None:
            pairs.append(f"{name}={value}")
    return "; ".join(pairs)


def _cookies_to_dict(cookies: list[dict[str, Any]] | dict[str, str] | None) -> dict[str, str]:
    if not cookies:
        return {}
    if isinstance(cookies, dict):
        return {str(k): str(v) for k, v in cookies.items() if k}
    out: dict[str, str] = {}
    for c in cookies:
        name = c.get("name")
        value = c.get("value")
        if name is not None and value is not None:
            out[str(name)] = str(value)
    return out


class _ProfileRateGuard:
    """Enforces max concurrency and min submit interval for one operation kind."""

    def __init__(self, max_concurrent: int, min_interval_s: float) -> None:
        self._max_concurrent = max_concurrent
        self._sem = asyncio.Semaphore(max_concurrent)
        self._min_interval_s = min_interval_s
        self._gate = asyncio.Lock()
        self._last_submit_at = 0.0
        self._reserved = 0
        self._active = 0

    @property
    def max_concurrent(self) -> int:
        return self._max_concurrent

    @property
    def pending_load(self) -> int:
        return max(self._reserved, self._active)

    @property
    def active_count(self) -> int:
        return self._active

    def reserve(self) -> None:
        self._reserved += 1

    def unreserve(self) -> None:
        self._reserved = max(0, self._reserved - 1)

    async def acquire(self) -> None:
        await self._sem.acquire()
        try:
            async with self._gate:
                now = time.monotonic()
                wait = self._min_interval_s - (now - self._last_submit_at)
                if wait > 0:
                    await asyncio.sleep(wait)
                self._last_submit_at = time.monotonic()
        except BaseException:
            self._sem.release()
            raise
        self._active += 1

    def release(self) -> None:
        self._active = max(0, self._active - 1)
        self._sem.release()


class BridgeClient:
    """Manages Chrome extension connections, synced session state, and RPC/stream routing."""

    def __init__(self) -> None:
        self.callback_secret: str = secrets.token_urlsafe(32)
        self._extensions: dict[object, dict[str, Any]] = {}
        self._persisted_profiles: dict[str, dict[str, Any]] = {}
        self._pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._pending_ws: dict[str, object] = {}
        self._streams: dict[str, asyncio.Queue[dict[str, Any] | None]] = {}
        self._stream_ws: dict[str, object] = {}
        self._chat_guards: dict[str, _ProfileRateGuard] = {}
        self._image_guards: dict[str, _ProfileRateGuard] = {}
        self._capture_mode: bool = MUSE_CAPTURE_MODE
        self._capture_mode_explicit: bool = MUSE_CAPTURE_MODE
        self._ws_connect_count = 0
        self._ws_disconnect_count = 0
        self._global_unusual_until = 0.0

    @property
    def connected(self) -> bool:
        return bool(self._extensions)

    @property
    def has_active_backend(self) -> bool:
        return bool(self._extensions) or (USE_NOISE_DIRECT and bool(self.select_noise_candidates()))

    @staticmethod
    def _new_session_dict(profile_id: str, *, label: str = "default", now: float | None = None) -> dict[str, Any]:
        ts = time.time() if now is None else now
        return {
            "profile_id": profile_id,
            "label": label or "default",
            "user_hint": None,
            "connected_at": ts,
            "last_seen_at": ts,
            "extension_version": None,
            "capture_mode": False,
            "tabs": [],
            "authenticated": None,
            "has_session_cookie": False,
            "cookies": [],
            "cookie_map": {},
            "cookie_header": "",
            "local_storage": {},
            "session_storage": {},
            "session_info": None,
            "user_agent": None,
            "session_synced_at": None,
            "unavailable_until": 0.0,
            "quota_unavailable_until": 0.0,
            "image_quota_until": 0.0,
            "image_quota_reason": None,
            "model_cooldowns": {},
            "request_count": 0,
        }

    def _all_profile_sessions(self, *, include_persisted: bool = True) -> list[tuple[Optional[object], dict[str, Any]]]:
        items: list[tuple[Optional[object], dict[str, Any]]] = []
        live_pids: set[str] = set()
        for ws, s in self._extensions.items():
            items.append((ws, s))
            pid = s.get("profile_id")
            if pid:
                live_pids.add(str(pid))
        if include_persisted:
            for pid, s in self._persisted_profiles.items():
                if pid not in live_pids:
                    items.append((None, s))
        return items

    def _snapshot_persisted_session(self, session: dict[str, Any]) -> dict[str, Any]:
        return {
            "cookies": session.get("cookies", []),
            "user_agent": session.get("user_agent"),
            "session_info": session.get("session_info"),
            "local_storage": session.get("local_storage", {}),
            "session_storage": session.get("session_storage", {}),
            "authenticated": session.get("authenticated"),
            "session_synced_at": session.get("session_synced_at"),
            "extension_version": session.get("extension_version"),
        }

    def _persist_profile(self, session: dict[str, Any]) -> None:
        pid = str(session.get("profile_id") or "")
        if not pid or pid.startswith("ws-"):
            return
        cmap = session.get("cookie_map") or {}
        if not cmap.get("hatch_sess"):
            return

        # Keep in-memory detached snapshot up to date so closing Chrome preserves fresh state
        cached = self._persisted_profiles.get(pid)
        if cached is None:
            cached = self._new_session_dict(pid, label=str(session.get("label") or "default"))
            self._persisted_profiles[pid] = cached
        if cached is not session:
            for k in (
                "label",
                "user_hint",
                "extension_version",
                "authenticated",
                "has_session_cookie",
                "cookies",
                "cookie_map",
                "cookie_header",
                "local_storage",
                "session_storage",
                "session_info",
                "user_agent",
                "session_synced_at",
                "request_count",
                "unavailable_until",
                "quota_unavailable_until",
                "image_quota_until",
                "image_quota_reason",
                "model_cooldowns",
            ):
                if k in session:
                    cached[k] = session[k]

        if db_schema._db_connection is None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        snap = self._snapshot_persisted_session(session)
        label = str(session.get("label") or "default")
        user_hint = session.get("user_hint")

        async def _save() -> None:
            try:
                await crud.save_profile_session(pid, label=label, user_hint=user_hint, session_data=snap)
            except Exception as exc:
                logger.debug("Failed to persist profile %s session: %s", pid, exc)

        loop.create_task(_save())

    async def load_persisted_profiles(self) -> int:
        """Load saved profile cookies/session from SQLite so Noise works even before Chrome starts."""
        rows = await crud.load_persisted_profile_sessions()
        loaded = 0
        for row in rows:
            pid = str(row["profile_id"])
            sess = self._new_session_dict(pid, label=str(row.get("label") or "default"))
            if row.get("user_hint"):
                sess["user_hint"] = row["user_hint"]
            sdata = row.get("session_data") or {}
            if sdata.get("extension_version"):
                sess["extension_version"] = sdata["extension_version"]
            self._apply_session_sync(sess, sdata, persist=False)
            if (sess.get("cookie_map") or {}).get("hatch_sess"):
                self._persisted_profiles[pid] = sess
                loaded += 1
        if loaded:
            logger.info("Loaded %d persisted Muse profile session(s) from SQLite", loaded)
        return loaded

    @property
    def capture_mode(self) -> bool:
        return self._capture_mode

    @property
    def capture_mode_explicit(self) -> bool:
        return self._capture_mode_explicit

    def verify_callback_secret(self, secret: str | None) -> bool:
        if not secret:
            return False
        return secrets.compare_digest(secret, self.callback_secret)

    def _guard_for(self, profile_id: str, kind: str) -> _ProfileRateGuard:
        if kind == "image":
            guard = self._image_guards.get(profile_id)
            if guard is None:
                guard = _ProfileRateGuard(IMAGE_MAX_CONCURRENT, IMAGE_MIN_INTERVAL_S)
                self._image_guards[profile_id] = guard
            return guard
        guard = self._chat_guards.get(profile_id)
        if guard is None:
            guard = _ProfileRateGuard(CHAT_MAX_CONCURRENT, CHAT_MIN_INTERVAL_S)
            self._chat_guards[profile_id] = guard
        return guard

    def set_extension(self, ws: object) -> None:
        sess = self._new_session_dict(f"ws-{id(ws)}")
        sess["capture_mode"] = self._capture_mode
        self._extensions[ws] = sess
        self._ws_connect_count += 1
        logger.info("Extension connected #%d (%d active)", self._ws_connect_count, len(self._extensions))

    def clear_extension(self, ws: object) -> None:
        session = self._extensions.pop(ws, None)
        if session is None:
            return
        self._ws_disconnect_count += 1

        pid = str(session.get("profile_id") or "")
        if pid and not pid.startswith("ws-") and (session.get("cookie_map") or {}).get("hatch_sess"):
            detached = dict(session)
            detached["tabs"] = []
            self._persisted_profiles[pid] = detached
            self._persist_profile(detached)

        for req_id, owner in list(self._pending_ws.items()):
            if owner is ws:
                fut = self._pending.get(req_id)
                if fut is not None and not fut.done():
                    fut.set_exception(ConnectionError("Extension disconnected"))
                self._pending_ws.pop(req_id, None)

        for req_id, owner in list(self._stream_ws.items()):
            if owner is ws:
                q = self._streams.get(req_id)
                if q is not None:
                    q.put_nowait({"error": "Extension disconnected"})
                    q.put_nowait(None)
                self._stream_ws.pop(req_id, None)

        logger.warning(
            "Extension disconnected (profile=%s); %d live WS, %d persisted",
            session.get("profile_id"),
            len(self._extensions),
            len(self._persisted_profiles),
        )

    def _apply_session_sync(
        self,
        session: dict[str, Any],
        payload: dict[str, Any],
        *,
        persist: bool = True,
    ) -> None:
        """Update cookies, session info, localStorage, and sessionStorage for a profile."""
        if "cookies" in payload and payload["cookies"] is not None:
            raw_cookies = payload["cookies"]
            session["cookies"] = raw_cookies
            cookie_map = _cookies_to_dict(raw_cookies)
            session["cookie_map"] = cookie_map
            session["cookie_header"] = _build_cookie_header(raw_cookies)
            session["has_session_cookie"] = bool(
                cookie_map.get("hatch_sess") or cookie_map.get("session") or len(cookie_map) > 0
            )
        if isinstance(payload.get("localStorage"), dict):
            session["local_storage"] = payload["localStorage"]
        elif isinstance(payload.get("local_storage"), dict):
            session["local_storage"] = payload["local_storage"]

        if isinstance(payload.get("sessionStorage"), dict):
            session["session_storage"] = payload["sessionStorage"]
        elif isinstance(payload.get("session_storage"), dict):
            session["session_storage"] = payload["session_storage"]

        if "sessionInfo" in payload or "session_info" in payload:
            s_info = payload.get("sessionInfo") if "sessionInfo" in payload else payload.get("session_info")
            session["session_info"] = s_info
            if isinstance(s_info, dict):
                if s_info.get("email") or s_info.get("user", {}).get("email"):
                    session["user_hint"] = s_info.get("email") or s_info.get("user", {}).get("email")
                if "authenticated" in s_info:
                    session["authenticated"] = bool(s_info["authenticated"])
                elif s_info.get("user") or s_info.get("userId") or s_info.get("id"):
                    session["authenticated"] = True

        if payload.get("userAgent") or payload.get("user_agent"):
            session["user_agent"] = payload.get("userAgent") or payload.get("user_agent")

        if "authenticated" in payload and payload["authenticated"] is not None:
            session["authenticated"] = bool(payload["authenticated"])
        elif session["has_session_cookie"] and session.get("authenticated") is None:
            session["authenticated"] = True

        session["session_synced_at"] = payload.get("session_synced_at") or time.time()
        if persist:
            self._persist_profile(session)

    def update_session_from_http(self, profile_id: str | None, payload: dict[str, Any]) -> bool:
        """Apply session sync posted over HTTP by the extension or caller."""
        for _, session in self._all_profile_sessions():
            if not profile_id or session.get("profile_id") == profile_id:
                self._apply_session_sync(session, payload)
                return True
        return False

    def merge_cookies_into_profile(
        self,
        profile_id: str | None,
        new_cookies: dict[str, str],
        *,
        session_info: dict[str, Any] | None = None,
    ) -> bool:
        """Merge rotated Set-Cookie values (e.g., from /api/session) into a profile's synced cookies."""
        if not new_cookies and session_info is None:
            return False
        for _, session in self._all_profile_sessions():
            if profile_id and session.get("profile_id") != profile_id:
                continue
            merged_map = dict(session.get("cookie_map") or {})
            for k, v in new_cookies.items():
                if k and v:
                    merged_map[str(k)] = str(v)

            raw_cookies = session.get("cookies")
            if isinstance(raw_cookies, list):
                by_name = {
                    str(c.get("name")): dict(c)
                    for c in raw_cookies
                    if isinstance(c, dict) and c.get("name")
                }
                for k, v in new_cookies.items():
                    if not k or not v:
                        continue
                    entry = by_name.get(k, {"name": k, "domain": ".muse.ai", "path": "/"})
                    entry["value"] = v
                    by_name[k] = entry
                updated_cookies: Any = list(by_name.values())
            else:
                updated_cookies = merged_map

            payload: dict[str, Any] = {"cookies": updated_cookies}
            if session_info is not None:
                payload["session_info"] = session_info
            self._apply_session_sync(session, payload)
            return True
        return False

    def select_noise_candidates(
        self,
        *,
        pinned_profile_id: str | None = None,
        model: str | None = None,
        rate_kind: str = "chat",
    ) -> list[dict[str, Any]]:
        """Return healthy synced profiles (live WS or persisted) eligible for Noise execution."""
        pairs = self._select_candidates(
            pinned_profile_id=pinned_profile_id,
            model=model,
            rate_kind=rate_kind,
            include_persisted=True,
        )
        out: list[dict[str, Any]] = []
        now = time.time()
        for _, sess in pairs:
            if pinned_profile_id and not self._is_profile_healthy(sess, model, now, rate_kind=rate_kind):
                continue
            cmap = sess.get("cookie_map") or {}
            if cmap.get("hatch_sess"):
                out.append(sess)
        return out

    def guard_for(self, profile_id: str, kind: str) -> _ProfileRateGuard:
        return self._guard_for(profile_id, kind)

    def global_cooldown_remaining(self) -> float:
        return max(0.0, self._global_unusual_until - time.monotonic())

    def bump_request_count(self, profile_id: str) -> None:
        for _, sess in self._all_profile_sessions():
            if sess.get("profile_id") == profile_id:
                sess["request_count"] = sess.get("request_count", 0) + 1
                break

    def record_profile_error(
        self,
        profile_id: str | None,
        result: dict[str, Any],
        model: str | None,
        *,
        rate_kind: str | None = None,
    ) -> None:
        if not profile_id:
            return
        for _, sess in self._all_profile_sessions():
            if sess.get("profile_id") == profile_id:
                self._record_error_cooldown(sess, result, model, rate_kind=rate_kind)
                break

    def should_failover_result(self, result: dict[str, Any]) -> bool:
        return self._should_failover(result)

    def all_profiles_exhausted(self, model: str | None, *, rate_kind: str | None = None) -> bool:
        return self._all_profiles_exhausted(model, rate_kind=rate_kind)

    def exhausted_error(self, model: str | None, *, pinned_profile_id: str | None = None) -> dict[str, Any]:
        return self._exhausted_error(model, pinned_profile_id=pinned_profile_id)

    def get_session_context(self, profile_id: str | None = None, *, include_secrets: bool = False) -> Optional[dict[str, Any]]:
        """Return synced browser session context (cookies + storages + /api/session) for a profile."""
        target: Optional[dict[str, Any]] = None
        if profile_id:
            for _, s in self._all_profile_sessions():
                if s.get("profile_id") == profile_id:
                    target = s
                    break
        else:
            cands = self._select_candidates(include_persisted=True)
            target = cands[0][1] if cands else next((s for _, s in self._all_profile_sessions()), None)

        if not target:
            return None

        out: dict[str, Any] = {
            "profile_id": target.get("profile_id"),
            "label": target.get("label"),
            "user_hint": target.get("user_hint"),
            "authenticated": target.get("authenticated"),
            "has_session_cookie": target.get("has_session_cookie"),
            "cookie_names": sorted(target.get("cookie_map", {}).keys()),
            "local_storage_keys": sorted(target.get("local_storage", {}).keys()),
            "session_storage_keys": sorted(target.get("session_storage", {}).keys()),
            "session_info": target.get("session_info"),
            "user_agent": target.get("user_agent"),
            "session_synced_at": target.get("session_synced_at"),
        }
        if include_secrets:
            out["cookies"] = target.get("cookies", [])
            out["cookie_map"] = target.get("cookie_map", {})
            out["cookie_header"] = target.get("cookie_header", "")
            out["local_storage"] = target.get("local_storage", {})
            out["session_storage"] = target.get("session_storage", {})
        return out

    def list_profiles(self) -> list[dict[str, Any]]:
        now = time.time()
        out = []
        for ws, s in self._all_profile_sessions():
            cooldowns = {
                m: round(max(0.0, until - now), 1)
                for m, until in s.get("model_cooldowns", {}).items()
                if until > now
            }
            img_rem = round(max(0.0, s.get("image_quota_until", 0.0) - now), 1)
            auth_ok = s.get("authenticated") is not False
            out.append({
                "profile_id": s.get("profile_id"),
                "label": s.get("label"),
                "user_hint": s.get("user_hint"),
                "ws_connected": ws is not None,
                "extension_version": s.get("extension_version"),
                "capture_mode": s.get("capture_mode"),
                "authenticated": s.get("authenticated"),
                "has_session_cookie": s.get("has_session_cookie"),
                "cookie_names": sorted(s.get("cookie_map", {}).keys()),
                "local_storage_keys": sorted(s.get("local_storage", {}).keys()),
                "session_storage_keys": sorted(s.get("session_storage", {}).keys()),
                "session_synced_at": s.get("session_synced_at"),
                "tabs": s.get("tabs", []),
                "unavailable_remaining_s": round(
                    max(0.0, max(s.get("unavailable_until", 0.0), s.get("quota_unavailable_until", 0.0)) - now),
                    1,
                ),
                "image_quota_remaining_s": img_rem,
                "image_quota_reason": s.get("image_quota_reason") if img_rem > 0 else None,
                "image_available": self._is_profile_healthy(s, None, now, rate_kind="image") and auth_ok,
                "chat_available": self._is_profile_healthy(s, None, now, rate_kind="chat") and auth_ok,
                "model_cooldowns": cooldowns,
                "request_count": s.get("request_count", 0),
                "connected_at": s.get("connected_at"),
                "last_seen_at": s.get("last_seen_at"),
            })
        return out

    @property
    def stats(self) -> dict[str, Any]:
        return {
            "connected": self.connected,
            "active_profiles": len(self._all_profile_sessions()),
            "persisted_profiles": len(self._persisted_profiles),
            "capture_mode": self._capture_mode,
            "global_cooldown_remaining_s": round(
                max(0.0, self._global_unusual_until - time.monotonic()), 1
            ),
            "connects": self._ws_connect_count,
            "disconnects": self._ws_disconnect_count,
        }

    async def set_capture_mode(self, enabled: bool) -> dict[str, Any]:
        self._capture_mode = bool(enabled)
        self._capture_mode_explicit = True
        msg = json.dumps({"type": "set_capture_mode", "enabled": self._capture_mode})
        pushed = 0
        for ws, session in list(self._extensions.items()):
            session["capture_mode"] = self._capture_mode
            try:
                await ws.send(msg)
                pushed += 1
            except Exception as e:
                logger.warning("Failed to push capture_mode to %s: %s", session.get("profile_id"), e)
        await event_bus.emit("capture_mode_changed", {"enabled": self._capture_mode})
        return {"capture_mode": self._capture_mode, "notified_extensions": pushed}

    def _apply_tab_quota_state(self, session: dict[str, Any], data: dict[str, Any]) -> None:
        if data.get("imageQuotaExhausted") is True:
            reason = str(data.get("imageQuotaReason") or "Image generation quota exhausted").strip()[:240]
            until = _parse_quota_reset_until(reason)
            prev_until = session.get("image_quota_until", 0.0)
            session["image_quota_until"] = max(prev_until, until)
            session["image_quota_reason"] = reason
        elif data.get("imageQuotaExhausted") is False and data.get("composerReady"):
            if session.get("image_quota_until", 0.0) > 0:
                session["image_quota_until"] = 0.0
                session["image_quota_reason"] = None

    async def handle_message(self, data: dict[str, Any], websocket: object) -> None:
        session = self._extensions.get(websocket)
        if session is not None:
            session["last_seen_at"] = time.time()

        msg_type = data.get("type")
        if msg_type == "ping":
            await websocket.send(json.dumps({"type": "pong"}))
            return
        if msg_type == "pong":
            return

        if msg_type == "extension_ready":
            if session is not None:
                if data.get("profileId"):
                    new_pid = str(data["profileId"])
                    session["profile_id"] = new_pid
                    prev = self._persisted_profiles.get(new_pid)
                    if prev:
                        for k in (
                            "request_count",
                            "unavailable_until",
                            "quota_unavailable_until",
                            "image_quota_until",
                            "image_quota_reason",
                            "model_cooldowns",
                        ):
                            session[k] = prev.get(k, session.get(k))
                    for old_ws, old_sess in list(self._extensions.items()):
                        if old_ws is not websocket and old_sess.get("profile_id") == new_pid:
                            self.clear_extension(old_ws)
                if data.get("label"):
                    session["label"] = str(data["label"])
                if data.get("userHint"):
                    session["user_hint"] = str(data["userHint"])
                session["extension_version"] = data.get("extensionVersion")
                if isinstance(data.get("tabs"), list):
                    session["tabs"] = data["tabs"]
                self._apply_session_sync(session, data)
                self._apply_tab_quota_state(session, data)
                if self._capture_mode_explicit and self._capture_mode != bool(data.get("captureMode")):
                    await websocket.send(json.dumps({"type": "set_capture_mode", "enabled": self._capture_mode}))
                    session["capture_mode"] = self._capture_mode
                else:
                    session["capture_mode"] = bool(data.get("captureMode", False))
            await event_bus.emit("profiles_updated", {"profiles": self.list_profiles()})
            logger.info(
                "Extension ready profile=%s user=%s version=%s tabs=%d cookies=%d",
                session.get("profile_id") if session else "?",
                session.get("user_hint") if session else None,
                data.get("extensionVersion"),
                len(data.get("tabs") or []),
                len(session.get("cookie_map") or {}) if session else 0,
            )
            return

        if msg_type in ("tab_status", "session_sync"):
            if session is not None:
                if data.get("userHint"):
                    session["user_hint"] = str(data["userHint"])
                if isinstance(data.get("tabs"), list):
                    session["tabs"] = data["tabs"]
                self._apply_session_sync(session, data)
                self._apply_tab_quota_state(session, data)
            await event_bus.emit("profiles_updated", {"profiles": self.list_profiles()})
            return

        if msg_type == "stream_chunk":
            req_id = data.get("id")
            q = self._streams.get(req_id) if req_id else None
            if q is not None:
                await q.put({"seq": data.get("seq", 0), "chunk": data.get("chunk", "")})
            return

        req_id = data.get("id")
        if req_id:
            self.resolve_callback(data)

    def resolve_callback(self, data: dict[str, Any]) -> bool:
        """Resolve a pending unary Future or finalize a pending stream."""
        req_id = data.get("id")
        if not req_id:
            return False

        matched = False
        if req_id in self._pending:
            fut = self._pending[req_id]
            if not fut.done():
                fut.set_result(data)
            matched = True

        if req_id in self._streams:
            q = self._streams[req_id]
            q.put_nowait({
                "done": bool(data.get("done", True)),
                "status": data.get("status"),
                "error": data.get("error"),
                "data": data.get("data"),
            })
            q.put_nowait(None)
            matched = True

        return matched

    @staticmethod
    def _is_profile_healthy(
        session: dict[str, Any],
        model: str | None,
        now: float,
        *,
        rate_kind: str | None = None,
    ) -> bool:
        if session.get("unavailable_until", 0.0) > now:
            return False
        if session.get("quota_unavailable_until", 0.0) > now:
            return False
        if rate_kind == "image" and session.get("image_quota_until", 0.0) > now:
            return False
        if model and session.get("model_cooldowns", {}).get(model, 0.0) > now:
            return False
        return True

    @staticmethod
    def _is_profile_quota_exhausted(
        session: dict[str, Any],
        model: str | None,
        now: float,
        *,
        rate_kind: str | None = None,
    ) -> bool:
        if session.get("quota_unavailable_until", 0.0) > now:
            return True
        if rate_kind == "image" and session.get("image_quota_until", 0.0) > now:
            return True
        if model and session.get("model_cooldowns", {}).get(model, 0.0) > now:
            return True
        return False

    def _all_profiles_exhausted(self, model: str | None, *, rate_kind: str | None = None) -> bool:
        sessions = [s for _, s in self._all_profile_sessions()]
        if not sessions:
            return False
        now = time.time()
        return all(
            self._is_profile_quota_exhausted(s, model, now, rate_kind=rate_kind)
            for s in sessions
        )

    def _exhausted_error(self, model: str | None, *, pinned_profile_id: str | None = None) -> dict[str, Any]:
        if pinned_profile_id:
            return {
                "status": 429,
                "error_code": "PINNED_PROFILE_QUOTA_EXHAUSTED",
                "stop_recommended": True,
                "model": model,
                "profile_id": pinned_profile_id,
                "error": (
                    f"PINNED_PROFILE_QUOTA_EXHAUSTED: Pinned profile '{pinned_profile_id}' "
                    f"has reached quota/cooldown for model '{model or 'default'}'."
                ),
            }
        total = len(self._all_profile_sessions())
        return {
            "status": 429,
            "error_code": "ALL_PROFILES_QUOTA_EXHAUSTED",
            "stop_recommended": True,
            "model": model,
            "profiles_checked": total,
            "error": (
                f"ALL_PROFILES_QUOTA_EXHAUSTED: All {total} profile(s) "
                f"have reached quota/cooldown for model '{model or 'default'}'."
            ),
        }

    def _profile_load(self, profile_id: str) -> int:
        img = self._image_guards.get(profile_id)
        chat = self._chat_guards.get(profile_id)
        return (img.pending_load if img else 0) + (chat.pending_load if chat else 0)

    def available_slots_for(self, rate_kind: str = "image", model: str | None = None) -> int:
        sessions = self._all_profile_sessions(include_persisted=USE_NOISE_DIRECT)
        if not sessions:
            return 0
        if time.monotonic() < self._global_unusual_until:
            return 0
        now = time.time()
        max_per_profile = IMAGE_MAX_CONCURRENT if rate_kind == "image" else CHAT_MAX_CONCURRENT
        guards = self._image_guards if rate_kind == "image" else self._chat_guards
        free = 0
        for ws, s in sessions:
            if ws is None and not (s.get("cookie_map") or {}).get("hatch_sess"):
                continue
            if not self._is_profile_healthy(s, model, now, rate_kind=rate_kind):
                continue
            g = guards.get(s["profile_id"])
            used = g.pending_load if g is not None else 0
            free += max(0, max_per_profile - used)
        return free

    def _select_candidates(
        self,
        *,
        pinned_profile_id: str | None = None,
        model: str | None = None,
        rate_kind: str | None = None,
        include_persisted: bool = False,
    ) -> list[tuple[Optional[object], dict[str, Any]]]:
        now = time.time()
        items: list[tuple[Optional[object], dict[str, Any]]] = []
        for ws, s in self._all_profile_sessions(include_persisted=include_persisted):
            if pinned_profile_id and s.get("profile_id") != pinned_profile_id:
                continue
            items.append((ws, s))

        if pinned_profile_id:
            return items

        healthy = [pair for pair in items if self._is_profile_healthy(pair[1], model, now, rate_kind=rate_kind)]
        if not healthy:
            return []

        def rank(pair: tuple[Optional[object], dict[str, Any]]) -> tuple:
            ws, s = pair
            pid = s.get("profile_id", "")
            auth_ok = s.get("authenticated") is not False and bool(s.get("has_session_cookie"))
            return (auth_ok, ws is not None, -self._profile_load(pid), -s.get("request_count", 0))

        healthy.sort(key=rank, reverse=True)
        return healthy

    @staticmethod
    def _error_text_blob(result: dict[str, Any]) -> str:
        parts: list[str] = []
        if result.get("error"):
            parts.append(str(result["error"]))
        data = result.get("data")
        if isinstance(data, str):
            parts.append(data[:4096])
        elif isinstance(data, dict):
            filtered = {k: v for k, v in data.items() if k != "base64"}
            if filtered:
                parts.append(str(filtered)[:4096])
        return " ".join(parts).lower()

    @classmethod
    def _should_failover(cls, result: dict[str, Any]) -> bool:
        if not result.get("error") and (result.get("status") is None or int(result["status"]) < 400):
            return False
        blob = cls._error_text_blob(result)
        return any(m in blob for m in _FAILOVER_MARKERS)

    def _record_error_cooldown(
        self,
        session: dict[str, Any],
        result: dict[str, Any],
        model: str | None,
        *,
        rate_kind: str | None = None,
    ) -> None:
        if not result.get("error") and (result.get("status") is None or int(result["status"]) < 400):
            return
        blob = self._error_text_blob(result)
        pid = session.get("profile_id")
        if "unusual activity" in blob or "unusual_activity" in blob:
            session["quota_unavailable_until"] = max(
                session.get("quota_unavailable_until", 0.0),
                time.time() + UNUSUAL_ACTIVITY_COOLDOWN_S,
            )
            if len(self._all_profile_sessions()) == 1 or self._all_profiles_exhausted(model, rate_kind=rate_kind):
                self._global_unusual_until = max(
                    self._global_unusual_until,
                    time.monotonic() + UNUSUAL_ACTIVITY_COOLDOWN_S,
                )
        elif _is_image_quota_message(blob, rate_kind):
            until = _parse_quota_reset_until(str(result.get("error") or blob))
            reason = str(result.get("error") or "Image generation quota exhausted").strip()[:240]
            session["image_quota_until"] = max(session.get("image_quota_until", 0.0), until)
            session["image_quota_reason"] = reason
        elif "quota_reached" in blob or "quota" in blob or "rate_limit" in blob:
            until = _parse_quota_reset_until(str(result.get("error") or blob))
            if model:
                session.setdefault("model_cooldowns", {})[model] = max(
                    session.get("model_cooldowns", {}).get(model, 0.0),
                    until,
                )
            else:
                session["quota_unavailable_until"] = max(session.get("quota_unavailable_until", 0.0), until)
        elif self._should_failover(result):
            session["unavailable_until"] = max(session.get("unavailable_until", 0.0), time.time() + 60.0)

    async def send_command(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout: float = 120.0,
        pinned_profile_id: str | None = None,
        rate_kind: str | None = None,
        model: str | None = None,
    ) -> dict[str, Any]:
        if not self.connected:
            return {"error": "Extension not connected"}

        if rate_kind in ("chat", "image"):
            remaining = self._global_unusual_until - time.monotonic()
            if remaining > 0:
                return {"status": 429, "error": f"GLOBAL_COOLDOWN_ACTIVE ({int(remaining)}s)"}

        candidates = self._select_candidates(pinned_profile_id=pinned_profile_id, model=model, rate_kind=rate_kind)
        if not candidates:
            if pinned_profile_id:
                return {"error": f"Pinned profile {pinned_profile_id} is offline"}
            if self._extensions and self._all_profiles_exhausted(model, rate_kind=rate_kind):
                return self._exhausted_error(model)
            return {"error": "Extension not connected"}

        last_result: dict[str, Any] = {"error": "Extension not connected"}
        for idx, (ws, session) in enumerate(candidates):
            if ws not in self._extensions:
                continue

            profile_id = session["profile_id"]
            guard = self._guard_for(profile_id, rate_kind) if rate_kind in ("chat", "image") else None
            acquired = False
            if guard is not None:
                guard.reserve()

            req_id = str(uuid.uuid4())
            fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
            self._pending[req_id] = fut
            self._pending_ws[req_id] = ws
            try:
                if guard is not None:
                    await guard.acquire()
                    acquired = True
                session["request_count"] = session.get("request_count", 0) + 1
                await ws.send(json.dumps({
                    "id": req_id,
                    "method": method,
                    "params": params or {},
                }))
                last_result = await asyncio.wait_for(fut, timeout=timeout)
            except asyncio.TimeoutError:
                last_result = {"error": f"Timeout ({timeout}s) waiting for {method}"}
            except Exception as e:
                last_result = {"error": str(e)}
            finally:
                self._pending.pop(req_id, None)
                self._pending_ws.pop(req_id, None)
                if guard is not None:
                    if acquired:
                        guard.release()
                    guard.unreserve()

            self._record_error_cooldown(session, last_result, model, rate_kind=rate_kind)
            if method in ("probe_tab", "sync_session") and isinstance(last_result.get("data"), dict):
                self._apply_session_sync(session, last_result["data"])
                self._apply_tab_quota_state(session, last_result["data"])
            has_next = (idx + 1) < len(candidates)
            if not pinned_profile_id and has_next and self._should_failover(last_result):
                session["unavailable_until"] = max(session.get("unavailable_until", 0.0), time.time() + 60.0)
                continue

            return last_result

        return last_result

    async def stream_command(
        self,
        params: dict[str, Any],
        *,
        method: str = "run_turn",
        timeout_per_chunk: float = 120.0,
        pinned_profile_id: str | None = None,
        rate_kind: str = "chat",
        model: str | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        if not self.connected:
            yield {"error": "Extension not connected"}
            return

        remaining = self._global_unusual_until - time.monotonic()
        if remaining > 0:
            yield {"status": 429, "error": f"GLOBAL_COOLDOWN_ACTIVE ({int(remaining)}s)"}
            return

        candidates = self._select_candidates(pinned_profile_id=pinned_profile_id, model=model, rate_kind=rate_kind)
        if not candidates:
            if pinned_profile_id:
                yield {"error": f"Pinned profile {pinned_profile_id} is offline"}
            elif self._extensions and self._all_profiles_exhausted(model, rate_kind=rate_kind):
                yield self._exhausted_error(model)
            else:
                yield {"error": "Extension not connected"}
            return

        if pinned_profile_id:
            now = time.time()
            _, pinned_sess = candidates[0]
            if not self._is_profile_healthy(pinned_sess, model, now, rate_kind=rate_kind):
                yield self._exhausted_error(model, pinned_profile_id=pinned_profile_id)
                return

        last_error_item: dict[str, Any] = {"error": "Extension not connected"}
        tried_profiles: set[str] = set()
        for _ in range(len(candidates)):
            rem = [
                (ws, s)
                for ws, s in self._select_candidates(pinned_profile_id=pinned_profile_id, model=model, rate_kind=rate_kind)
                if s.get("profile_id") not in tried_profiles
            ]
            if not rem:
                break
            ws, session = rem[0]
            if ws not in self._extensions:
                continue

            profile_id = session["profile_id"]
            tried_profiles.add(profile_id)
            guard = self._guard_for(profile_id, rate_kind)
            guard.reserve()
            acquired = False

            req_id = str(uuid.uuid4())
            q: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
            self._streams[req_id] = q
            self._stream_ws[req_id] = ws
            has_emitted_output = False
            failed_before_output = False
            try:
                await guard.acquire()
                acquired = True
                session["request_count"] = session.get("request_count", 0) + 1
                await ws.send(json.dumps({
                    "id": req_id,
                    "method": method,
                    "params": params,
                }))
                while True:
                    item = await asyncio.wait_for(q.get(), timeout=timeout_per_chunk)
                    if item is None:
                        break
                    item.setdefault("profile_id", profile_id)
                    if item.get("chunk"):
                        has_emitted_output = True
                    if item.get("error"):
                        self._record_error_cooldown(session, item, model, rate_kind=rate_kind)
                        last_error_item = item
                        has_next = any(
                            s.get("profile_id") not in tried_profiles
                            for _, s in self._select_candidates(pinned_profile_id=pinned_profile_id, model=model, rate_kind=rate_kind)
                        )
                        if not pinned_profile_id and not has_emitted_output and self._should_failover(item) and has_next:
                            failed_before_output = True
                            await event_bus.emit("profile_failover", {
                                "from_profile_id": profile_id,
                                "model": model,
                                "reason": str(item.get("error"))[:200],
                            })
                            break
                        if not has_emitted_output and self._all_profiles_exhausted(model, rate_kind=rate_kind):
                            yield self._exhausted_error(model, pinned_profile_id=pinned_profile_id)
                            return
                        yield item
                        return
                    yield item
            except asyncio.TimeoutError:
                err_item = {"error": f"Stream chunk timeout ({timeout_per_chunk}s)", "profile_id": profile_id}
                self._record_error_cooldown(session, err_item, model, rate_kind=rate_kind)
                yield err_item
                return
            finally:
                self._streams.pop(req_id, None)
                self._stream_ws.pop(req_id, None)
                if acquired:
                    guard.release()
                guard.unreserve()

            if not failed_before_output:
                return

        if self._all_profiles_exhausted(model, rate_kind=rate_kind):
            yield self._exhausted_error(model, pinned_profile_id=pinned_profile_id)
        else:
            yield last_error_item

    async def api_fetch(
        self,
        path_or_url: str,
        *,
        method: str = "GET",
        headers: dict[str, str] | None = None,
        body: Any = None,
        pinned_profile_id: str | None = None,
        timeout: float = 60.0,
    ) -> dict[str, Any]:
        """Execute a same-origin fetch() inside the signed-in muse.ai tab."""
        return await self.send_command(
            "api_fetch",
            {
                "url": path_or_url,
                "method": method,
                "headers": headers or {},
                "body": body,
            },
            timeout=timeout,
            pinned_profile_id=pinned_profile_id,
        )

    async def sync_session(self, pinned_profile_id: str | None = None) -> dict[str, Any]:
        """Ask the extension to refresh cookies, localStorage, sessionStorage, and /api/session."""
        return await self.send_command("sync_session", {}, timeout=20.0, pinned_profile_id=pinned_profile_id)

    async def reload_extension(self, pinned_profile_id: str | None = None) -> dict[str, Any]:
        """Ask connected extension(s) to call chrome.runtime.reload() and re-connect."""
        if not self.connected:
            return {"ok": False, "error": "Extension not connected"}
        reloaded = 0
        for ws, session in list(self._extensions.items()):
            if pinned_profile_id and session.get("profile_id") != pinned_profile_id:
                continue
            try:
                await ws.send(json.dumps({"id": str(uuid.uuid4()), "method": "reload_extension", "params": {}}))
                reloaded += 1
            except Exception as exc:
                logger.warning("Failed to send reload_extension to %s: %s", session.get("profile_id"), exc)
        return {"ok": reloaded > 0, "reloaded": reloaded}

    async def probe_ui(
        self,
        pinned_profile_id: str | None = None,
        *,
        inspect_menus: bool = False,
    ) -> dict[str, Any]:
        params = {"inspect_menus": True} if inspect_menus else {}
        return await self.send_command("probe_ui", params, timeout=20.0, pinned_profile_id=pinned_profile_id)

    async def probe_tab(self, pinned_profile_id: str | None = None) -> dict[str, Any]:
        return await self.send_command("probe_tab", {}, timeout=20.0, pinned_profile_id=pinned_profile_id)

    async def scan_images(self, pinned_profile_id: str | None = None) -> dict[str, Any]:
        return await self.send_command("scan_images", {}, timeout=20.0, pinned_profile_id=pinned_profile_id)

    async def fetch_media(self, url: str, pinned_profile_id: str | None = None) -> dict[str, Any]:
        return await self.send_command("fetch_media", {"url": url}, timeout=60.0, pinned_profile_id=pinned_profile_id)


_bridge_client: BridgeClient | None = None


def get_bridge_client() -> BridgeClient:
    global _bridge_client
    if _bridge_client is None:
        _bridge_client = BridgeClient()
    return _bridge_client

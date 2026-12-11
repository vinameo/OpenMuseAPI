"""ThreadManager — manages ephemeral (use-and-delete) vs persistent threads for Muse AI."""
from __future__ import annotations

import logging
from typing import Any, Optional

from fastapi import HTTPException

from server.config import AUTO_DELETE_EPHEMERAL, DEFAULT_THREAD_MODE
from server.db import crud
from server.services.bridge_client import BridgeClient
from server.services.muse_api_client import MuseApiClient

logger = logging.getLogger(__name__)


class ThreadManager:
    """Handles lifecycle and sticky-profile routing for Muse conversation threads."""

    async def prepare_thread(
        self,
        *,
        thread_mode: Optional[str] = None,
        thread_id: Optional[str] = None,
        model: str = "muse-default",
        aspect_ratio: str = "16:9",
        title: Optional[str] = None,
    ) -> dict[str, Any]:
        """Resolve an existing persistent thread or create a new local thread row."""
        if thread_id:
            existing = await crud.get_thread(thread_id)
            if not existing:
                raise HTTPException(status_code=404, detail=f"Thread {thread_id} not found")
            if existing["status"] == "DELETED":
                raise HTTPException(status_code=409, detail=f"Thread {thread_id} was already deleted")
            return existing

        mode = (thread_mode or DEFAULT_THREAD_MODE).strip().lower()
        if mode not in ("ephemeral", "persistent"):
            raise HTTPException(status_code=400, detail="thread_mode must be 'ephemeral' or 'persistent'")

        return await crud.create_thread(
            profile_id=None,
            mode=mode,
            model=model,
            aspect_ratio=aspect_ratio,
            title=title,
        )

    async def bind_remote_state(
        self,
        thread_id: str,
        *,
        profile_id: Optional[str],
        muse_session_id: Optional[str] = None,
        muse_conversation_id: Optional[str] = None,
        last_message_id: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        """Persist profile ownership and remote Muse session/message IDs."""
        if profile_id:
            await crud.upsert_profile(profile_id)
        updates: dict[str, Any] = {}
        if profile_id:
            updates["profile_id"] = profile_id
        if muse_session_id:
            updates["muse_session_id"] = muse_session_id
        if muse_conversation_id:
            updates["muse_conversation_id"] = muse_conversation_id
        if last_message_id:
            updates["last_message_id"] = last_message_id
        return await crud.update_thread(thread_id, **updates)

    async def delete_remote_session(
        self,
        client: BridgeClient,
        *,
        muse_session_id: Optional[str] = None,
        profile_id: Optional[str] = None,
    ) -> bool:
        """Delete a remote Muse side chat/session via synced HTTP API first, or extension UI fallback."""
        try:
            if muse_session_id:
                ctx = client.get_session_context(profile_id, include_secrets=True)
                if ctx and ctx.get("cookie_header"):
                    api = MuseApiClient(client)
                    res = await api.delete_session(muse_session_id, profile_id=profile_id)
                    if res.get("ok"):
                        logger.info("Deleted remote Muse session %s via %s", muse_session_id, res.get("via"))
                        return True
            if client.connected:
                ui_res = await client.send_command(
                    "delete_side_chat",
                    {"sessionId": muse_session_id} if muse_session_id else {},
                    pinned_profile_id=profile_id,
                    timeout=15.0,
                )
                data = ui_res.get("data") or {}
                if isinstance(data, dict) and data.get("ok"):
                    logger.info("Deleted active Muse side chat via extension UI")
                    return True
            return False
        except Exception as exc:
            logger.warning("Remote Muse session delete exception: %s", exc)
            return False

    async def finalize_ephemeral_if_needed(
        self,
        client: BridgeClient,
        thread_id: str,
    ) -> bool:
        """Clean up ephemeral thread AFTER generated images are safely downloaded locally."""
        if not AUTO_DELETE_EPHEMERAL:
            return False
        thread = await crud.get_thread(thread_id)
        if not thread or thread.get("mode") != "ephemeral":
            return False
        sid = thread.get("muse_session_id")
        deleted = await self.delete_remote_session(
            client,
            muse_session_id=sid,
            profile_id=thread.get("profile_id"),
        )
        await crud.update_thread(thread_id, status="DELETED")
        return deleted

    async def delete_thread(
        self,
        client: BridgeClient,
        thread_id: str,
        *,
        delete_remote: bool = True,
    ) -> dict[str, Any]:
        thread = await crud.get_thread(thread_id)
        if not thread:
            raise HTTPException(status_code=404, detail="Thread not found")
        remote_deleted = False
        if delete_remote and (thread.get("muse_session_id") or thread.get("profile_id")):
            remote_deleted = await self.delete_remote_session(
                client,
                muse_session_id=thread.get("muse_session_id"),
                profile_id=thread.get("profile_id"),
            )
        await crud.update_thread(thread_id, status="DELETED")
        return {"id": thread_id, "status": "DELETED", "remote_deleted": remote_deleted}


_thread_manager: ThreadManager | None = None


def get_thread_manager() -> ThreadManager:
    global _thread_manager
    if _thread_manager is None:
        _thread_manager = ThreadManager()
    return _thread_manager

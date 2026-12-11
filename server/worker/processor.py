"""Background SQLite job queue worker for concurrent/batch image & chat jobs on Muse AI."""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from fastapi import HTTPException

from server.config import (
    QUEUE_MAX_CONCURRENT,
    QUEUE_MAX_RETRIES,
    QUEUE_POLL_INTERVAL_S,
    QUEUE_RETRY_BASE_DELAY_S,
)
from server.db import crud
from server.services.bridge_client import get_bridge_client
from server.services.event_bus import event_bus
from server.services.muse_service import get_muse_service
from server.services.thread_manager import get_thread_manager

logger = logging.getLogger(__name__)

_IMAGE_JOB_TYPES = {"GENERATE_IMAGE", "EDIT_IMAGE"}
_NON_RETRYABLE_CODES = {
    "ALL_PROFILES_QUOTA_EXHAUSTED",
    "PINNED_PROFILE_QUOTA_EXHAUSTED",
    "QUOTA_EXHAUSTED",
}


def _utc_iso_after(seconds: float) -> str:
    dt = datetime.now(timezone.utc) + timedelta(seconds=seconds)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _extract_error_info(exc: Exception) -> tuple[Optional[int], Optional[str], str]:
    if isinstance(exc, HTTPException):
        detail = exc.detail
        if isinstance(detail, dict):
            code = detail.get("error_code")
            msg = str(detail.get("message") or detail)
            return exc.status_code, str(code) if code else None, msg
        return exc.status_code, None, str(detail)
    return None, None, str(exc) or exc.__class__.__name__


def _is_non_retryable(status: Optional[int], error_code: Optional[str], message: str) -> bool:
    if error_code in _NON_RETRYABLE_CODES:
        return True
    if status in (400, 404, 413, 429):
        return True
    low = message.lower()
    if "quota_exhausted" in low or "quota_reached" in low or "unusual_activity" in low:
        return True
    return False


class WorkerController:
    """Dispatches queued SQLite jobs across connected Chrome profiles."""

    def __init__(self) -> None:
        self._shutdown = asyncio.Event()
        self._wake = asyncio.Event()
        self._active_tasks: dict[str, asyncio.Task[None]] = {}
        self._running = False

    @property
    def active_count(self) -> int:
        return len(self._active_tasks)

    @property
    def is_running(self) -> bool:
        return self._running

    def notify(self) -> None:
        self._wake.set()

    def request_shutdown(self) -> None:
        self._shutdown.set()
        self._wake.set()

    async def drain(self, timeout: float = 15.0) -> None:
        if not self._active_tasks:
            return
        tasks = list(self._active_tasks.values())
        _, pending = await asyncio.wait(tasks, timeout=timeout)
        if pending:
            logger.warning("Worker drain timeout with %d active task(s); cancelling", len(pending))
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

    async def _cleanup_stale_processing(self) -> int:
        reset_count = await crud.reset_stale_processing_jobs()
        if reset_count:
            logger.info("Reset %d stale PROCESSING job(s) back to PENDING", reset_count)
        return reset_count

    async def start(self) -> None:
        self._shutdown.clear()
        self._running = True
        await self._cleanup_stale_processing()
        try:
            while not self._shutdown.is_set():
                self._wake.clear()
                try:
                    await self.dispatch_once()
                except Exception as exc:
                    logger.exception("Worker dispatch tick failed: %s", exc)
                if self._shutdown.is_set():
                    break
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=QUEUE_POLL_INTERVAL_S)
                except asyncio.TimeoutError:
                    pass
        finally:
            self._running = False

    async def dispatch_once(self) -> int:
        client = get_bridge_client()
        if not client.has_active_backend:
            return 0

        free_workers = max(0, QUEUE_MAX_CONCURRENT - len(self._active_tasks))
        if free_workers <= 0:
            return 0

        candidates = await crud.list_actionable_jobs(limit=max(free_workers * 4, 16))
        if not candidates:
            return 0

        image_slots = client.available_slots_for("image")
        chat_slots = client.available_slots_for("chat")
        dispatched = 0

        for job in candidates:
            if dispatched >= free_workers:
                break
            jid = job["id"]
            if jid in self._active_tasks:
                continue

            jtype = job["type"]
            if jtype in _IMAGE_JOB_TYPES:
                model = job.get("model")
                if min(image_slots, client.available_slots_for("image", model)) <= 0:
                    continue
                if not await crud.claim_job_if_pending(jid):
                    continue
                image_slots -= 1
            elif jtype == "CHAT":
                model = job.get("model")
                if min(chat_slots, client.available_slots_for("chat", model)) <= 0:
                    continue
                if not await crud.claim_job_if_pending(jid):
                    continue
                chat_slots -= 1
            else:
                if not await crud.claim_job_if_pending(jid):
                    continue

            task = asyncio.create_task(self._run_job(job))
            self._active_tasks[jid] = task
            dispatched += 1

        return dispatched

    async def _run_job(self, job: dict[str, Any]) -> None:
        jid = job["id"]
        batch_id = job.get("batch_id")
        try:
            await event_bus.emit("job_started", {
                "job_id": jid,
                "batch_id": batch_id,
                "type": job["type"],
            })
            result = await self._execute_job(job)
            await crud.update_job(
                jid,
                status="COMPLETED",
                thread_id=result.get("thread_id") or job.get("thread_id"),
                profile_id=result.get("profile_id") or job.get("profile_id"),
                result_json=json.dumps(result, ensure_ascii=False),
                error_message=None,
                next_retry_at=None,
            )
            await event_bus.emit("job_completed", {
                "job_id": jid,
                "batch_id": batch_id,
                "type": job["type"],
                "asset_count": len(result.get("assets") or []),
            })
        except asyncio.CancelledError:
            await crud.update_job(jid, status="PENDING", error_message="reset: cancelled on shutdown")
            raise
        except Exception as exc:
            status_code, err_code, err_msg = _extract_error_info(exc)
            retries = int(job.get("retry_count") or 0)
            if not _is_non_retryable(status_code, err_code, err_msg) and retries < QUEUE_MAX_RETRIES:
                delay = min(60.0, QUEUE_RETRY_BASE_DELAY_S * (2 ** retries))
                await crud.update_job(
                    jid,
                    status="PENDING",
                    retry_count=retries + 1,
                    next_retry_at=_utc_iso_after(delay),
                    error_message=err_msg[:500],
                )
            else:
                await crud.update_job(
                    jid,
                    status="FAILED",
                    error_message=err_msg[:500],
                    next_retry_at=None,
                )
                await event_bus.emit("job_failed", {
                    "job_id": jid,
                    "batch_id": batch_id,
                    "type": job["type"],
                    "error_code": err_code,
                    "error": err_msg[:200],
                })
        finally:
            self._active_tasks.pop(jid, None)
            if batch_id:
                await self._maybe_emit_batch_done(batch_id)
            self.notify()

    async def _maybe_emit_batch_done(self, batch_id: str) -> None:
        jobs = await crud.list_jobs(batch_id=batch_id, limit=1000)
        if jobs and all(j["status"] in ("COMPLETED", "FAILED", "CANCELLED") for j in jobs):
            await event_bus.emit("batch_completed", {
                "batch_id": batch_id,
                "total": len(jobs),
                "completed": sum(1 for j in jobs if j["status"] == "COMPLETED"),
                "failed": sum(1 for j in jobs if j["status"] == "FAILED"),
                "cancelled": sum(1 for j in jobs if j["status"] == "CANCELLED"),
            })

    async def _execute_job(self, job: dict[str, Any]) -> dict[str, Any]:
        payload = json.loads(job.get("payload_json") or "{}")
        jtype = job["type"]
        svc = get_muse_service()

        if jtype == "GENERATE_IMAGE":
            return await svc.run_turn(
                prompt=payload["prompt"],
                thread_mode=payload.get("thread_mode"),
                thread_id=payload.get("thread_id") or job.get("thread_id"),
                model=job.get("model") or payload.get("model"),
                create_image=True,
                aspect_ratio=job.get("aspect_ratio") or payload.get("aspect_ratio"),
                image_quality=payload.get("image_quality"),
                attachment_asset_ids=payload.get("attachment_asset_ids"),
            )

        if jtype == "EDIT_IMAGE":
            attachments = payload.get("attachment_asset_ids")
            if not attachments and payload.get("source_asset_id"):
                attachments = [payload["source_asset_id"]]
            return await svc.run_turn(
                prompt=payload["prompt"],
                thread_mode="persistent",
                thread_id=payload.get("thread_id") or job.get("thread_id"),
                model=job.get("model") or payload.get("model"),
                create_image=True,
                aspect_ratio=job.get("aspect_ratio") or payload.get("aspect_ratio"),
                image_quality=payload.get("image_quality"),
                attachment_asset_ids=attachments,
            )

        if jtype == "CHAT":
            return await svc.run_turn(
                prompt=payload["prompt"],
                thread_mode=payload.get("thread_mode"),
                thread_id=payload.get("thread_id") or job.get("thread_id"),
                model=job.get("model") or payload.get("model"),
                create_image=bool(payload.get("create_image", False)),
                aspect_ratio=job.get("aspect_ratio") or payload.get("aspect_ratio"),
                image_quality=payload.get("image_quality"),
                attachment_asset_ids=payload.get("attachment_asset_ids"),
            )

        if jtype == "DELETE_REMOTE_THREAD":
            sid = payload.get("muse_session_id")
            pid = payload.get("profile_id") or job.get("profile_id")
            deleted = await get_thread_manager().delete_remote_session(
                get_bridge_client(),
                muse_session_id=sid,
                profile_id=pid,
            )
            return {"deleted": deleted, "muse_session_id": sid}

        raise ValueError(f"Unsupported job type: {jtype}")


_worker: WorkerController | None = None


def get_worker() -> WorkerController:
    global _worker
    if _worker is None:
        _worker = WorkerController()
    return _worker

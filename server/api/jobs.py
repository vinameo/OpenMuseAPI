"""Batch & async job queue API routes for Muse Kit."""
from __future__ import annotations

import json
import uuid
from typing import Any, Literal, Optional, Sequence

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, Field

from server.config import (
    DEFAULT_IMAGE_ASPECT_RATIO,
    DEFAULT_MODEL,
    QUEUE_MAX_CONCURRENT,
)
from server.db import crud
from server.protocol import muse_codec as mc
from server.services.attachments import (
    AttachmentInput,
    combine_attachment_sources,
    multipart_openapi_schema,
    parse_json_or_multipart,
    validate_and_stage_attachments,
)
from server.services.bridge_client import get_bridge_client
from server.services.event_bus import event_bus
from server.worker.processor import get_worker

router = APIRouter(prefix="/api", tags=["queue"])


class EnqueueJobRequest(BaseModel):
    type: Literal["GENERATE_IMAGE", "EDIT_IMAGE", "CHAT"] = "GENERATE_IMAGE"
    prompt: str
    thread_mode: Optional[Literal["ephemeral", "persistent"]] = None
    thread_id: Optional[str] = None
    source_asset_id: Optional[str] = None
    model: Optional[str] = None
    aspect_ratio: Optional[str] = None
    image_quality: Optional[str] = None
    create_image: Optional[bool] = None
    attachment_asset_ids: Optional[list[str]] = None
    attachments: Optional[list[AttachmentInput]] = None
    images: Optional[list[AttachmentInput]] = None
    priority: int = Field(default=10, ge=0, le=100)
    idempotency_key: Optional[str] = None
    batch_id: Optional[str] = None


class BatchJobItem(BaseModel):
    type: Optional[Literal["GENERATE_IMAGE", "EDIT_IMAGE", "CHAT"]] = None
    prompt: str
    thread_mode: Optional[Literal["ephemeral", "persistent"]] = None
    thread_id: Optional[str] = None
    source_asset_id: Optional[str] = None
    model: Optional[str] = None
    aspect_ratio: Optional[str] = None
    image_quality: Optional[str] = None
    create_image: Optional[bool] = None
    attachment_asset_ids: Optional[list[str]] = None
    attachments: Optional[list[AttachmentInput]] = None
    images: Optional[list[AttachmentInput]] = None
    priority: Optional[int] = Field(default=None, ge=0, le=100)
    idempotency_key: Optional[str] = None


class BatchCreateRequest(BaseModel):
    batch_id: Optional[str] = None
    idempotency_key: Optional[str] = None
    type: Literal["GENERATE_IMAGE", "EDIT_IMAGE", "CHAT"] = "GENERATE_IMAGE"
    thread_mode: Optional[Literal["ephemeral", "persistent"]] = None
    model: Optional[str] = None
    aspect_ratio: Optional[str] = None
    image_quality: Optional[str] = None
    priority: int = Field(default=10, ge=0, le=100)
    items: Optional[list[BatchJobItem]] = None
    prompts: Optional[list[str]] = Field(
        default=None,
        description="Shorthand list of prompts when all jobs share the batch defaults.",
    )


def _format_job(row: dict[str, Any], *, queue_position: Optional[int] = None) -> dict[str, Any]:
    out = dict(row)
    try:
        out["payload"] = json.loads(out.pop("payload_json") or "{}")
    except json.JSONDecodeError:
        out["payload"] = {}
    raw_res = out.pop("result_json", None)
    if raw_res:
        try:
            out["result"] = json.loads(raw_res)
        except json.JSONDecodeError:
            out["result"] = None
    else:
        out["result"] = None
    if queue_position is not None:
        out["queue_position"] = queue_position
    return out


async def _prepare_job_spec(
    *,
    job_type: str,
    prompt: str,
    batch_id: Optional[str],
    thread_mode: Optional[str],
    thread_id: Optional[str],
    source_asset_id: Optional[str],
    model: Optional[str],
    aspect_ratio: Optional[str],
    image_quality: Optional[str] = None,
    create_image: Optional[bool],
    attachment_asset_ids: Optional[Sequence[str]],
    attachments: Optional[Sequence[AttachmentInput]] = None,
    images: Optional[Sequence[AttachmentInput]] = None,
    upload_files: Sequence[Any] = (),
    priority: int,
    idempotency_key: Optional[str],
) -> dict[str, Any]:
    if not prompt or not prompt.strip():
        raise HTTPException(status_code=400, detail="prompt must not be empty")

    existing_ids, inline_items = combine_attachment_sources(
        attachment_asset_ids=attachment_asset_ids,
        source_asset_id=source_asset_id,
        attachments=attachments,
        images=images,
    )
    if job_type == "EDIT_IMAGE" and not thread_id and not existing_ids and not inline_items and not upload_files:
        raise HTTPException(
            status_code=400,
            detail="EDIT_IMAGE requires thread_id, source_asset_id, or image attachments",
        )

    staged_ids = await validate_and_stage_attachments(
        existing_asset_ids=existing_ids,
        inline_items=inline_items,
        upload_files=upload_files,
    )

    resolved_model = mc.resolve_model(model or DEFAULT_MODEL)["key"]
    resolved_ratio = mc.resolve_aspect_ratio(aspect_ratio or DEFAULT_IMAGE_ASPECT_RATIO)
    resolved_quality = mc.resolve_image_quality(image_quality)["key"]
    resolved_create_img = True if job_type in ("GENERATE_IMAGE", "EDIT_IMAGE") else bool(create_image)

    payload: dict[str, Any] = {
        "prompt": prompt,
        "thread_mode": "persistent" if job_type == "EDIT_IMAGE" else thread_mode,
        "thread_id": thread_id,
        "source_asset_id": source_asset_id,
        "model": resolved_model,
        "aspect_ratio": resolved_ratio,
        "image_quality": resolved_quality,
        "create_image": resolved_create_img,
        "attachment_asset_ids": staged_ids or None,
    }
    return {
        "job_type": job_type,
        "payload": payload,
        "batch_id": batch_id,
        "thread_id": thread_id,
        "model": resolved_model,
        "aspect_ratio": resolved_ratio,
        "priority": priority,
        "idempotency_key": idempotency_key,
    }


@router.post("/jobs", openapi_extra=multipart_openapi_schema(EnqueueJobRequest))
async def enqueue_job(request: Request) -> dict[str, Any]:
    """Enqueue one asynchronous job (JSON or multipart/form-data) into the SQLite queue."""
    body, upload_files = await parse_json_or_multipart(request, EnqueueJobRequest)
    spec = await _prepare_job_spec(
        job_type=body.type,
        prompt=body.prompt,
        batch_id=body.batch_id,
        thread_mode=body.thread_mode,
        thread_id=body.thread_id,
        source_asset_id=body.source_asset_id,
        model=body.model,
        aspect_ratio=body.aspect_ratio,
        image_quality=body.image_quality,
        create_image=body.create_image,
        attachment_asset_ids=body.attachment_asset_ids,
        attachments=body.attachments,
        images=body.images,
        upload_files=upload_files,
        priority=body.priority,
        idempotency_key=body.idempotency_key,
    )
    row, created = await crud.create_job(**spec)
    pos = await crud.get_queue_position(row)
    if created:
        await event_bus.emit("job_queued", {
            "job_id": row["id"],
            "batch_id": row.get("batch_id"),
            "type": row["type"],
        })
        get_worker().notify()
    return {"ok": True, "created": created, "job": _format_job(row, queue_position=pos)}


@router.post("/jobs/batch")
async def enqueue_batch(body: BatchCreateRequest) -> dict[str, Any]:
    """Enqueue multiple image/chat jobs at once for queued execution across connected profiles."""
    items: list[BatchJobItem] = list(body.items or [])
    if body.prompts:
        items.extend(BatchJobItem(prompt=p) for p in body.prompts)
    if not items:
        raise HTTPException(status_code=400, detail="Provide non-empty 'items' or 'prompts'")

    batch_id = body.batch_id or f"batch_{uuid.uuid4().hex[:12]}"
    prepared_specs: list[dict[str, Any]] = []

    for idx, item in enumerate(items):
        idem_key = item.idempotency_key or (
            f"{body.idempotency_key}:{idx}" if body.idempotency_key else None
        )
        prepared_specs.append(
            await _prepare_job_spec(
                job_type=item.type or body.type,
                prompt=item.prompt,
                batch_id=batch_id,
                thread_mode=item.thread_mode if item.thread_mode is not None else body.thread_mode,
                thread_id=item.thread_id,
                source_asset_id=item.source_asset_id,
                model=item.model or body.model,
                aspect_ratio=item.aspect_ratio or body.aspect_ratio,
                image_quality=item.image_quality or body.image_quality,
                create_image=item.create_image,
                attachment_asset_ids=item.attachment_asset_ids,
                attachments=item.attachments,
                images=item.images,
                priority=item.priority if item.priority is not None else body.priority,
                idempotency_key=idem_key,
            )
        )

    created_count = 0
    dedup_count = 0
    formatted: list[dict[str, Any]] = []
    for spec in prepared_specs:
        row, created = await crud.create_job(**spec)
        if created:
            created_count += 1
        else:
            dedup_count += 1
        pos = await crud.get_queue_position(row)
        formatted.append(_format_job(row, queue_position=pos))

    if created_count:
        await event_bus.emit("batch_queued", {
            "batch_id": batch_id,
            "count": created_count,
        })
        get_worker().notify()

    return {
        "ok": True,
        "batch_id": batch_id,
        "created_count": created_count,
        "deduplicated_count": dedup_count,
        "total": len(formatted),
        "jobs": formatted,
    }


@router.get("/jobs/batch-status")
async def get_batch_status(batch_id: str = Query(...)) -> dict[str, Any]:
    rows = await crud.list_jobs(batch_id=batch_id, limit=1000)
    if not rows:
        raise HTTPException(status_code=404, detail="Batch not found")

    counts = {"PENDING": 0, "PROCESSING": 0, "COMPLETED": 0, "FAILED": 0, "CANCELLED": 0}
    formatted: list[dict[str, Any]] = []
    for r in rows:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
        pos = await crud.get_queue_position(r)
        formatted.append(_format_job(r, queue_position=pos))

    done = counts["PENDING"] == 0 and counts["PROCESSING"] == 0
    return {
        "batch_id": batch_id,
        "total": len(rows),
        "pending": counts["PENDING"],
        "processing": counts["PROCESSING"],
        "completed": counts["COMPLETED"],
        "failed": counts["FAILED"],
        "cancelled": counts["CANCELLED"],
        "done": done,
        "jobs": formatted,
    }


@router.post("/jobs/batch-cancel")
async def cancel_batch(batch_id: str = Query(...)) -> dict[str, Any]:
    rows = await crud.list_jobs(batch_id=batch_id, limit=1000)
    if not rows:
        raise HTTPException(status_code=404, detail="Batch not found")
    cancelled = await crud.cancel_batch_pending_jobs(batch_id)
    return {"ok": True, "batch_id": batch_id, "cancelled_count": cancelled}


@router.get("/queue/status")
async def get_queue_status() -> dict[str, Any]:
    counts = await crud.get_queue_counts()
    client = get_bridge_client()
    worker = get_worker()
    return {
        "counts": counts,
        "pending": counts["PENDING"],
        "processing": counts["PROCESSING"],
        "completed": counts["COMPLETED"],
        "failed": counts["FAILED"],
        "cancelled": counts["CANCELLED"],
        "worker_running": worker.is_running,
        "active_workers": worker.active_count,
        "max_concurrent_workers": QUEUE_MAX_CONCURRENT,
        "available_image_slots": client.available_slots_for("image"),
        "available_chat_slots": client.available_slots_for("chat"),
        "active_profiles": len(client.list_profiles()),
    }


@router.get("/jobs")
async def list_jobs_endpoint(
    status: Optional[str] = None,
    batch_id: Optional[str] = None,
    job_type: Optional[str] = Query(default=None, alias="type"),
    limit: int = Query(default=100, ge=1, le=500),
) -> dict[str, Any]:
    rows = await crud.list_jobs(status=status, batch_id=batch_id, job_type=job_type, limit=limit)
    out = []
    for r in rows:
        pos = await crud.get_queue_position(r)
        out.append(_format_job(r, queue_position=pos))
    return {"count": len(out), "jobs": out}


@router.get("/jobs/{job_id}")
async def get_job_endpoint(job_id: str) -> dict[str, Any]:
    row = await crud.get_job(job_id)
    if not row:
        raise HTTPException(status_code=404, detail="Job not found")
    pos = await crud.get_queue_position(row)
    return {"job": _format_job(row, queue_position=pos)}


@router.post("/jobs/{job_id}/cancel")
async def cancel_job_endpoint(job_id: str) -> dict[str, Any]:
    row = await crud.get_job(job_id)
    if not row:
        raise HTTPException(status_code=404, detail="Job not found")
    updated = await crud.cancel_job(job_id)
    return {
        "ok": updated is not None and updated["status"] == "CANCELLED",
        "job": _format_job(updated or row),
    }

"""Muse-native Chat, Create Image, Upload, Assets, and Thread management routes."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Literal, Optional

from fastapi import APIRouter, File, HTTPException, Query, Request, UploadFile
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel, Field

from server.db import crud
from server.protocol.sse import sse_with_heartbeat
from server.services.asset_store import get_asset_store
from server.services.attachments import (
    AttachmentInput,
    InlineAttachment,
    combine_attachment_sources,
    decode_inline_attachment,
    enforce_attachment_limits,
    multipart_openapi_schema,
    parse_json_or_multipart,
    validate_and_stage_attachments,
    validate_image_payload,
)
from server.services.bridge_client import get_bridge_client
from server.services.muse_service import get_muse_service
from server.services.thread_manager import get_thread_manager

router = APIRouter(prefix="/api", tags=["muse"])


class ChatRequest(BaseModel):
    prompt: str
    thread_mode: Optional[Literal["ephemeral", "persistent"]] = Field(
        default=None,
        description="'ephemeral' = one-shot side chat auto-cleaned after completion; 'persistent' = durable thread.",
    )
    thread_id: Optional[str] = Field(default=None, description="Existing persistent thread_id to continue.")
    model: Optional[str] = Field(default=None, description="Defaults to 'muse-default' (Muse Spark).")
    create_image: bool = False
    aspect_ratio: Optional[str] = Field(default=None, description="Defaults to '16:9' when create_image=true.")
    image_quality: Optional[str] = Field(
        default=None,
        description="Defaults to 'original' (full-res fs.raw via lightbox). Pass 'thumbnail' for inline preview.",
    )
    attachment_asset_ids: Optional[list[str]] = None
    attachments: Optional[list[AttachmentInput]] = None
    images: Optional[list[AttachmentInput]] = None
    stream: bool = False


class GenerateImageRequest(BaseModel):
    prompt: str
    thread_mode: Optional[Literal["ephemeral", "persistent"]] = None
    thread_id: Optional[str] = None
    model: Optional[str] = None
    aspect_ratio: Optional[str] = Field(default=None, description="Defaults to '16:9'. Supports 16:9, 9:16, 1:1, 4:3, 3:4.")
    image_quality: Optional[str] = Field(
        default=None,
        description="Defaults to 'original' (full-res fs.raw). Pass 'thumbnail' for fast inline preview.",
    )
    attachment_asset_ids: Optional[list[str]] = None
    attachments: Optional[list[AttachmentInput]] = None
    images: Optional[list[AttachmentInput]] = None


class EditImageRequest(BaseModel):
    prompt: str
    thread_id: Optional[str] = None
    source_asset_id: Optional[str] = None
    attachment_asset_ids: Optional[list[str]] = None
    attachments: Optional[list[AttachmentInput]] = None
    images: Optional[list[AttachmentInput]] = None
    model: Optional[str] = None
    aspect_ratio: Optional[str] = None
    image_quality: Optional[str] = None


class UploadBase64Request(BaseModel):
    image_base64: str
    mime_type: str = "image/png"
    filename: str = "upload.png"


class DeleteAssetsBatchRequest(BaseModel):
    asset_ids: list[str]


async def _parse_request_and_stage_attachments(
    request: Request,
    model_cls: Any,
    *,
    require_edit_source: bool = False,
) -> tuple[Any, list[str]]:
    body, upload_files = await parse_json_or_multipart(request, model_cls)
    existing_ids, inline_items = combine_attachment_sources(
        attachment_asset_ids=getattr(body, "attachment_asset_ids", None),
        source_asset_id=getattr(body, "source_asset_id", None),
        attachments=getattr(body, "attachments", None),
        images=getattr(body, "images", None),
    )

    if require_edit_source and not getattr(body, "thread_id", None) and not existing_ids and not inline_items and not upload_files:
        raise HTTPException(
            status_code=400,
            detail="Provide thread_id, source_asset_id, attachment_asset_ids, inline attachments, or uploaded image files",
        )

    staged_ids = await validate_and_stage_attachments(
        existing_asset_ids=existing_ids,
        inline_items=inline_items,
        upload_files=upload_files,
    )
    return body, staged_ids


@router.post("/chat", openapi_extra=multipart_openapi_schema(ChatRequest))
async def chat(request: Request):
    body, staged_ids = await _parse_request_and_stage_attachments(request, ChatRequest)
    svc = get_muse_service()
    if body.stream:
        async def _sse():
            async for ev in svc.stream_turn(
                prompt=body.prompt,
                thread_mode=body.thread_mode,
                thread_id=body.thread_id,
                model=body.model,
                create_image=body.create_image,
                aspect_ratio=body.aspect_ratio,
                image_quality=body.image_quality,
                attachment_asset_ids=staged_ids or None,
            ):
                yield f"data: {json.dumps(ev, ensure_ascii=False)}\n\n"
        return StreamingResponse(sse_with_heartbeat(_sse()), media_type="text/event-stream")

    return await svc.run_turn(
        prompt=body.prompt,
        thread_mode=body.thread_mode,
        thread_id=body.thread_id,
        model=body.model,
        create_image=body.create_image,
        aspect_ratio=body.aspect_ratio,
        image_quality=body.image_quality,
        attachment_asset_ids=staged_ids or None,
    )


@router.post("/image/generate", openapi_extra=multipart_openapi_schema(GenerateImageRequest))
async def generate_image(request: Request):
    body, staged_ids = await _parse_request_and_stage_attachments(request, GenerateImageRequest)
    svc = get_muse_service()
    return await svc.run_turn(
        prompt=body.prompt,
        thread_mode=body.thread_mode,
        thread_id=body.thread_id,
        model=body.model,
        create_image=True,
        aspect_ratio=body.aspect_ratio,
        image_quality=body.image_quality,
        attachment_asset_ids=staged_ids or None,
    )


@router.post("/image/edit", openapi_extra=multipart_openapi_schema(EditImageRequest))
async def edit_image(request: Request):
    body, staged_ids = await _parse_request_and_stage_attachments(
        request,
        EditImageRequest,
        require_edit_source=True,
    )
    svc = get_muse_service()
    return await svc.run_turn(
        prompt=body.prompt,
        thread_mode="persistent",
        thread_id=body.thread_id,
        model=body.model,
        create_image=True,
        aspect_ratio=body.aspect_ratio,
        image_quality=body.image_quality,
        attachment_asset_ids=staged_ids or None,
    )


@router.post("/upload")
async def upload_file(file: UploadFile = File(...)) -> dict[str, Any]:
    raw = await file.read()
    mime = validate_image_payload(raw, mime_type=file.content_type, filename=file.filename)
    enforce_attachment_limits(1, len(raw))
    store = get_asset_store()
    return await store.save_bytes(
        raw,
        kind="input_file",
        mime_type=mime,
        filename=file.filename or "upload.png",
    )


@router.post("/upload-base64")
async def upload_base64(body: UploadBase64Request) -> dict[str, Any]:
    raw, mime, fname = decode_inline_attachment(
        InlineAttachment(
            image_base64=body.image_base64,
            mime_type=body.mime_type,
            filename=body.filename,
        )
    )
    enforce_attachment_limits(1, len(raw))
    store = get_asset_store()
    return await store.save_bytes(
        raw,
        kind="input_file",
        mime_type=mime,
        filename=fname or "upload.png",
    )


@router.get("/assets")
async def list_assets(limit: int = 100) -> dict[str, Any]:
    rows = await crud.list_assets(limit=limit)
    for r in rows:
        r["local_url"] = f"/api/assets/{r['id']}"
        r["delete_url"] = f"/api/assets/{r['id']}"
    return {"assets": rows}


@router.get("/assets/{asset_id}")
async def get_asset(asset_id: str):
    row = await crud.get_asset(asset_id)
    if not row or not row.get("local_path"):
        raise HTTPException(status_code=404, detail="Asset not found")
    path = Path(row["local_path"])
    if not path.exists():
        raise HTTPException(status_code=404, detail="Asset file missing on disk")
    return FileResponse(path, media_type=row.get("mime_type") or "application/octet-stream")


@router.delete("/assets/{asset_id}")
async def delete_asset(asset_id: str) -> dict[str, Any]:
    res = await get_asset_store().delete_asset(asset_id)
    if not res:
        raise HTTPException(status_code=404, detail="Asset not found")
    return res


@router.post("/assets/delete-batch")
async def delete_assets_batch(body: DeleteAssetsBatchRequest) -> dict[str, Any]:
    store = get_asset_store()
    deleted: list[str] = []
    not_found: list[str] = []
    for aid in body.asset_ids:
        res = await store.delete_asset(aid)
        if res:
            deleted.append(aid)
        else:
            not_found.append(aid)
    return {"ok": True, "deleted": deleted, "not_found": not_found}


@router.get("/threads")
async def list_threads(status: str = "ACTIVE", limit: int = 50) -> dict[str, Any]:
    return {"threads": await crud.list_threads(status=status, limit=limit)}


@router.get("/threads/{thread_id}")
async def get_thread(thread_id: str) -> dict[str, Any]:
    thread = await crud.get_thread(thread_id)
    if not thread:
        raise HTTPException(status_code=404, detail="Thread not found")
    messages = await crud.list_messages(thread_id)
    return {"thread": thread, "messages": messages}


@router.delete("/threads/{thread_id}")
async def delete_thread(
    thread_id: str,
    delete_remote: bool = Query(default=True),
) -> dict[str, Any]:
    return await get_thread_manager().delete_thread(
        get_bridge_client(),
        thread_id,
        delete_remote=delete_remote,
    )

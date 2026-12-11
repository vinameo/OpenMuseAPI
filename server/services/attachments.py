"""Unified image attachment parsing, validation (max 5 files, max 10 MB total), and staging."""
from __future__ import annotations

import base64
import binascii
import json
import mimetypes
from pathlib import Path
from typing import Any, Optional, Sequence, TypeVar, Union

from fastapi import HTTPException, Request
from pydantic import BaseModel, ValidationError
from starlette.datastructures import UploadFile as StarletteUploadFile

from server.config import MAX_ATTACHMENT_FILES, MAX_ATTACHMENT_TOTAL_BYTES
from server.db import crud
from server.services.asset_store import get_asset_store


class InlineAttachment(BaseModel):
    """Inline base64 or data-URI image payload accepted by JSON image endpoints."""

    image_base64: Optional[str] = None
    base64: Optional[str] = None
    data_url: Optional[str] = None
    mime_type: Optional[str] = None
    filename: Optional[str] = None


AttachmentInput = Union[InlineAttachment, dict[str, Any], str]
_ModelT = TypeVar("_ModelT", bound=BaseModel)


def _sniff_image_mime(raw: bytes) -> Optional[str]:
    if len(raw) >= 8 and raw[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if len(raw) >= 3 and raw[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if len(raw) >= 6 and raw[:6] in (b"GIF87a", b"GIF89a"):
        return "image/gif"
    if len(raw) >= 12 and raw[:4] == b"RIFF" and raw[8:12] == b"WEBP":
        return "image/webp"
    if len(raw) >= 2 and raw[:2] == b"BM":
        return "image/bmp"
    return None


def validate_image_payload(
    raw: bytes,
    *,
    mime_type: Optional[str] = None,
    filename: Optional[str] = None,
) -> str:
    """Ensure attachment bytes are non-empty and represent a supported image."""
    if not raw:
        raise HTTPException(status_code=400, detail="Empty attachment file")

    clean_mime = (mime_type or "").split(";")[0].strip().lower()
    sniffed = _sniff_image_mime(raw)
    if clean_mime.startswith("image/"):
        if clean_mime == "image/*" and sniffed:
            return sniffed
        return clean_mime

    if clean_mime in ("", "application/octet-stream"):
        if sniffed:
            return sniffed
        if filename:
            guessed, _ = mimetypes.guess_type(filename)
            if guessed and guessed.startswith("image/"):
                return guessed

    raise HTTPException(
        status_code=400,
        detail=f"Unsupported attachment media type '{clean_mime or 'unknown'}': only image files are allowed",
    )


def decode_inline_attachment(item: AttachmentInput) -> tuple[bytes, str, Optional[str]]:
    filename: Optional[str] = None
    mime_type: Optional[str] = None

    if isinstance(item, str):
        raw_str = item.strip()
    elif isinstance(item, InlineAttachment):
        raw_str = (item.data_url or item.image_base64 or item.base64 or "").strip()
        mime_type = item.mime_type
        filename = item.filename
    elif isinstance(item, dict):
        raw_str = str(
            item.get("data_url") or item.get("image_base64") or item.get("base64") or ""
        ).strip()
        mime_type = item.get("mime_type") or item.get("mimeType")
        filename = item.get("filename")
    else:
        raise HTTPException(status_code=400, detail="Invalid inline attachment format")

    if not raw_str:
        raise HTTPException(status_code=400, detail="Inline attachment is missing base64 data")

    if raw_str.startswith("data:") and ";base64," in raw_str:
        header, b64_part = raw_str.split(";base64,", 1)
        if not mime_type:
            mime_type = header.removeprefix("data:") or None
    else:
        b64_part = raw_str

    b64_clean = "".join(b64_part.split())
    try:
        raw_bytes = base64.b64decode(b64_clean, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise HTTPException(status_code=400, detail=f"Invalid base64 image attachment: {exc}") from exc

    resolved_mime = validate_image_payload(raw_bytes, mime_type=mime_type, filename=filename)
    return raw_bytes, resolved_mime, filename


def enforce_attachment_limits(file_count: int, total_bytes: int) -> None:
    """Enforce max 5 files and max 10 MB total per request."""
    if file_count > MAX_ATTACHMENT_FILES:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Too many image attachments ({file_count}): "
                f"maximum {MAX_ATTACHMENT_FILES} files allowed per request"
            ),
        )
    if total_bytes > MAX_ATTACHMENT_TOTAL_BYTES:
        max_mb = MAX_ATTACHMENT_TOTAL_BYTES // (1024 * 1024)
        raise HTTPException(
            status_code=413,
            detail=(
                f"Total attachment size ({total_bytes} bytes) exceeds "
                f"maximum {MAX_ATTACHMENT_TOTAL_BYTES} bytes ({max_mb} MB) per request"
            ),
        )


async def validate_and_stage_attachments(
    *,
    existing_asset_ids: Sequence[str] = (),
    inline_items: Sequence[AttachmentInput] = (),
    upload_files: Sequence[Any] = (),
) -> list[str]:
    """Validate count (<=5), total size (<=10MB), and image MIME, then stage new files."""
    clean_ids = [aid for aid in existing_asset_ids if aid]
    total_count = len(clean_ids) + len(inline_items) + len(upload_files)
    enforce_attachment_limits(total_count, 0)

    total_bytes = 0
    for aid in clean_ids:
        row = await crud.get_asset(aid)
        if not row or not row.get("local_path"):
            raise HTTPException(status_code=404, detail=f"Attachment asset {aid} not found")
        path = Path(row["local_path"])
        if not path.exists():
            raise HTTPException(status_code=404, detail=f"Attachment file missing for {aid}")
        mime = str(row.get("mime_type") or "").split(";")[0].strip().lower()
        if mime and not mime.startswith("image/"):
            raise HTTPException(
                status_code=400,
                detail=f"Asset {aid} has unsupported media type '{mime}'; only images allowed",
            )
        total_bytes += path.stat().st_size
        enforce_attachment_limits(total_count, total_bytes)

    pending_to_save: list[tuple[bytes, str, Optional[str]]] = []

    for f in upload_files:
        raw = await f.read()
        mime = validate_image_payload(
            raw,
            mime_type=getattr(f, "content_type", None),
            filename=getattr(f, "filename", None),
        )
        total_bytes += len(raw)
        enforce_attachment_limits(total_count, total_bytes)
        pending_to_save.append((raw, mime, getattr(f, "filename", None)))

    for item in inline_items:
        raw, mime, fname = decode_inline_attachment(item)
        total_bytes += len(raw)
        enforce_attachment_limits(total_count, total_bytes)
        pending_to_save.append((raw, mime, fname))

    if not pending_to_save:
        return list(clean_ids)

    store = get_asset_store()
    staged_ids = list(clean_ids)
    for raw, mime, fname in pending_to_save:
        saved = await store.save_bytes(
            raw,
            kind="input_file",
            mime_type=mime,
            filename=fname,
        )
        staged_ids.append(saved["id"])
    return staged_ids


def extract_multipart_files(form: Any) -> list[Any]:
    """Collect all uploaded file items regardless of form field name."""
    files: list[Any] = []
    for _, val in form.multi_items():
        if isinstance(val, StarletteUploadFile) or (hasattr(val, "read") and hasattr(val, "filename")):
            files.append(val)
    return files


def multipart_openapi_schema(model_cls: type[BaseModel]) -> dict[str, Any]:
    """Expose both application/json and multipart/form-data request bodies in OpenAPI."""
    json_schema = model_cls.model_json_schema()
    multipart_props: dict[str, Any] = {
        name: prop for name, prop in (json_schema.get("properties") or {}).items()
    }
    multipart_props["files"] = {
        "type": "array",
        "items": {"type": "string", "format": "binary"},
        "maxItems": MAX_ATTACHMENT_FILES,
        "description": (
            f"Attached image files (max {MAX_ATTACHMENT_FILES} files, "
            f"max {MAX_ATTACHMENT_TOTAL_BYTES // (1024 * 1024)} MB total)."
        ),
    }
    return {
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {"schema": json_schema},
                "multipart/form-data": {
                    "schema": {
                        "type": "object",
                        "properties": multipart_props,
                        "required": json_schema.get("required") or ["prompt"],
                    }
                },
            },
        }
    }


def _parse_form_list(key: str, raw: str) -> list[Any]:
    text = raw.strip()
    if not text:
        return []
    if text.startswith("["):
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                return parsed
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"Invalid JSON list in form field '{key}': {exc}") from exc
    if text.startswith("{"):
        try:
            parsed = json.loads(text)
            if isinstance(parsed, dict):
                return [parsed]
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"Invalid JSON object in form field '{key}': {exc}") from exc
    if key == "attachment_asset_ids":
        return [part.strip() for part in text.split(",") if part.strip()]
    return [text]


async def parse_json_or_multipart(request: Request, model_cls: type[_ModelT]) -> tuple[_ModelT, list[Any]]:
    """Parse JSON or multipart/form-data request into a validated Pydantic model and uploaded files."""
    content_type = (request.headers.get("content-type") or "").lower()
    upload_files: list[Any] = []

    if "multipart/form-data" in content_type or "application/x-www-form-urlencoded" in content_type:
        try:
            form = await request.form(max_files=100, max_fields=1000, max_part_size=MAX_ATTACHMENT_TOTAL_BYTES * 2)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"Invalid multipart/form-data payload: {exc}") from exc

        payload: dict[str, Any] = {}
        for meta_key in ("payload", "json", "metadata"):
            meta_val = form.get(meta_key)
            if isinstance(meta_val, str) and meta_val.strip():
                try:
                    parsed = json.loads(meta_val)
                    if isinstance(parsed, dict):
                        payload.update(parsed)
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail=f"Invalid JSON in form field '{meta_key}': {exc}") from exc

        for key, val in form.multi_items():
            if not isinstance(val, str) or key in {"payload", "json", "metadata"}:
                continue
            if key in {"attachment_asset_ids", "attachments", "images"}:
                items = _parse_form_list(key, val)
                existing = payload.get(key)
                if not isinstance(existing, list):
                    existing = []
                existing.extend(items)
                payload[key] = existing
            elif val != "" or key == "prompt":
                payload[key] = val

        upload_files = extract_multipart_files(form)
    else:
        try:
            payload = await request.json()
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"Invalid JSON body: {exc}") from exc
        if not isinstance(payload, dict):
            raise HTTPException(status_code=422, detail="Request body must be a JSON object")

    try:
        body = model_cls.model_validate(payload)
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=exc.errors()) from exc
    return body, upload_files


def combine_attachment_sources(
    *,
    attachment_asset_ids: Optional[Sequence[str]] = None,
    source_asset_id: Optional[str] = None,
    attachments: Optional[Sequence[AttachmentInput]] = None,
    images: Optional[Sequence[AttachmentInput]] = None,
) -> tuple[list[str], list[AttachmentInput]]:
    """Merge existing asset IDs, source_asset_id, and inline attachment lists cleanly."""
    existing_ids = list(attachment_asset_ids or [])
    if source_asset_id and source_asset_id not in existing_ids:
        existing_ids = [source_asset_id, *existing_ids]
    inline_items = [*(attachments or []), *(images or [])]
    return existing_ids, inline_items

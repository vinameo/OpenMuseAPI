"""OpenAI-compatible `/v1/models` and `/v1/chat/completions` endpoints for Muse Kit."""
from __future__ import annotations

import base64
import json
import time
import uuid
from pathlib import Path
from typing import Any, Literal, Optional, Sequence, Union

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from server.config import API_HOST, API_PORT, MODELS_CONFIG
from server.protocol import muse_codec as mc
from server.protocol.sse import sse_with_heartbeat
from server.services.attachments import AttachmentInput, validate_and_stage_attachments
from server.services.muse_service import get_muse_service

router = APIRouter(prefix="/v1", tags=["openai"])


class OpenAIMessage(BaseModel):
    role: str
    content: Union[str, list[dict[str, Any]]]


class ChatCompletionRequest(BaseModel):
    model: Optional[str] = Field(default=None, description="Defaults to 'muse-default'.")
    messages: list[OpenAIMessage]
    stream: bool = False
    thread_mode: Optional[Literal["ephemeral", "persistent"]] = None
    thread_id: Optional[str] = None
    create_image: bool = False
    aspect_ratio: Optional[str] = Field(default=None, description="Defaults to '16:9'.")
    image_quality: Optional[str] = Field(default=None, description="Defaults to 'original'.")
    return_image_base64: bool = False
    attachment_asset_ids: Optional[list[str]] = None
    attachments: Optional[list[AttachmentInput]] = None
    images: Optional[list[AttachmentInput]] = None
    extra_body: Optional[dict[str, Any]] = None


async def _extract_prompt_and_attachments(
    messages: list[OpenAIMessage],
    *,
    extra_asset_ids: Sequence[str] = (),
    extra_inline_items: Sequence[Any] = (),
) -> tuple[str, list[str]]:
    inline_items: list[Any] = []
    parts: list[str] = []

    for idx, msg in enumerate(messages):
        is_last = idx == len(messages) - 1
        text_chunks: list[str] = []
        if isinstance(msg.content, str):
            text_chunks.append(msg.content)
        else:
            for item in msg.content:
                itype = item.get("type")
                if itype == "text" and isinstance(item.get("text"), str):
                    text_chunks.append(item["text"])
                elif itype == "image_url" and is_last:
                    url = ((item.get("image_url") or {}).get("url") or "").strip()
                    if url:
                        inline_items.append(url)

        joined = "\n".join(t for t in text_chunks if t)
        if not joined:
            continue
        if len(messages) == 1 and msg.role == "user":
            parts.append(joined)
        elif msg.role == "system":
            parts.append(f"[System]\n{joined}")
        elif is_last and msg.role == "user":
            parts.append(joined)
        else:
            parts.append(f"[{msg.role}]\n{joined}")

    prompt = "\n\n".join(parts).strip()
    if not prompt:
        raise HTTPException(status_code=400, detail="No text prompt found in messages")

    attachment_ids = await validate_and_stage_attachments(
        existing_asset_ids=extra_asset_ids,
        inline_items=[*inline_items, *extra_inline_items],
    )
    return prompt, attachment_ids


def _format_assets_markdown(assets: list[dict[str, Any]], *, return_base64: bool, base_url: str) -> str:
    if not assets:
        return ""
    lines: list[str] = []
    for asset in assets:
        if return_base64 and asset.get("local_path") and Path(asset["local_path"]).exists():
            raw = Path(asset["local_path"]).read_bytes()
            b64 = base64.b64encode(raw).decode("ascii")
            mime = asset.get("mime_type") or "image/webp"
            lines.append(f"![generated image](data:{mime};base64,{b64})")
        else:
            lines.append(f"![generated image]({base_url}{asset['local_url']})")
    return "\n\n" + "\n".join(lines)


@router.get("/models")
async def list_models() -> dict[str, Any]:
    now = int(time.time())
    data = [
        {"id": key, "object": "model", "created": now, "owned_by": "muse-kit"}
        for key in MODELS_CONFIG.get("models", {})
    ]
    return {"object": "list", "data": data}


@router.post("/chat/completions")
async def chat_completions(
    body: ChatCompletionRequest,
    request: Request,
    x_muse_thread_id: Optional[str] = Header(default=None),
):
    extra = body.extra_body or {}
    thread_id = body.thread_id or extra.get("thread_id") or x_muse_thread_id
    thread_mode = body.thread_mode or extra.get("thread_mode")
    create_image = bool(body.create_image or extra.get("create_image", False))
    aspect_ratio = body.aspect_ratio or extra.get("aspect_ratio")
    image_quality = body.image_quality or extra.get("image_quality")
    return_b64 = bool(body.return_image_base64 or extra.get("return_image_base64", False))

    extra_ids = [*(body.attachment_asset_ids or ()), *(extra.get("attachment_asset_ids") or ())]
    extra_inline = [
        *(body.attachments or ()),
        *(body.images or ()),
        *(extra.get("attachments") or ()),
        *(extra.get("images") or ()),
    ]
    prompt, attachment_ids = await _extract_prompt_and_attachments(
        body.messages,
        extra_asset_ids=extra_ids,
        extra_inline_items=extra_inline,
    )
    model_name = mc.resolve_model(body.model)["key"]
    base_url = f"http://{API_HOST}:{API_PORT}"
    svc = get_muse_service()
    comp_id = f"chatcmpl-{uuid.uuid4().hex[:24]}"
    created = int(time.time())

    if body.stream:
        async def _sse():
            async for ev in svc.stream_turn(
                prompt=prompt,
                thread_mode=thread_mode,
                thread_id=thread_id,
                model=model_name,
                create_image=create_image,
                aspect_ratio=aspect_ratio,
                image_quality=image_quality,
                attachment_asset_ids=attachment_ids,
            ):
                if ev.get("event") == "error":
                    err_obj = {
                        "message": ev["error"],
                        "code": ev.get("error_code") or "bridge_error",
                        "stop_recommended": bool(ev.get("stop_recommended")),
                    }
                    yield f"data: {json.dumps({'error': err_obj}, ensure_ascii=False)}\n\n"
                    yield "data: [DONE]\n\n"
                    return
                if ev.get("event") == "delta":
                    chunk_obj = {
                        "id": comp_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": model_name,
                        "choices": [{"index": 0, "delta": {"content": ev["delta"]}, "finish_reason": None}],
                    }
                    yield f"data: {json.dumps(chunk_obj, ensure_ascii=False)}\n\n"
                elif ev.get("event") == "done":
                    img_md = _format_assets_markdown(ev.get("assets") or [], return_base64=return_b64, base_url=base_url)
                    if img_md:
                        chunk_obj = {
                            "id": comp_id,
                            "object": "chat.completion.chunk",
                            "created": created,
                            "model": model_name,
                            "choices": [{"index": 0, "delta": {"content": img_md}, "finish_reason": None}],
                        }
                        yield f"data: {json.dumps(chunk_obj, ensure_ascii=False)}\n\n"
                    end_obj = {
                        "id": comp_id,
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": model_name,
                        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                        "muse_kit": {
                            "thread_id": ev["thread_id"],
                            "thread_mode": ev["thread_mode"],
                            "remote_deleted": ev["remote_deleted"],
                        },
                    }
                    yield f"data: {json.dumps(end_obj, ensure_ascii=False)}\n\n"
                    yield "data: [DONE]\n\n"

        return StreamingResponse(sse_with_heartbeat(_sse()), media_type="text/event-stream")

    result = await svc.run_turn(
        prompt=prompt,
        thread_mode=thread_mode,
        thread_id=thread_id,
        model=model_name,
        create_image=create_image,
        aspect_ratio=aspect_ratio,
        image_quality=image_quality,
        attachment_asset_ids=attachment_ids,
    )
    content = (result.get("text") or "") + _format_assets_markdown(
        result.get("assets") or [],
        return_base64=return_b64,
        base_url=base_url,
    )
    return {
        "id": comp_id,
        "object": "chat.completion",
        "created": created,
        "model": model_name,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop",
            }
        ],
        "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
        "muse_kit": {
            "thread_id": result["thread_id"],
            "thread_mode": result["thread_mode"],
            "remote_deleted": result["remote_deleted"],
            "aspect_ratio": result.get("aspect_ratio"),
            "assets": result.get("assets", []),
        },
    }

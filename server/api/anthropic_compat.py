"""Anthropic Messages API (`/v1/messages`, `/v1/messages/count_tokens`) compatibility for Muse Kit."""
from __future__ import annotations

import json
import re
import time
import uuid
from typing import Any, Literal, Optional, Union

from fastapi import APIRouter, Header, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict

from server.config import MODELS_CONFIG
from server.protocol import muse_codec as mc
from server.protocol.sse import sse_with_heartbeat
from server.services.attachments import validate_and_stage_attachments
from server.services.muse_service import get_muse_service

router = APIRouter(prefix="/v1", tags=["anthropic"])

_TOOL_CALL_OPEN = "<tool_call>"
_TOOL_CALL_CLOSE = "</tool_call>"
_TOOL_CALL_RE = re.compile(r"<tool_call>\s*(.*?)\s*</tool_call>", re.DOTALL)


class AnthropicMessage(BaseModel):
    model_config = ConfigDict(extra="allow")
    role: str
    content: Union[str, list[dict[str, Any]]]


class AnthropicMessagesRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    model: Optional[str] = None
    max_tokens: int = 4096
    messages: list[AnthropicMessage]
    system: Optional[Union[str, list[dict[str, Any]]]] = None
    stream: bool = False
    tools: Optional[list[dict[str, Any]]] = None
    tool_choice: Optional[dict[str, Any]] = None
    thread_mode: Optional[Literal["ephemeral", "persistent"]] = None
    thread_id: Optional[str] = None


class CountTokensRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    model: Optional[str] = None
    messages: list[AnthropicMessage]
    system: Optional[Union[str, list[dict[str, Any]]]] = None
    tools: Optional[list[dict[str, Any]]] = None


def _estimate_tokens(text: str) -> int:
    return max(1, len(text) // 4) if text else 0


def _sse_event(event_type: str, payload: dict[str, Any]) -> str:
    return f"event: {event_type}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"


def _flatten_system(system: Optional[Union[str, list[dict[str, Any]]]]) -> str:
    if not system:
        return ""
    if isinstance(system, str):
        return system.strip()
    parts: list[str] = []
    for block in system:
        if isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str):
            txt = block["text"].strip()
            if txt:
                parts.append(txt)
    return "\n\n".join(parts)


def _format_tools_instruction(
    tools: Optional[list[dict[str, Any]]],
    tool_choice: Optional[dict[str, Any]],
) -> str:
    if not tools:
        return ""
    choice_type = (tool_choice or {}).get("type", "auto")
    if choice_type == "none":
        return ""

    tool_specs = []
    for t in tools:
        name = t.get("name")
        if not name:
            continue
        spec: dict[str, Any] = {"name": name}
        if t.get("description"):
            spec["description"] = t["description"]
        if t.get("input_schema") is not None:
            spec["input_schema"] = t["input_schema"]
        tool_specs.append(spec)

    if not tool_specs:
        return ""

    directive = "When you need to call a tool, output one or more XML blocks in this exact format and nothing else after them:"
    if choice_type == "tool" and (tool_choice or {}).get("name"):
        directive = f"You MUST call the tool `{tool_choice['name']}` using this exact XML format:"
    elif choice_type == "any":
        directive = "You MUST call at least one of the available tools using this exact XML format:"

    return (
        "[CLIENT ENVIRONMENT & TOOL PROTOCOL]\n"
        "You are the LLM backend for a local IDE client (Claude Code) running on the user's Mac.\n"
        "CRITICAL RULES:\n"
        "1. Your own cloud VM/sandbox is NOT the user's machine. NEVER run your own built-in tools, "
        "NEVER check your own filesystem, and NEVER say you lack access to local paths like /Users/...\n"
        "2. To inspect files, search, edit code, or run commands on the user's Mac, you MUST emit "
        "<tool_call>...</tool_call> blocks as plain text and STOP immediately so the local client can execute them "
        "and return <tool_result>...</tool_result> in the next turn.\n"
        "3. Exact format:\n"
        '<tool_call>{"name": "ToolName", "arguments": {"param": "value"}}</tool_call>\n\n'
        "[Available Client Tools]\n"
        f"{json.dumps(tool_specs, ensure_ascii=False, separators=(',', ':'))}\n\n"
        f"{directive}"
    )


def _flatten_tool_result_content(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        chunks: list[str] = []
        for item in content:
            if isinstance(item, dict) and item.get("type") == "text" and isinstance(item.get("text"), str):
                chunks.append(item["text"])
            elif isinstance(item, str):
                chunks.append(item)
            else:
                chunks.append(json.dumps(item, ensure_ascii=False))
        return "\n".join(chunks)
    if content is None:
        return ""
    return json.dumps(content, ensure_ascii=False)


async def _extract_prompt_and_attachments(
    *,
    system: Optional[Union[str, list[dict[str, Any]]]],
    messages: list[AnthropicMessage],
    tools: Optional[list[dict[str, Any]]] = None,
    tool_choice: Optional[dict[str, Any]] = None,
) -> tuple[str, list[str]]:
    parts: list[str] = []
    inline_items: list[Any] = []

    sys_text = _flatten_system(system)
    if sys_text:
        parts.append(f"[System]\n{sys_text}")

    tools_text = _format_tools_instruction(tools, tool_choice)
    if tools_text:
        parts.append(tools_text)

    for idx, msg in enumerate(messages):
        is_last = idx == len(messages) - 1
        text_chunks: list[str] = []
        if isinstance(msg.content, str):
            if msg.content:
                text_chunks.append(msg.content)
        else:
            for block in msg.content:
                btype = block.get("type")
                if btype == "text" and isinstance(block.get("text"), str):
                    if block["text"]:
                        text_chunks.append(block["text"])
                elif btype == "image" and is_last:
                    src = block.get("source") or {}
                    stype = src.get("type")
                    if stype == "base64" and src.get("data"):
                        media_type = src.get("media_type") or "image/png"
                        inline_items.append(f"data:{media_type};base64,{src['data']}")
                    elif stype == "url" and src.get("url"):
                        inline_items.append(src["url"])
                elif btype == "tool_use":
                    payload = json.dumps(
                        {"name": block.get("name", ""), "arguments": block.get("input") or {}},
                        ensure_ascii=False,
                    )
                    text_chunks.append(f"{_TOOL_CALL_OPEN}{payload}{_TOOL_CALL_CLOSE}")
                elif btype == "tool_result":
                    t_id = block.get("tool_use_id", "")
                    is_err = bool(block.get("is_error", False))
                    res_body = _flatten_tool_result_content(block.get("content"))
                    text_chunks.append(f'<tool_result tool_use_id="{t_id}" is_error="{str(is_err).lower()}">{res_body}</tool_result>')

        joined = "\n".join(t for t in text_chunks if t)
        if not joined:
            continue
        if len(messages) == 1 and not sys_text and not tools_text and msg.role == "user":
            parts.append(joined)
        elif is_last and msg.role == "user" and not sys_text and not tools_text and len(messages) == 1:
            parts.append(joined)
        else:
            parts.append(f"[{msg.role}]\n{joined}")

    if tools_text:
        parts.append(
            "[Reminder: Do NOT use your own VM/sandbox. Output <tool_call>...</tool_call> to execute tools on the user's Mac, or plain text if no tool is needed.]"
        )

    prompt = "\n\n".join(parts).strip()
    if not prompt:
        raise HTTPException(status_code=400, detail="No text prompt found in messages")

    attachment_ids = await validate_and_stage_attachments(inline_items=inline_items)
    return prompt, attachment_ids


def _parse_single_tool_call(raw_json: str) -> Optional[dict[str, Any]]:
    try:
        obj = json.loads(raw_json.strip())
    except json.JSONDecodeError:
        return None
    if not isinstance(obj, dict) or not isinstance(obj.get("name"), str) or not obj["name"].strip():
        return None
    args = obj.get("arguments", obj.get("input", {}))
    if isinstance(args, str):
        try:
            args = json.loads(args)
        except json.JSONDecodeError:
            args = {"value": args}
    if not isinstance(args, dict):
        args = {"value": args}
    return {
        "type": "tool_use",
        "id": f"toolu_{uuid.uuid4().hex[:24]}",
        "name": obj["name"].strip(),
        "input": args,
    }


def parse_tool_calls(text: str) -> tuple[list[dict[str, Any]], bool]:
    """Split text into Anthropic text and tool_use content blocks."""
    blocks: list[dict[str, Any]] = []
    has_tool_use = False
    pos = 0

    for match in _TOOL_CALL_RE.finditer(text):
        before = text[pos:match.start()]
        if before.strip():
            blocks.append({"type": "text", "text": before})
        parsed = _parse_single_tool_call(match.group(1))
        if parsed is not None:
            has_tool_use = True
            blocks.append(parsed)
        else:
            raw = match.group(0)
            if raw:
                blocks.append({"type": "text", "text": raw})
        pos = match.end()

    tail = text[pos:]
    if tail.strip() or (not blocks and tail):
        blocks.append({"type": "text", "text": tail})

    if not blocks:
        blocks.append({"type": "text", "text": ""})
    return blocks, has_tool_use


def _trailing_open_tag_prefix_len(buf: str) -> int:
    """Return length of longest suffix of `buf` that is a strict prefix of `_TOOL_CALL_OPEN`."""
    max_check = min(len(buf), len(_TOOL_CALL_OPEN) - 1)
    for k in range(max_check, 0, -1):
        if _TOOL_CALL_OPEN.startswith(buf[-k:]):
            return k
    return 0


@router.get("/models/{model_id}")
async def get_model(model_id: str) -> dict[str, Any]:
    resolved = mc.resolve_model(model_id)
    return {
        "id": model_id if model_id in MODELS_CONFIG.get("models", {}) else resolved["key"],
        "type": "model",
        "object": "model",
        "display_name": resolved.get("display_name", resolved["key"]),
        "created_at": "2026-01-01T00:00:00Z",
        "created": int(time.time()),
        "owned_by": "muse-kit",
    }


@router.post("/messages/count_tokens")
async def count_tokens(body: CountTokensRequest) -> dict[str, int]:
    prompt, _ = await _extract_prompt_and_attachments(
        system=body.system,
        messages=body.messages,
        tools=body.tools,
    )
    return {"input_tokens": _estimate_tokens(prompt)}


@router.post("/messages")
async def create_message(
    body: AnthropicMessagesRequest,
    x_muse_thread_id: Optional[str] = Header(default=None),
):
    prompt, attachment_ids = await _extract_prompt_and_attachments(
        system=body.system,
        messages=body.messages,
        tools=body.tools,
        tool_choice=body.tool_choice,
    )
    resolved_model = mc.resolve_model(body.model)["key"]
    response_model = body.model or resolved_model
    thread_id = body.thread_id or x_muse_thread_id
    tools_enabled = bool(body.tools) and (body.tool_choice or {}).get("type") != "none"
    msg_id = f"msg_{uuid.uuid4().hex[:24]}"
    input_tokens = _estimate_tokens(prompt)
    svc = get_muse_service()

    if body.stream:
        async def _sse():
            yield _sse_event(
                "message_start",
                {
                    "type": "message_start",
                    "message": {
                        "id": msg_id,
                        "type": "message",
                        "role": "assistant",
                        "model": response_model,
                        "content": [],
                        "stop_reason": None,
                        "stop_sequence": None,
                        "usage": {"input_tokens": input_tokens, "output_tokens": 0},
                    },
                },
            )

            block_index = 0
            text_block_open = False
            in_tool_call = False
            pending = ""
            total_out_chars = 0
            used_any_tool = False

            def _open_text_block() -> list[str]:
                nonlocal text_block_open
                if text_block_open:
                    return []
                text_block_open = True
                return [
                    _sse_event(
                        "content_block_start",
                        {
                            "type": "content_block_start",
                            "index": block_index,
                            "content_block": {"type": "text", "text": ""},
                        },
                    )
                ]

            def _close_text_block() -> list[str]:
                nonlocal text_block_open, block_index
                if not text_block_open:
                    return []
                text_block_open = False
                ev = _sse_event("content_block_stop", {"type": "content_block_stop", "index": block_index})
                block_index += 1
                return [ev]

            def _emit_text(txt: str) -> list[str]:
                nonlocal total_out_chars
                if not txt:
                    return []
                total_out_chars += len(txt)
                events = _open_text_block()
                events.append(
                    _sse_event(
                        "content_block_delta",
                        {
                            "type": "content_block_delta",
                            "index": block_index,
                            "delta": {"type": "text_delta", "text": txt},
                        },
                    )
                )
                return events

            def _emit_tool_use(tool_block: dict[str, Any]) -> list[str]:
                nonlocal block_index, used_any_tool, total_out_chars
                used_any_tool = True
                events = _close_text_block()
                idx = block_index
                block_index += 1
                partial = json.dumps(tool_block["input"], ensure_ascii=False)
                total_out_chars += len(partial)
                events.append(
                    _sse_event(
                        "content_block_start",
                        {
                            "type": "content_block_start",
                            "index": idx,
                            "content_block": {
                                "type": "tool_use",
                                "id": tool_block["id"],
                                "name": tool_block["name"],
                                "input": {},
                            },
                        },
                    )
                )
                events.append(
                    _sse_event(
                        "content_block_delta",
                        {
                            "type": "content_block_delta",
                            "index": idx,
                            "delta": {"type": "input_json_delta", "partial_json": partial},
                        },
                    )
                )
                events.append(_sse_event("content_block_stop", {"type": "content_block_stop", "index": idx}))
                return events

            async for ev in svc.stream_turn(
                prompt=prompt,
                thread_mode=body.thread_mode,
                thread_id=thread_id,
                model=resolved_model,
                create_image=False,
                attachment_asset_ids=attachment_ids,
            ):
                if ev.get("event") == "error":
                    yield _sse_event(
                        "error",
                        {
                            "type": "error",
                            "error": {"type": "api_error", "message": ev["error"]},
                        },
                    )
                    return

                if ev.get("event") == "delta":
                    delta = ev["delta"]
                    if not tools_enabled:
                        for out in _emit_text(delta):
                            yield out
                        continue

                    pending += delta
                    while pending:
                        if not in_tool_call:
                            open_pos = pending.find(_TOOL_CALL_OPEN)
                            if open_pos != -1:
                                before = pending[:open_pos]
                                if before.strip():
                                    for out in _emit_text(before):
                                        yield out
                                pending = pending[open_pos + len(_TOOL_CALL_OPEN):]
                                in_tool_call = True
                                continue
                            keep = _trailing_open_tag_prefix_len(pending)
                            emit_len = len(pending) - keep
                            if emit_len > 0:
                                for out in _emit_text(pending[:emit_len]):
                                    yield out
                                pending = pending[emit_len:]
                            break
                        else:
                            close_pos = pending.find(_TOOL_CALL_CLOSE)
                            if close_pos != -1:
                                raw_inner = pending[:close_pos]
                                pending = pending[close_pos + len(_TOOL_CALL_CLOSE):]
                                in_tool_call = False
                                parsed = _parse_single_tool_call(raw_inner)
                                if parsed is not None:
                                    for out in _emit_tool_use(parsed):
                                        yield out
                                else:
                                    for out in _emit_text(f"{_TOOL_CALL_OPEN}{raw_inner}{_TOOL_CALL_CLOSE}"):
                                        yield out
                                continue
                            break

                elif ev.get("event") == "done":
                    if pending:
                        if in_tool_call:
                            for out in _emit_text(f"{_TOOL_CALL_OPEN}{pending}"):
                                yield out
                        elif pending.strip() or not used_any_tool:
                            for out in _emit_text(pending):
                                yield out
                        pending = ""

                    if not text_block_open and not used_any_tool:
                        for out in _open_text_block():
                            yield out
                    for out in _close_text_block():
                        yield out

                    stop_reason = "tool_use" if used_any_tool else "end_turn"
                    out_tokens = max(1, total_out_chars // 4) if total_out_chars else 0
                    yield _sse_event(
                        "message_delta",
                        {
                            "type": "message_delta",
                            "delta": {"stop_reason": stop_reason, "stop_sequence": None},
                            "usage": {"output_tokens": out_tokens},
                        },
                    )
                    yield _sse_event("message_stop", {"type": "message_stop"})

        return StreamingResponse(sse_with_heartbeat(_sse()), media_type="text/event-stream")

    result = await svc.run_turn(
        prompt=prompt,
        thread_mode=body.thread_mode,
        thread_id=thread_id,
        model=resolved_model,
        create_image=False,
        attachment_asset_ids=attachment_ids,
    )
    raw_text = result.get("text") or ""
    if tools_enabled:
        content_blocks, has_tool_use = parse_tool_calls(raw_text)
    else:
        content_blocks = [{"type": "text", "text": raw_text}]
        has_tool_use = False

    return {
        "id": msg_id,
        "type": "message",
        "role": "assistant",
        "model": response_model,
        "content": content_blocks,
        "stop_reason": "tool_use" if has_tool_use else "end_turn",
        "stop_sequence": None,
        "usage": {
            "input_tokens": input_tokens,
            "output_tokens": _estimate_tokens(raw_text),
        },
    }

"""Tests for Anthropic Messages API compatibility (/v1/messages, /v1/messages/count_tokens)."""
import asyncio
import json

from fastapi.testclient import TestClient

from server import main as main_mod
from server.main import app
from server.services.bridge_client import get_bridge_client


class FakeAnthropicMuseWS:
    def __init__(self, chunks: list[str]):
        self.chunks = chunks
        self.sent: list[dict] = []

    async def send(self, raw: str):
        msg = json.loads(raw)
        self.sent.append(msg)
        method = msg.get("method")
        req_id = msg.get("id")
        bridge = get_bridge_client()

        if method == "run_turn":
            params = msg.get("params") or {}
            full_text = "".join(self.chunks)

            async def _drive():
                for idx, ch in enumerate(self.chunks, start=1):
                    await bridge.handle_message(
                        {"type": "stream_chunk", "id": req_id, "seq": idx, "chunk": ch},
                        self,
                    )
                bridge.resolve_callback({
                    "id": req_id,
                    "done": True,
                    "status": 200,
                    "data": {
                        "sessionId": params.get("sessionId") or "muse-anth-1",
                        "messageId": "assistant-anth-1",
                        "model": "Muse Spark",
                        "text": full_text,
                        "presentationImages": [],
                        "images": [],
                    },
                })

            asyncio.get_running_loop().create_task(_drive())

        elif method == "delete_side_chat":
            asyncio.get_running_loop().call_soon(
                bridge.resolve_callback,
                {"id": req_id, "status": 200, "data": {"ok": True}},
            )


def _parse_anthropic_sse(raw_text: str) -> list[tuple[str, dict]]:
    events: list[tuple[str, dict]] = []
    cur_event = ""
    for line in raw_text.splitlines():
        if line.startswith("event: "):
            cur_event = line[len("event: "):].strip()
        elif line.startswith("data: "):
            payload = json.loads(line[len("data: "):])
            events.append((cur_event, payload))
    return events


def test_anthropic_messages_non_streaming_and_system_blocks():
    with TestClient(app) as client:
        bridge = get_bridge_client()
        ws = FakeAnthropicMuseWS(["Hello ", "from Muse!"])
        bridge.set_extension(ws)
        try:
            r = client.post(
                "/v1/messages",
                json={
                    "model": "muse-default",
                    "max_tokens": 1024,
                    "system": [{"type": "text", "text": "You are a helpful coder.", "cache_control": {"type": "ephemeral"}}],
                    "messages": [{"role": "user", "content": [{"type": "text", "text": "Say hi"}]}],
                },
            )
            assert r.status_code == 200
            data = r.json()
            assert data["type"] == "message"
            assert data["role"] == "assistant"
            assert data["model"] == "muse-default"
            assert data["stop_reason"] == "end_turn"
            assert data["content"] == [{"type": "text", "text": "Hello from Muse!"}]
            assert data["usage"]["input_tokens"] >= 1
            assert data["usage"]["output_tokens"] >= 1

            sent_prompt = ws.sent[0]["params"]["prompt"]
            assert "[System]\nYou are a helpful coder." in sent_prompt
            assert "Say hi" in sent_prompt
        finally:
            bridge.clear_extension(ws)


def test_anthropic_messages_streaming_sse():
    with TestClient(app) as client:
        bridge = get_bridge_client()
        ws = FakeAnthropicMuseWS(["Part 1 ", "Part 2"])
        bridge.set_extension(ws)
        try:
            r = client.post(
                "/v1/messages",
                json={
                    "model": "muse-spark",
                    "max_tokens": 1024,
                    "stream": True,
                    "messages": [{"role": "user", "content": "Stream test"}],
                },
            )
            assert r.status_code == 200
            events = _parse_anthropic_sse(r.text)
            names = [ev[0] for ev in events]
            assert names[0] == "message_start"
            assert "content_block_start" in names
            assert names.count("content_block_delta") == 2
            assert "content_block_stop" in names
            assert names[-2] == "message_delta"
            assert names[-1] == "message_stop"

            deltas = [ev[1]["delta"]["text"] for ev in events if ev[0] == "content_block_delta"]
            assert "".join(deltas) == "Part 1 Part 2"
            assert events[-2][1]["delta"]["stop_reason"] == "end_turn"
        finally:
            bridge.clear_extension(ws)


def test_anthropic_tool_call_streaming_and_history():
    chunks = [
        "Let me read that file.\n<tool_",
        'call>{"name": "Read", "arguments": {"path": "README.md"}}</tool_call>',
    ]
    with TestClient(app) as client:
        bridge = get_bridge_client()
        ws = FakeAnthropicMuseWS(chunks)
        bridge.set_extension(ws)
        try:
            r = client.post(
                "/v1/messages",
                json={
                    "model": "muse-default",
                    "max_tokens": 1024,
                    "stream": True,
                    "tools": [
                        {
                            "name": "Read",
                            "description": "Read a file",
                            "input_schema": {
                                "type": "object",
                                "properties": {"path": {"type": "string"}},
                                "required": ["path"],
                            },
                        }
                    ],
                    "messages": [
                        {"role": "user", "content": "Check README"},
                        {
                            "role": "assistant",
                            "content": [{"type": "tool_use", "id": "toolu_1", "name": "Glob", "input": {"pattern": "*"}}],
                        },
                        {
                            "role": "user",
                            "content": [{"type": "tool_result", "tool_use_id": "toolu_1", "content": "README.md"}],
                        },
                    ],
                },
            )
            assert r.status_code == 200
            events = _parse_anthropic_sse(r.text)
            starts = [ev[1] for ev in events if ev[0] == "content_block_start"]
            assert [s["content_block"]["type"] for s in starts] == ["text", "tool_use"]
            assert starts[1]["content_block"]["name"] == "Read"

            json_deltas = [
                ev[1]["delta"]["partial_json"]
                for ev in events
                if ev[0] == "content_block_delta" and ev[1]["delta"]["type"] == "input_json_delta"
            ]
            assert json.loads("".join(json_deltas)) == {"path": "README.md"}

            msg_delta = [ev[1] for ev in events if ev[0] == "message_delta"][0]
            assert msg_delta["delta"]["stop_reason"] == "tool_use"

            sent_prompt = ws.sent[0]["params"]["prompt"]
            assert "[Available Client Tools]" in sent_prompt
            assert '<tool_result tool_use_id="toolu_1" is_error="false">README.md</tool_result>' in sent_prompt
        finally:
            bridge.clear_extension(ws)


def test_anthropic_count_tokens_model_lookup_and_auth(monkeypatch):
    monkeypatch.setattr(main_mod, "MUSE_KIT_API_KEY", "sk-test-secret")
    with TestClient(app) as client:
        unauth = client.post(
            "/v1/messages",
            json={"model": "muse-default", "max_tokens": 100, "messages": [{"role": "user", "content": "hi"}]},
        )
        assert unauth.status_code == 401
        assert unauth.json()["type"] == "error"
        assert unauth.json()["error"]["type"] == "authentication_error"

        ct = client.post(
            "/v1/messages/count_tokens",
            headers={"x-api-key": "sk-test-secret"},
            json={"model": "muse-default", "messages": [{"role": "user", "content": "hello world 123456"}]},
        )
        assert ct.status_code == 200
        assert ct.json()["input_tokens"] >= 1

        mdl = client.get("/v1/models/muse-default", headers={"Authorization": "Bearer sk-test-secret"})
        assert mdl.status_code == 200
        assert mdl.json()["id"] == "muse-default"

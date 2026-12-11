"""Integration tests for Muse Chat, Image Generation, Assets, OpenAI compat, and Codec."""
import asyncio
import base64
import json
from pathlib import Path

from fastapi.testclient import TestClient

from server.main import app
from server.protocol.muse_codec import build_muse_image_prompt, resolve_aspect_ratio, resolve_image_quality
from server.services import asset_store as asset_store_mod
from server.services.bridge_client import get_bridge_client


def _fake_webp_bytes(w: int = 1600, h: int = 1600) -> bytes:
    w_m1 = (w - 1).to_bytes(3, "little")
    h_m1 = (h - 1).to_bytes(3, "little")
    return b"RIFF" + b"\x1e\x00\x00\x00" + b"WEBP" + b"VP8X" + b"\x0a\x00\x00\x00" + b"\x00\x00\x00\x00" + w_m1 + h_m1


class FakeMuseWS:
    def __init__(self):
        self.sent = []

    async def send(self, raw: str):
        msg = json.loads(raw)
        self.sent.append(msg)
        method = msg.get("method")
        req_id = msg.get("id")
        bridge = get_bridge_client()

        if method == "run_turn":
            params = msg.get("params") or {}
            is_img = bool(params.get("createImage"))
            fake_webp = _fake_webp_bytes(1600, 900)
            images = (
                [{
                    "src": "blob:https://muse.ai/test-img-1",
                    "mimeType": "image/webp",
                    "width": 1600,
                    "height": 900,
                    "quality": "original",
                    "base64": base64.b64encode(fake_webp).decode(),
                }]
                if is_img
                else []
            )

            async def _drive():
                await bridge.handle_message(
                    {"type": "stream_chunk", "id": req_id, "seq": 1, "chunk": "Here you go!"},
                    self,
                )
                bridge.resolve_callback({
                    "id": req_id,
                    "done": True,
                    "status": 200,
                    "data": {
                        "sessionId": params.get("sessionId") or "muse-sess-123",
                        "messageId": "assistant-msg-1",
                        "model": "Muse Spark",
                        "text": "Here you go!",
                        "presentationImages": (
                            [{"variants": {"original": "https://vm.metaaivm.com/media/raw/workspace/test.webp"}}]
                            if is_img
                            else []
                        ),
                        "images": images,
                    },
                })

            asyncio.get_running_loop().create_task(_drive())

        elif method == "delete_side_chat":
            asyncio.get_running_loop().call_soon(
                bridge.resolve_callback,
                {"id": req_id, "status": 200, "data": {"ok": True}},
            )


def test_muse_codec_prompt_and_resolvers():
    assert resolve_aspect_ratio("9:16") == "9:16"
    assert resolve_aspect_ratio("portrait") == "9:16"
    assert resolve_aspect_ratio(None) == "16:9"
    assert resolve_image_quality("raw")["key"] == "original"
    assert resolve_image_quality("preview")["key"] == "thumbnail"

    p = build_muse_image_prompt("a red apple on a wooden table", aspect_ratio="16:9", create_image=True)
    assert p.startswith("Create an image of ")
    assert "16:9" in p

    p2 = build_muse_image_prompt("Create an image of a cat, 1:1", aspect_ratio="1:1", create_image=True)
    assert p2 == "Create an image of a cat, 1:1"


def test_ephemeral_image_generate_and_download_cleanup(tmp_path, monkeypatch):
    monkeypatch.setattr(asset_store_mod, "_asset_store", asset_store_mod.AssetStore(assets_dir=tmp_path / "assets"))
    with TestClient(app) as client:
        bridge = get_bridge_client()
        ws = FakeMuseWS()
        bridge.set_extension(ws)
        try:
            r = client.post("/api/image/generate", json={"prompt": "a cute orange fox"})
            assert r.status_code == 200
            data = r.json()
            assert data["model"] == "muse-default"
            assert data["aspect_ratio"] == "16:9"
            assert data["thread_mode"] == "ephemeral"
            assert data["remote_deleted"] is True
            assert len(data["assets"]) == 1

            asset = data["assets"][0]
            assert asset["mime_type"] == "image/webp"
            assert asset["width"] == 1600
            assert asset["height"] == 900
            assert Path(asset["local_path"]).exists()

            dl = client.get(asset["local_url"])
            assert dl.status_code == 200
            assert dl.content.startswith(b"RIFF")

            del_resp = client.delete(asset["delete_url"])
            assert del_resp.status_code == 200
            assert del_resp.json()["file_deleted"] is True
            assert not Path(asset["local_path"]).exists()
        finally:
            bridge.clear_extension(ws)


def test_persistent_thread_and_openai_compat(tmp_path, monkeypatch):
    monkeypatch.setattr(asset_store_mod, "_asset_store", asset_store_mod.AssetStore(assets_dir=tmp_path / "assets"))
    with TestClient(app) as client:
        bridge = get_bridge_client()
        ws = FakeMuseWS()
        bridge.set_extension(ws)
        try:
            r1 = client.post("/api/image/generate", json={
                "prompt": "snowy mountain cabin",
                "thread_mode": "persistent",
                "aspect_ratio": "1:1",
            })
            assert r1.status_code == 200
            d1 = r1.json()
            assert d1["remote_deleted"] is False
            tid = d1["thread_id"]

            r2 = client.post("/api/image/edit", json={
                "prompt": "add northern lights",
                "thread_id": tid,
            })
            assert r2.status_code == 200
            assert r2.json()["thread_id"] == tid

            oai = client.post("/v1/chat/completions", json={
                "model": "muse-default",
                "messages": [{"role": "user", "content": "a paper lantern"}],
                "create_image": True,
                "return_image_base64": True,
            })
            assert oai.status_code == 200
            content = oai.json()["choices"][0]["message"]["content"]
            assert "data:image/webp;base64," in content
        finally:
            bridge.clear_extension(ws)

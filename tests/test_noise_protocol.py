"""Unit tests for Noise_XX_25519_AESGCM_SHA256 codec, MuseApiClient wake/cookies, SSE heartbeat, and fallback."""
from __future__ import annotations

import asyncio
import base64
import json
import os
from pathlib import Path
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey, X25519PublicKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from fastapi.testclient import TestClient

from server.main import app
from server.protocol.noise_client import (
    CipherState,
    NOISE_PROTOCOL_NAME,
    NoiseUnsupportedVmError,
    NoiseXXHandshake,
    _event_matches_turn,
    _hkdf_2,
    _pb_bytes,
    _pb_varint,
    decode_noise_transport_frame,
    decode_service_frame,
    decode_service_response,
    encode_application_request,
    encode_noise_transport_frame,
    encode_service_frame_request,
    encode_service_request,
    extract_image_paths,
    normalize_vm_path,
)
from server.protocol.sse import sse_with_heartbeat
from server.services import asset_store as asset_store_mod
from server.services import muse_service as muse_service_mod
from server.services.bridge_client import BridgeClient
from server.services.muse_api_client import MuseApiClient


def test_protobuf_roundtrip_frames():
    app_req = encode_application_request(
        "POST",
        "/chat/stream",
        [("Content-Type", "application/json"), ("Accept-Encoding", "identity")],
        b'{"hello":"world"}',
        end_body=True,
    )
    sf_req = encode_service_frame_request(7, app_req)
    sr = encode_service_request(0, sf_req)
    nt = encode_noise_transport_frame(123456789, 0, 1, sr)

    cid, cidx, ctot, payload = decode_noise_transport_frame(nt)
    assert cid == 123456789
    assert cidx == 0
    assert ctot == 1
    assert payload == sr

    # Test ServiceResponse -> ServiceFrame (response + body_chunk)
    resp_pb = _pb_varint(1, 200) + _pb_bytes(3, b'{"ok":true}') + _pb_varint(4, 1)
    sf_resp_pb = _pb_varint(1, 7) + _pb_bytes(3, resp_pb)
    svc_resp_pb = _pb_bytes(1, sf_resp_pb)
    extracted = decode_service_response(svc_resp_pb)
    decoded = decode_service_frame(extracted)
    assert decoded.stream_id == 7
    assert decoded.kind == "response"
    assert decoded.status == 200
    assert decoded.data == b'{"ok":true}'
    assert decoded.end_body is True


def test_noise_xx_handshake_roundtrip():
    """Verify client NoiseXXHandshake against an independent server responder."""
    import hashlib

    client_hs = NoiseXXHandshake()
    msg1 = client_hs.write_message_1()
    assert len(msg1) == 32 + 2 + 32  # e_pub + proto tag1 bytes(32)

    # Server side Noise_XX responder
    padded = NOISE_PROTOCOL_NAME.ljust(32, b"\x00")
    s_ck = padded
    s_h = hashlib.sha256(padded).digest()
    s_cipher = CipherState()

    re_c = X25519PublicKey.from_public_bytes(msg1[:32])
    s_h = hashlib.sha256(s_h + msg1[:32]).digest()
    msg1_payload = msg1[32:]
    s_h = hashlib.sha256(s_h + msg1_payload).digest()
    assert len(msg1_payload) == 34

    # Server msg2: e, ee, s, es, payload
    se_priv = X25519PrivateKey.generate()
    se_pub = se_priv.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    ss_priv = X25519PrivateKey.generate()
    ss_pub = ss_priv.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)

    s_h = hashlib.sha256(s_h + se_pub).digest()
    s_ck, k1 = _hkdf_2(s_ck, se_priv.exchange(re_c))
    s_cipher.initialize_key(k1)
    enc_ss = s_cipher.encrypt_with_ad(s_h, ss_pub)
    s_h = hashlib.sha256(s_h + enc_ss).digest()

    s_ck, k2 = _hkdf_2(s_ck, ss_priv.exchange(re_c))
    s_cipher.initialize_key(k2)
    enc_att = s_cipher.encrypt_with_ad(s_h, b"attest")
    s_h = hashlib.sha256(s_h + enc_att).digest()

    msg2 = se_pub + enc_ss + enc_att
    pt_att = client_hs.read_message_2(msg2)
    assert pt_att == b"attest"

    # Client msg3: s, se, payload
    msg3 = client_hs.write_message_3(b"")
    assert len(msg3) == 48 + 16
    rs_c_bytes = s_cipher.decrypt_with_ad(s_h, msg3[:48])
    s_h = hashlib.sha256(s_h + msg3[:48]).digest()
    rs_c = X25519PublicKey.from_public_bytes(rs_c_bytes)
    s_ck, k3 = _hkdf_2(s_ck, se_priv.exchange(rs_c))
    s_cipher.initialize_key(k3)
    msg3_payload = s_cipher.decrypt_with_ad(s_h, msg3[48:])
    assert msg3_payload == b""

    c_send, c_recv = client_hs.split()
    s_k_c2s, s_k_s2c = _hkdf_2(s_ck, b"")
    srv_recv = CipherState()
    srv_recv.initialize_key(s_k_c2s)
    srv_send = CipherState()
    srv_send.initialize_key(s_k_s2c)

    ct = c_send.encrypt_with_ad(b"", b"hello-noise")
    assert srv_recv.decrypt_with_ad(b"", ct) == b"hello-noise"
    ct2 = srv_send.encrypt_with_ad(b"", b"reply-noise")
    assert c_recv.decrypt_with_ad(b"", ct2) == b"reply-noise"


def test_path_and_image_extraction():
    assert normalize_vm_path("sandbox://workspace/imagine_media/a.webp?foo=1") == "workspace/imagine_media/a.webp"
    paths = extract_image_paths({
        "data": {"fallback_text": "![img](sandbox://workspace/imagine_media/cube.webp)"},
        "resources": [{"uri": "sandbox://workspace/imagine_media/cube.webp"}],
    })
    assert paths == ["workspace/imagine_media/cube.webp"]


def test_event_matches_turn_filters_prior_turns():
    assert _event_matches_turn(
        {"chat_context": {"device_id": "turn-1"}, "message_id": "msg-1"},
        turn_node_id="turn-2",
        active_msg_id=None,
    ) is False
    assert _event_matches_turn(
        {"chat_context": {"device_id": "turn-2"}, "message_id": "msg-2"},
        turn_node_id="turn-2",
        active_msg_id="msg-2",
    ) is True
    assert _event_matches_turn(
        {"message_id": "msg-1"},
        turn_node_id="turn-2",
        active_msg_id="msg-2",
    ) is False


@pytest.mark.asyncio
async def test_sse_with_heartbeat():
    async def _slow_gen():
        await asyncio.sleep(0.05)
        yield "data: first\n\n"
        await asyncio.sleep(0.01)
        yield "data: second\n\n"

    out = []
    async for chunk in sse_with_heartbeat(_slow_gen(), interval_s=0.02):
        out.append(chunk)
    assert ": keepalive\n\n" in out
    assert "data: first\n\n" in out
    assert "data: second\n\n" in out


@pytest.mark.asyncio
async def test_wake_vm_ignores_403_and_merges_cookies(monkeypatch):
    bridge = BridgeClient()

    class _FakeWS:
        async def send(self, _):
            pass

    ws = _FakeWS()
    bridge.set_extension(ws)
    pid = bridge._extensions[ws]["profile_id"]
    bridge._apply_session_sync(
        bridge._extensions[ws],
        {
            "cookies": [{"name": "hatch_sess", "value": "old_sess"}],
            "userAgent": "TestAgent/1.0",
        },
    )

    calls: list[tuple[str, str, dict[str, str]]] = []
    poll_count = 0

    class _MockAsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def request(self, method: str, url: str, headers=None, params=None, json=None):
            nonlocal poll_count
            calls.append((method, url, dict(headers or {})))
            req = httpx.Request(method, url)
            if url.endswith("/api/hatch/vm/wake"):
                return httpx.Response(403, json={"error": "already running"}, request=req)
            if "/api/session" in url:
                poll_count += 1
                state = "STARTING" if poll_count == 1 else "RUNNING"
                resp = httpx.Response(
                    200,
                    json={"vm_id": "vm-1", "vm_state": state, "vm_type": "hatch_vm"},
                    headers={"Set-Cookie": "hatch_vml=rotated123; Path=/; HttpOnly"},
                    request=req,
                )
                return resp
            return httpx.Response(404, request=req)

    monkeypatch.setattr(httpx, "AsyncClient", _MockAsyncClient)

    api = MuseApiClient(bridge)
    res = await api.wake_vm(vm_id="vm-1", profile_id=pid, confirm=True, confirm_s=2.0, poll_s=0.2)
    assert res["ok"] is True
    assert res["vm_wake_http"] == 403
    assert res["vm_state_after"] == "RUNNING"
    assert res["vm_wake_ok"] is True

    # Verify Sec-Fetch-* headers were sent
    assert calls[0][2]["Sec-Fetch-Site"] == "same-origin"
    assert calls[0][2]["Sec-Fetch-Mode"] == "cors"
    assert calls[0][2]["Sec-Fetch-Dest"] == "empty"

    # Verify rotated Set-Cookie was merged into BridgeClient session
    ctx = bridge.get_session_context(pid, include_secrets=True)
    assert ctx is not None
    assert ctx["cookie_map"]["hatch_vml"] == "rotated123"
    assert ctx["cookie_map"]["hatch_sess"] == "old_sess"


def test_muse_service_noise_fallback_to_chrome_on_cvm(tmp_path, monkeypatch):
    monkeypatch.setattr(asset_store_mod, "_asset_store", asset_store_mod.AssetStore(assets_dir=tmp_path / "assets"))

    class _FakeNoiseMgr:
        async def execute_turn(self, **kwargs):
            raise NoiseUnsupportedVmError("hatch_cvm")
            yield {}

    monkeypatch.setattr(muse_service_mod, "get_noise_manager", lambda: _FakeNoiseMgr())

    from tests.test_muse_api import FakeMuseWS

    with TestClient(app) as client:
        bridge = muse_service_mod.get_bridge_client()
        ws = FakeMuseWS()
        bridge.set_extension(ws)
        bridge._apply_session_sync(
            bridge._extensions[ws],
            {
                "profileId": "p_cvm",
                "cookies": [{"name": "hatch_sess", "value": "sess_abc"}],
            },
        )
        try:
            r = client.post("/api/chat", json={"prompt": "hi", "thread_mode": "persistent"})
            assert r.status_code == 200
            assert r.json()["text"] == "Here you go!"
        finally:
            bridge.clear_extension(ws)


@pytest.mark.asyncio
async def test_persisted_profile_survives_browser_close_and_updates_on_reconnect():
    with TestClient(app):
        bridge = muse_service_mod.get_bridge_client()

        class _WS:
            async def send(self, _):
                pass

        ws = _WS()
        bridge.set_extension(ws)
        await bridge.handle_message(
            {
                "type": "extension_ready",
                "profileId": "persist-prof-1",
                "label": "work",
                "cookies": [{"name": "hatch_sess", "value": "sess_v1"}],
                "userAgent": "Chrome/140",
            },
            ws,
        )
        await asyncio.sleep(0.05)

        # Simulate closing Chrome completely
        bridge.clear_extension(ws)
        assert bridge.connected is False
        assert bridge.has_active_backend is True
        assert bridge.available_slots_for("chat") >= 1
        cands = bridge.select_noise_candidates()
        assert len(cands) == 1 and cands[0]["cookie_map"]["hatch_sess"] == "sess_v1"

        # Simulate server restart loading from SQLite before Chrome opens
        fresh_bridge = BridgeClient()
        loaded = await fresh_bridge.load_persisted_profiles()
        assert loaded >= 1
        ctx = fresh_bridge.get_session_context("persist-prof-1", include_secrets=True)
        assert ctx is not None
        assert ctx["cookie_map"]["hatch_sess"] == "sess_v1"
        assert ctx["user_agent"] == "Chrome/140"

        # Simulate reopening Chrome with a newer cookie
        ws2 = _WS()
        fresh_bridge.set_extension(ws2)
        await fresh_bridge.handle_message(
            {
                "type": "extension_ready",
                "profileId": "persist-prof-1",
                "cookies": [{"name": "hatch_sess", "value": "sess_v2"}],
                "userAgent": "Chrome/141",
            },
            ws2,
        )
        await asyncio.sleep(0.05)
        fresh_bridge.clear_extension(ws2)

        reloaded_bridge = BridgeClient()
        await reloaded_bridge.load_persisted_profiles()
        ctx2 = reloaded_bridge.get_session_context("persist-prof-1", include_secrets=True)
        assert ctx2 is not None
        assert ctx2["cookie_map"]["hatch_sess"] == "sess_v2"
        assert ctx2["user_agent"] == "Chrome/141"

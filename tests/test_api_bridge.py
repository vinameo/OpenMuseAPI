"""API endpoint tests for Muse Kit Bridge, Capabilities, Session Sync, and Netlog."""
from fastapi.testclient import TestClient

from server.main import app
from server.services.asset_store import image_dimensions
from server.services.bridge_client import BridgeClient, get_bridge_client


def test_health_and_capabilities():
    with TestClient(app) as client:
        r = client.get("/health")
        assert r.status_code == 200
        body = r.json()
        assert body["service"] == "muse-kit"
        assert body["api_port"] == 8773
        assert body["ws_port"] == 9773

        cap = client.get("/api/capabilities")
        assert cap.status_code == 200
        cdata = cap.json()
        assert cdata["defaults"]["model"] == "muse-default"
        assert cdata["defaults"]["aspect_ratio"] == "16:9"
        assert cdata["defaults"]["image_quality"] == "original"
        assert "original" in cdata["image_qualities"]
        assert "thumbnail" in cdata["image_qualities"]
        assert "ephemeral" in cdata["thread_modes"]
        assert "persistent" in cdata["thread_modes"]


def test_callback_requires_valid_secret():
    with TestClient(app) as client:
        bridge = get_bridge_client()

        bad = client.post("/api/ext/callback", json={"id": "x"})
        assert bad.status_code == 401

        wrong = client.post(
            "/api/ext/callback",
            headers={"X-Callback-Secret": "wrong"},
            json={"id": "x"},
        )
        assert wrong.status_code == 401

        ok = client.post(
            "/api/ext/callback",
            headers={"X-Callback-Secret": bridge.callback_secret},
            json={"id": "missing-id", "status": 200},
        )
        assert ok.status_code == 200
        assert ok.json() == {"ok": False}


def test_session_sync_stores_cookies_and_storages():
    with TestClient(app) as client:
        bridge = get_bridge_client()

        class _WS:
            async def send(self, _raw: str):
                pass

        ws = _WS()
        bridge.set_extension(ws)
        try:
            import asyncio
            asyncio.run(bridge.handle_message({"type": "extension_ready", "profileId": "muse-prof-1"}, ws))

            unauth = client.post("/api/ext/session-sync", json={"profileId": "muse-prof-1"})
            assert unauth.status_code == 401

            resp = client.post(
                "/api/ext/session-sync",
                headers={"X-Callback-Secret": bridge.callback_secret},
                json={
                    "profileId": "muse-prof-1",
                    "authenticated": True,
                    "cookies": [
                        {"name": "hatch_sess", "value": "secret-cookie-val", "httpOnly": True},
                        {"name": "cf_clearance", "value": "xyz"},
                    ],
                    "localStorage": {"hatch:debug:device-id": "dev-123"},
                    "sessionStorage": {"hatch_saved_account_registered": "1"},
                    "sessionInfo": {"status": "assigned", "vm_name": "vm-abc", "email": "user@example.com"},
                    "userAgent": "Mozilla/5.0 Test",
                },
            )
            assert resp.status_code == 200
            assert resp.json()["ok"] is True

            # Default session-context redacts secret cookie values
            ctx = client.get("/api/ext/session-context?profile_id=muse-prof-1").json()
            assert ctx["authenticated"] is True
            assert ctx["has_session_cookie"] is True
            assert ctx["cookie_names"] == ["cf_clearance", "hatch_sess"]
            assert ctx["local_storage_keys"] == ["hatch:debug:device-id"]
            assert ctx["session_storage_keys"] == ["hatch_saved_account_registered"]
            assert "cookie_header" not in ctx

            # Explicit include_secrets=true returns full cookie header & storages for server API client
            full = client.get("/api/ext/session-context?profile_id=muse-prof-1&include_secrets=true").json()
            assert "hatch_sess=secret-cookie-val" in full["cookie_header"]
            assert full["local_storage"]["hatch:debug:device-id"] == "dev-123"
        finally:
            bridge.clear_extension(ws)


def test_netlog_and_captures_listing():
    with TestClient(app) as client:
        client.delete("/api/ext/captures")
        resp = client.post("/api/ext/netlog", json={
            "url": "https://muse.ai/api/hatch/vm/wake",
            "method": "POST",
            "statusCode": 200,
            "headers": {"Cookie": "secret", "Content-Type": "application/json"},
            "body": '{"vmName": "vm-1"}',
        })
        assert resp.status_code == 200
        assert resp.json()["kind"] == "json"

        listed = client.get("/api/ext/captures")
        assert listed.status_code == 200
        assert listed.json()["count"] >= 1


def test_webp_and_png_dimensions():
    fake_png = b"\x89PNG\r\n\x1a\n" + b"\x00" * 8 + (1600).to_bytes(4, "big") + (900).to_bytes(4, "big")
    assert image_dimensions(fake_png) == (1600, 900)

    # Minimal VP8X WebP header for 1600x1600
    w_m1 = (1600 - 1).to_bytes(3, "little")
    h_m1 = (1600 - 1).to_bytes(3, "little")
    fake_webp = b"RIFF" + b"\x00\x00\x00\x00" + b"WEBP" + b"VP8X" + b"\x0a\x00\x00\x00" + b"\x00\x00\x00\x00" + w_m1 + h_m1
    assert image_dimensions(fake_webp) == (1600, 1600)


def test_record_error_cooldown_ignores_200_binary_base64():
    bridge = BridgeClient()
    session = {"profile_id": "p1", "model_cooldowns": {}, "quota_unavailable_until": 0.0, "unavailable_until": 0.0}
    bridge._record_error_cooldown(
        session,
        {"status": 200, "data": {"status": 200, "mimeType": "image/webp", "base64": "AAAAquotaBBBBrate_limit"}},
        model=None,
        rate_kind=None,
    )
    assert session["quota_unavailable_until"] == 0.0
    assert session["unavailable_until"] == 0.0

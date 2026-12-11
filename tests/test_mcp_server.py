"""Tests for Workspace MCP Server: directory/command/tool sandbox & Password+6-digit TOTP OAuth."""
import base64
import hashlib
from urllib.parse import parse_qs, urlparse

from fastapi.testclient import TestClient

from mcp_server import app as mcp_app_mod
from mcp_server import config as mcp_cfg
from mcp_server.auth import compute_totp, generate_totp_secret, verify_totp


def test_totp_generation_and_verification():
    secret = generate_totp_secret()
    code = compute_totp(secret)
    assert len(code) == 6
    assert code.isdigit()
    assert verify_totp(secret, code) is True
    wrong = "000000" if code != "000000" else "999999"
    assert verify_totp(secret, wrong) is False


def test_oauth_2fa_flow_and_mcp_sandbox(tmp_path, monkeypatch):
    allowed_dir = tmp_path / "allowed_repo"
    allowed_dir.mkdir()
    (allowed_dir / "hello.txt").write_text("line1\nline2\n", encoding="utf-8")

    outside_dir = tmp_path / "secret_outside"
    outside_dir.mkdir()
    (outside_dir / "secret.txt").write_text("top-secret", encoding="utf-8")

    totp_secret = generate_totp_secret()
    monkeypatch.setenv("MCP_ALLOWED_ROOTS", str(allowed_dir))
    monkeypatch.setenv("MCP_ALLOWED_TOOLS", "list_dir,read_file,run_command")
    monkeypatch.setenv("MCP_ALLOWED_COMMANDS", "ls,pwd")
    monkeypatch.setattr(mcp_cfg, "MCP_PASSWORD", "super-secret-pw")
    monkeypatch.setattr(mcp_cfg, "MCP_TOTP_SECRET", totp_secret)
    mcp_app_mod.get_oauth_store().failed_attempts.clear()

    with TestClient(mcp_app_mod.app) as client:
        # 1. Unauthenticated /mcp returns 401 with WWW-Authenticate resource_metadata
        unauth = client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        assert unauth.status_code == 401
        assert "resource_metadata=" in unauth.headers["www-authenticate"]

        # 2. Discovery + Dynamic Client Registration
        meta = client.get("/.well-known/oauth-authorization-server").json()
        assert meta["authorization_endpoint"].endswith("/oauth/authorize")

        reg = client.post("/oauth/register", json={"redirect_uris": ["https://muse.ai/oauth/callback"]})
        assert reg.status_code == 201
        client_id = reg.json()["client_id"]

        # 3. Wrong TOTP or wrong password is rejected
        verifier = "test-pkce-verifier-1234567890"
        challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest())
            .decode("ascii")
            .rstrip("=")
        )
        bad = client.post(
            "/oauth/authorize",
            data={
                "password": "super-secret-pw",
                "totp_code": "000000" if compute_totp(totp_secret) != "000000" else "999999",
                "client_id": client_id,
                "redirect_uri": "https://muse.ai/oauth/callback",
                "state": "st1",
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            },
            follow_redirects=False,
        )
        assert bad.status_code == 401

        # 4. Valid password + 6-digit TOTP issues auth code
        valid_code = compute_totp(totp_secret)
        ok = client.post(
            "/oauth/authorize",
            data={
                "password": "super-secret-pw",
                "totp_code": valid_code,
                "client_id": client_id,
                "redirect_uri": "https://muse.ai/oauth/callback",
                "state": "st1",
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            },
            follow_redirects=False,
        )
        assert ok.status_code == 302
        qs = parse_qs(urlparse(ok.headers["location"]).query)
        auth_code = qs["code"][0]
        assert qs["state"][0] == "st1"

        # 5. Exchange code + PKCE verifier for Bearer token
        tok = client.post(
            "/oauth/token",
            data={
                "grant_type": "authorization_code",
                "code": auth_code,
                "redirect_uri": "https://muse.ai/oauth/callback",
                "code_verifier": verifier,
            },
        )
        assert tok.status_code == 200
        tok_json = tok.json()
        assert tok_json["expires_in"] == 86400
        access_token = tok_json["access_token"]
        refresh_token = tok_json["refresh_token"]
        assert refresh_token

        # Access token cannot be used as refresh_token
        bad_refresh = client.post(
            "/oauth/token",
            data={"grant_type": "refresh_token", "refresh_token": access_token},
        )
        assert bad_refresh.status_code == 400

        # Refresh token issues a fresh access_token + refresh_token
        refreshed = client.post(
            "/oauth/token",
            data={"grant_type": "refresh_token", "refresh_token": refresh_token},
        )
        assert refreshed.status_code == 200
        assert refreshed.json()["expires_in"] == 86400
        assert refreshed.json()["refresh_token"]
        access_token = refreshed.json()["access_token"]
        headers = {"Authorization": f"Bearer {access_token}"}

        # 6. tools/list only exposes configured MCP_ALLOWED_TOOLS
        tlist = client.post("/mcp", headers=headers, json={"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
        assert tlist.status_code == 200
        tool_names = [t["name"] for t in tlist.json()["result"]["tools"]]
        assert tool_names == ["list_dir", "read_file", "run_command"]

        # 7. Allowed read_file succeeds; outside path & disallowed tool & disallowed command are blocked
        r_ok = client.post(
            "/mcp",
            headers=headers,
            json={
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "read_file", "arguments": {"path": str(allowed_dir / "hello.txt")}},
            },
        ).json()["result"]
        assert r_ok["isError"] is False
        assert "line1" in r_ok["content"][0]["text"]

        r_outside = client.post(
            "/mcp",
            headers=headers,
            json={
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "read_file", "arguments": {"path": str(outside_dir / "secret.txt")}},
            },
        ).json()["result"]
        assert r_outside["isError"] is True
        assert "outside MCP_ALLOWED_ROOTS" in r_outside["content"][0]["text"]

        r_disabled_tool = client.post(
            "/mcp",
            headers=headers,
            json={
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {"name": "write_file", "arguments": {"path": str(allowed_dir / "x.txt"), "content": "x"}},
            },
        ).json()["result"]
        assert r_disabled_tool["isError"] is True

        r_bad_cmd = client.post(
            "/mcp",
            headers=headers,
            json={
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {"name": "run_command", "arguments": {"command": "rm -rf /", "cwd": str(allowed_dir)}},
            },
        ).json()["result"]
        assert r_bad_cmd["isError"] is True
        assert "not in MCP_ALLOWED_COMMANDS" in r_bad_cmd["content"][0]["text"]

        r_good_cmd = client.post(
            "/mcp",
            headers=headers,
            json={
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {"name": "run_command", "arguments": {"command": "pwd", "cwd": str(allowed_dir)}},
            },
        ).json()["result"]
        assert r_good_cmd["isError"] is False
        assert str(allowed_dir.resolve()) in r_good_cmd["content"][0]["text"]


def test_main_server_does_not_expose_mcp_on_api_port(monkeypatch):
    from server import main as main_mod

    monkeypatch.setattr(main_mod, "MUSE_KIT_API_KEY", "")
    with TestClient(main_mod.app) as client:
        assert client.get("/.well-known/oauth-authorization-server").status_code == 404
        assert client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "initialize"}).status_code == 404

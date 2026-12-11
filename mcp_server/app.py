"""FastAPI Streamable HTTP MCP Server with Password + 6-digit TOTP OAuth 2.0 PKCE."""
from __future__ import annotations

import hmac
import html
import logging
import secrets
from typing import Any, Optional
from urllib.parse import urlencode

from fastapi import APIRouter, FastAPI, Form, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse

from mcp_server import config as mcp_cfg
from mcp_server.auth import OAuthStateStore, verify_totp
from mcp_server.tools import execute_mcp_tool, get_enabled_tool_definitions

logger = logging.getLogger(__name__)

_oauth_store = OAuthStateStore(
    signing_secret=mcp_cfg.MCP_TOKEN_SECRET or secrets.token_hex(32),
)


def get_oauth_store() -> OAuthStateStore:
    return _oauth_store


def _resolve_public_base(request: Request) -> str:
    if mcp_cfg.MCP_PUBLIC_URL:
        return mcp_cfg.MCP_PUBLIC_URL
    proto = (request.headers.get("x-forwarded-proto") or request.url.scheme or "http").split(",")[0].strip()
    host = (request.headers.get("x-forwarded-host") or request.headers.get("host") or "").split(",")[0].strip()
    if host:
        return f"{proto}://{host}".rstrip("/")
    return str(request.base_url).rstrip("/")


def _render_login_html(
    *,
    client_id: str,
    redirect_uri: str,
    state: str,
    code_challenge: str,
    code_challenge_method: str,
    error_msg: str = "",
) -> str:
    err_html = f'<div class="err">{html.escape(error_msg)}</div>' if error_msg else ""
    return f"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Muse Workspace MCP — Xác thực 2 lớp</title>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; background: #0f172a; color: #e2e8f0; display: flex; align-items: center; justify-content: center; min-height: 100vh; margin: 0; }}
    .card {{ background: #1e293b; border: 1px solid #334155; border-radius: 14px; padding: 28px; width: 100%; max-width: 380px; box-shadow: 0 20px 40px rgba(0,0,0,.4); }}
    h1 {{ font-size: 18px; margin: 0 0 6px; color: #f8fafc; }}
    p {{ font-size: 13px; color: #94a3b8; margin: 0 0 20px; }}
    label {{ display: block; font-size: 13px; font-weight: 600; margin-bottom: 6px; color: #cbd5e1; }}
    input[type=password], input[type=text] {{ width: 100%; box-sizing: border-box; padding: 10px 12px; border-radius: 8px; border: 1px solid #475569; background: #0f172a; color: #f8fafc; font-size: 15px; margin-bottom: 14px; }}
    input[name=totp_code] {{ letter-spacing: 6px; text-align: center; font-size: 20px; font-weight: 700; }}
    button {{ width: 100%; padding: 11px; border: 0; border-radius: 8px; background: #2563eb; color: #fff; font-size: 15px; font-weight: 600; cursor: pointer; }}
    button:hover {{ background: #1d4ed8; }}
    .err {{ background: #7f1d1d; border: 1px solid #ef4444; color: #fecaca; padding: 10px 12px; border-radius: 8px; font-size: 13px; margin-bottom: 14px; }}
  </style>
</head>
<body>
  <div class="card">
    <h1>Muse Workspace MCP</h1>
    <p>Nhập mật khẩu và mã 6 số từ Authenticator App để cấp quyền cho muse.ai.</p>
    {err_html}
    <form method="post" action="/oauth/authorize">
      <input type="hidden" name="client_id" value="{html.escape(client_id)}" />
      <input type="hidden" name="redirect_uri" value="{html.escape(redirect_uri)}" />
      <input type="hidden" name="state" value="{html.escape(state)}" />
      <input type="hidden" name="code_challenge" value="{html.escape(code_challenge)}" />
      <input type="hidden" name="code_challenge_method" value="{html.escape(code_challenge_method)}" />
      <label for="password">Mật khẩu (Password)</label>
      <input id="password" name="password" type="password" autocomplete="current-password" required autofocus />
      <label for="totp_code">Mã Authenticator (6 số)</label>
      <input id="totp_code" name="totp_code" type="text" inputmode="numeric" pattern="[0-9]{{6}}" maxlength="6" placeholder="000000" autocomplete="one-time-code" required />
      <button type="submit">Xác nhận &amp; Kết nối</button>
    </form>
  </div>
</body>
</html>"""


router = APIRouter(tags=["mcp"])


@router.get("/.well-known/oauth-protected-resource")
@router.get("/.well-known/oauth-protected-resource/mcp")
async def oauth_protected_resource(request: Request) -> dict[str, Any]:
    base = _resolve_public_base(request)
    return {
        "resource": f"{base}/mcp",
        "authorization_servers": [base],
        "bearer_methods_supported": ["header"],
        "scopes_supported": ["mcp:tools"],
    }


@router.get("/.well-known/oauth-authorization-server")
@router.get("/.well-known/openid-configuration")
async def oauth_authorization_server(request: Request) -> dict[str, Any]:
    base = _resolve_public_base(request)
    return {
        "issuer": base,
        "authorization_endpoint": f"{base}/oauth/authorize",
        "token_endpoint": f"{base}/oauth/token",
        "registration_endpoint": f"{base}/oauth/register",
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code", "refresh_token"],
        "code_challenge_methods_supported": ["S256", "plain"],
        "token_endpoint_auth_methods_supported": ["none", "client_secret_post"],
    }


@router.post("/oauth/register")
async def oauth_register(request: Request) -> JSONResponse:
    payload = await request.json()
    record = _oauth_store.register_client(payload if isinstance(payload, dict) else {})
    return JSONResponse(status_code=201, content=record)


@router.get("/oauth/authorize", response_class=HTMLResponse)
async def oauth_authorize_form(
    client_id: str = "",
    redirect_uri: str = "",
    state: str = "",
    code_challenge: str = "",
    code_challenge_method: str = "",
) -> HTMLResponse:
    return HTMLResponse(
        _render_login_html(
            client_id=client_id,
            redirect_uri=redirect_uri,
            state=state,
            code_challenge=code_challenge,
            code_challenge_method=code_challenge_method,
        )
    )


@router.post("/oauth/authorize")
async def oauth_authorize_submit(
    request: Request,
    password: str = Form(...),
    totp_code: str = Form(...),
    client_id: str = Form(default=""),
    redirect_uri: str = Form(default=""),
    state: str = Form(default=""),
    code_challenge: str = Form(default=""),
    code_challenge_method: str = Form(default=""),
):
    client_ip = (request.client.host if request.client else "") or "unknown"
    if _oauth_store.is_rate_limited(client_ip):
        return HTMLResponse(
            _render_login_html(
                client_id=client_id,
                redirect_uri=redirect_uri,
                state=state,
                code_challenge=code_challenge,
                code_challenge_method=code_challenge_method,
                error_msg="Quá nhiều lần nhập sai. Vui lòng thử lại sau 5 phút.",
            ),
            status_code=429,
        )

    expected_pw = mcp_cfg.MCP_PASSWORD
    totp_secret = mcp_cfg.MCP_TOTP_SECRET
    if not expected_pw or not totp_secret:
        return HTMLResponse(
            _render_login_html(
                client_id=client_id,
                redirect_uri=redirect_uri,
                state=state,
                code_challenge=code_challenge,
                code_challenge_method=code_challenge_method,
                error_msg="Server chưa cấu hình MCP_PASSWORD hoặc MCP_TOTP_SECRET trong .env.",
            ),
            status_code=500,
        )

    pw_ok = hmac.compare_digest(password, expected_pw)
    totp_ok = verify_totp(totp_secret, totp_code)
    if not (pw_ok and totp_ok):
        _oauth_store.record_failure(client_ip)
        return HTMLResponse(
            _render_login_html(
                client_id=client_id,
                redirect_uri=redirect_uri,
                state=state,
                code_challenge=code_challenge,
                code_challenge_method=code_challenge_method,
                error_msg="Sai mật khẩu hoặc mã 6 số Authenticator.",
            ),
            status_code=401,
        )

    _oauth_store.clear_failures(client_ip)
    code = _oauth_store.issue_code(
        client_id=client_id,
        redirect_uri=redirect_uri,
        code_challenge=code_challenge or None,
        code_challenge_method=code_challenge_method or None,
    )
    params = {"code": code}
    if state:
        params["state"] = state
    sep = "&" if "?" in redirect_uri else "?"
    return RedirectResponse(url=f"{redirect_uri}{sep}{urlencode(params)}", status_code=302)


@router.post("/oauth/token")
async def oauth_token(request: Request) -> JSONResponse:
    ctype = (request.headers.get("content-type") or "").lower()
    if "application/json" in ctype:
        data = await request.json()
    else:
        form = await request.form()
        data = dict(form)

    grant_type = data.get("grant_type")
    if grant_type == "authorization_code":
        code = str(data.get("code") or "")
        redirect_uri = str(data.get("redirect_uri") or "") or None
        code_verifier = str(data.get("code_verifier") or "") or None
        rec = _oauth_store.consume_code(
            code=code,
            redirect_uri=redirect_uri,
            code_verifier=code_verifier,
        )
        if rec is None:
            return JSONResponse(status_code=400, content={"error": "invalid_grant"})
        subject = "muse-user"
    elif grant_type == "refresh_token":
        raw_refresh = str(data.get("refresh_token") or "")
        payload = _oauth_store.verify_refresh_token(raw_refresh)
        if payload is None:
            return JSONResponse(status_code=400, content={"error": "invalid_grant"})
        subject = str(payload.get("sub") or "muse-user")
    else:
        return JSONResponse(status_code=400, content={"error": "unsupported_grant_type"})

    token = _oauth_store.mint_access_token(subject=subject, ttl_s=mcp_cfg.MCP_TOKEN_TTL_S)
    refresh_token = _oauth_store.mint_refresh_token(subject=subject, ttl_s=mcp_cfg.MCP_REFRESH_TOKEN_TTL_S)
    return JSONResponse(
        status_code=200,
        content={
            "access_token": token,
            "refresh_token": refresh_token,
            "token_type": "Bearer",
            "expires_in": mcp_cfg.MCP_TOKEN_TTL_S,
            "scope": "mcp:tools",
        },
    )


def _unauthorized_mcp_response(request: Request) -> JSONResponse:
    base = _resolve_public_base(request)
    return JSONResponse(
        status_code=401,
        content={"error": "unauthorized", "message": "Bearer token required"},
        headers={
            "WWW-Authenticate": f'Bearer resource_metadata="{base}/.well-known/oauth-protected-resource"',
        },
    )


@router.get("/")
@router.get("/mcp")
async def mcp_get(request: Request):
    auth_header = request.headers.get("authorization", "")
    if not auth_header.startswith("Bearer "):
        return _unauthorized_mcp_response(request)
    token = auth_header[len("Bearer "):].strip()
    if _oauth_store.verify_access_token(token) is None:
        return _unauthorized_mcp_response(request)

    accept = (request.headers.get("accept") or "").lower()
    if "text/event-stream" in accept:
        async def _sse_keepalive():
            yield ": connected\n\n"
        return StreamingResponse(_sse_keepalive(), media_type="text/event-stream")
    return JSONResponse(
        content={"status": "ok", "protocol": "mcp-streamable-http", "endpoint": "/mcp"}
    )


@router.post("/")
@router.post("/mcp")
async def mcp_endpoint(request: Request):
    auth_header = request.headers.get("authorization", "")
    if not auth_header.startswith("Bearer "):
        return _unauthorized_mcp_response(request)
    token = auth_header[len("Bearer "):].strip()
    if _oauth_store.verify_access_token(token) is None:
        return _unauthorized_mcp_response(request)

    try:
        body = await request.json()
    except Exception:
        return JSONResponse(
            status_code=400,
            content={"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}},
        )

    req_id = body.get("id")
    method = body.get("method", "")
    params = body.get("params") or {}

    if method == "notifications/initialized":
        return Response(status_code=202)

    if method == "initialize":
        result = {
            "protocolVersion": "2025-03-26",
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "muse-workspace-mcp", "version": "0.1.0"},
        }
        session_id = request.headers.get("mcp-session-id") or secrets.token_hex(16)
        return JSONResponse(
            content={"jsonrpc": "2.0", "id": req_id, "result": result},
            headers={"Mcp-Session-Id": session_id},
        )

    if method == "ping":
        return JSONResponse(content={"jsonrpc": "2.0", "id": req_id, "result": {}})

    if method == "tools/list":
        return JSONResponse(
            content={"jsonrpc": "2.0", "id": req_id, "result": {"tools": get_enabled_tool_definitions()}}
        )

    if method == "tools/call":
        tool_name = str(params.get("name") or "")
        arguments = params.get("arguments") or {}
        text, is_error = execute_mcp_tool(tool_name, arguments)
        return JSONResponse(
            content={
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": text}],
                    "isError": is_error,
                },
            }
        )

    return JSONResponse(
        content={
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }
    )


@router.delete("/")
@router.delete("/mcp")
async def mcp_delete() -> Response:
    return Response(status_code=200)


app = FastAPI(title="Muse Workspace MCP", version="0.1.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "service": "muse-workspace-mcp",
        "allowed_roots": [str(p) for p in mcp_cfg.get_allowed_roots()],
        "allowed_tools": sorted(mcp_cfg.get_allowed_tools()),
        "allowed_commands": sorted(mcp_cfg.get_allowed_commands()),
        "auth_configured": bool(mcp_cfg.MCP_PASSWORD and mcp_cfg.MCP_TOTP_SECRET),
    }


app.include_router(router)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "mcp_server.app:app",
        host=mcp_cfg.MCP_HOST,
        port=mcp_cfg.MCP_PORT,
        reload=False,
    )

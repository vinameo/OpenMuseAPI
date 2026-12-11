"""Password + 6-digit TOTP (RFC 6238) + OAuth 2.0 PKCE helpers for MCP Server."""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import struct
import time
from dataclasses import dataclass, field
from typing import Optional
from urllib.parse import quote


def generate_totp_secret(length_bytes: int = 20) -> str:
    """Generate a Base32-encoded TOTP secret compatible with Google Authenticator / Authy."""
    return base64.b32encode(secrets.token_bytes(length_bytes)).decode("ascii").rstrip("=")


def compute_totp(secret_b32: str, *, for_time: Optional[int] = None, step: int = 30, digits: int = 6) -> str:
    """Compute RFC 6238 TOTP code for a Base32 secret."""
    normalized = secret_b32.strip().replace(" ", "").upper()
    pad_len = (-len(normalized)) % 8
    key = base64.b32decode(normalized + ("=" * pad_len), casefold=True)
    counter = int((time.time() if for_time is None else for_time) // step)
    msg = struct.pack(">Q", counter)
    digest = hmac.new(key, msg, hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    code_int = (struct.unpack(">I", digest[offset:offset + 4])[0] & 0x7FFFFFFF) % (10 ** digits)
    return str(code_int).zfill(digits)


def verify_totp(secret_b32: str, code: str, *, window: int = 1, step: int = 30) -> bool:
    """Verify a 6-digit TOTP code within ±window time steps."""
    clean = (code or "").strip().replace(" ", "")
    if not clean.isdigit() or len(clean) != 6 or not secret_b32:
        return False
    now = int(time.time())
    for offset in range(-window, window + 1):
        expected = compute_totp(secret_b32, for_time=now + offset * step, step=step)
        if hmac.compare_digest(clean, expected):
            return True
    return False


def build_otpauth_uri(secret_b32: str, *, account: str = "admin", issuer: str = "MuseWorkspaceMCP") -> str:
    label = quote(f"{issuer}:{account}")
    return f"otpauth://totp/{label}?secret={secret_b32}&issuer={quote(issuer)}&digits=6&period=30"


def verify_pkce(code_verifier: Optional[str], code_challenge: Optional[str], method: Optional[str]) -> bool:
    if not code_challenge:
        return True
    if not code_verifier:
        return False
    m = (method or "plain").upper()
    if m == "S256":
        digest = hashlib.sha256(code_verifier.encode("ascii")).digest()
        computed = base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")
        return hmac.compare_digest(computed, code_challenge)
    if m == "PLAIN":
        return hmac.compare_digest(code_verifier, code_challenge)
    return False


@dataclass
class AuthCodeRecord:
    client_id: str
    redirect_uri: str
    code_challenge: Optional[str]
    code_challenge_method: Optional[str]
    expires_at: float


@dataclass
class OAuthStateStore:
    signing_secret: str = field(default_factory=lambda: secrets.token_hex(32))
    clients: dict[str, dict] = field(default_factory=dict)
    auth_codes: dict[str, AuthCodeRecord] = field(default_factory=dict)
    failed_attempts: dict[str, list[float]] = field(default_factory=dict)

    MAX_FAILS: int = 5
    LOCKOUT_WINDOW_S: float = 300.0

    def is_rate_limited(self, client_ip: str) -> bool:
        now = time.time()
        recent = [t for t in self.failed_attempts.get(client_ip, []) if now - t < self.LOCKOUT_WINDOW_S]
        self.failed_attempts[client_ip] = recent
        return len(recent) >= self.MAX_FAILS

    def record_failure(self, client_ip: str) -> None:
        self.failed_attempts.setdefault(client_ip, []).append(time.time())

    def clear_failures(self, client_ip: str) -> None:
        self.failed_attempts.pop(client_ip, None)

    def register_client(self, payload: dict) -> dict:
        client_id = f"mcp_client_{secrets.token_hex(12)}"
        redirect_uris = payload.get("redirect_uris") or []
        record = {
            "client_id": client_id,
            "client_name": payload.get("client_name") or "Remote MCP Client",
            "redirect_uris": redirect_uris,
            "grant_types": payload.get("grant_types") or ["authorization_code", "refresh_token"],
            "response_types": payload.get("response_types") or ["code"],
            "token_endpoint_auth_method": payload.get("token_endpoint_auth_method") or "none",
        }
        self.clients[client_id] = record
        return record

    def issue_code(
        self,
        *,
        client_id: str,
        redirect_uri: str,
        code_challenge: Optional[str],
        code_challenge_method: Optional[str],
        ttl_s: float = 300.0,
    ) -> str:
        code = secrets.token_urlsafe(32)
        self.auth_codes[code] = AuthCodeRecord(
            client_id=client_id,
            redirect_uri=redirect_uri,
            code_challenge=code_challenge,
            code_challenge_method=code_challenge_method,
            expires_at=time.time() + ttl_s,
        )
        return code

    def consume_code(
        self,
        *,
        code: str,
        redirect_uri: Optional[str],
        code_verifier: Optional[str],
    ) -> Optional[AuthCodeRecord]:
        rec = self.auth_codes.pop(code, None)
        if rec is None or time.time() > rec.expires_at:
            return None
        if redirect_uri and rec.redirect_uri and redirect_uri != rec.redirect_uri:
            return None
        if not verify_pkce(code_verifier, rec.code_challenge, rec.code_challenge_method):
            return None
        return rec

    def _mint_signed_token(self, *, subject: str, ttl_s: int, token_type: str) -> str:
        payload = {
            "sub": subject,
            "typ": token_type,
            "exp": int(time.time()) + ttl_s,
            "jti": secrets.token_hex(8),
        }
        raw = base64.urlsafe_b64encode(json.dumps(payload, separators=(",", ":")).encode("utf-8")).decode("ascii").rstrip("=")
        sig = hmac.new(self.signing_secret.encode("utf-8"), raw.encode("ascii"), hashlib.sha256).hexdigest()
        return f"{raw}.{sig}"

    def _verify_signed_token(self, token: str, *, expected_type: str) -> Optional[dict]:
        if not token or "." not in token:
            return None
        raw, _, sig = token.partition(".")
        expected_sig = hmac.new(self.signing_secret.encode("utf-8"), raw.encode("ascii"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig, expected_sig):
            return None
        pad_len = (-len(raw)) % 4
        try:
            payload = json.loads(base64.urlsafe_b64decode(raw + ("=" * pad_len)).decode("utf-8"))
        except Exception:
            return None
        if int(payload.get("exp", 0)) < int(time.time()):
            return None
        tok_type = payload.get("typ")
        if tok_type is not None and tok_type != expected_type:
            return None
        return payload

    def mint_access_token(self, *, subject: str = "muse-user", ttl_s: int = 86400) -> str:
        return self._mint_signed_token(subject=subject, ttl_s=ttl_s, token_type="access")

    def verify_access_token(self, token: str) -> Optional[dict]:
        return self._verify_signed_token(token, expected_type="access")

    def mint_refresh_token(self, *, subject: str = "muse-user", ttl_s: int = 2592000) -> str:
        return self._mint_signed_token(subject=subject, ttl_s=ttl_s, token_type="refresh")

    def verify_refresh_token(self, token: str) -> Optional[dict]:
        return self._verify_signed_token(token, expected_type="refresh")

"""Print TOTP setup secret & otpauth:// URI for Google Authenticator / 1Password / Authy."""
from __future__ import annotations

from mcp_server.auth import build_otpauth_uri, compute_totp, generate_totp_secret
from mcp_server.config import MCP_ISSUER_NAME, MCP_TOTP_SECRET


def main() -> None:
    secret = MCP_TOTP_SECRET or generate_totp_secret()
    uri = build_otpauth_uri(secret, account="muse-mcp", issuer=MCP_ISSUER_NAME)
    current_code = compute_totp(secret)
    print("=== Muse Workspace MCP — 6-Digit Authenticator Setup ===")
    print(f"TOTP Secret (Base32) : {secret}")
    print(f"otpauth:// URI       : {uri}")
    print(f"Current 6-digit code : {current_code}")
    if not MCP_TOTP_SECRET:
        print("\nNote: MCP_TOTP_SECRET is not set in .env yet. Add:")
        print(f"MCP_TOTP_SECRET={secret}")


if __name__ == "__main__":
    main()

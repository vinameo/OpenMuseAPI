"""Configuration for the configurable Workspace MCP Server."""
from __future__ import annotations

import os
from pathlib import Path

from server.config import BASE_DIR, _load_dotenv

_load_dotenv(BASE_DIR / ".env")


def _split_csv(raw: str) -> list[str]:
    return [item.strip() for item in raw.split(",") if item.strip()]


MCP_HOST: str = os.environ.get("MCP_HOST", "127.0.0.1")
MCP_PORT: int = int(os.environ.get("MCP_PORT", "8780"))
MCP_PUBLIC_URL: str = os.environ.get("MCP_PUBLIC_URL", "").strip().rstrip("/")

# Authentication: Password + 6-digit Authenticator TOTP
MCP_PASSWORD: str = os.environ.get("MCP_PASSWORD", "").strip()
MCP_TOTP_SECRET: str = os.environ.get("MCP_TOTP_SECRET", "").strip().replace(" ", "").upper()
MCP_TOKEN_SECRET: str = os.environ.get("MCP_TOKEN_SECRET", "").strip()
MCP_TOKEN_TTL_S: int = max(300, int(os.environ.get("MCP_TOKEN_TTL_S", "86400")))
MCP_REFRESH_TOKEN_TTL_S: int = max(3600, int(os.environ.get("MCP_REFRESH_TOKEN_TTL_S", "2592000")))
MCP_ISSUER_NAME: str = os.environ.get("MCP_ISSUER_NAME", "MuseWorkspaceMCP")

# Sandbox: Allowed directories, tools, and commands
DEFAULT_ALL_TOOLS = "list_dir,read_file,search_files,write_file,edit_file,run_command"


def get_allowed_roots() -> list[Path]:
    raw = os.environ.get("MCP_ALLOWED_ROOTS", str(BASE_DIR))
    roots: list[Path] = []
    for p in _split_csv(raw):
        roots.append(Path(p).expanduser().resolve())
    return roots


def get_allowed_tools() -> set[str]:
    raw = os.environ.get("MCP_ALLOWED_TOOLS", DEFAULT_ALL_TOOLS)
    return set(_split_csv(raw))


def get_allowed_commands() -> set[str]:
    raw = os.environ.get(
        "MCP_ALLOWED_COMMANDS",
        "ls,cat,head,tail,wc,find,rg,grep,git,python3,pytest,node,npm,pwd",
    )
    return set(_split_csv(raw))

"""Sandboxed Workspace MCP Tools controlled by MCP_ALLOWED_ROOTS, MCP_ALLOWED_TOOLS, and MCP_ALLOWED_COMMANDS."""
from __future__ import annotations

import fnmatch
import os
import re
import shlex
import subprocess
from pathlib import Path
from typing import Any

from mcp_server.config import get_allowed_commands, get_allowed_roots, get_allowed_tools

MAX_READ_CHARS = 48_000
MAX_CMD_OUTPUT_CHARS = 24_000
CMD_TIMEOUT_S = 30


class SandboxError(ValueError):
    """Raised when a path, tool, or command violates sandbox policy."""


def resolve_allowed_path(raw_path: str) -> Path:
    if not raw_path or not isinstance(raw_path, str):
        raise SandboxError("Path is required")
    roots = get_allowed_roots()
    if not roots:
        raise SandboxError("No MCP_ALLOWED_ROOTS configured")
    candidate = Path(raw_path).expanduser().resolve()
    for root in roots:
        if candidate.is_relative_to(root):
            return candidate
    raise SandboxError(f"Access denied: '{candidate}' is outside MCP_ALLOWED_ROOTS")


def _tool_list_dir(args: dict[str, Any]) -> str:
    raw_path = args.get("path") or str(get_allowed_roots()[0])
    max_entries = max(1, min(500, int(args.get("max_entries", 200))))
    target = resolve_allowed_path(raw_path)
    if not target.exists():
        raise SandboxError(f"Directory does not exist: {target}")
    if not target.is_dir():
        raise SandboxError(f"Not a directory: {target}")

    entries = sorted(target.iterdir(), key=lambda p: (not p.is_dir(), p.name.lower()))
    lines: list[str] = []
    for item in entries[:max_entries]:
        suffix = "/" if item.is_dir() else f" ({item.stat().st_size} B)"
        lines.append(f"{item.name}{suffix}")
    if len(entries) > max_entries:
        lines.append(f"... ({len(entries) - max_entries} more entries truncated)")
    return "\n".join(lines) if lines else "(empty directory)"


def _tool_read_file(args: dict[str, Any]) -> str:
    target = resolve_allowed_path(args.get("path", ""))
    if not target.exists() or not target.is_file():
        raise SandboxError(f"File not found: {target}")
    start_line = max(1, int(args.get("start_line", 1)))
    end_line = max(start_line, int(args.get("end_line", start_line + 399)))

    raw_text = target.read_text(encoding="utf-8", errors="replace")
    all_lines = raw_text.splitlines()
    selected = all_lines[start_line - 1:end_line]
    numbered = [f"{start_line + idx}: {line}" for idx, line in enumerate(selected)]
    out = "\n".join(numbered)
    if len(out) > MAX_READ_CHARS:
        out = out[:MAX_READ_CHARS] + "\n... (output truncated)"
    return f"File: {target} (lines {start_line}-{min(end_line, len(all_lines))} of {len(all_lines)})\n{out}"


def _tool_search_files(args: dict[str, Any]) -> str:
    raw_path = args.get("path") or str(get_allowed_roots()[0])
    pattern = str(args.get("pattern") or "")
    file_glob = str(args.get("glob") or "*")
    max_results = max(1, min(200, int(args.get("max_results", 80))))
    if not pattern:
        raise SandboxError("Search pattern is required")

    root = resolve_allowed_path(raw_path)
    if not root.exists():
        raise SandboxError(f"Path does not exist: {root}")

    try:
        regex = re.compile(pattern)
    except re.error as exc:
        raise SandboxError(f"Invalid regex pattern: {exc}") from exc

    matches: list[str] = []
    skip_dirs = {".git", "node_modules", ".venv", "venv", "__pycache__", ".pytest_cache"}

    files_to_scan = [root] if root.is_file() else []
    if root.is_dir():
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = [d for d in dirnames if d not in skip_dirs]
            for fname in filenames:
                if fnmatch.fnmatch(fname, file_glob):
                    files_to_scan.append(Path(dirpath) / fname)

    for fpath in files_to_scan:
        try:
            resolved = fpath.resolve()
            if not any(resolved.is_relative_to(r) for r in get_allowed_roots()):
                continue
            if resolved.stat().st_size > 1_000_000:
                continue
            text = resolved.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        for lineno, line in enumerate(text.splitlines(), start=1):
            if regex.search(line):
                matches.append(f"{resolved}:{lineno}: {line[:200]}")
                if len(matches) >= max_results:
                    return "\n".join(matches) + "\n... (max_results reached)"
    return "\n".join(matches) if matches else "No matches found."


def _tool_write_file(args: dict[str, Any]) -> str:
    target = resolve_allowed_path(args.get("path", ""))
    content = args.get("content")
    if not isinstance(content, str):
        raise SandboxError("content must be a string")
    overwrite = bool(args.get("overwrite", True))
    if target.exists() and not overwrite:
        raise SandboxError(f"File already exists and overwrite=false: {target}")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")
    return f"Wrote {len(content)} chars to {target}"


def _tool_edit_file(args: dict[str, Any]) -> str:
    target = resolve_allowed_path(args.get("path", ""))
    old_text = args.get("target")
    new_text = args.get("replacement")
    if not isinstance(old_text, str) or not isinstance(new_text, str):
        raise SandboxError("target and replacement must be strings")
    if not target.exists() or not target.is_file():
        raise SandboxError(f"File not found: {target}")
    current = target.read_text(encoding="utf-8")
    count = current.count(old_text)
    if count == 0:
        raise SandboxError("target text not found in file")
    if count > 1:
        raise SandboxError(f"target text matched {count} times; provide more context to make it unique")
    target.write_text(current.replace(old_text, new_text, 1), encoding="utf-8")
    return f"Updated {target}"


def _tool_run_command(args: dict[str, Any]) -> str:
    command = str(args.get("command") or "").strip()
    if not command:
        raise SandboxError("command is required")

    raw_cwd = args.get("cwd") or str(get_allowed_roots()[0])
    cwd = resolve_allowed_path(raw_cwd)
    if not cwd.is_dir():
        raise SandboxError(f"cwd is not a directory: {cwd}")

    try:
        argv = shlex.split(command)
    except ValueError as exc:
        raise SandboxError(f"Invalid command syntax: {exc}") from exc
    if not argv:
        raise SandboxError("Empty command")

    exe = argv[0]
    if "/" in exe or "\\" in exe:
        raise SandboxError("Direct path executables are not allowed; use command name from MCP_ALLOWED_COMMANDS")

    allowed = get_allowed_commands()
    if exe not in allowed:
        raise SandboxError(f"Command '{exe}' is not in MCP_ALLOWED_COMMANDS ({sorted(allowed)})")

    proc = subprocess.run(
        argv,
        shell=False,
        cwd=str(cwd),
        capture_output=True,
        text=True,
        timeout=CMD_TIMEOUT_S,
    )
    out = f"exit_code={proc.returncode}\n"
    if proc.stdout:
        out += f"--- stdout ---\n{proc.stdout}\n"
    if proc.stderr:
        out += f"--- stderr ---\n{proc.stderr}\n"
    if len(out) > MAX_CMD_OUTPUT_CHARS:
        out = out[:MAX_CMD_OUTPUT_CHARS] + "\n... (output truncated)"
    return out.strip()


ALL_TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "list_dir",
        "description": "List files and subdirectories inside an allowed directory.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Directory path (defaults to first allowed root)"},
                "max_entries": {"type": "integer", "description": "Max entries to return (default 200)"},
            },
        },
    },
    {
        "name": "read_file",
        "description": "Read a text file inside an allowed directory with line numbers.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "File path to read"},
                "start_line": {"type": "integer", "description": "1-based start line (default 1)"},
                "end_line": {"type": "integer", "description": "1-based end line (default start_line+399)"},
            },
            "required": ["path"],
        },
    },
    {
        "name": "search_files",
        "description": "Search regex pattern across files in an allowed directory.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Root path to search"},
                "pattern": {"type": "string", "description": "Regex pattern to search"},
                "glob": {"type": "string", "description": "Filename glob filter (default '*')"},
                "max_results": {"type": "integer", "description": "Max matches (default 80)"},
            },
            "required": ["pattern"],
        },
    },
    {
        "name": "write_file",
        "description": "Create or overwrite a file inside an allowed directory.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {"type": "string"},
                "content": {"type": "string"},
                "overwrite": {"type": "boolean"},
            },
            "required": ["path", "content"],
        },
    },
    {
        "name": "edit_file",
        "description": "Replace a unique target string in a file inside an allowed directory.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {"type": "string"},
                "target": {"type": "string"},
                "replacement": {"type": "string"},
            },
            "required": ["path", "target", "replacement"],
        },
    },
    {
        "name": "run_command",
        "description": "Run an allowed command (from MCP_ALLOWED_COMMANDS) inside an allowed directory without shell.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "Command string, e.g. 'git status'"},
                "cwd": {"type": "string", "description": "Working directory inside allowed roots"},
            },
            "required": ["command"],
        },
    },
]

_TOOL_HANDLERS = {
    "list_dir": _tool_list_dir,
    "read_file": _tool_read_file,
    "search_files": _tool_search_files,
    "write_file": _tool_write_file,
    "edit_file": _tool_edit_file,
    "run_command": _tool_run_command,
}


def get_enabled_tool_definitions() -> list[dict[str, Any]]:
    allowed = get_allowed_tools()
    return [tool for tool in ALL_TOOL_DEFINITIONS if tool["name"] in allowed]


def execute_mcp_tool(name: str, arguments: dict[str, Any] | None) -> tuple[str, bool]:
    """Execute an enabled MCP tool. Returns (text_output, is_error)."""
    allowed = get_allowed_tools()
    if name not in allowed or name not in _TOOL_HANDLERS:
        return f"Tool '{name}' is not enabled in MCP_ALLOWED_TOOLS ({sorted(allowed)})", True
    try:
        result = _TOOL_HANDLERS[name](arguments or {})
        return result, False
    except SandboxError as exc:
        return f"SandboxError: {exc}", True
    except subprocess.TimeoutExpired:
        return f"Command timed out after {CMD_TIMEOUT_S}s", True
    except Exception as exc:
        return f"Error executing '{name}': {exc}", True

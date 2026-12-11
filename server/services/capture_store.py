"""Live capture recorder and decoder for muse.ai requests.

Receives sanitized webRequest / fetch / WebSocket captures from the Chrome extension
when Capture Mode is enabled, redacts sensitive auth headers/tokens, parses JSON/tRPC
payloads, and writes records to `scratch/captures/`.
"""
from __future__ import annotations

import json
import time
import urllib.parse
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from server.config import CAPTURE_DIR

_SENSITIVE_HEADERS = {"cookie", "authorization", "x-csrf-token", "x-hatch-token"}


def _try_json(raw: str) -> Any:
    try:
        return json.loads(raw)
    except Exception:
        return raw


def decode_capture_record(payload: dict[str, Any]) -> dict[str, Any]:
    """Parse raw netlog payload into a safe, human-readable capture dict."""
    url = str(payload.get("url") or "")
    parsed_url = urllib.parse.urlparse(url)
    query = urllib.parse.parse_qs(parsed_url.query)

    raw_headers = payload.get("headers") or {}
    safe_headers = {
        k: v
        for k, v in raw_headers.items()
        if str(k).lower() not in _SENSITIVE_HEADERS
    }

    body_text = payload.get("body")
    decoded_json: Any = None
    kind = str(payload.get("kind") or "other")

    if isinstance(body_text, str) and body_text.strip():
        parsed = _try_json(body_text)
        if isinstance(parsed, (dict, list)):
            decoded_json = parsed
            if kind == "other":
                kind = "trpc" if "/trpc" in parsed_url.path else "json"

    if kind == "other":
        low_path = parsed_url.path.lower()
        if "/trpc" in low_path:
            kind = "trpc"
        elif "upload" in low_path or "fileserver" in low_path:
            kind = "upload"
        elif "chat" in low_path:
            kind = "chat"
        elif "media" in low_path or "image" in low_path:
            kind = "media"

    res_preview = payload.get("responsePreview")
    return {
        "ts": payload.get("ts") or datetime.now(timezone.utc).isoformat(),
        "source": payload.get("source", "webRequest"),
        "kind": kind,
        "method": payload.get("method", "POST"),
        "status_code": payload.get("statusCode"),
        "path": parsed_url.path,
        "host": parsed_url.netloc,
        "query": {k: (v[0] if len(v) == 1 else v) for k, v in query.items()},
        "headers": safe_headers,
        "decoded_json": decoded_json,
        "raw_body_preview": (
            None if decoded_json is not None or not isinstance(body_text, str)
            else body_text[:2000]
        ),
        "response_preview": res_preview[:8000] if isinstance(res_preview, str) else None,
    }


class CaptureStore:
    """Persists decoded capture records to disk and keeps an in-memory tail."""

    def __init__(self, capture_dir: Path | None = None, maxlen: int = 50) -> None:
        self._dir = capture_dir or CAPTURE_DIR
        self._recent: deque[dict[str, Any]] = deque(maxlen=maxlen)
        self._seq = 0

    def record(self, raw_payload: dict[str, Any]) -> dict[str, Any]:
        decoded = decode_capture_record(raw_payload)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._seq += 1
        stamp = int(time.time() * 1000)
        kind = decoded.get("kind", "capture")
        slug = decoded.get("path", "").strip("/").split("/")[-1][:24] or "req"
        slug = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in slug)
        filename = f"{stamp}_{self._seq:04d}_{kind}_{slug}.json"
        out_path = self._dir / filename
        out_path.write_text(
            json.dumps(decoded, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        entry = {
            "file": filename,
            "path": str(out_path),
            **decoded,
        }
        self._recent.appendleft(entry)
        return entry

    def list_recent(self) -> list[dict[str, Any]]:
        return list(self._recent)

    def clear(self) -> int:
        count = len(self._recent)
        self._recent.clear()
        return count


_store: CaptureStore | None = None


def get_capture_store() -> CaptureStore:
    global _store
    if _store is None:
        _store = CaptureStore()
    return _store

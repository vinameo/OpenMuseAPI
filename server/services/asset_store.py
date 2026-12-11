"""AssetStore — persists downloaded/uploaded media under output/assets/."""
from __future__ import annotations

import base64
import hashlib
import mimetypes
import uuid
from pathlib import Path
from typing import Any, Optional

from server.config import ASSETS_DIR
from server.db import crud


def image_dimensions(raw: bytes) -> tuple[Optional[int], Optional[int]]:
    """Inspect PNG, JPEG, or WebP header bytes for width and height."""
    if len(raw) >= 24 and raw[:8] == b"\x89PNG\r\n\x1a\n":
        return int.from_bytes(raw[16:20], "big"), int.from_bytes(raw[20:24], "big")
    if len(raw) >= 4 and raw[:2] == b"\xff\xd8":
        i = 2
        while i + 9 < len(raw):
            if raw[i] != 0xFF:
                break
            marker = raw[i + 1]
            if marker in (0xC0, 0xC1, 0xC2):
                h = int.from_bytes(raw[i + 5 : i + 7], "big")
                w = int.from_bytes(raw[i + 7 : i + 9], "big")
                return w, h
            if marker in (0xD9, 0xDA):
                break
            seg_len = int.from_bytes(raw[i + 2 : i + 4], "big")
            if seg_len < 2:
                break
            i += 2 + seg_len
    if len(raw) >= 30 and raw[:4] == b"RIFF" and raw[8:12] == b"WEBP":
        chunk = raw[12:16]
        if chunk == b"VP8X" and len(raw) >= 30:
            w = 1 + int.from_bytes(raw[24:27], "little")
            h = 1 + int.from_bytes(raw[27:30], "little")
            return w, h
        if chunk == b"VP8 " and len(raw) >= 30 and raw[23:26] == b"\x9d\x01\x2a":
            w = int.from_bytes(raw[26:28], "little") & 0x3FFF
            h = int.from_bytes(raw[28:30], "little") & 0x3FFF
            return w, h
        if chunk == b"VP8L" and len(raw) >= 25 and raw[20] == 0x2F:
            b = int.from_bytes(raw[21:25], "little")
            w = (b & 0x3FFF) + 1
            h = ((b >> 14) & 0x3FFF) + 1
            return w, h
    return None, None


def enrich_asset_metadata(row: dict[str, Any], raw: Optional[bytes] = None) -> dict[str, Any]:
    """Attach byte size, image dimensions, and HTTP URLs to an asset DB record."""
    data = raw
    if data is None and row.get("local_path"):
        path = Path(row["local_path"])
        if path.exists():
            data = path.read_bytes()
    width, height = image_dimensions(data) if data else (None, None)
    size_bytes = len(data) if data is not None else 0
    return {
        **row,
        "size_bytes": size_bytes,
        "width": width,
        "height": height,
        "local_url": f"/api/assets/{row['id']}",
        "delete_url": f"/api/assets/{row['id']}",
    }


class AssetStore:
    """Stores binary assets on disk and tracks metadata in SQLite."""

    def __init__(self, assets_dir: Optional[Path] = None) -> None:
        self._dir = assets_dir or ASSETS_DIR

    async def save_bytes(
        self,
        raw: bytes,
        *,
        kind: str = "generated_image",
        mime_type: str = "image/png",
        thread_id: Optional[str] = None,
        message_id: Optional[str] = None,
        remote_url: Optional[str] = None,
        filename: Optional[str] = None,
    ) -> dict[str, Any]:
        self._dir.mkdir(parents=True, exist_ok=True)
        clean_mime = mime_type.split(";")[0].strip() or "image/png"
        ext = mimetypes.guess_extension(clean_mime) or ".png"
        if ext == ".jpe":
            ext = ".jpg"

        safe_name = Path(filename).name if filename else f"{uuid.uuid4().hex}{ext}"
        out_path = self._dir / safe_name
        out_path.write_bytes(raw)

        digest = hashlib.sha256(raw).hexdigest()
        row = await crud.create_asset(
            kind=kind,
            mime_type=clean_mime,
            local_path=str(out_path),
            sha256=digest,
            thread_id=thread_id,
            message_id=message_id,
            remote_url=remote_url,
        )
        return enrich_asset_metadata(row, raw)

    async def save_base64(
        self,
        b64: str,
        **kwargs: Any,
    ) -> dict[str, Any]:
        raw = base64.b64decode(b64)
        return await self.save_bytes(raw, **kwargs)

    async def delete_asset(self, asset_id: str) -> Optional[dict[str, Any]]:
        """Remove the local file under assets_dir and delete its SQLite record."""
        row = await crud.get_asset(asset_id)
        if not row:
            return None

        file_deleted = False
        local_path = row.get("local_path")
        if local_path:
            target = Path(local_path).resolve()
            base_dir = self._dir.resolve()
            if target.is_relative_to(base_dir) and target.exists():
                target.unlink()
                file_deleted = True

        db_deleted = await crud.delete_asset(asset_id)
        return {
            "ok": True,
            "id": asset_id,
            "file_deleted": file_deleted,
            "db_deleted": db_deleted,
        }


_asset_store: AssetStore | None = None


def get_asset_store() -> AssetStore:
    global _asset_store
    if _asset_store is None:
        _asset_store = AssetStore()
    return _asset_store

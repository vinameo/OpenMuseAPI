"""MuseService — orchestrates chat & image generation turns across Bridge + DB + AssetStore."""
from __future__ import annotations

import base64
import logging
from pathlib import Path
from typing import Any, AsyncIterator, Optional

from fastapi import HTTPException

from server.config import NOISE_FALLBACK_TO_CHROME, USE_NOISE_DIRECT
from server.db import crud
from server.protocol import muse_codec as mc
from server.protocol.noise_client import (
    NoiseAuthError,
    NoiseError,
    NoiseUnsupportedVmError,
    get_noise_manager,
)
from server.services.asset_store import get_asset_store, image_dimensions
from server.services.attachments import enforce_attachment_limits
from server.services.bridge_client import BridgeClient, get_bridge_client
from server.services.event_bus import event_bus
from server.services.thread_manager import get_thread_manager

logger = logging.getLogger(__name__)


class MuseService:
    """High-level service for Chat and Image Generation turns on muse.ai."""

    async def _load_attachments(self, asset_ids: list[str] | None) -> list[dict[str, str]]:
        clean_ids = [aid for aid in (asset_ids or []) if aid]
        if not clean_ids:
            return []
        enforce_attachment_limits(len(clean_ids), 0)

        resolved_paths: list[tuple[str, Path, str]] = []
        total_bytes = 0
        for aid in clean_ids:
            row = await crud.get_asset(aid)
            if not row or not row.get("local_path"):
                raise HTTPException(status_code=404, detail=f"Attachment asset {aid} not found")
            path = Path(row["local_path"])
            if not path.exists():
                raise HTTPException(status_code=404, detail=f"Attachment file missing for {aid}")
            mime = str(row.get("mime_type") or "image/png").split(";")[0].strip().lower()
            if not mime.startswith("image/"):
                raise HTTPException(
                    status_code=400,
                    detail=f"Asset {aid} has unsupported media type '{mime}'; only image files allowed",
                )
            total_bytes += path.stat().st_size
            enforce_attachment_limits(len(clean_ids), total_bytes)
            resolved_paths.append((aid, path, row.get("mime_type") or "image/png"))

        return [
            {
                "assetId": aid,
                "filename": path.name,
                "mimeType": mime_type,
                "base64": base64.b64encode(path.read_bytes()).decode("ascii"),
            }
            for aid, path, mime_type in resolved_paths
        ]

    async def _stream_backend(
        self,
        *,
        client: BridgeClient,
        params: dict[str, Any],
        pinned_profile_id: Optional[str],
        rate_kind: str,
        model_key: str,
        create_image: bool,
    ) -> AsyncIterator[dict[str, Any]]:
        """Execute turn via pure-Python Noise protocol when eligible, with optional Chrome fallback."""
        timeout_s = 180.0 if create_image else 120.0
        noise_candidates = (
            client.select_noise_candidates(
                pinned_profile_id=pinned_profile_id,
                model=model_key,
                rate_kind=rate_kind,
            )
            if USE_NOISE_DIRECT
            else []
        )

        if noise_candidates:
            remaining = client.global_cooldown_remaining()
            if remaining > 0:
                yield {"status": 429, "error": f"GLOBAL_COOLDOWN_ACTIVE ({int(remaining)}s)"}
                return

            noise_mgr = get_noise_manager()
            tried_profiles: set[str] = set()
            last_error_item: dict[str, Any] = {"error": "Noise turn failed"}
            fallback_to_chrome = False

            for _ in range(len(noise_candidates)):
                rem = [
                    s
                    for s in client.select_noise_candidates(
                        pinned_profile_id=pinned_profile_id,
                        model=model_key,
                        rate_kind=rate_kind,
                    )
                    if s.get("profile_id") not in tried_profiles
                ]
                if not rem:
                    break
                session = rem[0]
                profile_id = str(session["profile_id"])
                tried_profiles.add(profile_id)

                guard = client.guard_for(profile_id, rate_kind)
                guard.reserve()
                acquired = False
                has_emitted = False
                failed_before_output = False

                try:
                    await guard.acquire()
                    acquired = True
                    client.bump_request_count(profile_id)
                    async for ev in noise_mgr.execute_turn(
                        profile_id=profile_id,
                        prompt=params["prompt"],
                        session_id=params.get("sessionId"),
                        create_image=create_image,
                        attachments=params.get("attachments"),
                        timeout=timeout_s,
                    ):
                        if ev.get("event") == "delta":
                            has_emitted = True
                            yield {"profile_id": profile_id, "chunk": ev["delta"]}
                        elif ev.get("done"):
                            yield {"profile_id": profile_id, "done": True, "data": ev.get("data") or {}}
                    return
                except NoiseUnsupportedVmError as exc:
                    logger.info("Profile %s requires browser (%s); falling back to Chrome runner", profile_id, exc)
                    fallback_to_chrome = True
                    last_error_item = {"status": exc.status, "error_code": exc.error_code, "error": str(exc), "profile_id": profile_id}
                    break
                except NoiseError as exc:
                    if isinstance(exc, NoiseAuthError):
                        await noise_mgr.invalidate(profile_id)
                    err_item = {
                        "status": exc.status,
                        "error_code": exc.error_code,
                        "error": str(exc),
                        "profile_id": profile_id,
                    }
                    client.record_profile_error(profile_id, err_item, model_key, rate_kind=rate_kind)
                    last_error_item = err_item

                    has_next = any(
                        s.get("profile_id") not in tried_profiles
                        for s in client.select_noise_candidates(
                            pinned_profile_id=pinned_profile_id,
                            model=model_key,
                            rate_kind=rate_kind,
                        )
                    )
                    if not pinned_profile_id and not has_emitted and client.should_failover_result(err_item) and has_next:
                        failed_before_output = True
                        await event_bus.emit("profile_failover", {
                            "from_profile_id": profile_id,
                            "model": model_key,
                            "reason": str(exc)[:200],
                        })
                    elif not has_emitted and NOISE_FALLBACK_TO_CHROME and client.connected and not isinstance(exc, NoiseAuthError) and exc.status != 429:
                        logger.warning("Noise failed before output for %s (%s); falling back to Chrome runner", profile_id, exc)
                        fallback_to_chrome = True
                    else:
                        if not has_emitted and client.all_profiles_exhausted(model_key, rate_kind=rate_kind):
                            yield client.exhausted_error(model_key, pinned_profile_id=pinned_profile_id)
                            return
                        yield err_item
                        return
                except Exception as exc:
                    err_item = {"status": 502, "error": f"Noise unexpected error: {exc}", "profile_id": profile_id}
                    client.record_profile_error(profile_id, err_item, model_key, rate_kind=rate_kind)
                    last_error_item = err_item
                    if not has_emitted and NOISE_FALLBACK_TO_CHROME and client.connected:
                        logger.warning("Noise unexpected error for %s (%s); falling back to Chrome runner", profile_id, exc)
                        fallback_to_chrome = True
                    else:
                        yield err_item
                        return
                finally:
                    if acquired:
                        guard.release()
                    guard.unreserve()

                if not failed_before_output:
                    break

            if not fallback_to_chrome:
                if client.all_profiles_exhausted(model_key, rate_kind=rate_kind):
                    yield client.exhausted_error(model_key, pinned_profile_id=pinned_profile_id)
                else:
                    yield last_error_item
                return

        async for item in client.stream_command(
            params,
            method="run_turn",
            timeout_per_chunk=timeout_s,
            pinned_profile_id=pinned_profile_id,
            rate_kind=rate_kind,
            model=model_key,
        ):
            yield item

    async def stream_turn(
        self,
        *,
        prompt: str,
        thread_mode: Optional[str] = None,
        thread_id: Optional[str] = None,
        model: Optional[str] = None,
        create_image: bool = False,
        aspect_ratio: Optional[str] = None,
        image_quality: Optional[str] = None,
        attachment_asset_ids: Optional[list[str]] = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Execute a turn on muse.ai and yield incremental delta events followed by a final result."""
        model_info = mc.resolve_model(model)
        ratio = mc.resolve_aspect_ratio(aspect_ratio)
        quality_info = mc.resolve_image_quality(image_quality)
        formatted_prompt = mc.build_muse_image_prompt(
            prompt,
            aspect_ratio=ratio,
            create_image=create_image,
        )

        tm = get_thread_manager()
        thread = await tm.prepare_thread(
            thread_mode=thread_mode,
            thread_id=thread_id,
            model=model_info["key"],
            aspect_ratio=ratio,
            title=prompt[:80],
        )
        tid = thread["id"]
        pinned_profile_id = thread.get("profile_id")
        existing_sid = thread.get("muse_session_id")

        attachments = await self._load_attachments(attachment_asset_ids)
        await crud.add_message(
            thread_id=tid,
            role="user",
            content=formatted_prompt,
            model=model_info["key"],
            attachments=attachment_asset_ids,
        )

        client = get_bridge_client()
        params = {
            "prompt": formatted_prompt,
            "rawPrompt": prompt,
            "sessionId": existing_sid,
            "newChat": not bool(existing_sid),
            "modelKey": model_info["key"],
            "createImage": bool(create_image),
            "aspectRatio": ratio,
            "preferLightboxRaw": bool(quality_info.get("prefer_lightbox_raw", True)),
            "attachments": attachments,
        }

        rate_kind = "image" if create_image else "chat"
        final_data: dict[str, Any] = {}
        streamed_text = ""
        used_profile_id = pinned_profile_id

        async for item in self._stream_backend(
            client=client,
            params=params,
            pinned_profile_id=pinned_profile_id,
            rate_kind=rate_kind,
            model_key=model_info["key"],
            create_image=create_image,
        ):
            if item.get("profile_id"):
                used_profile_id = item["profile_id"]
            if item.get("error"):
                status = item.get("status") or 502
                logger.error(
                    "Muse turn failed (status=%s, thread=%s, profile=%s, code=%s): %s",
                    status,
                    tid,
                    used_profile_id,
                    item.get("error_code"),
                    item["error"],
                )
                yield {
                    "event": "error",
                    "status": status,
                    "error_code": item.get("error_code"),
                    "stop_recommended": bool(item.get("stop_recommended")),
                    "profiles_checked": item.get("profiles_checked"),
                    "model": item.get("model") or model_info["key"],
                    "error": item["error"],
                    "thread_id": tid,
                }
                return
            if "chunk" in item:
                delta = str(item["chunk"] or "")
                if delta:
                    streamed_text += delta
                    yield {"event": "delta", "delta": delta, "thread_id": tid}
                continue
            if item.get("done"):
                final_data = item.get("data") or {}

        remote_sid = final_data.get("sessionId") or existing_sid
        last_msg_id = final_data.get("messageId")
        final_text = (final_data.get("text") or streamed_text or "").strip()

        await tm.bind_remote_state(
            tid,
            profile_id=used_profile_id,
            muse_session_id=remote_sid,
            last_message_id=last_msg_id,
        )

        presentation_imgs = final_data.get("presentationImages") or []
        msg = await crud.add_message(
            thread_id=tid,
            role="assistant",
            content=final_text,
            model=final_data.get("model") or model_info["key"],
            raw_metadata={
                "muse_session_id": remote_sid,
                "message_id": last_msg_id,
                "presentation_images": presentation_imgs,
            },
        )

        # Save all extracted images locally BEFORE any ephemeral remote deletion!
        store = get_asset_store()
        saved_assets: list[dict[str, Any]] = []
        raw_images = final_data.get("images") or []
        for idx, img_item in enumerate(raw_images):
            b64 = img_item.get("base64")
            if not b64:
                continue
            raw_bytes = base64.b64decode(b64)
            width, height = image_dimensions(raw_bytes)
            if not raw_bytes or (width == 0 or height == 0):
                continue
            mime = str(img_item.get("mimeType") or "image/webp").split(";")[0].strip()
            pres_meta = presentation_imgs[idx] if idx < len(presentation_imgs) else {}
            remote_url = (
                (pres_meta.get("variants") or {}).get("original")
                or pres_meta.get("path")
                or img_item.get("src")
            )
            saved = await store.save_bytes(
                raw_bytes,
                kind="generated_image",
                mime_type=mime,
                thread_id=tid,
                message_id=msg["id"],
                remote_url=remote_url,
            )
            saved["image_quality"] = img_item.get("quality") or quality_info["key"]
            saved_assets.append(saved)

        remote_deleted = await tm.finalize_ephemeral_if_needed(client, tid)

        actual_quality: Optional[str] = None
        if create_image:
            if saved_assets and all(a.get("image_quality") == "thumbnail" for a in saved_assets):
                actual_quality = "thumbnail"
            else:
                actual_quality = quality_info["key"]

        yield {
            "event": "done",
            "thread_id": tid,
            "thread_mode": thread["mode"],
            "remote_deleted": remote_deleted,
            "profile_id": used_profile_id,
            "muse_session_id": remote_sid,
            "model": model_info["key"],
            "remote_model": final_data.get("model") or "Muse Spark",
            "aspect_ratio": ratio if create_image else None,
            "image_quality": actual_quality,
            "requested_image_quality": quality_info["key"] if create_image else None,
            "text": final_text,
            "assets": saved_assets,
        }

    async def run_turn(self, **kwargs: Any) -> dict[str, Any]:
        """Run a non-streaming turn and return the complete result dict."""
        result: dict[str, Any] = {}
        async for ev in self.stream_turn(**kwargs):
            if ev.get("event") == "error":
                status = int(ev.get("status") or 502)
                if ev.get("stop_recommended") or status == 429:
                    raise HTTPException(
                        status_code=429,
                        detail={
                            "error_code": ev.get("error_code") or "QUOTA_EXHAUSTED",
                            "stop_recommended": True,
                            "model": ev.get("model"),
                            "profiles_checked": ev.get("profiles_checked"),
                            "message": ev["error"],
                        },
                    )
                raise HTTPException(status_code=status, detail=ev["error"])
            if ev.get("event") == "done":
                result = ev
        if not result:
            raise HTTPException(status_code=502, detail="Turn produced no completion event")
        return result


_service: MuseService | None = None


def get_muse_service() -> MuseService:
    global _service
    if _service is None:
        _service = MuseService()
    return _service

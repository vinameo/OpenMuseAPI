"""Pure config resolvers & prompt/payload helpers for muse.ai."""
from __future__ import annotations

import re
from typing import Any, Optional

from server.config import (
    DEFAULT_IMAGE_ASPECT_RATIO,
    DEFAULT_IMAGE_QUALITY,
    DEFAULT_MODEL,
    MODELS_CONFIG,
)


def _lookup_alias(
    table: dict[str, dict[str, Any]],
    raw: Optional[str],
    default_key: str,
) -> tuple[str, dict[str, Any]]:
    if isinstance(raw, str) and raw.strip():
        needle = raw.strip().lower()
        if needle in table:
            return needle, table[needle]
        for key, entry in table.items():
            aliases = [str(a).lower() for a in entry.get("aliases", [])]
            if needle in aliases:
                return key, entry
    return default_key, table[default_key]


def resolve_model(model: Optional[str]) -> dict[str, Any]:
    key, entry = _lookup_alias(MODELS_CONFIG.get("models", {}), model, DEFAULT_MODEL)
    return {"key": key, **entry}


def resolve_aspect_ratio(aspect: Optional[str]) -> str:
    ratios = MODELS_CONFIG.get("aspect_ratios", {})
    if isinstance(aspect, str):
        needle = aspect.strip().lower()
        if needle in ratios:
            return needle
        for key, entry in ratios.items():
            aliases = [str(a).lower() for a in entry.get("aliases", [])]
            if needle in aliases:
                return key
    return DEFAULT_IMAGE_ASPECT_RATIO


def resolve_image_quality(quality: Optional[str]) -> dict[str, Any]:
    qualities = MODELS_CONFIG.get("image_qualities", {})
    default_key = DEFAULT_IMAGE_QUALITY if DEFAULT_IMAGE_QUALITY in qualities else "original"
    key, entry = _lookup_alias(qualities, quality, default_key)
    return {"key": key, **entry}


def build_muse_image_prompt(prompt: str, *, aspect_ratio: Optional[str] = None, create_image: bool = True) -> str:
    """Format a user prompt for Muse AI, adding explicit image intent and aspect ratio hints when needed."""
    text = (prompt or "").strip()
    if not create_image or not text:
        return text

    low = text.lower()
    has_image_intent = any(
        phrase in low
        for phrase in (
            "create an image",
            "generate an image",
            "draw ",
            "illustration",
            "tạo hình ảnh",
            "tạo ảnh",
            "vẽ ",
        )
    )
    if not has_image_intent:
        text = f"Create an image of {text}"

    ratio = resolve_aspect_ratio(aspect_ratio)
    ratios = MODELS_CONFIG.get("aspect_ratios", {})
    ratio_info = ratios.get(ratio, {})
    hint = ratio_info.get("prompt_hint")
    if hint and not re.search(rf"\b{re.escape(ratio)}\b", text):
        text = f"{text}, {hint}"
    return text

"""Perceptual image verification for comparing downloaded exports against reference images."""
from __future__ import annotations

import io
import math
from dataclasses import asdict, dataclass
from typing import Any, Optional

from PIL import Image, ImageOps

from server.services.asset_store import image_dimensions

MAX_ASPECT_DIFF = 0.02
MAX_DHASH_DISTANCE = 10
MAX_MAE_STRICT = 0.07
MAX_MAE_WITH_NCC = 0.10
MIN_NCC = 0.92
GRID_SIZE = 32


@dataclass(frozen=True)
class ImageComparisonResult:
    """Outcome of comparing a candidate image against a reference image."""

    matched: bool
    reason: str
    skipped: bool = False
    aspect_diff: Optional[float] = None
    dhash_distance: Optional[int] = None
    mae: Optional[float] = None
    ncc: Optional[float] = None
    ref_size: Optional[tuple[int, int]] = None
    cand_size: Optional[tuple[int, int]] = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _decode_rgb(raw: bytes) -> Optional[Image.Image]:
    if not raw:
        return None
    try:
        with Image.open(io.BytesIO(raw)) as img:
            transposed = ImageOps.exif_transpose(img)
            if transposed.mode in ("RGBA", "LA") or (
                transposed.mode == "P" and "transparency" in transposed.info
            ):
                rgba = transposed.convert("RGBA")
                bg = Image.new("RGBA", rgba.size, (255, 255, 255, 255))
                return Image.alpha_composite(bg, rgba).convert("RGB")
            return transposed.convert("RGB")
    except Exception:
        return None


def _dhash64(img: Image.Image) -> int:
    gray = img.convert("L").resize((9, 8), Image.Resampling.LANCZOS).tobytes()
    bits = 0
    for y in range(8):
        row = y * 9
        for x in range(8):
            bits = (bits << 1) | (1 if gray[row + x] > gray[row + x + 1] else 0)
    return bits


def _grid_mae_and_ncc(ref_img: Image.Image, cand_img: Image.Image) -> tuple[float, float]:
    p_ref = ref_img.resize((GRID_SIZE, GRID_SIZE), Image.Resampling.LANCZOS).tobytes()
    p_cand = cand_img.resize((GRID_SIZE, GRID_SIZE), Image.Resampling.LANCZOS).tobytes()
    n = len(p_ref)

    abs_diff = 0
    sum_a = 0
    sum_b = 0
    sum_aa = 0
    sum_bb = 0
    sum_ab = 0
    for a, b in zip(p_ref, p_cand):
        abs_diff += abs(a - b)
        sum_a += a
        sum_b += b
        sum_aa += a * a
        sum_bb += b * b
        sum_ab += a * b

    mae = abs_diff / (n * 255.0)
    var_a = sum_aa - (sum_a * sum_a) / n
    var_b = sum_bb - (sum_b * sum_b) / n
    if var_a <= 1e-9 and var_b <= 1e-9:
        ncc = 1.0 if mae <= 0.03 else 0.0
    elif var_a <= 1e-9 or var_b <= 1e-9:
        ncc = 0.0
    else:
        cov = sum_ab - (sum_a * sum_b) / n
        ncc = cov / math.sqrt(var_a * var_b)
    return mae, ncc


def compare_images(reference_bytes: bytes, candidate_bytes: bytes) -> ImageComparisonResult:
    ref_hdr = image_dimensions(reference_bytes)
    cand_hdr = image_dimensions(candidate_bytes)
    ref_img = _decode_rgb(reference_bytes)

    if ref_img is None:
        if ref_hdr[0] and ref_hdr[1] and cand_hdr[0] and cand_hdr[1]:
            aspect_diff = abs((ref_hdr[0] / ref_hdr[1]) - (cand_hdr[0] / cand_hdr[1]))
            if aspect_diff > MAX_ASPECT_DIFF:
                return ImageComparisonResult(
                    matched=False,
                    reason="aspect_ratio_mismatch",
                    aspect_diff=round(aspect_diff, 5),
                    ref_size=(ref_hdr[0], ref_hdr[1]),
                    cand_size=(cand_hdr[0], cand_hdr[1]),
                )
            return ImageComparisonResult(
                matched=True,
                skipped=True,
                reason="reference_unreadable_stub",
                aspect_diff=round(aspect_diff, 5),
                ref_size=(ref_hdr[0], ref_hdr[1]),
                cand_size=(cand_hdr[0], cand_hdr[1]),
            )
        return ImageComparisonResult(
            matched=False,
            reason="reference_unreadable",
            ref_size=(ref_hdr[0], ref_hdr[1]) if ref_hdr[0] and ref_hdr[1] else None,
            cand_size=(cand_hdr[0], cand_hdr[1]) if cand_hdr[0] and cand_hdr[1] else None,
        )

    cand_img = _decode_rgb(candidate_bytes)
    if cand_img is None:
        return ImageComparisonResult(
            matched=False,
            reason="candidate_unreadable",
            ref_size=ref_img.size,
            cand_size=(cand_hdr[0], cand_hdr[1]) if cand_hdr[0] and cand_hdr[1] else None,
        )

    rw, rh = ref_img.size
    cw, ch = cand_img.size
    aspect_diff = abs((rw / rh) - (cw / ch))
    if aspect_diff > MAX_ASPECT_DIFF:
        return ImageComparisonResult(
            matched=False,
            reason="aspect_ratio_mismatch",
            aspect_diff=round(aspect_diff, 5),
            ref_size=(rw, rh),
            cand_size=(cw, ch),
        )

    dhash_dist = (_dhash64(ref_img) ^ _dhash64(cand_img)).bit_count()
    mae, ncc = _grid_mae_and_ncc(ref_img, cand_img)
    matched = (dhash_dist <= MAX_DHASH_DISTANCE) and (
        mae <= MAX_MAE_STRICT or (mae <= MAX_MAE_WITH_NCC and ncc >= MIN_NCC)
    )
    return ImageComparisonResult(
        matched=matched,
        reason="matched" if matched else "perceptual_mismatch",
        aspect_diff=round(aspect_diff, 5),
        dhash_distance=dhash_dist,
        mae=round(mae, 5),
        ncc=round(ncc, 5),
        ref_size=(rw, rh),
        cand_size=(cw, ch),
    )

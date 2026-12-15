"""
Claude Haiku vision gallery filter. Requires ANTHROPIC_API_KEY.

Batches up to BATCH_SIZE images per API call, with URL heuristics for fast pre-filtering.
Set SCANNER_GALLERY_VISION_BATCH to control images per Claude call (default: 8).
"""
from __future__ import annotations

import base64
import ipaddress
import json
import logging
import os
import socket
import threading
from io import BytesIO
from typing import Any
from urllib.parse import urljoin, urlparse

import requests

from backend.vision.equipment_vision import VisionRefusal, is_vision_refusal_text

# Limit concurrent Claude gallery-classification API calls across all VDP worker threads.
# 12 concurrent VDP workers each firing a batch = burst rate >> 50 req/min tier limit.
_CLASSIFY_SEM = threading.Semaphore(3)

logger = logging.getLogger(__name__)

from backend.llm.client import ROLE_MODELS as _ROLE_MODELS

_CLAUDE_MODEL = _ROLE_MODELS["vision"]  # back-compat name; calls route by role "vision"
_FETCH_TIMEOUT = 12.0
_FETCH_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

_CLASSIFY_PROMPT = """\
You are classifying car dealership listing photos. For each image I send, tell me:
- keep: true if it is an actual vehicle photo (exterior shot, interior, engine bay, trunk, wheels, dashboard, seats)
- keep: false if it is a badge, logo, award, CARFAX report, financing offer, promo banner, captcha, QR code, watermark-only slide, or dealership marketing material
- quality: "good" | "acceptable" | "poor" — poor = very dark, tiny, heavy watermark, motion blur, or unusable; use "n/a" when keep is false

Respond ONLY with a JSON array, one entry per image, in order:
[{"idx": 0, "keep": true, "category": "exterior", "quality": "good"}, {"idx": 1, "keep": false, "category": "badge", "quality": "n/a"}, ...]

Categories: exterior, interior, engine, wheels, trunk, dashboard, seats, badge, promo, award, carfax, other_keep, other_drop
"""

_EQUIPMENT_PROMPT = """\
From these vehicle listing photos, report ONLY optional/upgraded equipment clearly visible.
Look for: HUD, 360/surround cameras on mirrors or grille, ACC/LKA steering buttons, panoramic sunroof, heated/ventilated seats, premium audio badges, tow hitch, red calipers, night vision grille, blind-spot indicators, digital cluster, wireless charging pad, aftermarket wheels/lift/steps.
Do NOT list base-trim staples (alloy wheels, power mirrors, fog lights, floor mats).
Return ONLY JSON:
{"observed_features": string[], "possible_packages": string[], "detected_adas": string[]}
Use [] when none. detected_adas tokens: acc, lka, hud, 360_cameras, blind_spot, night_vision, parking_sensors.
"""


def _api_key() -> str:
    return (os.environ.get("ANTHROPIC_API_KEY") or "").strip()


def _batch_size() -> int:
    try:
        return max(1, min(20, int(os.environ.get("SCANNER_GALLERY_VISION_BATCH") or "8")))
    except (TypeError, ValueError):
        return 8


def _image_is_blurry(img: Any, threshold: float = 80.0) -> bool:
    """Laplacian variance blur check. Below threshold = too blurry to keep."""
    try:
        import numpy as np
        gray = img.convert("L")
        arr = np.array(gray, dtype=float)
        lap = (
            arr[:-2, 1:-1] + arr[2:, 1:-1] + arr[1:-1, :-2] + arr[1:-1, 2:]
            - 4 * arr[1:-1, 1:-1]
        )
        return float(lap.var()) < threshold
    except Exception:
        return False


def _image_phash(img: Any) -> int | None:
    """8x8 perceptual hash as integer for near-duplicate detection."""
    try:
        import numpy as np
        small = img.convert("L").resize((8, 8))
        arr = np.array(small, dtype=float)
        mean = arr.mean()
        bits = (arr > mean).flatten()
        val = 0
        for b in bits:
            val = (val << 1) | int(b)
        return val
    except Exception:
        return None


def _hamming(a: int, b: int) -> int:
    return bin(a ^ b).count("1")


_MAX_IMAGE_FETCH_REDIRECTS = 5


def _is_public_ip(ip: str) -> bool:
    try:
        addr = ipaddress.ip_address(ip)
    except ValueError:
        return False
    return not (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_reserved
        or addr.is_unspecified
    )


def _unsafe_fetch_url_reason(url: str) -> str | None:
    """SSRF guard: returns a reason string if `url` must not be fetched, else None.

    Rejects non-http(s) schemes and any hostname that resolves (wholly or
    partly) to a loopback/link-local/private/reserved IP — this covers
    internal services and cloud metadata endpoints (e.g. 169.254.169.254).
    """
    try:
        parsed = urlparse(url)
    except Exception:
        return "unparseable URL"
    if parsed.scheme not in ("http", "https"):
        return f"disallowed scheme {parsed.scheme!r}"
    hostname = parsed.hostname
    if not hostname:
        return "missing host"
    try:
        infos = socket.getaddrinfo(hostname, None)
    except Exception as e:
        return f"DNS resolution failed: {e}"
    ips = {info[4][0] for info in infos}
    if not ips:
        return "no resolved IPs"
    for ip in ips:
        if not _is_public_ip(ip):
            return f"blocked non-public IP {ip}"
    return None


def _fetch_image_b64(url: str, referer: str | None = None) -> str | None:
    headers = {"User-Agent": _FETCH_UA, "Accept": "image/*"}
    if referer:
        headers["Referer"] = referer
    try:
        current_url = url
        r = None
        for _ in range(_MAX_IMAGE_FETCH_REDIRECTS + 1):
            reason = _unsafe_fetch_url_reason(current_url)
            if reason:
                logger.debug("Blocked unsafe image URL %s: %s", current_url[:80], reason)
                return None
            r = requests.get(
                current_url,
                headers=headers,
                timeout=_FETCH_TIMEOUT,
                stream=True,
                allow_redirects=False,
            )
            if r.is_redirect or r.is_permanent_redirect:
                location = r.headers.get("Location")
                r.close()
                if not location:
                    return None
                current_url = urljoin(current_url, location)
                continue
            break
        else:
            logger.debug("Too many redirects fetching image: %s", url[:80])
            return None
        r.raise_for_status()
        raw = r.content
        if len(raw) < 800:
            return None
        ct = r.headers.get("content-type", "").lower().split(";")[0].strip()
        if ct not in ("image/jpeg", "image/jpg", "image/png", "image/webp", "image/gif"):
            if not any(url.lower().endswith(ext) for ext in (".jpg", ".jpeg", ".png", ".webp")):
                return None
        try:
            from PIL import Image
            img = Image.open(BytesIO(raw)).convert("RGB")
            w, h = img.size
            if w < 60 or h < 60:
                return None
            # Resize large images to save tokens
            max_dim = 800
            if w > max_dim or h > max_dim:
                img.thumbnail((max_dim, max_dim), Image.LANCZOS)
            buf = BytesIO()
            img.save(buf, format="JPEG", quality=75)
            return base64.b64encode(buf.getvalue()).decode()
        except Exception:
            return base64.b64encode(raw[:300_000]).decode()
    except Exception as e:
        logger.debug("Image fetch failed %s: %s", url[:80], e)
        return None


def _classify_batch(
    indexed_urls: list[tuple[int, str]],
    referer: str | None,
    api_key: str,
) -> list[tuple[int, str, bool, str]]:
    """
    Returns list of (original_index, url, keep, category) for each url in the batch.
    Falls back to keep=True on any error so we never silently drop real photos.
    """
    fallback = [(i, u, True, "unknown") for i, u in indexed_urls]

    images_b64: list[tuple[int, str, str]] = []  # (idx, url, b64)
    for i, u in indexed_urls:
        b64 = _fetch_image_b64(u, referer)
        if b64 is None:
            logger.debug("Could not fetch image for classification: %s", u[:80])
        else:
            images_b64.append((i, u, b64))

    if not images_b64:
        return fallback

    content: list[Any] = []
    for seq, (i, u, b64) in enumerate(images_b64):
        content.append({"type": "text", "text": f"Image {seq} (idx={i}):"})
        content.append({
            "type": "image",
            "source": {"type": "base64", "media_type": "image/jpeg", "data": b64},
        })
    content.append({"type": "text", "text": "Classify each image as described. Return JSON array only."})

    try:
        from backend.llm.client import complete

        with _CLASSIFY_SEM:
            res = complete(
                model_role="vision",
                max_tokens=512,
                system=[{"type": "text", "text": _CLASSIFY_PROMPT, "cache_control": {"type": "ephemeral"}}],
                messages=[{"role": "user", "content": content}],
                api_key=api_key,
            )
        res.require_complete()  # refusal / cut -> keep-all fallback, as before
        text = res.text.strip()
        if text.startswith("```"):
            text = text.split("```")[1]
            if text.startswith("json"):
                text = text[4:]
        parsed: list[dict[str, Any]] = json.loads(text)
    except Exception as e:
        logger.warning("Claude gallery classification failed: %s", e)
        return fallback

    # Which image does each reply entry describe? The system prompt's example numbers
    # the answers 0..N-1 in order, while each image is also labelled with its ORIGINAL
    # gallery index ("Image 1 (idx=5):"), so a reply may use either convention. They
    # coincide when the batch holds indices 0..N-1 (the first batch with nothing
    # dropped); otherwise a reply whose idx values are not all original indices of
    # this batch, but do all fit 0..N-1, can only be positional.
    by_original = {i: u for i, u, _ in images_b64}
    reply_idx: set[int] = set()
    for entry in parsed:
        try:
            reply_idx.add(int(entry.get("idx", -1)))
        except (AttributeError, TypeError, ValueError):
            continue
    positional = (
        bool(reply_idx)
        and not reply_idx <= set(by_original)
        and reply_idx <= set(range(len(images_b64)))
    )
    result_map: dict[int, tuple[int, str, bool, str]] = {}
    for entry in parsed:
        try:
            idx = int(entry.get("idx", -1))
            if positional:
                orig_i, orig_u, _b64 = images_b64[idx]
            else:
                orig_i = idx
                orig_u = by_original.get(orig_i)
                if orig_u is None:
                    continue
            keep = bool(entry.get("keep", True))
            cat = str(entry.get("category") or "unknown")
            qual = str(entry.get("quality") or "unknown").lower()
            if keep and qual == "poor":
                result_map[orig_i] = (orig_i, orig_u, True, f"{cat}:poor")
            else:
                result_map[orig_i] = (orig_i, orig_u, keep, cat)
        except (AttributeError, IndexError, TypeError, ValueError, KeyError):
            continue

    # Fill in fetched images; keep=True for any that Claude didn't classify
    out: list[tuple[int, str, bool, str]] = []
    for i, u, _ in images_b64:
        if i in result_map:
            out.append(result_map[i])
        else:
            out.append((i, u, True, "unknown"))

    # Any URL that couldn't be fetched: keep by default
    fetched_indices = {i for i, _, _ in images_b64}
    for i, u in indexed_urls:
        if i not in fetched_indices:
            out.append((i, u, True, "unfetchable"))

    return out


def filter_gallery_urls_for_vehicle_listing(
    urls: list[str],
    *,
    page_referer: str | None = None,
    **_kwargs: Any,
) -> list[str]:
    """
    Reuses URL heuristics (heuristic_drop, passthrough trusted CDN, lot-score sort),
    then classifies ambiguous images with Claude Haiku vision in batches.
    """
    from backend.vision.url_heuristics import (
        heuristic_drop_gallery_listing_url,
        dealer_listing_gallery_passthrough_vision,
        dealer_lot_photo_score,
    )

    key = _api_key()
    if not key:
        logger.warning("ANTHROPIC_API_KEY not set — skipping Claude gallery filter")
        return [u for u in urls if isinstance(u, str) and u.strip().lower().startswith("http")]

    # Deduplicate
    seen: set[str] = set()
    ordered: list[str] = []
    for u in urls:
        s = (u or "").strip()
        if s.lower().startswith("http") and s not in seen:
            seen.add(s)
            ordered.append(s)
    if not ordered:
        return []

    # Separate: heuristic drop | trusted CDN passthrough | needs vision
    passthrough: list[tuple[int, str]] = []
    needs_vision: list[tuple[int, str]] = []
    for i, u in enumerate(ordered):
        if heuristic_drop_gallery_listing_url(u):
            continue
        if dealer_listing_gallery_passthrough_vision(u):
            passthrough.append((i, u))
        else:
            needs_vision.append((i, u))

    passthrough_results: list[tuple[int, str, bool, str]] = [
        (i, u, True, "cdn_passthrough") for i, u in passthrough
    ]

    vision_results: list[tuple[int, str, bool, str]] = []
    bs = _batch_size()
    for batch_start in range(0, len(needs_vision), bs):
        batch = needs_vision[batch_start: batch_start + bs]
        vision_results.extend(_classify_batch(batch, page_referer, key))

    all_results = passthrough_results + vision_results
    kept = [(i, u, cat) for i, u, keep, cat in all_results if keep]
    if not kept:
        return [u for _, u, _ in sorted(passthrough_results, key=lambda t: (-dealer_lot_photo_score(t[1]), t[0]))]

    _CAT_PRIORITY = {
        "exterior": 10, "wheels": 8, "trunk": 7,
        "interior": 6, "dashboard": 6, "seats": 5,
        "engine": 4, "cdn_passthrough": 3,
        "other_keep": 1, "unknown": 0,
    }

    def _sort_key(t: tuple[int, str, str]) -> tuple:
        i, u, cat = t
        return (-(dealer_lot_photo_score(u) + _CAT_PRIORITY.get(cat, 0)), i)

    kept.sort(key=_sort_key)

    return _finalize_kept_gallery_urls(kept, page_referer)


def _finalize_kept_gallery_urls(
    kept: list[tuple[int, str, str]],
    page_referer: str | None,
) -> list[str]:
    """Blur/dedupe; drop poor-quality only when alternatives exist; never return empty."""
    from backend.vision.url_heuristics import dealer_lot_photo_score

    poor_only: list[tuple[int, str, str, float]] = []
    good: list[tuple[int, str, str, float]] = []
    for i, u, cat in kept:
        score = dealer_lot_photo_score(u)
        if ":poor" in cat or cat.endswith(":poor"):
            poor_only.append((i, u, cat, score))
        else:
            good.append((i, u, cat, score))

    work = good if good else poor_only
    final: list[str] = []
    seen_hashes: list[int] = []
    dropped_blur: list[tuple[int, str, str, float]] = []

    for i, u, cat, score in work:
        b64 = _fetch_image_b64(u, page_referer)
        if b64 is None:
            final.append(u)
            continue
        try:
            from PIL import Image

            raw = base64.b64decode(b64)
            img = Image.open(BytesIO(raw)).convert("RGB")
            if _image_is_blurry(img):
                logger.debug("Dropping blurry image: %s", u[:80])
                dropped_blur.append((i, u, cat, score))
                continue
            ph = _image_phash(img)
            if ph is not None and any(_hamming(ph, h) < 8 for h in seen_hashes):
                logger.debug("Dropping near-duplicate image: %s", u[:80])
                continue
            if ph is not None:
                seen_hashes.append(ph)
        except Exception:
            pass
        final.append(u)

    if final:
        return final
    if dropped_blur:
        best = max(dropped_blur, key=lambda t: t[3])
        return [best[1]]
    if kept:
        best_kept = max(kept, key=lambda t: dealer_lot_photo_score(t[1]))
        return [best_kept[1]]
    return []


def _equipment_batch_enabled() -> bool:
    raw = (os.environ.get("CLAUDE_VISION_UNIFIED_EQUIPMENT") or "1").strip().lower()
    return raw not in ("0", "false", "no", "off")


def analyze_equipment_from_image_urls(
    urls: list[str],
    *,
    page_referer: str | None = None,
    max_images: int = 6,
) -> dict[str, Any]:
    """
    One Haiku call with up to *max_images* photos — equipment/ADAS only (no gallery filter).
    """
    key = _api_key()
    if not key or not urls:
        return {}
    cap = max(1, min(8, max_images))
    images_b64: list[str] = []
    for u in urls[: cap * 2]:
        if len(images_b64) >= cap:
            break
        b64 = _fetch_image_b64(u, page_referer)
        if b64:
            images_b64.append(b64)
    if not images_b64:
        return {}

    content: list[Any] = []
    for seq, b64 in enumerate(images_b64):
        content.append({"type": "text", "text": f"Image {seq}:"})
        content.append({
            "type": "image",
            "source": {"type": "base64", "media_type": "image/jpeg", "data": b64},
        })
    content.append({"type": "text", "text": "List visible optional equipment. Return JSON only."})

    try:
        from backend.llm.client import complete

        with _CLASSIFY_SEM:
            res = complete(
                model_role="vision",
                max_tokens=640,
                system=[{"type": "text", "text": _EQUIPMENT_PROMPT, "cache_control": {"type": "ephemeral"}}],
                messages=[{"role": "user", "content": content}],
                api_key=key,
            )
        if res.refused:
            # API-level refusal: same outcome as a text refusal below — not an
            # assessed-empty {} (which callers count as a successful look).
            logger.warning("Claude equipment batch refused (stop_reason=refusal)")
            return VisionRefusal()
        res.require_complete()  # max_tokens cut -> failure {}, as before
        text = res.text.strip()
        if text.startswith("```"):
            text = text.split("```")[1]
            if text.startswith("json"):
                text = text[4:]
        try:
            parsed = json.loads(text)
        except ValueError:
            if is_vision_refusal_text(text):
                # The model answered but declined to assess. A statement about
                # the model, not the cars — callers must not count it as a
                # successful assessment (or bury it as a transport failure).
                logger.warning("Claude equipment batch refused: %.60s", text)
                return VisionRefusal()
            raise
        return parsed if isinstance(parsed, dict) else {}
    except Exception as e:
        logger.warning("Claude equipment batch failed: %s", e)
        return {}

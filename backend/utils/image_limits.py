"""Size limits for images fetched from, or uploaded by, third parties.

A small file can declare a very large pixel grid, and decoding it costs memory
proportional to the grid, not to the file. ``open_image_capped`` reads the header
dimensions before any pixel is decoded and refuses an image over the cap. The cap
matches ``comment_images.MAX_SOURCE_PIXELS`` (50 MP): far above any listing photo.

The scanner image has no Pillow (``requirements-scanner.txt``), so the vision call
sites keep a no-Pillow path that forwards the downloaded bytes unchanged. That path
only carries bytes whose leading signature is an image format Claude accepts
(``sniff_image_mime``); a response that is not an image is dropped.
"""

from __future__ import annotations

import base64
from io import BytesIO
from typing import Any

MAX_IMAGE_PIXELS = 50_000_000
# What the no-Pillow vision path forwards of an image it cannot re-encode.
RAW_FORWARD_MAX_BYTES = 300_000


def sniff_image_mime(raw: bytes) -> str | None:
    """The image MIME type the leading bytes declare (JPEG, PNG, WebP, GIF), else ``None``."""
    head = bytes(raw[:16])
    if head.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "image/webp"
    if head[:6] in (b"GIF87a", b"GIF89a"):
        return "image/gif"
    return None


def open_image_capped(raw: bytes, max_pixels: int = MAX_IMAGE_PIXELS) -> Any | None:
    """``PIL.Image.open(raw)`` with the pixel grid checked first.

    Returns the opened (not yet decoded) image, or ``None`` when the bytes are not a
    readable image or declare more than *max_pixels* pixels. Raises ``ImportError``
    when Pillow is not installed.
    """
    from PIL import Image

    try:
        im = Image.open(BytesIO(raw))
        width, height = im.size
    except Exception:  # noqa: BLE001 - unreadable, or Pillow's own decompression-bomb refusal
        return None
    if width <= 0 or height <= 0 or width * height > max_pixels:
        return None
    return im


def raw_image_b64(raw: bytes, max_bytes: int = RAW_FORWARD_MAX_BYTES) -> str | None:
    """Base64 of the first *max_bytes* of *raw* when it starts like an image, else ``None``."""
    if sniff_image_mime(raw) is None:
        return None
    return base64.b64encode(raw[:max_bytes]).decode()

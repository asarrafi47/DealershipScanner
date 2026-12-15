"""Text and URL hygiene for strings that come from dealer websites.

Dealer-written strings reach the model's context, so a hostile or compromised page could try to give it
instructions. These helpers cannot detect that semantically; they limit what fits: short, no markup, no
links inside text, no invisible or direction-changing characters. URLs are rebuilt from their parsed parts
and must be plain ASCII. A bare domain name inside text (``evil.example/page``) cannot be told from a model
name and is left alone, which is why every tool description calls text fields untrusted data.
"""

from __future__ import annotations

import re
from urllib.parse import urlparse, urlunparse

from backend.utils.outbound_url import destination_host_blocked

MAX_URL_CHARS = 300

# Invisible or text-reordering characters that ``str.isprintable`` does not already reject. Everything in the
# Unicode categories Cc (controls), Cf (format: zero width, bidi, the tag block U+E0000..E007F), Cs, Co, Cn, Zl, Zp
# and every space but U+0020 is rejected by ``isprintable``; these are marks and fillers outside those categories.
_INVISIBLE_EXTRA = frozenset(
    {0x034F, 0x115F, 0x1160, 0x17B4, 0x17B5, 0x2800, 0x3164, 0xFFA0, 0xFFFC}  # incl. braille blank, object replacement
    | set(range(0x180B, 0x1810))  # Mongolian free variation selectors
    | set(range(0xFE00, 0xFE10))  # variation selectors
    | set(range(0xE0100, 0xE01F0))  # variation selectors supplement
)
# Fullwidth ASCII (U+FF01..FF5E, e.g. "ｈｔｔｐｓ：／／") folds to plain ASCII so it cannot hide a link or a tag. Full NFKC is
# not used: it would turn "™" into "TM" and "½" into "1⁄2" in honest dealer text.
_FULLWIDTH = {c: c - 0xFEE0 for c in range(0xFF01, 0xFF5F)}
_LINK_IN_TEXT = re.compile(
    # any scheme://, also glued to the word before it; anchored at the start of a run of scheme characters so the
    # match is linear on a long run of letters
    r"(?i)(?<![a-z0-9+.\-])[a-z0-9+.\-]*://\S*"
    r"|(?:^|(?<=\s))//\S+"  # protocol-relative
    r"|\b(?:javascript|vbscript):\S*"
    r"|\b(?:data|file|blob|mailto):(?=\S)\S*"  # "Data: Pro" stays, "data:text/html,x" goes
    r"|\bwww\.\S+"
)
_MARKUP = re.compile(r"[<>`]")
_URL_FORBIDDEN = re.compile(r"[\s\x00-\x1f\x7f<>\"'`\\]")


def strip_invisible(s: str) -> str:
    """*s* with every control, invisible, bidirectional or non-ASCII space character replaced by a space."""
    if s.isascii() and s.isprintable():
        return s
    return "".join(" " if (not ch.isprintable() or ord(ch) in _INVISIBLE_EXTRA) else ch for ch in s)


def clean_text(value, max_len: int = 80) -> str | None:
    """A short single-line string with no markup, no links and no control characters, or None."""
    if value is None or isinstance(value, (bool, bytes)):
        return None
    s = str(value)[:2000]  # bound the work on a hostile or corrupt value before any pattern runs
    if not s.isascii():
        s = s.translate(_FULLWIDTH)
    s = strip_invisible(s)
    # Markup characters are deleted (not replaced), which can glue the pieces around them into a link such as
    # "https<>://x": delete them first, then remove links; repeat until the text stops changing.
    for _ in range(3):
        before = s
        s = _MARKUP.sub("", s)
        s = _LINK_IN_TEXT.sub(" ", s)
        s = s.replace("](", " ").replace("![", " ")
        if s == before:
            break
    s = re.sub(r"\s+", " ", s).strip()
    if not s or s == "—":
        return None
    return s[:max_len].rstrip() or None


def clean_url(value, *, drop_query: bool = False, base_url: str = "") -> str | None:
    """An absolute ``https`` URL rebuilt from its parts, at most 300 characters, or None.

    A site-relative path (``/car-images/x.jpg``) is joined to *base_url* when one is given. Credentials,
    other ports, whitespace, control characters, non-ASCII characters and ``<>"'`` are refused; a host that is not publicly
    routable is refused (``backend/utils/outbound_url``)."""
    if not isinstance(value, str):
        return None
    s = value.strip()
    if not s or len(s) > MAX_URL_CHARS or not s.isascii():
        return None
    if s.startswith("/") and not s.startswith("//") and base_url:
        s = base_url.rstrip("/") + s
    if _URL_FORBIDDEN.search(s):
        return None
    try:
        parsed = urlparse(s)
        host = (parsed.hostname or "").strip().lower()
        port = parsed.port
    except ValueError:
        return None
    if parsed.scheme.lower() != "https" or not host:
        return None
    if parsed.username or parsed.password or port not in (None, 443):
        return None
    if destination_host_blocked(host):
        return None
    netloc = host if ":" not in host else f"[{host}]"
    rebuilt = urlunparse(("https", netloc, parsed.path or "", "", "" if drop_query else parsed.query, ""))
    if len(rebuilt) > MAX_URL_CHARS or _URL_FORBIDDEN.search(rebuilt):
        return None
    return rebuilt

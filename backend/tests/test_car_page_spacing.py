"""Car page spacing that must hold on desktop too (owner request, 2026-12-15).

Two desktop defects on the car detail page, both found on the live site:

* ``Full specifications`` (Specs tab) is a grid of label / value rows from 640 px up. It had no gap
  between its columns, so a right-aligned value in one column ran straight into the next column's
  label ("2018MAKE", "188,681 miENGINE").
* The estimated-MSRP line and the dealer-listed MSRP line sit inside ``.car-detail-price``, whose
  large price figure sets ``letter-spacing: -0.035em``. Small text inherited that tracking, so the
  words ran together ("Est.MSRP range:$43,799", "+$1,896 overMSRP").

The mobile partials must not hold a desktop rule (``test_mobile_css_guard.py``), so these fixes live
in ``03-car-page.css``. The pixel comparison in ``scripts/mobile_audit`` shows no other desktop
screenshot changed; this test pins the two rules so a later edit does not bring the bug back.
"""

from __future__ import annotations

import re
from pathlib import Path

CSS = Path(__file__).resolve().parents[2] / "frontend" / "static" / "css" / "03-car-page.css"


def _text() -> str:
    return CSS.read_text(encoding="utf-8")


def _block(css: str, selector: str, *, after: str = "") -> str:
    """The declaration block of the first ``selector { ... }`` that appears after ``after``."""
    start = css.index(after) if after else 0
    m = re.compile(r"(?:^|[}\s])" + re.escape(selector) + r"\s*\{([^}]*)\}", re.M).search(css, start)
    assert m, f"no rule for {selector!r}"
    return m.group(1)


def test_spec_sheet_columns_have_a_gutter_from_640px():
    css = _text()
    media = css.index("@media (min-width: 640px)", css.index(".car-vdp-panel .car-specs.car-spec-sheet {"))
    block = _block(css, ".car-vdp-panel .car-specs.car-spec-sheet", after=css[media : media + 40])
    gap = re.search(r"column-gap:\s*(\d+)px", block)
    assert gap, "the two-column spec sheet needs a column-gap, or a value runs into the next label"
    assert int(gap.group(1)) >= 32
    # the old `gap: 0` shorthand set the gutter to zero; it must not come back
    assert not re.search(r"(?<![-\w])gap:\s*0\b", block)


def test_small_msrp_lines_do_not_inherit_the_price_tracking():
    css = _text()
    for selector in (
        ".car-detail-price .price-msrp-secondary",
        ".car-detail-price .price-msrp-line",
    ):
        block = _block(css, selector, after="/* Price $0 but MSRP present")
        assert re.search(r"letter-spacing:\s*normal", block), selector


def test_the_price_figure_keeps_its_tight_tracking():
    # the fix is for the small text only: the big price is meant to be set tight
    css = _text()
    block = _block(css, ".car-detail-headline .car-detail-price")
    assert "letter-spacing: -0.035em" in block

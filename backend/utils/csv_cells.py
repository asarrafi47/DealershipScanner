"""Spreadsheet-safe CSV cells for exports people open in a spreadsheet app.

A text cell whose first character a spreadsheet reads as the start of a formula
(``=``, ``+``, ``-``, ``@``, a tab, a carriage return or a line feed, and their
full-width forms) gets a leading single quote, so the app shows the text instead
of evaluating it. Only ``str`` values change: ints, floats, Decimals, booleans and
``None`` pass through as they are, so numeric columns (a negative number included)
keep their values.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

__all__ = ["spreadsheet_safe_cell", "spreadsheet_safe_row"]

_FORMULA_LEADS = frozenset("=+-@\t\r\n＝＋－＠")


def spreadsheet_safe_cell(value: Any) -> Any:
    if isinstance(value, str) and value and value[0] in _FORMULA_LEADS:
        return "'" + value
    return value


def spreadsheet_safe_row(values: Iterable[Any]) -> list[Any]:
    return [spreadsheet_safe_cell(v) for v in values]

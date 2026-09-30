"""Fail-closed venue-quantity parsing, shared by the maker supervisor and the Poly probes.

Cannot-verify is not flat: an exception or unparseable quantity in a position read means
CANNOT-VERIFY (`None`), never a fabricated 0; an empty list from a successful read means
confirmed flat. Never collapse the two.
"""
from __future__ import annotations

import math

from bot.core.money import CENTICENT, from_float, is_zero


def _first_qty(item: dict, *keys: str) -> float | None:
    """First parseable quantity among `keys`, or None if NONE parse.

    None means CANNOT VERIFY — never 0.0. Kalshi's field is `position_fp` (fixed-point STRING),
    with `position` as the older int; reading the wrong one silently reports "flat" on a real
    position, which is the reconciler's whole failure mode. This repo already hit that exact trap
    once (`position` vs `position_fp`). Try both; if neither parses, say so loudly rather than
    inventing a zero."""
    for k in keys:
        v = item.get(k)
        if v is None or v == "":
            continue
        try:
            return abs(float(v))
        except (TypeError, ValueError):
            continue
    return None


# A venue position below wire resolution is NOT a position. Both venues report holdings to 2 dp
# ("position_fp": "-8.00", Poly netPosition likewise), so anything under 1e-4 is residue, not size.
# Direction: fail-SAFE either way. Dust reads as flat (no false halt); anything at or above wire
# resolution still reports, so a real position can never be missed.
_POSITION_STEP = CENTICENT   # same value as the fee grid, kept named for its own meaning


def _is_real_position(qty: float) -> bool:
    """True if `qty` is a genuine holding at venue resolution (dust-safe replacement for qty > 0).

    A NON-FINITE qty reports True — fail toward alerting, never silently drop a position, so an
    uninterpretable holding surfaces for an operator rather than vanishing. (It also avoids
    from_float(NaN), which raises InvalidOperation.)"""
    if not math.isfinite(qty):
        return True
    return not is_zero(from_float(qty), _POSITION_STEP)

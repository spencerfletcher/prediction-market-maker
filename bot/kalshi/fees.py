"""The Kalshi taker-fee formula — pure functions, extracted from `cross_arb` (2026-08-13) so
Kalshi callers need not import the arb engine for fee math. Value pins live in
tests/test_kalshi_fee_model.py.
"""
from __future__ import annotations

from decimal import Decimal

from bot.core.money import CENTICENT, D, ceil_to, from_float


def _kalshi_taker_fee(price: float, count: int = 1) -> float:
    """Per-contract Kalshi taker fee, ceiled to the CENTICENT (<n>) on the ORDER TOTAL.

    Kalshi's published formula (docs/kalshi-fee-schedule.pdf, effective 2026-07-07), verbatim:
        fees = round up(M x 0.07 x C x P x (1-P))
        "round up = rounds up such that the fee + positionCost is rounded to a centicent"
    M (taker multiplier) defaults to 1, and is explicitly 1 for every series we trade
    (KXMLBGAME / KXWCGAME / KXWNBAGAME are listed at taker M=1; KXNBAGAME / KXNHLGAME are not
    listed at all, so they take the default 1) — so M is omitted here. Ceiling applies to the
    order TOTAL, not per contract (measured: 3 @ 0.45 → <n>, not <n>).

    ⚠️ CENTICENT (1e-4), **NOT** cent. The schedule's convenience table ("<n> → <n> for 1
    contract", pp.4-5) is DISPLAY-rounded up to the cent and is NOT the formula — the same
    table's 100-contract column shows the truth (<n> → <n> = 0.07·100·0.3·0.7 exactly).
    Implementing that table was the original bug (fixed 2026-07-14): it overstated the fee by
    up to ~0.9c/contract, which UNDERSTATED every edge — ~10% of `below_min_edge` rejects
    (327/3234) actually cleared the 2% net floor. Read the formula, never the table.

    VERIFIED against real fills 2026-07-14 (pinned in tests/test_kalshi_fee_model.py):
      prod  1 @ 0.4270 → <n>   (sub-cent price; centicent ceil of 0.017127)
      demo  3 @ 0.45   → <n>   (excludes per-contract ceiling, which gives 0.0522)
      demo  1 @ 0.30   → <n>   (exact centicent; excludes our old <n>)

    EXACT since 2026-07-19 (Decimal Phase 1). This ceil is the operation the whole money core exists
    for: `0.07*0.5*0.5*10000 == 175.00000000000003` in float, so a bare ceil() yields 176 → <n>
    instead of the true <n> (the schedule's own 100-contract column confirms <n> → <n>). That
    was previously held off by a hand-placed round() before the ceil; `ceil_to` makes it structural, so
    the guard cannot be dropped by a future edit. Float in/out is deliberate for now — callers still do
    `opp.kalshi_ask + _kalshi_taker_fee(...)`.

    Equivalence to the old float path is not merely asserted, it was swept: over ALL 9,999 four-decimal
    prices × counts {1,2,3,5,10,12,50,100,833,1000} plus 400k random full-precision floats, old and new
    are BIT-IDENTICAL. That is structural, not luck — with p = k·1e-4 the pre-ceil quantity
    `7·count·k·(10000−k)·1e-6` is an exact multiple of 1e-6, precisely the grid the old round() used.
    `from_float` recovers a WIRE price exactly but imports a COMPUTED float's noise faithfully. Direction is pinned:
    the fee may only be over-charged relative to the raw formula, never under — so `kalshi_effective` is
    never understated and `edge` never overstated.
    """
    total = kalshi_taker_fee_total_d(from_float(price), count)   # ceil on the ORDER TOTAL
    return float(total / D(int(count)))                          # ...then per contract


def kalshi_taker_fee_total_d(price: Decimal, count: int = 1) -> Decimal:
    """The Kalshi taker fee on the ORDER TOTAL, EXACT — `ceil(0.07 · C · P · (1−P))` to the
    CENTICENT (<n>, **not** cent).

    ⛔ **THE FORMULA LIVES HERE ONCE.** `_kalshi_taker_fee` above delegates to it and floats the
    per-contract result at its own documented boundary; nothing else may re-type it. Added
    2026-09-02 for `scripts/kalshi_hedge_shadow.py`, which is Decimal end-to-end (CLAUDE.md § Code
    style: prices, quantities and money are `Decimal`, never `float`) and had no exact entry point
    — the alternatives were laundering money through the float boundary or writing a SECOND copy
    of the formula, and a second copy of a fee formula is exactly how the display-table bug
    survived (it understated every logged edge by ~<n> for months).

    ⛔ The arithmetic is BYTE-IDENTICAL to what `_kalshi_taker_fee` did inline — same operand
    order, same single `ceil_to` on the total — so every value pinned in
    `tests/test_kalshi_fee_model.py` is unchanged. ⚠️ `price` is a `Decimal` here and is used
    VERBATIM: pass the venue's wire string (`D("0.4270")`), never `Decimal(0.427)`, which launders
    a float's error into the Decimal and defeats the point.

    ⚠️ TAKER only. The MAKER fee is this formula at 0.0175 instead of 0.07 and applies only to
    `fee_type == "quadratic_with_maker_fees"` series — read that from `/series/{s}`, never from
    the PDF's silence (`KalshiClient.series_charges_maker_fee`).
    """
    c = D(int(count))
    return ceil_to(D("0.07") * c * price * (D(1) - price), CENTICENT)

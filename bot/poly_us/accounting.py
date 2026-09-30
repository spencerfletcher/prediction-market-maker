"""Maker accounting primitives: average-cost fill accounting, liquidation-side marks and the
venue's maker-rebate arithmetic. Pure: no maker state, no I/O, no clock.

`bot.poly_us.maker` re-exports every name here, and the engine calls them through that namespace.
"""
from __future__ import annotations

from decimal import Decimal, ROUND_CEILING, ROUND_HALF_UP
from typing import Optional

from bot.core.money import ONE as _ONE, ZERO as _ZERO

#: The venue's collection grain and its scale — see `paid_rebate_cents`.
_ONE_CENT = Decimal("0.01")
_CENTS_PER_DOLLAR = Decimal("100")
#: |Θ| for the Poly US maker rebate. The credit is Θ·C·p·(1−p) per fill.
REBATE_COEF = Decimal("0.0125")
#: The venue collects commissions rounded to the NEAREST cent (measured: a <n> formula fee
#: collected as <n>, a <n> one as $0.0000). So a predicted credit below half a cent
#: collects as $0.0000 and earns literally nothing.
NEAREST_CENT_BOUNDARY = Decimal("0.005")


def predicted_rebate(price: Decimal, size: Decimal | int) -> Decimal:
    """The documented Poly US maker credit for `size` contracts at `price`, as a POSITIVE
    magnitude. Decimal throughout: this is compared against a <n> rounding boundary, and a
    float's binary error there is a wrong verdict, not a rounding nit.

    ⚠️ This is the UN-ROUNDED formula. The venue collects the credit rounded to the nearest cent
    PER FILL INCREMENT (measured: <n>→<n>, <n>→<n>, <n>→<n>), so the realised
    rate is a step function of order size and the modelled daily figure is an upper bound.
    ⛔ THE ROUNDING IS PER FILL INCREMENT, NOT PER ORDER, and the increment is chosen by the
    TAKER, not by our resting size — so `min_rebate_size` is NECESSARY, NOT SUFFICIENT, and is
    not a guarantee that a fill earns anything. Measured across books, 0.9%–63.6% of fills
    forfeit the rebate at sizes at or above the floor (counterparties nibbling in 2.5–5 ct
    clips). Screen books on the counterparty's increment distribution, not on our size alone.
    """
    return REBATE_COEF * price * (_ONE - price) * (size if isinstance(size, Decimal)
                                                   else Decimal(size))


def rebate_rounds_to_zero(price: Decimal, size: int) -> bool:
    """True when a fill of `size` at `price` earns NOTHING because the venue's nearest-cent
    collection rounds the credit away. The live per-price rule — read this, not the size floor,
    when asking whether a particular market is worth quoting."""
    return predicted_rebate(price, size) < NEAREST_CENT_BOUNDARY


def min_rebate_size(price: Decimal) -> int:
    """The smallest contract count whose predicted rebate reaches the half-cent boundary at this
    price. p(1−p) is maximal at p=0.5, so this grows sharply toward either extreme."""
    per_contract = predicted_rebate(price, 1)
    if per_contract <= _ZERO:
        return 0
    return int((NEAREST_CENT_BOUNDARY / per_contract).to_integral_value(rounding=ROUND_CEILING))


def paid_rebate_cents(price: Decimal, size: Decimal | int) -> int:
    """What the venue actually PAYS for one fill increment of `size` at `price`, in whole cents.

    The venue collects the maker credit `0.0125·p·(1−p)·C` rounded to the NEAREST cent per FILL
    INCREMENT (venue-reference skill § maker rebate; measured exact by fill —
    <n>→<n>, <n>→<n>, <n>→<n>). Nearest cent, ties UP: the <n> boundary is
    the same one `rebate_rounds_to_zero` calls dead below and paid at, so both read the rule
    one way. ⛔ The one rounding helper — no caller re-implements this quantize.
    """
    paid = predicted_rebate(price, size).quantize(_ONE_CENT, rounding=ROUND_HALF_UP)
    return int(paid * _CENTS_PER_DOLLAR)


def mark_pnl(inv: Decimal, avg_entry: Decimal,
             bid: Decimal, ask: Decimal) -> Decimal | None:
    """Per-book marked P&L against the LIQUIDATION side of the live touch — a long
    liquidates into the BID, a short covers at the ASK. Marking at the mid (or the far side)
    flatters precisely when the book is running away, which is the moment this exists for.

    None when flat (no position, no mark) — and None on an UNKNOWN BASIS:
    `avg_entry` is populated by this run's own fills, so an INHERITED position carries no
    basis, and reading absence as zero marked a carried 22-lot as +<n> of gain — the
    flattering-direction error class (`mid = 1 − best_no_bid`) on the one position class
    nothing else watches. Absence is not a basis; the caller arms conservatively on None."""
    if inv == _ZERO:
        return None
    if avg_entry <= _ZERO:
        return None
    if inv > _ZERO:
        return (bid - avg_entry) * inv
    return (avg_entry - ask) * (-inv)


def fill_accounting(
    prev_inv: Decimal, avg_entry: Decimal, rt_realized: Decimal, rt_closed: Decimal,
    side: str, price: Decimal, qty: Decimal,
) -> tuple[Decimal, Decimal, Decimal, Decimal, Optional[tuple[Decimal, Decimal]]]:
    """Average-cost accounting for one fill, in YES space. `price` is OUR quote price: a
    post-only GTC fills at its limit, and every recorded fill agrees (90/90 `avg_px == price`).
    ⚠️ Not an identity by construction — the venue computes at ITS price and documents divergence
    on a BUY_SHORT. If a divergent fill is ever recorded this accounting must follow suit; until
    then the increment-level attribution needs the limit price, which the order-level `avgPx`
    cannot supply.

    Returns (new_inv, new_avg_entry, new_rt_realized, new_rt_closed, completed), where
    `completed` is (realized, closed_qty) for the round trip this fill CLOSED — set when
    inventory returns to exactly zero, and also on a through-zero crossing fill.
    """
    signed = qty if side == "bid" else -qty
    new_inv = prev_inv + signed
    if prev_inv == _ZERO or (prev_inv > _ZERO) == (signed > _ZERO):
        # ⛔ `_ZERO` here is the NO-BASIS SENTINEL, not a basis of zero: `avg_entry` is populated
        # by THIS run's own fills, so an INHERITED position carries none. Blending the sentinel
        # into the average dilutes the cost basis in the FLATTERING direction and retires the
        # unknown-basis arm forever. An unknown basis stays unknown: reset to THIS fill's price.
        if avg_entry <= _ZERO and prev_inv != _ZERO:
            return new_inv, price, rt_realized, rt_closed, None
        total = prev_inv.copy_abs() + qty
        new_avg = ((avg_entry * prev_inv.copy_abs()) + price * qty) / total
        return new_inv, new_avg, rt_realized, rt_closed, None
    closing = min(qty, prev_inv.copy_abs())
    # A long reduced by a sell realizes (price − avg); a short reduced by a buy, (avg − price).
    pnl = (price - avg_entry) * closing if prev_inv > _ZERO else (avg_entry - price) * closing
    rt_realized += pnl
    rt_closed += closing
    if new_inv == _ZERO:
        return new_inv, _ZERO, _ZERO, _ZERO, (rt_realized, rt_closed)
    if qty > closing:
        return new_inv, price, _ZERO, _ZERO, (rt_realized, rt_closed)
    return new_inv, avg_entry, rt_realized, rt_closed, None

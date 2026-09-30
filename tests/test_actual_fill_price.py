"""Book P&L off the ACTUAL fill, not the detection price (S3).

_record_hedge books `opp.poly_ask`/`opp.kalshi_ask` — the DETECTION-time effective costs — and
writes that into trades.log's `cost`. settlement_scorer.py:129 reads that same `cost` to compute
realized_settled, which CLAUDE.md calls "the INTENDED sizing authority" and which the cumulative
loss cap reads. So a fill worse than detection doesn't merely flatter marked_unsettled; it corrupts
the number that will authorize scaling up.

The venue reports the real cost exactly — price AND fee — so no modelling is needed:
  Kalshi V2 create: average_fill_price + average_fee_paid   [real prod fixture]
"""
import pytest

from bot.kalshi.client import kalshi_avg_fill_cost, kalshi_avg_sell_proceeds, kalshi_fee_paid
from bot.kalshi.fees import _kalshi_taker_fee


# The REAL prod V2 create response (1 YES @ 0.4270, fee <n>) — same fixture as
# tests/test_kalshi_v2_orders.py. Not invented.
REAL_V2_CREATE = {
    "order_id": "94cb58b9-003f-481e-f4c6-f0699a394bd7", "fill_count": "1.00",
    "remaining_count": "0.00", "average_fill_price": "0.4270",
    "average_fee_paid": "0.0172", "ts_ms": 1784063018859,
}


def test_kalshi_actual_cost_is_price_plus_the_REAL_fee():
    """0.4270 + 0.0172/1 = 0.4442 — the exchange's own numbers, no fee model involved."""
    assert kalshi_avg_fill_cost(REAL_V2_CREATE, "yes") == pytest.approx(0.4442)


def test_kalshi_fee_basis_is_DETECTED_not_assumed():
    """average_fee_paid's basis was unresolvable read-only, so we DON'T guess — we DETECT. [RESOLVED
    2026-07-17: a demo fill_count=2 fill measured it PER-CONTRACT; detection kept for robustness.]

    It cannot be measured read-only — the field exists on the create response and nowhere else
    (/portfolio/fills has fee_cost, /portfolio/orders has taker_fees_dollars; neither is this).
    Our only real fixture is fill_count=1, where the two bases are arithmetically IDENTICAL, so
    the measurement that "verified" this could never have discriminated. The predecessor of this
    test asserted per-ORDER using `4 @ 0.50 → fee 0.0400` — a value the venue cannot produce (the
    real order total is 0.0700, the real per-contract 0.0175). It pinned the code's own arithmetic
    against an impossible world.

    The fee FORMULA is verified to the centicent against 7 real fills, and the two candidates
    differ by a factor of fill_count, so the response identifies itself. The point of this test:
    **fed a REAL fee, both bases yield the same cost**, so the answer no longer depends on the
    guess. Getting it wrong is not cheap either way — reading per-contract as a total understates
    by ~1.5c/share at the 8-share ramp (77% of the minimum edge, flattering realized_settled),
    and the mirror overstates by ~12c/share, which would trip the cumulative loss cap.
    """
    per_contract_fee = _kalshi_taker_fee(0.50, 10)          # 0.0175
    order_total_fee = per_contract_fee * 10                 # 0.1750

    as_per_contract = dict(REAL_V2_CREATE, fill_count="10.00", average_fill_price="0.5000",
                           average_fee_paid=f"{per_contract_fee:.6f}")
    as_order_total = dict(REAL_V2_CREATE, fill_count="10.00", average_fill_price="0.5000",
                          average_fee_paid=f"{order_total_fee:.6f}")

    assert kalshi_avg_fill_cost(as_per_contract, "yes") == pytest.approx(0.5175)
    assert kalshi_avg_fill_cost(as_order_total, "yes") == pytest.approx(0.5175)


def test_kalshi_fee_matching_neither_basis_refuses_to_price_the_leg():
    """A fee that is neither candidate means the schedule moved or the field changed. Returning a
    number would price a real position off arithmetic we no longer understand; None makes the
    caller fall back explicitly. This is what caught the two fabricated fixtures in this suite."""
    impossible = dict(REAL_V2_CREATE, fill_count="10.00", average_fill_price="0.5000",
                      average_fee_paid="0.1000")   # neither 0.0175 nor 0.1750
    assert kalshi_avg_fill_cost(impossible, "yes") is None


def test_kalshi_unreadable_returns_None_never_a_price():
    """None = "use the caller's fallback". A 0.0 here would book a FREE fill — the most
    flattering possible lie about a leg we actually paid for."""
    assert kalshi_avg_fill_cost({"fill_count": "0.00"}, "yes") is None
    assert kalshi_avg_fill_cost({"average_fill_price": "0.4"}, "yes") is None      # no fill_count
    assert kalshi_avg_fill_cost({"fill_count": "1.00"}, "yes") is None             # no price
    assert kalshi_avg_fill_cost(None, "yes") is None
    assert kalshi_avg_fill_cost({"fill_count": "1.00", "average_fill_price": "x"}, "yes") is None


def test_kalshi_missing_fee_is_unreadable_not_free():
    """A price with no fee must NOT book as fee-free — that silently under-costs the leg, the
    exact failure the Poly fee fallback exists to prevent ("NEVER 0")."""
    assert kalshi_avg_fill_cost({"fill_count": "1.00", "average_fill_price": "0.4270"}, "yes") is None


def test_kalshi_fee_paid_is_the_DISCRETE_total_dollar_fee():
    """The ledger/tax companion to kalshi_avg_fill_cost (which folds the fee into a per-contract
    COST). Real prod fill (1 @ 0.4270, fee 0.0172) → total dollar fee 0.0172."""
    assert kalshi_fee_paid(REAL_V2_CREATE) == pytest.approx(0.0172)


def test_kalshi_fee_paid_resolves_the_basis_both_ways_to_the_same_total():
    """Same unknown-basis resolution as the cost reader (_kalshi_px_and_fee): whether the venue
    reports average_fee_paid per-contract or per-order, the TOTAL is per_contract × fill."""
    per_contract_fee = _kalshi_taker_fee(0.50, 10)          # 0.0175
    total = per_contract_fee * 10                           # 0.1750
    as_per_contract = dict(REAL_V2_CREATE, fill_count="10.00", average_fill_price="0.5000",
                           average_fee_paid=f"{per_contract_fee:.6f}")
    as_order_total = dict(REAL_V2_CREATE, fill_count="10.00", average_fill_price="0.5000",
                          average_fee_paid=f"{total:.6f}")
    assert kalshi_fee_paid(as_per_contract) == pytest.approx(total)
    assert kalshi_fee_paid(as_order_total) == pytest.approx(total)


def test_kalshi_fee_paid_none_when_unreadable_or_basis_unknown():
    """Never 0.0 on a real fill (that books a free fee); None → the ledger records a blank, never
    a fabricated zero."""
    assert kalshi_fee_paid(None) is None
    assert kalshi_fee_paid({"fill_count": "0.00"}) is None
    assert kalshi_fee_paid({"fill_count": "1.00", "average_fill_price": "0.4270"}) is None  # no fee
    impossible = dict(REAL_V2_CREATE, fill_count="10.00", average_fill_price="0.5000",
                      average_fee_paid="0.1000")   # neither 0.0175 nor 0.1750
    assert kalshi_fee_paid(impossible) is None


# ── S3's other half: the UNWIND paths ─────────────────────────────────────────────────────────
# S3 fixed _record_hedge to book the venues' own fill reports and stopped there. The unwinds kept
# booking detection prices into execution_pnl.csv, which the (since-deleted) arb exec-cost cap read — so
# the lifetime loss ratchet was fed an optimistic number.

def test_kalshi_sell_proceeds_NET_the_fee_they_do_not_add_it():
    """A buy PAYS the fee, a sell NETS it. Reading a sell with the buy helper would report
    proceeds two fees too high and make every unwind look cheaper than it was."""
    from bot.kalshi.client import kalshi_avg_sell_proceeds
    fee_pc = _kalshi_taker_fee(0.40, 10)
    resp = {"fill_count": "10.00", "average_fill_price": "0.4000",
            "average_fee_paid": f"{fee_pc * 10:.6f}"}          # reported as an order total
    assert kalshi_avg_sell_proceeds(resp, "yes") == pytest.approx(0.40 - fee_pc)
    assert kalshi_avg_fill_cost(resp, "yes") == pytest.approx(0.40 + fee_pc)
    # ...and the gap between them is exactly two fees — what the mistake would have cost.
    assert kalshi_avg_fill_cost(resp, "yes") - kalshi_avg_sell_proceeds(resp, "yes") == pytest.approx(2 * fee_pc)


def test_kalshi_sell_proceeds_resolve_the_fee_basis_like_the_buy_side():
    """Same unknown basis, same resolver — answering it twice would let the two drift."""
    from bot.kalshi.client import kalshi_avg_sell_proceeds
    fee_pc = _kalshi_taker_fee(0.40, 10)
    as_pc = {"fill_count": "10.00", "average_fill_price": "0.4000",
             "average_fee_paid": f"{fee_pc:.6f}"}
    as_total = {"fill_count": "10.00", "average_fill_price": "0.4000",
                "average_fee_paid": f"{fee_pc * 10:.6f}"}
    assert kalshi_avg_sell_proceeds(as_pc, "yes") == pytest.approx(kalshi_avg_sell_proceeds(as_total, "yes"))
    # neither basis → refuse, same as the buy side
    assert kalshi_avg_sell_proceeds(
        {"fill_count": "10.00", "average_fill_price": "0.4000",
         "average_fee_paid": "0.1000"}, "yes") is None


# ── NO-leg fills come back in YES-space on the wire and MUST be complemented (demo-caught 2026-07-17)
# Real fixtures captured by scripts/kalshi_demo_probe, NOT invented: a NO buy at no-ask 0.99 came back
# average_fill_price 0.0100 (the YES complement); the NO flatten at no-bid 0.02 came back 0.9800.
# Before the side-aware fix, kalshi_avg_fill_cost booked 0.0107 for a contract that cost ~0.99 —
# hiding real NO-leg losses from the loss cap.
_DEMO_NO_BUY = {"order_id": "ede6ccd9", "fill_count": "2.00", "remaining_count": "0.00",
                "average_fill_price": "0.0100", "average_fee_paid": "0.0007"}
_DEMO_NO_SELL = {"order_id": "bfdb0505", "fill_count": "2.00", "remaining_count": "0.00",
                 "average_fill_price": "0.9800", "average_fee_paid": "0.0014"}


def test_kalshi_NO_leg_cost_is_complemented_to_no_space():
    """side='no': the real per-contract cost is (1 − 0.01) + fee ≈ 0.9907, NOT the wire's 0.0107 —
    the bug that would have booked a ~0.99 NO leg as ~0.01 and hidden the loss from the cap."""
    assert kalshi_avg_fill_cost(_DEMO_NO_BUY, "no") == pytest.approx(0.9907, abs=1e-4)
    # side='yes' is the raw wire interpretation (what the old, side-blind reader always returned)
    assert kalshi_avg_fill_cost(_DEMO_NO_BUY, "yes") == pytest.approx(0.0107, abs=1e-4)


def test_kalshi_NO_leg_sell_proceeds_complemented():
    """Selling NO at 0.02 nets ~0.02 − fee ≈ 0.0186, NOT the wire's 0.98 − fee ≈ 0.9786."""
    assert kalshi_avg_sell_proceeds(_DEMO_NO_SELL, "no") == pytest.approx(0.0186, abs=1e-4)
    assert kalshi_avg_sell_proceeds(_DEMO_NO_SELL, "yes") == pytest.approx(0.9786, abs=1e-4)


# ⛔ REMOVED 2026-09-04 — test_kalshi_effective_is_NOT_opp_kalshi_ask pinned
# `bot.runner.kalshi_arb._kalshi_effective`, deleted with the cross-arb bot
# (archive branch archive/arb-bot-2026-09-04).

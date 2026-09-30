"""Maker quote-policy primitives: quote prices, side permissions, sizes and caps, the per-side
quote action, park pricing, queue reads and the venue order id. Pure: no maker state, no I/O,
no network; `gtd_stamp` takes its clock as a parameter.

`bot.poly_us.maker` re-exports every name here, and the engine reads them through that namespace:
a test that monkeypatches `maker.<name>` reaches the engine but not calls made inside this module.
"""
from __future__ import annotations

import datetime as _dt
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Optional

from bot.core.money import ONE as _ONE, ZERO as _ZERO, parse_wire
from bot.poly_us.accounting import NEAREST_CENT_BOUNDARY, predicted_rebate

#: ⛔ THE SIZE FLOOR. At size 1 the rebate maxes at 0.0125·0.5·0.5 = <n> — below the <n>
#: boundary at EVERY price, so a size-1 maker fill earns zero rebate wherever it fills. Size 2
#: clears only p∈[0.28,0.72], size 3 to ~p∈[0.16,0.84], size 5 to ~p∈[0.10,0.90] — NOT
#: "everywhere". `rebate_rounds_to_zero` is the live per-price rule.
MIN_SIZE = 5
#: Quote actions. Strings rather than an enum so a tape row and an assertion read the same.
HOLD = "hold"
PLACE = "place"
CANCEL = "cancel"
REPLACE = "replace"


def gtd_stamp(epoch_s: float) -> str:
    """Epoch seconds → the RFC-3339 form the venue echoed verbatim in the T5 preview probe:
    WHOLE SECONDS, UTC, `Z` suffix. The fraction is TRUNCATED, not rounded — a rounded stamp can
    land a hair in the future of the deadline we recorded locally, and the comparison that
    decides "did the venue keep our deadline" must never be the thing that invents a
    disagreement.
    """
    return _dt.datetime.fromtimestamp(
        int(epoch_s), _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def size_refusal(size: int) -> Optional[str]:
    """Reason to refuse this quote size outright, or None.

    ⛔ Do not relax this to "save capital". The rebate is the ONLY positive term in this lane's
    economics, and below the floor the venue rounds it to zero — a smaller size does not earn less,
    it earns NOTHING, while carrying the same adverse-selection and inventory risk. A cheaper run
    that cannot earn is more expensive than no run.
    """
    if size < MIN_SIZE:
        best_case = predicted_rebate(Decimal("0.50"), 1)
        return (
            f"REFUSING size {size}: the minimum quote size is {MIN_SIZE}. The Poly maker rebate is "
            f"0.0125·C·p·(1−p) and the venue collects commissions rounded to the NEAREST cent, so a "
            f"credit below ${NEAREST_CENT_BOUNDARY} collects as $0.0000. At size 1 the credit peaks "
            f"at ${best_case} (p=0.50) and is therefore below the boundary at EVERY price — a "
            f"size-1 fill earns nothing anywhere. Size {MIN_SIZE} clears the boundary across roughly "
            f"p∈[0.10,0.90]; use `min_rebate_size(price)` for the exact figure at a given price.")
    return None


def parse_sizes(spec: str, slugs: Iterable[str]) -> dict[str, int]:
    """`"12"` → every slug at 12; `"slug-a:25,slug-b:12"` → per-book, EVERY slug required.

    ⛔ No default for an unnamed slug and no silent drop: a per-book spec that forgets a book
    would otherwise quote it at some fallback size the operator never chose, on the one axis
    that scales both the rebate and the adverse tail. Refuses (returns via ValueError) rather
    than guessing.
    """
    wanted = [s for s in slugs]
    spec = spec.strip()
    if ":" not in spec:
        try:
            uniform = int(spec)
        except ValueError:
            raise ValueError(f"--size {spec!r}: want an integer or slug:size pairs")
        return {s: uniform for s in wanted}
    sizes: dict[str, int] = {}
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        slug, _, raw = part.rpartition(":")
        slug, raw = slug.strip(), raw.strip()     # `a : 25` refuses on the SIZE, not on a
        if not slug:                              # phantom missing slug
            raise ValueError(f"--size {part!r}: want slug:size")
        if slug in sizes:
            # Last-wins would silently drop the first value — the one shape of this spec that
            # produces a wrong size with no error and no visible trace.
            raise ValueError(f"--size names {slug!r} twice ({sizes[slug]} then {raw!r}) — "
                             f"one size per book")
        try:
            sizes[slug] = int(raw)
        except ValueError:
            raise ValueError(f"--size {part!r}: {raw!r} is not an integer")
    missing = [s for s in wanted if s not in sizes]
    extra = [s for s in sizes if s not in wanted]
    if missing:
        raise ValueError(f"--size names no size for {missing} — every quoted book needs an "
                         f"explicit size, or pass one integer for all of them")
    if extra:
        raise ValueError(f"--size names {extra}, which are not in --slugs")
    return sizes


def cap_contracts(size: int, cap_fills: int) -> int:
    """The per-market inventory cap in CONTRACTS, from a cap expressed in FILLS.

    ⛔ The cap is stated in fills because a CONTRACT cap is not size-invariant: 30 contracts binds
    after 3 fills at size 10 but 30 fills at size 1, and that difference — not any real change in
    risk appetite — was the entire fake 23× size ramp
    (`the private design notes`). In fills, "3" means the same amount of
    adverse selection at every size.
    """
    if cap_fills <= 0:
        raise ValueError(f"cap_fills must be positive, got {cap_fills}")
    return size * cap_fills


def lawful_reach(size: int, cap_fills: int) -> int:
    """A book's lawful inventory reach in contracts: the fill cap plus one more resting order of
    `size` that may fill before the cap check sees it."""
    return size * (cap_fills + 1)


def _reduce_only(inventory: Decimal) -> tuple[bool, bool]:
    """(bid allowed, ask allowed) when only the side that REDUCES may quote.

    Flat means neither: with nothing to reduce, every quote adds.
    """
    if inventory > _ZERO:
        return False, True          # long: the ask reduces
    if inventory < _ZERO:
        return True, False          # short: the bid reduces
    return False, False


def sides_allowed(inventory: Decimal, cap: int) -> tuple[bool, bool]:
    """(bid allowed, ask allowed) for one market, given signed inventory and its contract cap.

    ⛔ AT THE CAP WE DO NOT STOP QUOTING — we stop quoting the side that ADDS and keep quoting the
    side that REDUCES. Pulling both leaves the inventory parked with nothing working to take it
    off, which converts a bounded maker position into an unhedged directional one.

    `>=`, not `>`: a guard written with a strict inequality is one contract away from not firing.
    Overshoot (a partial-fill race past the cap) still reduces rather than stopping everything.
    `cap=0` is a deliberate reduce-only mode.
    """
    if inventory.copy_abs() >= cap:
        return _reduce_only(inventory)
    return True, True


def global_sides_allowed(inventory: Decimal, gross_exposure: Decimal,
                         max_total: int) -> tuple[bool, bool]:
    """The book-wide exposure cap, applied to ONE market's sides. `max_total <= 0` disables it —
    the repo's 0-disables convention, same as the loss caps and the memory guard.

    `gross_exposure` is Σ|inventory| across every market: a long in one market and a short in
    another are not netted, because they do not settle against each other.
    """
    if max_total <= 0 or gross_exposure < max_total:
        return True, True
    return _reduce_only(inventory)


def quote_action(resting: Optional[Decimal], desired: Optional[Decimal]) -> str:
    """What to do with one side, given the price resting on the venue and the price we now want.

    ⛔ EQUAL PRICES MEAN HOLD, AND HOLDING IS THE POINT. Queue position is the dominant variable
    in this lane (the one measured fill on this venue came at queue-depth 2; resting orders at
    queue 376 and 1681 both went unfilled), and a cancel/replace at the same price gives up the
    whole queue and buys nothing. Compared as Decimals, so `0.4400` and `0.44` are the same
    price — a string compare would forfeit the queue every single cycle.
    """
    if resting is None:
        return PLACE if desired is not None else HOLD
    if desired is None:
        return CANCEL
    return HOLD if resting == desired else REPLACE


def pick_quotes(bid: Decimal, ask: Decimal,
                tick: Decimal) -> tuple[Decimal, Decimal, bool, bool]:
    """(my_bid, my_ask, improved_bid, improved_ask) — join the touch, or step ONE tick inside it on
    BOTH sides when there is ≥2 ticks of room.

    ⚠️ NEVER ONE SIDE. Improving only the bid buys with sole queue priority while selling from
    the back of the queue: the run accumulates a systematic long and stops measuring the spread
    at all. A spread of EXACTLY two ticks is the wrinkle — both improvements land on the same
    price, a quote that would lock against itself — so that case joins both.

    ⛔ THIS IS A SECOND COPY of `scripts/poly_shadow_mm.pick_quotes`, kept deliberately: that
    collector's import allowlist forbids it from importing any module with an order path. The two
    are pinned EQUAL in `tests/test_poly_maker.py` — if they diverge, every comparison of live
    fills against the shadow tape is meaningless.

    Raises ValueError on an unusable touch or tick, so a book we cannot quote is a skipped market
    rather than a silently wrong quote.
    """
    if tick <= _ZERO:
        raise ValueError(f"unusable tick {tick}")
    if bid <= _ZERO or ask <= bid or ask >= _ONE:
        raise ValueError(f"unusable touch bid={bid} ask={ask}")
    improve = (ask - bid) >= 2 * tick
    my_bid = bid + tick if improve else bid
    my_ask = ask - tick if improve else ask
    if my_bid >= my_ask:
        my_bid, my_ask, improve = bid, ask, False
    return my_bid, my_ask, improve, improve


#: ── THE QUOTE MODES ──────────────────────────────────────────────────────────────────────────
#: `improve` is `pick_quotes` unchanged; `join` posts AT the touch on any side `improve` would
#: have stepped inside. ⛔ `pick_quotes` ITSELF IS NOT PARAMETERISED — it is pinned byte-equal to
#: `scripts/poly_shadow_mm.pick_quotes`, and a mode argument here would have to be mirrored there
#: or the equality pin would stop meaning anything. The mode is applied by the CALLER.
QUOTE_MODE_IMPROVE = "improve"
QUOTE_MODE_JOIN = "join"
QUOTE_MODES = (QUOTE_MODE_IMPROVE, QUOTE_MODE_JOIN)
#: The MINIMUM declared distance, in ticks, of a PARK seat from its own touch.
#:
#: ⛔ IT IS A CLASS BOUNDARY, NOT A TUNING KNOB. A park seat is admitted by a battery that skips
#: the flow-recency, queue and rebate-step gates and NARROWS the two-sided-book gate to the side
#: the seat rests on. What makes that safe is that the seat is NOT competing for fills: it rests
#: far enough off the touch that a fill requires the market to come to it. At 0 ticks a "park" is
#: a touch-join under a shorter battery. Five is the smallest distance at which that is
#: structurally true on the venue's own scoring rule (`Score = d^ticks × size`): at the
#: politics-family d=0.20–0.30 five ticks retains 0.03%–0.24% of best, while the d=0.90 futures
#: family it is built for still retains 59%.
#:
#: ⚠️ A FLOOR on the operator's declaration, not a recommendation: `poly_prelaunch`'s park gate
#: separately refuses a declaration whose `d^ticks_off` is negligible on the book's OWN discount.
PARK_MIN_TICKS_OFF = 5


def park_price(anchor: Optional[Decimal], tick: Decimal,
               side: str, ticks_off: int) -> Decimal:
    """The ADD price for a PARK seat: `ticks_off` ticks OFF `anchor`, on `side`.

    ⛔ THIS PRICE IS FOR ADDING ONLY — never for reducing. A park seat is paid for PRESENCE, so
    the distance is what buys the score; an EXIT is paid for getting out, and 10 ticks off the
    touch is where an exit goes to die. The caller decides which a placement is (from the SIGN OF
    INVENTORY, not from which side was declared) and prices a reducing placement at the RAW
    touch. Returning ONE price and letting the caller assemble is the whole point of this shape.

    ⛔ WHAT A PARK SEAT IS. Reward income is `d^(ticks from best) × size` per side per one-second
    snapshot, with QUEUE POSITION ABSENT from the formula — so on a high-discount book (d=0.90)
    an order ten ticks off best still scores 35% of an at-touch order and essentially never
    fills. Presence is the product. There is no improve logic here and there never should be.

    ⛔ `anchor` MUST BE THE TOUCH NET OF OUR OWN RESTING SIZE, and the side we rest on. Anchoring
    on the RAW touch self-ratchets: once our own park order is the best bid, each cycle
    re-derives `our price − ticks_off` and walks the seat down the book, at-touch at every step —
    exactly the disguised at-touch seat `PARK_MIN_TICKS_OFF` exists to prevent, and invisible in
    DRY. A net touch our own size EMPTIES is `None`: there is no market behind us to measure
    from, so the caller HOLDS rather than inventing one.

    Never anchors off the mid or the opposite side: these books run 17–40 tick spreads and are
    routinely one-sided.

    Raises ValueError on an unusable tick/side/distance/anchor, or when the resting price would
    fall outside the tradable range — park distance is price-bounded before it is anything else.
    """
    if tick <= _ZERO:
        raise ValueError(f"unusable tick {tick}")
    if side not in ("bid", "ask"):
        raise ValueError(f"unusable park side {side!r} — bid or ask")
    if ticks_off < PARK_MIN_TICKS_OFF:
        raise ValueError(f"park distance {ticks_off} ticks is below the {PARK_MIN_TICKS_OFF}-tick "
                         f"floor — a park seat that close is a touch-join under a shorter battery")
    if anchor is None or anchor <= _ZERO or anchor >= _ONE:
        raise ValueError(f"park anchor (net {side} touch) is unreadable or off-range: {anchor}")
    offset = tick * ticks_off
    px = anchor - offset if side == "bid" else anchor + offset
    # One whole tick of margin at each end: `(0, 1)` exclusive is the venue's range, and a
    # resting price ON either bound is not a quote, it is a settled outcome.
    if px < tick or px > _ONE - tick:
        raise ValueError(f"park price {px} ({side} anchor {anchor} ∓ {ticks_off}×{tick}) is "
                         f"outside [{tick}, {_ONE - tick}] — no {ticks_off}-tick room at this "
                         f"price")
    return px


def qty_at_price(md: Any, side: str, price: Decimal) -> Optional[Decimal]:
    """Total quantity resting AT `price` on `side` — i.e. the queue we would be joining behind.

    ⛔ None means "we could not read the book", NEVER 0. A fabricated 0 reads as front-of-queue.

    Sums every level at that price rather than reading `levels[0]`: the SDK's book is a bare list
    with no ordering contract. An improved quote correctly reads 0 — it rests alone at the front,
    which is why the improved/joined bit has to be recorded alongside this number.
    """
    if not isinstance(md, dict):
        return None
    key = "bids" if side == "bid" else "offers"
    levels = md.get(key)
    if levels is None:
        return None
    if not isinstance(levels, list):
        return None
    total = _ZERO
    try:
        for level in levels:
            if not isinstance(level, dict):
                continue
            raw_px = level.get("px")
            if isinstance(raw_px, dict):
                raw_px = raw_px.get("value")
            if raw_px is None:
                continue
            if parse_wire(raw_px) == price:
                total += parse_wire(level.get("qty", "0"))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return total


def _order_body(resp: Any) -> dict:
    """The order object from a create/read response — tolerate {'order': {...}} and flat shapes."""
    if not isinstance(resp, dict):
        return {}
    inner = resp.get("order")
    return inner if isinstance(inner, dict) else resp


def venue_order_id(resp: Any) -> Optional[str]:
    """The venue's order id, or None if the response does not carry one.

    ⛔ THE FIELD IS `id`. It is not `orderId` and not `order_id`, and getting this wrong is not a
    cosmetic bug — it disables the entire maker SILENTLY: no id ⇒ `poll_fills` skips the order ⇒
    no fill, no commission, no inventory ⇒ both caps read a permanent zero position ⇒ `_cancel`
    never sends a cancel, so every reprice ADDS a resting order ⇒ the teardown sweep skips it and
    the process exits printing a clean teardown over live orders.

    Returns None rather than raising, because the caller must treat a missing id as
    CANNOT-VERIFY (the order may well be resting) rather than as a failed placement.
    """
    body = _order_body(resp)
    raw = body.get("id")
    return str(raw) if raw else None

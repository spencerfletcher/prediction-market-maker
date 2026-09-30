"""The per-venue state-path split (TODO ).

Both makers shared one MAKER_STATE_FILE; the 2026-07-31 guards made the mixed state
safe-but-noisy, and four recorded edges rode on the real fix: a Kalshi start resetting a Poly
record's orders, the Poly preflight certifying a KALSHI record from a Poly venue read (the
symmetric hole), a record with NO names sailing past every name-shape guard, and the dust-sign
asymmetry. The split closes the first three STRUCTURALLY — venue is decided by which FILE a
store opens, not by heuristics over the record's contents — and the fourth is fixed here
because any real position with NO record is unknown by definition, whatever its sign.
"""
from __future__ import annotations

from decimal import Decimal

from bot.core import maker_state


# ── path + classification ────────────────────────────────────────────────────

def test_venue_path_derives_a_sibling_file_per_venue():
    assert maker_state.venue_path("logs/maker_state.json", "poly") == (
        "logs/maker_state_poly.json")
    assert maker_state.venue_path("logs/maker_state.json", "kalshi") == (
        "logs/maker_state_kalshi.json")


def test_run_id_prefixes_classify_the_venue():
    """polymm- is the Poly maker's prefix (old `polymm-<ts>-<hex>` AND the new mode-stamped
    `polymm-real-<ts>-<hex>`); real-/dry- are the Kalshi maker's documented mode stamps."""
    assert maker_state.venue_of_run_id("polymm-1785512559-2e1783") == "poly"
    assert maker_state.venue_of_run_id("polymm-real-example-run") == "poly"
    assert maker_state.venue_of_run_id("real-1753900000") == "kalshi"
    assert maker_state.venue_of_run_id("dry-1753900000") == "kalshi"
    assert maker_state.venue_of_run_id("mystery-123") is None
    assert maker_state.venue_of_run_id("") is None


def test_no_legacy_file_means_a_plain_fresh_store(tmp_path):
    base = str(tmp_path / "maker_state.json")
    store = maker_state.store_for_venue("poly", base_path=base)
    assert store.path == maker_state.venue_path(base, "poly")


# ── the dust-sign asymmetry () ────────────────────────────────────

def test_a_real_position_with_NO_record_is_unknown_whatever_its_sign():
    """Pre-fix: at exactly |qty| == _DUST with no record, the magnitude clause did not fire
    and the sign clause decided asymmetrically — negative dust was planned for AUTO-FLATTEN
    (moving money against a basis we do not own), positive refused. A position with no record
    is unknown BY DEFINITION; the sign of the venue's number is not evidence of ownership."""
    dust = maker_state._DUST
    for qty in (dust, -dust, Decimal("5"), Decimal("-5")):
        plan = maker_state.assess_recovery(None, [], {"t": qty})
        assert plan.action == "refuse" and plan.reason == "unknown_position", qty


def test_recorded_positions_keep_the_shrink_exemption_and_sign_check():
    state = maker_state._to_state({
        "run_id": "polymm-x", "pid": 1, "mode": "real", "started_ts": 1.0,
        "clean_exit": False, "tickers": ["t"], "orders": {},
        "inventory": {"t": "12"}, "realized_pnl": "0", "loss_cap": "0"})
    shrink = maker_state.assess_recovery(state, [], {"t": Decimal("5")})
    assert shrink.reason == "live_venue_state", "same-sign shrink stays attributable"
    flipped = maker_state.assess_recovery(state, [], {"t": Decimal("-5")})
    assert flipped.reason == "unknown_position", "the sign flip stays unknown"


def test_a_legacy_file_beside_a_venue_file_is_refused_with_the_move_out_remedy(tmp_path):
    """Both files present ⇒ refuse, and the remedy is to move the legacy file OUT (the venue
    file already carries the ledger). Contrast: the e2e pin covers the only-ledger case."""
    import pytest
    from bot.core import maker_state as ms
    base = str(tmp_path / "maker_state.json")
    (tmp_path / "maker_state.json").write_text("{}")
    open(ms.venue_path(base, "poly"), "w").write("{}")
    with pytest.raises(SystemExit) as excinfo:
        ms.refuse_legacy_state(base)
    msg = str(excinfo.value)
    assert base in msg and "move it out of logs/" in msg and "only ledger" not in msg, msg
    ms.refuse_legacy_state(str(tmp_path / "absent.json"))      # absent = the normal path

"""Maker tape schemas: the header of every tape the maker writes and the default tape paths.

The `DEFAULT_*_CSV` paths are repo-anchored and fixed at import. `bot.poly_us.maker` re-exports
every name here and `PolyMaker.__init__` reads the paths through that namespace at call time, so
the test sandbox redirects them on `maker`, not here.
"""
from __future__ import annotations

from bot.core import tape_paths

#: Default tape locations. Module-level (rather than inline in `__init__`) so a test can redirect
#: them in one place — a suite that writes to the production tape puts fabricated rows on the same
#: file a real run appends to, and once they are interleaved nothing downstream can tell them apart.
DEFAULT_QUOTE_CSV = tape_paths.QUOTES_CSV
DEFAULT_CYCLE_CSV = tape_paths.CYCLES_CSV
DEFAULT_FILL_CSV = tape_paths.FILLS_CSV
#: ⛔ A FOURTH tape, created ONLY when `--order-ttl-s` is armed. A dedicated file rather than new
#: columns on the three above, for two reasons: an OFF-mode run must be byte-identical (a widened
#: header would freeze-rotate every existing tape on the next start of a run that does not even use
#: the feature), and an order EXPIRY is a per-order terminal event with no home on a per-cycle or
#: per-fill row. This is where enforcement quality is MEASURED continuously rather than assumed
#: from one experiment.
DEFAULT_TTL_CSV = tape_paths.TTL_CSV
#: ⛔ A FIFTH tape — the adverse-exit counterfactual, kept OFF `log.warning`: the run log is subject
#: to rotation and retention no tape discipline protects, so the sample could silently stop
#: growing (the private design notes §3.5). A dedicated file, for the TTL tape's reasons:
#: a breach is a per-EPISODE terminal event with no home on a per-cycle or per-fill row, and
#: widening an existing header would freeze-rotate a tape every consumer folds.
DEFAULT_ADVEXIT_CSV = tape_paths.ADVEXIT_CSV
#: The ORDER EVENT tape: one row per venue ANSWER about one of our orders (placed, refused,
#: cancelled, filled, expired, sighted alive after a cancel). LOG-ONLY — nothing reads it in-run.
#: Created lazily on the first event, like the ADVEXIT tape. Semantics: data_dictionary.md.
DEFAULT_ORDERS_CSV = tape_paths.ORDERS_CSV
DEFAULT_AUDIT_SHADOW_CSV = tape_paths.AUDIT_SHADOW_CSV
# ⛔ COLUMN SEMANTICS, UNITS AND BLANK MEANINGS LIVE IN the private design notes — one line each
# here, and the dictionary is the owner. `run_id` is the LAST column on all three tapes:
# append-last keeps the name-keyed DictReader consumers safe across a schema change.
_QUOTE_HDR = ["ts", "cycle", "slug", "tick", "bid", "ask", "my_bid", "my_ask", "improved",
              "action_bid", "action_ask", "queue_ahead_bid", "queue_ahead_ask",
              "inventory", "allow_bid", "allow_ask", "status", "read_ms", "sample_gap_s",
              # Free book-stats: the CUMULATIVE counter, so Δ between rows is flow. LOGGING-ONLY
              # floats (nothing quotes, sizes or gates off these). BLANK = venue omitted stats.
              "shares_traded", "last_trade_px", "last_trade_qty", "last_trade_age_s",
              # The touch NET of our own resting size (`net_of_self_touch`) — the self-clean
              # per-cycle baseline; equals the raw touch whenever we rest nothing.
              "net_bid", "net_ask",
              # Which book served this cycle; partitions the tape for the ws-vs-REST accuracy
              # read. Calibrate ws accuracy on {ws, ws_quiet} only — the rest ARE the REST book.
              "book_src",
              # my_*_size = what THIS cycle intends to rest AFTER the cooldown reducer;
              # resting_*_qty = the belief REMAINDER at the END of the cycle (post-action).
              # ⚠️ THE ROW MIXES TWO SNAPSHOTS: `net_*` is PRE-action, `resting_*_qty` POST-action
              # — same expression, different instants. Never reconstruct one from the other.
              # ⚠️ A BELIEF, not a venue read, and in SHADOW/DRY these describe orders that never
              # reached the venue.
              "my_bid_size", "my_ask_size", "resting_bid_qty", "resting_ask_qty",
              # One `QUOTE_REASONS` value per side, on EVERY row incl. skips. Read
              # `quote_reason`'s docstring before grouping — blank here is a WRITER BUG.
              "reason_bid", "reason_ask",
              # ⛔ EXISTS BECAUSE `status` CANNOT ANSWER THE QUESTION: `adverse_latch` is fourth
              # in the precedence chain and skips are written before the chain runs at all. Read
              # off the latch map directly, so it is INDEPENDENT of that chain. A STATE flag,
              # not a duration.
              "latch_active",
              # What `place_limit_gtc`'s crossing guard SAW on this cycle's last place/replace —
              # a SECOND, INDEPENDENT book from `bid`/`ask`. ⚠️ ONE ROW CARRIES ONE GUARD READ
              # (the last placement), so never join these columns to a specific side.
              "guard_bid", "guard_ask", "guard_age_s", "guard_src", "guard_refused",
              # What the rebate-step rule reached on this book this cycle; join `my_*_size` for
              # which side. ⛔ `sized:N` is NOT a claim that the fill earned anything — the venue
              # rounds PER FILL INCREMENT and the increment is the TAKER's choice.
              "rebate_step",
              # The WS witness that overrode a stale-REST cross (`guard_src=ws_over_stale_rest`
              # rows only). Pair `guard_ws_age_s` with `guard_age_s` — the override is auditable
              # only as the two ages together.
              "guard_ws_bid", "guard_ws_ask", "guard_ws_age_s",
              # Same `_parse_book_stats` block as the flow columns, no extra venue read.
              # `open_interest` is a LEVEL, not a counter: Δ is creation/redemption, not flow.
              "open_interest", "oi_age_s",
              # Which quote mode the RUN ran (`improve`/`join`), stamped per row so the A/B's
              # (run × book) clusters form from the quote tape alone. It says which MODE was
              # armed, never whether this row improved — that is `improved`.
              "quote_mode",
              # WHICH gate silenced an otherwise-healthy cycle: written ONLY on a `status=ok`
              # row with BOTH sides disallowed, blank everywhere else (every other stand-down
              # already names itself in `status`). DERIVED from flags the quote path already
              # computed — it decides nothing.
              "hold_cause",
              # ── I1/I2 OBSERVABILITY (the private design notes § 7). ⛔ EVERY
              # COLUMN BELOW IS TAPE-ONLY: no branch in this module reads one, and quoting is
              # byte-identical without them. BLANK MEANS NOT OBSERVED — NEVER ZERO, on all five.
              # I1: the belief `_reach_permits` reads (`self.inventory`), signed contracts, at
              # the instant this row is written — NOT `inventory` above, which is the value the
              # caller snapshotted earlier in the cycle; a REPLACE's own cancel-reconcile can
              # move the belief between the two, and that difference is the point.
              # `venue_position_src` is the `booked_via` of the last fill that moved it
              # (ws/poll/verify/activities/cross), or `carry` while nothing has moved it.
              "venue_position", "venue_position_src",
              # I2: the last create ACK span on this book since the previous row (the client's
              # `last_ack_lag_ms`, ms), the last cancel read-back verdict on this book since the
              # previous row, and the `_unresolved_exposure` term `_reach_permits` actually
              # evaluated (GROWTH branch only — the shrink exemption returns before that term,
              # and then this is blank, which is NOT the same as the term being 0).
              # ⚠️ ONE ROW CARRIES ONE OF EACH, from whichever SIDE produced it last — never
              # join these to a specific side, exactly as for the `guard_*` cells.
              "ack_lag_ms", "cancel_readback", "unresolved_exposure",
              # ⛔ THE HOT-SLATE EPOCH. `self.slate_epoch`, 0 at launch and
              # +1 on every applied slate file — the join key that partitions a day-long child's
              # tape into the book sets it actually ran. NEVER BLANK: a real 0 is written, and a
              # blank cell means a pre-P0 tape era.
              "epoch",
              # The game's `state` (`pre`/`in`/`post`) off the clock guard's `latest.json` read,
              # once per cycle. BLANK = no row for this book (no game, or unread); `unknown` = a
              # row exists but its state is blank, unparseable or older than
              # `CLOCK_GUARD_STALE_S`. TAPE-ONLY: nothing quotes, sizes or gates off it.
              "game_phase",
              # The book this row's decision read:
              # its venue `transactTime` (raw string) and the feed's wall receipt of the frame the
              # WS cache served, both captured at the read. TAPE-ONLY. Blank = not observed.
              "book_transact_time", "book_recv_ts",
              "run_id"]
#: S0 per-cycle counters. `audit_max_age_s`, `audit_age_unknown`,
#: `feed_dropped` and `s0_closure_gap` are derived at write time; the rest are summed into `PolyMaker._s0` beside
#: `_extra_requests` and folded with it.
_S0_COLS = ("readback_ok", "readback_error", "readback_banned", "readback_not_found",
            "readback_audit", "readback_skips", "forced_full", "feed_dropped",
            "due_reads_failed", "due_reads_failed_lag", "audit_max_age_s",
            "listing_reads", "reprice_requests", "reconcile_reads", "other_requests",
            "audit_age_unknown", "s0_closure_gap")
#: Closure: Σ these == the cycle's `requests`; `s0_closure_gap` writes the difference.
_S0_CLOSURE = ("listing_reads", "readback_ok", "readback_error", "readback_banned",
               "readback_not_found", "reprice_requests", "reconcile_reads", "other_requests")
#: The two fill-audit levers, kept distinguishable per row: `audit_mode` = `wave` (global
#: forced-full slot) | `dephase_27s` (`--audit-dephase`); `shadow300_*` = the LOG-ONLY 300 s
#: interval shadow's per-cycle roll-up of `_AUDIT_SHADOW_HDR` rows. Folded like S0.
_AUDIT_COLS = ("audit_mode", "shadow300_skipped_reads", "shadow300_late_fills",
               "shadow300_late_contracts", "shadow300_max_extra_delay_s",
               "shadow300_blind_invisible")
#: S0b per-cycle subcounters (other_requests trace). TAPE-ONLY, folded like S0:
#: each names a charge the request tape cannot key per site (ws_fill_audit_contract § 4).
_S0B_COLS = ("book_read_presend_refused", "guard_rest_reads", "guard_refused_creates",
             "guard_rest_uncharged", "other_order_calls_create", "other_order_calls_cancel",
             "other_order_calls_get", "other_order_calls_listing")
#: MAKER BOOK SMOOTHER per-cycle counters, folded like S0. BLANK when the
#: smoother is OFF; `bs_attempted` = `bs_sent` + Σ `bs_deferred_*`.
_BS_COLS = ("bs_attempted", "bs_sent", "bs_sent_priority", "bs_deferred_stale",
            "bs_deferred_reverify", "bs_deferred_outage", "bs_deferred_guard",
            "bs_deferred_audit")
#: One row per live AUDIT read (`readback_audit` class, never a teardown poll) the 300 s shadow
#: would have SKIPPED. Mandatory reads (absent, moved/unparseable listing cum, TTL, conditional
#: poll off, teardown, cancel/reconcile) never get a row: they are not savings.
_AUDIT_SHADOW_HDR = ["ts", "run_id", "cycle", "row_kind", "audit_mode", "slug", "side",
                     "order_id",
                     "live_read_verdict", "live_cum_before", "live_cum_after",
                     "fill_discovered_by_this_read", "contracts_discovered",
                     "ws_already_booked", "listing_cum_moved", "blind_invisible",
                     "counterfactual_age_s", "counterfactual_next_read_mono",
                     "listing_caught_after_s", "ws_caught_after_s", "extra_delay_s",
                     "inventory_after", "at_cap", "reach", "gross_exposure"]
_CYCLE_HDR = ["ts", "cycle", "wall_s", "requests", "req_per_s", "markets_total", "markets_quoted",
              "markets_skipped", "missed_cycles", "max_staleness_s", "actions", "paused",
              "rss_mb", "avail_mb", "swap_free_mb", "ws_stale_rereads", "ws_capped",
              "ws_outage",
              # ⛔ On a frame-alive socket the C-a stale-re-read path is UNREACHABLE for a quiet
              # book, so the periodic re-verify is the only per-book freeze detector left.
              # `ws_reverify_stale_cache` > 0 is the SILENT-UNSUBSCRIBE signal; read it beside
              # `ws_reverifies` (0 re-verifies means the bound was UNEXERCISED, not clean).
              "ws_reverifies", "ws_reverify_stale_cache",
              "ws_down_s",
              # THE OPEN OUTAGE EPISODE'S KIND (`socket_close` / `partial_freeze`), blank when
              # no episode is open; and the count of RECOVERED socket-close episodes inside the
              # rolling WS_BOUNCE_WINDOW_S. `ws_bounce_recent` is always an integer — a real 0
              # is written, never blank (the `latched_books` convention). The pair is what makes
              # a budget halt readable after the fact: which mode, and how dense.
              "ws_episode_kind", "ws_bounce_recent",
              "halt_reason",
              # Books on THIS run's slate currently latched — the per-cycle roll-up of the quote
              # tape's `latch_active`; a real 0 is written, never blank. Off-slate latches are
              # EXCLUDED. A CONVENIENCE for spotting a latch storm; per-book truth is the quote
              # tape.
              "latched_books",
              # S0 fill-audit counters (ws_fill_audit_contract § 2).
              # LOG-ONLY: nothing reads them back. Same window as `requests`. Before the orphan
              # trio, which with epoch/requote_s/run_id stays the pinned tail.
              *_S0_COLS, *_AUDIT_COLS, *_S0B_COLS, *_BS_COLS,
              # In-run ORPHAN rail — RUN-CUMULATIVE, not per-cycle: read as a step function and
              # diff adjacent rows for "when". Nonzero `orphans_seen` = the venue held an order
              # this process never recorded. `orphans_reported` needs a HUMAN: a listed order we
              # could not attribute and did not adopt, so its exposure is UNCOUNTED for the rest
              # of the run. Taped here rather than on the TTL tape because that tape is not
              # written at all without `--order-ttl-s`.
              "orphans_seen", "orphans_cancelled", "orphans_reported",
              # ⛔ THE HOT-SLATE EPOCH + THE CADENCE THAT CYCLE RAN. Both
              # are the LIVE values (`slate_epoch`, `requote_s`), never the launch line's: a
              # day-long child re-registers its cadence arm at every reseat, so the cadence
              # corpus keys on this pair and not on the manifest's single `requote_s`.
              # Never blank; a blank cell is a pre-P0 tape era.
              "epoch", "requote_s",
              "run_id"]
# ⚠️ `commission_order_total` and `predicted_rebate_on_cum` are per-ORDER quantities on a
# per-INCREMENT row — see `Fill`. Total them by taking the LAST row per `order_id`, never by
# summing the column.
#: ⛔ Never a belief row: every row is written AFTER the venue answered. `cum_filled_qty` is set on
#: filled_* and parked_alive rows only; `venue_ts` only when the answering body carries `lastTransactTime`.
#: REWARD-OWN-SHARE: `intent_id` on placed/place_refused/send_unknown/send_resolved; `sent_ts` =
#: the client's create-send instant; `cert_ref` = `run_id|lane|cert ts` on send_resolved only.
_ORDERS_HDR = ["ts", "venue_ts", "slug", "side", "order_id", "event", "price", "size",
               "cum_filled_qty", "run_id", "intent_id", "sent_ts", "cert_ref"]
_FILL_HDR = ["ts", "slug", "side", "order_id", "price", "size", "filled_qty", "cum_filled_qty",
             "commission_order_total", "commission_verdict", "predicted_rebate_on_cum",
             "queue_ahead", "time_to_fill_s", "improved", "order_state",
             "mid_at_fill", "mid_age_s", "avg_px", "late_booked", "booked_via",
             "best_bid", "best_ask", "book_src", "net_bid_place", "net_ask_place",
             # BOOKING-instant touch, that frame's content age, and the venue-measured
             # trade→booking lag — ⛔ NOT a fill-instant mark; most rows are booked by a REST
             # poll one or more requote intervals after the trade.
             "booking_bid", "booking_ask", "booking_touch_age_s", "fill_stamp_lag_s",
             "venue_ts",
             # NET-OF-SELF booking touch: most improved-fill stamps were OUR OWN quote's width,
             # so the self-inclusive columns above cannot answer the improve-profit question.
             # Blank in shadow/DRY, when late_booked, and when the net side empties.
             "booking_net_bid", "booking_net_ask",
             # ADVERSE-LATCH RULE INPUTS — populated on the ONE probe-lane fill whose round trip
             # armed a latch, blank on every other row and every other lane. `latch_rule` is the
             # assignment MECHANISM behind `latch_ban_s` (drawn arms are independent of severity;
             # the retired `sev_mult` ladder was not), and is ABSENT entirely on pre-2026-09-01
             # tapes — which is how the eras are told apart.
             "latch_hs", "latch_hs_src", "latch_ratio", "latch_ban_s", "latch_fallback",
             "latch_rule",
             # Was the private order/fill WS subscribed when this increment was booked — 1/0,
             # DELIBERATELY not the tape's Y/N spelling: this column exists to be averaged into
             # a per-fill blind duty cycle, and 1/0 is the form that arithmetic reads.
             "feed_subscribed",
             # THE REQUOTE-AWARE FILL CLOCKS — `time_to_fill_s` restarts on every REPLACE and so
             # cannot separate "we requoted into a fill" from "the market came to us";
             # `order_rest_s` is the honest per-order age, `price_rest_s` the side's continuous
             # time AT THIS PRICE. Blank means CANNOT-DATE, never 0.
             "order_rest_s", "price_rest_s",
             # ⛔ THE HOT-SLATE EPOCH THIS FILL WAS BOOKED UNDER. The
             # epoch→arm map lives in the supervisor journal, so this cell is what lets a fill
             # be attributed to the cadence/size arm the book was seated with. Never blank.
             "epoch",
             "run_id"]
#: ONE row per TTL-relevant observation. `run_id` last, like the other three tapes.
#:   event  — the vocabulary is CLOSED and each value is a different claim:
#:     `stamped`        a create went out carrying this deadline (the denominator).
#:     `expired`        the VENUE said so. The only value that is evidence of enforcement, and
#:                      `lag_s` is an UPPER bound bounded by our poll cadence, never a
#:                      venue-measured latency.
#:     `purged_past_deadline`  vanished from the order store past its deadline. CONSISTENT with
#:                      expiry, never proof of it; changes NO retirement decision.
#:     `stale_deadline` the venue is not holding our deadline. We cancel; the next cycle
#:                      re-places with a fresh one.
#:     `not_enforced`   ⛔ past deadline + grace and STILL RESTING — the venue accepted the field
#:                      and does not act on it. TTL mode is disabled for the rest of the run.
#:     `disabled`       TTL mode turned itself off; `verdict` carries why.
#:   `lag_s` = observed − deadline (blank when either is unknown).
_TTL_HDR = ["ts", "event", "slug", "side", "order_id", "deadline_ts", "observed_ts", "lag_s",
            "state", "verdict", "run_id"]
#: The adverse-exit counterfactual, ONE ROW PER MARK-TRIPWIRE BREACH (breaches only, never per
#: cycle). Column semantics: the private design notes.
#:   resolves_at    the epoch this run was given, or BLANK. ⛔ Blank is an ABSENCE and `reason`
#:                  says which — never 0, never "now".
#:   ttr_h          hours to that instant, signed. NEGATIVE is a real state (the stamp is 00:00Z
#:                  of the slug's EVENT date, a LOWER bound), not a parse error.
#:   side           `bid` = a long exits into the bid; `ask` = a short covers at the ask.
#:   crossable_px   the touch price that exit would take; `depth` its displayed qty.
#:   would_cross    `YES` only when the book resolves inside 24 h AND displayed depth covers the
#:                  whole position. ⛔ DATA ONLY: this maker is `post_only=True` always and has
#:                  no taker path — a YES is evidence, never an instruction.
#:                  ⛔ ON THE PROBE LANE `YES` IS UNREACHABLE BY CONSTRUCTION (in-play books whose
#:                  event-date stamp is already PAST, so the `0 < ttr < 24 h` limb cannot hold),
#:                  SO A FUTURE "n>=20 WITH 0 YES" IS NOT EVIDENCE AGAINST CROSSING.
#:   reason         blank when a resolve-at was supplied; see ADVEXIT_UNDATED / ADVEXIT_NO_MAP.
_ADVEXIT_HDR = ["ts", "slug", "resolves_at", "ttr_h", "side", "crossable_px", "depth", "inv",
                "would_cross", "reason", "run_id"]
_SLATE_CHANGES_HDR = ["ts", "run_id", "epoch", "slug", "action", "size", "mode", "requote_s",
                      # ⛔ THE ADOPTED POSITION AND ITS BASIS. `adopt` rows
                      # only. This is the ONLY record of a mid-run carry: the run manifest's
                      # `carries` column is written at launch, so without these two cells
                      # `poly_teardown_row.price_realized` replays an adopted book from FLAT and
                      # books its first reducing fill's GROSS PROCEEDS as realized.
                      "qty", "basis"]

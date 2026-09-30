# Changes since the last public snapshot

Subsystem level. Tags: **[IMPLEMENTED]** code in this tree; **[TESTED]** a test in this tree
exercises it and goes red when the mechanism is removed. No dates, no run identifiers, no values.

## Added

- **Maker primitive and schema extraction** — pure modules beside the engine:
  `bot/poly_us/accounting.py` (average-cost fill accounting, marks, maker-rebate arithmetic, exact
  `Decimal`), `bot/poly_us/quote_policy.py` (join-or-improve pricing, size parsing and refusal,
  cap and side policy) and `bot/poly_us/maker_schema.py` (tape schemas, records,
  default tape paths). One owner per fact: analytics and tests import these instead of the live
  engine. **[IMPLEMENTED]**
- **Canonical repo-anchored tape defaults** (`bot/core/tape_paths.py`) — every maker tape path
  spelled once, anchored to the repository root rather than the working directory, and resolved
  at call time so a sandbox can redirect it. **[IMPLEMENTED]**
- **Legacy shared-state refusal** (`bot/core/maker_state.py`) — the retired single shared state
  file is not migrated to the per-venue ledgers; its presence at start refuses the start and
  prints the remedy. **[IMPLEMENTED]**
- **Import-boundary pin** (`tests/test_import_boundaries.py`) — nothing under `bot/` imports
  `scripts.*`, at module level or inside a function. **[IMPLEMENTED] [TESTED]**
- **Request tape** (`bot/core/request_tape.py`, rotation from `bot/core/spread_tape.py`) — one row
  per HTTP send to the venue gateway, from the budget funnel and the HTTP transport, correlated by
  a context variable; pure observability, a write failure never fails a request; size-capped
  rotation. **[IMPLEMENTED]**
- **Route-scoped ban latch** (`bot/core/venue_budget.py`) — a repeat or venue-timed limiter hit
  arms a shared latch for the sending route; every non-maker send on the route checks it before
  acquiring and again at dispatch; a paced ramp follows a lifted ban. **[IMPLEMENTED]**

## Changed

- **`bot/poly_us/maker.py` is the engine only** — the async cycle, feed ladder, teardown and
  recovery seams. The moved names are re-exported for compatibility; new consumers import the
  owning module. **[IMPLEMENTED]**
- **The Polymarket US client's HTTP transport records each send** to the request tape (status,
  send and response instants, connection setup); it decides nothing. **[IMPLEMENTED]**

## Removed

- The dormant Kalshi maker stack — the engine, its launcher, its queue tracker and trade feed —
  and the position-reconciliation module, with their tests. The Kalshi venue client, book feed,
  fees and scanner remain with their tests. **[IMPLEMENTED]**

## Test harness

- Parallel workers via `pytest-xdist` (a hard dependency; see `pytest.ini`). **[IMPLEMENTED]**
- The public conftest redirects every operational-rail default per test; those defaults are
  absolute paths under the repository root, so changing the working directory alone would not
  sandbox them. The private suite's log-directory write guard is not exported. **[IMPLEMENTED]**
- Test count: `654` (test functions found by AST at export; the pytest run collects more
  through parametrize).

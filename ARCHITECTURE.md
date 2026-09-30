# Architecture

A technical map of the maker engine. For *why* each rail exists — the failure classes behind
them — see [`CASE_STUDY.md`](CASE_STUDY.md). Claim tags are defined in [`README.md`](README.md):
**[IMPLEMENTED]**, **[TESTED]**, **[OBSERVED]**.

## One program, a shared core, a Kalshi venue layer

```
bot/
  poly_us/    maker.py        the async engine: quoting cycle, feed ladder,
                              teardown, recovery seams
              accounting.py   exact fill accounting, marks, maker-rebate arithmetic
              quote_policy.py quote prices, sizing, cap and side policy
              maker_schema.py tape schemas, records, default tape paths
              WS book feed, private order feed, side semantics, venue client
  kalshi/     venue client, exact-Decimal L2 book feed from deltas, fees, scanner
  core/       money, durable writes, per-lane crash state, venue budget,
              venue backoff, repo-anchored tape paths, request tape,
              teardown certification, run manifest, alert delivery records,
              feed health, config, logging, redaction
scripts/      an operator cancel tool (the Polymarket US launch shim and the
              post-exit reconcile tool are withheld)
tests/        pure, mocked, no network
```

**The Kalshi layer stays separate on purpose.** The venues differ in order semantics (an ask on
one is a short buy priced in the long side's space, not at its complement), in fee sign (a maker
credit on one, a maker fee on the other), in book transport (full snapshots versus L2 deltas) and
in queue observability. Folding the Kalshi client into the Polymarket code would put `if venue ==`
branches through the money path, which is the last place that should carry venue conditionals.
The Kalshi client, book feed, fee model and scanner hold `Decimal` end to end; no maker engine
runs on them in this tree. **[IMPLEMENTED] [TESTED]**

## Pure logic out of the engine

The maker's money arithmetic, quote policy and tape schemas were pulled out of the live async
engine into pure modules: no maker state, no I/O, no clock (a timestamp helper takes its clock as a
parameter). The rule is one owner per fact — a number, a schema or a path lives in one module and
the others import it — so analytics and tests read fill accounting or a tape header without
importing the engine as a utility library. `maker.py` re-exports the moved names for
compatibility; new consumers import the owning module. A separate pin keeps every module under
`bot/` from importing `scripts.*`, at module level or inside a function, so the library never
depends on an operational entry point. **[IMPLEMENTED]** (the import boundary is **[TESTED]**)

## Data → decision → execution → settlement

The Polymarket maker, per market, every requote interval. The order of the gates is the design.

```mermaid
flowchart TD
    START([cycle tick]) --> PAUSE{"is_paused()<br/>kill switch"}
    PAUSE -- tripped --> TEARDOWN[["halt into full teardown<br/>(not a bare exit)"]]
    PAUSE -- clear --> BUDGET{"venue budget:<br/>ban standing?"}
    BUDGET -- banned --> SKIP["refuse this market<br/>this cycle"]
    BUDGET -- token --> WS{"WS feed healthy?"}

    WS -- dark --> LADDER[["degradation ladder:<br/>reduced set / probation / halt"]]
    WS -- healthy --> AGE{"book CONTENT age<br/>within bound?"}
    LADDER --> AGE

    AGE -- "too old" --> REST["cache-busted REST re-read<br/>of that one book"]
    AGE -- fresh --> TOUCH
    REST --> TOUCH["parse the touch"]

    TOUCH --> READABLE{"both sides<br/>readable?"}
    READABLE -- no --> SKIP2["refuse this market<br/>this cycle<br/>(unreadable is not 'wide')"]
    READABLE -- yes --> TICK{"tick resolves<br/>for this market?"}

    TICK -- no --> SKIP2
    TICK -- yes --> QUOTE["compute quotes:<br/>join, or improve one tick<br/>where the spread admits it<br/>· record which"]

    QUOTE --> FLOOR{"credit clears the<br/>rounding floor<br/>at this price and size?"}
    FLOOR -- no --> SKIP2
    FLOOR -- yes --> INV{"inventory cap:<br/>which sides may quote?"}

    INV --> ACTION{"quote_action<br/>· Decimal compare"}
    ACTION -- "price unchanged" --> HOLD["HOLD — keep queue position"]
    ACTION -- "price moved" --> REPLACE["cancel, then place<br/>(never amend to reprice)"]

    HOLD --> POLL
    REPLACE --> POLL["poll fills · drain order-WS first,<br/>REST verifies · book idempotently<br/>on cumulative quantity"]

    POLL --> CAP{"loss cap breached?<br/>session axis OR<br/>lifetime account axis"}
    CAP -- breached --> TEARDOWN
    CAP -- clear --> NEXT([sleep to next tick])
    SKIP --> NEXT
    SKIP2 --> NEXT
```

**Data.** A book arrives either as a WebSocket snapshot into a per-book cache or as a cache-busted
REST read. Freshness is a *content* signal — the clock advances only when the top of book actually
changes — because receipt recency is blind to a feed that keeps re-sending a frozen book.
**[IMPLEMENTED]**

**Decision.** Quotes are computed from the touch and the resolved tick; the credit floor and the
inventory cap decide which sides may quote; `quote_action` compares `Decimal`s, so an equal price
in a different string form is a hold, not a cancel-and-replace. **[IMPLEMENTED]**

**Execution.** Every request passes the shared venue budget (`bot/core/venue_budget.py`) inside
the client, so the maker cannot bypass it by construction. An order intent is written durably
before the order is sent. Cancel-then-replace happens only where our own price moved; a resting
order that keeps its price keeps its queue position. **[IMPLEMENTED]** (the budget is
**[TESTED]**)

**Settlement.** Fills are drained from the private order feed first and verified by REST; booking
is idempotent on cumulative quantity, so the feed can only make the maker faster, never blinder.
When the venue's order store disowns an order, the maker walks the venue's trade ledger to heal
belief and marks recovered fills on the tape. Realized P&L, rebate, and settlement are recorded as
separate channels and never pre-summed. **[IMPLEMENTED]** (fill draining and booking
are **[TESTED]** through the order feed and client suites; the maker's cycle is not)

Four things in the graph are load-bearing and easy to get wrong:

- **The pause check is the first statement.** After the book read it has already spent a request
  and decided a quote.
- **The credit floor is a gate, not a post-hoc filter.**
- **`quote_action` compares `Decimal`s.** A string compare turns every hold into a
  cancel-and-replace, forfeiting queue position on every cycle, invisibly.
- **The loss-cap check sits after the fill poll**, so a breach halts inside the cycle that
  discovered it rather than one cycle later with quotes live in between.

## Inventory and the caps

Inventory is capped in **fills, not contracts**, because a contract cap is a different constraint
at different sizes and silently changes the experiment when size changes. Caps are per market with
a gross-exposure cap on top. On reaching the cap the maker stops quoting the side that would add
and keeps quoting the side that reduces; a reducing quote is sized to the actual inventory, never
to the configured size, because a full-size reducer fills through zero and opens the opposite
position. **[IMPLEMENTED]**

## The rails

These hold regardless of configuration.

- **Venue request budget** (`bot/core/venue_budget.py`). One token bucket per source address,
  shared by every process on the host through a locked file, because the CDN in front of the
  venue limits the *address*, not the process — per-process pacing cannot see the sum. Priority
  classes: a live maker outranks operator tools, which outrank collectors, and a waiter never takes
  a token while a higher class is waiting. A limiter response sets a ban flag that every acquirer
  refuses on, the maker included, because every request issued during a ban extends it. A repeat
  or venue-timed limiter hit also arms a shared latch for the sending route (source address); every non-maker send on
  that route checks it before acquiring and again at dispatch, and after a ban lifts the pacer
  ramps back rather than refilling at once. A
  missing file starts full; a corrupt file refuses until repaired — a recovery call cannot spend
  an unknown budget. **[IMPLEMENTED]** (the bucket, priority and ban rules are **[TESTED]**)
- **Venue-health backoff** (`bot/core/venue_backoff.py`). A separate, advisory latch: any producer
  may write it, only a client constructed to obey it reads it, and the money path never does. It
  is fail-open by construction (missing, corrupt or expired means no backoff, loudly on the corrupt
  path) because a latch that cannot lapse would silently block launches. Severities are ordered,
  a deadline never moves backwards, and release is expiry, never an explicit clear. The budget and
  the latch classify separately on purpose: the budget arms only on a limiter signal, since a false
  ban there stops the maker too. **[IMPLEMENTED] [TESTED]**
- **Freshness.** Per-book content age from the venue's transaction time, a slate-wide "nothing
  moved" reconnect predicate gated on whether books *should* be moving, and a periodic fresh REST
  re-verify as the hard bound on trusting the WS cache. Disagreement between the two arms is read
  according to which arm served the quote. **[IMPLEMENTED]**
- **Loss ledger.** Durable on two axes: the session, and the lifetime sum of per-lane loss-to-date
  across the account, each lane floored at zero so one lane's profit cannot buy another's loss
  budget. It survives process death; an in-process counter would reset on every restart.
  **[IMPLEMENTED]**
- **Teardown certification** (`bot/core/teardown_cert.py`). One append-only row per teardown,
  written from the only place that holds a post-teardown venue verdict. Two fail-closed
  directions: absence is not certification (a crashed teardown writes nothing and the reader
  requires an operator attestation), and cannot-verify is not flat (an unreadable venue records
  *not certified*, which is a stronger statement than *no record*). A write failure never stops a
  teardown; evidence must not raise into the moment real orders are being cancelled.
  **[IMPLEMENTED]**
- **Run manifest** (`bot/core/run_manifest.py`). The resolved launch configuration, one
  append-only row at start, read by header name so old rows stay valid. Evidence, not a gate: a
  write failure logs and returns. **[IMPLEMENTED] [TESTED]**
- **Post-exit recovery** (withheld with the launch tooling). After a teardown whose sweep the
  venue could not confirm, the record stays open with that reason and a separate process owns the
  resting orders: it sends nothing while a ban stands, skips a lane with a live process, lists
  strictly, cancels by id, lists strictly again, and closes the record only on an empty second
  listing. A refusal that never left the host is not an attempt; venue-answered attempts are
  bounded, and at the bound the lane pages once and receives no further requests. It never places.
  **[OBSERVED]**
- **Repo-anchored operational paths** (`bot/core/tape_paths.py`). Every maker tape path is spelled
  once and anchored to the repository root, never the process's working directory: a cwd-relative
  operational path silently reads a different file under another cwd, and a loss cap reading an
  empty ledger is a loss cap that never fires. Defaults resolve at call time (a `None` argument
  becomes the module constant), so a test sandbox can redirect them. **[IMPLEMENTED]**
- **Legacy state refused, not migrated** (`bot/core/maker_state.py`). The old single shared state
  file is retired in favour of per-venue ledgers. A legacy file present at start refuses the start
  with the remedy, whether or not a per-venue ledger exists beside it, so a stray restore never
  sits unnoticed beside the live ledger and a sole ledger is never discarded. **[IMPLEMENTED]**
- **Request tape** (`bot/core/request_tape.py`). One row per HTTP send to the venue gateway,
  written from two seams that each see half the request — the budget funnel (who sent it, how long
  the pacer held it) and the HTTP transport (send and response instants, status, connection setup)
  — correlated through a context variable. Pure observability: it feeds no gate, pacer or retry, a
  write failure is logged once and swallowed, and the live file rotates at a size cap.
  **[IMPLEMENTED]**
- **Alert delivery records** (`bot/core/alert_health.py`). A webhook that has been deleted answers
  with a status, not an exception, so delivery is classified from the response and written to a
  local durable ledger, never reported through the channel being judged. The recorder cannot
  raise: it runs inside the execution lock. **[IMPLEMENTED] [TESTED]**

## Crash and recovery

The design assumption is SIGKILL. Everything follows from the fact that the dying process cannot
write anything at the moment it dies.

```mermaid
sequenceDiagram
    autonumber
    participant M as maker process
    participant D as durable state<br/>(per-lane, fsync'd)
    participant V as venue
    participant R as recovery process
    participant O as operator

    M->>D: begin_run — clean_exit = False<br/>(pessimistic: a crash leaves<br/>the correct value by doing nothing)
    M->>D: write order INTENT, fsync
    M->>V: place order
    V-->>M: order id
    M->>D: record venue id against the intent

    rect rgb(190, 60, 60)
        Note over M: SIGKILL — no finally, no atexit
        M--xM: process gone
    end

    R->>D: read durable state (this lane only)
    D-->>R: clean_exit = False → this was a crash
    R->>V: list open orders (strict)
    R->>V: read positions
    alt any venue read fails
        V-->>R: None (unreadable)
        R->>O: REFUSE — cannot-verify is not flat
    else venue readable
        V-->>R: [] or concrete records
        R->>V: cancel every resting order,<br/>including unattributable ones
        alt position with no matching record
            R->>O: HALT — a flatten moves money<br/>at a price something must choose
        else everything reconciles
            R->>V: second strict listing
            V-->>R: []
            R->>D: close the record, ledger intact
        end
    end
```

`assess_recovery` is a pure function over *(durable state, venue open orders, venue positions)*;
it performs no I/O, which is what makes every branch above a unit test over three inputs.
**[IMPLEMENTED] [TESTED]**

## Invariants

- **Prices, quantities and money are `Decimal`, parsed from the venue's string form.** Never
  `Decimal(float)`; floats only for statistical output. Both venues speak decimal strings on the
  wire, so `Decimal` is the natural type and float is the lossy intermediate.
  **[IMPLEMENTED] [TESTED]**
- **An exception in a position read is cannot-verify, never flat.** `None` and `[]` are distinct
  in the types and in the tests; only a confirmed empty listing may start a run or close a
  record. **[IMPLEMENTED] [TESTED]**
- **Channels are reported separately.** Price-realized, rebate, rewards and settlement are never
  pre-summed; a cap or estimator combines only the channels it names, through its owning
  implementation. **[IMPLEMENTED]**
- **One writer per record, re-read under lock.** The per-venue state file holds several lanes;
  each store binds to one lane, re-reads the whole file under an exclusive lock, and replaces only
  its own subtree. A lane that finds a different run or a live holder inside the lock refuses. A
  document whose lanes are not all well-formed is treated as the mid-write artefact it is, never
  as "fewer lanes". **[IMPLEMENTED]**
- **Cancelling is automated, flattening is not.** A cancel removes exposure; a flatten moves money
  at a chosen price. Unattributable exposure halts for an operator. **[IMPLEMENTED] [TESTED]**
- **Fail toward doing nothing.** An uncertain read is resolved as cannot-verify and the code
  path refuses or holds rather than acting on a guess. This is the implemented intent of each
  rail; it is not a guarantee that no uncertain read can cost money. **[IMPLEMENTED]**

## Testing

Pure, mocked, no network, no credentials. Two disciplines make the suite load-bearing:

- **Mutation testing on safety fixes.** Reverting the fix must turn a specific test red. A green
  suite that stays green with the fix removed has pinned nothing. **[TESTED] [OBSERVED]**
- **Venue behaviour pinned against captured responses**, not hand-written fixtures. A fixture
  written from the same belief as the code can only confirm it. **[TESTED] [OBSERVED]**

A new function is pinned at its production call site with an argument the real producer wrote.
Tests derive expected values from the constant they exercise, so a knob edit never forces a test
edit; the conftest sandboxes every operational rail with autouse fixtures. The public suite is a
subset: the Polymarket US maker's own tests, which also pin its extracted accounting,
quote-policy and schema modules, are withheld with the launch tooling they import, so every claim
about its cycle above carries **[IMPLEMENTED]** alone. The `bot/` → `scripts` import-boundary pin
is exported. **[TESTED]**

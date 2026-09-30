"""
bot/core/venue_budget.py
────────────────────────
ONE request budget for `api.polymarket.us`, shared by every process on the box IP.

WHY A SHARED BUCKET AND NOT A PER-PROCESS PACE
──────────────────────────────────────────────
Cloudflare rate-limits the *IP*, not the process: recorded CF-1015 bans arrived while the maker
averaged 0.7 req/s — the ban was the SUM of ~12 independently paced producers, and a launch probe
was banned with no maker running at all. Per-process pacing constants cannot see that sum, so the budget has to live outside the processes: one file,
one token bucket, `fcntl.flock` for the read-modify-write.

Every Poly US REST call in the tree funnels through `bot/poly_us/client.py` (the SDK's `_request`,
wrapped by `install()` in that client's constructor), so this module has exactly one insertion
point. The WebSocket feed (`bot/poly_us/feed.py`) is NOT metered: a subscription is one connection,
not a request stream.

THREE PRIORITY CLASSES
──────────────────────
`PRIO_MAKER` (a quoting maker, and the launch probe that arms it) > `PRIO_OPERATOR` (hand tools,
teardown, reconcile) > `PRIO_COLLECTOR_HIGH` (the seat-bearing collectors) >
`PRIO_COLLECTOR` (every other timer producer). A waiter never takes a token while
a HIGHER-priority process is waiting for one, so a burst of collector reads cannot put a live
maker's cancel behind twelve book pages. Collectors additionally refuse to draw at all while a
real maker heartbeat is fresh — the `--beside-maker` rule the venue-reading scripts already
apply, moved to where every collector passes — unless the caller says `beside_maker=True`.

THE BAN FLAG
────────────
A 429 / CF-1015 sets `banned_until` in the same file (the header's stated block × the multiple,
floored; a re-trip adds `VENUE_RETRIP_STEP_S` up to `VENUE_RETRIP_CAP_S`, never doubling; a
`VENUE_BREAKER_TRIPS`-trip window holds `VENUE_BREAKER_S` once),
and EVERY acquire refuses while it stands — maker included. The maker sees `VenueBanned` on its
next call and its own 429 handling decides what to do; this module never decides for it. Every
request issued during a Cloudflare ban extends the ban, which is why the refusal is universal.

RELATIONSHIP TO `bot/core/venue_backoff.py`
───────────────────────────────────────────
That module is the venue-HEALTH latch (a producer's opt-in observation, 5xx accounting, a route
hold). This one is the REQUEST BUDGET, and it is not opt-in. They classify SEPARATELY and on
purpose: the latch arms on any 429/5xx-shaped venue sickness (a producer holding itself back costs
a page of tape), while this file only arms on a **limiter** signal — `is_cf_ban` below — because a
false ban here stops the maker too. `classify` in turn exempts this module's exceptions, so our own
refusal can never be read back as venue evidence.

THE FILE
────────
`logs/venue_budget_<source>.json` — ONE PER SOURCE ADDRESS (`default` for the primary route, the
IP literal for a bound one), beside `logs/venue_backoff.json`, mode 0644 because several unix users
write it (the heartbeat precedent). ⛔ NOT under `logs/heartbeat/`: `heartbeat.scan()` reads every
`*.json` there and would report this file as a corrupt beat.

    {"tokens": 12.5, "ts": 1757500000.0,
     "waiting": {"41231": [0, 1757500000.0, 1757499990.0, "book"]},  # pid -> [prio, last_seen,
                                           # first_seen, resource]; no resource = blocks BOTH
     "ban": {"until": 1757500300.0, "duration_s": 3600.0, "n": 1, "last": 1757500000.0,
             "canary_ts": 1757500301.0},   # canary_ts absent = the post-ban canary is unspent
     "ramp_lease": {"pid": 41231, "label": "collector-a",      # the one collector after a lift
                    "ts": 1757500302.0, "last_grant_ts": 1757500303.0},
     # caller -> epoch minute -> endpoint class -> GRANTS (an old file may hold a bare int)
     "hour": {"<unit>": {"29291666": {"list": 400, "book_cdn": 12}}}}

A missing file initializes a full bucket. An existing corrupt or unreadable file refuses requests
until repaired; a recovery call cannot spend an unknown budget or bypass an unknown ban.
"""
from __future__ import annotations

import asyncio
import fcntl
import ipaddress
import json
import math
import os
import re
import sys
import tempfile
import time
from datetime import datetime, timezone
from typing import Any, Optional

from bot.core import durable
from bot.core import venue_backoff
from bot.core import request_tape
from bot.core.logger import get_logger
from bot.core.venue_backoff import CF_ACCESS_DENIED_ALTS, cf_error_code, normalize_error_text

log = get_logger(__name__)

#: Sustained box-wide budget. The wall we
#: hit is Cloudflare's, not the venue's [operator]. ⛔ THE SAME CLASS OF NUMBER AS THE MAKER'S OWN
#: PACER (`bot/poly_us/maker.py:DEFAULT_MAX_REQ_PER_S`) — a box budget below the operator's chosen
#: per-process ceiling would silently re-pace the maker. Kept equal to it by hand; NOT imported,
#: because `maker` imports the client which imports this module.
VENUE_BUDGET_REQ_PER_S = 0.5   # = maker.DEFAULT_MAX_REQ_PER_S; 3.0 ran clean, 5.0 tripped a CF 429 in 7 s  # placeholder — production value withheld

#: Bucket depth. A maker startup (slate read + open-orders + positions) and every 27 s forced
#: full read-back now pace in at `VENUE_BUDGET_REQ_PER_S`; the depth only bounds the first instant.
VENUE_BUDGET_BURST = 2   # CF-1015 tripped on 10-s windows of 35-39 maker requests; burst 3 + 3.0/s caps a 10 s window at 33 token requests (+4 tokenless /book = 37); BOOK_GRANTS_PER_WINDOW governs the /book share  # placeholder — production value withheld

#: The venue's APP limit (a bare 429: "stop, wait ≥1 s, exponential backoff") is NOT a Cloudflare
#: ban and must not arm the ban ladder — it is a one-second pause for the whole box. Applied by
#: draining the bucket and dating it forward, so every class waits it out through the ordinary
#: `acquire` path and nothing raises.
VENUE_APP_LIMIT_PAUSE_S = 1.0

#: Wait granularity. A sleep, never a spin: `acquire` is awaited from the maker's event loop.
VENUE_BUDGET_POLL_S = 0.05

#: Priority classes. LOWER IS HIGHER PRIORITY (`min` is the winner), so a new class can be added
#: at either end without renumbering the two that gate money.
PRIO_MAKER = 0
PRIO_OPERATOR = 1
#: The seat-bearing collectors (`PMB_VENUE_PRIO=2` on <unit> and <unit>): they
#: PREEMPT the collector lease off a bulk pass rather than queue behind a 70-minute census.
PRIO_COLLECTOR_HIGH = 2
PRIO_COLLECTOR = 3

#: THE HOLD COMES FROM THE EDGE'S OWN HEADER: `retry-after=10` — the edge blocks for TEN SECONDS.
#: Long "silence per key" was OUR OWN flat hold plus the herd that re-tripped a short-window
#: rule at every lift, not the edge's block. So: `retry_after × VENUE_RETRY_AFTER_MULT`, floored at
#: `VENUE_BAN_FLOOR_S`; `VENUE_BAN_BASE_S` only when the header is absent. What stops the herd
#: is the canary and the paced ramp/lease below, which follow every lift — the hold does not have to.
#:
#: ⛔ A RE-TRIP DOES NOT DOUBLE. Doubling turned six 10-second edge blocks into
#: 8/16/32/60-minute maker outages: the edge's block is ten seconds, and the ladder
#: was the whole outage. A re-trip inside `VENUE_BAN_RESET_S` adds `VENUE_RETRIP_STEP_S` per
#: previous trip, capped at `VENUE_RETRIP_CAP_S` — 30, 45, 60, 75, 90 s … — and the only long hold
#: is the circuit breaker: `VENUE_BREAKER_TRIPS` trips inside the reset window hold
#: `VENUE_BREAKER_S` ONCE, then the trip counter starts again. `VENUE_BAN_MAX_S` caps only a
#: header-STATED block and the no-header base.
VENUE_BAN_FLOOR_S = 60.0  # placeholder — production value withheld
VENUE_RETRY_AFTER_MULT = 3.0
VENUE_BAN_BASE_S = 600.0  # placeholder — production value withheld
VENUE_BAN_MAX_S = 7200.0  # placeholder — production value withheld
VENUE_BAN_RESET_S = 7200.0  # placeholder — production value withheld
VENUE_RETRIP_STEP_S = 15.0
VENUE_RETRIP_CAP_S = 120.0
VENUE_BREAKER_TRIPS = 3  # placeholder — production value withheld
VENUE_BREAKER_S = 600.0   # the edge block is 10 s; a 900 s hold costs a whole reseat epoch of pick verifies  # placeholder — production value withheld

#: ONE EDGE BLOCK IS ONE TRIP. Every 429 inside a still-live block states the SAME end instant
#: (receipt time + `retry-after`): six ban lines with retry-after counting 10, 9, 8, 7, 6, 5
#: are ONE ten-second block read six times, which would otherwise score trips #2–#6 and trip the breaker. A 429 whose block ends no later than the recorded
#: block's end (+ this much clock/RTT skew) is that same block: no trip, no ladder step, only the
#: local hold. A later end is a genuinely new block and arms the ladder as before.
VENUE_BLOCK_SKEW_S = 2.0

#: …and a CANARY that 429s inside the same block backs its own interval off by doubling
#: (`VENUE_BAN_FLOOR_S` × this, at most), bounded so it cannot spin; otherwise every canary spends
#: its single request into the same live block and re-arms the ladder.
VENUE_CANARY_BACKOFF_MAX = 4.0

#: The lift is a CANARY, not a start gun. For this long after a ban's `until` the bucket grants
#: exactly ONE request in total (priority order still applies among live waiters) and
#: does not refill: an unguarded lift is a herd (the maker's 12-request re-verify burst, a
#: 285-read collector pass), so the first 429 lands with a dozen requests already in flight. One request means a re-ban costs one request.
VENUE_CANARY_S = 15.0

#: …and the canary is followed by a RAMP, not by the full bucket: after a clean single-request
#: canary, a 17-requests-in-1.4 s lift burst took a 429 within seconds. The herd trips the edge on its own, so for
#: this long after the canary window the bucket refills at the ramp rate with the ramp depth, then
#: the ordinary `VENUE_BUDGET_REQ_PER_S`/`VENUE_BUDGET_BURST` resume. Priority is unchanged: the
#: maker's waiters drain the ramp first.
VENUE_RAMP_REQ_PER_S = 0.5   # post-lift ramp stays BELOW the steady refill (ramp depth VENUE_RAMP_BURST, below VENUE_BUDGET_BURST)  # placeholder — production value withheld
VENUE_RAMP_BURST = 1   # stays below the steady depth VENUE_BUDGET_BURST  # placeholder — production value withheld
VENUE_RAMP_S = 600.0  # placeholder — production value withheld

#: THE COLLECTOR LEASE, PERMANENT and binding the COLLECTOR CLASSES ONLY. Producers must never
#: overlap on a key: 2–4 collectors resuming together on the normal bucket re-tripped the key
#: within minutes (three of them drew 433 requests in 210 s). The bucket paces the AGGREGATE and never serializes processes, so exactly
#: ONE collector process may draw on a bucket AT ANY TIME (`ramp_lease` in the state file).
#:
#: Its pace has two values: `VENUE_COLLECTOR_REQ_PER_S` normally — one process at 6/s is a safe
#: single-collector shape (the census ran 10/s alone for weeks; the HERD is the trigger) — and the
#: slower `VENUE_COLLECTOR_LEASE_REQ_PER_S` inside the post-ban window
#: `until + VENUE_CANARY_S .. + VENUE_COLLECTOR_LEASE_S`, which selects only the pace. ⛔ NEITHER is the bucket's rate: throttling the bucket itself would throttle the
#: MAKER — a full requote cycle at that rate blows the heartbeat budget and a `pause.json` flatten
#: would take minutes.
VENUE_COLLECTOR_LEASE_S = 3600.0  # placeholder — production value withheld
VENUE_COLLECTOR_REQ_PER_S = 1.0  # placeholder — production value withheld

#: …but the collector KEY's BUCKET refills far below that. 6/s is 360/min against a measured line
#: near ~100 req/min per key (24/min never trips; ~90/min for 4 min never tripped; 136/min tripped). The
#: lease pace above still governs the ONE holder inside the bucket; the maker's public reads share
#: this bucket as `PRIO_OPERATOR`, which is why it cannot be the lease's number.
VENUE_COLLECTOR_BUCKET_REQ_PER_S = 0.5   # 1.2/s (72/min + 8) sat on the line and 1.5/s tripped; 60/min leaves margin  # placeholder — production value withheld
VENUE_COLLECTOR_LEASE_REQ_PER_S = 0.5  # placeholder — production value withheld

#: WHEN THE LEASE IS FREE AGAIN. A holder that has not drawn for this long has finished its pass
#: or is between sweeps, so a 24 h daemon that sweeps periodically releases the key
#: between sweeps and re-takes it when free instead of holding it all day.
VENUE_COLLECTOR_IDLE_S = 60.0  # placeholder — production value withheld

#: …and the only way the lease ever REFUSES: a collector that has waited continuously this long
#: gives up the pass and comes back on its next tick. It has to be a wall that long, because a
#: producer's refusal is a failed unit and a short ceiling would fail one every tick.
VENUE_COLLECTOR_WAIT_MAX_S = 3600.0  # placeholder — production value withheld

#: How long a registered waiter stays believed. A waiter re-stamps itself every
#: `VENUE_BUDGET_POLL_S`, so this is 20 polls of slack — and a SIGKILLed waiter cannot starve the
#: classes below it for longer than this. (`flock` liveness would be exact but needs one lock file
#: per waiter; this is the lazy bound and its error direction is "one extra second of yielding".)
VENUE_WAITER_TTL_S = 2.5   # > one token interval at the 1/s base bucket, so a waiting maker outranks a collector across a token

#: The maker-liveness read is a directory scan; memoise it for a cadence, not for a poll.
MAKER_LIVE_CACHE_S = 5.0

#: ⛔ ONE BUCKET PER SOURCE ADDRESS. The venue's public limit is per IP and Cloudflare's edge is
#: per IP, so collectors bound to a secondary IP (`config.POLY_SOURCE_IP`, the private design notes § Second
#: IP for collectors) must not share the maker's tokens OR its ban flag — one 429 earned by a
#: census on the second IP would otherwise stop a quoting maker on the first. ⚠️ This separates the
#: maker's TRADING route only: its public book reads ride the collector IP by design, so they share
#: that bucket and its bans (the private design notes § Second API key + IP for collectors).
STATE_NAME = "venue_budget_{label}.json"
DEFAULT_SOURCE_LABEL = "default"

#: A source label is concatenated into a FILENAME and comes from the environment. An IPv4/IPv6
#: literal is the only shape accepted; anything else is REFUSED rather than sanitised (a silently
#: mangled label is a silently separate bucket, which is the failure this file prevents). The label
#: is the CANONICAL spelling (`ipaddress`), so two spellings of one IPv6 address share one bucket;
#: an IPv4 literal is already canonical. ':' is a legal Linux filename character.
#: ponytail: one bucket per ADDRESS, not per /64 — whether Cloudflare's rate limit (and its ban)
#: counts per IPv6 address or per /64 is UNKNOWN; if it is per /64, every route in the prefix must
#: share one bucket (label = the /64 network) — measure before arming two routes in one /64.


def source_label(source_ip: str = "") -> str:
    """The filename-safe label for a source address. Blank → `default` (the primary route)."""
    ip = (source_ip or "").strip()
    if not ip:
        return DEFAULT_SOURCE_LABEL
    try:
        return str(ipaddress.ip_address(ip))
    except ValueError:
        raise ValueError(f"venue_budget: POLY_SOURCE_IP={source_ip!r} is not an IP literal — "
                         f"the budget's state filename is derived from it") from None


#: The directory the buckets live in. ⛔ Resolved at CALL time by `state_path`, never bound into a
#: default argument: the test sandbox redirects THIS constant, and a bound default escapes it.
#: ⛔ NOT `logs/heartbeat/`: `heartbeat.scan()` reads every `*.json` there and would report this
#: file as a corrupt beat.
STATE_DIR = durable.repo_path("logs")


def state_path(source_ip: str = "") -> str:
    """The bucket file for one source address."""
    return os.path.join(STATE_DIR, STATE_NAME.format(label=source_label(source_ip)))


#: Bounded wait for the state lock. Hold time is one parse + one atomic write (sub-ms), so 0.25 s
#: is ~250× that; beyond it token acquisition REFUSES rather than sending unmetered. ⛔ THE BOUND IS SMALL
#: BECAUSE THE MAKER PAYS IT: `acquire` runs the locked section in a worker thread
#: (`asyncio.to_thread`), but a `flock` wait still delays that request, and the maker's loop has a
#: kill-switch check and a quote cadence to keep.
_LOCK_TIMEOUT_S = 0.25
_STATE_MODE = 0o644

_maker_live_memo: tuple[float, Optional[str]] = (0.0, None)
#: Paths whose corrupt/unreadable state has already been logged — the refusal line is a
#: once-per-path fact, not a per-request one (a shed collector would otherwise flood the journal).
_corrupt_logged: set[str] = set()
#: (path, ban n) already announced as "operator call during a ban", so the operator override logs
#: once per ban per process rather than once per request.
_operator_ban_logged: set[tuple[str, int]] = set()


class VenueRefused(Exception):
    """Base: this process may not issue a Poly US request right now."""


class VenueBanned(VenueRefused):
    """The box IP is rate-limited (429/CF-1015) until `until` (unix seconds)."""

    def __init__(self, until: float, reason: str = "rate-limited") -> None:
        self.until = float(until)
        self.reason = reason
        remaining = max(0.0, self.until - time.time())
        super().__init__(f"venue budget: BANNED for another {remaining / 60:.1f} min "
                         f"(until {_iso(self.until)}) — {reason}")


class LeaseYield(VenueRefused):
    """The one-collector lease's wait ceiling: this pass waited `VENUE_COLLECTOR_WAIT_MAX_S`
    continuously behind a longer one and gives up the TICK, not the unit.

    ⛔ THE ONLY `VenueRefused` A PRODUCER SKIPS ON. `scripts/poly_market_screen.py:producer_cli`
    catches this (and `MakerLive`) as exit 0 + one skip receipt; corrupt state, an unavailable
    lock and `VenueBanned` stay uncaught and still fail the unit.
    """


class MakerLive(VenueRefused):
    """A collector may not add requests on the same IP as a live real-money maker.

    ⛔ THIS IS A HOST/CAPACITY ADMISSION RULE, NOT A REQUEST-VOLUME RULE. Generic collector
    request volume does NOT earn the box a CF-1015: all 101 recorded bans land on `GET /v1/markets/<slug>/book` and the
    separating variable is `/book` sends in the prior ~10 s, which now has its own measured gate
    (`BOOK_WINDOW_S` / `BOOK_GRANTS_PER_WINDOW`). `flb_collect_poly` spent 16,712 requests over
    59.8 h with ZERO bans and never touched `/book`
    the private design notes.

    What remains is coarser and still real: a collector beside a maker competes for the HOST —
    a 598 MB collector once drove a shadow run onto the maker's own memory floor. (`<unit>`
    is now memory-bounded and built with `beside_maker=True`.)

    ⛔ SO DO NOT NARROW THIS TO `/book` CALLERS. That would spend the `/book` finding on removing
    protection against a DIFFERENT failure. The per-producer seam already exists and is the right
    door: construct that producer's `PolyUSClient` with `beside_maker=True`, which records an
    explicit decision for one caller instead of weakening the rule for all of them — and gate it
    on that producer's host cost being bounded and measured first.
    """

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(f"venue budget: collector refused — {reason}")


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ── state file ───────────────────────────────────────────────────────────────────────────────

def _fresh(now: float) -> dict:
    return {"tokens": _burst_depth(), "ts": now, "waiting": {}, "ban": {}, "hour": {},
            "book_window": [], "pause_until": 0.0}


def _corrupt(path: str, detail: str) -> None:
    """Refuse an existing invalid state; log once per path per process."""
    if path not in _corrupt_logged:
        _corrupt_logged.add(path)
        log.error(f"venue_budget: corrupt state in {path} ({detail}) — requests refused; "
                  f"repair the state file before retrying")
    raise VenueRefused(f"venue budget: corrupt state — request refused ({path})")


def _read(path: str, now: float) -> dict:
    """The parsed state; only an absent file initializes a full bucket."""
    try:
        with open(path, "rb") as fh:
            obj = json.load(fh)
    except FileNotFoundError:
        if os.path.lexists(path):
            return _corrupt(path, "existing state target is missing")
        return _fresh(now)
    except (OSError, ValueError) as exc:
        return _corrupt(path, f"unreadable/truncated state ({exc})")
    if not isinstance(obj, dict):
        return _corrupt(path, f"state is {type(obj).__name__}, not an object")
    state = _fresh(now)
    try:
        tokens, stamp = float(obj["tokens"]), float(obj["ts"])
        if not math.isfinite(tokens) or tokens < 0 or not math.isfinite(stamp):
            raise ValueError("nonfinite or negative bucket")
        state["tokens"] = min(tokens, _burst_depth())
        state["ts"] = stamp
    except (KeyError, TypeError, ValueError):
        return _corrupt(path, f"unusable bucket ({obj.get('tokens')!r} @ {obj.get('ts')!r})")
    for key in ("waiting", "ban", "hour", "ramp_lease"):
        if key in obj and not isinstance(obj[key], dict):
            return _corrupt(path, f"unusable {key}")
    ban = obj.get("ban") or {}
    if ban:
        try:
            until = float(ban["until"])
            if not math.isfinite(until):
                raise ValueError("nonfinite ban expiry")
        except (KeyError, TypeError, ValueError):
            return _corrupt(path, "unusable ban expiry")
    waiting = obj.get("waiting")
    if isinstance(waiting, dict):
        try:
            for entry in waiting.values():
                if type(entry[0]) is not int or entry[0] not in (
                        PRIO_MAKER, PRIO_OPERATOR, PRIO_COLLECTOR_HIGH, PRIO_COLLECTOR):
                    raise ValueError("unsupported waiter priority")
                if not math.isfinite(float(entry[1])) or (
                        len(entry) > 2 and not math.isfinite(float(entry[2]))):
                    raise ValueError("nonfinite waiter")
                if len(entry) > 3 and entry[3] not in _RESOURCES:
                    raise ValueError("unsupported waiter resource")
        except (IndexError, KeyError, TypeError, ValueError):
            return _corrupt(path, "unusable waiter")
        state["waiting"] = waiting
    state["ban"] = ban
    hour = obj.get("hour")
    if isinstance(hour, dict):            # absent in a file written before the meter existed
        state["hour"] = hour
    window = obj.get("book_window")
    if window is not None:                # absent in a file written before the window existed = []
        # ⛔ FAILS CLOSED, like `waiting`/`ban`/`hour`. Reading a
        # malformed window as `[]` would silently restore four free sends into the 48.6% bucket;
        # a ceiling that resets itself on bad input is not a ceiling.
        if not isinstance(window, list):
            _corrupt(path, f"book_window is {type(window).__name__}, not a list")
        # ⛔ EVERY MEMBER, NOT JUST THE CONTAINER. Dropping
        # one unreadable stamp SHORTENS the remembered window, and a shorter window is a FREE SEND:
        # `[t1, t2, t3, "corrupt"]` is four grants that would read as three and authorise a fourth.
        # Uncertainty about how many sends happened must never resolve as "fewer".
        for entry in window:
            if isinstance(entry, bool) or not isinstance(entry, (int, float)):
                _corrupt(path, f"book_window holds {entry!r}, not a timestamp")
            if not math.isfinite(float(entry)):
                _corrupt(path, f"book_window holds a non-finite timestamp {entry!r}")
        state["book_window"] = window
    pause = obj.get("pause_until")
    if pause is not None:                 # absent = no app-limit pause; malformed FAILS CLOSED
        if isinstance(pause, bool) or not isinstance(pause, (int, float)) \
                or not math.isfinite(float(pause)):
            _corrupt(path, f"pause_until is {pause!r}, not a timestamp")
        state["pause_until"] = float(pause)
    lease = obj.get("ramp_lease")
    if isinstance(lease, dict):           # absent = nobody holds the post-lift lease
        try:
            prio = lease.get("prio", PRIO_COLLECTOR)
            if type(prio) is not int or prio not in (PRIO_COLLECTOR_HIGH, PRIO_COLLECTOR):
                raise ValueError("unsupported collector priority")
            int(lease["pid"])
            if not math.isfinite(float(lease["last_grant_ts"])):
                raise ValueError("nonfinite lease")
        except (KeyError, TypeError, ValueError):
            return _corrupt(path, "unusable collector lease")
        state["ramp_lease"] = lease
    return state


def _write(path: str, state: dict) -> None:
    """Atomic replace, NO fsync. This file is a rate-limiter, not a ledger: the worst a lost write
    can cost is one refilled bucket, and the write happens up to 20×/s per waiter.
    # ponytail: os.replace without fsync; use durable.write_json_durable if it ever holds money.
    """
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".venue_budget.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as fh:
            json.dump(state, fh)
        os.chmod(tmp, _STATE_MODE)      # mkstemp is 0600; several unix users read this file
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


# ── the 60-minute meter ──────────────────────────────────────────────────────────────────────
#
# WHO SPENT THE HOUR'S BUDGET ON THIS KEY, not who received the 429: the process that gets the
# ban line is often not the one that spent the hour. Only GRANTED tokens are counted (the canary included) — a refused or banned call never
# reaches the venue, so it cannot have cost us anything.

_HOUR_MINUTES = 60

_caller_label: Optional[str] = None


def caller_label() -> str:
    """This process's short meter key. Computed ONCE: it cannot change within a process."""
    global _caller_label
    if _caller_label is None:
        unit = os.environ.get("PMB_UNIT", "").strip()
        arg0 = os.path.basename(sys.argv[0] if sys.argv else "").strip()
        if arg0.endswith(".py"):
            arg0 = arg0[:-3]
        _caller_label = (unit or arg0 or f"pid:{os.getpid()}")[:64]
    return _caller_label


#: The endpoint classes the meter counts in. WHICH READS COST THE KEY, not just how many: one
#: process at ~51 req/min tripped on nonced book reads while `<unit>` at 50/min on listing
#: pages never did, so a per-minute total alone cannot name the rule.
#: `book_origin` is the expensive one — a `_=` nonce is a deliberate Cloudflare cache MISS.
ENDPOINT_CLASSES = ("book_origin", "book_cdn", "list", "orders", "account", "other")

#: ⛔ THE ROLLING `/book` WINDOW, THE ONE RULE THAT SEPARATES BANNED FROM CLEAN REQUESTS
#: the private design notes. All 101 recorded CF-1015 bans land on
#: `GET /v1/markets/<slug>/book`, and the separating variable is the count of `/book` sends in the
#: prior ~10 SECONDS, not any per-minute rate: ≤3 prior = 6,036 requests and ZERO bans; 4 prior =
#: 0.38%; 5 = 48.6%; 6 = 56%; 7 = 100%. So at most `BOOK_GRANTS_PER_WINDOW` book sends may fall in
#: any rolling `BOOK_WINDOW_S`, per SOURCE IP, irrespective of caller, priority, nonce or cache
#: status — `book_cdn` counts too (18 bans were un-nonced, 75% of them served a CDN HIT).
#: ⛔ THE FIFTH REQUEST IS THE 0.38% BUCKET: the bound is "grant only while FEWER than
#: `BOOK_GRANTS_PER_WINDOW` remain in the window", never "allow when four are already there".
#: ⛔ A PER-IP INVARIANT ONLY WHILE EVERY `/book` PRODUCER ON THAT SOURCE IP RUNS THE GATED
#: BUILD. The window counts only the grants that gated processes
#: APPEND to it: a process still running pre-gate code spends `/book` reads without recording them,
#: so gated callers under-count the true density and the rule degrades to PARTICIPANT-LOCAL. It is
#: still safe — a participant never over-grants its own share — but it cannot bound a caller that is
#: not running it (pre-gate processes reached 6 in 10 s and took bans while gated callers held 2).
#: That is an OPERATIONAL CONSTRAINT of a mixed-generation deploy, NOT a reason to redesign the gate.
#: Likewise a pre-split process rebuilds state from its own `_fresh` (no `pause_until`), so its
#: first write drops a pending app-limit pause: the fleet falls back to drain-only for that ≤1 s.
#: Collector classes (`prio >= PRIO_COLLECTOR_HIGH`) also get ≥ `BOOK_WINDOW_S / BOOK_GRANTS_PER_WINDOW` between /book grants (`try_take`); that it stops edge-bunching bans is INFERRED, not yet measured.
BOOK_WINDOW_S = 10.0
BOOK_GRANTS_PER_WINDOW = 4

#: The two classes the window meters. Both are `/book`; nothing else is affected by it.
_BOOK_CLASSES = ("book_origin", "book_cdn")

#: ⛔ TWO RESOURCES, NEVER ONE. A `/book` grant is governed by the
#: rolling window ALONE and does not require or spend a generic token; every other request draws
#: the token bucket exactly as before. A waiter is tagged with the one it is blocked on and holds
#: back only requests for THAT resource: a book-saturated maker at 1 req/s took 887 of 896 tokens
#: in one 15-min window and starved `<unit>` on a resource it was not even using. An
#: UNTAGGED waiter (a file written before the split) blocks BOTH. Inside the post-ban canary a
#: `/book` read still needs and spends the one canary token, and every waiter blocks everyone.
_RESOURCE_BOOK, _RESOURCE_TOKEN = "book", "token"
_RESOURCES = (_RESOURCE_BOOK, _RESOURCE_TOKEN)


def endpoint_class(method_path: str, nonce: bool = False) -> str:
    """One of `ENDPOINT_CLASSES` for a `"METHOD /path"` (or bare path) string.

    `nonce` is the caller's own fact about the request it is about to make (the `_=` cache-bust
    param), not a guess from the path: the query string never reaches this meter.
    """
    path = str(method_path or "").split(" ")[-1].lower()
    if "/book" in path:
        return "book_origin" if nonce else "book_cdn"
    if "/orders" in path:
        return "orders"
    if "/markets" in path or "/events" in path:
        return "list"
    if "/portfolio" in path or "/positions" in path or "/activities" in path:
        return "account"
    return "other"


def _book_window(state: dict, now: float) -> tuple[list[float], bool]:
    """This source IP's `/book` grant timestamps inside the last `BOOK_WINDOW_S`, and whether the
    stored window had to be NORMALISED to produce them.

    Pruned on every touch, so the list cannot grow past `BOOK_GRANTS_PER_WINDOW` entries. A file
    written before the window existed reads as empty; a malformed window — container OR member — is
    corrupt state and raises in `_read`, so every entry here is already a finite number.

    ⛔ A FUTURE STAMP IS REBASED TO `now`, NEVER DISCARDED. Discarding it is wrong in the
    dangerous direction: a backwards wall
    clock step of more than `BOOK_WINDOW_S` would put all four stamps in the future, drop them all,
    and grant the fifth send seconds after the previous four — precisely the event this gate exists
    to prevent. A clock anomaly is UNCERTAINTY ABOUT AGE, and uncertainty must not manufacture
    capacity, so the step costs at most one fresh `BOOK_WINDOW_S` hold and never returns a slot.
    The caller must persist a normalised window even when the call is refused.
    """
    kept: list[float] = []
    normalised = False
    for entry in state.get("book_window") or []:
        stamp = float(entry)
        if stamp > now:                 # backwards clock step — treat the grant as having just run
            stamp = now
            normalised = True
        if now - stamp < BOOK_WINDOW_S:
            kept.append(stamp)
    return sorted(kept), normalised


def _minute_classes(count: Any) -> dict[str, int]:
    """One minute's per-class counts. ⛔ A state file written before the classes existed holds a
    BARE INT for the minute; it reads as `other`, never as a dropped hour."""
    if isinstance(count, dict):
        out = {}
        for cls, n in count.items():
            try:
                out[str(cls)] = int(n)
            except (TypeError, ValueError):
                continue
        return out
    return {"other": int(count)}


def _prune_hour(hour: Any, now: float) -> dict[str, dict[str, dict[str, int]]]:
    """`hour` with every minute older than `_HOUR_MINUTES` dropped, so the dict stays bounded."""
    cutoff = int(now // 60) - _HOUR_MINUTES
    out: dict[str, dict[str, dict[str, int]]] = {}
    if not isinstance(hour, dict):
        return out
    for caller, minutes in hour.items():
        if not isinstance(minutes, dict):
            continue
        kept = {}
        for minute, count in minutes.items():
            try:
                if int(minute) > cutoff:
                    kept[str(int(minute))] = _minute_classes(count)
            except (TypeError, ValueError):
                continue
        if kept:
            out[str(caller)] = kept
    return out


def _count_grant(state: dict, now: float, cls: str = "other") -> None:
    hour = _prune_hour(state.get("hour"), now)
    minute = str(int(now // 60))
    classes = hour.setdefault(caller_label(), {}).setdefault(minute, {})
    classes[cls] = classes.get(cls, 0) + 1
    state["hour"] = hour


def _hour_counts(state: dict, now: float) -> dict[str, int]:
    return {caller: sum(sum(classes.values()) for classes in minutes.values())
            for caller, minutes in _prune_hour(state.get("hour"), now).items()}


def _hour_classes(state: dict, now: float, since_minute: Optional[int] = None) -> dict[str, int]:
    """endpoint class -> grants, across every caller. `since_minute` limits it to the minute
    buckets at or after that epoch minute."""
    out: dict[str, int] = {}
    for minutes in _prune_hour(state.get("hour"), now).values():
        for minute, classes in minutes.items():
            if since_minute is not None and int(minute) < since_minute:
                continue
            for cls, n in classes.items():
                out[cls] = out.get(cls, 0) + n
    return out


def hour_counts(*, path: Optional[str] = None,
                now: Optional[float] = None) -> dict[str, int]:
    """caller -> granted requests on this key in the last `_HOUR_MINUTES` minutes."""
    ts = time.time() if now is None else float(now)
    return _hour_counts(_read(path or state_path(), ts), ts)


def hour_counts_by_class(*, path: Optional[str] = None,
                         now: Optional[float] = None) -> dict[str, int]:
    """endpoint class -> granted requests on this key in the last `_HOUR_MINUTES` minutes."""
    ts = time.time() if now is None else float(now)
    return _hour_classes(_read(path or state_path(), ts), ts)


def hour_total(*, path: Optional[str] = None, now: Optional[float] = None) -> int:
    """Every caller's granted requests on this key in the last hour."""
    return sum(hour_counts(path=path, now=now).values())


def _meter_line(state: dict, now: float) -> str:
    counts = _hour_counts(state, now)
    top = " · ".join(f"{c} {n:,}"
                     for c, n in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:3])
    classes = " · ".join(f"{c} {n:,}"
                         for c, n in sorted(_hour_classes(state, now).items(),
                                            key=lambda kv: (-kv[1], kv[0])))
    return (f" — 60-min count on this key: {sum(counts.values()):,}"
            + (f" (top: {top})" if top else "")
            + (f" classes: {classes}" if classes else ""))


class _StateLock:
    """Exclusive advisory lock on `<path>.lock`, held across the read-modify-write. Bounded, and a
    timeout returns False; token acquisition refuses without reading or spending shared state."""

    def __init__(self, path: str) -> None:
        self._lock_path = f"{path}.lock"
        self._fd: int | None = None

    def __enter__(self) -> bool:
        os.makedirs(os.path.dirname(self._lock_path) or ".", exist_ok=True)
        try:
            self._fd = os.open(self._lock_path, os.O_CREAT | os.O_RDWR, _STATE_MODE)
        except OSError as exc:
            log.error(f"venue_budget: cannot open {self._lock_path} ({exc}) — proceeding "
                      f"without shared-state access")
            return False
        deadline = time.monotonic() + _LOCK_TIMEOUT_S
        while True:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return True
            except (BlockingIOError, InterruptedError):
                if time.monotonic() >= deadline:
                    log.error(f"venue_budget: {self._lock_path} held >{_LOCK_TIMEOUT_S}s — a "
                              f"shared-state access refused")
                    os.close(self._fd)
                    self._fd = None
                    return False
                time.sleep(VENUE_BUDGET_POLL_S)

    def __exit__(self, *exc: Any) -> None:
        if self._fd is not None:
            fcntl.flock(self._fd, fcntl.LOCK_UN)
            os.close(self._fd)
            self._fd = None


# ── the bucket ───────────────────────────────────────────────────────────────────────────────

def _in_canary(state: dict, now: float) -> bool:
    """True inside the `VENUE_CANARY_S` window that follows a lapsed ban's `until`."""
    try:
        until = float((state.get("ban") or {}).get("until") or 0.0)
    except (TypeError, ValueError):
        return False
    return bool(until) and until <= now < until + VENUE_CANARY_S


def _canary_spent(state: dict) -> bool:
    return (state.get("ban") or {}).get("canary_ts") is not None


def _in_post_ban_window(state: dict, now: float) -> bool:
    """True inside the slow-pace window that follows the post-lift canary. The LEASE is permanent;
    this window only selects `VENUE_COLLECTOR_LEASE_REQ_PER_S` over the ordinary pace."""
    try:
        until = float((state.get("ban") or {}).get("until") or 0.0)
    except (TypeError, ValueError):
        return False
    open_s = until + VENUE_CANARY_S
    return bool(until) and open_s <= now < open_s + VENUE_COLLECTOR_LEASE_S


def ramp_book_spacing_s(path: str) -> float:
    """The minimum gap between two `/book` grants inside the post-lift ramp: one interval at the
    EFFECTIVE ramp rate, `min(VENUE_RAMP_REQ_PER_S, this bucket's refill rate)` — the same rate
    `_refill` lets tokens through at during the ramp, so the ramp means the same thing for both
    resources."""
    rate, _depth = _bucket_rate(path)
    return 1.0 / min(VENUE_RAMP_REQ_PER_S, rate)


def _in_ramp(state: dict, now: float) -> bool:
    """True inside the post-lift ramp: `VENUE_RAMP_S` after the canary window closes. The ONE ramp
    clock — `_refill` caps the token rate by it and `try_take` spaces `/book` by it."""
    try:
        until = float((state.get("ban") or {}).get("until") or 0.0)
    except (TypeError, ValueError):
        return False
    open_s = until + VENUE_CANARY_S
    return bool(until) and open_s <= now < open_s + VENUE_RAMP_S


def _collector_pace(state: dict, now: float) -> float:
    """Requests per second for the one collector holding the lease on this bucket."""
    return (VENUE_COLLECTOR_LEASE_REQ_PER_S if _in_post_ban_window(state, now)
            else VENUE_COLLECTOR_REQ_PER_S)


def _pid_alive(pid: int) -> bool:
    """`PermissionError` counts as alive: another unix user's process is still a process."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:
        return True
    return True


def _claim_collector_lease(state: dict, now: float, me: int, prio: int,
                           waiting: dict[str, list]) -> tuple[bool, bool]:
    """`(may_draw, lease_changed)` for a collector asking to draw on this bucket.

    ONE collector process at a time, always. The rule, in order:

    * the lease is FREE (no holder, a dead holder, or one that has not drawn for
      `VENUE_COLLECTOR_IDLE_S`) and no LIVE waiter of a more important class is registered → take it;
    * it is HELD by an active holder of a LESS important class (numerically higher `prio`) → take it,
      so a seat-bearing read never queues behind a 70-minute bulk pass. The displaced holder simply
      finds the lease held on its next poll and waits like anyone else;
    * otherwise → WAIT in place, most-important class first.

    ⛔ NOBODY IS REFUSED BY THE LEASE except at the wait ceiling. A `VenueRefused` no producer
    catches is a failed unit every tick, so a collector
    waits — and only after `VENUE_COLLECTOR_WAIT_MAX_S` of CONTINUOUS waiting does it give the pass
    up for this tick.

    `may_draw=False` means "wait, try again later" and the caller writes nothing but its own waiter
    re-stamp (at most once per half `VENUE_WAITER_TTL_S`).
    """
    lease = state.get("ramp_lease") if isinstance(state.get("ramp_lease"), dict) else None
    pid, label, last, held_prio = me, "?", 0.0, prio
    if lease is not None:
        try:
            pid, label = int(lease["pid"]), str(lease.get("label", "?"))
            last = float(lease.get("last_grant_ts") or 0.0)
            held_prio = int(lease.get("prio", PRIO_COLLECTOR))
        except (TypeError, ValueError, KeyError):
            lease, pid = None, me         # unusable lease = nobody holds it
    if lease is not None and pid != me:
        free = not _pid_alive(pid) or (now - last) >= VENUE_COLLECTOR_IDLE_S
        higher_waiter = any(int(w[0]) < prio for w_pid, w in waiting.items() if w_pid != str(me))
        # ⛔ ONE CEILING ABOVE BOTH WAITING RETURNS. Waiting behind a more
        # important WAITER (`free and higher_waiter`) is the same wait as waiting behind the
        # HOLDER, and a pass that alternated between the two never reached the ceiling at all.
        if (free and higher_waiter) or (not free and held_prio <= prio):
            waited = now - _waiting_since(waiting, str(me), now)
            if waited >= VENUE_COLLECTOR_WAIT_MAX_S:
                raise LeaseYield(f"collector lease: waited {waited:.0f} s behind {label} "
                                 f"— giving up this pass")
            return False, False          # wait in place: most-important class first
    if lease is not None and now - last < 1.0 / _collector_pace(state, now):
        return False, False              # paced: no token, no write
    state["ramp_lease"] = {"pid": me, "label": caller_label(), "prio": int(prio), "ts": now,
                           "last_grant_ts": last}
    return True, lease is None or pid != me


def _waiting_since(waiting: dict[str, list], me: str, now: float) -> float:
    """When this process STARTED waiting, per the registry (an entry without it starts now)."""
    entry = waiting.get(me)
    try:
        return float(entry[2]) if entry is not None and len(entry) > 2 else now
    except (TypeError, ValueError):
        return now


def _burst_depth() -> float:
    """Bucket depth, `PMB_VENUE_BURST` overriding `VENUE_BUDGET_BURST` when a HOST sets it.

    ⛔ THE EXPERIMENT KNOB, AND ONLY THAT. A baseline measured a short-window `/book` density boundary — 5 reads per 10 s clean across 290 reads, 6 at both
    bans, minimum clean spacing 2.23 s against a 1.51 s excursion into the ban — and stored token
    credit is the mechanism that compresses that spacing. Testing depth 1 needs the change on ONE
    collector host, not in the constant: `VENUE_BUDGET_BURST` is also the MAKER's default-bucket
    depth, and a maker startup (slate read + open-orders + positions) paces in at the refill, so editing the
    constant would serialise arming at 1 req/s on every host that pulled it.

    ⛔ HOST-WIDE OR NOTHING — but NOT because a mixed fleet would corrupt the depth-1 process.
    It would not: `_refill` re-caps at the READING process's own depth on every take, so a
    depth-1 process reading a file holding 8 tokens still spends 1. The reason is that a producer
    left on the default keeps emitting its own 8-burst from the host's IP, which is exactly the
    host-level density the experiment is trying to move — a mixed fleet INVALIDATES THE
    EXPERIMENT and keeps the ban risk. (It also drags the default-depth producer down, since a
    busy depth-1 process writes `tokens<=1, ts=now` on every take.) So this belongs in the host's
    `.env.collectors`, never a single unit. Unset — AWS, and any host that has not opted in — is
    byte-for-byte the old behaviour.

    ⛔ IT CAN ONLY EVER LOWER THE DEPTH. `float()` accepts `inf`, `Infinity`, `nan` and `1e999`,
    none of which is `<= 0`: a `<= 0` guard alone lets `PMB_VENUE_BURST=inf` through as an
    UNBOUNDED bucket on the very host this knob exists to slow down, and `nan` never grants again
    while logging nothing. A typo must never restore or exceed the
    burst this exists to remove, so the value is bounded above by `VENUE_BUDGET_BURST` and
    checked with the same `math.isfinite` predicate `_read` already applies to its own tokens.
    Refusing is deliberate: falling back to the constant on a typo would silently reinstate the
    burst, which is the same wrong direction.
    """
    raw = os.environ.get("PMB_VENUE_BURST", "").strip()
    if not raw:
        return float(VENUE_BUDGET_BURST)
    try:
        depth = float(raw)
    except ValueError:
        raise VenueRefused(f"venue budget: PMB_VENUE_BURST={raw!r} is not a number") from None
    if not math.isfinite(depth) or not 0 < depth <= VENUE_BUDGET_BURST:
        raise VenueRefused(f"venue budget: PMB_VENUE_BURST={raw!r} must be a finite number in "
                           f"(0, {VENUE_BUDGET_BURST}] — this knob only ever LOWERS the depth")
    return depth


def effective_pacing(source_ip: str = "") -> str:
    """One non-secret line naming the pacing this process will actually apply.

    ⚠️ THIS IS STEADY-STATE POLICY FOR NON-`/book` REQUESTS. Inside a canary window the bucket
    hands out 0 or 1 whatever this says, and for `VENUE_CANARY_S + VENUE_RAMP_S` after a lift the
    ramp caps rate and depth below it. The line is what the bucket settles to, not what it is
    applying this instant. `/book` reads never draw it outside the canary: they are paced by the
    `BOOK_GRANTS_PER_WINDOW`/`BOOK_WINDOW_S` window, which this line does not report.

    ⛔ IT REPORTS THE PARSED VALUE, NEVER THE RAW ENVIRONMENT.
    Echoing `PMB_VENUE_BURST` would print a number the bucket may not be using — unset, malformed
    and default cases would all lie. This asks `_bucket_rate` for the depth the bucket will hand
    out, so a malformed value REFUSES here exactly as it would at the first request, loudly and at
    startup, rather than printing a fallback the process never uses.

    Carries no credential and no source of one: the bucket label is an IP literal or `default`
    (`source_label` refuses any other shape), and nothing else is read.
    """
    path = state_path(source_ip)
    rate, burst = _bucket_rate(path)
    return (f"venue_budget bucket={source_label(source_ip)} refill={rate:g}/s "
            f"burst={burst:g} source={source_ip or 'default'}")


def _bucket_rate(path: str) -> tuple[float, float]:
    """`(refill rate, depth)` for one bucket. ⛔ THE RATE IS PER KEY. Only the `default` label is
    the MAKER's key and holds the maker's own pacer (`VENUE_BUDGET_REQ_PER_S`); a bound-source bucket is a collector key, which the venue limits separately, and
    refills at `VENUE_COLLECTOR_BUCKET_REQ_PER_S`.
    The post-lift ramp and the collector lease pace on top of this, unchanged. ⛔ NON-`/book`
    ONLY: a `/book` grant draws no token outside the canary (`_RESOURCES`).
    """
    if os.path.basename(path) == STATE_NAME.format(label=DEFAULT_SOURCE_LABEL):
        return VENUE_BUDGET_REQ_PER_S, _burst_depth()
    return VENUE_COLLECTOR_BUCKET_REQ_PER_S, _burst_depth()


def _refill(state: dict, now: float, path: str) -> None:
    if _in_canary(state, now):
        # No refill in the window: one token if the canary is unspent, none once it is. A state
        # file written before the canary existed has no `canary_ts` and so reads as available.
        state["tokens"] = 0.0 if _canary_spent(state) else 1.0
        state["ts"] = now
        return
    try:
        until = float((state.get("ban") or {}).get("until") or 0.0)
    except (TypeError, ValueError):
        until = 0.0
    rate, cap = _bucket_rate(path)
    if until and now >= until + VENUE_CANARY_S:
        if float(state["ts"]) < until + VENUE_CANARY_S:
            # Refill resumes AT the end of the canary window, never from the pre-ban stamp (which
            # would hand out a full bucket the moment the window closes).
            state["ts"] = until + VENUE_CANARY_S
        if _in_ramp(state, now):
            # ⛔ THE RAMP IS A CEILING, NEVER A LIFT. A just-tripped key must not refill faster
            # than its own steady state, so the ramp takes the LOWER of the two rates (the bucket
            # rates may sit below the ramp rate); the depth still drops.
            # ⛔ THE DEPTH TAKES THE LOWER TOO. `VENUE_RAMP_BURST`
            # alone would RAISE the depth on a host that set `PMB_VENUE_BURST` below it — for the
            # 300 s after every lift, which is exactly when a just-banned key is most fragile and
            # exactly when a burst-depth experiment would be running. A ramp must never hand out
            # more than steady state.
            # ⚠️ `/book` DRAWS NO TOKEN, so it is ramp-SPACED instead: `try_take` refuses a `/book`
            # grant within 1/`VENUE_RAMP_REQ_PER_S` of the newest stamp in the shared window.
            rate = min(VENUE_RAMP_REQ_PER_S, rate)
            cap = min(float(VENUE_RAMP_BURST), cap)
    elapsed = max(0.0, now - float(state["ts"]))
    state["tokens"] = min(cap, float(state["tokens"]) + elapsed * rate)
    state["ts"] = now


def _live_waiters(state: dict, now: float) -> dict[str, list]:
    """Registered waiters that have re-stamped themselves within `VENUE_WAITER_TTL_S`.

    `[prio, last_seen, first_seen, resource]`. A file written before the wait ceiling existed
    carries `[prio, last_seen]` and reads with `first_seen = last_seen` — never an error. An entry
    without `resource` stays without it: it blocks BOTH resources (`_blocks`).
    """
    out: dict[str, list] = {}
    for pid, entry in (state.get("waiting") or {}).items():
        try:
            prio, seen = int(entry[0]), float(entry[1])
            first = float(entry[2]) if len(entry) > 2 else seen
            resource = entry[3] if len(entry) > 3 else None
        except (TypeError, ValueError, IndexError, KeyError):
            continue
        if now - seen <= VENUE_WAITER_TTL_S:
            out[str(pid)] = [prio, seen, first] + ([resource] if resource in _RESOURCES else [])
    return out


def _blocks(entry: list, resource: str) -> bool:
    """Does this waiter compete for `resource`? Untagged = yes, for both."""
    return len(entry) < 4 or entry[3] == resource


def ban_active(*, path: Optional[str] = None, now: Optional[float] = None) -> Optional[float]:
    """`banned_until` while a ban stands, else None. The read side, for status lines."""
    ts = time.time() if now is None else float(now)
    state = _read(path or state_path(), ts)
    return _ban_until(state, ts)


def _ban_until(state: dict, now: float) -> Optional[float]:
    try:
        until = float((state.get("ban") or {}).get("until", 0.0))
    except (TypeError, ValueError):
        return None
    return until if until > now else None


def _hold_to(block_end: float, now: float) -> float:
    """The edge's stated block END, clamped to at most `VENUE_BAN_MAX_S` from `now`: a Retry-After
    of a day must not write a day-long box ban the maker cannot cancel out of. The clamp bounds
    EVERY hold written from a block end, including a same-block extension, so an absurd header
    cannot hold the box past the cap. When it bites, our own lift lands INSIDE the edge's block —
    that is what the canary back-off is for."""
    return min(block_end, now + VENUE_BAN_MAX_S)


def record_ban(reason: str, *, path: Optional[str] = None, now: Optional[float] = None,
               retry_after: Optional[float] = None, diag: str = "") -> dict:
    """Set (or EXTEND) the ban after a 429/CF-1015. Returns the ban record now in force.

    `retry_after` is the edge's OWN stated block (see `retry_after_s`); we hold it `×
    VENUE_RETRY_AFTER_MULT`, floored, because the lift itself has to be quiet. Without the header
    we fall back to `VENUE_BAN_BASE_S`.

    A re-trip inside `VENUE_BAN_RESET_S` ADDS `VENUE_RETRIP_STEP_S` per previous trip, capped at
    `VENUE_RETRIP_CAP_S` — it does not double (doubling turned six ten-second edge
    blocks into 8/16/32/60-minute outages). `VENUE_BREAKER_TRIPS` trips inside the window hold
    `VENUE_BREAKER_S` once and then start the counter again; that is the only long hold. A ban more
    than `VENUE_BAN_RESET_S` after the previous one starts again from the header (or the base).

    ⛔ ONE EDGE BLOCK IS ONE TRIP. A 429 restating the block already recorded
    (`block_end`, within `VENUE_BLOCK_SKEW_S` either way) takes no trip and no ladder step — it only extends
    the local hold to that block's own end plus the floor.
    """
    p = path or state_path()
    ts = time.time() if now is None else float(now)
    with _StateLock(p) as locked:
        if not locked:
            raise VenueRefused(f"venue budget: lock unavailable — ban not recorded ({p})")
        state = _read(p, ts)
        prev = state.get("ban") or {}
        try:
            last = float(prev.get("last", 0.0))
            n = int(prev.get("n", 0))
            prev_end = float(prev.get("block_end") or 0.0)
            prev_until = float(prev.get("until") or 0.0)
            mult = float(prev.get("canary_mult") or 1.0)
        except (TypeError, ValueError):     # an unusable record is no record: start again
            last, n, prev_end, prev_until, mult = 0.0, 0, 0.0, 0.0, 1.0
        # The edge's own stated block, floored and CAPPED (a Retry-After of a day must not write a
        # three-day box ban the maker cannot cancel out of; inf/nan read as the floor).
        stated = None
        if retry_after is not None and retry_after == retry_after and retry_after < float("inf"):
            stated = min(max(VENUE_BAN_FLOOR_S, retry_after * VENUE_RETRY_AFTER_MULT),
                         VENUE_BAN_MAX_S)
        elif retry_after is not None:
            stated = VENUE_BAN_FLOOR_S
        # The END of the edge block this 429 states, from its own header (receipt time +
        # retry-after). Identity, not duration: the same block restated is not a new trip.
        block_end = None
        if retry_after is not None and retry_after == retry_after and retry_after < float("inf"):
            block_end = ts + max(0.0, float(retry_after))
        if (block_end is not None and prev_end
                and abs(block_end - prev_end) <= VENUE_BLOCK_SKEW_S):
            # SAME BLOCK. `n`, `last` and the ladder stand; only the local hold moves, and never
            # before the edge's own stated end. A 429 taken at or after the lift is the CANARY
            # re-hitting a live block, so its interval doubles (bounded) before the next lift.
            #
            # ⛔ THE WINDOW IS TWO-SIDED. An EARLIER block end is a
            # new block, not this one: with an upper bound alone, one absurd `Retry-After` (86400)
            # would pin `block_end` a day out and every later ordinary 429 would re-extend the
            # clamped hold off it forever — nothing ages `block_end` out.
            if ts >= prev_until:
                mult = min(mult * 2.0, VENUE_CANARY_BACKOFF_MAX)
            ban = dict(prev)
            ban.pop("canary_ts", None)      # the extended hold gets its own single canary
            ban["until"] = max(prev_until, _hold_to(prev_end, ts) + VENUE_BAN_FLOOR_S * mult)
            ban["block_end"] = prev_end
            ban["canary_mult"] = mult
            ban["duration_s"] = ban["until"] - ts
            state["ban"] = ban
            _write(p, state)
            log.warning(f"venue_budget: same block (ends {_iso(prev_end)}) — not a new trip"
                        + (f" [{diag}]" if diag else ""))
            return ban
        if last and (ts - last) <= VENUE_BAN_RESET_S:
            n += 1
            if n >= VENUE_BREAKER_TRIPS:
                # THE ONE LONG HOLD. Trips this dense mean the pace itself is wrong, not that a
                # single block needs waiting out; `n` starts again so the next trip is a #1.
                duration, trip, n = max(VENUE_BREAKER_S, stated or 0.0), n, 0
                source = (f"breaker: {VENUE_BREAKER_TRIPS} trips "
                          f"in {VENUE_BAN_RESET_S / 60:.0f} min")
            else:
                # A step per previous trip, capped — and never resuming before the edge's OWN
                # stated block on THIS 429 (a header longer than the cap still governs).
                duration = min(max(VENUE_BAN_FLOOR_S, stated or 0.0)
                               + VENUE_RETRIP_STEP_S * (n - 1), VENUE_RETRIP_CAP_S)
                duration = max(duration, stated or 0.0)
                trip = n
                source = f"re-trip #{n} +{VENUE_RETRIP_STEP_S * (n - 1):.0f}s"
        elif stated is not None:
            duration, n, trip = stated, 1, 1
            source = f"retry-after {retry_after:g} x{VENUE_RETRY_AFTER_MULT:g}"
        else:
            duration, n, trip = VENUE_BAN_BASE_S, 1, 1
            source = "no retry-after"
        ban = {
            # …and never before the edge's own stated block end: the canary lifts at `until`.
            "until": max(ts + duration, prev_until,
                         _hold_to(block_end, ts) if block_end is not None else 0.0),
            "duration_s": duration,
            "block_end": block_end if block_end is not None else max(prev_end, ts),
            "canary_mult": 1.0,
            "n": n,
            "last": ts,
            "reason": " ".join(str(reason).split())[:300],
            # The class mix in the minute the ban landed in, kept in the STATE so the rule can be
            # read back from the bucket files alone tomorrow.
            # The ban's own minute bucket AND the one before it — the grants of the last ~60 s,
            # whole-minute buckets being all the meter keeps.
            "last_minute_classes": _hour_classes(state, ts, since_minute=int(ts // 60) - 1),
        }
        state["ban"] = ban
        meter = _meter_line(state, ts)
        _write(p, state)
    log.warning(f"venue_budget: ban#{trip} until {_iso(ban['until'])} "
                f"({duration:.0f} s: {source}) — {ban['reason']}{meter}"
                + (f" [{diag}]" if diag else ""))
    return ban


#: The prefix of `maker_live_reason`'s scan-failure reason. A caller that must tell "cannot
#: verify" (a fault) from "a maker is live" (a known skip) tests for it, never re-scans.
SCAN_FAILED = "heartbeat scan failed"


def maker_live_reason(*, now: Optional[float] = None) -> Optional[str]:
    """Why a collector must not draw, or None. A scan failure reads as LIVE — when we cannot tell,
    we do not burst. Memoised for `MAKER_LIVE_CACHE_S` so a poll loop is not a directory scan loop.
    The ONE maker-liveness scan: other modules format this result, never re-scan
    (`tests/test_maker_liveness_owner.py`).

    A real-mode beat is live when `ok`, or when `stale` unless its pid is confirmed gone: a
    stale beat with a live or unknown pid may be a hung maker; a dead pid is not a maker.

    ⛔ Scans `config.HEARTBEAT_DIR`, the directory the makers WRITE (audit F2/C7): an empty scan
    reads as NOT live, so a default-directory scan would burst beside a real maker believing it
    had deferred.
    """
    global _maker_live_memo
    ts = time.time() if now is None else float(now)
    seen, cached = _maker_live_memo
    if seen and (ts - seen) < MAKER_LIVE_CACHE_S:
        return cached
    try:
        from bot.core import config
        from bot.core import heartbeat
        reason = None
        for d in heartbeat.scan(config.HEARTBEAT_DIR, now=ts):
            if (d.fields or {}).get("mode") != "real":
                continue
            if d.state == "ok" or (d.state == "stale"
                                   and getattr(d, "pid_running", None) is not False):
                reason = f"a real maker heartbeat is {d.state} ({d.name})"
                break
    except Exception as exc:                # cannot verify = refuse
        reason = (f"{SCAN_FAILED} ({type(exc).__name__}) — cannot verify that no real "
                  f"maker is live")
    _maker_live_memo = (ts, reason)
    return reason


def try_take(prio: int, *, path: Optional[str] = None, now: Optional[float] = None,
             pid: Optional[int] = None, register: bool = True,
             allow_during_ban: bool = False, endpoint: str = "", nonce: bool = False) -> bool:
    """One locked attempt at a token. True = taken and this process deregistered as a waiter.

    Refuses — and, with `register`, records itself as a waiter of class `prio` on its resource so
    the classes below it yield — when a higher-priority process waits on the SAME resource OR, for
    a non-`/book` request, the bucket is empty OR, for a `/book` read, `BOOK_GRANTS_PER_WINDOW` of
    them already fall inside `BOOK_WINDOW_S`. A `/book` grant never spends a token (`_RESOURCES`).
    Raises `VenueBanned` while the ban stands — for EVERY class, whatever its priority.

    ⛔ `allow_during_ban` IS THE ONLY EXEMPTION, AND IT IS AN EXPLICIT OPT-IN. A hand close, cancel, pos-guard or reconcile is the operator's own decision
    about their own position, and a rail that refuses it turns a rate limit into an unmanageable
    position — but that argument belongs to the SIX named tools, never to the default class, which
    is also what an unattended producer gets when nobody passes a priority. An exempt call is still
    METERED (it must not be the burst that extends the ban) and says so once per ban.
    """
    p = path or state_path()
    ts = time.time() if now is None else float(now)
    me = str(os.getpid() if pid is None else pid)
    with _StateLock(p) as locked:
        if not locked:
            raise VenueRefused(f"venue budget: lock unavailable — request refused ({p})")
        state = _read(p, ts)
        until = _ban_until(state, ts)
        if until is not None:
            ban = state.get("ban") or {}
            if not allow_during_ban:
                raise VenueBanned(until, str(ban.get("reason", "rate-limited")))
            key = (p, int(ban.get("n", 0) or 0))
            if key not in _operator_ban_logged:
                _operator_ban_logged.add(key)
                log.warning(f"venue_budget: operator call during box ban#{key[1]} "
                            f"(until {_iso(until)}) — metered, not refused")
        # ⛔ THE APP-LIMIT PAUSE HOLDS BOTH RESOURCES. The bucket drain alone no longer stops a
        # `/book` read, which spends no token; this is the explicit hold. A WAIT, not a raise.
        # ⛔ BOUNDED TO ONE PAUSE FROM `now`, like `_book_window`'s future stamps: a backwards
        # clock step must never hold every request on the IP — cancel-all and flatten included —
        # for the size of the step. A clamp is persisted even on a refusal (`pause_dirty`).
        pause_until = float(state.get("pause_until") or 0.0)
        pause_dirty = pause_until > ts + VENUE_APP_LIMIT_PAUSE_S
        if pause_dirty:
            pause_until = state["pause_until"] = ts + VENUE_APP_LIMIT_PAUSE_S
        paused = ts < pause_until
        _refill(state, ts, p)
        waiting = _live_waiters(state, ts)
        cls = endpoint_class(endpoint, nonce)
        resource = _RESOURCE_BOOK if cls in _BOOK_CLASSES else _RESOURCE_TOKEN
        canary = _in_canary(state, ts)
        # ⛔ ONLY WAITERS ON THIS REQUEST'S RESOURCE HOLD IT BACK (see `_RESOURCES`) — for the
        # priority yield AND the lease claim. Inside the canary there is one token for everybody.
        rivals = {w_pid: w for w_pid, w in waiting.items()
                  if w_pid == me or canary or _blocks(w, resource)}
        lease_dirty, lease_held_elsewhere = False, False
        # Every grant requires the lock, including recovery calls that may bypass a ban.
        if locked and prio >= PRIO_COLLECTOR_HIGH:
            may_draw, lease_dirty = _claim_collector_lease(state, ts, int(me), prio, rivals)
            lease_held_elsewhere = not may_draw
        blocked_by = min((w[0] for w_pid, w in rivals.items() if w_pid != me), default=None)
        higher_waiting = blocked_by is not None and blocked_by < prio
        # ⛔ THE ROLLING `/book` WINDOW, ABOVE EVERY CLASS INCLUDING `allow_during_ban`. A full
        # window is a REFUSAL, never a sleep inside the lock: the locked section runs off the event
        # loop and `acquire` already polls at `VENUE_BUDGET_POLL_S`, so a blocked caller registers
        # as an ordinary waiter and priority still puts the maker and the operator first. The wait
        # is bounded by `BOOK_WINDOW_S`. Non-`/book` requests never consult it and never append.
        window, window_dirty = (_book_window(state, ts) if cls in _BOOK_CLASSES
                                else (None, False))
        book_blocked = window is not None and len(window) >= BOOK_GRANTS_PER_WINDOW
        # ⛔ A COLLECTOR'S `/book` GRANTS ARE SPACED EVENLY, ONE PER `BOOK_WINDOW_S /
        # BOOK_GRANTS_PER_WINDOW` after the newest grant in the shared window. Same ceiling; it
        # removes 4-at-the-edge bunching (a collector burst tripped the edge under the ceiling).
        # COLLECTOR CLASSES ONLY: the maker's
        # public reads share the collector bucket at `PRIO_OPERATOR` and keep their burst grants.
        if window and not book_blocked and prio >= PRIO_COLLECTOR_HIGH:
            book_blocked = ts - max(window) < BOOK_WINDOW_S / BOOK_GRANTS_PER_WINDOW
        # ⛔ POST-LIFT RAMP SPACING FOR `/book`. A `/book` grant spends
        # no token, so the token ramp cannot slow it; inside the ramp it must ALSO sit one
        # ramp interval after the newest grant in the SHARED window — cross-process by
        # construction, and a future stamp is already rebased to `now`, so a clock anomaly costs at
        # most one spacing interval. The general ramp rate, never the collector lease's pace.
        # ⛔ THE EFFECTIVE RAMP RATE, `min(VENUE_RAMP_REQ_PER_S, bucket rate)` — exactly what `_refill`
        # gives tokens ("the ramp is a ceiling, never a lift"); spacing by the raw constant would be
        # looser than the token ramp `/book` must match.
        if window and not book_blocked and _in_ramp(state, ts):
            book_blocked = ts - max(window) < ramp_book_spacing_s(p)
        if window_dirty:
            # A rebased window must reach the file even though this call is about to be REFUSED,
            # or every process re-derives the same future stamps from the same stale state and the
            # hold never starts. This is also why it defeats the skip-the-write early return below.
            state["book_window"] = window
        spends_token = resource == _RESOURCE_TOKEN or canary
        got = ((not spends_token or float(state["tokens"]) >= 1.0) and not higher_waiting
               and not lease_held_elsewhere and not book_blocked and not paused)
        # A waiter re-stamps at most once per half TTL: the registration only has to stay FRESH,
        # and a 20 Hz poll loop rewriting the file every tick is 20 writes/s per waiter for one
        # unchanged fact.
        stale_stamp = ts - float((waiting.get(me) or [0, 0.0])[1]) >= VENUE_WAITER_TTL_S / 2
        # One pid can wait on both resources at once (the maker's coroutines share it): a live
        # entry tagged for the OTHER resource is widened to untagged = both, once, not flipped.
        widen = me in waiting and not stale_stamp and len(waiting[me]) > 3 \
            and waiting[me][3] != resource
        if got:
            lease = state.get("ramp_lease")
            if (prio >= PRIO_COLLECTOR_HIGH and isinstance(lease, dict)
                    and lease.get("pid") == int(me)):
                lease["last_grant_ts"] = ts     # the lease's pace stamp, on the token's own write
                lease_dirty = True
            if spends_token:
                state["tokens"] = float(state["tokens"]) - 1.0
            waiting.pop(me, None)
            if window is not None:
                state["book_window"] = window + [ts]
            _count_grant(state, ts, cls)
            if _in_canary(state, ts):
                ban = state.get("ban") or {}
                ban["canary_ts"] = ts
                state["ban"] = ban
                log.warning(f"venue_budget: canary after ban#{int(ban.get('n', 0) or 0)} "
                            f"granted to prio {prio}")
        elif register and (me not in waiting or stale_stamp):
            waiting[me] = [int(prio), ts, _waiting_since(waiting, me, ts), resource]
        elif register and widen:
            waiting[me] = waiting[me][:3]
        elif not got and not lease_dirty and not window_dirty and not pause_dirty:
            state["waiting"] = waiting
            return False                    # nothing changed; skip the write entirely
        state["waiting"] = waiting
        if locked:
            _write(p, state)
        return got


async def acquire(prio: int, *, beside_maker: bool = False, source_ip: str = "",
                  allow_during_ban: bool = False, path: Optional[str] = None,
                  endpoint: str = "", nonce: bool = False) -> None:
    """Block until this process may issue ONE Poly US request. The whole gate, in call order:
    collector-beside-a-maker → ban → priority-respecting token (the last two are `try_take`'s,
    under one lock).

    Raises `MakerLive` (a collector with `beside_maker=False` on the shared route) or `VenueBanned`
    (every class, unless `allow_during_ban` — see `try_take`).

    ⛔ AN ABANDONED WAIT IS NOT DEREGISTERED. A raise (a ban arming mid-wait, a cancelled task)
    leaves this process's waiter entry behind to expire on its own after `VENUE_WAITER_TTL_S`. The
    locked drop it replaces cost a lock acquisition on the exception path — inside the maker's
    teardown, where the loop is already unwinding — to save at most one second of the classes below
    us yielding. Error direction: a collector waits up to one extra second.

    ⛔ THE LOCKED SECTION RUNS OFF THE EVENT LOOP (`asyncio.to_thread`). `flock` + read + atomic
    write is blocking work, and the maker awaits this before every request: on the loop thread a
    contended lock would stall the quote cadence and the kill-switch check together.

    ⛔ THE MAKER GATE IS PER SOURCE ADDRESS. A collector that BOUND a source address is not on the
    maker's IP: the venue's public limit and Cloudflare's edge are both per IP, and the maker's API
    key never leaves the maker's IP, so that collector's reads cannot cost the maker a token or a
    ban. Only a collector on the DEFAULT route (blank `source_ip`, the shared primary IP) has to
    stand down while a real maker is beating.
    """
    p = path or state_path(source_ip)
    if prio >= PRIO_COLLECTOR_HIGH and not beside_maker and not source_ip:
        reason = maker_live_reason()
        if reason:
            raise MakerLive(reason)
    while not await asyncio.to_thread(try_take, prio, path=p,
                                      allow_during_ban=allow_during_ban,
                                      endpoint=endpoint, nonce=nonce):
        await asyncio.sleep(VENUE_BUDGET_POLL_S)


# ── what counts as "we were rate-limited" ────────────────────────────────────────────────────

#: Cloudflare's own rate-limit page: `error code: 1015`, or its "Access denied" block naming
#: Cloudflare. Served in FRONT of the origin, so the STATUS can be 403/429/503 — the marker is the
#: signal, not the code [venue-reference § Poly US rate limits].
#: ONE matcher, `_cf_match`, names the branch for the ban, the app-limit test and `cf_match=`, so
#: they cannot drift. The explicit code is `venue_backoff.cf_error_code` on tag-stripped text —
#: the same helper `classify` uses — so `cf_code=` and the ban agree on 1015.
_CF_MARKER_NAMED_RE = re.compile("|".join(f"(?P<m{i}>{p})" for i, (_, p) in enumerate(CF_ACCESS_DENIED_ALTS)),
                                 re.IGNORECASE | re.DOTALL)

#: ⛔ NOT A RATE LIMIT, WHATEVER IT SAYS. "Global Rate Limit Exceeded" on the ORDER endpoints is a
#: DOCUMENTED 5-second order-processing stopgap during high-latency periods (new orders and
#: cancel/replace, not standalone cancels) — the venue's own docs say do not throttle down in
#: response to it [venue-reference § Poly US rate limits]. Banning the whole box for 4 minutes
#: because one create met a 5-second stopgap would cost a quoting evening for a non-event.
_ORDER_STOPGAP_RE = re.compile(r"global rate limit exceeded", re.IGNORECASE)


def _cf_match(text: str) -> str:
    """The Cloudflare marker branch `text` hits — explicit 1015 first, then access-denied — or "none"."""
    if cf_error_code(normalize_error_text(text)) == "1015":
        return "1015"
    hit = _CF_MARKER_NAMED_RE.search(text)
    return CF_ACCESS_DENIED_ALTS[int(hit.lastgroup[1:])][0] if hit and hit.lastgroup else "none"


def _exc_text(exc: BaseException) -> str:
    """Class name + message + the response BODY, which is where Cloudflare's marker lives."""
    parts = [type(exc).__name__, str(exc)]
    body = getattr(exc, "body", None)
    if body is not None:
        parts.append(str(body))
    resp = getattr(exc, "response", None)
    text = getattr(resp, "text", None)
    if isinstance(text, str):
        parts.append(text)
    return " ".join(parts)[:8000]


def _status_of(exc: BaseException) -> Optional[int]:
    for candidate in (getattr(exc, "status_code", None),
                      getattr(getattr(exc, "response", None), "status_code", None)):
        if isinstance(candidate, int):
            return candidate
    return None


#: Response headers worth keeping when the venue limits us, in print order. ⛔ RESPONSE ONLY, and
#: never `set-cookie`: a request header carries the API key.
_LIMIT_HEADERS = ("retry-after", "cf-ray", "cf-mitigated", "cf-cache-status", "date")


def _response_headers(exc: BaseException) -> dict[str, str]:
    """`exc`'s RESPONSE headers, lower-cased, or `{}`. ⛔ Never the request's: it carries the key."""
    headers = getattr(getattr(exc, "response", None), "headers", None)
    try:
        return {str(k).lower(): str(v) for k, v in dict(headers).items()}
    except (TypeError, ValueError, AttributeError):
        return {}


def limit_headers(exc: BaseException) -> str:
    """`k=v k=v` for the limit-bearing RESPONSE headers on `exc`, or `""` when it carries none.

    We have been guessing the block duration from re-ban timings; the edge usually states it
    (`retry-after`) and always identifies the decision (`cf-ray`, `cf-mitigated`). Pure: it reads
    the `httpx.Response` the SDK's `APIStatusError` already holds and decides nothing.
    """
    seen = _response_headers(exc)
    out = [f"{k}={seen[k]}" for k in _LIMIT_HEADERS if k in seen]
    out += [f"{k}={v}" for k, v in sorted(seen.items())
            if k not in _LIMIT_HEADERS and ("ratelimit" in k or "rate-limit" in k)]
    return " ".join(out)


def failing_request(exc: BaseException) -> str:
    """`METHOD /path` for the request that earned `exc`, `nonce` appended when it carried our
    `_=` cache-bust param, or `""`.

    WHICH READ EARNED IT, not just when: ONE process at ~51 req/min took a 429 while `<unit>` at 50/min never trips — flb pages `markets.list`, the
    other nonces every book read into a Cloudflare cache MISS. Never the query string itself: it
    can carry ids we do not want in a log line.
    """
    request = getattr(getattr(exc, "response", None), "request", None)
    url = getattr(request, "url", None)
    if url is None:
        return ""
    nonce = " nonce" if "_=" in str(getattr(url, "query", b"") or b"") else ""
    return f"{getattr(request, 'method', '?')} {getattr(url, 'path', '?')}{nonce}"


def retry_after_s(exc: BaseException) -> Optional[float]:
    """The edge's own `Retry-After`, in seconds, or None (absent, an HTTP-date form, unparseable).

    RFC 7231 allows a date form; we do not translate it — a clock-skewed guess at a block length is
    worse than the no-header fallback.
    """
    raw = _response_headers(exc).get("retry-after")
    try:
        return float(raw) if raw is not None else None
    except (TypeError, ValueError):
        return None


_HEADER_NAMES_MAX = 40
_HEADER_NAMES_CHARS = 400
#: What a failed or response-less extraction logs: every field present, every value blank.
_DIAG_BLANK = "status= content_type= retry_after= cf_ray= request_id= cf_match= cf_code= header_names= excerpt="


def _diag_fields(exc: BaseException) -> str:
    """Bounded diagnostic fields from the RECEIVED response on `exc`. ⛔ Response data only —
    never a request header, a cookie or the full body; at most the matcher's 8000-char window."""
    resp = getattr(exc, "response", None)
    if resp is None:
        return _DIAG_BLANK
    h = _response_headers(exc)
    rid = next((v for k, v in sorted(h.items()) if "request-id" in k or "requestid" in k), "")
    cf_match = _cf_match(_exc_text(exc))
    body = getattr(resp, "text", None)
    if not isinstance(body, str):
        body = "" if getattr(exc, "body", None) is None else str(exc.body)   # type: ignore[attr-defined]
    text = normalize_error_text(body[:8000])
    code = cf_error_code(text)
    at = _CF_MARKER_NAMED_RE.search(text)
    start = max(0, at.start() - 100) if at else 0
    excerpt = "".join(ch for ch in text[start:start + 300] if ch.isprintable()).replace('"', "'")

    def one(v: object) -> str:
        return "".join(str(v).split())[:120]
    # Response header NAMES only, never a value: which headers exist at all, capped.
    names = ",".join(one(k) for k in sorted(h)[:_HEADER_NAMES_MAX])[:_HEADER_NAMES_CHARS]
    return (f"status={one(getattr(resp, 'status_code', ''))} "
            f"content_type={one(h.get('content-type', ''))} "
            f"retry_after={one(h.get('retry-after', ''))} cf_ray={one(h.get('cf-ray', ''))} "
            f"request_id={one(rid)} cf_match={cf_match} "
            f"cf_code={code} header_names={names} excerpt=\"{excerpt}\"")


def venue_diag(exc: BaseException) -> str:
    """`_diag_fields`, or all-blank fields when extraction fails. ⛔ EVIDENCE, NEVER A GATE: it
    must not alter the exception, the classification, the ban or the latch."""
    try:
        return _diag_fields(exc)
    except Exception:  # noqa: BLE001 — a diagnostic failure degrades to blanks
        return _DIAG_BLANK


def is_cf_ban(exc: BaseException) -> bool:
    """Is this exception evidence of a **Cloudflare EDGE ban** — the only thing that arms the
    ladder? ONE signal: the 1015 / access-denied marker anywhere in the message or body, at any
    status (the edge serves its page in front of the origin, so the exception class is not
    reliable).

    ⛔ A BARE 429 IS NOT THIS. The venue's own guidance for its
    app limit is "stop, wait ≥1 s, exponential backoff" — a one-second box pause, not a
    four-minute stop that also takes the maker down. See `is_app_limit`.

    ⛔ AND NEVER OUR OWN REFUSAL. `VenueBanned`/`MakerLive` carry the ban text by construction;
    reading one back as venue evidence is a ban that re-arms itself off traffic that never left
    the box — `venue_backoff.arm`'s own stuck-latch trap, one layer down.
    """
    if isinstance(exc, VenueRefused):
        return False
    return _cf_match(_exc_text(exc)) != "none"


def is_app_limit(exc: BaseException) -> bool:
    """Is this a bare HTTP 429 that is neither a Cloudflare page nor the documented
    order-endpoint stopgap? It signals a pause, not a verified quota. Ban nothing.

    A 400 or a 503 that merely MENTIONS a rate limit is the origin talking about an order or an
    outage and is neither.
    """
    if isinstance(exc, VenueRefused) or _status_of(exc) != 429:
        return False
    text = _exc_text(exc)
    return not _ORDER_STOPGAP_RE.search(text) and _cf_match(text) == "none"


def app_limit_pause(*, path: Optional[str] = None, now: Optional[float] = None,
                    detail: str = "") -> float:
    """Hold the box `VENUE_APP_LIMIT_PAUSE_S` and drain the bucket. Returns the resume time.

    ⛔ THE HOLD IS `pause_until`, NOT THE DRAIN. A `/book` read spends no token, so an empty bucket
    would stop only non-book traffic; and `_refill` restamps `ts` to `now` on the next take, so the
    forward-dated stamp alone is a drain, not a hold. `try_take` refuses BOTH resources while
    `now < pause_until`, and every class — maker included — waits it out inside `acquire`.
    """
    p = path or state_path()
    ts = time.time() if now is None else float(now)
    resume = ts + VENUE_APP_LIMIT_PAUSE_S
    with _StateLock(p) as locked:
        if not locked:
            raise VenueRefused(f"venue budget: lock unavailable — pause not recorded ({p})")
        state = _read(p, ts)
        state["tokens"], state["ts"], state["pause_until"] = 0.0, resume, resume
        _write(p, state)
    log.warning(f"venue_budget: venue app limit (429) — box paused "
                f"{VENUE_APP_LIMIT_PAUSE_S:.0f}s, bucket drained; NO ban armed"
                + (f" [{detail}]" if detail else ""))
    return resume


# ── the insertion point ──────────────────────────────────────────────────────────────────────

#: Attribute `install`'s funnel sets on every exception it passes: the sending route's label.
SOURCE_ATTR = "venue_source"


def install(sdk: Any, *, prio: int, beside_maker: bool = False, source_ip: str = "",
            allow_during_ban: bool = False) -> Any:
    """Meter every REST request this SDK instance makes. Idempotent per instance.

    `AsyncPolymarketUS._request` is the ONE funnel: `get`/`post`/`delete` and every resource
    (`markets`, `orders`, `portfolio`, …) route through it, so producers that page
    `client._sdk.markets.list` directly are metered too. Wrapping the INSTANCE, not the class,
    keeps each client's priority its own.

    `source_ip` selects the bucket (and the ban flag) — the address this SDK's transport is bound
    to, never a second guess at it.
    """
    original = getattr(sdk, "_request", None)
    if original is None or getattr(original, "_venue_budget", False):
        return sdk
    path = state_path(source_ip)
    label = source_label(source_ip)

    def _refuse_if_route_latched() -> None:
        if prio != PRIO_MAKER and not allow_during_ban:
            route_latch = venue_backoff.read_route_latch(label)
            if route_latch is not None:
                refused = VenueBanned(route_latch["until"],
                                      f"route {label} latch: {route_latch.get('reason', 'ban')}")
                setattr(refused, SOURCE_ATTR, label)
                raise refused

    async def _budgeted(*args: Any, **kwargs: Any) -> Any:
        # WHICH read this token is for. The SDK funnel is `_request(method, path, *, query=…)` on
        # a BOUND instance, so `args` is `(method, path)`; `_` in the query is our cache-bust
        # nonce (a deliberate CDN miss), which is the class that trips the key.
        endpoint = " ".join(str(a) for a in args[:2])
        query = kwargs.get("query") or {}
        nonce = "_" in query if isinstance(query, dict) else False
        # TAPE ONLY (`bot/core/request_tape.py`): who is sending, and how long the pacer held us.
        # It decides nothing here; the transport fills in the send itself under this context.
        t_acquire = time.perf_counter()
        # ⛔ THE ROUTE'S SHARED BAN LATCH, BEFORE ANY SEND. A CF 429 with a short Retry-After lifts
        # this bucket's own ban in ~30 s, but a longer route latch in `venue_backoff.json` may
        # stand — and only `obey_venue_backoff` producers read it, so without this the maker's
        # collector-route public reads re-trip the edge. Same refusal as the bucket
        # ban. The maker's PRIVATE client (`PRIO_MAKER`) and the recovery exemption are untouched.
        _refuse_if_route_latched()
        await acquire(prio, beside_maker=beside_maker, source_ip=source_ip,
                      allow_during_ban=allow_during_ban, path=path,
                      endpoint=endpoint, nonce=nonce)
        # ⛔ AGAIN AT THE DISPATCH BOUNDARY, after every wait: another process can arm the latch
        # while this request polls in `acquire` (whose loop reads the bucket ban, not the latch).
        # The grant already taken is NOT refunded — a spent token/window slot/canary is the
        # conservative error. Not atomic across processes: a latch armed between this read and
        # the send below still lets this one request through. No lock is held over the send.
        _refuse_if_route_latched()
        ctx = request_tape.RequestCtx(
            unit=caller_label(), pid=os.getpid(), prio=prio, endpoint=endpoint,
            endpoint_class=endpoint_class(endpoint, nonce),
            slug=request_tape.slug_of(str(args[1]) if len(args) > 1 else ""),
            nonce=nonce, bucket_key=path, pacer_wait_s=time.perf_counter() - t_acquire)
        token = request_tape.set_ctx(ctx)
        verdict = "ok"
        try:
            return await original(*args, **kwargs)
        except BaseException as exc:
            # The route that SENT this request travels with its error: a shared handler
            # (`poly_market_screen.note_venue_error`) must latch this route, not its process's.
            try:
                setattr(exc, SOURCE_ATTR, label)
            except (AttributeError, TypeError):
                pass
            # ⛔ TWO DIFFERENT ANSWERS TO TWO DIFFERENT SIGNALS. A Cloudflare page means the EDGE
            # has us and every further request extends it (minutes). A bare 429 signals a pause,
            # without establishing the quota; the documented remedy starts with a second (venue-reference
            # § Poly US rate limits) — arming the ladder on it would stop the maker for four
            # minutes over one over-eager second.
            # The venue's own headers and the failing request, kept ahead of the CF HTML so they
            # survive the reason cap.
            detail = " ".join(x for x in (limit_headers(exc), failing_request(exc)) if x)
            if is_cf_ban(exc):
                verdict = "cf_ban"
                text = f"{type(exc).__name__}: {exc}"
                reason = f"{detail} | {text}" if detail else text
                stated = retry_after_s(exc)
                ban = record_ban(reason, path=path, retry_after=stated, diag=venue_diag(exc))
                # The route latch arms on a REPEAT trip in the ladder window (`n` is 1 on a first
                # trip, 0 on the breaker trip) or on an edge-stated wait; a lone header-less CF
                # hit gets the budget ban + canary + ramp only. ⛔ An
                # edge-stated wait, first OR repeat, latches the route for the budget ban's OWN
                # hold (`venue_backoff`'s doubling rule took a repeat 10 s block to a 50-min route
                # latch). A header-less repeat too: the re-trip ladder
                # already escalates, so the latch never doubles on top of it.
                repeat = ban.get("n") != 1
                has_stated = stated is not None and stated > 0
                if repeat or has_stated:
                    try:
                        venue_backoff.arm(venue_backoff.BAN, reason, source=label,
                                          hold_s=float(ban["until"]) - time.time())
                    except Exception as latch_exc:  # the venue's exception must remain authoritative
                        log.error(f"venue_budget: route backoff write failed ({latch_exc})")
            elif is_app_limit(exc):
                verdict = "app_limit"
                app_limit_pause(path=path, detail=f"{detail} {venue_diag(exc)}".strip())
            else:
                verdict = "error"
            raise
        finally:
            # ⛔ A RAISE HERE WOULD REPLACE THE VENUE'S EXCEPTION. This `finally` runs on the path
            # of every order, cancel and reconcile read: an exception escaping it either masks the
            # CF-ban we just classified (leaving the ladder armed but the caller told the wrong
            # thing) or fails a request the venue ACCEPTED. Telemetry never costs a request — the
            # tape going quiet is always the cheaper outcome.
            try:
                request_tape.reset_ctx(token)
                request_tape.flush_ctx(ctx, verdict)
            except Exception:              # noqa: BLE001 — never let telemetry escape the funnel
                pass

    _budgeted._venue_budget = True          # type: ignore[attr-defined]
    sdk._request = _budgeted
    return sdk

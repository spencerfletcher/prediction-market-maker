"""
bot/core/venue_backoff.py
─────────────────────────
The shared VENUE-HEALTH LATCH — one small file on disk with global 5xx degradation and
source-scoped Cloudflare/rate bans.

WHY THIS EXISTS
───────────────
On 2026-08-26 a sick venue route started returning 500s. Nothing in the fleet knew that, so:

  · `<unit>` woke on its timer and walked the events crawl, taking `_RETRY_BACKOFF_S`
    (2s, 5s) retries on EVERY page before giving up;
  · `<unit>` and `<unit>` did the same on their own cadences;
  · each unit then came back on the NEXT tick and did it again.

Retrying an erroring venue on schedule, from three processes, is exactly the burst shape
Cloudflare bans the box IP for — and it did (**1015**). The launch skill §1 records what that
costs: CF bans near ~10 req/s sustained, the ban **outlives its cause by 15–25 minutes**, and
**every request issued during the ban extends it**. So the fleet's blind retries were not merely
useless, they were actively prolonging the outage they were reacting to.

The operator's directive is the shape of this module: producers **hold themselves with backoff**
when the venue is erroring. Not stop (a stopped producer is the T0-2 failure mode — it silently
stays stopped), and not retry blindly (that is the ban). Hold, then resume on the next timer tick.

WHAT THIS IS AND IS NOT
───────────────────────
- It is **advisory and opt-in on the READ side.** Writing the latch is safe for anyone; only a
  client constructed with `obey_venue_backoff=True` ever *obeys* it. The live maker constructs
  its client with the default (False) and is therefore never starved by a producer's latch — its
  budget discipline is its own, and a producer's observation must not stop a real-money run from
  reading its own book.
- It is **not** a rate limiter, a circuit breaker with half-open probing, or a retry policy.
- It is **fail-OPEN by construction**: a missing, unreadable, corrupt or expired latch means "no
  backoff", i.e. business as usual. That is the right direction here — the cost of a false latch
  is a lost producer pass (self-healing next tick), but the cost of a latch that cannot be cleared
  is a permanently blind flow map, and `poly_event_risk` gate 7 FAILS CLOSED on a stale map, so a
  stuck latch would block real-money launches. A corrupt file is therefore treated as ABSENT — but
  LOUDLY (`log.error`), never silently, per this repo's cannot-verify-is-not-flat rule.

THE FILE
────────
`logs/venue_backoff.json`, written atomically+durably through `bot.core.durable` (the same rail
the loss cap and heartbeat use — SIGKILL is the death this box actually suffers):

    {"schema": 2, "global": null,
     "routes": {"default": {"kind": "ban", "until": 1756270000.0, ...}}}

`degraded` is global; `ban` is keyed by `venue_budget.source_label`. Legacy unscoped records remain
global until expiry so a new reader cannot bypass a live old-format ban.
"""
from __future__ import annotations

import fcntl
import os
import re
import sys
import time
from typing import Any, Optional

from bot.core import durable
from bot.core.logger import get_logger

log = get_logger(__name__)

try:  # exercised implicitly; the fallback is for a checkout without the SDK
    from polymarket_us.errors import (
        APIStatusError,
        InternalServerError,
        RateLimitError,
    )
except ImportError:
    APIStatusError = InternalServerError = RateLimitError = ()  # type: ignore[assignment,misc]

#: Default latch location. ABSOLUTE via `repo_path` — a relative operational path is how the loss
#: caps went silently inert (durable.py's own header), and producers run from assorted cwds.
LATCH_PATH = durable.repo_path("logs", "venue_backoff.json")

#: A CF-1015 ban outlives its cause by 15–25 min (launch skill §1). 25 = the top of that range:
#: undershooting means resuming INTO the ban, and every request during a ban extends it, so the
#: asymmetry says round up.
BAN_S = 25 * 60.0
#: A degraded (5xx) venue is not punishing us for asking — it is just broken. Shorter hold.
DEGRADED_S = 10 * 60.0
#: Exponential extension ceiling. Beyond an hour the timers have long since provided the retry
#: cadence this module is trying to imitate, and a longer hold only risks a stuck latch.
MAX_S = 60 * 60.0

#: N 5xx within M seconds, across ONE process's own reads, arms `degraded`.
DEGRADED_THRESHOLD = 5
DEGRADED_WINDOW_S = 5 * 60.0

BAN = "ban"
DEGRADED = "degraded"
_KIND_RANK = {DEGRADED: 1, BAN: 2}
_SCHEMA_VERSION = 2
_LOCK_TIMEOUT_S = 0.25
_LOCK_POLL_S = 0.01
_STATE_MODE = 0o644

#: Cloudflare's rate-limit page says `error code: 1015` / `Error 1015` in the BODY of an otherwise
#: ordinary 4xx/403/429 — the status alone does not identify it, so the text is scanned too. Only
#: the ERROR-CODE framing counts, read on tag-stripped text (the HTML page splits "Error" and
#: "1015" across spans): a bare 1015 in a payload (a price, a market id) is not Cloudflare.
#: Shared with `venue_budget` (ban matcher and diagnostic `cf_code=`), which imports it from here.
_TAG_RE = re.compile(r"<(script|style)\b.*?</\1\s*>|<[^>]*>", re.IGNORECASE | re.DOTALL)
_CF_CODE_RE = re.compile(r"error\s*(?:code:?\s*)?(1\d{3})\b", re.IGNORECASE)
_RATE_TEXT_RE = re.compile(r"rate.?limit|too many requests", re.IGNORECASE)
_CLOUDFLARE_RE = re.compile(r"cloudflare", re.IGNORECASE)
#: Cloudflare's "Access denied" page, NAMED, in match order (`venue_budget`'s `cf_match=` names).
CF_ACCESS_DENIED_ALTS = (("access_denied_cloudflare", r"access denied.{0,400}cloudflare"),
                         ("cloudflare_access_denied", r"cloudflare.{0,400}access denied"))
_CF_ACCESS_DENIED_RE = re.compile("|".join(p for _, p in CF_ACCESS_DENIED_ALTS),
                                  re.IGNORECASE | re.DOTALL)


def normalize_error_text(text: str) -> str:
    """Tags stripped, whitespace collapsed. The caller bounds `text`; this adds no read."""
    return " ".join(_TAG_RE.sub(" ", text).split())


def cf_error_code(normalized: str) -> str:
    """The Cloudflare error number the page STATES ("error code: 1015", "Error 1015"), or "".
    `1015` wins when stated at all, so the ban matcher and the diagnostic cannot disagree on it."""
    codes = _CF_CODE_RE.findall(normalized)
    return "1015" if "1015" in codes else (codes[0] if codes else "")


class VenueBackoff(Exception):
    """Raised INSTEAD of issuing a venue request, while the latch is active.

    A distinct type on purpose. Producers must be able to tell "we deliberately did not ask" from
    "we asked and it failed" — the first is a clean abandon that the systemd timer will retry, the
    second is a real error that deserves its retry budget. Collapsing them is how a hold becomes a
    hammer: a `VenueBackoff` caught by a generic `except Exception` retry loop would sleep and try
    again, which is the exact behaviour this module exists to remove.
    """

    def __init__(self, kind: str, until: float, remaining_s: float, reason: str) -> None:
        super().__init__(
            f"venue backoff active ({kind}): {remaining_s:.0f}s remaining — not spending a "
            f"request. Latched because: {reason}")
        self.kind = kind
        self.until = until
        self.remaining_s = remaining_s
        self.reason = reason


# ── reading ──────────────────────────────────────────────────────────────────────────────────

#: (stat key) -> parsed dict|None. Producers call `read_latch` once per venue read, so the parse
#: is memoised on the file's identity; the EXPIRY is still evaluated against `now` every call, so
#: a cached entry can never keep a lapsed latch alive.
_memo: tuple[Any, Any] = (None, None)


def _valid_record(obj: object, path: str, label: str) -> Optional[dict]:
    if obj is None:
        return None
    if not isinstance(obj, dict) or obj.get("kind") not in _KIND_RANK:
        log.error(f"venue_backoff: UNRECOGNISED {label} latch shape in {path} "
                  f"({str(obj)[:200]}) — treating as NO LATCH")
        return None
    try:
        obj["until"] = float(obj["until"])
    except (KeyError, TypeError, ValueError):
        log.error(f"venue_backoff: {label} latch in {path} has no usable `until` "
                  f"({obj.get('until')!r}) — treating as NO LATCH")
        return None
    # A hand-edited or bogus far-future `until` must not hold forever: no legitimate write lands
    # past its own `written_at` (else `since`) + `MAX_S` — rule 3 caps each hold at `MAX_S`.
    anchor = obj.get("written_at", obj.get("since"))
    try:
        obj["until"] = min(obj["until"], float(anchor) + MAX_S)
    except (TypeError, ValueError):
        pass
    return obj


def _read_raw(path: str) -> Optional[dict]:
    """The parsed file, or None when absent/corrupt/unrecognised. Corrupt is LOUD."""
    global _memo
    try:
        st = os.stat(path)
        key = (path, st.st_mtime_ns, st.st_size)
    except FileNotFoundError:
        return None
    except OSError as exc:
        log.error(f"venue_backoff: cannot stat {path} ({exc}) — treating as NO LATCH")
        return None
    if _memo[0] == key:
        return _memo[1]
    try:
        obj = durable.read_json_strict(path)
    except durable.StateCorrupt as exc:
        # Fail OPEN, loudly. See the module header: a latch that cannot be cleared blocks
        # real-money launches through gate 7, which is worse than a lost hold.
        log.error(f"venue_backoff: CORRUPT latch {path} ({exc}) — treating as NO LATCH. "
                  f"Delete it if this persists; producers are running unheld.")
        _memo = (key, None)
        return None
    if isinstance(obj, dict) and obj.get("schema") == _SCHEMA_VERSION:
        obj["global"] = _valid_record(obj.get("global"), path, "global")
        routes = obj.get("routes")
        if not isinstance(routes, dict):
            log.error(f"venue_backoff: UNRECOGNISED routes shape in {path} — treating routes as empty")
            routes = {}
        obj["routes"] = {str(source): record for source, raw in routes.items()
                         if (record := _valid_record(raw, path, f"route {source!r}")) is not None}
    else:
        obj = _valid_record(obj, path, "legacy")
    _memo = (key, obj)
    return obj


def _active(record: Optional[dict], now: float) -> Optional[dict]:
    return record if record is not None and record["until"] > now else None


def read_latch(path: Optional[str] = None, *, now: Optional[float] = None,
               source: Optional[str] = None) -> Optional[dict]:
    """The ACTIVE latch, or None when there is none (absent, corrupt, or expired).

    Expiry is the whole retry mechanism: nothing clears the latch, it simply stops being true.
    That matters because the process that armed it may be long dead — a hold that needed an
    explicit release would outlive its writer and become the stuck latch described above.
    """
    ts = time.time() if now is None else float(now)
    obj = _read_raw(path or LATCH_PATH)
    if obj is None:
        return None
    if obj.get("schema") != _SCHEMA_VERSION:
        # Compatibility: an old unscoped ban has unknown origin, so every source obeys it until
        # expiry. Treating it as `default` could send a bound collector into a still-live old ban.
        return _active(obj, ts)
    global_latch = _active(obj.get("global"), ts)
    if source is None:
        candidates = [latch for record in (obj.get("routes") or {}).values()
                      if (latch := _active(record, ts)) is not None]
        if global_latch is not None:
            candidates.append(global_latch)
        return max(candidates, key=lambda latch: (_KIND_RANK[latch["kind"]], latch["until"]),
                   default=None)
    route_latch = _active((obj.get("routes") or {}).get(source), ts) if source else None
    if route_latch is not None and (global_latch is None or
                                    _KIND_RANK[route_latch["kind"]] >=
                                    _KIND_RANK[global_latch["kind"]]):
        return route_latch
    return global_latch


def read_route_latch(source: str, path: Optional[str] = None, *,
                     now: Optional[float] = None) -> Optional[dict]:
    """The active v2 ban for exactly `source`; legacy unscoped records are not route records."""
    ts = time.time() if now is None else float(now)
    obj = _read_raw(path or LATCH_PATH)
    if obj is None or obj.get("schema") != _SCHEMA_VERSION:
        return None
    return _active((obj.get("routes") or {}).get(source), ts)


def read_global_latch(path: Optional[str] = None, *, now: Optional[float] = None) -> Optional[dict]:
    """The active global record; a legacy unscoped record is global by compatibility policy."""
    ts = time.time() if now is None else float(now)
    obj = _read_raw(path or LATCH_PATH)
    if obj is None:
        return None
    return _active(obj if obj.get("schema") != _SCHEMA_VERSION else obj.get("global"), ts)


def raise_if_active(path: Optional[str] = None, *, now: Optional[float] = None,
                    source: Optional[str] = None) -> None:
    """Raise `VenueBackoff` when the latch is active. The read-side check, in one line."""
    ts = time.time() if now is None else float(now)
    latch = read_latch(path, now=ts, source=source)
    if latch is not None:
        raise VenueBackoff(latch["kind"], latch["until"], latch["until"] - ts,
                           str(latch.get("reason", "unrecorded")))


def describe(latch: Optional[dict], *, now: Optional[float] = None) -> str:
    """One human line for a log/report. `None` renders as the clear state, not as an empty string —
    a status rail that prints nothing when healthy is indistinguishable from one that is broken."""
    if latch is None:
        return "venue backoff: CLEAR"
    ts = time.time() if now is None else float(now)
    return (f"venue backoff: {latch['kind'].upper()} for another "
            f"{max(0.0, latch['until'] - ts) / 60:.1f} min "
            f"(armed by {latch.get('written_by', '?')}: {str(latch.get('reason', '?'))[:120]})")


# ── writing ──────────────────────────────────────────────────────────────────────────────────

def _writer_name() -> str:
    """Best-effort identity of the arming process, for the report line. Never raises."""
    try:
        return os.path.basename(sys.argv[0]) or "unknown"
    except Exception:  # a label is never worth an exception
        return "unknown"


class BackoffWriteRefused(RuntimeError):
    """The stable sidecar lock could not be acquired; no latch state was read or written."""


class _StateLock:
    """Bounded exclusive lock on `<latch>.lock`, stable across atomic latch replacement."""

    def __init__(self, path: str) -> None:
        self._path = f"{path}.lock"
        self._fd: Optional[int] = None

    def __enter__(self) -> bool:
        os.makedirs(os.path.dirname(self._path) or ".", exist_ok=True)
        try:
            self._fd = os.open(self._path, os.O_CREAT | os.O_RDWR, _STATE_MODE)
        except OSError as exc:
            log.error(f"venue_backoff: cannot open {self._path} ({exc}) — write refused")
            return False
        deadline = time.monotonic() + _LOCK_TIMEOUT_S
        while True:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return True
            except (BlockingIOError, InterruptedError):
                if time.monotonic() >= deadline:
                    log.error(f"venue_backoff: {self._path} held >{_LOCK_TIMEOUT_S}s — write refused")
                    os.close(self._fd)
                    self._fd = None
                    return False
                time.sleep(_LOCK_POLL_S)

    def __exit__(self, *exc: Any) -> None:
        if self._fd is not None:
            fcntl.flock(self._fd, fcntl.LOCK_UN)
            os.close(self._fd)
            self._fd = None


def arm(kind: str, reason: str, *, path: Optional[str] = None,
        now: Optional[float] = None, source: Optional[str] = None,
        hold_s: Optional[float] = None) -> dict:
    """Serialize the latch read-modify-write on a stable sidecar inode."""
    if kind not in _KIND_RANK:
        raise ValueError(f"venue_backoff.arm: unknown kind {kind!r}")
    p = path or LATCH_PATH
    with _StateLock(p) as locked:
        if not locked:
            raise BackoffWriteRefused(f"venue_backoff: lock unavailable — write refused ({p})")
        return _arm_locked(kind, reason, path=p, now=now, source=source, hold_s=hold_s)


def _arm_locked(kind: str, reason: str, *, path: str,
                now: Optional[float], source: Optional[str],
                hold_s: Optional[float] = None) -> dict:
    """Arm (or EXTEND) the latch. Returns the latch now in force.

    Three rules, all of which exist because several unrelated processes write this file:

    1. **A lower-severity observation never downgrades a higher-severity latch.** A stray 5xx seen
       during a CF ban must not replace a ban hold with a 10-minute degraded hold — that
       would resume into the ban and extend it.
    2. **`until` never moves backwards.** Racing writers can only agree on a longer hold.
    3. **Same-severity re-arming EXTENDS exponentially**, capped at `MAX_S`. A venue still erroring
       when the hold lapses is a venue that needed a longer hold.

    `hold_s` replaces the base hold AND skips rule 3: an edge-stated wait held for the budget
    ban's own hold (`venue_budget.install`, first or repeat trip) never escalates; rule 2 stands.
    """
    global _memo
    p = path
    ts = time.time() if now is None else float(now)
    # Under the lock, never trust the parse memo: a same-size replace inside one mtime tick
    # keeps its key and would hide another process's arm.
    _memo = (None, None)
    raw = _read_raw(p)
    scoped = source is not None or (raw or {}).get("schema") == _SCHEMA_VERSION
    if scoped:
        if isinstance(raw, dict) and raw.get("schema") == _SCHEMA_VERSION:
            doc = {"schema": _SCHEMA_VERSION, "global": raw.get("global"),
                   "routes": dict(raw.get("routes") or {})}
        else:
            # A live legacy record remains global because its route is unknowable.
            doc = {"schema": _SCHEMA_VERSION,
                   "global": raw if raw is not None and raw.get("until", 0.0) > ts else None,
                   "routes": {}}
        route_source = source if kind == BAN else None
        cur = _active(doc["routes"].get(route_source), ts) if route_source else _active(
            doc.get("global"), ts)
    else:
        doc = None
        route_source = None
        cur = read_latch(p, now=ts)

    if cur is not None and _KIND_RANK[cur["kind"]] > _KIND_RANK[kind]:
        return cur                                          # rule 1

    base = BAN_S if kind == BAN else DEGRADED_S
    since, extends, duration = ts, 0, base
    if hold_s is not None:
        duration = min(max(0.0, float(hold_s)), MAX_S)
        if cur is not None and cur["kind"] == kind and cur["until"] >= ts + duration:
            return cur          # a longer same-kind latch keeps its escalation history untouched
    elif cur is not None and cur["kind"] == kind:              # rule 3
        try:
            prev = float(cur.get("duration_s", base))
        except (TypeError, ValueError):
            prev = base
        duration = min(max(prev, base) * 2.0, MAX_S)
        extends = int(cur.get("extends", 0) or 0) + 1
        try:
            since = float(cur.get("since", ts))
        except (TypeError, ValueError):
            since = ts

    until = ts + duration
    if cur is not None:
        until = max(until, cur["until"])                     # rule 2
    latch = {
        "kind": kind,
        "until": until,
        "since": since,
        "duration_s": duration,
        "extends": extends,
        "reason": " ".join(str(reason).split())[:300],
        "written_by": _writer_name(),
        "written_at": ts,
    }
    if source is not None:
        latch["source"] = source if kind == BAN else "global"
        latch["observed_source"] = source
    if doc is None:
        out = latch
    elif route_source:
        doc["routes"][route_source] = latch
        out = doc
    else:
        doc["global"] = latch
        out = doc
    durable.write_json_durable(p, out)
    _memo = (None, None)            # our own write invalidates the parse memo
    log.warning(f"venue_backoff: ARMED {kind} until +{ (until - ts) / 60:.1f} min "
                f"(extends={extends}) — {latch['reason']}")
    return latch


def clear(path: Optional[str] = None) -> None:
    """Remove the latch. For the operator and for tests — the normal release is EXPIRY."""
    global _memo
    _memo = (None, None)
    try:
        os.unlink(path or LATCH_PATH)
    except FileNotFoundError:
        pass


# ── classification ───────────────────────────────────────────────────────────────────────────

def _error_text(exc: BaseException) -> str:
    parts = [type(exc).__name__, str(exc)]
    body = getattr(exc, "body", None)
    if body is not None:
        parts.append(str(body))
    return " ".join(parts)[:4000]


def classify(exc: BaseException) -> Optional[str]:
    """`BAN`, `DEGRADED`, or None (not a venue-health signal).

    ⚠️ A CF-1015 does NOT reliably arrive as `RateLimitError`. Cloudflare serves its own page in
    front of the origin, and the recorded 1015s on this box came back with the marker in the BODY
    of a 403/429/503 — so the TEXT is authoritative here and the exception class is only a
    secondary signal. Missing a 1015 is the expensive direction: every request we then issue
    extends the ban.
    """
    # ⛔ OUR OWN REQUEST BUDGET'S REFUSAL, same class of trap as the `VenueBackoff` case below and
    # found by the same reasoning. `VenueBanned` carries
    # the venue's original 429/1015 text in its message BY CONSTRUCTION, so a producer that catches
    # one broadly and hands it here would arm this latch off a request that never left the box —
    # and the budget's own ban would then be extended by the latch's holds. Imported locally so
    # that this module — which every producer imports — stays free of a load-order dependency on
    # the budget.
    from bot.core.venue_budget import VenueRefused
    if isinstance(exc, VenueRefused):
        return None
    if isinstance(exc, VenueBackoff):
        # ⛔ OUR OWN NON-REQUEST, not the venue's answer. Found by mutation testing the producer's
        # re-raise: a `VenueBackoff` swallowed by a broad `except Exception` and handed back here
        # carries the original 1015 text inside its own message, so it would re-arm the latch off
        # traffic that never left the box — a hold that extends itself forever, which is exactly
        # the stuck-latch state `venue_backoff_status` has to page for.
        return None
    text = normalize_error_text(_error_text(exc))
    status = getattr(exc, "status_code", None)
    if cf_error_code(text) == "1015" or (_RATE_TEXT_RE.search(text) and _CLOUDFLARE_RE.search(text)):
        return BAN
    if (RateLimitError and isinstance(exc, RateLimitError)) or status == 429:
        # A 429 is a ban only with a Cloudflare page behind it. A bare application 429 is
        # `venue_budget.is_app_limit`'s one-second box pause — None here, never the route ban latch
        # (and not DEGRADED, whose threshold would arm a 10-min latch off a pacing signal).
        return BAN if _CF_ACCESS_DENIED_RE.search(text) else None
    if InternalServerError and isinstance(exc, InternalServerError):
        return DEGRADED
    if isinstance(status, int) and 500 <= status < 600:
        return DEGRADED
    if APIStatusError and isinstance(exc, APIStatusError):
        return None
    return None


class ErrorWatcher:
    """Per-process 5xx accounting → the shared latch.

    The 5xx WINDOW is deliberately in-process, not in the file. A cross-process counter would need
    a read-modify-write on every single error (contended, and each write is an fsync pair), and the
    threshold is about "am *I* seeing a broken route repeatedly", which one process can answer on
    its own. The RESULT — the latch — is shared; the evidence is not.

    A 1015/429 arms immediately with no threshold: one is already proof, and waiting for five more
    means five more requests into a limiter that extends its ban for each of them.
    """

    def __init__(self, *, path: Optional[str] = None,
                 threshold: int = DEGRADED_THRESHOLD,
                 window_s: float = DEGRADED_WINDOW_S) -> None:
        # Kept as None, NOT resolved to LATCH_PATH here: a module-level watcher is constructed at
        # IMPORT time, and binding the path then would freeze it before a test (or an operator
        # override) could redirect the module default. Resolution happens at use.
        self.path = path
        self.threshold = int(threshold)
        self.window_s = float(window_s)
        self._hits: list[float] = []

    def record(self, exc: BaseException, *, now: Optional[float] = None,
               source: Optional[str] = None,
               ban_hold_s: Optional[float] = None) -> Optional[dict]:
        """Note one venue error. Returns the latch it armed, or None if it armed nothing.

        Returning the latch (rather than raising) is what lets a caller decide: a producer mid-pass
        wants to abandon, while a one-shot operator tool may only want to record the observation.
        """
        ts = time.time() if now is None else float(now)
        kind = classify(exc)
        if kind is None:
            return None
        if kind == BAN:
            return arm(BAN, _error_text(exc), path=self.path, now=ts, source=source,
                       hold_s=ban_hold_s)

        # DEGRADED. If a degraded hold is ALREADY in force, every further 5xx extends it — the
        # venue is telling us the hold was too short. Otherwise count within the window.
        cur = read_global_latch(self.path, now=ts)
        if cur is not None and cur["kind"] == DEGRADED:
            self._hits = [ts]
            return arm(DEGRADED, _error_text(exc), path=self.path, now=ts, source=source)
        if cur is not None:                      # a BAN outranks; do not touch it
            return None
        self._hits = [h for h in self._hits if ts - h < self.window_s]
        self._hits.append(ts)
        if len(self._hits) < self.threshold:
            return None
        self._hits = []
        return arm(DEGRADED, _error_text(exc), path=self.path, now=ts, source=source)


# ── status (opswatch) ────────────────────────────────────────────────────────────────────────

def venue_backoff_status(*, path: Optional[str] = None, now: Optional[float] = None
                         ) -> tuple[dict, list[str], list[str]]:
    """`(row, problems, notes)` — the `opswatch` rail contract (cf. `screen_pass_status`).

    An ACTIVE latch is a NOTE, not a problem: it is the fleet working as designed, and paging on
    it would train the operator to ignore the rail. What IS a problem is a latch that has been in
    force longer than `MAX_S` past its own arming — that means something is re-arming it forever,
    i.e. either a genuinely dead venue or a stuck writer, and the flow map is going stale behind it.
    """
    ts = time.time() if now is None else float(now)
    p = path or LATCH_PATH
    raw = _read_raw(p)
    problems: list[str] = []
    notes: list[str] = []
    legacy = raw is not None and raw.get("schema") != _SCHEMA_VERSION
    global_latch = _active(raw if legacy else (raw or {}).get("global"), ts)
    route_latches = [] if legacy else [
        (source, latch) for source, record in sorted(((raw or {}).get("routes") or {}).items())
        if (latch := _active(record, ts)) is not None]

    def summary(latch: Optional[dict], *, source: str) -> dict:
        return {
            "source": source,
            "kind": None if latch is None else latch["kind"],
            "remaining_s": None if latch is None else max(0.0, latch["until"] - ts),
            "extends": None if latch is None else latch.get("extends"),
            "reason": None if latch is None else str(latch.get("reason", ""))[:120],
            "legacy": legacy and source == "global",
        }

    global_row = summary(global_latch, source="global")
    row = {"path": p, "global": global_row,
           "routes": [summary(latch, source=source) for source, latch in route_latches],
           # Compatibility for callers that only displayed the old single latch.
           "kind": global_row["kind"]}
    for label, latch in ([('global', global_latch)] + route_latches):
        if latch is None:
            continue
        notes.append(f"venue backoff [{label}]: " + describe(latch, now=ts).split(": ", 1)[1])
        try:
            held_for = ts - float(latch.get("since", ts))
        except (TypeError, ValueError):
            held_for = 0.0
        if held_for > MAX_S:
            problems.append(
                f"venue backoff [{label}]: the {latch['kind']} latch has been continuously in "
                f"force for {held_for / 3600:.1f}h — producers have been holding that whole "
                f"time, so the flow map is going stale and poly_event_risk gate 7 will start "
                f"refusing launches. Check the venue and the latch writer.")
    return row, problems, notes

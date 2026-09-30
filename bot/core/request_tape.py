"""
bot/core/request_tape.py
────────────────────────
ONE ROW PER HTTP SEND to the Poly US gateway — the diagnostic tape we reconstruct the request
shape around a Cloudflare 1015 ban from.

Two seams write it, because neither sees the whole request:

  • `bot/core/venue_budget.py:install._budgeted` — the ONE metering funnel. It knows the PRODUCER
    (unit, pid, prio, bucket key, endpoint class, nonce), how long the pacer made us wait, and
    our own ban/app-limit classification of a FAILURE.
  • `bot/poly_us/client.py:TapedTransport` — the httpx transport. It knows the real send and
    response instants, the HTTP status, the Cloudflare RESPONSE HEADERS **on success** (which
    never reach `_budgeted` — the SDK hands it parsed JSON), and, through httpcore's `trace`
    extension, whether this request OPENED a TCP connection and ran a TLS handshake.

⛔ THE TRACE IS THE EVIDENCE, `conn_event` IS A HINT. `tcp_connect`/`tls_start` are emitted by
httpcore at the moment it connects (`httpcore/_async/connection.py`), so they answer "did this
request create a connection?" as an OBSERVATION. `conn_id`/`conn_event` are a stream-identity
heuristic kept for nearby-row correlation only: `id()` is recycled after GC, and the transport's
bounded seen-set is cleared wholesale, so both directions of error exist. When they disagree,
the trace wins.

They are correlated by `_CTX`, a `ContextVar` set in `_budgeted` and read in the transport: both
run in the same asyncio task. A send that reaches the transport with NO context is written anyway,
with the producer columns blank — an unmetered gateway path is the finding, not a row to drop.

⛔ PURE OBSERVABILITY. Nothing here feeds a gate, a sizer, pacing, retry or the ban ladder, and it
makes no network call of its own. A failure to write is logged once and swallowed: the tape must
never be able to fail a request.

Cost per send: two `perf_counter` reads (plus up to four from the trace callback), one dict build,
one buffered `csv.writer.writerow` into a line-buffered append (~300 B, one write syscall into the
page cache, no fsync, no lock), and one `fstat` + one `stat` per `_RESTAT_ROWS` rows. The only locks
taken are one `flock` at OPEN, to claim the header row, and one at a cap crossing, to rotate.
"""
from __future__ import annotations

import csv
import fcntl
import os
import re
import time
from contextvars import ContextVar, Token
from typing import Any, Mapping, Optional, TextIO

from bot.core.logger import get_logger
from bot.core.spread_tape import rotate_oversized

log = get_logger(__name__)

#: Resolved at CALL time (`write_row()`), never bound as a default argument: `tests/conftest.py`
#: redirects this module constant and a bound default escapes the sandbox.
DEFAULT_PATH = "logs/venue_request_tape.csv"

#: ⛔ THE TAPE STOPS BEFORE THE DISK DOES. The fleet
#: writes ~50 MB/day sustained. A full filesystem does not merely lose telemetry: the next
#: `bot/core/durable` atomic write of `logs/maker_state_poly.json` — the DURABLE LOSS-CAP RATCHET —
#: fails on ENOSPC, and unlike this writer's, that failure is not safe. The box ran out of disk on
#: 2026-09-18. So the live file ROTATES at this size (`_rotate`, I-REQUEST-TAPE-CAP) into
#: `logs/rotated/`, and once `MAX_ROTATED_KEPT` archives exist it gives up LOUDLY rather than grow.
MAX_BYTES = 128 * 1024 * 1024

#: Retention NEVER deletes. At this many archives in `logs/rotated/` (plain or `.gz`, hand-moved
#: ones included) the writer stops rotating and disables itself at the cap, as before rotation
#: existed; a disabled writer retries the rotation every `_RESTAT_ROWS` calls, so moving archives
#: off the box resumes the tape without a restart. Bounds the family at ~(1 + this) × MAX_BYTES.
MAX_ROTATED_KEPT = 16

#: The header claim polls a non-blocking `flock` this long, then gives up: a lock holder stuck
#: (SIGSTOP, a hung FS) must never hang the send path's `finally`. Holders keep it microseconds.
_LOCK_WAIT_S = 0.05

#: Checking the size on every append is a syscall per order request. The rows are a known width,
#: so count bytes in-process between restats.
_BYTES_PER_ROW_EST = 320

#: ⛔ THE CAP IS HOST-GLOBAL, SO IT CANNOT BE COUNTED IN-PROCESS ALONE
#: 2026-09-18, BLOCKING 1]. Every producer on the box appends to the SAME tape; a purely private
#: byte counter gives each of N processes its own `MAX_BYTES` budget and the real file reaches
#: N × the cap — the exact ENOSPC the cap exists to prevent. So re-read the true size off the
#: handle we already hold, every `_RESTAT_ROWS` rows. The whole public fleet is paced near
#: 1 send/s per producer, so this is one `fstat` per producer per ~minute; the in-process estimate
#: only has to bound the overshoot BETWEEN restats (≤ N × 64 × 320 B ≈ 100 KB for five producers).
_RESTAT_ROWS = 64

HEADER: tuple[str, ...] = (
    "wall_ts",          # unix seconds, ms resolution, of the SEND
    "mono_us",          # perf_counter at the send, microseconds — orders sends within a process
    "pid",
    "client_instance_id",   # per `TapedTransport` — i.e. per httpx client AND ITS POOL. Without
                            # it, "one long-lived pool whose connections expire" and "code that
                            # rebuilds a client per pass" are indistinguishable, and every idle /
                            # inter-request gap must be computed PER CLIENT to mean anything.
    "unit",             # producer label (PMB_UNIT / argv0), blank = unmetered path
    "prio",
    "endpoint",         # "METHOD /path" as the funnel saw it
    "endpoint_class",   # venue_budget.ENDPOINT_CLASSES
    "slug",             # when derivable from the path
    "nonce",            # "1" = deliberate CDN miss (`_=`)
    "bucket_key",       # venue_budget state file for this source IP
    "pacer_wait_s",     # seconds spent inside `acquire`
    "send_ts",          # unix seconds at the transport, immediately before the send
    "resp_ts",          # unix seconds when the response headers came back
    "status",
    "retry_after",
    "cf_ray",
    "cf_cache_status",
    "age",
    "content_type",
    "http_version",
    "conn_id",          # id() of httpx's network stream — the connection this send used
    "conn_event",       # A HINT ONLY: "new" = first send seen on this stream id, "reuse" = a
                        # later one. Two known ambiguities: id() is recycled after GC (a dead
                        # connection reads as "reuse"), and the wholesale `_SEEN_CAP` clear makes
                        # live reused connections read "new". `tcp_connect` is the EVIDENCE.
    # ── the httpcore trace, the authoritative connection-establishment signal ────────────────
    "tcp_connect",      # "1" = this request OPENED a TCP connection (httpcore `connect_tcp`)
    "tcp_connect_ms",   # started → complete, ms (blank when no connection was opened)
    "tls_start",        # "1" = a TLS handshake ran for this request (httpcore `start_tls`)
    "tls_ms",           # started → complete, ms
    "pool_total",       # httpcore pool: connections held (blank when the pool is unreadable)
    "pool_idle",
    "transport_error",  # exception type when the send itself raised
    "classification",   # our read: ok | cf_ban | app_limit | error | unmetered
)


class RequestCtx:
    """The producer facts `_budgeted` knows before the send, plus the rows the transport built
    under it. One per `_request` call; the SDK issues exactly one send per call
    (`polymarket_us/async_client.py:_request`), but a list costs nothing and keeps a redirect or
    an internal retry honest."""

    __slots__ = ("unit", "pid", "prio", "endpoint", "endpoint_class", "slug", "nonce",
                 "bucket_key", "pacer_wait_s", "rows")

    def __init__(self, *, unit: str, pid: int, prio: int, endpoint: str, endpoint_class: str,
                 slug: str, nonce: bool, bucket_key: str, pacer_wait_s: float) -> None:
        self.unit = unit
        self.pid = pid
        self.prio = prio
        self.endpoint = endpoint
        self.endpoint_class = endpoint_class
        self.slug = slug
        self.nonce = nonce
        self.bucket_key = bucket_key
        self.pacer_wait_s = pacer_wait_s
        self.rows: list[dict[str, Any]] = []


_CTX: ContextVar[Optional[RequestCtx]] = ContextVar("pmb_request_ctx", default=None)


def set_ctx(ctx: RequestCtx) -> Token:
    return _CTX.set(ctx)


def reset_ctx(token: Token) -> None:
    _CTX.reset(token)


def slug_of(path: str) -> str:
    """The market slug in a gateway path (`/v1/markets/<slug>/book`, `/v1/markets/<slug>`), or
    blank. Never guesses: only the segment that follows `markets`."""
    parts = [p for p in str(path or "").split("?")[0].split("/") if p]
    for i, part in enumerate(parts):
        if part == "markets" and i + 1 < len(parts):
            nxt = parts[i + 1]
            return "" if nxt in ("book", "search") else nxt
    return ""


def record_send(*, url: str, send_wall: float, send_mono: float, resp_wall: float,
                status: Optional[int], headers: Optional[Mapping[str, str]],
                http_version: str, conn_id: str, conn_event: str = "",
                client_instance_id: str = "", tcp_connect: str = "", tcp_connect_ms: str = "",
                tls_start: str = "", tls_ms: str = "",
                pool_total: str = "", pool_idle: str = "", error: str = "") -> None:
    """The transport seam. Attaches the row to the live `RequestCtx` so `_budgeted` can stamp its
    classification on it; with no context, writes it straight out as `unmetered`."""
    hdr = headers or {}
    row: dict[str, Any] = {
        "wall_ts": f"{send_wall:.3f}",
        "mono_us": f"{send_mono * 1e6:.0f}",
        "send_ts": f"{send_wall:.3f}",
        "resp_ts": f"{resp_wall:.3f}",
        "status": "" if status is None else int(status),
        "retry_after": hdr.get("retry-after", ""),
        "cf_ray": hdr.get("cf-ray", ""),
        "cf_cache_status": hdr.get("cf-cache-status", ""),
        "age": hdr.get("age", ""),
        "content_type": hdr.get("content-type", ""),
        "http_version": http_version,
        "conn_id": conn_id,
        "conn_event": conn_event,
        "client_instance_id": client_instance_id,
        "tcp_connect": tcp_connect,
        "tcp_connect_ms": tcp_connect_ms,
        "tls_start": tls_start,
        "tls_ms": tls_ms,
        "pool_total": pool_total,
        "pool_idle": pool_idle,
        "transport_error": error,
    }
    ctx = _CTX.get()
    if ctx is None:
        row["slug"] = slug_of(url)
        row["pid"] = os.getpid()
        row["classification"] = "unmetered"
        write_row(row)
        return
    ctx.rows.append(row)


def flush_ctx(ctx: RequestCtx, classification: str) -> None:
    """The funnel seam, called once per `_request` in a `finally`. Writes every row the transport
    built — and, when the call never reached the transport (refused, or raised before the send),
    one producer-only row, so a ban we classified still leaves a trace."""
    rows = ctx.rows or [{}]
    for row in rows:
        row.setdefault("wall_ts", f"{time.time():.3f}")
        row.setdefault("mono_us", f"{time.perf_counter() * 1e6:.0f}")
        row["pid"] = ctx.pid
        row["unit"] = ctx.unit
        row["prio"] = ctx.prio
        row["endpoint"] = redact_endpoint(ctx.endpoint)
        row["endpoint_class"] = ctx.endpoint_class
        row["slug"] = ctx.slug
        row["nonce"] = "1" if ctx.nonce else "0"
        row["bucket_key"] = ctx.bucket_key
        row["pacer_wait_s"] = f"{ctx.pacer_wait_s:.6f}"
        row["classification"] = classification
        write_row(row)


#: Path segments that are an IDENTITY, not a route. `/v1/order/<order_id>`, `.../cancel` and
#: `.../modify` would otherwise write a LIVE ORDER ID into this tape on every cancel and modify
#: — not a credential, but an identifier we have no reason to
#: persist here, and it shreds the `endpoint` cardinality this tape exists to group by. A slug is
#: not an id: it is the unit of analysis and keeps its own column.
_ID_SEG = re.compile(r"(?<=/)(0x[0-9a-fA-F]{6,}|[0-9a-fA-F]{16,}|[0-9a-fA-F]{8}-[0-9a-fA-F-]{20,}|\d{6,})(?=/|$)")


def redact_endpoint(endpoint: str) -> str:
    """`GET /v1/order/abc123…` -> `GET /v1/order/{id}`. Route shape kept, identity dropped."""
    return _ID_SEG.sub("{id}", endpoint)


_file: Optional[TextIO] = None
_writer: Optional[Any] = None
_open_path: str = ""
_warned = False
_disabled = False
_bytes = 0
_since_restat = 0


def write_row(row: Mapping[str, Any], *, path: Optional[str] = None) -> None:
    """Append one row. Line-buffered, so a crash keeps every completed row; no fsync, no lock —
    one write syscall into the page cache (O_APPEND, so concurrent producers never interleave
    inside a row), which is why this is safe on the maker's event loop.

    ⛔ A FAILURE OR A REFUSED ROTATION DISABLES THIS PROCESS'S TAPE — until the path changes.
    Retrying after ENOSPC on every row would raise and swallow one OSError per order request; so a
    disabled writer only re-stats the path every `_RESTAT_ROWS` calls and re-enables when the live
    file is gone or under the cap (another process rotated it, or the operator moved it).
    """
    global _warned, _disabled, _bytes, _since_restat
    target = path or DEFAULT_PATH          # module constant resolved HERE, at call time
    if _disabled:
        _since_restat += 1
        if _since_restat < _RESTAT_ROWS:
            return
        _since_restat = 0
        try:
            at_cap = os.stat(target).st_size >= MAX_BYTES
        except FileNotFoundError:
            at_cap = False
        except OSError:
            return
        if at_cap and not _retention_room(target):
            return
        _disabled = False               # at the cap with room: the append below rotates
    try:
        writer = _open(target)
        if writer is None:
            return                      # empty file whose header another process holds
        writer.writerow([row.get(col, "") for col in HEADER])
        _bytes += _BYTES_PER_ROW_EST
        _since_restat += 1
        if _since_restat >= _RESTAT_ROWS:
            _since_restat = 0
            # What EVERY producer has written, not just this one. `max` because an
            # unreadable handle reads as 0, and letting that RESET the counter would
            # defeat the cap until it re-accumulated — the estimate carries instead.
            _bytes = max(_true_size(), _bytes)
            if not _still_at_path(target):
                close()                     # rotated/moved under us: reopen on the next row
                return
        if _bytes >= MAX_BYTES and not _rotate(target):
            _disabled = True
            close()
            log.warning(f"request_tape: {target} hit the {MAX_BYTES // (1024 * 1024)} MB cap and "
                        f"was not rotated — telemetry OFF for this process until the tape moves")
    except OSError as exc:
        _disabled = True
        close()
        if not _warned:
            _warned = True
            log.warning(f"request_tape: append failed, telemetry off for this process: {exc}")


def _still_at_path(target: str) -> bool:
    """Does `target` still name the inode we hold? False when another process rotated it or the
    operator moved it; our rows since then went to that (preserved) inode, never lost."""
    if _file is None:
        return False
    try:
        a, b = os.stat(target), os.fstat(_file.fileno())
    except OSError:
        return False
    return (a.st_dev, a.st_ino) == (b.st_dev, b.st_ino)


def _rotate(target: str) -> bool:
    """At the cap: rename the live file into `rotated/` exactly once across every producer.
    True = keep writing (rotated here, rotated by someone else, or not really at the cap yet);
    False = refused (archive count at `MAX_ROTATED_KEPT` or unreadable, no flock) — the caller
    disables. A lock held elsewhere is NOT a refusal: keep appending, retry on the next row.

    ⛔ SERIALIZED BY `flock` ON THE INODE EVERY CONTENDER HOLDS. Each new-code producer at the cap
    locks the file it is appending to, then re-checks under the lock that `target` still names that
    inode: the first renames it, the rest see a different (or no) inode and just reopen. The rename
    is atomic, so there is no instant at which a row is in neither file. The new live file is created
    lazily by the next `_open`, which claims the header under its own flock. Archive name:
    `<stem>.upto-<UTC stamp>.csv` (`spread_tape.rotate_oversized`, parsed by
    `tape_paths.archives_in_window`)."""
    global _bytes
    if _file is None:
        return True
    fd = _file.fileno()
    locked = _try_lock(fd, 0.0)
    if locked is None:
        return False                        # never rename unlocked
    if not locked:
        return True                         # a holder elsewhere; never block the send path
    try:
        if not _still_at_path(target):
            close()
            return True
        size = os.fstat(fd).st_size
        if size < MAX_BYTES:
            _bytes = size                   # the estimate ran ahead of the real file
            return True
        if not _retention_room(target):
            return False
        dest = rotate_oversized(target, max_bytes=MAX_BYTES - 1)
    finally:
        if _file is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
    close()
    log.info(f"request_tape: rotated {target} ({size} B) -> {dest}")
    return True


def _retention_room(target: str) -> bool:
    """Fewer than `MAX_ROTATED_KEPT` archives of this tape in `rotated/`. Unreadable = no room:
    retention must fail CLOSED, back to disable-at-cap."""
    directory = os.path.join(os.path.dirname(target) or ".", "rotated")
    stem, ext = os.path.splitext(os.path.basename(target))
    try:
        names = os.listdir(directory)
    except FileNotFoundError:
        names = []
    except OSError:
        return False
    kept = sum(1 for n in names
               if n.startswith(f"{stem}.") and (n.endswith(ext) or n.endswith(f"{ext}.gz")))
    return kept < MAX_ROTATED_KEPT


def _try_lock(fd: int, wait_s: float) -> Optional[bool]:
    """Non-blocking `flock`, polled up to `wait_s`. True = held, False = busy elsewhere,
    None = the filesystem has no flock."""
    deadline = time.monotonic() + wait_s
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.001)
        except OSError:
            return None


def _true_size() -> int:
    """The tape's REAL size, off the handle we already hold (no path lookup, no TOCTOU on a
    replaced file). An unreadable handle reads as 0 — the in-process estimate then carries the
    cap until the next restat, which is the safe direction for a diagnostic."""
    if _file is None:
        return 0
    try:
        return os.fstat(_file.fileno()).st_size
    except OSError:
        return 0


def _open(target: str) -> Optional[Any]:
    global _file, _writer, _open_path, _bytes, _since_restat
    if _writer is not None and _open_path == target:
        return _writer
    close()
    parent = os.path.dirname(target)
    if parent:
        os.makedirs(parent, exist_ok=True)
    # A systemd unit inherits no LANG, so name the codec rather than lean on PEP 538 coercion: a
    # latin-1 response-header byte > 127 would otherwise raise UnicodeEncodeError — a ValueError,
    # which `write_row` does NOT catch — from inside the funnel's `finally`.
    _file = open(target, "a", newline="", buffering=1, encoding="utf-8", errors="replace")
    _writer = csv.writer(_file)
    _open_path = target
    _since_restat = 0
    # ⛔ THE HEADER IS CLAIMED UNDER A LOCK. Two
    # producers starting together both saw an empty file and both wrote a header row; the second
    # one lands mid-tape, where every reader takes it for data. `flock` on the handle we just
    # opened, held only across "is it empty? then write the header", is the whole fix — the
    # ordinary appends stay lock-free (O_APPEND, one write per row).
    # ⛔ NON-BLOCKING (`_try_lock`). Busy past `_LOCK_WAIT_S` on a NON-EMPTY file: its first line
    # was written by a lock holder (only a holder writes into an empty file), so append. Busy on an
    # EMPTY file: the holder is mid-claim; appending now could put our row above its header, so
    # this row is dropped and the next one retries — never a second header, never a headerless file.
    locked = _try_lock(_file.fileno(), _LOCK_WAIT_S)   # None: no flock (exotic FS), old race
    try:
        if _true_size() == 0:
            if locked is False:
                close()
                return None
            _writer.writerow(HEADER)
            _file.flush()
        _bytes = _true_size()
    finally:
        if locked and _file is not None:
            try:
                fcntl.flock(_file.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
    return _writer


def close() -> None:
    global _file, _writer, _open_path
    if _file is not None:
        try:
            _file.close()
        except OSError:
            pass
    _file, _writer, _open_path = None, None, ""

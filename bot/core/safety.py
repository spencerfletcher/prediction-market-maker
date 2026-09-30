"""
bot/safety.py
─────────────
Stateless safety checks for the trading loop:

  is_paused(lane=None)       — kill-switch file present AND covering this lane? The check is
                               CONTENT-AWARE since 2026-08-31: `pause.json` may carry
                               `{"lanes": ["probe"]}` to halt only the named Poly maker lanes.
                               Every other content — empty (the documented `touch`), malformed,
                               or an empty list — is a GLOBAL pause, and a caller that passes no
                               `lane` (Kalshi maker) always halts on any file.

Pure functions — no shared state.
"""
from __future__ import annotations

import json
import logging
import os
import time

from bot.core import config
from bot.core.logger import get_logger

log = get_logger(__name__)


#: Cap on the kill-switch file's read. It is a hand-written control file of a few dozen bytes;
#: anything larger is already ambiguous and gets the global pause. Unbounded, this read runs once
#: per quote cycle against an operator-writable path on a 1.9 GB box — a stray multi-GB file there
#: would be an OOM path into the live maker.
_PAUSE_READ_MAX_BYTES = 64 * 1024


def _pause_scope(path: str) -> list[str] | None:
    """The lanes an (already-existing) kill-switch file narrows to, or `None` for a GLOBAL pause.

    ⛔ FAIL-CLOSED IS THE WHOLE POINT: **ambiguity must always halt MORE, never less.**
    The file's ONLY narrowing form is a well-formed `{"lanes": ["<name>", ...]}` with a
    NON-EMPTY list of strings; that, and only that, returns a scope. Every other reading is
    `None` = GLOBAL — an empty file (the operator's documented `touch pause.json`), an
    unreadable or non-UTF-8 file, an oversized file, unparseable JSON, a non-object document,
    a missing `lanes` key, a `lanes` that is not a list, an EMPTY list, or a list holding a
    non-string. An operator who reaches for the kill switch and gets a partial halt because
    their JSON had a typo is the failure this ordering refuses to allow.

    ⚠️ The read's `except` covers `ValueError` as well as `OSError`: `f.read()` on non-UTF-8
    bytes raises `UnicodeDecodeError`, a ValueError subclass, and letting it escape would turn
    the kill-switch check — the first statement of the quote cycle — into an anonymous crash
    into teardown with no `halt_reason`. A corrupt pause file must pause, not explode.

    Read fresh on every call — this is polled once per quote cycle (seconds), and a stat/size
    cache would trade correctness for an unmeasurable saving on a file that is normally absent.
    """
    try:
        with open(path, encoding="utf-8") as f:
            raw = f.read(_PAUSE_READ_MAX_BYTES + 1).strip()
    except (OSError, ValueError):
        return None
    if not raw or len(raw) > _PAUSE_READ_MAX_BYTES:
        return None
    try:
        doc = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(doc, dict):
        return None
    lanes = doc.get("lanes")
    if not isinstance(lanes, list) or not lanes:
        return None
    if not all(isinstance(name, str) for name in lanes):
        return None
    return list(lanes)


def pause_file_scope(path: str) -> list[str] | None:
    """Public alias of `_pause_scope` for callers that gate on the file WITHOUT being the loop
    that halts on it (`scripts/poly_prelaunch.py`'s kill-switch gate). Same fail-closed rules;
    `None` means "global / ambiguous — treat as covering everyone"."""
    return _pause_scope(path)


#: How often the scoped-MISS line is allowed to be a WARNING for one unchanged (file, scope, lane).
_SCOPED_MISS_WARN_EVERY_S = 600.0
#: (path, mtime, scope, lane) → epoch of the last WARNING-level emission.
_scoped_miss_last_warn: dict[tuple, float] = {}


def _scoped_miss_level(path: str, scope: list[str], lane: str) -> int:
    """WARNING on the first sighting of a (file, scope, lane) and every 10 min after; INFO between.

    ⛔ NOT COSMETIC — this is a Discord rate-limit guard [review r3, CONCERN A].
    `_DiscordWebhookHandler` posts every WARNING-and-above with only a 30 s dedup window
    [bot/core/logger.py:_DiscordWebhookHandler._DEDUP_WINDOW], and the scoped-miss line is emitted
    once per quote cycle in this feature's INTENDED STEADY STATE (a scoped pause up while the other
    lane runs all evening). At `--requote-s 10` that is ~960 posts an evening onto the same webhook
    that carries strand alerts: alert fatigue plus a real 429 risk on the channel we need working
    during an incident. The log TAIL stays loud — every check still emits a line — but only the
    throttled subset reaches WARNING and therefore Discord.

    The key includes the file's mtime AND the parsed scope, so an operator EDITING the pause file
    (fixing the lane name, adding a lane) re-fires immediately rather than waiting out the window —
    the edit is exactly the moment they are watching for a response.
    """
    try:
        mtime = os.stat(path).st_mtime
    except OSError:
        mtime = -1.0
    key = (path, mtime, tuple(scope), lane)
    now = time.time()
    last = _scoped_miss_last_warn.get(key)
    if last is not None and now - last < _SCOPED_MISS_WARN_EVERY_S:
        return logging.INFO
    if len(_scoped_miss_last_warn) > 100:
        # Unbounded growth is impossible in practice (one key per edit), but this dict outlives
        # every run in a long-lived process; same clamp shape as the Discord handler's own.
        _scoped_miss_last_warn.clear()
    _scoped_miss_last_warn[key] = now
    return logging.WARNING


def is_paused(lane: str | None = None) -> bool:
    """True (and log a warning) if the kill-switch file exists and covers `lane`.

    Operator creates `pause.json` (or whatever KILL_SWITCH_FILE points to) to
    halt new trade execution without restarting. Remove the file to resume.

    `lane` is the Poly maker's `--lane` (main / probe / wsprobe). Passing it opts into the
    lane-scoped form `{"lanes": ["probe"]}`, which halts ONLY the listed lanes so one lane's
    teardown cannot tear down a concurrent run in another lane. See `_pause_scope` for the
    fail-closed rules.

    `lane=None` — the DEFAULT, and what every non-Poly-maker caller passes (arb bot, Kalshi
    maker, probe scripts) — means "I am not in the lane namespace": ANY pause file, scoped or
    not, halts me. Those callers have no lane to match against, so the only fail-closed reading
    of a scoped file is that it applies to them too.
    """
    path = config.KILL_SWITCH_FILE
    if not path or not os.path.exists(path):
        return False
    if lane is not None:
        scope = _pause_scope(path)
        if scope is not None and lane not in scope:
            # ⛔ LOUD ON THE NOT-PAUSED BRANCH TOO. Returning
            # False silently here is the fail-open an operator cannot see: they wrote
            # `{"lanes": ["Probe"]}`, the case does not match, and a live maker keeps quoting
            # through what they believe is a halt — with no line in the tail to say so.
            # EVERY CHECK gets a line (the operator is watching a scrolling tail, and one line at
            # the top of a spell that lasts hours is a line they will not be looking at) — but only
            # a THROTTLED subset is WARNING. See `_scoped_miss_level`. [review r3, CONCERN A]
            log.log(
                _scoped_miss_level(path, scope, lane),
                f"⏸️  Pause file present but scoped to {scope!r}; lane {lane!r} CONTINUES "
                f"quoting ('{path}'). If you meant to halt this lane, add it to \"lanes\" or "
                f"empty the file (an empty file halts EVERY lane)."
            )
            return False
    scope_note = "" if lane is None else f" (lane={lane})"
    log.warning(
        f"⏸️  Kill switch active — '{path}' exists{scope_note}. Remove it to resume trading."
    )
    return True


# ── abandon.json — the ONE explicit escape hatch out of feed quarantine ───────────────────────
# the private design notes

def abandon_path() -> str:
    """`abandon.json`, beside whatever `KILL_SWITCH_FILE` points at."""
    directory = os.path.dirname(config.KILL_SWITCH_FILE) or "."
    return os.path.join(directory, "abandon.json")


def abandon_requested(run_id: str, lane: str | None, *, path: str | None = None) -> bool:
    """True only when the file names EXACTLY this run AND this lane.

    ⛔ THE OPPOSITE OF `is_paused`'s AMBIGUITY RULE, AND DELIBERATELY SO. An ambiguous pause
    halts MORE, which is the safe direction; an ambiguous abandon would EXIT more, which is the
    unsafe one — it would recreate the uncertified-exit class quarantine exists to remove, and a
    stale file left on disk would hit a successor run. A bare `touch abandon.json`, a mismatched
    run id and a missing lane are all IGNORED, and the mismatch is logged.
    """
    return names_exactly_this_run(path or abandon_path(), run_id, lane, kind="abandon")


def names_exactly_this_run(p: str, run_id: str, lane: str | None, *, kind: str) -> bool:
    """`{"run_id": ..., "lane": ...}` at `p` naming EXACTLY this run and lane.

    ⛔ THE ONE MATCHER for every control that ENDS a run on an operator's word (`abandon.json`,
    `operator_roll.json` and the supervisor's roll PERMIT). Missing, unreadable, malformed,
    bare-touched, or naming another run/lane are all False and the mismatch is logged: an
    ambiguous end-the-run control would exit MORE, which is the unsafe direction, and a stale
    file left on disk must never reach a successor run.
    """
    try:
        with open(p, "r", encoding="utf-8") as fh:
            body = json.load(fh)
    except FileNotFoundError:
        return False
    except (OSError, ValueError) as exc:
        log.error(f"{kind} file '{p}' is unreadable ({exc!r}) — IGNORED; the run continues. "
                  f"Write {{\"run_id\": ..., \"lane\": ...}} naming this run to act on it.")
        return False
    want_run = str(body.get("run_id") or "") if isinstance(body, dict) else ""
    want_lane = str(body.get("lane") or "") if isinstance(body, dict) else ""
    if want_run == str(run_id) and want_lane == str(lane or ""):
        log.error(f"⛔ {kind} file '{p}' names run {run_id!r} lane {want_lane!r} — it applies "
                  f"to THIS run.")
        return True
    log.warning(f"{kind} file '{p}' names run_id={want_run!r} lane={want_lane!r}; this process "
                f"is run_id={run_id!r} lane={lane!r} — IGNORED, the run continues.")
    return False


# ── operator_roll — an INTENTIONAL early end with an authorized successor ─────────────────
# ⛔ TWO FILES, AND THE CHILD HONOURS ONLY THE SECOND. `operator_roll.json` is the operator's
# REQUEST; the SUPERVISOR owns authorization (successor reach, maintenance, quarantine, health)
# and writes `operator_roll_permit.json` naming the exact run only once every gate passes. A child
# that honoured the raw request would end before anyone proved a successor is lawful.
# ⛔ NOT a second abandon path: the permit ends the run through TODAY'S teardown — quarantine
# T1–T3, cancel-all, reconcile-pending and the venue sweep all still run; a WARM permit
# (`"flatten": false`) skips only the flatten, leaving the residual as the successor's carry.

#: The durable end reason a consumed permit stamps on the teardown certification row.
OPERATOR_ROLL_END_REASON = "operator_roll"
#: The durable end reason the maker stamps when its WS fallback window expires into a halt.
WS_FALLBACK_END_REASON = "ws_fallback_expired"
#: The durable end reasons the maker stamps on its near-cap WS halt: the grace expired, keyed by
#: the episode kind (`PolyMaker._ws_episode_kind`), or the socket-bounce budget ran out. Exact
#: tokens — an unknown kind stamps nothing.
WS_GRACE_END_REASONS = {"socket_close": "ws_socket_close_grace_expired",
                        "partial_freeze": "ws_partial_freeze_grace_expired"}
WS_BOUNCE_END_REASON = "ws_socket_bounce_budget_exhausted"


def operator_roll_request_path() -> str:
    """`operator_roll.json`, beside whatever `KILL_SWITCH_FILE` points at. OPERATOR-WRITTEN."""
    directory = os.path.dirname(config.KILL_SWITCH_FILE) or "."
    return os.path.join(directory, "operator_roll.json")


def operator_roll_permit_path() -> str:
    """`operator_roll_permit.json`, beside it. SUPERVISOR-WRITTEN, never by hand."""
    directory = os.path.dirname(config.KILL_SWITCH_FILE) or "."
    return os.path.join(directory, "operator_roll_permit.json")


def operator_roll_requested(run_id: str, lane: str | None, *, path: str | None = None) -> bool:
    """Does the operator's REQUEST name exactly this run and lane? Supervisor-only reader."""
    return names_exactly_this_run(path or operator_roll_request_path(), run_id, lane,
                                  kind="operator_roll request")


def operator_roll_permitted(run_id: str, lane: str | None, *, path: str | None = None) -> bool:
    """Does the SUPERVISOR'S PERMIT name exactly this run and lane? The ONLY thing the child
    honours — never `operator_roll.json` itself."""
    return names_exactly_this_run(path or operator_roll_permit_path(), run_id, lane,
                                  kind="operator_roll permit")


def _json_dict(p: str) -> dict:
    """The JSON object at `p`, or `{}` when it is missing, unreadable or not an object."""
    try:
        with open(p, "r", encoding="utf-8") as fh:
            body = json.load(fh)
    except (OSError, ValueError):
        return {}
    return body if isinstance(body, dict) else {}


def operator_roll_request_warm(*, path: str | None = None) -> bool:
    """Does the operator's REQUEST carry `"mode": "warm"` (end WITHOUT the teardown flatten)?
    Anything else — absent, another value, unreadable — is a cold roll. Supervisor-only reader;
    call it only after `operator_roll_requested` matched."""
    return _json_dict(path or operator_roll_request_path()).get("mode") == "warm"


def operator_roll_skips_flatten(*, path: str | None = None) -> bool:
    """Does the SUPERVISOR'S PERMIT say `"flatten": false`? Only an explicit False skips: an
    absent key (a permit written before warm rolls existed) or an unreadable file flattens.
    Call it only after `operator_roll_permitted` matched."""
    return _json_dict(path or operator_roll_permit_path()).get("flatten") is False

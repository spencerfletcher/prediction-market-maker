"""
bot/core/alert_health.py
────────────────────────
A durable, LOCAL record of whether alerts are actually being delivered.

THE PROBLEM. An alert channel cannot be its own witness. `bot/core/alerts.py` dispatched every
post and swallowed the outcome at `log.debug`, with `LOG_LEVEL=INFO` — so a dead webhook was
undetectable, and every guard that "alerts the operator" (strand pause, reconcile divergence,
schema drift) was silently reporting into a void.

The log level was the smaller half. `DiscordWebhook.execute()` posts with `wait=true` and RETURNS
a `requests.Response`; a deleted or revoked webhook comes back as **401/404 with no exception**.
So `except Exception: log.debug(...)` never ran at all — there was nothing to raise the level of.
The outcome has to be read off the STATUS, which is what `classify_delivery` does.

WHERE THE RECORD GOES. To a plain JSON file on local disk (`logs/alert_health.json`) and to the
process log at ERROR/CRITICAL. Deliberately not to Discord: a notifier reporting its own death
through itself is the same fallacy as the tracker being the only witness to our own positions
(see `bot/core/qty_parse.py`). The file is written through `bot.core.durable`, so a SIGKILL
between two alerts cannot leave a half-written ledger — the record of a delivery failure has to
outlive the process that observed it, since the whole point is that nobody was watching.

NEVER RAISES. `record_delivery` is called from the alert path, which is called from inside the
fire window with `_execution_lock` held. The bookkeeping about a best-effort alert must be even
less capable of failing than the alert.

Read it with `python -m scripts.opswatch`, or just `cat logs/alert_health.json`.
"""
from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import dataclass
from typing import Any

from bot.core import durable

log = logging.getLogger(__name__)

#: Published mode for the delivery ledger. ⛔ NOT `tempfile.mkstemp`'s 0600, which no
#: `UMask=` drop-in can change (see `durable.write_bytes_durable`). opswatch READS this
#: ledger and may run as a different user; at 0600 it reports the ledger CORRUPT
#: ("Permission denied") over a perfectly good file — measured 2026-09-19. It records
#: whether alerts got through, which is not private state. holds/heartbeat precedent,
#: incident 2026-08-28.
LEDGER_MODE = 0o644

DEFAULT_PATH = durable.repo_path("logs", "alert_health.json")

# Append-only record of FAILED sends, one JSON line each. Separate from the summary ledger above
# because the summary is fixed-size on purpose (it can never grow), and the thing missing at the
# 2026-09-15 19:56Z halt was the per-failure detail: every send returned HTTP 400 and the response
# BODY — the only place Discord says which field it rejected — was never captured.
FAILURES_NAME = "alert_failures.jsonl"

# Enough of the body to carry Discord's error JSON (it names the offending field and index) without
# turning the failure log into the payload log.
FAILURE_BODY_CHARS = 1_000
FAILURE_MESSAGE_CHARS = 2_000

# Consecutive failures before a channel is called DEAD rather than flaky. One 500 or one dropped
# connection is noise; a streak means every alert since the streak began was lost — including,
# potentially, a strand pause.
ALARM_STREAK = 3

# 2xx only. 3xx is a redirect we did not follow (so nothing was posted); 429 is an explicit
# "your message was NOT accepted".
_OK_STATUSES = frozenset({200, 201, 202, 204})


@dataclass(frozen=True)
class ChannelHealth:
    channel: str
    last_ok_ts: float | None
    last_fail_ts: float | None
    last_error: str
    consecutive_failures: int
    total_ok: int
    total_failed: int
    attempts_failed: int = 0

    @property
    def healthy(self) -> bool:
        """A channel is healthy only while its current failure streak is empty.

        NOT "has ever succeeded" — a channel that worked yesterday and 404s today is dead now, and
        the number that must drive the answer is the streak, not the lifetime total.
        """
        return self.consecutive_failures == 0


def classify_delivery(status_code: int | None, exc: BaseException | None) -> tuple[bool, str]:
    """(delivered?, human detail) for one send attempt.

    Fails CLOSED on ambiguity: no status and no exception means we never observed a result, and an
    unobserved delivery must not be recorded as a delivery. That is the same rule
    `bot/core/qty_parse.py` applies to positions — cannot-verify is not "all clear" — applied to
    the notifier.
    """
    if exc is not None:
        return False, f"{type(exc).__name__}: {exc}"
    if status_code is None:
        return False, "no response observed (transport returned nothing)"
    if status_code in _OK_STATUSES:
        return True, f"HTTP {status_code}"
    if status_code == 429:
        return False, "HTTP 429 rate limited — the message was NOT delivered"
    return False, f"HTTP {status_code}"


def record_delivery(
    channel: str,
    ok: bool,
    detail: str = "",
    *,
    alert_class: str = "",
    final: bool = True,
    path: str | None = None,
    now: float | None = None,
) -> None:
    """Fold one send outcome into the durable ledger. Loud on failure, silent on success.

    ⛔ `final=False` = "this ATTEMPT failed but the MESSAGE has not". It counts in
    `attempts_failed` only. The streak and the totals are per MESSAGE, because `ALARM_STREAK`
    means "the channel is dead": three attempts at ONE throttled critical alert are not three
    lost alerts, and counting them as such reports a live webhook as DEAD.

    Read-modify-write rather than append: the ledger is a small fixed-size summary, so it can never
    become the 88 MB log file nobody rotates. The cost is that two threads posting at the same
    instant can lose one increment — acceptable, because the field that matters (`consecutive
    failures > 0` on a dead channel) is monotone under any interleaving where a failure is written.
    """
    if now is None:
        now = time.time()
    target = path or DEFAULT_PATH
    try:
        raw = durable.read_json_or_none(target) or {}
        channels: dict[str, Any] = dict(raw.get("channels") or {})
        classes: dict[str, Any] = dict(raw.get("classes") or {})
        prev = channels.get(channel) or {}
        prev_streak = int(prev.get("consecutive_failures") or 0)
        streak = prev_streak if not final else (0 if ok else prev_streak + 1)
        channels[channel] = {
            "last_ok_ts": now if ok else prev.get("last_ok_ts"),
            "last_fail_ts": prev.get("last_fail_ts") if ok else now,
            "last_error": "" if ok else (detail or "unspecified failure"),
            "consecutive_failures": streak,
            "total_ok": int(prev.get("total_ok") or 0) + (1 if ok and final else 0),
            "total_failed": int(prev.get("total_failed") or 0) + (0 if ok or not final else 1),
            # Every failed ATTEMPT, retries included — the raw rate-limit pressure, kept separate
            # so the lifetime `total_ok`/`total_failed` stay comparable across the change.
            "attempts_failed": int(prev.get("attempts_failed") or 0) + (0 if ok else 1),
        }
        if alert_class:
            # Per-class totals beside the per-channel ones: "is the operator's CRITICAL traffic
            # getting through" is a different question from "is the webhook alive", and the
            # 2026-09-16 16:28Z halt was a CRITICAL lost inside a channel whose lifetime totals
            # were dominated by ROUTINE log chatter.
            prev_c = classes.get(alert_class) or {}
            classes[alert_class] = {
                "last_ok_ts": now if ok else prev_c.get("last_ok_ts"),
                "last_fail_ts": prev_c.get("last_fail_ts") if ok else now,
                "last_error": "" if ok else (detail or "unspecified failure"),
                "total_ok": int(prev_c.get("total_ok") or 0) + (1 if ok and final else 0),
                "total_failed": int(prev_c.get("total_failed") or 0)
                + (0 if ok or not final else 1),
                "attempts_failed": int(prev_c.get("attempts_failed") or 0) + (0 if ok else 1),
            }
        durable.write_json_durable(
            target, {"updated_ts": now, "channels": channels, "classes": classes},
            mode=LEDGER_MODE)
    except Exception as exc:                   # never raise into an alert caller
        log.error(f"alert_health: could not record {channel} delivery ({exc!r}) — "
                  f"alert delivery is now UNOBSERVED")
        return

    if ok:
        return
    # ⛔ ERROR, not DEBUG. This line is the entire fix for "a dead webhook is undetectable": the
    # old code's only report was below the deployed LOG_LEVEL, and (because a 404 does not raise)
    # was not even reached.
    log.error(f"🔕 ALERT DELIVERY {'ATTEMPT FAILED' if not final else 'FAILED'} on '{channel}': "
              f"{detail}. Streak={streak}. Recorded in {target}")
    if final and streak >= ALARM_STREAK:
        log.critical(
            f"🔕 ALERT CHANNEL '{channel}' IS DEAD — {streak} consecutive delivery failures "
            f"({detail}). Every alert since the streak began was LOST, including any strand or "
            f"reconcile alert. Check the webhook/token; see {target}."
        )


def record_failure(
    channel: str,
    status: int | None,
    body: str,
    message: str,
    caller: str = "unknown",
    *,
    path: str | None = None,
    now: float | None = None,
) -> None:
    """Append ONE JSON line describing a failed send. Never raises (same contract as
    `record_delivery`: this runs on the alert path, inside the fire window).

    Append, not read-modify-write: these are the forensic rows, and the failure that matters is
    usually a burst — a summary would overwrite the first 400 with the 400th.
    """
    if now is None:
        now = time.time()
    # Resolved at CALL time, and as a SIBLING of the summary ledger: one redirect (the test
    # sandbox's, or an operator's) moves both, and neither can be pinned to a stale directory by a
    # bound default argument.
    target = path or os.path.join(os.path.dirname(DEFAULT_PATH), FAILURES_NAME)
    row = {
        "ts": now,
        "channel": channel,
        "status": status,
        "body": (body or "")[:FAILURE_BODY_CHARS],
        "message_len": len(message or ""),
        "message": (message or "")[:FAILURE_MESSAGE_CHARS],
        "caller": caller,
    }
    try:
        with open(target, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    except Exception as exc:                   # never raise into an alert caller
        log.error(f"alert_health: could not append {channel} failure to {target} ({exc!r})")


def load_health(path: str | None = None) -> dict[str, ChannelHealth]:
    """channel → ChannelHealth. Missing or corrupt ledger → {} (use `problems` for the verdict)."""
    raw = durable.read_json_or_none(path or DEFAULT_PATH)
    if not isinstance(raw, dict):
        return {}
    out: dict[str, ChannelHealth] = {}
    for name, d in (raw.get("channels") or {}).items():
        if not isinstance(d, dict):
            continue
        out[str(name)] = ChannelHealth(
            channel=str(name),
            last_ok_ts=d.get("last_ok_ts"),
            last_fail_ts=d.get("last_fail_ts"),
            last_error=str(d.get("last_error") or ""),
            consecutive_failures=int(d.get("consecutive_failures") or 0),
            total_ok=int(d.get("total_ok") or 0),
            total_failed=int(d.get("total_failed") or 0),
            attempts_failed=int(d.get("attempts_failed") or 0),
        )
    return out


def problems(path: str | None = None) -> list[str]:
    """Human-readable reasons alerting cannot currently be trusted. Empty ⇒ every channel is
    delivering. A CORRUPT ledger is a problem, not a clean slate — that file is exactly what a
    SIGKILL mid-write produces, and "no failures recorded" is the wrong reading of it."""
    target = path or DEFAULT_PATH
    try:
        raw = durable.read_json_strict(target)
    except durable.StateCorrupt as exc:
        return [f"alert-delivery ledger is CORRUPT ({exc}) — delivery status is UNKNOWN"]
    if raw is None:
        return []                    # never written: no alert has been attempted yet
    out: list[str] = []
    for h in load_health(target).values():
        if h.consecutive_failures >= ALARM_STREAK:
            out.append(f"alert channel '{h.channel}' DEAD: {h.consecutive_failures} consecutive "
                       f"failures ({h.last_error})")
        elif h.consecutive_failures:
            out.append(f"alert channel '{h.channel}' failing: {h.consecutive_failures}x "
                       f"({h.last_error})")
    return out

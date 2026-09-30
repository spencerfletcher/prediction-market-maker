"""
bot/alerts.py
─────────────
Runtime push notifications: Discord embeds + Pushover phone alerts.

  - send_reconcile_alert — unknown venue exposure, or a failure to VERIFY it

The arb-bot senders (kalshi_arb / proper_edge / strand_pause / schema_drift) were deleted with the
arb bot on 2026-09-04; the webhook classes below stay for it and for the logger/trade-logger posts.
"""
from __future__ import annotations

import asyncio
import logging
import threading
import time
from datetime import datetime, timezone
from typing import Any

import requests as _requests

from bot.core import alert_health, config

log = logging.getLogger(__name__)

# ⚠️ Every webhook here MUST pass a timeout. `requests` reads timeout=None as "wait forever" — no
# connect timeout, no read timeout. A single un-timed-out post is enough to hang the process
# indefinitely: proven 2026-07-16 against a black-hole socket (a task ticking 19x/0.2s emitted one
# warning and never ticked again, still blocked at 25s), and the systemd unit has Restart=always
# but no WatchdogSec, so a blocked-but-alive bot reports `active (running)` forever. 10s is
# generous for a real slow post and bounded for a hung one.
_DISCORD_TIMEOUT_S = 10

# Discord's hard limits. Over any of them the API answers 400 and the message is LOST — which is
# the signature of the 2026-09-15 19:56Z halt, where every send 400'd while the log lines carried
# `VenueBanned(...)` strings holding a whole Cloudflare HTML page.
CONTENT_LIMIT = 2_000
EMBED_DESCRIPTION_LIMIT = 4_096

_CUT_MARKER = "…[cut {n} chars; full text in the maker log]"

# ── delivery classes ─────────────────────────────────────────────────────────────────────────
# CRITICAL is what the operator MUST see: a halt, a teardown/recovery escalation, unresolved
# exposure, a loss cap, an open crash record. ROUTINE is everything else — the WARNING log
# firehose, trade posts, digests. On 2026-09-16 the split did not exist and the consequence was
# measured: the run's HALT notify 429'd three times and was never delivered, while the maker's own
# WARNING handler had spent the webhook budget on ~15 k rate-limited cancel-refusal posts.
CRITICAL = "critical"
ROUTINE = "routine"

#: The alert-health channel the opswatch webhook records under — recorded, never paged
#: (`opswatch.ALERT_HEALTH_UNPAGED_CHANNELS`).
OPSWATCH_HEALTH_CHANNEL = "discord-opswatch"

# Total wall-clock budget for retrying ONE critical message. Bounded on purpose: past this the
# message is declared undelivered on one operator line rather than retried forever.
RETRY_DEADLINE_S = 120.0
# Backoff when Discord answers 429 without a usable Retry-After.
RETRY_FIRST_BACKOFF_S = 1.0
RETRY_BACKOFF_CAP_S = 30.0
# At most one COALESCED post per class key per this interval; the rest are counted and announced
# as a suffix on the next post that goes out. This is the rate-limit budget that CRITICAL needs.
#
# ⛔ COALESCING IS OPT-IN (`DiscordWebhook.coalesce`), NOT "everything that is not CRITICAL".
# It is set on the per-cycle CHATTER — the WARNING log handler and the trade poster — which is
# where the measured 18.4 k rate-limited sends came from. It is NOT set on `_notify`, whose
# fills/reports posts are one-per-money-event: thinning those is the silent drop
# `tests/test_notify_channels.py` exists to forbid.
ROUTINE_MIN_INTERVAL_S = 60.0

_ROUTINE_LOCK = threading.Lock()
_routine_last_sent: dict[str, float] = {}
_routine_suppressed: dict[str, int] = {}


def _routine_gate(key: str, now: float) -> tuple[bool, int]:
    """(send this one?, how many were suppressed since the last send of `key`).

    Per-class, not global: a quiet class must never be starved by a loud one, and a loud class
    must never be able to spend the whole webhook budget.
    """
    with _ROUTINE_LOCK:
        last = _routine_last_sent.get(key)
        if last is not None and now - last < ROUTINE_MIN_INTERVAL_S:
            _routine_suppressed[key] = _routine_suppressed.get(key, 0) + 1
            return False, 0
        _routine_last_sent[key] = now
        return True, _routine_suppressed.pop(key, 0)


def _retry_after_s(resp: Any) -> float | None:
    """Discord's own "come back in N seconds", in seconds, from the header or the JSON body.

    Header `Retry-After` is seconds; the body's `retry_after` is the float form. None when the
    response carries neither — the caller then falls back to exponential backoff.
    """
    raw: Any = (getattr(resp, "headers", None) or {}).get("Retry-After")
    if raw is None:
        try:
            raw = (resp.json() or {}).get("retry_after")
        except Exception:                      # not JSON, or no .json() — fall back to backoff
            raw = None
    try:
        return max(0.0, float(raw))
    except (TypeError, ValueError):
        return None


def _truncate(text: str, limit: int) -> str:
    """`text` capped to EXACTLY `limit` chars, cut from the TAIL so the first line — the
    fingerprint/id every operator line leads with — survives. Never returns an empty string for a
    non-empty input: a truncated alert beats a dropped one.

    The marker prints the number of cut chars, and its own length depends on that number, so the
    keep-length is solved by iterating (two passes converge; a third is free insurance).
    """
    if len(text) <= limit:
        return text
    keep, cut = limit, len(text) - limit
    for _ in range(3):
        marker = _CUT_MARKER.format(n=cut)
        keep = max(limit - len(marker), 0)
        if len(text) - keep == cut:
            break
        cut = len(text) - keep
    return text[:keep] + _CUT_MARKER.format(n=cut)


class DiscordEmbed:
    """One Discord embed. `payload()` is the dict posted inside `embeds`.

    ⛔ Replaces `discord_webhook.DiscordEmbed` (dependency dropped 2026-09-04). The key set and
    ORDER reproduce that class's `__dict__` verbatim — `DiscordWebhook.add_embed` posted
    `embed.__dict__`, so the null `url`/`image`/`thumbnail`/`video`/`provider`/`author` keys were
    always on the wire, `color` was always the int from `int(color, 16)`, and `timestamp` was
    present only when `set_timestamp()` had been called. Callers are unchanged.
    """

    def __init__(self, title: str | None = None, description: str | None = None,
                 color: str | int | None = None) -> None:
        self._payload: dict[str, Any] = {
            "title": title,
            "description": description,
            "url": None,
            "footer": None,
            "image": None,
            "thumbnail": None,
            "video": None,
            "provider": None,
            "author": None,
            "fields": [],
            "color": int(color, 16) if isinstance(color, str) else color,
        }

    def set_footer(self, text: str) -> None:
        self._payload["footer"] = {"text": text, "icon_url": None, "proxy_icon_url": None}

    def add_embed_field(self, name: str, value: str, inline: bool = True) -> None:
        self._payload["fields"].append({"name": name, "value": value, "inline": inline})

    def set_timestamp(self) -> None:
        self._payload["timestamp"] = datetime.now(timezone.utc).isoformat()

    def payload(self) -> dict[str, Any]:
        return self._payload


class DiscordWebhook:
    """One webhook post. `execute()` is synchronous `requests` — go through `_dispatch`.

    ⛔ Replaces `discord_webhook.DiscordWebhook` (dependency dropped 2026-09-04). `json()`
    reproduces that class's `json` property, whose filter was
    `if value and key not in ["url", "files"] or key in ["embeds", "attachments"]` — so an empty
    `attachments` and an empty `embeds` were ALWAYS sent, and `timeout` and `wait` (its own
    constructor kwargs, not Discord fields) were sent in the BODY as well as, for `wait`, the
    query string. The body extras were DROPPED 2026-09-15 (they are not Discord fields and were on
    the wire for all 13,560 successful sends, so they were never the 400); `?wait=true` stays as the
    query param, which is the spec form.
    """

    def __init__(self, url: str | None = None, content: str | None = None,
                 timeout: int | None = None, caller: str = "unknown",
                 alert_class: str = ROUTINE, coalesce: bool = False,
                 health_channel: str = "discord") -> None:
        self.url = url
        #: The alert-health ledger channel this webhook's outcomes are recorded under. The
        #: opswatch webhook records under `OPSWATCH_HEALTH_CHANNEL`, so its failures never raise
        #: and its successes never reset the "discord" (alerts) streak.
        self.health_channel = health_channel
        self.content = content
        self.timeout = timeout
        self.caller = caller
        self.alert_class = alert_class
        self.coalesce = coalesce
        #: How many posts of this class the coalescer dropped since the last one went out.
        #: Announced on the wire so a thinned channel never reads as a quiet one.
        self.suppressed = 0
        self.embeds: list[dict[str, Any]] = []

    def add_embed(self, embed: DiscordEmbed) -> None:
        self.embeds.append(embed.payload())

    def message_text(self) -> str:
        """The FULL, un-truncated human text of this post — what the failure record keeps."""
        parts = [self.content or ""] + [str(e.get("description") or "") for e in self.embeds]
        return "\n".join(p for p in parts if p)

    def json(self) -> dict[str, Any]:
        """The posted body, capped to Discord's limits. Under the limits it is unchanged."""
        payload: dict[str, Any] = {"attachments": []}
        content = self.content or ""
        if self.suppressed:
            content = f"{content}\n(+{self.suppressed} suppressed since last)".lstrip("\n")
        if content:
            payload["content"] = _truncate(content, CONTENT_LIMIT)
        payload["embeds"] = [self._capped(e) for e in self.embeds]
        return payload

    @staticmethod
    def _capped(embed: dict[str, Any]) -> dict[str, Any]:
        desc = embed.get("description")
        if not isinstance(desc, str) or len(desc) <= EMBED_DESCRIPTION_LIMIT:
            return embed
        return {**embed, "description": _truncate(desc, EMBED_DESCRIPTION_LIMIT)}

    def execute(self) -> Any:
        """POST and return the `requests.Response` — the caller reads `.status_code`."""
        return _requests.post(self.url, json=self.json(), params={"wait": True},
                              timeout=self.timeout)


def _dispatch(webhook: DiscordWebhook) -> None:
    """Send `webhook` WITHOUT blocking the event loop.

    `webhook.execute()` is synchronous `requests`. Called straight from a coroutine it stalls the
    single event loop — both WS feeds stop reading, the `websockets` library cannot answer server
    pings (same loop) so the sockets drop, and every timer freezes with them. That is bad enough
    while idle; the trade-logger post fires while `_execution_lock` is held, i.e. potentially
    between a Poly fill and the Kalshi hedge, on a path whose whole budget is ~100ms.
    The alarm becoming the outage is not hypothetical here: the loudest caller is the reconcile
    alert, which fires exactly when unknown exposure exists.

    Off the loop, a hung post costs an idle worker for `_DISCORD_TIMEOUT_S` and nothing else. The
    result is deliberately not awaited — an alert is best-effort and must never be able to fail,
    delay, or raise into a decision path. With no loop running (a `to_thread` worker, a script, a
    test) we are already off the loop, so post inline.
    """
    if webhook.coalesce and webhook.alert_class != CRITICAL:
        # ⛔ The coalescer sits HERE, before the send, so a suppressed chatter post costs no
        # request at all. A CRITICAL never passes through it even when flagged: chatter must not
        # be able to delay, thin or starve the message the operator is waiting for.
        send, webhook.suppressed = _routine_gate(webhook.caller, time.time())
        if not send:
            return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        # Off-loop already — post inline, but through the SAME helper so the delivery outcome is
        # recorded on this path too. It used to have its own private `try/execute/log.debug`,
        # which is how a second, unobserved send path grows next to an observed one.
        _execute_quietly(webhook)
        return
    loop.run_in_executor(None, _execute_quietly, webhook)


def _execute_quietly(webhook: DiscordWebhook) -> None:
    """Post and swallow — but RECORD the outcome. Runs on an executor thread; a raise there would
    be an unretrieved-future warning at best, and must never reach a caller that is mid-hedge.

    ⛔ THE OUTCOME IS READ OFF THE STATUS CODE, NOT OFF THE ABSENCE OF AN EXCEPTION. `execute()`
    posts with `wait=true` and RETURNS a `requests.Response`: a deleted or revoked webhook comes
    back 401/404 having raised nothing. The previous body's `except Exception: log.debug(...)`
    therefore never ran, at any log level, for the failure mode that actually happens — a dead
    webhook posted "successfully" forever. Raising the log level alone would not have fixed it.

    Swallowing stays (an alert must never fail a decision path); what changes is that the failure
    now lands in a durable local file and a non-DEBUG log line, neither of which depends on the
    channel that just failed. See bot/core/alert_health.py.
    """
    ok, status, retry_after = _post_once(webhook, retriable=webhook.alert_class == CRITICAL)
    if ok or status != 429 or webhook.alert_class != CRITICAL:
        # A routine message is never retried — retrying the firehose is what exhausted the budget
        # in the first place. A non-429 failure is not a rate limit, and a retry would not fix it.
        return
    # ponytail: daemon thread per rate-limited CRITICAL, not a persistent spool. Retries must not
    # run on the caller — `_notify` is called inline from teardown and from the maker's loop, and a
    # 120 s stall there IS the outage. The failure is already durable in alert_failures.jsonl, so
    # a process that exits mid-retry loses the delivery, not the evidence. Upgrade path if that is
    # ever not enough: a spool file replayed at the next start.
    try:
        threading.Thread(target=_retry_critical, args=(webhook, retry_after), daemon=True,
                         name="alert-retry").start()
    except Exception as exc:
        # `threading.Thread.start` raises RuntimeError once the interpreter is shutting down.
        # `_dispatch`'s contract is that it cannot fail a decision path, so the message becomes an
        # ordinary recorded failure instead of an exception in the caller.
        log.error(f"🔕 could not start the alert retry thread ({exc!r}) — "
                  f"[{webhook.caller}] left UNDELIVERED")
        alert_health.record_delivery(webhook.health_channel, False,
                                     f"retry thread not started: {exc!r}",
                                     alert_class=webhook.alert_class)


def _post_once(webhook: DiscordWebhook, *,
               retriable: bool) -> tuple[bool, int | None, float | None]:
    """One attempt: post, record the outcome, return (delivered?, status, Retry-After seconds).

    `retriable` says a 429 from THIS attempt will be retried, so such an attempt counts toward
    `attempts_failed` only: a single throttled CRITICAL must not be able to walk the channel's
    failure STREAK past `ALARM_STREAK` and report a healthy webhook as DEAD. Every other outcome
    is the message's final one and updates the streak and the totals exactly once.
    """
    status, exc, body, retry_after = None, None, "", None
    try:
        resp = webhook.execute()
        status = getattr(resp, "status_code", None)
        body = str(getattr(resp, "text", "") or "")
        if status == 429:
            retry_after = _retry_after_s(resp)
    except Exception as e:
        exc = e
    ok, detail = alert_health.classify_delivery(status, exc)
    alert_health.record_delivery(webhook.health_channel, ok, detail,
                                 alert_class=webhook.alert_class,
                                 final=not (retriable and status == 429))
    if not ok:
        # ⛔ The BODY, not just the status. A 400 without its body is what made the 2026-09-15
        # 19:56Z outage undiagnosable: Discord names the rejected field only in the response.
        alert_health.record_failure(webhook.health_channel, status, body, webhook.message_text(),
                                    webhook.caller)
    return ok, status, retry_after


def _retry_critical(webhook: DiscordWebhook, retry_after: float | None,
                    *, sleep: Any = None, clock: Any = None) -> None:
    """Re-post a rate-limited CRITICAL message until it lands or `RETRY_DEADLINE_S` is spent.

    Honours Discord's Retry-After when it gives one, exponential backoff (capped) when it does
    not. Runs on its own thread: it may sleep for the whole budget and must never raise.
    """
    # Resolved at CALL time, not bound as a default: a test (and the thread it joins) must be
    # able to redirect the clock it will actually use.
    sleep = sleep or time.sleep
    clock = clock or time.monotonic
    deadline = clock() + RETRY_DEADLINE_S
    backoff = RETRY_FIRST_BACKOFF_S
    try:
        while True:
            # ⛔ A SERVER-SUPPLIED Retry-After IS OBEYED AS GIVEN, clamped only by the deadline.
            # `RETRY_BACKOFF_CAP_S` caps OUR guess, never Discord's instruction: posting again
            # before the window the venue named is what earns the next 429.
            wait = retry_after if retry_after is not None else backoff
            backoff = min(backoff * 2, RETRY_BACKOFF_CAP_S)
            if clock() + wait > deadline:
                # One operator line, issue only, id on the line (the caller is the id we have).
                log.critical(f"🔕 CRITICAL ALERT UNDELIVERED [{webhook.caller}]: "
                             f"rate limited for {RETRY_DEADLINE_S:.0f}s — "
                             f"{webhook.message_text()[:200]}")
                # The message's ONE streak/total increment, now that it has finally failed.
                alert_health.record_delivery(
                    webhook.health_channel, False,
                    f"HTTP 429 rate limited — undelivered after {RETRY_DEADLINE_S:.0f}s",
                    alert_class=webhook.alert_class, final=True)
                return
            sleep(wait)
            ok, status, retry_after = _post_once(webhook, retriable=True)
            if ok or status != 429:
                return
    except Exception as exc:                   # a retry thread must never be able to raise
        log.error(f"alert retry thread died ({exc!r}) — delivery unobserved")


def _send_pushover(title: str, message: str, priority: int = 0) -> None:
    """Send a push notification via Pushover WITHOUT blocking the event loop. Silent no-op if not
    configured. Same rationale as `_dispatch`: this can fire during the ~100ms fire window, so a
    synchronous `requests.post` would stall the single event loop mid-execution — the alarm
    becoming the outage. Off the loop, a hung post costs only an idle worker; not awaited (an alert
    is best-effort). No loop running (script/test/`to_thread` worker) → already off it, post inline."""
    if not config.PUSHOVER_USER_KEY or not config.PUSHOVER_API_TOKEN:
        return
    data = {
        "token": config.PUSHOVER_API_TOKEN,
        "user": config.PUSHOVER_USER_KEY,
        "title": title,
        "message": message,
        "priority": priority,
        "sound": "cashregister" if priority >= 1 else "pushover",
    }
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        _post_pushover_quietly(data)
        return
    loop.run_in_executor(None, _post_pushover_quietly, data)


def _post_pushover_quietly(data: dict) -> None:
    """Same contract as `_execute_quietly`: swallow, but record. Pushover answers a bad
    token/user with HTTP 400 and a JSON body — again, no exception — so the status is the only
    honest signal that the phone alert did not arrive."""
    status, exc, body = None, None, ""
    try:
        resp = _requests.post("https://api.pushover.net/1/messages.json", data=data, timeout=5)
        status = getattr(resp, "status_code", None)
        body = str(getattr(resp, "text", "") or "")
    except Exception as e:
        exc = e
    ok, detail = alert_health.classify_delivery(status, exc)
    alert_health.record_delivery("pushover", ok, detail)
    if not ok:
        alert_health.record_failure("pushover", status, body, str(data.get("message") or ""),
                                    "pushover")


def send_reconcile_alert(msg: str) -> None:
    """Venue-vs-tracker reconciliation alert: unknown exposure, or a failure to VERIFY it.

    It carries the operator's ACKNOWLEDGE option, and it is the ONLY alert for CANNOT-VERIFY —
    which strands nothing, so nothing else would speak.

    Fires even in DRY: a real venue position while we believe we are flat is exactly as wrong in
    DRY as in live (in DRY the bot places no orders at all, so it can only be unrecorded).
    """
    if config.DISCORD_WEBHOOK_URL and (not config.DRY_RUN or config.DISCORD_NOTIFY_DRY_RUN):
        try:
            webhook = DiscordWebhook(
                url=config.DISCORD_WEBHOOK_URL,
                content="@everyone" if not config.DRY_RUN else "",
                timeout=_DISCORD_TIMEOUT_S,
                caller="send_reconcile_alert",
                alert_class=CRITICAL,
            )
            embed = DiscordEmbed(title="🚨 POSITION RECONCILIATION",
                                 description=msg, color="ff0000")
            embed.set_timestamp()
            webhook.add_embed(embed)
            _dispatch(webhook)
        except Exception:
            pass
    _send_pushover(title="🚨 Position reconciliation", message=msg,
                   priority=1 if not config.DRY_RUN else -1)

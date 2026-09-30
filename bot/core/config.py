"""
bot/config.py
─────────────
Loads all configuration from environment variables (via .env file).
"""
import os
import re
from dotenv import load_dotenv

# `repo_path` only. bot.core.durable imports nothing from bot, so this cannot cycle — and it must
# not, because the operational rails have to be importable while config itself is loading.
from bot.core.durable import repo_path

load_dotenv()




def _clean(raw: str) -> str:
    """Strip an inline ` # comment`, then surrounding whitespace and quotes.

    systemd's `EnvironmentFile=` hands the line over verbatim where python-dotenv would have
    stripped the comment, so a `.env.example`-style `KEY=180   # why` killed every systemd-env'd
    unit at `int()`. A quoted value is returned as-is (a `#` inside quotes is data).
    """
    value = raw.strip()
    if value[:1] in ('"', "'"):
        end = value.find(value[0], 1)
        if end != -1:
            return value[1:end]
    if value.startswith("#"):
        return ""
    return re.split(r"\s#", value, maxsplit=1)[0].strip().strip("\"'")


def _optional(key: str, default: str = "") -> str:
    """Return env var value or a default (no error if missing)."""
    return _clean(os.getenv(key, default))


def _bool(key: str, default: bool = False) -> bool:
    return _optional(key, str(default)).lower() in ("1", "true", "yes")


def _int(key: str, default: int = 0) -> int:
    return int(_optional(key, str(default)))


def _float(key: str, default: float = 0.0) -> float:
    return float(_optional(key, str(default)))


# ── Polymarket venue selection ──────────────────────────────────────────────
POLYMARKET_US_KEY_ID: str = _optional("POLYMARKET_US_KEY_ID")
POLYMARKET_US_SECRET_KEY: str = _optional("POLYMARKET_US_SECRET_KEY")

#: Logged verbatim by both `poly_us.feed` transports when the price WS is disabled for want of
#: credentials — one string so the two paths cannot drift apart.
POLY_CREDS_MISSING_LOG = ("poly_us_feed: no API keys — live price WebSocket disabled. "
                          "Set POLYMARKET_US_KEY_ID/SECRET_KEY to enable live prices.")


def poly_creds_present() -> bool:
    """Both Poly US API credentials are set. Read at call time, so a test that patches the
    module attributes is seen."""
    return bool(POLYMARKET_US_KEY_ID and POLYMARKET_US_SECRET_KEY)


# Poly US sport series IDs to scan (from sports.list(): nba=4, nhl=6, mlb=15, World Cup=69,
# wnba=49, mls=10, ucl=12, epl=11, ligamx=111, npb=82, kbo=81, peruLiga1=119). Chosen to overlap
# with KALSHI_SERIES. Override with a comma-separated env var. (ucl/epl list only futures until
# their seasons open — UCL ~Sep, EPL ~Aug. ligamx/npb/kbo/peru are in-season with live per-game
# markets.)
POLYMARKET_US_SERIES: list[str] = [
    s.strip()
    for s in _optional("POLYMARKET_US_SERIES", "69,15,4,6,49,10,12,11,111,82,81,119").split(",")
    if s.strip()
]
# Transport for the Poly US live price feed: "raw" (our own JSON websocket: explicit
# ping/pong + heartbeat-stop reconnect; default) or "sdk" (polymarket-us SDK WebSocket;
# its is_connected can lie on a zombie socket — once froze prices 11 min and produced
# phantom edges). Raw validated live 2026-06-19 (sustained 400–800 book changes/min vs
# the SDK's repeated 45s freezes); set "sdk" in .env to fall back. Raw signs with `cryptography`.
POLY_US_FEED_SOURCE: str = _optional("POLY_US_FEED_SOURCE", "raw").lower()
# The LOCAL address every Poly US REST request and WebSocket connection binds to. BLANK (default)
# = the default route, i.e. the box's primary IP. The venue's limits are per API KEY (authenticated,
# 20/s) and per SOURCE IP (public, 20/s) plus Cloudflare's own per-IP edge, so moving the collectors
# onto a secondary IP gives them their own public budget and their own ban surface — see
# the private design notes § Second IP for collectors, and `bot/core/venue_budget.py` (the shared bucket is
# per source address, keyed on this value).
POLY_SOURCE_IP: str = _optional("POLY_SOURCE_IP").strip()
# WS-maker book feed [2026-08-12]: the POLY maker's per-cycle book READ source.
# "rest" (default) = cache-busted _fetch_book per book per cycle (today). "ws" = read the WS
# order-book cache (freshness-gated, single-book REST backstop) — removes the per-book req/s
# cost. ⛔ "ws" requires the shim to construct + run the feed; with no feed it degrades to REST.
# Real-money ws starts are not marker-gated (the N1 shadow marker gate was removed 2026-09-06).
MAKER_BOOK_SOURCE: str = _optional("MAKER_BOOK_SOURCE", "rest").lower()


# ── Bot behaviour ─────────────────────────────────────────────────────────────
DRY_RUN: bool = _bool("DRY_RUN", True)
LOG_LEVEL: str = _optional("LOG_LEVEL", "INFO").upper()

# ── Kalshi (second prediction market — fully automated cross-platform arb) ────
KALSHI_API_KEY: str = _optional("KALSHI_API_KEY", "")
KALSHI_PRIVATE_KEY_PATH: str = _optional("KALSHI_PRIVATE_KEY_PATH", "")
# ⚠️ DEFAULT IS "demo" — production MUST set KALSHI_ENV=prod in .env (else it trades the demo venue).
KALSHI_ENV: str = _optional("KALSHI_ENV", "demo")   # "demo" or "prod"
KALSHI_SERIES: list[str] = [
    s.strip()
    for s in _optional("KALSHI_SERIES", "KXNBAGAME,KXNHLGAME,KXMLBGAME,KXNPBGAME,KXKBOGAME,KXWCGAME,KXMLSGAME,KXLIGAMXGAME,KXUCLGAME,KXEPLGAME,KXWNBAGAME,KXPERLIGA1GAME").split(",")
    if s.strip()
]
# Source for Kalshi prices: "ticker" (top-of-book quote channel, can lag the real
# book during fast moves → phantom edges) or "orderbook" (real executable book via
# orderbook_delta). Code default "ticker"; DEPLOYED = "orderbook" since 2026-07-18 (crossed-book float-dust fixed).
KALSHI_PRICE_SOURCE: str = _optional("KALSHI_PRICE_SOURCE", "ticker").lower()
# Min seconds between divergence-triggered resnapshots (each re-subscribes ALL book
# tickers). Without this, a single chronically-divergent ticker triggers a resnapshot
# every audit → a storm that floods the WS and causes more seq gaps. The divergent
# ticker stays suspect (untradeable) regardless; we just stop re-snapshotting for it.
KALSHI_RESNAP_THROTTLE_SECONDS: float = _float("KALSHI_RESNAP_THROTTLE_SECONDS", 30.0)

# ── WS receive-loop timing diagnostics (default OFF — zero cost when off) ──────────
# When True, instruments the Poly US + Kalshi WS receive loops with per-message inline
# handler time (parse+cache+callback-scheduling), inter-arrival gap, and rolling msg rate,
# plus an independent event-loop-lag probe — to decide whether the loop keeps up under
# game-time load. Sampled 1-in-N and buffered, flushed to logs/ws_loop_timing.csv (a
# SEPARATE diagnostic file; never an existing log). Pure observability: detection/cache/
# fire logic is byte-for-byte identical on or off. See bot/core/ws_timing.py.
WS_LOOP_TIMING: bool = _bool("WS_LOOP_TIMING", False)
WS_LOOP_TIMING_SAMPLE_N: int = _int("WS_LOOP_TIMING_SAMPLE_N", 1)   # buffer 1 row per N msgs
WS_LOOP_TIMING_FLUSH_N: int = _int("WS_LOOP_TIMING_FLUSH_N", 200)   # flush buffer every N rows
# Book-trust gate: after a seq gap / REST divergence / resnapshot, treat the affected
# ticker(s) as untrustworthy for this many seconds (no trading until the book restabilizes).
# Tune after observing the server's gap rate (Phase 4.5) — on a gappy feed this ≈ halt.
KALSHI_BOOK_SUSPECT_SECONDS: float = _float("KALSHI_BOOK_SUSPECT_SECONDS", 5.0)

# ── API endpoints ─────────────────────────────────────────────────────────────
# GAMMA_HOST is LIVE — team-name normalization (core/matcher.py) hits gamma-api directly. (CLOB_HOST/CHAIN_ID removed with the global stack.)
GAMMA_HOST: str = "https://gamma-api.polymarket.com"

# ── Kill switch ───────────────────────────────────────────────────────────────
# Path to a file the operator can create to pause trade execution without
# killing the process.  `touch pause.json` pauses; `rm pause.json` resumes.
KILL_SWITCH_FILE: str = _optional("KILL_SWITCH_FILE", "pause.json")

# ── Notifications ─────────────────────────────────────────────────────────────
DISCORD_WEBHOOK_URL: str = _optional("DISCORD_WEBHOOK_URL")
# Channel split [2026-08-06, operator-requested]: fills/position changes and the 30-min
# live report get their own channels; DISCORD_WEBHOOK_URL stays the alerts channel AND
# the fallback — an unset var degrades to it, never to a dropped message. Routing lives
# in scripts.poly_fill_watch._notify(channel=...); Pushover fires for alerts only.
DISCORD_FILLS_WEBHOOK_URL: str = _optional("DISCORD_FILLS_WEBHOOK_URL")
DISCORD_REPORTS_WEBHOOK_URL: str = _optional("DISCORD_REPORTS_WEBHOOK_URL")
# PROBE-STATS channel [2026-08-26, operator-approved] — the probe lane's own feed: per fill,
# per completed round trip, latch/tripwire events, and the end-of-run EV-bar verdict block.
# ⛔ NO FALLBACK to DISCORD_WEBHOOK_URL: this is a stats firehose and unset must mean SILENTLY
# OFF, never per-fill chatter on the alerts channel the operator's phone mirrors (the same
# rule). The short spelling is accepted
# because it is the name the feature was requested under, and a channel that is silently off
# on a name mismatch is exactly the footgun this feature exists to remove.
# Routing + the rate/failure contract live in bot/core/probe_notify.py.
DISCORD_PROBE_WEBHOOK_URL: str = (_optional("DISCORD_PROBE_WEBHOOK_URL")
                                  or _optional("DISCORD_PROBE_WEBHOOK"))
# OPSWATCH channel: the watchdog's ERROR shout and WARNING digest, on a channel the operator can
# mute; CRITICAL findings stay on DISCORD_WEBHOOK_URL. ⛔ NO FALLBACK, the DISCORD_PROBE rule:
# unset means stdout/journal only, never the alerts channel. Routing: poly_fill_watch._notify.
DISCORD_OPSWATCH_WEBHOOK_URL: str = _optional("DISCORD_OPSWATCH_WEBHOOK_URL")
# Whether to send Discord notifications even when DRY_RUN is true
DISCORD_NOTIFY_DRY_RUN: bool = _bool("DISCORD_NOTIFY_DRY_RUN", False)
# Pushover push notifications (phone alerts for urgent arbs)
PUSHOVER_USER_KEY: str = _optional("PUSHOVER_USER_KEY")
PUSHOVER_API_TOKEN: str = _optional("PUSHOVER_API_TOKEN")

# ── Operational rails (see bot/core/{alert_health,heartbeat,maker_state,memguard,backup}.py) ──
# ⛔ EVERY DEFAULT BELOW IS AN ABSOLUTE PATH under the repo root, via `repo_path`. A relative
# operational default is a known, expensive defect here: `logs/execution_pnl.csv` is relative, so
# any launch from another cwd gives FileNotFoundError → 0.0 loss → BOTH loss caps permanently and
# silently inert (the private design notes 1.4). An env override may still be absolute or
# relative — that is the operator's choice; the DEFAULT must not be able to go wrong.

# Where alert-delivery outcomes are recorded, so a dead webhook is discoverable without asking the
# webhook. A send failure is never reported through the channel that just failed.
ALERT_HEALTH_FILE: str = _optional("ALERT_HEALTH_FILE") or repo_path("logs", "alert_health.json")

# One heartbeat file per long-running process; `scripts/opswatch.py` reads the directory.
HEARTBEAT_DIR: str = _optional("HEARTBEAT_DIR") or repo_path("logs", "heartbeat")

# Crash-durable maker state: resting orders, inventory, and loss-to-date, written as they change
# so they survive SIGKILL. Read at startup by the maker (`maker_state.begin_run`).
MAKER_STATE_FILE: str = _optional("MAKER_STATE_FILE") or repo_path("logs", "maker_state.json")

# Memory headroom. 0 disables an individual check. Defaults are sized for a small box — warn well
# above normal, halt well below the kill zone. The availability HALT is a disjunction: MIN_AVAIL
# floors COMBINED MemAvailable+SwapFree (OOM distance — a RAM-only floor false-halted real runs
# with swap still free), HARD_RAM_FLOOR floors RAM avail alone (the teardown must not run entirely
# from a swapfile). WARN_AVAIL is the non-halting paging warn on RAM avail alone.
MEMGUARD_ENABLED: bool = _bool("MEMGUARD_ENABLED", True)
MEMGUARD_WARN_RSS_MB: float = _float("MEMGUARD_WARN_RSS_MB", 400.0)
MEMGUARD_HALT_RSS_MB: float = _float("MEMGUARD_HALT_RSS_MB", 700.0)
MEMGUARD_MIN_AVAIL_MB: float = _float("MEMGUARD_MIN_AVAIL_MB", 256.0)
MEMGUARD_WARN_AVAIL_MB: float = _float("MEMGUARD_WARN_AVAIL_MB", 120.0)
MEMGUARD_HARD_RAM_FLOOR_MB: float = _float("MEMGUARD_HARD_RAM_FLOOR_MB", 80.0)
# /tmp is a RAM-backed tmpfs on this box, so files there consume the same memory. Warn only.
MEMGUARD_TMPFS_WARN_MB: float = _float("MEMGUARD_TMPFS_WARN_MB", 400.0)

# Tier-1 (irreplaceable) log backup. UNSET = NO BACKUP EXISTS, which is the status quo and is
# reported as a PROBLEM by opswatch rather than silently accepted. `PMB_BACKUP_BUCKET` is the
# older name and still works so an already-installed unit keeps going.
PMB_BACKUP_DEST: str = _optional("PMB_BACKUP_DEST") or _optional("PMB_BACKUP_BUCKET")
# Object-storage credentials for bucket backup destinations. Unset = the CLI tool's own defaults.
PMB_B2_CREDENTIALS_FILE: str = _optional("PMB_B2_CREDENTIALS_FILE")
PMB_B2_ENDPOINT_URL: str = _optional("PMB_B2_ENDPOINT_URL")
PMB_B2_REGION: str = _optional("PMB_B2_REGION")
# A backup older than this is stale. 26h ⇒ a daily timer may miss one run before complaining.
BACKUP_MAX_AGE_H: float = _float("BACKUP_MAX_AGE_H", 26.0)

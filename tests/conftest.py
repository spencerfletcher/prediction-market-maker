"""Sandbox every operational rail for the public suite.

The module defaults are ABSOLUTE paths under the repo root (a relative operational path silently
reads a different file under another cwd), so a test's `chdir` does not sandbox them. Redirect them
per test, and blank every webhook so a developer's local `.env` can never post from a test.
"""
from pathlib import Path

import pytest

from bot.core import alert_health, config, fill_replay, heartbeat, holds, maker_state, run_manifest
from bot.core import tape_paths, teardown_cert, venue_backoff, venue_budget
from bot.poly_us import maker, maker_schema


@pytest.fixture(autouse=True)
def _sandbox_operational_files(tmp_path_factory, monkeypatch):
    root = tmp_path_factory.mktemp("ops")
    monkeypatch.chdir(root)      # cwd-relative defaults (`logs/...`) land here, never in the checkout
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[1]))   # subprocess tests still find `bot`
    ah, hb, ms = str(root / "alert_health.json"), str(root / "heartbeat"), str(root / "maker_state.json")
    monkeypatch.setattr(config, "ALERT_HEALTH_FILE", ah, raising=False)
    monkeypatch.setattr(config, "HEARTBEAT_DIR", hb, raising=False)
    monkeypatch.setattr(config, "MAKER_STATE_FILE", ms, raising=False)
    monkeypatch.setattr(config, "KILL_SWITCH_FILE", str(root / "pause.json"), raising=False)
    monkeypatch.setattr(alert_health, "DEFAULT_PATH", ah)
    monkeypatch.setattr(heartbeat, "DEFAULT_DIR", hb)
    monkeypatch.setattr(maker_state, "DEFAULT_PATH", ms)
    monkeypatch.setattr(venue_budget, "STATE_DIR", str(root))
    monkeypatch.setattr(venue_backoff, "LATCH_PATH", str(root / "venue_backoff.json"))
    monkeypatch.setattr(holds, "HOLDS_DIR", str(root / "holds"))
    monkeypatch.setattr(teardown_cert, "DEFAULT_PATH", str(root / "teardown_certifications.jsonl"))
    # The maker's tapes: `maker` resolves its own imported copies at call time, `maker_schema`
    # owns the originals, so both spellings land on the same sandbox file.
    for attr, name in (("DEFAULT_QUOTE_CSV", "quotes"), ("DEFAULT_CYCLE_CSV", "cycles"),
                       ("DEFAULT_FILL_CSV", "fills"), ("DEFAULT_TTL_CSV", "ttl"),
                       ("DEFAULT_ADVEXIT_CSV", "advexit"), ("DEFAULT_ORDERS_CSV", "orders"),
                       ("DEFAULT_AUDIT_SHADOW_CSV", "audit_shadow")):
        for mod in (maker, maker_schema):
            monkeypatch.setattr(mod, attr, str(root / f"poly_live_mm_{name}.csv"))
    fills, runs = str(root / "poly_live_mm_fills.csv"), str(root / "poly_live_mm_runs.csv")
    slate, settings = str(root / "hot_slate_changes.csv"), str(root / "hot_settings_changes.csv")
    monkeypatch.setattr(maker, "HOT_SLATE_CHANGES_CSV", slate)
    monkeypatch.setattr(maker, "HOT_SETTINGS_CHANGES_CSV", settings)
    monkeypatch.setattr(maker, "CLOCK_GUARD_FILE", str(root / "gamestate_latest.json"))
    monkeypatch.setattr(tape_paths, "HOT_SETTINGS_CHANGES_CSV", settings)
    monkeypatch.setattr(run_manifest, "DEFAULT_PATH", runs)
    monkeypatch.setattr(fill_replay, "HOT_SLATE_CHANGES", slate)
    monkeypatch.setattr(fill_replay, "DEFAULT_FILLS", fills)
    for name in dir(config):
        if name.startswith("DISCORD_") and name.endswith("_WEBHOOK_URL"):
            monkeypatch.setattr(config, name, "", raising=False)

"""Tests for the dashboard's data logic (dashboard/app.py).

Streamlit, Altair and the Databricks connector are replaced with mocks, so these
tests need no browser, no network and no credentials.
"""

import importlib.util
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

APP_FILE = Path(__file__).resolve().parents[1] / "dashboard" / "app.py"
NOW = datetime.now(timezone.utc).replace(microsecond=0)
TODAY = NOW.date()


@pytest.fixture(scope="module")
def app():
    with pytest.MonkeyPatch.context() as patch:
        for name in ("streamlit", "altair", "databricks", "databricks.sql"):
            patch.setitem(sys.modules, name, MagicMock())
        spec = importlib.util.spec_from_file_location("dashboard_app", APP_FILE)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


# ---------------------------------------------------------------------------
# Sample data shaped like the query results
# ---------------------------------------------------------------------------

def make_price_rows(days_ago_newest=1, days=3):
    rows = []
    for i in range(days):
        trade_date = TODAY - timedelta(days=days_ago_newest + (days - 1 - i))
        rows.append(("AAPL", trade_date, 200.0 + i, None if i == 0 else 0.01,
                     None, None, None, 1_000_000 + i, None))
    return pd.DataFrame(rows, columns=[
        "ticker", "trade_date", "close", "daily_return", "sma_20", "sma_50",
        "volatility_20d", "volume", "volume_avg_20d"])


def make_log_rows():
    return pd.DataFrame(
        [
            ("batch_a", "bronze", 48, 48, 0, NOW - timedelta(minutes=30), NOW - timedelta(minutes=17), "SUCCESS"),
            ("run_b", "silver", 11460, 11460, 0, NOW - timedelta(minutes=16), NOW - timedelta(minutes=15, seconds=30), "SUCCESS"),
            ("run_c", "gold", 11460, 1080, 0, NOW - timedelta(minutes=14), NOW - timedelta(minutes=13, seconds=30), "SUCCESS"),
            ("batch_a", "bronze", 48, 48, 0, NOW - timedelta(minutes=5), NOW - timedelta(minutes=4), "SUCCESS"),
        ],
        columns=["run_id", "stage", "rows_in", "rows_out", "rows_rejected",
                 "started_at", "ended_at", "status"],
    )


def make_watermark(duplicate=False):
    rows = [("AAPL", TODAY, NOW), ("MSFT", TODAY, NOW)]
    if duplicate:
        rows.append(("AAPL", TODAY, NOW))
    return pd.DataFrame(rows, columns=["ticker", "last_successful_trade_date", "last_run_timestamp"])


# ---------------------------------------------------------------------------
# Formatting and freshness
# ---------------------------------------------------------------------------

def test_formatters_handle_missing_values(app):
    assert app.pct(0.0123) == "1.23%"
    assert app.pct(float("nan")) == "n/a"
    assert app.usd(1234.5) == "$1,234.50"
    assert app.usd(None) == "n/a"
    assert app.signed_pct(0.01) == "+1.00%"
    assert app.signed_pct(-0.025) == "-2.50%"
    assert app.signed_pct(float("nan")) is None


def test_freshness_limit_is_inclusive(app):
    assert app.freshness(TODAY - timedelta(days=5), TODAY) == (5, True)
    assert app.freshness(TODAY - timedelta(days=6), TODAY) == (6, False)


# ---------------------------------------------------------------------------
# Data preparation
# ---------------------------------------------------------------------------

def test_prepare_prices_parses_dates_and_numbers(app):
    prepared = app.prepare_prices(make_price_rows())
    assert str(prepared["trade_date"].dtype).startswith("datetime64")
    assert prepared["close"].dtype.kind == "f"
    assert prepared["sma_50"].isna().all()


def test_prepare_run_log_adds_duration_and_naive_timestamps(app):
    prepared = app.prepare_run_log(make_log_rows())
    assert prepared["started_at"].dt.tz is None
    assert prepared.loc[0, "duration_min"] == pytest.approx(13.0)


def test_prepare_run_log_accepts_an_empty_table(app):
    empty = app.prepare_run_log(make_log_rows().iloc[0:0])
    assert empty.empty
    assert "duration_min" in empty.columns


def test_latest_run_per_stage_picks_the_most_recent_start(app):
    latest = app.latest_run_per_stage(app.prepare_run_log(make_log_rows()))
    assert set(latest) == {"bronze", "silver", "gold"}
    assert latest["bronze"].duration_min == pytest.approx(1.0)  # the later bronze run


def test_describe_run_formats_duration_and_rows(app):
    latest = app.latest_run_per_stage(app.prepare_run_log(make_log_rows()))
    assert app.describe_run(latest["gold"]) == "0.5 min · 1,080 rows"


# ---------------------------------------------------------------------------
# The pipeline-health tab
# ---------------------------------------------------------------------------

def render_health(app, days_ago_newest=1, log=None, watermark=None):
    streamlit = app.st
    streamlit.reset_mock()
    streamlit.columns.side_effect = lambda n: [MagicMock() for _ in range(n)]
    prices = app.prepare_prices(make_price_rows(days_ago_newest))
    run_log = app.prepare_run_log(make_log_rows() if log is None else log)
    app.render_health(prices, run_log, make_watermark() if watermark is None else watermark)
    return streamlit


def test_fresh_data_shows_a_success_banner(app):
    streamlit = render_health(app, days_ago_newest=1)
    assert streamlit.success.called
    assert not streamlit.error.called
    assert not streamlit.warning.called


def test_stale_data_shows_an_error_banner(app):
    streamlit = render_health(app, days_ago_newest=10)
    assert streamlit.error.called
    assert "stale" in streamlit.error.call_args[0][0].lower()


def test_duplicate_watermark_rows_raise_a_warning(app):
    streamlit = render_health(app, watermark=make_watermark(duplicate=True))
    assert streamlit.warning.called
    assert "one row per ticker" in streamlit.warning.call_args[0][0]


def test_empty_run_log_is_handled(app):
    streamlit = render_health(app, log=make_log_rows().iloc[0:0])
    assert streamlit.info.called
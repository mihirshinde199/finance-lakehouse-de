"""Checks on the Gold aggregates (notebooks/03_silver_to_gold.py).

The aggregates run in PySpark inside Databricks, so these tests read the
notebook source. They pin down the metric definitions, the write strategy and
the agreement with the data dictionary.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "notebooks" / "03_silver_to_gold.py").read_text(encoding="utf-8")
DICTIONARY = (ROOT / "docs" / "data_dictionary.md").read_text(encoding="utf-8")
README = (ROOT / "README.md").read_text(encoding="utf-8")

GOLD_DAILY_COLUMNS = [
    "ticker", "trade_date", "close", "daily_return", "sma_20", "sma_50",
    "volatility_20d", "volume", "volume_avg_20d", "gold_updated_at",
]
GOLD_PERFORMANCE_COLUMNS = [
    "ticker", "as_of_date", "cumulative_return_ytd", "max_drawdown",
    "avg_daily_volume_20d", "last_updated",
]


# ---------------------------------------------------------------------------
# Rolling metrics
# ---------------------------------------------------------------------------

def test_rolling_windows_cover_20_and_50_rows_including_the_current_one():
    assert re.search(r"roll_window_20\s*=\s*\(\s*Window[^\n]*rowsBetween\(-19, 0\)", SOURCE)
    assert re.search(r"roll_window_50\s*=\s*\(\s*Window[^\n]*rowsBetween\(-49, 0\)", SOURCE)


def test_moving_averages_use_the_close_price():
    assert '.withColumn("sma_20", F.avg("close").over(roll_window_20))' in SOURCE
    assert '.withColumn("sma_50", F.avg("close").over(roll_window_50))' in SOURCE


def test_volatility_is_the_deviation_of_daily_returns_over_20_rows():
    assert '.withColumn("volatility_20d", F.stddev("daily_return").over(roll_window_20))' in SOURCE


def test_volume_average_covers_20_rows():
    assert '.withColumn("volume_avg_20d", F.avg("volume").over(roll_window_20))' in SOURCE


def test_metrics_are_computed_over_full_history_before_the_window_is_sliced():
    """Slicing first would give the oldest rows of the window truncated averages."""
    assert SOURCE.index('.withColumn("sma_50"') < SOURCE.index(
        'F.col("recency_rank") <= GOLD_LOOKBACK_TRADING_DAYS'
    )


# ---------------------------------------------------------------------------
# Write strategy
# ---------------------------------------------------------------------------

def test_daily_summary_window_is_90_trading_days_as_documented():
    assert re.search(r"GOLD_LOOKBACK_TRADING_DAYS\s*=\s*90\b", SOURCE)
    assert "90 trading days" in README
    assert "90 trading days" in DICTIONARY


def test_daily_summary_replaces_its_window_with_a_merge_delete():
    """Delta rejects DELETE ... WHERE (a, b) IN (subquery)."""
    merge = SOURCE[SOURCE.index("MERGE INTO {GOLD_DAILY_TABLE}"):]
    assert "WHEN MATCHED THEN DELETE" in merge
    assert not re.search(r"WHERE\s*\(\s*\w+\s*,\s*\w+\s*\)\s*IN", SOURCE)


def test_performance_snapshot_is_keyed_on_ticker_and_date():
    merge = SOURCE[SOURCE.index("MERGE INTO {GOLD_PERFORMANCE_TABLE}"):]
    assert "target.ticker = source.ticker AND target.as_of_date = source.as_of_date" in merge


# ---------------------------------------------------------------------------
# Performance metrics
# ---------------------------------------------------------------------------

def test_ytd_return_compounds_daily_returns():
    assert 'F.exp(F.sum(F.log("growth_factor"))' in SOURCE
    assert 'F.year("trade_date") == current_year' in SOURCE


def test_max_drawdown_is_the_worst_decline_from_a_running_peak():
    assert 'F.min("drawdown").alias("max_drawdown")' in SOURCE
    assert "(F.col(\"cumulative_growth\") - F.col(\"running_peak\")) / F.col(\"running_peak\")" in SOURCE


# ---------------------------------------------------------------------------
# Documentation
# ---------------------------------------------------------------------------

def test_every_gold_column_is_in_the_data_dictionary():
    for column in GOLD_DAILY_COLUMNS + GOLD_PERFORMANCE_COLUMNS:
        assert f"`{column}`" in DICTIONARY, f"{column} is missing from the data dictionary"


def test_every_daily_column_is_written_by_the_notebook():
    for column in GOLD_DAILY_COLUMNS:
        assert f'"{column}"' in SOURCE, f"{column} is not selected by the notebook"
"""Checks on the Silver transformation (notebooks/02_bronze_to_silver.py).

The transformation runs in PySpark inside Databricks, so these tests read the
notebook source and pin down the behaviour the pipeline depends on. The
validation rules themselves are covered in test_dq_rules.py.
"""

import re
from pathlib import Path

NOTEBOOK = Path(__file__).resolve().parents[1] / "notebooks" / "02_bronze_to_silver.py"
SOURCE = NOTEBOOK.read_text(encoding="utf-8")


def test_ticker_is_trimmed_and_upper_cased():
    assert 'F.upper(F.trim(F.col("ticker")))' in SOURCE


def test_duplicates_keep_the_latest_ingested_copy():
    window = re.search(
        r'Window\.partitionBy\("ticker", "trade_date"\)\.orderBy\(\s*'
        r'F\.col\("ingestion_timestamp"\)\.desc\(\)\s*\)',
        SOURCE,
    )
    assert window, "dedup must partition by the business key and order by newest load"
    assert "row_number().over(dedup_window)" in SOURCE


def test_deduplication_happens_before_the_merge():
    """Delta MERGE fails when the source side has duplicate keys."""
    assert SOURCE.index("row_number()") < SOURCE.index("MERGE INTO {SILVER_CLEAN_TABLE}")


def test_clean_table_is_merged_on_the_business_key():
    merge = SOURCE[SOURCE.index("MERGE INTO {SILVER_CLEAN_TABLE}"):]
    assert "target.ticker = source.ticker AND target.trade_date = source.trade_date" in merge
    assert "WHEN MATCHED THEN UPDATE SET *" in merge
    assert "WHEN NOT MATCHED THEN INSERT *" in merge


def test_daily_return_compares_with_the_previous_close_of_the_same_ticker():
    assert 'Window.partitionBy("ticker").orderBy("trade_date")' in SOURCE
    assert 'F.lag("close").over(return_window)' in SOURCE


def test_daily_return_is_not_computed_from_a_missing_or_zero_close():
    assert 'F.col("prev_close").isNotNull()' in SOURCE
    assert 'F.col("prev_close") != 0' in SOURCE


def test_batch_gate_fails_the_run_above_the_threshold():
    assert re.search(
        r"if rejected_pct > DQ_FAILURE_THRESHOLD_PCT:\s*\n\s*raise ValueError", SOURCE
    )


def test_rejected_rows_are_merged_with_null_safe_keys_not_appended():
    assert "MERGE INTO {SILVER_REJECTED_TABLE}" in SOURCE
    assert SOURCE.count("<=>") >= 2  # ticker and trade_date can be NULL in a rejected row
    assert '.mode("append")' not in SOURCE
"""Regression guards on the Databricks notebooks.

The transformations run inside Databricks, so these tests read the notebook
source. Each one pins down a bug that actually happened while building the
pipeline, so it cannot quietly come back.
"""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOKS = {
    "bronze": ROOT / "notebooks" / "01_bronze_load.py",
    "silver": ROOT / "notebooks" / "02_bronze_to_silver.py",
    "gold": ROOT / "notebooks" / "03_silver_to_gold.py",
}


def source(stage):
    return NOTEBOOKS[stage].read_text(encoding="utf-8")


def read(path):
    return path.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# Run log: every notebook logs once per run (it used to log twice)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("stage", ["bronze", "silver", "gold"])
def test_notebook_logs_its_run_exactly_once(stage):
    text = source(stage)
    assert text.count("INSERT INTO control.pipeline_run_log") == 1
    assert f"'{stage}'" in text


# ---------------------------------------------------------------------------
# Bronze
# ---------------------------------------------------------------------------

def test_bronze_requires_a_batch_id_parameter():
    """A hard-coded batch once reloaded old data for six weeks while the DAG stayed green."""
    text = source("bronze")
    assert 'dbutils.widgets.get("batch_id")' in text
    assert re.search(r"if not BATCH_ID:\s*\n\s*raise ValueError", text)
    assert not re.search(r"^BATCH_ID\s*=\s*[\"']", text, flags=re.MULTILINE)


def test_bronze_uses_unity_catalog_file_metadata():
    text = source("bronze")
    assert "_metadata.file_path" in text
    assert "input_file_name" not in text  # unsupported on Unity Catalog compute


def test_bronze_advances_the_watermark_only_after_the_write():
    text = source("bronze")
    write = text.index('.saveAsTable("bronze.stock_prices_raw")')
    merge = text.index("MERGE INTO control.ingestion_watermark")
    assert write < merge


# ---------------------------------------------------------------------------
# Silver
# ---------------------------------------------------------------------------

def test_silver_deduplicates_before_it_merges():
    text = source("silver")
    assert text.index("row_number()") < text.index("MERGE INTO {SILVER_CLEAN_TABLE}")


def test_silver_merges_on_the_business_key():
    text = source("silver")
    clean_merge = text[text.index("MERGE INTO {SILVER_CLEAN_TABLE}"):]
    assert "target.ticker = source.ticker AND target.trade_date = source.trade_date" in clean_merge


def test_silver_quarantine_is_merged_with_null_safe_keys_not_appended():
    text = source("silver")
    assert "MERGE INTO {SILVER_REJECTED_TABLE}" in text
    assert text.count("<=>") >= 2  # ticker and trade_date can be NULL in a rejected row
    assert '.mode("append")' not in text


# ---------------------------------------------------------------------------
# Gold
# ---------------------------------------------------------------------------

def test_gold_replaces_its_window_with_a_merge_delete():
    """Delta rejects DELETE ... WHERE (a, b) IN (subquery)."""
    text = source("gold")
    assert "WHEN MATCHED THEN DELETE" in text
    assert not re.search(r"WHERE\s*\(\s*\w+\s*,\s*\w+\s*\)\s*IN", text)


def test_gold_window_is_ninety_trading_days_as_documented():
    assert re.search(r"GOLD_LOOKBACK_TRADING_DAYS\s*=\s*90\b", source("gold"))
    assert "90 trading days" in read(ROOT / "README.md")
    assert "90 trading days" in read(ROOT / "docs" / "data_dictionary.md")


# ---------------------------------------------------------------------------
# Secrets
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("stage", ["bronze", "silver", "gold"])
def test_no_credentials_in_notebooks(stage):
    assert not re.search(r"dapi[0-9a-f]{16,}", source(stage))
"""Regression guards that apply to the Bronze notebook and to all notebooks.

The transformations run inside Databricks, so these tests read the notebook
source. Each one pins down a bug that actually happened while building the
pipeline, so it cannot quietly come back. The Silver and Gold specifics are in
test_silver_transforms.py and test_gold_aggregates.py.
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


# ---------------------------------------------------------------------------
# All notebooks
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("stage", ["bronze", "silver", "gold"])
def test_notebook_logs_its_run_exactly_once(stage):
    """The run log used to get two rows per run."""
    text = source(stage)
    assert text.count("INSERT INTO control.pipeline_run_log") == 1
    assert f"'{stage}'" in text


@pytest.mark.parametrize("stage", ["bronze", "silver", "gold"])
def test_no_credentials_in_notebooks(stage):
    assert not re.search(r"dapi[0-9a-f]{16,}", source(stage))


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
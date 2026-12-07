"""The Silver validation rules, checked against the notebook and the documentation.

The rules run in PySpark inside a Databricks notebook, so these tests read the
notebook source. They fail when a rule is added, removed or reordered without
the data dictionary being updated, and the other way round.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "notebooks" / "02_bronze_to_silver.py"
DICTIONARY = ROOT / "docs" / "data_dictionary.md"
README = ROOT / "README.md"

EXPECTED_RULES = [
    "invalid_trade_date",
    "missing_ticker",
    "missing_close_price",
    "high_less_than_low",
    "high_less_than_open",
    "high_less_than_close",
    "low_greater_than_open",
    "low_greater_than_close",
]


def read(path):
    return path.read_text(encoding="utf-8")


def test_notebook_applies_the_documented_rules_in_order():
    codes = re.findall(r'when\([^\n]*,\s*"([a-z_]+)"\)', read(NOTEBOOK))
    assert codes == EXPECTED_RULES


def test_data_dictionary_lists_the_same_rules_in_the_same_order():
    documented = re.findall(
        r"^\|\s*\d+\s*\|\s*`([a-z_]+)`", read(DICTIONARY), flags=re.MULTILINE
    )
    assert documented == EXPECTED_RULES


def test_rejection_threshold_is_five_percent_in_code_and_docs():
    assert re.search(r"DQ_FAILURE_THRESHOLD_PCT\s*=\s*5(\.0)?\b", read(NOTEBOOK))
    assert "more than 5%" in read(DICTIONARY)
    assert "more than 5%" in read(README)


def test_negative_volume_is_nulled_not_rejected():
    source = read(NOTEBOOK)
    assert re.search(r'F\.col\("volume"\)\s*<\s*0', source)
    assert "negative" in read(DICTIONARY).lower()
    assert "negative_volume" not in source  # it is not a rejection reason
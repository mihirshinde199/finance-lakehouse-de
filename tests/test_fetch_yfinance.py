"""Unit tests for the ingestion script (src/ingestion/fetch_yfinance.py).

No network and no Databricks connection: yfinance and the SQL connector are
replaced with fakes.
"""

from datetime import date, datetime, timedelta
from unittest.mock import MagicMock

import pandas as pd
import pytest

from src.ingestion import fetch_yfinance as fy

START = "2023-01-01"
ENV_NAMES = ("DATABRICKS_SERVER_HOSTNAME", "DATABRICKS_HTTP_PATH", "DATABRICKS_TOKEN")


# ---------------------------------------------------------------------------
# compute_date_range: how far back each ticker is fetched
# ---------------------------------------------------------------------------

def test_new_ticker_gets_full_history():
    before = date.today()
    start, end = fy.compute_date_range("AAPL", {}, START, 5)
    after = date.today()
    assert start == date(2023, 1, 1)
    assert before <= end <= after


def test_ticker_with_null_watermark_gets_full_history():
    start, _ = fy.compute_date_range("AAPL", {"AAPL": None}, START, 5)
    assert start == date(2023, 1, 1)


def test_another_tickers_watermark_does_not_leak():
    watermark = {"MSFT": date(2026, 10, 16)}
    start, _ = fy.compute_date_range("AAPL", watermark, START, 5)
    assert start == date(2023, 1, 1)


@pytest.mark.parametrize("trailing_days", [0, 5, 10])
def test_existing_ticker_restarts_before_the_watermark(trailing_days):
    watermark = {"AAPL": date(2026, 10, 16)}
    start, _ = fy.compute_date_range("AAPL", watermark, START, trailing_days)
    assert start == date(2026, 10, 16) - timedelta(days=trailing_days)


def test_datetime_watermark_is_treated_as_a_date():
    watermark = {"AAPL": datetime(2026, 10, 16, 12, 30)}
    start, _ = fy.compute_date_range("AAPL", watermark, START, 5)
    assert start == date(2026, 10, 11)


# ---------------------------------------------------------------------------
# load_env: credentials come from the environment, never from the code
# ---------------------------------------------------------------------------

@pytest.fixture
def clean_env(monkeypatch):
    monkeypatch.setattr(fy, "load_dotenv", lambda *args, **kwargs: None)
    for name in ENV_NAMES:
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


def test_load_env_reports_every_missing_setting(clean_env):
    with pytest.raises(EnvironmentError) as error:
        fy.load_env()
    for name in ENV_NAMES:
        assert name in str(error.value)


def test_load_env_reports_only_the_missing_setting(clean_env):
    clean_env.setenv("DATABRICKS_SERVER_HOSTNAME", "host")
    clean_env.setenv("DATABRICKS_TOKEN", "token")
    with pytest.raises(EnvironmentError) as error:
        fy.load_env()
    assert "DATABRICKS_HTTP_PATH" in str(error.value)
    assert "DATABRICKS_SERVER_HOSTNAME" not in str(error.value)
    assert "DATABRICKS_TOKEN" not in str(error.value)


def test_load_env_returns_the_three_values(clean_env):
    clean_env.setenv("DATABRICKS_SERVER_HOSTNAME", "host")
    clean_env.setenv("DATABRICKS_HTTP_PATH", "/sql/path")
    clean_env.setenv("DATABRICKS_TOKEN", "token")
    assert fy.load_env() == ("host", "/sql/path", "token")


# ---------------------------------------------------------------------------
# read_watermark: the fetch task reads the watermark and never writes it
# ---------------------------------------------------------------------------

def fake_databricks(rows):
    """A stand-in for sql.connect(...) that returns the given rows."""
    cursor = MagicMock()
    cursor.fetchall.return_value = rows
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    connect = MagicMock()
    connect.return_value.__enter__.return_value = connection
    return connect, cursor


def test_read_watermark_maps_tickers_to_dates(monkeypatch):
    connect, _ = fake_databricks([("AAPL", date(2026, 10, 16)), ("GOOGL", None)])
    monkeypatch.setattr(fy.sql, "connect", connect)
    result = fy.read_watermark("host", "path", "token")
    assert result == {"AAPL": date(2026, 10, 16), "GOOGL": None}


def test_read_watermark_connects_with_the_given_credentials(monkeypatch):
    connect, _ = fake_databricks([])
    monkeypatch.setattr(fy.sql, "connect", connect)
    fy.read_watermark("host", "/path", "token")
    connect.assert_called_once_with(
        server_hostname="host", http_path="/path", access_token="token"
    )


def test_read_watermark_only_reads(monkeypatch):
    connect, cursor = fake_databricks([])
    monkeypatch.setattr(fy.sql, "connect", connect)
    fy.read_watermark("host", "path", "token")
    query = cursor.execute.call_args[0][0].strip().upper()
    assert query.startswith("SELECT")
    assert "CONTROL.INGESTION_WATERMARK" in query
    for verb in ("INSERT", "UPDATE", "DELETE", "MERGE"):
        assert verb not in query


# ---------------------------------------------------------------------------
# fetch_ticker_data: what lands in the CSV that Bronze reads
# ---------------------------------------------------------------------------

def price_frame(multiindex):
    index = pd.DatetimeIndex(["2026-10-15", "2026-10-16"], name="Date")
    frame = pd.DataFrame(
        {
            "Open": [1.0, 2.0],
            "High": [1.5, 2.5],
            "Low": [0.5, 1.5],
            "Close": [1.2, 2.2],
            "Adj Close": [1.1, 2.1],
            "Volume": [100, 200],
        },
        index=index,
    )
    if multiindex:
        frame.columns = pd.MultiIndex.from_product(
            [frame.columns, ["AAPL"]], names=["Price", "Ticker"]
        )
    return frame


def patch_download(monkeypatch, frame):
    calls = {}

    def fake_download(ticker, **kwargs):
        calls["ticker"] = ticker
        calls.update(kwargs)
        return frame

    monkeypatch.setattr(fy.yf, "download", fake_download)
    return calls


@pytest.mark.parametrize("multiindex", [False, True])
def test_fetch_returns_flat_columns_plus_ticker_and_timestamp(monkeypatch, multiindex):
    patch_download(monkeypatch, price_frame(multiindex))
    result = fy.fetch_ticker_data("AAPL", date(2026, 10, 15), date(2026, 10, 16))
    assert list(result.columns) == [
        "Date", "Open", "High", "Low", "Close", "Adj Close", "Volume",
        "ticker", "ingestion_timestamp",
    ]
    assert (result["ticker"] == "AAPL").all()
    assert len(result) == 2


def test_csv_has_a_single_header_row_even_with_multiindex_columns(monkeypatch, tmp_path):
    """Regression: a two-row CSV header once landed a bogus row with a NULL ticker."""
    patch_download(monkeypatch, price_frame(multiindex=True))
    result = fy.fetch_ticker_data("AAPL", date(2026, 10, 15), date(2026, 10, 16))
    path = tmp_path / "AAPL.csv"
    result.to_csv(path, index=False)
    lines = path.read_text(encoding="utf-8").splitlines()
    assert lines[0].startswith("Date,Open,High,Low,Close")
    assert lines[1].startswith("2026-10-15,")
    assert len(lines) == 3


def test_empty_download_returns_an_empty_frame(monkeypatch):
    patch_download(monkeypatch, pd.DataFrame())
    result = fy.fetch_ticker_data("AAPL", date(2026, 10, 15), date(2026, 10, 16))
    assert result.empty


def test_download_includes_the_end_date_and_keeps_adj_close_separate(monkeypatch):
    calls = patch_download(monkeypatch, price_frame(multiindex=False))
    fy.fetch_ticker_data("AAPL", date(2026, 10, 11), date(2026, 10, 16))
    assert calls["start"] == "2026-10-11"
    assert calls["end"] == "2026-10-17"  # yfinance treats the end date as exclusive
    assert calls["auto_adjust"] is False


# ---------------------------------------------------------------------------
# tickers.yaml
# ---------------------------------------------------------------------------

def test_ticker_config_is_well_formed():
    config = fy.load_config()
    tickers = config["tickers"]
    assert tickers, "the ticker basket is empty"
    assert len(tickers) == len(set(tickers)), "duplicate tickers"
    assert all(t == t.strip().upper() for t in tickers)
    settings = config["config"]
    datetime.strptime(settings["history_start_date"], "%Y-%m-%d")
    assert int(settings["trailing_refetch_days"]) >= 0
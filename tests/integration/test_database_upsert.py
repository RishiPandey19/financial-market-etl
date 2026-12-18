from __future__ import annotations

import os
from datetime import date

import pandas as pd
import pytest
from sqlalchemy import text

from market_etl.database import create_tables, get_engine, market_prices, load_market_prices
from market_etl.demo import DEFAULT_FIXTURE, load_demo_payload
from market_etl.replay import replay_archive
from market_etl.transform import transform_alpha_vantage_daily
from market_etl.validate import validate_market_prices


pytestmark = pytest.mark.integration


def test_upsert_prevents_duplicate_ticker_trading_date_records() -> None:
    if os.getenv("RUN_INTEGRATION_TESTS", "false").lower() != "true":
        pytest.skip("Set RUN_INTEGRATION_TESTS=true and DATABASE_URL to run integration tests.")

    engine = get_engine(os.environ["DATABASE_URL"])
    if engine.url.database != "market_data_test":
        pytest.fail("Integration tests require the dedicated market_data_test database.")
    create_tables(engine)

    frame = pd.DataFrame(
        [
            {
                "ticker": "AAPL",
                "trading_date": pd.Timestamp("2024-01-02"),
                "open": 187.15,
                "high": 188.44,
                "low": 183.89,
                "close": 185.64,
                "adjusted_close": 185.64,
                "volume": 82488700,
                "daily_return": None,
                "moving_average_7d": 185.64,
                "moving_average_30d": 185.64,
                "source": "alpha_vantage",
                "raw_file_path": None,
            }
        ]
    )
    validated = validate_market_prices(frame)

    with engine.begin() as connection:
        connection.execute(market_prices.delete().where(market_prices.c.ticker == "AAPL"))

    load_market_prices(engine, validated)
    updated = validated.copy()
    updated.loc[0, "close"] = 186.0
    updated.loc[0, "adjusted_close"] = 186.0
    load_market_prices(engine, updated)

    with engine.begin() as connection:
        count = connection.execute(
            text("SELECT COUNT(*) FROM market_prices WHERE ticker = 'AAPL' AND trading_date = '2024-01-02'")
        ).scalar_one()
        close = connection.execute(
            text("SELECT close FROM market_prices WHERE ticker = 'AAPL' AND trading_date = '2024-01-02'")
        ).scalar_one()

    assert count == 1
    assert float(close) == 186.0


def test_overlapping_batch_preserves_metrics_and_propagates_correction() -> None:
    if os.getenv("RUN_INTEGRATION_TESTS", "false").lower() != "true":
        pytest.skip("Set RUN_INTEGRATION_TESTS=true and DATABASE_URL to run integration tests.")
    engine = get_engine(os.environ["DATABASE_URL"])
    if engine.url.database != "market_data_test":
        pytest.fail("Integration tests require the dedicated market_data_test database.")
    create_tables(engine)
    ticker = "HISTTEST"
    batch = validate_market_prices(transform_alpha_vantage_daily(ticker, load_demo_payload()))

    def snapshot():
        with engine.connect() as connection:
            return connection.execute(text("""
                SELECT trading_date, close, daily_return, moving_average_7d, moving_average_30d
                FROM market_prices WHERE ticker = :ticker ORDER BY trading_date
            """), {"ticker": ticker}).all()

    with engine.begin() as connection:
        connection.execute(market_prices.delete().where(market_prices.c.ticker == ticker))
    load_market_prices(engine, batch)
    original = snapshot()
    assert len(original) == 5
    load_market_prices(engine, batch.iloc[[2]])
    assert snapshot() == original

    corrected = batch.iloc[[2]].copy()
    corrected.loc[:, ["close", "adjusted_close"]] = corrected["close"].iloc[0] - 0.01
    load_market_prices(engine, corrected)
    result = snapshot()
    assert len(result) == len(original)
    assert result[2].close < original[2].close
    assert result[3].daily_return != original[3].daily_return
    assert result[4].moving_average_30d < original[4].moving_average_30d


def test_replay_loads_archive_twice_without_duplicate_rows() -> None:
    if os.getenv("RUN_INTEGRATION_TESTS", "false").lower() != "true":
        pytest.skip("Set RUN_INTEGRATION_TESTS=true and DATABASE_URL to run integration tests.")
    engine = get_engine(os.environ["DATABASE_URL"])
    if engine.url.database != "market_data_test":
        pytest.fail("Integration tests require the dedicated market_data_test database.")
    create_tables(engine)
    with engine.begin() as connection:
        connection.execute(market_prices.delete().where(market_prices.c.ticker == "AAPL"))
    for _ in range(2):
        assert replay_archive(DEFAULT_FIXTURE, "AAPL", date(2024, 1, 8)) == 5
    with engine.connect() as connection:
        rows = connection.execute(text(
            "SELECT raw_file_path FROM market_prices WHERE ticker = 'AAPL'"
        )).scalars().all()
    assert rows == [str(DEFAULT_FIXTURE)] * 5

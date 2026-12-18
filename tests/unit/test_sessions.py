from datetime import date

import pandas as pd
import pytest

from market_etl.sessions import is_trading_session, require_fresh_prices


def test_xnys_skips_weekday_holiday_and_keeps_early_close():
    assert not is_trading_session(date(2024, 7, 4))
    assert is_trading_session(date(2024, 7, 3))


def test_freshness_requires_latest_date_to_match_session():
    expected = date(2024, 7, 5)
    frame = pd.DataFrame({"trading_date": pd.to_datetime(["2024-07-03"])})
    with pytest.raises(ValueError, match="expected latest trading date"):
        require_fresh_prices(frame, "AAPL", expected)
    frame.loc[0, "trading_date"] = pd.Timestamp(expected)
    require_fresh_prices(frame, "AAPL", expected)

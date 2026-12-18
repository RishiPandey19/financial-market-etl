from datetime import date, datetime
from zoneinfo import ZoneInfo

import exchange_calendars as calendars
import pandas as pd


MARKET_TZ = ZoneInfo("America/New_York")


def market_date() -> date:
    return datetime.now(MARKET_TZ).date()


def is_trading_session(day: date) -> bool:
    return calendars.get_calendar("XNYS").is_session(day.isoformat())


def require_fresh_prices(frame: pd.DataFrame, ticker: str, expected: date) -> None:
    latest = frame["trading_date"].max().date() if not frame.empty else None
    if latest != expected:
        raise ValueError(f"{ticker}: expected latest trading date {expected}, received {latest}")

from datetime import date

import pytest

from market_etl.demo import DEFAULT_FIXTURE
from market_etl.replay import replay_archive


@pytest.mark.parametrize(
    ("ticker", "session", "message"),
    [
        ("MSFT", date(2024, 1, 8), "Archive symbol"),
        ("AAPL", date(2024, 1, 9), "expected latest trading date"),
        ("AAPL", date(2024, 1, 7), "not an XNYS session"),
    ],
)
def test_replay_rejects_mismatched_archive_before_loading(monkeypatch, ticker, session, message):
    def unexpected_connection(*args, **kwargs):
        pytest.fail("Invalid replay attempted to connect to PostgreSQL")

    monkeypatch.setattr("market_etl.replay.get_engine", unexpected_connection)
    with pytest.raises(ValueError, match=message):
        replay_archive(DEFAULT_FIXTURE, ticker, session)

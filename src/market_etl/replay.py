import argparse
import json
from datetime import date
from pathlib import Path

from market_etl.config import PROJECT_ROOT, load_settings
from market_etl.database import create_tables, get_engine, load_market_prices
from market_etl.logging_config import configure_logging
from market_etl.sessions import is_trading_session, require_fresh_prices
from market_etl.transform import transform_alpha_vantage_daily
from market_etl.validate import validate_market_prices


def replay_archive(archive: Path, ticker: str, expected_session: date) -> int:
    archive = (PROJECT_ROOT / archive).resolve()
    if not archive.is_relative_to(PROJECT_ROOT):
        raise ValueError("Replay archive must be inside the project directory.")
    ticker = ticker.strip().upper()
    if not is_trading_session(expected_session):
        raise ValueError(f"{expected_session} is not an XNYS session.")

    payload = json.loads(archive.read_text(encoding="utf-8"))
    if payload.get("Meta Data", {}).get("2. Symbol", "").upper() != ticker:
        raise ValueError(f"Archive symbol does not match {ticker}.")
    frame = validate_market_prices(transform_alpha_vantage_daily(ticker, payload, archive))
    require_fresh_prices(frame, ticker, expected_session)

    settings = load_settings(require_api_key=False)
    logger = configure_logging(settings.log_dir)
    engine = get_engine(settings.database_url)
    try:
        create_tables(engine)
        affected = load_market_prices(engine, frame)
    finally:
        engine.dispose()
    logger.info("Replay ticker=%s session=%s archive=%s affected_rows=%s",
                ticker, expected_session, archive, affected)
    return affected


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay a saved Alpha Vantage daily JSON response.")
    parser.add_argument("archive", type=Path, help="Archive path inside the project")
    parser.add_argument("--ticker", required=True)
    parser.add_argument("--expected-session", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    replay_archive(args.archive, args.ticker, args.expected_session)


if __name__ == "__main__":
    main()

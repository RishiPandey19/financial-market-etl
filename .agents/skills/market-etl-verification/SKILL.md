---
name: market-etl-verification
description: Maintain and verify this project's trading-session gates, overlap calculations, and PostgreSQL integration tests.
---

# Verify Market ETL Changes

- Use XNYS session dates in New York time. Test a weekday holiday, an early-close session, and a stale provider response. A freshness failure must prevent curated writes for that ticker.
- For overlapping price batches, use stored observations as context and give incoming data precedence on identical ticker/date keys. Keep preceding context out of the write set and recompute subsequent rows whose windows may include a correction.
- Run `make test-unit` and `make test-integration`. Integration tests must use the dedicated `market_data_test` database. Check stable row counts, unchanged metrics on an identical overlap, and changed metrics downstream of a corrected price.
- Update the README and interview walkthrough when changing scheduling assumptions, metric windows, or the database test setup. Keep live API credentials out of test fixtures and CI.

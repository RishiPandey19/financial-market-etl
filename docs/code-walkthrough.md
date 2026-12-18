# Financial Market ETL: Code Walkthrough for Technical Interviews

This guide explains every meaningful line or small line group in the project. Blank lines and repeated data values are omitted because they only improve readability. Read the files in the order shown below: configuration, extraction, transformation, validation, loading, orchestration, scheduling, infrastructure, and tests.

## 1. The 30-second architecture answer

> The project is a batch ETL pipeline. Airflow starts it at 5:00 PM Pacific on weekdays. For each configured ticker, it requests daily OHLCV data from Alpha Vantage, saves the untouched JSON for auditability, converts the response into a typed pandas DataFrame, calculates returns and moving averages, validates structural and business rules with Pandera, and performs a PostgreSQL upsert through SQLAlchemy. The unique ticker-and-date constraint makes reruns idempotent. Docker Compose supplies reproducible PostgreSQL and Airflow services, while pytest covers the stages independently and verifies the real upsert behavior in an integration test.

## 2. `src/market_etl/config.py`: configuration and secrets

- **Line 1:** `from __future__ import annotations` postpones evaluation of type annotations. This keeps modern type hints usable without runtime import complications.
- **Lines 3-7:** Import operating-system environment access, immutable data classes, filesystem paths, and `.env` loading.
- **Line 10:** Finds the project root relative to this file. `config.py` is under `src/market_etl`, so moving up two parent directories reaches the repository root.
- **Line 11:** Defines the default five-stock universe once instead of duplicating it throughout the code.
- **Lines 14-18:** `_split_tickers` converts a comma-separated environment value into a normalized immutable tuple. Missing or blank input falls back to the defaults; whitespace is removed and symbols are uppercased.
- **Lines 21-25:** `_resolve_project_path` keeps relative data and log paths anchored inside the project. Absolute paths remain supported for containers and deliberate deployments.
- **Lines 28-39:** `Settings` is an immutable typed configuration object. `frozen=True` prevents accidental changes after startup. Its fields hold API, database, filesystem, retry, and timeout settings.
- **Line 42:** `require_api_key` lets the production pipeline require a credential while demo mode can run from a local fixture without one.
- **Line 43:** Loads only the project-root `.env`, making behavior independent of the shell's current directory.
- **Lines 45-47:** Reads and trims the API key, then fails early with an actionable message if a live run lacks it.
- **Lines 49-66:** Builds one `Settings` instance. Every value can be overridden by an environment variable, while sensible local defaults keep setup small.
- **Lines 51-54:** The API URL is configurable so tests or a future provider-compatible proxy can replace the real endpoint.
- **Line 55:** `compact` is the free Alpha Vantage default and normally returns the latest observations.
- **Line 56:** Parses the configured ticker universe.
- **Lines 57-60:** Uses SQLAlchemy's PostgreSQL URL format. In the real `.env`, port `5433` maps to the container's internal `5432` to avoid conflicts with a local PostgreSQL installation.
- **Lines 61-62:** Resolves raw-data and log directories consistently.
- **Lines 63-65:** Converts environment strings to numeric retry settings at the application boundary.
- **Lines 68-69:** Rejects unsupported output sizes before making a network request.
- **Line 71:** Returns the validated immutable configuration.

**Interview point:** Secrets are injected at runtime through `.env`, which is ignored by Git. Configuration is centralized, validated early, and separated from business logic.

## 3. `src/market_etl/extract.py`: API access, retries, and raw retention

- **Lines 3-10:** Import JSON serialization, sleeping for backoff, typed records, UTC timestamps, paths, generic JSON values, and HTTP support.
- **Lines 13-14:** Defines a provider-specific exception so callers receive a meaningful ETL error instead of unrelated low-level errors.
- **Lines 17-24:** `ExtractedPayload` packages the returned JSON with lineage metadata: ticker, request time, HTTP status, saved file, and provider. Immutability protects the extraction result.
- **Lines 27-35:** Alpha Vantage can return HTTP 200 even when the body represents an error or rate limit. This function treats `Error Message`, `Information`, `Note`, and a missing daily series as failures.
- **Lines 38-49:** The extractor uses keyword-only arguments, making a call with many operational parameters difficult to mix up. An optional session enables dependency injection in tests.
- **Line 50:** States the function's two responsibilities: request the data and preserve the raw response.
- **Line 51:** Normalizes symbols before sending or storing them.
- **Line 52:** Reuses a supplied HTTP client in tests; otherwise creates a real `requests.Session`.
- **Lines 53-58:** Builds query parameters separately from the URL. `requests` performs safe URL encoding, and the API key never appears in source code.
- **Line 54:** Uses Alpha Vantage's free `TIME_SERIES_DAILY` endpoint.
- **Line 60:** Retains the final underlying exception so Python can chain it to the higher-level failure.
- **Line 61:** Attempts the request from 1 through the configured maximum, inclusive.
- **Line 62:** Captures a timezone-aware UTC request timestamp for globally unambiguous lineage.
- **Lines 64-65:** Makes a bounded HTTP request and converts non-success HTTP statuses into exceptions.
- **Line 66:** Decodes JSON; invalid JSON raises `ValueError` and enters the retry path.
- **Line 67:** Detects provider errors hidden inside successful HTTP responses.
- **Line 68:** Saves valid raw JSON before transformation, preserving evidence even if a later stage fails.
- **Lines 69-75:** Returns both the business payload and operational metadata as one object.
- **Line 76:** Retries network errors, invalid JSON, and provider-level transient messages through one controlled path.
- **Lines 77-79:** Saves the cause and stops sleeping after the final attempt.
- **Line 80:** Calculates exponential delays: base, 2x base, 4x base, and so on.
- **Line 81:** Waits before retrying. In production, adding random jitter would prevent many workers from retrying simultaneously.
- **Line 83:** Raises one clear terminal error while retaining the original cause with `from last_error`.
- **Lines 86-92:** Creates a directory per uppercase ticker, creates missing parents safely, generates a UTC timestamped filename, writes readable deterministic JSON, and returns its path.

**Interview point:** Retrying every failure forever would hide permanent errors. This implementation uses a finite retry budget, timeout, exponential backoff, and a final failed task so Airflow can surface the incident.

## 4. `src/market_etl/transform.py`: normalization and feature engineering

- **Lines 3-6:** Import typed paths/data and pandas.
- **Line 9:** Names the provider's top-level response key once, reducing typo risk.
- **Lines 12-16:** Searches a tuple of possible provider field names and raises a precise error if none exists. This supports both free daily payloads (`5. volume`) and the older adjusted shape (`6. volume`).
- **Lines 19-23:** Accepts one ticker, its decoded payload, and optional lineage path; returns a DataFrame.
- **Lines 24-25:** Fails immediately if the expected time series is absent.
- **Line 27:** Initializes typed normalized rows before building the DataFrame.
- **Line 28:** Iterates through Alpha Vantage's date-keyed mapping.
- **Line 29:** Converts the provider's numeric string to a float.
- **Line 30:** Uses adjusted close when present; otherwise mirrors close because the free endpoint does not provide split/dividend adjustment.
- **Line 31:** Accepts either possible volume key and converts the whole-number string to an integer.
- **Lines 32-45:** Creates one normalized record per ticker/date.
- **Line 34:** Enforces uppercase symbols.
- **Line 35:** Converts date text to pandas datetime for ordering, calculations, and validation.
- **Lines 36-41:** Convert OHLCV strings into numeric values.
- **Lines 42-43:** Add source and raw-file lineage to every derived row.
- **Line 47:** Converts normalized records into a tabular DataFrame.
- **Lines 48-49:** Returns an empty result safely instead of running calculations against missing columns.
- **Line 51:** Sorts oldest to newest before time-series calculations. Alpha Vantage usually returns newest first, so this step is essential for correct returns and rolling windows.
- **Line 52:** Calculates percentage change within each ticker: `(current / previous) - 1`. The first row is null because no prior observation exists.
- **Lines 53-58:** Computes a seven-observation rolling mean. `min_periods=1` supplies a value during the initial warm-up period, and `reset_index` aligns the grouped rolling result with the original rows.
- **Lines 59-64:** Performs the same operation over 30 observations.
- **Lines 66-82:** Returns columns in an explicit contract order. This prevents provider fields or accidental temporary columns from leaking downstream.

**Interview point:** These are seven- and thirty-trading-observation averages, not literal calendar-day averages. A production finance system might name them `ma_7_sessions` and use adjusted prices from a licensed provider.

## 5. `src/market_etl/validate.py`: data-quality gate

- **Lines 3-8:** Import pandas and Pandera. The fallback supports Pandera releases that exposed the API from a different module path.
- **Line 11:** Documents the common price fields. It is currently descriptive and could be removed or used by future checks.
- **Lines 14-41:** Define the DataFrame contract declaratively.
- **Line 16:** Tickers must be non-null uppercase symbols of 1-10 letters or periods.
- **Line 17:** Trading dates must be valid non-null datetimes.
- **Lines 18-22:** Every price must be a positive float.
- **Line 23:** Volume must be a nonnegative integer.
- **Line 24:** Daily return may be null because the first time-series observation has no previous close.
- **Lines 25-26:** Rolling averages must be positive and present.
- **Line 27:** Restricts lineage to the expected provider.
- **Line 28:** Permits a missing raw path for in-memory tests, although live runs supply one.
- **Line 31:** Verifies that a day's high is not below its low.
- **Line 32:** Verifies high is at least both open and close.
- **Line 33:** Verifies low is at most both open and close.
- **Lines 34-37:** Rejects duplicate ticker/date rows within one incoming batch.
- **Line 39:** Coerces compatible values to expected types, making the boundary forgiving about representation but strict about meaning.
- **Line 40:** Rejects unexpected columns, preventing silent schema drift.
- **Lines 44-45:** Runs all checks with `lazy=True`, collecting all validation failures in one report instead of stopping at the first.

**Interview point:** Pandera protects the application boundary before bad data reaches storage; PostgreSQL constraints independently protect the database if another writer bypasses Python. This is defense in depth.

## 6. `src/market_etl/database.py`: schema, transactions, and idempotent loading

- **Lines 3-8:** Import datetime/path/value types and pandas. `Iterable` is currently unused and can be removed.
- **Lines 9-26:** Import SQLAlchemy schema types, functions, PostgreSQL JSON/upsert support, and the typed engine.
- **Line 29:** Creates a metadata registry containing both table definitions.
- **Lines 31-45:** Define `raw_api_responses`, which indexes retained files rather than duplicating the entire payload in the database.
- **Line 36:** Uses an auto-incrementing 64-bit primary key suitable for long-running ingestion.
- **Lines 37-43:** Store provider, ticker, timezone-aware request time, HTTP status, file path, flexible JSON metadata, and database creation time.
- **Line 44:** Adds an index for common lineage queries by ticker and request time.
- **Lines 47-69:** Define the curated `market_prices` table.
- **Lines 50-52:** Use a surrogate primary key while keeping ticker/date as the business key.
- **Lines 53-61:** Use fixed-precision PostgreSQL numerics for reproducible financial storage and a 64-bit integer for volume.
- **Lines 62-64:** Preserve source lineage and server-generated ingestion time.
- **Line 65:** Enforces one record per ticker and trading date. This is also the conflict target for upserts.
- **Lines 66-67:** Add database-level high/low and volume rules.
- **Line 68:** Speeds ticker/date filters and ordered time-series access.
- **Lines 72-73:** Creates an engine. `pool_pre_ping=True` checks stale pooled connections before use; `future=True` requests SQLAlchemy 2-style behavior.
- **Lines 76-77:** Creates missing tables idempotently from metadata.
- **Lines 80-89:** Declare the raw-response metadata insert interface.
- **Lines 90-97:** Normalize the row, including uppercase ticker, string path, and a non-null JSON object.
- **Lines 98-99:** `engine.begin()` starts a transaction, commits on success, and rolls back on exception.
- **Lines 102-104:** Empty input is a valid no-op.
- **Line 106:** Converts pandas-specific values to database-compatible Python values.
- **Line 107:** Builds a PostgreSQL multi-row insert.
- **Lines 108-112:** Dynamically maps mutable columns to PostgreSQL's `EXCLUDED` values, which represent the newly attempted row. Identity and business-key columns are intentionally not updated.
- **Line 113:** Refreshes ingestion time when an existing observation is updated.
- **Lines 115-118:** On the named unique constraint, update the existing row instead of inserting a duplicate.
- **Lines 120-122:** Execute atomically and return the driver's affected-row count.
- **Lines 125-138:** Convert a DataFrame into database records.
- **Line 127:** Produces a list of row dictionaries that SQLAlchemy can bind safely.
- **Lines 128-130:** Converts pandas timestamps to plain dates for the PostgreSQL `DATE` column.
- **Lines 132-135:** Converts pandas `NaN` to Python `None`, which becomes SQL `NULL`.
- **Line 137:** Adds each cleaned record to the batch.

**Interview point:** Idempotency means the same logical input can be processed repeatedly without creating extra logical rows. The database unique constraint is the guarantee; `ON CONFLICT DO UPDATE` defines useful rerun behavior.

## 7. `src/market_etl/pipeline.py`: orchestration and failure semantics

- **Lines 3-11:** Import CLI support and each ETL stage through its public function.
- **Line 14:** The coordinator optionally accepts ticker/output overrides and returns per-ticker affected counts, making it callable from CLI, Airflow, or tests.
- **Line 15:** Live execution requires the API key.
- **Lines 16-18:** Configure observability, connect to PostgreSQL, and ensure tables exist.
- **Lines 20-21:** Resolve runtime arguments over configured defaults and normalize tickers.
- **Line 23:** Log the run's input parameters without logging the API key.
- **Lines 25-26:** Track successes and failures separately.
- **Line 28:** Processes tickers sequentially. This is simple and respects a low free-tier rate limit; Airflow task mapping would be a scaling option.
- **Lines 29-39:** Extract one ticker using all centralized operational settings.
- **Lines 40-48:** Record raw-file lineage after successful extraction.
- **Line 49:** Normalize types and calculate metrics.
- **Line 50:** Apply the data-quality gate.
- **Line 51:** Atomically insert or update curated records.
- **Lines 52-53:** Record and log the ticker result.
- **Lines 54-56:** Catch any stage failure so remaining tickers still get a chance to run, retain the error, and log the full stack trace.
- **Lines 58-59:** Fail the overall run after all tickers finish if any failed. This gives partial progress while still making Airflow mark the task unsuccessful.
- **Lines 61-62:** Log and return the success summary.
- **Lines 65-69:** Define a small command-line interface with constrained output-size choices.
- **Lines 72-75:** Parse a comma-separated CLI override and invoke the same coordinator Airflow uses.
- **Lines 78-79:** Run `main` only when executed as a module, not when imported by tests or Airflow.

**Important nuance:** Raw metadata and curated prices use separate transactions. If validation fails, the raw response remains traceable, which is useful for debugging. The entire multi-ticker run is not one atomic transaction; successful tickers remain loaded when another fails.

## 8. `src/market_etl/demo.py`: offline, deterministic demonstration

- **Lines 3-14:** Import CLI/JSON/time/path tools and reuse the production configuration, storage, transformation, validation, and loading functions.
- **Line 17:** Points to a committed five-row fixture.
- **Lines 20-21:** Reads and parses the fixture using explicit UTF-8 encoding.
- **Line 24:** Exposes demo execution as a function with overridable fixture and ticker.
- **Line 25:** Loads settings without requiring an API key.
- **Lines 26-28:** Uses the same logging and PostgreSQL setup as production.
- **Lines 30-32:** Load the fixture, generate a UTC request time, and preserve a raw copy just like live extraction.
- **Lines 34-42:** Write synthetic HTTP metadata and mark it clearly as demo lineage.
- **Lines 44-46:** Run the exact production transform, quality gate, and upsert.
- **Lines 48-49:** Log and return a machine-readable summary.
- **Lines 52-56:** Support optional CLI fixture and ticker overrides.
- **Lines 59-66:** Execute and print a concise human-readable result only when called directly.

**Interview point:** Demo mode removes API availability and rate limits from a presentation without creating a second fake pipeline. It substitutes only the source and reuses all downstream production logic.

## 9. `src/market_etl/logging_config.py`: operational visibility

- **Lines 3-5:** Import logging, rotating files, and paths.
- **Lines 8-9:** Create the project-local log directory if necessary.
- **Lines 10-12:** Use one named INFO-level logger and prevent duplicate emission through the root logger.
- **Lines 14-15:** Avoid adding duplicate handlers if configuration runs multiple times in one process.
- **Line 17:** Standardize timestamp, severity, logger, and message fields.
- **Lines 19-21:** Send logs to the console for local execution, Docker, and Airflow capture.
- **Lines 23-29:** Also write locally, rotating at 5 MB and retaining five backups to bound disk use.
- **Line 31:** Return the configured logger.

## 10. `airflow/dags/financial_market_etl_dag.py`: scheduling

- **Lines 3-8:** Import a start date, timezone handling, TaskFlow decorators, and the reusable pipeline function.
- **Line 11:** Defines Pacific time explicitly, so daylight-saving transitions are handled by timezone rules.
- **Lines 14-22:** Configure the DAG.
- **Line 15:** Gives Airflow a stable identifier.
- **Line 17:** Supplies a timezone-aware scheduling boundary; it does not backfill from this date because catchup is disabled.
- **Line 18:** Cron means minute 0, hour 17, every day-of-month, every month, Monday-Friday: 5:00 PM Pacific on weekdays.
- **Line 19:** Prevents Airflow from generating all missed historical scheduled runs when first enabled.
- **Line 20:** Prevents overlapping pipeline runs, protecting API quota and avoiding concurrent writes for the same batch.
- **Line 21:** Adds searchable UI labels.
- **Lines 23-28:** Define one Airflow task that calls the framework-independent pipeline.
- **Line 31:** Instantiates the DAG so Airflow discovers it.

**Holiday behavior:** The weekday cron can trigger on a holiday. The live coordinator checks the current New York date against XNYS and returns an empty success summary before connecting to PostgreSQL or fetching data. Early-close sessions remain eligible.

## 11. PostgreSQL schema and Docker infrastructure

### `db/init/00-create-databases.sql`

- **Line 1:** Creates a least-privilege application user. These are local development credentials, not production secrets.
- **Lines 3-4:** Separate Airflow's internal metadata database from business market data.
- **Line 6:** Switches initialization into the business database.
- **Lines 8-20:** Create the raw-response metadata table and lookup index.
- **Lines 22-44:** Create the curated table, uniqueness/data constraints, and time-series index. These mirror SQLAlchemy metadata so a fresh container is immediately usable while application startup remains idempotent.
- **Lines 46-47:** Grant the ETL account access to tables and generated ID sequences.

### `docker-compose.yml`

- **Lines 1-18:** Start PostgreSQL 16, map macOS port 5433 to container port 5432, persist the database in a named volume, run initialization SQL on first creation, and expose a readiness check.
- **Lines 20-59:** Build a one-time Airflow initializer that waits for healthy PostgreSQL, reads `.env`, migrates Airflow's schema, and creates a local admin account.
- **Lines 28-40:** Use a YAML anchor for environment shared by Airflow services. `LocalExecutor` allows local parallel task processes; examples are disabled; internal container hostnames use `postgres:5432`.
- **Lines 41-47:** Bind-mount source, DAGs, data, logs, and config so edits and outputs are visible on macOS. The host user ID avoids root-owned files.
- **Lines 61-80:** Start the Airflow web UI on port 8080 after initialization and health-check it.
- **Lines 82-94:** Start the scheduler with the same code/configuration.
- **Lines 96-97:** Declare persistent PostgreSQL storage.

### `Dockerfile`

- **Line 1:** Uses the official Airflow 2.10.5 image with Python 3.11.
- **Lines 3-4:** Keep versions available to construct the matching official constraint URL.
- **Line 6:** Copies only dependency metadata first, improving Docker layer caching.
- **Lines 7-8:** Installs project packages under Airflow's compatibility constraints.
- **Line 10:** Makes the source-layout package importable inside the image.

### `.env.example`, `.gitignore`, and `requirements.txt`

- `.env.example` documents every runtime setting but contains no real secret.
- `.gitignore` excludes the real `.env`, virtual environment, caches, generated raw data, logs, Airflow runtime files, and macOS metadata while retaining placeholder files.
- `requirements.txt` uses lower and upper bounds: lower bounds guarantee required features, while major-version caps reduce surprise breaking changes. Exact lock files would be preferable for production reproducibility.

## 12. Makefile and CI

### `Makefile`

- **Lines 1-4:** Define overridable Python and consistent virtual-environment paths.
- **Line 6:** Marks commands as actions rather than files.
- **Lines 8-11:** Create an isolated environment and install dependencies.
- **Lines 13-21:** Run all tests, only unit tests, or integration tests against Docker PostgreSQL.
- **Lines 23-27:** Start or stop only the database.
- **Lines 29-33:** Start PostgreSQL and run either the live or fixture-backed pipeline.
- **Lines 35-42:** Initialize, start, or stop the full Airflow stack while mapping the macOS user ID into containers.
- **Lines 44-46:** Remove only disposable Python test/cache artifacts.

### `.github/workflows/tests.yml`

- **Lines 1-5:** Run CI on every push and pull request.
- **Lines 7-19:** Create an Ubuntu job, check out the repository, install Python 3.11, and cache downloaded packages.
- The job installs dependencies, runs unit tests, and runs integration tests against an ephemeral PostgreSQL 16 service. Its health check waits for readiness, and GitHub passes the dynamically mapped port to the test step.

## 13. Tests: what each line proves

### `tests/unit/test_extract.py`

- **Lines 12-25:** Build a representative provider response entirely in memory.
- **Lines 28-38:** Replace a real HTTP response with a deterministic fake.
- **Lines 41-49:** Build a fake session that times out once and succeeds next, allowing retry behavior to be tested without sleeping or using the internet.
- **Lines 52-70:** Inject the flaky session, set backoff to zero, and prove there were two calls, ticker normalization occurred, and raw JSON was preserved.
- **Lines 73-89:** Prove an Alpha Vantage error body becomes `AlphaVantageError`, even though its fake HTTP status is 200.

### `tests/unit/test_transform.py`

- **Lines 6-27:** Supply intentionally reverse-ordered adjusted-style data.
- **Lines 30-42:** Supply the current free-endpoint shape where field 5 is volume.
- **Lines 45-52:** Prove chronological sorting, first-return null behavior, return arithmetic, and rolling-average arithmetic.
- **Lines 55-60:** Prove free payload compatibility and adjusted-close fallback.
- **Lines 63-69:** Prove malformed payloads fail explicitly.

### `tests/unit/test_validate.py`

- **Lines 10-29:** Create one known-valid normalized row.
- **Lines 32-34:** Prove the quality gate accepts it.
- **Lines 37-42:** Corrupt the high price and prove Pandera rejects the business-rule violation.

### `tests/unit/test_demo.py`

- **Lines 8-14:** Prove the committed fixture passes the real transformation and validation path and produces five AAPL rows.

### `tests/integration/test_database_upsert.py`

- **Line 13:** Marks the test as requiring external infrastructure.
- **Lines 16-18:** Skip by default so ordinary unit tests do not require Docker.
- **Lines 20-21:** Connect to a real configured PostgreSQL database and ensure schema availability.
- **Lines 23-42:** Construct and validate one market row.
- The suite checks that the database name is `market_data_test` before clearing fixed fixture tickers. The local Compose service and the CI service both provide that dedicated test database.
- **Lines 47-51:** Insert once, change close, and load the same business key again.
- **Lines 53-59:** Query the real database for count and updated value.
- **Lines 61-62:** Prove exactly one row remains and the second value won. This verifies both deduplication and update semantics.

## 14. Questions an interviewer may ask

### Why PostgreSQL instead of CSV?

PostgreSQL provides transactions, constraints, indexes, concurrent access, SQL analytics, and atomic upserts. CSV is useful as an export format but cannot reliably enforce one ticker/date row or coordinate multiple writers.

### Why both Pandera and database constraints?

Pandera gives rich batch-level error reports before loading. Database constraints protect the final system of record from every writer, including code that bypasses this pipeline. The overlap is intentional defense in depth.

### Why SQLAlchemy instead of pandas `to_sql`?

SQLAlchemy exposes PostgreSQL's `ON CONFLICT DO UPDATE`, explicit transactions, fixed schema types, named constraints, and reusable connection pooling. `to_sql` is convenient but does not express this upsert contract as clearly.

### Why save raw JSON?

Raw retention allows replay after transformation changes, investigation of provider/schema issues, lineage from curated rows to source evidence, and recovery without consuming API quota again.

### Is the pipeline fully atomic?

Each database operation is transactional, but the whole run is deliberately not one transaction. Raw metadata can remain after downstream failure, and successful tickers remain loaded if another fails. In a stricter all-or-nothing batch, staging tables and one final merge transaction would be appropriate.

### What are the main limitations?

- Free Alpha Vantage quotas and compact history limit scale and backfills.
- Live runs target the current New York market date. Historical replay and per-exchange calendar selection would require additional inputs.
- Tickers are processed sequentially.
- Raw files live on local disk rather than durable object storage such as S3.
- The Docker Compose credentials are development defaults.
- Rolling metrics use available stored and incoming observations. Missing sessions can still produce a partial or gapped window.
- The database migration story uses startup creation rather than versioned migrations such as Alembic.

### What would you change for production?

Use a licensed provider, durable raw storage, a secret manager, versioned migrations, quota-aware task mapping, and alerts for stale data or missing sessions.

## Follow the new code paths

1. In [`sessions.py`](../src/market_etl/sessions.py), `market_date()` converts wall-clock time to a New York date. `is_trading_session()` applies XNYS rules, and `require_fresh_prices()` compares the validated frame's maximum trading date to the expected date. In [`pipeline.py`](../src/market_etl/pipeline.py), the calendar gate runs before extraction and the freshness gate runs after raw archival and validation. This preserves debugging evidence when the provider returns a valid but stale payload. The date check does not prove completeness or validate intraday finalization.
2. In [`database.py`](../src/market_etl/database.py), `load_market_prices()` reads three ranges per ticker inside the write transaction. Earlier rows seed the window, rows inside the incoming span preserve stored observations, and later rows let historical corrections propagate. Concatenating stored rows first and keeping the last row per key gives incoming data precedence. [`add_price_metrics()`](../src/market_etl/transform.py) sorts and recomputes the merged series. The loader validates and upserts only dates from the incoming start onward. A 30-observation window needs at most 29 prices on either side. The affected-row count can include recalculated existing rows.
3. In [`test_database_upsert.py`](../tests/integration/test_database_upsert.py), the overlap test loads the fixture, reloads one middle date, then changes that date's close. The first replay leaves the price and metric snapshot identical. The correction changes the next return and a later rolling average while preserving the row count. The existing upsert test separately proves that a corrected close replaces the value for the same business key.

Earlier numbered references describe the original line layout. Use these function names to locate the current code.

[Exchange calendar session API](https://github.com/gerrymanoim/exchange_calendars#working-with-sessions) · [GitHub PostgreSQL service setup](https://docs.github.com/en/actions/tutorials/use-containerized-services/create-postgresql-service-containers)

## Historical replay walkthrough

1. `replay.py` parses a project-local archive, a ticker, and an explicit expected session. The date is historical, so the command can recover a past session without changing the scheduled path's current-date rule.
2. `replay_archive()` resolves the path, verifies the XNYS session, and checks the archived metadata symbol. It transforms and validates the payload, then compares its latest observation with the requested session. These checks happen before any database connection.
3. The command opens PostgreSQL and reuses `load_market_prices()`. The ticker/date upsert preserves logical row counts, and overlapping values take precedence, including corrections that change later windows. Existing archive paths remain available as lineage.
4. The unit tests cover a misplaced ticker, a stale archive, and a closed session. The PostgreSQL test replays the five-row fixture twice and checks the final count and archive reference. The overlap correction test separately shows how a changed price affects downstream metrics.

The tradeoff is explicit operator control. An archive can contain several months of prices, and replay upserts the entire archive. The operator picks a known-good version and verifies the affected dates using the README recovery runbook.

## 15. A five-minute interview walkthrough

1. Start with the 30-second architecture answer.
2. Open `pipeline.py` and trace lines 30, 49, 50, and 51: extract, transform, validate, load.
3. Open `extract.py` and explain provider-body errors, raw retention, finite retries, timeout, and exponential backoff.
4. Open `transform.py` and explain sorting before returns/rolling calculations and the free-endpoint compatibility fallback.
5. Open `validate.py` and distinguish schema checks from cross-column business rules.
6. Open `database.py` and explain the business key, unique constraint, `EXCLUDED` values, transaction scope, and idempotency.
7. Open the Airflow DAG and translate the cron expression aloud.
8. Finish with the integration test and two honest limitations plus production improvements.

## 16. Terms you should be able to define

- **ETL:** Extract from a source, transform into a useful model, and load into a destination.
- **DAG:** A directed acyclic graph of scheduled tasks and their dependencies.
- **Idempotency:** Reprocessing the same logical input leaves the same logical database state.
- **Upsert:** Insert a new row or update the existing row when a key conflicts.
- **Business key:** A real-world identifier, here `(ticker, trading_date)`.
- **Data lineage:** Metadata connecting a curated value to its origin and processing history.
- **Exponential backoff:** Increasing waits between retries to reduce pressure on an unhealthy dependency.
- **Schema drift:** An upstream source unexpectedly changing field names, types, or structure.
- **Transaction:** A database unit that commits completely or rolls back completely.
- **Rolling window:** A calculation over the current observation and a fixed number of preceding observations.
- **OHLCV:** Open, high, low, close, and volume.
- **UTC:** A timezone-neutral timestamp standard used for unambiguous system events.

The strongest interview posture is to explain not only what the code does, but where its guarantees stop. This project guarantees batch validation, per-operation transactions, and ticker/date uniqueness. It does not claim exchange-calendar awareness, unlimited historical coverage, or enterprise-scale distributed execution.

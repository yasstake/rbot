# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

# Update CLAUDE.md

This file should be updated periodically to reflect the current state of the project. If you make changes to the codebase, please update this file accordingly.

## Pull Request Reviews

After fixing something a pull request review or a failed CI check reported, always write a comment on the pull request, once the fix is pushed:

- Reply in the thread of an inline finding, and resolve the thread. Findings without a thread (the text of a review, CI failures) get one comment on the pull request that lists them
- Say in Japanese what was changed, with the commit hash and how it was tested. If a finding is not fixed, say why and leave its thread open
- Comments written by Claude end with `_🤖 Addressed by [Claude Code](https://claude.com/claude-code)_`

## Issues

- Open plan items live in GitHub Issues: one item per issue, with the background and what "done" means. `doc/` keeps the design. Progress is tracked in the issue, not in the plan documents
- A pull request that finishes an issue has `Closes #123` in its description, so that merging it into `main` closes the issue. Write `Refs #123` if work remains. Small fixes and dependency updates need no issue; remove the `Closes #` line of the template then
- Open an issue only for work that is likely to start soon. Later ideas stay in `doc/`
- The milestone `次のリリース` holds what must be done before the next release. Review the open issues at every release
- The repository is public: never describe a vulnerability in an issue
- Ask the user before opening or closing issues, unless they asked for it. Say in Japanese why an issue is closed

## Project Overview

rbot is a Python crypto trading bot framework written in Rust, designed for tick-based backtesting and live trading. The core architecture includes:

- **Exchange modules** (`exchanges/`) - Exchange-specific implementations. Binance, Bybit, Bitbank and Hyperliquid (market data and local history, see `manual/hyperliquid.md`) are built into the Python package; Bitflyer is a workspace member but not linked into `rbot`
- **Core library** (`modules/rbot_lib/`) - Common utilities, database, networking components
- **Session management** (`modules/rbot_session/`) - Trading session, order management, and Python interface
- **Market data** (`modules/rbot_market/`) - Market data handling and abstraction
- **Server components** (`modules/rbot_server/`) - Server functionality
- **DEX signing** (`modules/rbot_wallet/`) - EVM key, EIP-712 signing, nonces and Hyperliquid L1 action signing for DEX adapters (see `doc/dex-signing.md`)

The framework supports three execution modes: backtest, dry_run, and production, allowing bots to run without modification across different environments.

## Documentation

- `manual/` is for people who use rbot: Japanese, one topic per file, entry point `manual/README.md`. `01-` to `07-` are the tutorial and are read in order; `api/` lists classes and methods. A new page must be linked from the table of contents
- `doc/` is for people who develop rbot: design, plans, investigations, adapters, release. Files that the package or published pages need also stay there (`doc/pypi.md` is the PyPI page; `doc/ai-ticks.md` and `doc/order-lifecycle.md` only point to `manual/`, because the PyPI page of 0.5.1 links to them)
- Where to put a new document: if a user needs it to run something or to read a result, `manual/`; if only a reader of the source needs it, `doc/`. If both, split it and link. Do not repeat the same text in both
- Change `manual/` together with the behaviour: `manual/api/` when a public signature or default changes, `manual/backtest-concepts.md` when a fill rule changes, `manual/changes.md` for every change a user can notice. Features that are not released yet are listed in `manual/README.md` (対象の版)

## Recent Testing Activities

### Bitbank Market Data Download (2025-01-27)
Successfully tested Bitbank BTC/JPY market data download functionality:
- **Script**: `test/bitbank_test/download.py`
- **Data Range**: 2025-05-12 to 2025-06-17 (36 days total)
- **Archive Data**: 35 days (2025-05-12 to 2025-06-16)
- **Database Data**: 1 day (2025-06-16 to 2025-06-17)
- **Status**: ✅ Working correctly with proper data synchronization
- **Key Features Tested**:
  - Historical data download from Bitbank public API
  - Data archiving and database storage
  - Real-time data integration
  - Market object HTML representation

### Environment Setup Notes
- Virtual environment activation: `source .venv/bin/activate`
- Current rbot version: 0.6.0 (`Cargo.toml`)
- Database uses hybrid storage: Parquet for historical data, SQLite for recent data

## Build and Development Commands

### Rust Development
```bash
# Install into the local venv
.venv/bin/python3 -m pip install .

# Run offline tests (what CI runs; needs `pip install tqdm` for the progress bar tests)
cargo test --workspace

# Run tests that need a live exchange, API keys, or never finish (streams/servers)
cargo test --workspace -- --ignored
# Tests that place REAL orders on production also need RBOT_ALLOW_LIVE_ORDERS=1

# Build Python extension
maturin develop

# Build for release
maturin build --release
```

### Python Testing
```bash
# Run Python tests (uses pytest)
pytest test/

# Run specific test suite
pytest test/00_suite/

# Run with verbose output
pytest -v test/
```

### Environment Setup
- Exchange API keys are configured in `~/.rusty-bot/.env` file
- Database location can be overridden with `RBOT_DB_ROOT` environment variable
- API key is stored in `{EXCHANGE_NAME}_API_KEY`
- API secret is stored in `{EXCHANGE_NAME}_API_SECRET`
- `RBOT_PUBLIC_ONLY` (any value): the process reads no keys and refuses real orders, cancels and `real_run`. `public_only()` (`modules/rbot_lib/src/common/env.rs`) keeps it once seen, and `import rbot` calls it, so ask `public_only()` and never the variable. A new path to a real order must call `refuse_if_public_only` first. Tests that set the variable need a process of their own

## Architecture Notes

### Module Dependencies
- `rbot_lib` contains foundational components (database, networking, common utilities)
- `rbot_session` handles trading logic and Python bindings using PyO3
- Exchange modules (`exchanges/`) implement exchange-specific APIs and WebSocket handling
- The project uses a workspace structure with shared dependencies
- Every workspace member must be reachable from the root package, directly or through another member, as a dependency or dev-dependency (optional is not enough); otherwise the sdist drops it and release builds fail with `--locked`

### Key Components
- **Session**: Provides abstraction layer for market interaction, ordering, and data access
- **Market**: API and database wrapper for specific trading pairs per exchange
- **Runner**: Orchestrates session execution across different modes (back test / dry run / real run)
- **Multi-market back test**: `Runner.back_test_multi` (`modules/rbot_session/src/runner/multi.rs`, fill model in `session/simulation.rs`, see `manual/multi-market-backtest.md`). Agents get a dict of sessions. A `Session` without a `Simulation` must keep the `back_test` behaviour. The formulas of simulated fills are in `doc/fill-model.md`; keep it and the `back_test` docstring in line with them
- **When simulated orders count**: without a latency, orders wait in `dummy_q` only until the callback that sent them returns. The runners then call `Session::settle_orders` (`tell_orders` / `multi_settle` tell the agent). Never make them wait for a trade: quiet markets have none for minutes. One call must not settle what its own `on_update` sent. A change of these rules needs a new mark in `Session::describe_fills`, so that old runs are not compared with new ones
- **Multi-market dry run**: `Runner.dry_run_multi` (`runner/multi/live.rs`, see `manual/multi-market-dry-run.md`) feeds live trades from `MARKET_HUB.subscribe_markets` to the same callbacks and fill model as `back_test_multi` (`multi_trade` / `multi_clock` in `multi.rs`). Change shared behaviour there, not in one of the two sources. No real orders
- **Run records** (`manual/run-records.md`): `runner/record.rs` writes `meta` (first line) and `result` (last line) to the log of every session, in all run modes. `runner/run_info.py` (embedded) describes the agent: never record secrets, source text, exception messages or anything about the computer (OS, machine, user, full paths) there. It follows the imports of the agent's file (`own_files`) by reading source, and must never import a module to do so. `session/performance.rs` values open positions and must only measure. Never add a new `LogMessage` variant, because older versions cannot read such logs; add a field to `LogRecord`
- **Run history** (`python/rbot/runs.py`): owns `runs.sqlite` in the data root and counts tried settings. `Runner` calls `check_holdout` (before it opens a log file), `start` and `finish`. `finish` also pays the try of a study in the same transaction (`_study`). The built-in plans call `held_back` themselves, because their worker has its own data root. A failure there is a warning, except in `check_holdout`: a locked holdout, or a file that cannot be read, stops the back test. It also returns where the replay must stop, because `execute_time` counts from the first trade. Pass `record=False` for runs that are not the user's (`worker.py`)
- **Study** (`python/rbot/study.py`): explore / evaluate / locked holdout, proposals the user must approve, and the try limit. The AI may propose freely, but `run` and `final` need the user's yes. Keep the steps in `capabilities.py` (`IMPROVE_STRATEGY`) and `example_study.py` in line with it. `run` and `final` check and reserve (table `running`) in one write transaction; keep it so. An agent with `not_compared` values never counts as a repeat. Mask user text with `mask_secrets` before saving it (knows the keys of the environment and of `~/.rusty-bot/.env`, but reads no file under `RBOT_PUBLIC_ONLY`)
- A new top-level module in `python/rbot/` must be added to both lists in `scripts/check-release.py`, or release builds fail
- **UDP relay**: `Runner.start_proxy` multicasts live data to `client=True` processes on the loopback interface only (`modules/rbot_lib/src/net/udp.rs`). It serves order books on the fixed port 8080 from a thread (`BoardServer`, `modules/rbot_server`), which must be bound before the first trade is relayed, so that a second proxy fails. Trades (`BroadcastMessage`) and boards (HTTP headers) carry `production` and `source`; a receiver must refuse another environment instead of skipping it, and must not use a board of another `source` than the last trade applied to the `Session` (not the newest one in the queue, nor the one that triggers `on_clock`). `start_proxy` also sends a beat every second and a last one when it ends; `ProxyWatch` (`runner/proxy_watch.rs`) ends a `client=True` run after `proxy_timeout` seconds without either. The receiving thread counts these seconds (`ProxyStatus`): messages in the queue can be old, so they must not count as a sign of life. It also sends the `FeedState` of every market, which `market_adapter!` registers with `MARKET_HUB.add_feed`; an ended stream ends the run like a missing proxy, a reconnecting one must not
- **Board capture** (`doc/board-capture-design.md`): `capture_board` (`modules/rbot_market/src/capture.rs`) records the deepest public order book of an exchange (`BoardFeed`, one per adapter in `ws.rs`) with `CaptureWriter` (`modules/rbot_lib/src/db/capture.rs`). It must never create a market object or `OrderBook::new`: the first writes trades to the DB, the second replaces the book that `session.board` reads. A book is known only up to its `DepthRange`; later changes beyond it have holes. `_capture_board` of the exchange classes is private; the user's commands are in `python/rbot/ai/boards.py` (CLI only except `list_board_captures`: an AI must not record or delete. It may show `suggested_commands`, and the user decides). Only `capture_board` deletes expired captures, and only folders that hold nothing but its own files. `analyze_board` (`depth.py`) weights by time and returns null, never 0, for levels beyond the `DepthRange`
- **Order journal** (`session/journal.rs`, `recovery.rs`): every real order event rewrites `states`, so only open orders may stay in `Lifecycle.events`. `checkpoint` moves finished ones to the `finished` table (one row per order, never deleted) in the same transaction. Call `recall_finished(id)` before asking whether an order is known, or a late notice is counted twice; if it returns false, book nothing. A recalled order is not written again unless it changed: remove it from `recalled` where you change it. Raise `user_version` when an older rbot would misread the file
- **Logger**: Stores execution results in Polars DataFrames for analysis

### DEX support
- Plan: Hyperliquid perps first, then Aster. `exchanges/hyperliquid` has market data (phase 1) and local history (phase 2); orders come next on top of `rbot_wallet`
- `MarketImpl::async_download` skips archive / recent trades when an adapter declares them unsupported (not when unverified); Runner dry_run/real_run only needs them declared
- Without a public archive, archive days come from `market.archive_recorded()` (DB) or `HyperliquidMarket.import_node_fills()` (S3 node fill files); both go through `TradeArchive::write_local_day` (`modules/rbot_lib/src/db/archive/local.rs`)
- Hyperliquid catalog entries carry `price_sig_figs = 5`; `scripts/catalog/generate.py::hyperliquid_price_rule` derives `price_unit` from szDecimals
- DEX keys reuse `{EXCHANGE}_API_KEY` (account address) and `{EXCHANGE}_API_SECRET` (API wallet private key)
- `MarketConfig.price_sig_figs` limits significant figures of limit prices on top of `price_unit`

### AI / MCP
- `python/rbot/ai/` holds the `rbot-ai` CLI and stdio MCP server (see `manual/ai-mcp.md`)
- `get_capabilities` (`capabilities.py`) tells an AI what this install can do. Availability is probed from the real objects. Its text comes from the `Runner` docstrings (`runner.rs`) and `example_single.py` / `example_multi.py`, so update those with the behaviour. A new public `Runner` method must be added to `_features()` or `INTERNAL`, or `test_ai.py` fails
- The first paragraph of `INSTRUCTIONS` (`python/rbot/ai/__init__.py`) must stay within 512 characters and stand on its own, because clients may cut or hide the rest. It must name `rbot.Study` for improving a strategy, and the user's consent
- `YYYY-MM-DD` periods in `rbot-ai` include the `end` day (`history.interval`); microsecond integers (`to_us`, `end_time`) stay exclusive. A plan's `split` is the first evaluation day (`history.periods`). The `runs` table's `end` column holds the day after the last one
- `sync` and `index_history` cut a period that ends today down to finished UTC days (`history._finished`) and report the rest in `not_available`; every other tool rejects unfinished days. Usual publication times are in `venues.published_after`
- MCP tools only read. `test_stdio` calls all default ones and fails if any file changes; only `evaluate_strategy_plan`, which the user enables with `RBOT_AI_EVALUATE=1`, saves its result
- `get_storage_info` (`storage.py`) reports the data root, bytes per market and free disk space from file sizes only
- Every data tool carries `@notes_holdout` (`history.py`): the result gets `held_back_by_study` when the requested time touches a locked holdout. It must only tell, never refuse, because looking at all days is fine for anything but choosing a strategy. A new data tool needs it too
- Strategies are fixed code: `spot_breakout_v1` (`replay.py`) and `two_venue_spread_v1` (`arbitrage.py`, two markets on `back_test_multi`)
- `get_ohlcvv` and `query_trades` (`query.py`) aggregate verified daily Parquet files with Polars, one day at a time, and merge the daily rows; `query_trades` takes fixed groups and metrics only, never expressions or SQL. `rbot.ai.scan_trades` returns the same data as a LazyFrame for user Python; the older bar tools loop in Python. Both read through `history.py::_day_file`, which checks the file hash. Native modules a tool needs must be imported in `serve` before stdin is read (Windows can hang otherwise)
- `rbot-ai mcp_config [client]` prints client registration with this install's absolute path (`python/rbot/ai/setup.py`); it never edits client settings

### Data Storage
- Old Historical data stored in Parquet format (changed from SQLite in v0.4.0)
- Recent(with in a day) historical data is stored in SQLite
- Uses Polars for efficient data manipulation and analysis
- `session.ohlcv` is called at every clock, so its path in `modules/rbot_lib/src/db/tradedf.rs` must not scan or read files each time. `cached_archive` remembers which archive days are in the cache (reset it whenever archive files change; DB trades are read at every call), `mark_time_order` lets selections use a binary search, and `merge_bars` (`df.rs`) must return exactly what the Polars query below it returns
- `GapFiller` (`modules/rbot_market/src/gaps.rs`, see `doc/websocket-lifecycle.md`) stores what a market stream missed while it reconnected: real trades first, then `LogStatus::Virtual` trades from candles less what is stored, so that nothing counts twice. When real trades are added to a minute that already has virtual ones, make that minute again (`replace_virtual`), and a reply that ends before the stream was back proves nothing about the rest. Never publish them to `MARKET_HUB`. Table `stream_gaps` keeps what was filled
- Trades reach SQLite through a writer thread (`TradeSender`, `modules/rbot_lib/src/db/sqlite.rs`). After sending, await `flush()` before returning to the caller, so that the data can be read and write errors are reported

### HTTP and downloads
- All adapter HTTP goes through `modules/rbot_lib/src/net/http.rs`: one shared client, `HttpError` (status and reply; never the query, headers or request body, which carry signatures) and retries. Only reads are repeated: unsigned `rest_get`, `rest_query` (a POST that only reads), `check_exist` and `download_file`. `rest_post` / `rest_put` / `rest_delete` and signed GETs are sent once
- `python/rbot/ai/history.py` looks for `status: 404` in the error text to tell a missing file from a failed download
- `check_exist` returns false only for 404. `TradeArchive::download` goes on after a bad day and returns one `DayReport` per tried day; `market.download()` returns them and warns about days it did not get
- `Logger::open_log` renames an existing log instead of overwriting it, and a run fails if `log_file` cannot be opened

### Each market structure
Each market directory contains the files below;
- `market.rs` main file to provide `{ExchangeName} Market` object
- `message.rs` defines structs for REST and websocket data structure(JSON)
- `rest.rs` implements rest request for exchange according to each exchanges documentation.
- `ws.rs` implements realtime stream(public and private). Usually, its implement with WebSocket.


### Testing Structure
- Test files are organized in `test/` directory
- Exchange-specific tests in subdirectories (`binance_test/`, `bybit_test/`, etc.)
- Integration tests in `test/00_suite/`
- Tests of live runs publish to `MARKET_HUB` without a network and start with `in_own_process!()` (`runner.rs`), because they depend on time and another test can hold the GIL
- Offline Python checks run by CI in `test/offline/` (wheel, recovery, multi-market back test, run records and studies, AI/MCP, order book captures, new-exchange template)
- CI (`.github/workflows/offline-tests.yml`) runs `cargo test --workspace` and `cargo clippy --workspace --all-targets` (clippy errors fail, warnings pass)
- Manual testing notebooks in `test/manual/`


- Rust tests that touch a live exchange, need API keys, or never finish must carry `#[ignore = "<reason>"]` so `cargo test --workspace` stays green offline
- A test that places an order on a production exchange must also return early unless `RBOT_ALLOW_LIVE_ORDERS=1`

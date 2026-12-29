# Changelog

All notable changes to xemcore are recorded here. Versions match `Cargo.toml`.

## [0.2.3] - 2026-12-29

First public BETA release of xemcore 0.2.3.

### Added

- `xemcore` daemon, CLI and socket IPC, with commands for status, health, logs, config, API profiles, market data, strategies, backtests, positions, orders, trades, balance, PnL, reports, backups, kill switch and web/Telegram settings.
- Binance USD-M Futures REST client and WebSocket streams (market data and private user stream), including exchange info, account/position/order/trade/income endpoints.
- Credential profiles `DEMO`, `SIMULATED` and `REAL`. Keys are validated against Binance before saving, stored in a 0600 file, and withdrawal permission is rejected. Saving new REAL credentials disarms REAL.
- Strategy supervisor: Python child processes over a JSON-lines protocol, durable event journal with replay, heartbeat watchdog, execution timeout, memory/CPU limits via rlimits and optional cgroup v2, uid/gid drop, seccomp network filter shim (`xemcore __strategy-shim`), and `strategy install/list/validate/start/stop/reload/status/logs/remove/resume`.
- Python strategy SDK (`sdk/xemcore_sdk.py`) with callback and signal helpers, plus optional `sdk/indicators.py`.
- Risk engine: risk-per-trade sizing, leverage and margin mode validation, optional required stop-loss, minimum R:R, max positions, max exposure, max notional, daily loss and drawdown kill switch, max trade/account risk percentages and stale-data guard.
- Live execution and reconciliation: deterministic client order IDs, partial-fill handling, SL/TP protection orders, close state machine, periodic exchange reconciliation, persisted kill switch and REAL arm state.
- Backtest runner for candle and tick replay with a single global clock, warm-up data, funding, fees/slippage, intrabar SL/TP path, pause/resume/cancel, SQLite kline cache, JSON/CSV reports and report comparison.
- SQLite store with tables for key/value state, blobs, trades, klines, equity, backtest jobs/trades/curves and the event journal.
- Web dashboard (`assets/index.html`, `assets/login.html`) with `/healthz`, `/api/state`, `/api/live`, `/api/candles`, `/api/backtest`, `/api/history`, `/api/price`, optional login with signed session cookies, and IP allow list.
- Optional Telegram notifications and commands.
- English documentation (`README.md`, this changelog, `CONTRIBUTING.md`, `ROADMAP.md`, `SECURITY.md`, `CODE_OF_CONDUCT.md`) and MIT license.
- Community and CI setup: issue forms, pull request template, GitHub Discussions, area labels and a GitHub Actions workflow that builds and runs the test suite.

### Fixed

- Live execution: partial fills are booked when an order is cancelled or still working; incremental fill and close prices are derived from remaining notional; commission is booked once with an estimate for the remainder; BNB commission is no longer treated as USDT; realized PnL is passed only to the matching execution; terminal statuses include `PARTIALLY_FILLED`; stale cumulative averages no longer overwrite newer fills; fills without price remain `UNKNOWN`/`PENDING`; a failed database close write now fails the close; failed SL/TP updates are reported as failures.
- Reconciliation: every tracked order is queried, not only pending/unknown ones; external position reductions are booked as estimated trades; symbols with in-flight or closing operations are skipped; network calls no longer run under the engine lock; funding events older than the position are ignored; client IDs are matched against exchange and entry order IDs.
- Safety and parsing: hedge mode is rejected; malformed positions, balances and non-finite prices are rejected instead of coerced to zero; corrupt config exits with code 78; journal event deserialization failure is fail-closed; failed persistence rolls back the write transaction and rejects NaN; config and risk validation tightened.
- Strategy supervisor: live heartbeat ACKs now advance processed-event state, and `done` releases journal entries, preventing the execution-timeout watchdog from killing strategies after their first event.
- Market data: depth snapshot retry now backs off exponentially, preventing REST weight spikes and 429 flood during reconnect loops.

### Known limitations

- The backtest worker is not spawned as a separate process; backtests run on a thread inside the daemon. The global concurrency limit applies, but per-worker CPU/memory caps are not enforced.
- Missing executions found during reconciliation are flagged but not rebuilt from trade history; PnL for those (including native SL/TP closes) is estimated.
- Commission, PnL and funding of already closed positions are not reconciled, and estimated commission is not corrected when a later WebSocket event arrives.
- Events routed to a strategy that has not started yet can be dropped after being ACKed; persisted, delivered and processed states are not fully distinguished.
- Journal pruning after a failed ACK can leave a gap that blocks daemon startup.
- On order submit, two consecutive `NotFound` replies are treated as rejected.
- Some order/trade/income parsers outside positions and balances can still fall back to zero.
- Execution-ID retention/checkpointing and per-subprocess resource limits are not implemented.

See [FIX_REPORT.md](FIX_REPORT.md) for the detailed audit and [README.md](README.md) for setup and usage.

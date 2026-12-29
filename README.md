# xemcore

[![CI](https://github.com/mrtzzo/xemcore-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/mrtzzo/xemcore-rs/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Status: BETA.** xemcore 0.2.3 is usable for backtests, simulated accounts and armed REAL accounts, but config keys, APIs and the database layout can still change between releases.

xemcore is an open-source, self-hosted trading framework and engine for Binance USD-M Futures, written in Rust. It is built for developers who want to run their own algorithmic trading stack: backtesting, paper trading and live execution share one codebase. Strategies run as separate Python processes, and every signal goes through the same risk, execution, accounting and reconciliation code in all three modes. The repository contains the engine, daemon, CLI, web dashboard, SQLite storage and the Python strategy SDK. No trading strategies are bundled.

**Contributors wanted.** xemcore is developed in the open. If you want to help with the engine, backtester, dashboard, docs or tests, start with [ROADMAP.md](ROADMAP.md) and the issues labeled `good first issue` or `help wanted`, or say hello in [Discussions](https://github.com/mrtzzo/xemcore-rs/discussions).

## Screenshots

All screenshots use sample data from the built-in dashboard.

![Overview dashboard with equity curve, journal metrics and P&L calendar](docs/screenshots/overview.png)

**Overview.** The top strip shows the account mode, live Binance connection, REST latency and whether REAL trading is armed. Below it is the portfolio balance/equity curve with range buttons (24H, 7D, 30D, All), followed by cards for available wallet balance, realized PnL, unrealized PnL and win rate. The journal panel adds profit factor, expectancy, max drawdown, average holding time, streaks and largest win/loss. The P&L calendar groups results by day, the breakdown tables split performance by symbol, side and weekday, and the trades table lists closed trades with a link to the chart.

| Backtest jobs | Strategy supervisor |
| --- | --- |
| ![Backtest jobs table](docs/screenshots/backtests.png) | ![Strategy supervisor table](docs/screenshots/strategies.png) |

**Backtest tab.** Lists queued, running, paused and finished backtest jobs with net PnL, final balance, ROI, win rate, max drawdown, trade count and progress. Rows can be searched, filtered by status and sorted; clicking a row opens its trade list and report. Jobs are created and controlled from the CLI (`xemcore backtest ...`, `status`, `pause`, `resume`, `cancel`, `report`, `delete`).

**Strategies tab.** Shows every installed strategy with its account mode, process state, subscribed symbols and timeframes, heartbeat age, last analysis age, last signal, RSS, CPU usage and restart count. A red heartbeat or `stopped` state means the supervisor has lost contact or the strategy exited; details are in the strategy log.

| Open positions | Live market prices |
| --- | --- |
| ![Open positions table](docs/screenshots/positions.png) | ![Market prices table](docs/screenshots/markets.png) |

**Positions tab.** Lists open positions with strategy, mode, side, quantity, entry, mark, stop-loss, take-profit, leverage, margin, unrealized PnL and the accounting basis (`exact` from exchange fills or `estimated` from mark price). Clicking a position opens its market chart.

**Markets tab.** Shows the live public market hub for watched and subscribed symbols: last price, mark price, bid/ask, funding rate and the age of each stream. Clicking a row opens a candlestick chart; right-clicking creates a Telegram price alert.

| Signals and alerts | Login page |
| --- | --- |
| ![Signals and alerts audit table](docs/screenshots/signals.png) | ![Optional dashboard login page](docs/screenshots/login.png) |

**Signals and alerts.** Audit trail of strategy signals, risk rejections, order submissions, SL/TP changes, cancels and reconciliation events. Each row has an account, action, symbol, reason and OK/rejected flag, which makes it straightforward to see why an order was accepted or blocked.

**Login page.** Optional dashboard login. Passwords are stored as hashes in the config, sessions use signed HTTP-only cookies, and repeated failed attempts are blocked temporarily.

## What it is for

Use it as a Rust trading framework for Binance Futures, a backtesting engine for Python strategies, or a self-hosted replacement for a pile of exchange scripts. Keep the risk engine, market-data hub, backtester, storage and dashboard, and bring your own strategies.

- **Backtest strategies** on Binance USD-M historical data (klines or aggTrades) with fees, funding, slippage, SL/TP handling and one clock across all symbols.
- **Paper trade** on live market data with a local SIMULATED account that uses the same risk checks and order lifecycle as live trading.
- **Trade live** on Binance USD-M Futures through an armed REAL profile with isolated API keys, protection orders, reconciliation and a persisted kill switch.
- **Host several strategies** at once as separate Python processes with heartbeat checks, execution timeouts, memory/CPU limits, uid/gid isolation, a seccomp network filter and optional cgroup accounting.
- **Monitor everything** from the CLI, the web dashboard and optional Telegram messages.
- **Keep data locally** in a single SQLite file: accounts, positions, orders, trades, equity history, candles, backtest jobs, backtest trades and the strategy event journal.

## Why xemcore

- **Backtests and live trading share one engine.** Risk limits, margin/leverage checks, fee and funding accounting, SL/TP handling, partial fills and the account model live in the same Rust code for backtests, SIMULATED and REAL. A backtest is not run through a simplified separate simulator.
- **Strategies are isolated processes, not plugins.** A Python strategy crash, memory spike or hang does not take the daemon down. The supervisor enforces limits, tracks heartbeats, restarts the child and replays undelivered journal entries.
- **Fail-closed live path.** REAL must be armed explicitly with `xemcore real arm`; saving new REAL credentials disarms it automatically. Unknown order states stay `UNKNOWN` and block operations until reconciliation resolves them. Malformed exchange numbers, corrupt journal entries and invalid config abort instead of silently falling back to zero or defaults.
- **Realistic replay.** Candle backtests use the conservative path open → adverse extreme → favourable extreme → close, fill SL/TP at their level unless the bar gapped, apply funding and fees, and advance every symbol on one global clock. Tick backtests replay aggTrades. History is cached in SQLite after the first download.
- **Small deployment footprint.** One Rust binary plus SQLite (bundled), no Redis, Postgres or Node runtime. Web dashboard assets and the Python SDK are plain files; a small VPS is enough for the daemon, backtests and a handful of strategies.
- **Built for operations.** REST weight is throttled and depth snapshot retries back off; logs rotate and redact registered secrets; backups copy the SQLite database; the dashboard shows host CPU/memory/disk, stream ages, REST latency and database health; CLI output supports JSON and backtest reports support JSON/CSV.
- **MIT licensed.** Fork it, change the risk model, add exchanges, or build a different UI. See [LICENSE](LICENSE).

## How it works

### 1. Startup and configuration

`xemcore daemon` (or systemd through `xemcore start`) loads `/opt/xemcore/config.json`, validates it and exits with code 78 if the file is invalid instead of running with defaults. It opens `/var/lib/xemcore/xemcore.db`, loads `/var/lib/xemcore/credentials.json` with mode 0600, takes a single-instance lock, opens the control socket at `/var/lib/xemcore/run/xemcore.sock`, starts the web server, connects the public market streams and creates exchange adapters for profiles that are enabled and configured.

`XEMCORE_ROOT=/some/dir` relocates the whole layout under `/some/dir/opt`, `/some/dir/lib` and `/some/dir/log`.

### 2. Market data

The shared market hub (`src/mkt.rs`) subscribes to public Binance streams for watched symbols and strategy subscriptions: klines, mark price, aggTrade/ticks and depth. It keeps the latest quote per symbol (bid, ask, last, mark, funding, event timestamps), maintains a symbol table from `exchangeInfo`, and falls back to REST when a stream is missing or stale. Before any risk decision, the engine checks quote age against `risk.max_data_age_ms`; stale quotes reject the signal. Backtests feed the same quote/event interface from stored klines or aggTrades instead of WebSockets.

### 3. Credentials and Binance adapters

`src/creds.rs` stores API keys per profile in a 0600 JSON file and validates them against Binance `apiRestrictions` before saving. `SIMULATED` requires a read-only key (no trading), `REAL` requires Futures permission and rejects withdrawal permission, and `DEMO` uses the Binance futures demo environment. `src/bn/rest.rs` signs requests with HMAC-SHA256 and exposes exchange info, account/position/order/trade/income endpoints, klines and aggTrades. `src/bn/ws.rs` handles auto-reconnecting public streams; `src/bn/user.rs` manages the private user-data stream and `listenKey`. All parsers that feed positions, balances or orders reject malformed or non-finite numbers instead of turning them into zero.

### 4. Strategy supervision

`xemcore strategy install <dir>` copies a strategy folder into `/opt/xemcore/strategies/<name>` and validates `strategy.yaml`. `xemcore strategy start <name> --mode simulated|demo|real --capital N` asks the supervisor (`src/sup.rs`) to launch the Python entry file. The child is started through the hidden `xemcore __strategy-shim`, which applies rlimits, drops to the configured `strategy.user`, and installs a seccomp filter that blocks network syscalls unless `strategy.network` is set to `allow`. Optional cgroup v2 limits are applied when `strategy.cgroup_root` is set.

The daemon and strategy talk JSON lines over stdin/stdout. The daemon sends `event` messages (candles, ticks, trades, order/position updates, timers) and expects `signal`, `hb` (heartbeat with last processed sequence) and `done` acknowledgements. Events delivered to a live strategy are written to the SQLite journal first, so after a restart the supervisor can replay events that were not acknowledged. `exec_timeout_ms`, `heartbeat_timeout_ms`, memory and CPU limits are enforced by the supervisor; violations kill and restart the child within `max_running`.

### 5. From signal to order

A strategy sends a signal such as `long`, `short`, `close`, `partial_close`, `update_sl`, `update_tp`, `cancel_order` or `hold`, with size/price/SL/TP fields and its account context. The engine (`src/eng/`) performs the same steps in every mode:

1. Resolve the account and merge global and strategy risk config (`effective` in `src/eng/risk.rs`): capital, leverage, max leverage, margin mode, risk percentage, min R:R, required SL, max positions, max exposure/notional, daily loss and max drawdown limits, max trade/account risk percentages, allowed symbols, fees and slippage.
2. Validate the signal against the current quote, equity, open positions, pending orders, protection orders and kill switch. Rejected signals are written to the audit feed and returned to the strategy.
3. Apply the action:
   - In `SIMULATED` (and backtests), the matching engine fills against bid/ask/mark with configured fee and slippage assumptions, creates the position and protection levels, and books trades/equity.
   - In `DEMO`/`REAL`, `src/eng/live.rs` submits the entry with a deterministic client order ID and then attaches stop-loss/take-profit protection orders. Partial fills are booked incrementally, close operations move through the close state machine (`src/eng/close_state.rs`), and position/order updates are sent to the owning strategy and the journal.

Each action updates the account and writes through `src/store.rs` in SQLite. A persistence failure fails the operation; it is never reported as success.

### 6. Reconciliation and recovery

`src/eng/recon.rs` consumes the private user stream and also runs a periodic reconcile every `reconcile_sec` seconds (minimum 2). Reconciliation queries every tracked order (not only pending ones), matches client order IDs against exchange order and entry IDs, books fills and external position reductions as estimated trades, handles funding events that arrived after a position opened, and skips symbols with an operation in flight so a stale snapshot cannot overwrite a new fill or close. If the database is unhealthy or the kill switch is active, new risk is blocked. On daemon restart, pending journal events are replayed; a corrupt journal entry is fail-closed and stops startup rather than dropping events.

### 7. Backtesting flow

`xemcore backtest <strategy> --from ... --to ... --symbols ... --timeframe ... --capital ...` creates a persisted job (`bt_jobs`) and runs the backtest runner (`src/bt.rs`) on a worker thread inside the daemon, limited by `max_concurrent_backtests`. The runner downloads historical klines or aggTrades from Binance in pages, stores them in the `klines` table, rebuilds higher timeframes from a base resolution, warms up indicators/strategy state, then replays events through the same strategy supervisor, risk engine and accounting code. Candle replay uses the conservative intrabar path; tick replay uses aggTrades and approximates mark price with the last trade.

Results are saved as job summary, trade rows and an equity curve. Jobs can be paused, resumed or cancelled. `backtest report <id>` prints a formatted report or exports JSON/CSV; `report compare <A> <B>` compares a live account and/or backtest result.

### 8. Monitoring, alerts and control

- CLI commands talk to the daemon over the Unix socket (`src/ctl.rs`) and print text or JSON.
- The web server (`src/web.rs`) serves the dashboard and read-only JSON endpoints: `/healthz`, `/api/state`, `/api/live`, `/api/history`, `/api/history/...`, `/api/candles`, `/api/backtest` and `/api/price`. It listens on `127.0.0.1:8080` by default, supports an IP allowlist, optional login (`web setlogin`, `web passwd`, `web clearlogin`, `web secret`) and can hide REAL data from the UI.
- `src/tg.rs` sends Telegram alerts for signals, TP/SL, market alerts, errors and system events, and optionally polls commands.
- `xemcore backup` copies the SQLite database into `/var/lib/xemcore/backups/`.
- `xemcore kill` blocks new entries; `xemcore kill --close` also closes open positions; `xemcore kill off` releases the switch. The switch state is persisted.
- `src/logx.rs` writes rotating daemon/strategy logs and redacts registered API keys and secrets.

## Backend and module map

### Entry points and command layer

| Path | Responsibility |
| --- | --- |
| `src/main.rs` | Declares modules and starts the CLI/daemon binary. |
| `src/cli.rs` | Parses all `xemcore` commands and flags, prompts for API credentials, calls the daemon over the socket, and handles the hidden `__strategy-shim` and `__backtest-worker` entry points. |
| `src/app.rs` | Global config load/validate, daemon state, background tasks, snapshots for the dashboard, history/report/backtest views, web/Telegram setup. |
| `src/app_cmds.rs` | Daemon-side command handlers behind the socket API: API profiles, strategy control, backtest control, market, positions/orders/trades, kill switch, config, reports, backup, Telegram, alerts and account management. |
| `src/xt.rs` | Shared types (events, quotes, positions, orders, trades, risk/strategy types), path layout, time/interval/float parsing, formatting helpers and version string. |
| `src/ctl.rs` | Unix-socket JSON IPC between CLI and daemon, plus the single-instance lock file. |
| `src/logx.rs` | Size-based rotating log writer with secret redaction. |
| `src/sysmon.rs` | Host and daemon metrics used by the dashboard: CPU, memory, disk, load, uptime, process RSS. |

### Binance / exchange backend

| Path | Responsibility |
| --- | --- |
| `src/bn/rest.rs` | REST client for Binance USD-M Futures: request signing, weight throttling, retries/timeouts, `exchangeInfo`, account, position, order, trade, income, klines and aggTrades endpoints, and strict response parsers. Depth snapshot retries use exponential backoff. |
| `src/bn/ws.rs` | Auto-reconnecting public WebSocket connection with stream subscriptions and status counters. |
| `src/bn/user.rs` | Private user-data stream: listenKey creation/keepalive, reconnects and dispatch of order, position and account events. |
| `src/bn/income.rs` | Parses income history rows (realized PnL, commission, funding, rebates) used by reconciliation and reports. |
| `src/bn/errors.rs` | Typed Binance API and transport errors, including classification used for retry/not-found/rate-limit handling. |
| `src/bn/mod.rs` | Module exports and shared symbol/exchange metadata types. |
| `src/creds.rs` | Credential profile storage (0600), Binance permission validation, account identity checks, secret registration for log redaction. |
| `src/mkt.rs` | Shared market-data hub: symbol cache, WebSocket subscriptions, quote/orderbook state, mark/last/bid/ask/funding, freshness tracking and REST fallback. |
| `src/eng/margin.rs` | Margin mode conversion and validation between internal `CROSS`/`ISOLATED` state and exchange `CROSSED`/`ISOLATED`. |

### Trading engine backend

| Path | Responsibility |
| --- | --- |
| `src/eng/engine.rs` | Core engine state and operations: accounts, positions, orders, trades, event pump, persistence coordination, risk accounting helpers and liquidation price checks. |
| `src/eng/execution.rs` | Signal handling and simulated execution: position sizing/validation, simulated fills, partial closes, TP ladder calculation, account/trade/equity views. |
| `src/eng/live.rs` | Exchange-mode execution for DEMO/REAL: entry/close order submission, client order IDs, partial fill handling, SL/TP protection placement/updates, cancels and order state tracking. |
| `src/eng/recon.rs` | Reconciliation and private user-stream handling: order/trade/position sync, external reductions, funding filtering, kill switch and close-all logic. |
| `src/eng/risk.rs` | Risk configuration defaults and merge, report/statistics builder, CSV trade export, protection order validation and exchange error/state mapping. |
| `src/eng/close_state.rs` | Explicit close state machine (OPEN → intent persisted → pending → partially filled → confirmed → closed, with failed/unknown/reconcile branches). |
| `src/eng/mod.rs` | Engine module root and shared re-exports. |

### Strategy, backtest and persistence backend

| Path | Responsibility |
| --- | --- |
| `src/sup.rs` | Strategy supervisor: `strategy.yaml` loading/validation, sandbox shim (uid/gid, rlimits, seccomp, cgroup), JSON-lines child protocol, durable event journal delivery/ACK, heartbeat and execution-timeout watchdog, restart/replay and strategy status/logs. |
| `src/bt.rs` | Backtest runner: job scheduling, historical kline/aggTrade paging and caching, higher-timeframe reconstruction, warm-up, global-clock candle replay, tick replay, pause/resume/cancel and job reports. |
| `src/store.rs` | SQLite schema, migrations and persistence: kv state, account blobs, trades, klines, equity history, event journal and transactional account writes. |
| `src/store/bt.rs` | Backtest storage: job rows, filters/sorting, trade rows and equity curve persistence. |

### Web, Telegram and docs/assets

| Path | Responsibility |
| --- | --- |
| `src/web.rs` | Minimal tokio HTTP/1.1 server for the dashboard: static assets, session login, rate-limited failed logins, IP allowlist, security headers and read-only JSON API endpoints. |
| `src/tg.rs` | Telegram integration: alert delivery and optional long-polling command handling. |
| `assets/` | Dashboard HTML/CSS/JS (`index.html`, `login.html`), favicons, manifest and XEM brand SVG/PNG files. |
| `sdk/xemcore_sdk.py` | Python strategy SDK: base `Strategy` class, event objects, callback dispatch, signals, heartbeats and protocol handling. |
| `sdk/indicators.py` | Small pure-Python indicator helpers (SMA and similar) for strategies. |
| `docs/screenshots/` | Dashboard screenshots used in this README. |

## Requirements

- Linux on x86_64 or aarch64. The strategy sandbox uses Linux uid/gid switching, rlimits and seccomp.
- Rust toolchain with Cargo (edition 2021) and a C compiler for bundled SQLite.
- Python 3 for strategies and the SDK.
- systemd if you want `xemcore start`, `stop` and `restart`; otherwise run `xemcore daemon` in the foreground or under your own process manager.
- Network access to Binance REST and WebSocket endpoints.

## Build and test

```bash
cargo build --release
cargo test
./target/release/xemcore --help
```

Use `--offline` if your Cargo cache already contains the dependencies:

```bash
cargo build --release --offline
cargo test --offline
```

## Default paths

| Path | Purpose |
| --- | --- |
| `/opt/xemcore/config.json` | Main configuration file |
| `/opt/xemcore/strategies/` | Installed strategies (`strategy.yaml` + entry file) |
| `/opt/xemcore/sdk/` | Python SDK injected into strategy processes |
| `/var/lib/xemcore/credentials.json` | API credentials (mode 0600) |
| `/var/lib/xemcore/xemcore.db` | SQLite database |
| `/var/lib/xemcore/run/xemcore.sock` | CLI/daemon Unix socket |
| `/var/lib/xemcore/run/xemcore.lock` | Single-instance lock |
| `/var/lib/xemcore/backups/` | Backups created by `xemcore backup` |
| `/var/log/xemcore/xemcore.log` | Daemon log |
| `/var/log/xemcore/strategies/` | Per-strategy logs |

## Quick start

### 1. Start the daemon

```bash
sudo mkdir -p /opt/xemcore/strategies /opt/xemcore/sdk \
  /var/lib/xemcore/run /var/lib/xemcore/backups \
  /var/log/xemcore/strategies
sudo cp -r sdk/. /opt/xemcore/sdk/
sudo install -m 755 target/release/xemcore /usr/local/bin/xemcore
sudo xemcore daemon
```

The commands below assume `xemcore` is on `PATH` and the daemon is running. With a systemd unit named `xemcore`, use `sudo xemcore start|stop|restart|status` and `sudo xemcore logs`.

### 2. Configure API profiles

```bash
sudo xemcore api configure simulated
sudo xemcore api configure real
sudo xemcore api status
sudo xemcore api test
```

`xemcore api setup` configures every enabled profile in turn. Keys are validated before they are stored; `REAL` credentials are disarmed after saving. Key permissions expected by xemcore:

- `SIMULATED`: read-only key (trading permissions disabled).
- `REAL`: Futures trading enabled, withdrawals disabled, IP restriction recommended.
- `DEMO`: Binance Futures demo trading key with Futures permission.

### 3. Install and run a strategy

A strategy directory contains `strategy.yaml` and an entry file such as `strategy.py`:

```text
my_strategy/
  strategy.yaml
  strategy.py
```

`strategy.yaml` defines `name`, `version`, `description`, `language`, `entry`, `params`, `subscriptions` (stream, symbol, interval), `limits` (`cpu_percent`, `memory_mb`, `exec_timeout_ms`, `heartbeat_timeout_ms`), optional `timer_ms` and `risk`. The Python file subclasses `Strategy` from `xemcore_sdk` and calls `run(MyStrategy)`; the callback list and `ctx.long`, `ctx.short`, `ctx.close`, `ctx.partial_close`, `ctx.update_sl`, `ctx.update_tp`, `ctx.cancel_order`, `ctx.hold` helpers are documented at the top of `sdk/xemcore_sdk.py`.

```bash
sudo xemcore strategy install /path/to/my_strategy
sudo xemcore strategy validate my_strategy
sudo xemcore strategy start my_strategy --mode simulated --capital 1000
sudo xemcore strategy status my_strategy
sudo xemcore strategy logs my_strategy -n 100
```

Other strategy commands: `list`, `stop`, `reload`, `remove`, `resume`.

### 4. Run a backtest

```bash
sudo xemcore backtest my_strategy \
  --from 2025-01-01 --to 2025-02-01 \
  --symbols BTCUSDT,ETHUSDT \
  --timeframe 15m \
  --capital 1000

sudo xemcore backtest list
sudo xemcore backtest report <job-id>
sudo xemcore backtest report <job-id> --json
sudo xemcore backtest report <job-id> --csv
sudo xemcore report compare <A> <B>
```

Timeframes: `tick` (aggTrades) or Binance intervals up to `3d`. Candle backtests download a base resolution and rebuild the requested timeframe; custom/non-time intervals require `--timeframe tick`. Jobs can be controlled with `backtest status|pause|resume|cancel|delete|clear`.

### 5. Live trading (REAL)

```bash
sudo xemcore strategy validate my_strategy
sudo xemcore real arm
sudo xemcore strategy start my_strategy --mode real --capital 100
```

Stop entries or flatten positions:

```bash
sudo xemcore kill
sudo xemcore kill --close
sudo xemcore kill off
sudo xemcore real disarm
```

Backtests and simulated runs do not predict live fills. Test on `SIMULATED` first, review risk limits, start small and keep `require_sl` enabled.

### 6. Monitor

```bash
xemcore positions
xemcore orders
xemcore trades --limit 20
xemcore balance
xemcore pnl
xemcore report my_strategy
```

The dashboard listens on `127.0.0.1:8080` by default. Enable login with `sudo xemcore web setlogin admin --apply`; REAL data can be hidden with `web.hide_real`.

### 7. Configuration

```bash
sudo xemcore config show
sudo xemcore config get risk.risk_pct
sudo xemcore config set risk.risk_pct 1.0 --apply
sudo xemcore config set watch_symbols '["BTCUSDT","ETHUSDT"]' --apply
sudo xemcore config mode simulated --apply
sudo xemcore web secret --apply
```

`xemcore config mode simulated|real|all` restricts which account modes are enabled. Invalid config makes the daemon exit with code 78 at startup.

## Security notes

- Keep `/var/lib/xemcore/credentials.json` private (0600). It is excluded from git by `.gitignore`.
- Use a read-only key for `SIMULATED`, and a Futures-only key without withdrawal permission for `REAL`.
- The strategy sandbox defaults to `strategy.network: deny`, drops root, limits CPU/memory and blocks network syscalls. Only set `strategy.network: allow` if a strategy really needs outbound HTTP.
- The web dashboard binds to localhost by default. If you expose it, set a login and put it behind a reverse proxy/TLS; do not expose port 8080 directly to the internet.
- Use `xemcore kill` and `xemcore kill --close` if something looks wrong, and keep regular `xemcore backup` copies.

## Known limitations

The detailed reliability audit is in [FIX_REPORT.md](FIX_REPORT.md). The main open items in this beta are:

- Backtests run on a thread inside the daemon; the separate worker process path exists (`__backtest-worker`) but is not spawned by the default runner, so per-worker CPU/memory caps are not enforced.
- Missing executions found during reconciliation are flagged but not fully reconstructed from trade history; PnL for those (including native SL/TP closes) is estimated.
- Commission, PnL and funding for already closed positions are not reconciled, and estimated commission is not corrected if a later WebSocket event arrives.
- Events routed to a strategy that has not started yet can be dropped after being ACKed; persisted, delivered and processed states are not fully distinguished.
- Journal pruning after a failed ACK can leave a gap that blocks daemon startup.
- On order submission, two consecutive `NotFound` replies are treated as rejected.
- Some order/trade/income parsers outside positions and balances can still fall back to zero.
- Execution-ID retention/checkpointing and per-subprocess resource limits are not implemented.

## Contributing

xemcore is built in the open and contributions of every size are welcome: bug reports, tests, docs, dashboard work, engine fixes and design discussions.

- Read [CONTRIBUTING.md](CONTRIBUTING.md) for local setup, tests and pull request rules.
- Pick an issue from [ROADMAP.md](ROADMAP.md) or the ones labeled [`good first issue`](https://github.com/mrtzzo/xemcore-rs/labels/good%20first%20issue) / [`help wanted`](https://github.com/mrtzzo/xemcore-rs/labels/help%20wanted).
- Use [Discussions](https://github.com/mrtzzo/xemcore-rs/discussions) for questions, setups and design ideas before starting larger changes.
- Report vulnerabilities privately as described in [SECURITY.md](SECURITY.md), never in a public issue.
- By participating, you agree to the [Code of Conduct](CODE_OF_CONDUCT.md).

The project is MIT licensed and intended to be forked and extended.

## License

MIT. See [LICENSE](LICENSE). You can use, modify, distribute and sublicense it, including commercially, as long as the copyright notice is kept.

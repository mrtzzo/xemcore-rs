# xemcore 0.2.3 - Rust port

1:1 Rust port of the Go source in `go-src/` (xemcore 0.2.3, "UNVERIFIED" delivery).

## Layout (Go package -> Rust module)
- internal/xt        -> src/xt.rs
- internal/logx      -> src/logx.rs
- internal/bn        -> src/bn/{mod,errors,rest,income,ws,user}.rs
- internal/store     -> src/store.rs + src/store/bt.rs
- internal/eng       -> src/eng/{mod,risk,engine,execution,live,recon,margin,close_state}.rs
- internal/mkt       -> src/mkt.rs
- internal/creds     -> src/creds.rs
- internal/ctl       -> src/ctl.rs
- internal/sup       -> src/sup.rs
- internal/bt        -> src/bt.rs
- internal/sysmon    -> src/sysmon.rs
- internal/web       -> src/web.rs (+ assets/index.html)
- internal/app       -> src/app.rs + src/app_cmds.rs
- cmd/xemcore        -> src/cli.rs
- sdk, strategies-examples, deploy, scripts, docs, go-src/ -> original files kept as-is

## Build
    cargo build --release --offline      # deps are in the local cargo registry; needs network otherwise
    ./target/release/xemcore version

## Notes on the port
- Concurrency: goroutines replaced by OS threads or tokio tasks; shared state uses Mutex/RwLock.
- SQLite: rusqlite with bundled SQLite (same schema + migrations as Go; data files compatible).
- WebSocket: tokio-tungstenite; REST: reqwest + rustls; HMAC-SHA256 signing identical.
- Strategy IPC (JSONL): same protocol/version, same child limits (memory/CPU/heartbeat/timeouts),
  seccomp network filter shim (`xemcore __strategy-shim`) is implemented for Linux x86_64/aarch64.
- Backtests: candle/tick replay with the same one-global-clock heap ordering, warm-up seeding,
  funding application and lock-step child delivery.
- Known simplification: the backtest isolation worker process (`bt-worker`) is not spawned as a
  separate process; backtests run on a dedicated thread inside the daemon with a global
  (runner-wide) concurrency semaphore and DB persistence. Per-worker CPU/memory caps are not enforced.
- Reliability hardening: bounded event pump with backpressure, persistent execution dedup keys,
  explicit close state machine, fail-closed protection/reconciliation gates, sandboxed child
  launch through the seccomp shim (rlimits + uid/gid drop + process-group cleanup).
- Verified: cargo build --release, CLI smoke tests (status/health/config/strategy/list/validate/
  install/start/stop/logs/positions/trades/report), SIMULATED live run with a Python strategy,
  candle backtest with report, web dashboard (/healthz, /api/state, /api/history/backtests).

## Behaviour changes (reliability fixes, not compiled or tested yet)
- The daemon refuses to start (exit 78) when the configuration file is invalid.
- Hedge-mode accounts and malformed position/balance responses are rejected.
- Commission in a non-quote asset is booked as an estimate.
- Reconcile queries every tracked order, books external position reductions as estimated
  trades, and skips symbols that have an operation in flight.
- A failed SL/TP update or an unpriced fill is reported instead of being treated as success.
- New optional position field `close_applied_notional` (no database migration).

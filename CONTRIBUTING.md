# Contributing

Bug reports, fixes, tests, docs and new features are welcome. This project is meant to be forked and extended, so don't be shy about opening an issue or pull request.

## Ground rules

- Open an issue first for larger changes (new risk rules, protocol changes, database schema changes) so the design can be discussed before you spend a lot of time on it.
- Keep pull requests focused. One fix or feature per PR is easier to review.
- Add or update tests for engine, risk, parsing and reconciliation changes.
- Never commit API keys, `.env` files, `.pem`/`.key` files, `credentials.json`, databases, logs, or private strategies. The `.gitignore` already excludes the common locations.
- Do not hard-code exchange credentials, account IDs or private server addresses.
- Preserve compatibility with existing CLI commands, config keys and the SQLite schema unless the change is discussed first.

## Development setup

You need Rust (stable), Cargo, a C compiler (for bundled SQLite) and Python 3.

```bash
cargo build --release
cargo test
```

`FIX_REPORT.md` lists reliability fixes and open gaps from the earlier audit. If you pick up one of those gaps, say so in the issue/PR so others don't duplicate work.

## Code layout

- `src/bn/`: Binance REST, WebSocket, user stream, income parsing.
- `src/eng/`: risk, engine, execution, live order handling, reconciliation, margin, close state.
- `src/sup.rs`: strategy supervisor, JSONL protocol and sandbox shim.
- `src/bt.rs`: backtest runner.
- `src/store.rs`, `src/store/bt.rs`: SQLite persistence.
- `src/web.rs`, `assets/`: dashboard server and UI.
- `src/cli.rs`, `src/app.rs`, `src/app_cmds.rs`: CLI and daemon command handling.
- `sdk/`: Python strategy SDK.

## Pull requests

1. Fork the repo and create a branch from `main`.
2. Make the change and run `cargo test`.
3. Describe what changed, why, and how you tested it. Include before/after results if it affects backtests, fills or risk checks.
4. Keep the commit history readable; squash fixes if asked.

## License

By contributing, you agree that your contributions are licensed under the MIT License in [LICENSE](LICENSE).

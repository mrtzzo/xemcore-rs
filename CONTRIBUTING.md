# Contributing

Bug reports, fixes, tests, docs and new features are welcome. The project is
meant to be built in the open and forked, so don't be shy about opening an issue
or a pull request.

- **Questions, ideas, setups:** use
  [GitHub Discussions](https://github.com/mrtzzo/xemcore-rs/discussions).
- **Bugs and feature requests:** open an issue using the templates. Small fixes
  can go straight to a pull request.
- **Roadmap and starter tasks:** see [ROADMAP.md](ROADMAP.md) and issues
  labeled `good first issue` or `help wanted`.
- **Security issues:** follow [SECURITY.md](SECURITY.md) and report privately.
- **Community expectations:** see [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

## Ground rules

- Open an issue or discussion first for larger changes (new risk rules,
  protocol changes, database schema changes, new subsystems) so the design can
  be discussed before you spend a lot of time on it.
- Keep pull requests focused. One fix or feature per PR is easier to review.
- Add or update tests for engine, risk, parsing, reconciliation, supervisor and
  web behavior changes.
- Never commit API keys, `.env` files, `.pem`/`.key` files, `credentials.json`,
  databases, logs, private strategies or real account data. The `.gitignore`
  already excludes the common locations.
- Do not hard-code exchange credentials, account IDs or private server
  addresses.
- Preserve compatibility with existing CLI commands, config keys and the SQLite
  schema unless the change is discussed first. If a migration is needed,
  describe it in the PR.

## Good first steps

1. Read the [README](README.md) overview and the module map.
2. Pick an issue labeled `good first issue`, or ask in Discussions.
3. Comment on the issue so others know it is being worked on.
4. Run `cargo build --locked` and `cargo test --locked` locally.
5. Open a PR using the pull request template.

## Development setup

You need Rust (stable), Cargo, a C compiler (for bundled SQLite) and Python 3.
Linux is required for the strategy sandbox (uid/gid switching, rlimits and
seccomp); the rest of the engine builds and runs on other platforms where the
crate supports it.

```bash
cargo build --locked
cargo test --locked
```

You do not need root to develop or test. For a local daemon, point
`XEMCORE_ROOT` at a scratch directory so nothing touches `/opt/xemcore` or
`/var/lib/xemcore`:

```bash
mkdir -p /tmp/xemcore-dev/{opt/strategies,opt/sdk,lib/run,lib/backups,log/strategies}
printf '{"web":{"bind":"127.0.0.1:18080"}}\n' > /tmp/xemcore-dev/opt/config.json
XEMCORE_ROOT=/tmp/xemcore-dev ./target/debug/xemcore daemon
```

The dashboard is then at `http://127.0.0.1:18080`. Stop the daemon with
Ctrl-C when done. Keep demo keys and test data out of git.

## Code layout

- `src/bn/`: Binance REST, WebSocket, user stream, income parsing.
- `src/eng/`: risk, engine, execution, live order handling, reconciliation,
  margin, close state.
- `src/sup.rs`: strategy supervisor, JSONL protocol and sandbox shim.
- `src/bt.rs`: backtest runner.
- `src/store.rs`, `src/store/bt.rs`: SQLite persistence.
- `src/web.rs`, `assets/`: dashboard server and UI.
- `src/cli.rs`, `src/app.rs`, `src/app_cmds.rs`: CLI and daemon command
  handling.
- `src/tg.rs`: optional Telegram alerts and commands.
- `sdk/`: Python strategy SDK.
- `docs/screenshots/`: dashboard screenshots used in the README.

## Tests and CI

Every pull request runs the GitHub Actions workflow in
`.github/workflows/ci.yml`, which builds with `--locked` and runs the full test
suite. Run the same commands locally before pushing:

```bash
cargo build --locked
cargo test --locked
```

Tests should be deterministic and must not contact real Binance endpoints or
use real credentials. Use local stubs, temporary directories or the in-memory
paths already used by tests.

## Pull requests

1. Fork the repo and create a branch from `main`.
2. Make the change and add tests.
3. Update `README.md`, `ROADMAP.md` or `CHANGELOG.md` when behavior, setup or
   limitations change.
4. Describe what changed, why, and how you tested it. Include before/after
   results if it affects backtests, fills, risk checks or reconciliation.
5. Keep the commit history readable; maintainers may ask to squash commits.

`FIX_REPORT.md` lists reliability fixes and open gaps from an earlier audit. If
you pick up one of those gaps, say so in the issue or PR so others don't
duplicate work.

## License

By contributing, you agree that your contributions are licensed under the MIT
License in [LICENSE](LICENSE).

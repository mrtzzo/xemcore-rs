# Roadmap

This is a working list for the 0.2.x beta, not a promise of dates. Items move
when someone picks them up and the design has been discussed. If you want to
work on something here, comment on the matching issue or open a
[Discussion](https://github.com/mrtzzo/xemcore-rs/discussions) first.

## Beta hardening (priority)

- Run backtests in a separate worker process with CPU, memory and crash
  isolation instead of a thread inside the daemon.
- Complete reconciliation: rebuild missing executions and native SL/TP closes
  from trade history, reconcile fees/funding/PnL of closed positions, persist
  the fee asset, and correct estimated commissions when a later event arrives.
- Make the strategy event journal explicit about persisted, delivered and
  processed states, so events are not dropped for strategies that have not
  started yet and failed ACKs cannot leave a startup-blocking gap.
- Apply strict numeric parsing to order, trade and income responses everywhere,
  not only positions and balances.
- Expand tests around supervisor queue saturation, heartbeat timeouts, resource
  limits, repeated recovery and the exit paths of the close state machine.
- Add an integration test path that exercises the daemon against Binance demo
  or test endpoints without live funds.

## Docs and onboarding

- Write a complete `strategy.yaml` and Python SDK reference.
- Add a deployment guide with a systemd unit, reverse proxy example, backup and
  upgrade steps.
- Add a small example strategy skeleton under `examples/` that shows the SDK
  callbacks and signal helpers without being a trading strategy.
- Add example configs for a minimal local daemon and a read-only dashboard.

## Dashboard and operations

- Review and improve the dashboard on mobile and narrow screens.
- Accessibility pass over tables, dialogs and keyboard navigation.
- Backtest comparison views in the dashboard (live account vs backtest, and
  backtest vs backtest).
- Optional metrics/health endpoint for external monitoring, if there is demand.

## Long term / exploratory

These are larger design topics. Open a discussion before writing code:

- Exchange adapter abstraction so venues other than Binance USD-M Futures can
  be added without disturbing the current engine and accounting model.
- Packaging: release binaries and a container image with the daemon, dashboard
  and SDK.
- More backtest data options (custom resolutions, funding history, order-book
  tick replay) and faster replay for large date ranges.

## Ways to help

- Pick an issue labeled `good first issue` or `help wanted`.
- Reproduce bugs and add failing tests.
- Improve documentation, examples and setup guides.
- Run the dashboard and test it on different browsers or screen sizes.
- Share a backtest or simulation report and describe what was unclear.

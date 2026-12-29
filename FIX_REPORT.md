# Reliability fix report

This report was written as the reliability fixes landed. The current tree builds with
`cargo build --release` and passes `cargo test`.

## Fixed — source updated

| Verified defect | Root cause | Change | File |
|---|---|---|---|
| Partial fill lost on cancel | `exec_qty` advanced before booking | use `apply_entry_update`; place SL/TP | eng/live.rs |
| Partial fill lost on a working order | only copied `exec_qty` | book it; failed confirmation becomes UNKNOWN | eng/live.rs |
| Wrong incremental fill price | used cumulative average | `(cumulative notional - booked) / remaining` | eng/live.rs |
| Wrong partial close price | same | add `close_applied_notional` field | eng/live.rs, xt.rs |
| Double or falsely exact commission | one trade's fee used for the remainder | estimate the remainder | eng/live.rs, eng/recon.rs |
| BNB commission treated as USDT | fee asset ignored | estimate it | eng/recon.rs |
| PnL labelled exact though it was calculated | realized amount not passed to settle | pass it only to one execution | eng/live.rs |
| PARTIALLY_FILLED blocked terminal status | suffix check for `_FILLED` | explicit terminal status list | eng/live.rs |
| Stale average overwrote newer value | no sequence check | ignore if exec is lower | eng/live.rs |
| Fill without price lost | order deleted | keep UNKNOWN/PENDING and mark it | eng/live.rs |
| Close reported success when DB write failed | persist result ignored | return error and keep intent | eng/live.rs |
| SL/TP update always reported success | protection result ignored | return failure | eng/live.rs |
| NEW/PARTIAL orders never reconciled | only PENDING/UNKNOWN were queried | query every tracked order | eng/recon.rs |
| External position reduction not accounted | quantity overwritten | book it as an estimated trade | eng/recon.rs |
| Stale snapshot closed/adopted a position | in-flight operation ignored | skip busy/closing symbols | eng/recon.rs |
| Engine lock held during network requests | history/funding fetched inside lock | fetch without the lock | eng/recon.rs |
| Old funding applied to a new position | timestamp not checked | filter events before position open | eng/recon.rs |
| Known execution treated as unknown | client ID compared with order ID | match exchange/entry order IDs | eng/recon.rs |
| Failed record serialization deleted from DB | `filter_map(.ok())` | abort transaction; reject NaN | eng/engine.rs |
| Corrupt journal event skipped | `if let Ok` | fail closed on replay | eng/engine.rs, store.rs |
| Corrupt numbers became zero (positions, balances) | `parse unwrap_or(0)` | strict parser | bn/rest.rs |
| Hedge-mode positions overwrote each other | one position per symbol | reject hedge mode | bn/rest.rs |
| NaN/Inf prices processed | only `<= 0` checked | check `is_finite` | eng/execution.rs |
| Corrupt config used defaults | only logged | daemon exits (78) | app.rs |

## Tests added

`cancel_after_partial_fill_books_the_filled_quantity`,
`trade_after_missed_fill_prices_remainder_and_charges_commission_once`,
`non_finite_value_aborts_the_account_write`, `operator_kill_switch_survives_reload`,
`hedge_mode_and_malformed_positions_are_rejected`.
Existing tests were kept unchanged.

## Not implemented

- Events for a strategy that has not started yet are dropped by `route()` and still ACKed (can be lost).
- Persisted, delivered and processed states are not fully distinguished.
- A failed journal ACK followed by pruning can leave a gap that makes the daemon refuse to start.
- Missing executions are only flagged, not booked from trade history (including native SL/TP closes:
  PnL is estimated).
- Commission, PnL and funding for already closed positions are not reconciled. The commission
  currency is not stored.
- Estimated REST commission is not corrected when a later WebSocket event arrives.
- An external position flip only changes the side without booking the old position.
- Old protection orders with a different trigger are not replaced (needs cancel/replace design;
  duplicate SL/TP blocks entry). Cancelling protection also touches orders without a client ID
  (could be manual orders).
- Order/trade/income parsers other than position and balance parsers can still produce zero.
- A submit that returns NotFound twice is still treated as rejected.
- Execution-ID retention/checkpointing, descendant subprocess resource limits and the separate
  backtest worker are not implemented.
- The user stream is not restarted after `api set` in all paths.
- Tests for queue saturation, mutex contention, resource limits and repeated recovery are missing.

## Unchanged because already correct

Checks for `setgroups`/`setgid`/`setuid`/`setrlimit`/seccomp and the fail-closed sandbox were
verified by code inspection.

## Migration and compatibility

No database migration. `close_applied_notional` is optional; older versions ignore it.
Behaviour changes are listed in the README and CHANGELOG.

## Scope

`bt.rs`, `mkt.rs` and `sup.rs` were not fully audited. Behaviour against live Binance endpoints
should be verified in SIMULATED/demo mode before using REAL funds.

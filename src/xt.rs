//! Shared types and helpers (Go: internal/xt).
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

pub static VERSION: OnceLock<String> = OnceLock::new();
pub fn version() -> &'static str {
    VERSION.get().map(|s| s.as_str()).unwrap_or("0.2.3")
}
pub const PROTOCOL_VERSION: i32 = 1;

pub type Mode = String;
pub const BACKTEST: &str = "BACKTEST";
pub const DEMO: &str = "DEMO";
pub const SIM: &str = "SIMULATED";
pub const REAL: &str = "REAL";

pub fn parse_mode(s: &str) -> Option<Mode> {
    match s.trim().to_uppercase().as_str() {
        "BACKTEST" => Some(BACKTEST.to_string()),
        "DEMO" => Some(DEMO.to_string()),
        "SIM" | "SIMULATED" | "SIMULATE" => Some(SIM.to_string()),
        "REAL" => Some(REAL.to_string()),
        _ => None,
    }
}

#[derive(Clone, Debug, Default)]
pub struct Paths {
    pub opt: String,
    pub lib: String,
    pub log: String,
    pub run: String,
    pub sock: String,
    pub lock: String,
    pub config: String,
    pub creds: String,
    pub db: String,
    pub strategies: String,
    pub sdk: String,
    pub backups: String,
    pub strat_logs: String,
}

pub fn default_paths() -> Paths {
    let (mut opt, mut lib, mut lg) = (
        "/opt/xemcore".to_string(),
        "/var/lib/xemcore".to_string(),
        "/var/log/xemcore".to_string(),
    );
    if let Ok(r) = std::env::var("XEMCORE_ROOT") {
        if !r.is_empty() {
            opt = format!("{}/opt", r);
            lib = format!("{}/lib", r);
            lg = format!("{}/log", r);
        }
    }
    let run = format!("{}/run", lib);
    Paths {
        sock: format!("{}/xemcore.sock", run),
        lock: format!("{}/xemcore.lock", run),
        config: format!("{}/config.json", opt),
        creds: format!("{}/credentials.json", lib),
        db: format!("{}/xemcore.db", lib),
        strategies: format!("{}/strategies", opt),
        sdk: format!("{}/sdk", opt),
        backups: format!("{}/backups", lib),
        strat_logs: format!("{}/strategies", lg),
        opt,
        lib,
        log: lg,
        run,
    }
}

fn omit_false(b: &bool) -> bool {
    !*b
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Event {
    #[serde(rename = "type")]
    pub typ: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub symbol: String,
    #[serde(default)]
    pub ts: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub recv: i64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub price: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub qty: f64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub side: String,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub bid: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub ask: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub bid_qty: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub ask_qty: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub mark: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub index: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub funding: f64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub next_funding: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub interval: String,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub o: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub h: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub l: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub c: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub v: f64,
    #[serde(default, skip_serializing_if = "omit_false")]
    pub closed: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bids: Vec<[f64; 2]>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub asks: Vec<[f64; 2]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Map<String, Value>>,
}

pub fn is_zero_f64(v: &f64) -> bool {
    *v == 0.0
}
pub fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Sub {
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub stream: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub interval: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub depth: i64,
    #[serde(default, skip_serializing_if = "omit_false")]
    pub partial: bool,
}

/// Treat JSON null like an omitted field. Python SDK helpers pass keyword defaults as `null`
/// (e.g. `cancel_order(symbol=...)` sent `"order_id": null`), and a strict String/f64 field used
/// to make serde reject the whole signal silently (the strategy's expiry CANCEL_ORDER was lost,
/// leaving the LIMIT order pending forever and blocking every later entry).
fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// One reduce-only take-profit ladder level. `fraction` is the share of the initial position
/// quantity to close at `price` (qty is computed by the engine once sizing is known).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TpLevel {
    #[serde(default)]
    pub price: f64,
    #[serde(default)]
    pub fraction: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub qty: f64,
    #[serde(default, skip_serializing_if = "omit_false")]
    pub done: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cid: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Signal {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub action: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub symbol: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub order_type: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_zero_f64"
    )]
    pub price: f64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_zero_f64"
    )]
    pub qty: f64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_zero_f64"
    )]
    pub notional: f64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_zero_f64"
    )]
    pub margin_usd: f64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_zero_f64"
    )]
    pub risk_pct: f64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    pub leverage: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub margin_mode: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_zero_f64"
    )]
    pub sl: f64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_zero_f64"
    )]
    pub tp: f64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_zero_f64"
    )]
    pub trail_pct: f64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_zero_f64"
    )]
    pub be_pct: f64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_zero_f64"
    )]
    pub fraction: f64,
    #[serde(
        default,
        rename = "order_id",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub order_ref: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub reason: String,
    // ---- extended order controls (all optional / backward compatible) ----
    #[serde(default, deserialize_with = "null_default", skip_serializing_if = "is_zero_f64")]
    pub stop_price: f64,
    #[serde(default, deserialize_with = "null_default", skip_serializing_if = "is_zero_f64")]
    pub activation_price: f64,
    #[serde(default, deserialize_with = "null_default", skip_serializing_if = "is_zero_f64")]
    pub callback_rate: f64,
    #[serde(default, deserialize_with = "null_default", skip_serializing_if = "String::is_empty")]
    pub time_in_force: String,
    #[serde(default, deserialize_with = "null_default", skip_serializing_if = "omit_false")]
    pub post_only: bool,
    #[serde(default, deserialize_with = "null_default", skip_serializing_if = "is_zero_f64")]
    pub iceberg_qty: f64,
    #[serde(default, deserialize_with = "null_default", skip_serializing_if = "omit_false")]
    pub reduce_only: bool,
    #[serde(default, deserialize_with = "null_default", skip_serializing_if = "Vec::is_empty")]
    pub tp_ladder: Vec<TpLevel>,
    #[serde(default, deserialize_with = "null_default", skip_serializing_if = "Vec::is_empty")]
    pub orders: Vec<Signal>,
}

#[cfg(test)]
mod signal_tests {
    use super::*;

    #[test]
    fn signal_treats_null_fields_as_omitted() {
        // Exact payload the stock Python SDK emits for cancel_order(symbol="SOLUSDT").
        let s: Signal =
            serde_json::from_str(r#"{"action":"CANCEL_ORDER","symbol":"SOLUSDT","order_id":null}"#)
                .unwrap();
        assert_eq!(s.action, "CANCEL_ORDER");
        assert_eq!(s.symbol, "SOLUSDT");
        assert!(s.order_ref.is_empty());
        let s: Signal = serde_json::from_str(
            r#"{"action":"LONG","symbol":"SOLUSDT","sl":null,"tp":null,"reason":null}"#,
        )
        .unwrap();
        assert_eq!(s.action, "LONG");
        assert_eq!(s.sl, 0.0);
        assert_eq!(s.tp, 0.0);
        assert!(s.reason.is_empty());
    }
}

pub type Accounting = String;
pub const ACCOUNTING_EXACT: &str = "EXACT";
pub const ACCOUNTING_ESTIMATED: &str = "ESTIMATED";
pub const ACCOUNTING_MIXED: &str = "MIXED";
pub const ACCOUNTING_SIMULATED: &str = "SIMULATED";
pub const ACCOUNTING_UNKNOWN: &str = "UNKNOWN";

pub fn accounting_label(fee_exact: bool, pnl_exact: bool, simulated: bool) -> Accounting {
    if simulated {
        ACCOUNTING_SIMULATED.to_string()
    } else if fee_exact && pnl_exact {
        ACCOUNTING_EXACT.to_string()
    } else if fee_exact || pnl_exact {
        ACCOUNTING_MIXED.to_string()
    } else {
        ACCOUNTING_ESTIMATED.to_string()
    }
}

/// One protection snapshot (SL/TP) recorded during a backtest position's life.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ProtMark {
    #[serde(default)]
    pub t: i64,
    #[serde(default)]
    pub sl: f64,
    #[serde(default)]
    pub tp: f64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Position {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub acct: String,
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub side: String,
    #[serde(default)]
    pub qty: f64,
    #[serde(default)]
    pub entry: f64,
    #[serde(default)]
    pub mark: f64,
    #[serde(default, rename = "leverage")]
    pub lev: i64,
    #[serde(default)]
    pub margin_mode: String,
    #[serde(default)]
    pub margin: f64,
    #[serde(default, rename = "sl")]
    pub sl: f64,
    #[serde(default, rename = "tp")]
    pub tp: f64,
    #[serde(default)]
    pub trail_pct: f64,
    #[serde(default)]
    pub trail_ref: f64,
    #[serde(default)]
    pub be_pct: f64,
    #[serde(default)]
    pub be_done: bool,
    #[serde(default)]
    pub opened: i64,
    #[serde(default)]
    pub fees: f64,
    /// Currency/asset of the recorded entry fees (quote asset for estimated fees, exchange-reported
    /// commission asset when exact).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fee_asset: String,
    /// Portion of `fees` that was estimated (not exchange-confirmed) and can still be corrected
    /// when the authoritative WS commission arrives late.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub entry_est_fees: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub entry_est_qty: f64,
    /// Entry/exit quantities already reconciled against exchange execution history.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub entry_corrected_qty: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub exit_corrected_qty: f64,
    #[serde(default)]
    pub entry_fee_exact: bool,
    #[serde(default)]
    pub entry_price_exact: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub accounting: Accounting,
    /// Latest authoritative exchange commission observed for this position even when denominated in
    /// a non-quote asset (amount/currency tracked for provenance; never added to quote fees).
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub observed_fee: f64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub observed_fee_asset: String,
    /// True when this position was created by reversing an opposite-side exposure and therefore
    /// must not bypass the protection checks even if SL/TP are absent.
    #[serde(default, skip_serializing_if = "omit_false")]
    pub reversal_protection_required: bool,
    #[serde(default)]
    pub funding: f64,
    #[serde(default)]
    pub liq: f64,
    #[serde(default)]
    pub risk0: f64,
    #[serde(default)]
    pub reason: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prot_hist: Vec<ProtMark>,
    /// Pending reduce-only take-profit ladder levels (engine/backtest + exchange orders live).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tp_ladder: Vec<TpLevel>,
    #[serde(default, rename = "sl_id", skip_serializing_if = "String::is_empty")]
    pub sl_id: String,
    #[serde(default, rename = "tp_id", skip_serializing_if = "String::is_empty")]
    pub tp_id: String,
    #[serde(default, skip_serializing_if = "omit_false")]
    pub adopted: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub order_cid: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub entry_order_id: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub entry_intent_ms: i64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub entry_prev_qty: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub reduced_qty: f64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub booked_fill_id: i64,
    #[serde(default, skip_serializing_if = "omit_false")]
    pub fill_attribution_gap: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub funding_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub funding_through_ms: i64,
    #[serde(default, skip_serializing_if = "omit_false")]
    pub funding_gap: bool,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub legacy_booked_id: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub legacy_funding_from: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sl_cid: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tp_cid: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub sl_n: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub tp_n: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub prot: String,
    #[serde(default, skip_serializing_if = "omit_false")]
    pub closing: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub close_cid: String,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub close_qty: f64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub close_since_ms: i64,
    /// Explicit close-intent state machine: "" (OPEN) | CLOSE_INTENT_PERSISTED | CLOSE_PENDING |
    /// CLOSE_CONFIRMED | CLOSE_FAILED | CLOSE_UNKNOWN | RECONCILIATION_REQUIRED. Additive JSON field
    /// (defaults to "" for legacy positions).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub close_state: String,
    /// Close execution quantity already booked from the close order (cumulative, monotonic). Used to
    /// settle partial close executions exactly once across WS/REST/reconciliation/restart.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub close_applied_qty: f64,
    /// Notional of `close_applied_qty`, to price later increments of the same close order.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub close_applied_notional: f64,
    /// Identity of the close order (exchange order id if known, else client id) used together with the
    /// cumulative quantity as the persistent execution deduplication key.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub close_order_id: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub unprot_since: i64,
    #[serde(default, rename = "-", skip)]
    pub last_px: f64,
    #[serde(skip)]
    pub breach: i64,
    #[serde(skip)]
    pub last_sl_up: i64,
}

impl Position {
    pub fn dir(&self) -> f64 {
        if self.side == "SHORT" {
            -1.0
        } else {
            1.0
        }
    }
    pub fn upnl(&self) -> f64 {
        if self.mark <= 0.0 {
            return 0.0;
        }
        (self.mark - self.entry) * self.qty * self.dir()
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Order {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub acct: String,
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub side: String,
    #[serde(default)]
    pub action: String,
    #[serde(default, rename = "type")]
    pub typ: String,
    #[serde(default)]
    pub price: f64,
    #[serde(default)]
    pub qty: f64,
    #[serde(default, rename = "sl")]
    pub sl: f64,
    #[serde(default, rename = "tp")]
    pub tp: f64,
    #[serde(default)]
    pub trail_pct: f64,
    #[serde(default)]
    pub be_pct: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub stop_price: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub activation_price: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub callback_rate: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub trail_ref: f64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub time_in_force: String,
    #[serde(default, skip_serializing_if = "omit_false")]
    pub post_only: bool,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub iceberg_qty: f64,
    #[serde(default, skip_serializing_if = "omit_false")]
    pub reduce_only: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tp_ladder: Vec<TpLevel>,
    #[serde(default, rename = "leverage")]
    pub lev: i64,
    #[serde(default)]
    pub margin_mode: String,
    #[serde(default)]
    pub created: i64,
    #[serde(default)]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub exch_id: String,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub reserved: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub exec_qty: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub avg_px: f64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub updated: i64,
    /// Why the order was cancelled / rejected (user cancel, exchange reject, protection failure...).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cancel_reason: String,
}

pub const ST_PENDING_SUBMIT: &str = "PENDING_SUBMIT";
pub const ST_UNKNOWN: &str = "UNKNOWN";
pub const ST_CANCEL_PENDING: &str = "CANCEL_PENDING";

#[derive(Clone, Debug, Default)]
pub struct Quote {
    pub last: f64,
    pub mark: f64,
    pub bid: f64,
    pub ask: f64,
    pub last_recv: i64,
    pub mark_recv: i64,
    pub book_recv: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Trade {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub acct: String,
    #[serde(default)]
    pub strategy: String,
    #[serde(default)]
    pub mode: Mode,
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub side: String,
    #[serde(default)]
    pub qty: f64,
    #[serde(default)]
    pub entry: f64,
    #[serde(default)]
    pub exit: f64,
    #[serde(default, rename = "pnl")]
    pub pnl: f64,
    #[serde(default)]
    pub fees: f64,
    /// Currency/asset of the recorded fees.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fee_asset: String,
    #[serde(default)]
    pub funding: f64,
    #[serde(default)]
    pub net: f64,
    #[serde(default)]
    pub fee_exact: bool,
    #[serde(default)]
    pub pnl_exact: bool,
    #[serde(default, skip_serializing_if = "omit_false", rename = "funding_exact")]
    pub funding_exact: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub accounting: Accounting,
    #[serde(default)]
    pub risk: f64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prot_hist: Vec<ProtMark>,
    #[serde(default, rename = "leverage")]
    pub lev: i64,
    #[serde(default)]
    pub opened: i64,
    #[serde(default)]
    pub closed: i64,
    #[serde(default)]
    pub entry_reason: String,
    #[serde(default)]
    pub exit_reason: String,
    /// Portion of `fees` that was modeled/estimated rather than exchange-confirmed.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub estimated_fee: f64,
    /// Estimated part of entry vs exit fees (partitioned for history corrections).
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub estimated_entry_fee: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub estimated_exit_fee: f64,
    /// Entry/exit quantities already reconciled against exchange execution history.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub entry_corrected_qty: f64,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub exit_corrected_qty: f64,
    /// Portion of `pnl` that was modeled/estimated rather than exchange-confirmed.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub estimated_pnl: f64,
    /// Portion of `funding` not yet exchange-confirmed.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub estimated_funding: f64,
    /// Authoritative exchange commission amount/asset observed for this trade (may be non-quote;
    /// informational provenance and never blindly summed into quote fees).
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub exchange_fee: f64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub exchange_fee_asset: String,
    /// Exchange fill ids already applied/corrected into this closed trade (replay dedupe).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fill_ids: Vec<i64>,
    /// Quantity of the trade already reconciled against exchange execution history.
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub corrected_qty: f64,
    /// Funding transaction ids already applied to this (possibly closed) trade.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub funding_ids: Vec<String>,
    /// Close order identity used to attribute historical executions to this closed trade.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub close_order_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub entry_order_cid: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub entry_order_id: i64,
}

impl Trade {
    pub fn accounting_status(&self) -> Accounting {
        if !self.accounting.is_empty() {
            return self.accounting.clone();
        }
        if self.mode == SIM || self.mode == BACKTEST {
            return ACCOUNTING_SIMULATED.to_string();
        }
        ACCOUNTING_UNKNOWN.to_string()
    }
}

/// Returns the quote asset of a symbol from the conventional quote suffixes (empty if unknown).
pub fn quote_asset(sym: &str) -> String {
    for q in ["USDT", "USDC", "FDUSD", "BUSD", "USD"] {
        if sym.ends_with(q) {
            return q.to_string();
        }
    }
    String::new()
}

static IDC: AtomicU64 = AtomicU64::new(0);

pub fn new_id(prefix: &str) -> String {
    format!(
        "{}{:x}{:x}",
        prefix,
        now_ms(),
        IDC.fetch_add(1, Ordering::SeqCst) + 1
    )
}
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn decimals(step: f64) -> i32 {
    if !step.is_finite() {
        return 0;
    }
    let s = fmt_float(step, -1);
    match s.find('.') {
        Some(i) => (s.len() - i - 1) as i32,
        None => 0,
    }
}

/// Go strconv.FormatFloat(v, 'f', prec, 64) with prec = -1 meaning shortest.
pub fn fmt_float(v: f64, prec: i32) -> String {
    if prec < 0 {
        let mut s = format!("{}", v);
        if !s.contains('.')
            && !s.contains('e')
            && !s.contains('E')
            && !s.contains("inf")
            && !s.contains("NaN")
        {
            // Go 'f' -1 format for whole numbers prints without ".0"
        }
        if let Some(stripped) = s.strip_suffix(".0") {
            s = stripped.to_string();
        }
        s
    } else {
        format!("{:.*}", prec as usize, v)
    }
}

pub fn floor_step(v: f64, step: f64) -> f64 {
    if step <= 0.0 {
        return v;
    }
    let d = 10f64.powi(decimals(step));
    ((v / step + 1e-9).floor() * step * d).round() / d
}
pub fn nearest(v: f64, step: f64) -> f64 {
    if step <= 0.0 {
        return v;
    }
    let d = 10f64.powi(decimals(step));
    ((v / step).round() * step * d).round() / d
}
pub fn fmt_step(v: f64, step: f64) -> String {
    fmt_float(v, decimals(step))
}
/// Go: xt.F - ParseFloat ignoring errors (0 on error).
pub fn f(s: &str) -> f64 {
    s.trim().parse::<f64>().unwrap_or(0.0)
}

#[derive(Clone, Debug, Default)]
pub struct Interval {
    pub raw: String,
    pub kind: String,
    pub ms: i64,
    pub n: f64,
}

fn native_ms(raw: &str) -> Option<i64> {
    Some(match raw {
        "1m" => 60000,
        "3m" => 180000,
        "5m" => 300000,
        "15m" => 900000,
        "30m" => 1800000,
        "1h" => 3600000,
        "2h" => 7200000,
        "4h" => 14400000,
        "6h" => 21600000,
        "8h" => 28800000,
        "12h" => 43200000,
        "1d" => 86400000,
        "3d" => 259200000,
        "1w" => 604800000,
        "1M" => 2592000000,
        _ => return None,
    })
}

pub fn parse_interval(s: &str) -> Result<Interval, String> {
    if s.is_empty() {
        return Err("empty interval".into());
    }
    for p in ["tick:", "vol:", "range:"] {
        if let Some(rest) = s.strip_prefix(p) {
            let n: f64 = rest.parse().map_err(|_| format!("bad interval {:?}", s))?;
            if !(n > 0.0) || !n.is_finite() {
                return Err(format!("bad interval {:?}", s));
            }
            return Ok(Interval {
                raw: s.to_string(),
                kind: p.trim_end_matches(':').to_string(),
                ms: 0,
                n,
            });
        }
    }
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() && b[i].is_ascii_digit() {
        i += 1;
    }
    if i == 0 || i == b.len() {
        return Err(format!(
            "bad interval {:?} (examples: 1m 7s 250ms 4h tick:100 vol:50 range:10)",
            s
        ));
    }
    let n: i64 = s[..i].parse().unwrap_or(0);
    let unit: i64 = match &s[i..] {
        "ms" => 1,
        "s" => 1000,
        "m" => 60000,
        "h" => 3600000,
        "d" => 86400000,
        "w" => 604800000,
        "M" => {
            if n != 1 {
                return Err("only 1M supported for months".into());
            }
            return Ok(Interval {
                raw: s.to_string(),
                kind: "time".into(),
                ms: native_ms("1M").unwrap(),
                n: 0.0,
            });
        }
        _ => return Err(format!("bad interval unit in {:?}", s)),
    };
    if n <= 0 {
        return Err(format!("bad interval {:?}", s));
    }
    Ok(Interval {
        raw: s.to_string(),
        kind: "time".into(),
        ms: n * unit,
        n: 0.0,
    })
}

impl Interval {
    pub fn native(&self) -> bool {
        native_ms(&self.raw).is_some()
    }
    pub fn start(&self, ts: i64) -> i64 {
        if self.raw == "1M" {
            use chrono::{Datelike, TimeZone, Utc};
            let t = Utc.timestamp_millis_opt(ts).unwrap();
            return Utc
                .with_ymd_and_hms(t.year(), t.month(), 1, 0, 0, 0)
                .unwrap()
                .timestamp_millis();
        }
        let off = if self.raw == "1w" { 4 * 86400000 } else { 0 };
        ((ts - off) / self.ms) * self.ms + off
    }
    pub fn end(&self, start: i64) -> i64 {
        if self.raw == "1M" {
            use chrono::{Datelike, TimeZone, Utc};
            let t = Utc.timestamp_millis_opt(start).unwrap();
            let (y, m) = if t.month() == 12 {
                (t.year() + 1, 1)
            } else {
                (t.year(), t.month() + 1)
            };
            return Utc
                .with_ymd_and_hms(y, m, 1, 0, 0, 0)
                .unwrap()
                .timestamp_millis();
        }
        start + self.ms
    }
}

pub fn to_json_map<K: Into<String>, V: Into<Value>>(
    m: impl IntoIterator<Item = (K, V)>,
) -> serde_json::Map<String, Value> {
    let mut out = serde_json::Map::new();
    for (k, v) in m {
        out.insert(k.into(), v.into());
    }
    out
}

pub type PathBufAlias = PathBuf;
pub type HashMapAlias<K, V> = HashMap<K, V>;

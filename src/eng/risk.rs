//! Risk config, effective merge and reports (Go: internal/eng/risk.go).
use crate::bn;
use crate::xt;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct RiskCfg {
    pub capital: f64,
    pub leverage: i64,
    pub max_leverage: i64,
    pub margin_mode: String,
    pub risk_pct: f64,
    pub min_rr: f64,
    pub require_sl: bool,
    pub max_positions: i64,
    pub max_exposure_x: f64,
    pub max_notional: f64,
    pub daily_loss_pct: f64,
    pub max_drawdown_pct: f64,
    pub max_data_age_ms: i64,
    pub allow_symbols: Vec<String>,
    pub taker_fee: f64,
    pub maker_fee: f64,
    pub slippage_bps: f64,
    pub mmr: f64,
    pub max_trade_risk_pct: f64,
    pub max_account_risk_pct: f64,
}
impl Default for RiskCfg {
    fn default() -> Self {
        RiskCfg {
            capital: 0.0,
            leverage: 0,
            max_leverage: 0,
            margin_mode: String::new(),
            risk_pct: 0.0,
            min_rr: 0.0,
            require_sl: false,
            max_positions: 0,
            max_exposure_x: 0.0,
            max_notional: 0.0,
            daily_loss_pct: 0.0,
            max_drawdown_pct: 0.0,
            max_data_age_ms: 0,
            allow_symbols: Vec::new(),
            taker_fee: 0.0,
            maker_fee: 0.0,
            slippage_bps: 0.0,
            mmr: 0.0,
            max_trade_risk_pct: 0.0,
            max_account_risk_pct: 0.0,
        }
    }
}

pub const DEFAULT_MAX_TRADE_RISK_PCT: f64 = 2.0;
pub const DEFAULT_MAX_ACCOUNT_RISK_PCT: f64 = 6.0;

pub fn default_risk() -> RiskCfg {
    RiskCfg {
        capital: 1000.0,
        leverage: 10,
        max_leverage: 50,
        margin_mode: "ISOLATED".into(),
        risk_pct: 1.0,
        require_sl: true,
        max_trade_risk_pct: DEFAULT_MAX_TRADE_RISK_PCT,
        max_account_risk_pct: DEFAULT_MAX_ACCOUNT_RISK_PCT,
        max_positions: 5,
        max_exposure_x: 20.0,
        daily_loss_pct: 10.0,
        max_drawdown_pct: 30.0,
        max_data_age_ms: 5000,
        taker_fee: 0.0005,
        maker_fee: 0.0002,
        slippage_bps: 2.0,
        mmr: 0.005,
        ..Default::default()
    }
}

pub fn min_nz_f(a: f64, b: f64) -> f64 {
    if a <= 0.0 {
        b
    } else if b <= 0.0 {
        a
    } else {
        a.min(b)
    }
}
pub fn min_nz_i(a: i64, b: i64) -> i64 {
    if a <= 0 {
        b
    } else if b <= 0 {
        a
    } else {
        a.min(b)
    }
}

/// Merges a strategy override onto the global config.
pub fn effective(g: &RiskCfg, s: &RiskCfg) -> RiskCfg {
    let mut r = g.clone();
    if s.capital > 0.0 {
        r.capital = s.capital;
    }
    if s.leverage > 0 {
        r.leverage = s.leverage;
    }
    if !s.margin_mode.is_empty() {
        r.margin_mode = s.margin_mode.clone();
    }
    if s.risk_pct > 0.0 {
        r.risk_pct = s.risk_pct;
    }
    if s.min_rr > 0.0 {
        r.min_rr = s.min_rr;
    }
    r.require_sl = g.require_sl || s.require_sl;
    r.max_leverage = min_nz_i(g.max_leverage, s.max_leverage);
    r.max_positions = min_nz_i(g.max_positions, s.max_positions);
    r.max_exposure_x = min_nz_f(g.max_exposure_x, s.max_exposure_x);
    r.max_notional = min_nz_f(g.max_notional, s.max_notional);
    r.daily_loss_pct = min_nz_f(g.daily_loss_pct, s.daily_loss_pct);
    r.max_drawdown_pct = min_nz_f(g.max_drawdown_pct, s.max_drawdown_pct);
    if s.max_data_age_ms > 0 {
        r.max_data_age_ms = min_nz_f(g.max_data_age_ms as f64, s.max_data_age_ms as f64) as i64;
    }
    if r.max_data_age_ms <= 0 {
        r.max_data_age_ms = default_risk().max_data_age_ms;
    }
    if !s.allow_symbols.is_empty() {
        r.allow_symbols = s.allow_symbols.clone();
    }
    if s.taker_fee > 0.0 {
        r.taker_fee = s.taker_fee;
    }
    if s.maker_fee > 0.0 {
        r.maker_fee = s.maker_fee;
    }
    if s.slippage_bps > 0.0 {
        r.slippage_bps = s.slippage_bps;
    }
    if s.mmr > 0.0 {
        r.mmr = s.mmr;
    }
    r.max_trade_risk_pct = min_nz_f(g.max_trade_risk_pct, s.max_trade_risk_pct);
    r.max_account_risk_pct = min_nz_f(g.max_account_risk_pct, s.max_account_risk_pct);
    if r.max_trade_risk_pct <= 0.0 {
        r.max_trade_risk_pct = DEFAULT_MAX_TRADE_RISK_PCT;
    }
    if r.max_account_risk_pct <= 0.0 {
        r.max_account_risk_pct = DEFAULT_MAX_ACCOUNT_RISK_PCT;
    }
    // Normalize known aliases (CROSS/CROSSED -> CROSS) to the internal form; unknown values are
    // left untouched so later validation rejects them explicitly instead of silently substituting.
    r.margin_mode = match crate::eng::margin::parse_margin_mode(&r.margin_mode) {
        Ok(m) => m.internal_name().to_string(),
        Err(_) => r.margin_mode.trim().to_ascii_uppercase(),
    };
    if r.leverage > r.max_leverage && r.max_leverage > 0 {
        r.leverage = r.max_leverage;
    }
    r
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct AccountingCounts {
    pub exact_trades: i64,
    pub mixed_trades: i64,
    pub estimated_trades: i64,
    pub simulated_trades: i64,
    pub unknown_trades: i64,
    pub funding_exact_trades: i64,
}

impl AccountingCounts {
    pub fn add(&mut self, a: &str) {
        match a {
            xt::ACCOUNTING_EXACT => self.exact_trades += 1,
            xt::ACCOUNTING_MIXED => self.mixed_trades += 1,
            xt::ACCOUNTING_ESTIMATED => self.estimated_trades += 1,
            xt::ACCOUNTING_SIMULATED => self.simulated_trades += 1,
            _ => self.unknown_trades += 1,
        }
    }
    pub fn remove(&mut self, a: &str) {
        match a {
            xt::ACCOUNTING_EXACT => self.exact_trades = (self.exact_trades - 1).max(0),
            xt::ACCOUNTING_MIXED => self.mixed_trades = (self.mixed_trades - 1).max(0),
            xt::ACCOUNTING_ESTIMATED => self.estimated_trades = (self.estimated_trades - 1).max(0),
            xt::ACCOUNTING_SIMULATED => self.simulated_trades = (self.simulated_trades - 1).max(0),
            _ => self.unknown_trades = (self.unknown_trades - 1).max(0),
        }
    }
    pub fn total(&self) -> i64 {
        self.exact_trades
            + self.mixed_trades
            + self.estimated_trades
            + self.simulated_trades
            + self.unknown_trades
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Report {
    pub acct: String,
    pub strategy: String,
    pub mode: xt::Mode,
    pub from: i64,
    pub to: i64,
    pub initial: f64,
    #[serde(rename = "final", alias = "final_balance")]
    pub final_balance: f64,
    pub net_pnl: f64,
    pub roi_pct: f64,
    pub trades: i64,
    #[serde(flatten)]
    pub accounting: AccountingCounts,
    pub wins: i64,
    pub losses: i64,
    pub win_rate_pct: f64,
    pub profit_factor: f64,
    pub avg_win: f64,
    pub avg_loss: f64,
    pub avg_rr: f64,
    pub fees: f64,
    pub funding: f64,
    pub max_drawdown: f64,
    pub max_drawdown_pct: f64,
    pub avg_duration_ms: i64,
    pub equity_curve: Vec<[f64; 2]>,
    pub trade_list: Vec<xt::Trade>,
    pub warnings: Vec<String>,
}

/// Computes statistics from the closed trades (and an equity curve if available).
pub fn build_report(
    initial: f64,
    acct: &str,
    strategy: &str,
    mode: &str,
    trades: &[xt::Trade],
    curve: &[[f64; 2]],
) -> Report {
    let mut r = Report {
        acct: acct.to_string(),
        strategy: strategy.to_string(),
        mode: mode.to_string(),
        initial,
        equity_curve: curve.to_vec(),
        trade_list: trades.to_vec(),
        trades: trades.len() as i64,
        ..Default::default()
    };
    let (mut gw, mut gl, mut rr_sum, mut dur) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
    let mut rr_n = 0i64;
    let mut eq = initial;
    let mut peak = initial;
    for (i, t) in trades.iter().enumerate() {
        r.accounting.add(&t.accounting_status());
        if t.funding_exact {
            r.accounting.funding_exact_trades += 1;
        }
        r.net_pnl += t.net;
        r.fees += t.fees;
        r.funding += t.funding;
        dur += (t.closed - t.opened) as f64;
        if t.net > 0.0 {
            r.wins += 1;
            gw += t.net;
        } else {
            r.losses += 1;
            gl += -t.net;
        }
        if t.risk > 0.0 {
            rr_sum += t.net / t.risk;
            rr_n += 1;
        }
        eq += t.net;
        peak = peak.max(eq);
        let d = peak - eq;
        if d > r.max_drawdown {
            r.max_drawdown = d;
            if peak > 0.0 {
                r.max_drawdown_pct = d / peak * 100.0;
            }
        }
        if i == 0 {
            r.from = t.opened;
        }
        r.to = t.closed;
    }
    if curve.len() > 1 {
        peak = curve[0][1];
        r.max_drawdown = 0.0;
        r.max_drawdown_pct = 0.0;
        for p in curve {
            peak = peak.max(p[1]);
            let d = peak - p[1];
            if d > r.max_drawdown {
                r.max_drawdown = d;
                if peak > 0.0 {
                    r.max_drawdown_pct = d / peak * 100.0;
                }
            }
        }
    }
    if r.trades > 0 {
        r.win_rate_pct = r.wins as f64 / r.trades as f64 * 100.0;
        r.avg_duration_ms = (dur / r.trades as f64) as i64;
    }
    if r.wins > 0 {
        r.avg_win = gw / r.wins as f64;
    }
    if r.losses > 0 {
        r.avg_loss = gl / r.losses as f64;
    }
    if gl > 0.0 {
        r.profit_factor = gw / gl;
    } else if gw > 0.0 {
        r.profit_factor = 9999.0;
    }
    if rr_n > 0 {
        r.avg_rr = rr_sum / rr_n as f64;
    }
    r.final_balance = initial + r.net_pnl;
    if initial > 0.0 {
        r.roi_pct = r.net_pnl / initial * 100.0;
    }
    r
}

fn fmt_g(v: f64) -> String {
    // Go %.8g
    if v == 0.0 {
        return "0".into();
    }
    let a = v.abs();
    if a >= 1e-4 && a < 1e8 {
        let mut s = format!("{:.8}", v);
        while s.contains('.') && s.ends_with('0') {
            s.pop();
        }
        if s.ends_with('.') {
            s.pop();
        }
        s
    } else {
        let s = format!("{:e}", v);
        // convert Go exponent form to e-05 style: Rust gives e-5
        if let Some(pos) = s.find('e') {
            let (m, e) = s.split_at(pos);
            let exp = &e[1..];
            let neg = exp.starts_with('-');
            let digits = exp.trim_start_matches(['+', '-']);
            let pad = if digits.len() < 2 {
                format!("0{}", digits)
            } else {
                digits.to_string()
            };
            format!("{}e{}{}", m, if neg { "-" } else { "+" }, pad)
        } else {
            s
        }
    }
}

fn csv_field(s: &str) -> String {
    if s.contains(',') || s.contains('"') || s.contains('\n') || s.contains('\r') {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

pub fn trades_csv(trades: &[xt::Trade]) -> String {
    let mut sb = String::new();
    let header = [
        "id",
        "acct",
        "mode",
        "symbol",
        "side",
        "qty",
        "entry",
        "exit",
        "pnl",
        "fees",
        "funding",
        "net",
        "risk",
        "leverage",
        "opened_ms",
        "closed_ms",
        "entry_reason",
        "exit_reason",
        "accounting",
        "fee_exact",
        "pnl_exact",
        "funding_exact",
    ];
    sb.push_str(&header.join(","));
    sb.push('\n');
    for t in trades {
        let row = [
            t.id.clone(),
            t.acct.clone(),
            t.mode.clone(),
            t.symbol.clone(),
            t.side.clone(),
            fmt_g(t.qty),
            fmt_g(t.entry),
            fmt_g(t.exit),
            fmt_g(t.pnl),
            fmt_g(t.fees),
            fmt_g(t.funding),
            fmt_g(t.net),
            fmt_g(t.risk),
            t.lev.to_string(),
            t.opened.to_string(),
            t.closed.to_string(),
            t.entry_reason.clone(),
            t.exit_reason.clone(),
            t.accounting_status(),
            t.fee_exact.to_string(),
            t.pnl_exact.to_string(),
            t.funding_exact.to_string(),
        ];
        let line: Vec<String> = row.iter().map(|x| csv_field(x)).collect();
        sb.push_str(&line.join(","));
        sb.push('\n');
    }
    sb
}

// ===== exchange adapter =====

pub use crate::bn::{APIError, Client, Env, ExPos, IncomeRec, OrderResp, UserTrade};

#[derive(Clone, Debug, Default)]
pub struct OrderReq {
    pub symbol: String,
    pub side: String,
    pub typ: String,
    pub qty: f64,
    pub price: f64,
    pub reduce_only: bool,
    pub cid: String,
    pub stop_price: f64,
    pub activation_price: f64,
    pub callback_rate: f64,
    pub time_in_force: String,
    pub post_only: bool,
    pub iceberg_qty: f64,
}

#[derive(Clone, Debug, Default)]
pub struct OrderState {
    pub exch_id: String,
    pub cid: String,
    pub symbol: String,
    pub side: String,
    pub status: String,
    pub avg_price: f64,
    pub exec_qty: f64,
    pub orig_qty: f64,
    pub price: f64,
    pub reduce_only: bool,
    /// Commission reported by the exchange event (None = unknown: may NOT be labelled exact).
    pub commission: Option<f64>,
    /// Currency/asset of the reported commission (empty = unknown/legacy). A commission in a
    /// non-quote asset must never be accounted as quote currency.
    pub commission_asset: String,
    /// Realized PnL reported by the exchange event (None = unknown).
    pub realized: Option<f64>,
}
impl OrderState {
    pub fn terminal(&self) -> bool {
        matches!(
            self.status.as_str(),
            "FILLED" | "CANCELED" | "EXPIRED" | "REJECTED" | "EXPIRED_IN_MATCH"
        )
    }
}

#[derive(Clone, Debug, Default)]
pub struct ProtectOrder {
    pub id: String,
    pub cid: String,
    pub symbol: String,
    pub typ: String,
    pub side: String,
    pub trigger: f64,
    /// Quantity covered by the protective order. 0 = close-position (whole position: valid for any
    /// position size); a non-zero value must match the remaining position quantity.
    pub qty: f64,
}

#[derive(Debug, Clone)]
pub enum ExchangeError {
    NotFound,
    Bn(String),
}
impl std::fmt::Display for ExchangeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExchangeError::NotFound => write!(f, "order not found on exchange"),
            ExchangeError::Bn(s) => write!(f, "{}", s),
        }
    }
}
pub type ExResult<T> = Result<T, ExchangeError>;

#[async_trait::async_trait]
pub trait Exchange: Send + Sync {
    fn name(&self) -> String;
    async fn setup(&self, sym: &str, lev: i64, margin_mode: &str) -> ExResult<()>;
    async fn submit(&self, r: OrderReq) -> (OrderState, Option<ExchangeError>);
    async fn query(&self, sym: &str, cid: &str) -> ExResult<OrderState>;
    async fn cancel(&self, sym: &str, cid: &str) -> ExResult<OrderState>;
    async fn amend(
        &self,
        sym: &str,
        cid: &str,
        _price: f64,
        _qty: f64,
        _stop_price: f64,
    ) -> ExResult<OrderState> {
        let _ = (sym, cid);
        Err(ExchangeError::Bn("amend not supported by exchange adapter".into()))
    }
    async fn open_orders(&self, sym: &str) -> ExResult<Vec<OrderState>>;
    async fn protect(
        &self,
        sym: &str,
        close_side: &str,
        typ: &str,
        trigger: f64,
        cid: &str,
    ) -> ExResult<String>;
    async fn protections(&self, sym: &str) -> ExResult<Vec<ProtectOrder>>;
    async fn cancel_protect(&self, sym: &str, id: &str) -> ExResult<()>;
    async fn positions(&self) -> ExResult<std::collections::HashMap<String, ExPos>>;
    async fn balance(&self) -> ExResult<(f64, f64)>;
    async fn trades_since(&self, sym: &str, from: i64) -> ExResult<Vec<UserTrade>>;
    async fn funding_income(&self, sym: &str, from: i64, through: i64) -> ExResult<Vec<IncomeRec>> {
        let _ = (sym, from, through);
        Ok(Vec::new())
    }
    async fn funding_income_opt(
        &self,
        sym: &str,
        from: i64,
        through: i64,
    ) -> Option<ExResult<Vec<IncomeRec>>> {
        Some(self.funding_income(sym, from, through).await)
    }
}

pub trait SymTable: Send + Sync {
    fn get(&self, sym: &str) -> Option<bn::SymbolInfo>;
}

pub struct BnExchange {
    pub c: Arc<Client>,
    pub syms: Arc<dyn SymTable>,
    pub taker: f64,
    pub label: String,
}

/// A protective order only counts as ACTIVE when its type, closing side (never empty), positive
/// finite trigger and quantity (0 = close-position covering any qty) all match the position.
pub fn protection_valid(p: &xt::Position, o: &ProtectOrder, is_sl: bool) -> bool {
    let close_side = if p.side == "LONG" { "SELL" } else { "BUY" };
    let want_type = if is_sl {
        "STOP_MARKET"
    } else {
        "TAKE_PROFIT_MARKET"
    };
    let want_trigger = if is_sl { p.sl } else { p.tp };
    let side_ok = !o.side.is_empty() && o.side.eq_ignore_ascii_case(close_side);
    let qty_ok = o.qty <= 0.0 || (o.qty - p.qty).abs() <= 1e-9;
    o.typ == want_type
        && o.trigger > 0.0
        && o.trigger.is_finite()
        && (o.trigger - want_trigger).abs() < 1e-9
        && side_ok
        && qty_ok
}

fn to_state(o: &OrderResp) -> OrderState {
    OrderState {
        exch_id: o.order_id.to_string(),
        cid: o.client_id.clone(),
        symbol: o.symbol.clone(),
        side: o.side.clone(),
        status: o.status.clone(),
        avg_price: o.avg_price,
        exec_qty: o.exec_qty,
        orig_qty: o.orig_qty,
        price: o.price,
        reduce_only: o.reduce_only,
        commission: None,
        commission_asset: String::new(),
        realized: None,
    }
}

impl BnExchange {
    fn info(&self, sym: &str) -> ExResult<bn::SymbolInfo> {
        match self.syms.get(sym) {
            Some(i) => Ok(i),
            None => Err(ExchangeError::Bn(format!("unknown symbol {}", sym))),
        }
    }
}

fn bn_err(e: bn::Error) -> ExchangeError {
    ExchangeError::Bn(e.to_string())
}

#[async_trait::async_trait]
impl Exchange for BnExchange {
    fn name(&self) -> String {
        self.label.clone()
    }
    async fn setup(&self, sym: &str, lev: i64, margin_mode: &str) -> ExResult<()> {
        self.c
            .set_margin_type(sym, margin_mode)
            .await
            .map_err(|e| ExchangeError::Bn(format!("set margin type: {}", e)))?;
        self.c
            .set_leverage(sym, lev)
            .await
            .map_err(|e| ExchangeError::Bn(format!("set leverage: {}", e)))?;
        Ok(())
    }
    async fn submit(&self, r: OrderReq) -> (OrderState, Option<ExchangeError>) {
        let info = match self.info(&r.symbol) {
            Ok(i) => i,
            Err(e) => return (OrderState::default(), Some(e)),
        };
        let mut p = bn::rest::Params::new();
        p.insert("symbol".into(), r.symbol.clone());
        p.insert("side".into(), r.side.clone());
        p.insert("type".into(), r.typ.clone());
        // MARKET orders must use MARKET_LOT_SIZE precision when the exchange publishes it.
        let step = if r.typ == "MARKET" && info.market_step > 0.0 {
            info.market_step
        } else {
            info.step
        };
        p.insert("quantity".into(), xt::fmt_step(r.qty, step));
        p.insert("newClientOrderId".into(), r.cid.clone());
        let typ = r.typ.to_uppercase();
        let stop_like = matches!(
            typ.as_str(),
            "STOP" | "STOP_MARKET" | "STOP_LIMIT" | "TAKE_PROFIT" | "TAKE_PROFIT_MARKET" | "TRAILING_STOP_MARKET"
        );
        let needs_price = matches!(typ.as_str(), "LIMIT" | "STOP" | "STOP_LIMIT" | "TAKE_PROFIT");
        if needs_price && r.price > 0.0 {
            p.insert("price".into(), xt::fmt_step(r.price, info.tick));
        }
        if r.stop_price > 0.0 {
            p.insert("stopPrice".into(), xt::fmt_step(r.stop_price, info.tick));
        }
        let tif = if r.post_only {
            "GTX".to_string()
        } else if !r.time_in_force.trim().is_empty() {
            r.time_in_force.trim().to_uppercase()
        } else if needs_price {
            "GTC".to_string()
        } else {
            String::new()
        };
        if !tif.is_empty() && !matches!(typ.as_str(), "MARKET" | "STOP_MARKET" | "TAKE_PROFIT_MARKET" | "TRAILING_STOP_MARKET") {
            p.insert("timeInForce".into(), tif);
        }
        if r.activation_price > 0.0 {
            p.insert("activationPrice".into(), xt::fmt_step(r.activation_price, info.tick));
        }
        if r.callback_rate > 0.0 {
            p.insert("callbackRate".into(), format!("{}", r.callback_rate));
        }
        if r.iceberg_qty > 0.0 {
            p.insert("icebergQty".into(), xt::fmt_step(r.iceberg_qty, step));
        }
        if stop_like {
            p.insert("workingType".into(), "MARK_PRICE".into());
        }
        if r.reduce_only || typ == "TRAILING_STOP_MARKET" {
            if r.reduce_only {
                p.insert("reduceOnly".into(), "true".into());
            }
        }
        match self.c.new_order(&mut p).await {
            Ok(o) => {
                let mut st = to_state(&o);
                if st.cid.is_empty() {
                    st.cid = r.cid.clone();
                }
                (st, None)
            }
            Err(e) => (OrderState::default(), Some(bn_err(e))),
        }
    }
    async fn query(&self, sym: &str, cid: &str) -> ExResult<OrderState> {
        match self.c.get_order_by_cid(sym, cid).await {
            Ok(o) => Ok(to_state(&o)),
            Err(e) if bn::is_unknown_order(&e) => Err(ExchangeError::NotFound),
            Err(e) => Err(bn_err(e)),
        }
    }
    async fn cancel(&self, sym: &str, cid: &str) -> ExResult<OrderState> {
        match self.c.cancel_order_by_cid(sym, cid).await {
            Ok(o) => Ok(to_state(&o)),
            Err(e) if bn::is_unknown_order(&e) => Err(ExchangeError::NotFound),
            Err(e) => Err(bn_err(e)),
        }
    }
    async fn amend(
        &self,
        sym: &str,
        cid: &str,
        price: f64,
        qty: f64,
        stop_price: f64,
    ) -> ExResult<OrderState> {
        let info = self.info(sym)?;
        let mut p = bn::rest::Params::new();
        p.insert("symbol".into(), sym.into());
        p.insert("origClientOrderId".into(), cid.into());
        if qty > 0.0 {
            let step = if info.market_step > 0.0 { info.market_step } else { info.step };
            p.insert("quantity".into(), xt::fmt_step(qty, step));
        }
        if price > 0.0 {
            p.insert("price".into(), xt::fmt_step(price, info.tick));
        }
        if stop_price > 0.0 {
            p.insert("stopPrice".into(), xt::fmt_step(stop_price, info.tick));
        }
        match self.c.amend_order(&mut p).await {
            Ok(o) => Ok(to_state(&o)),
            Err(e) => Err(bn_err(e)),
        }
    }
    async fn open_orders(&self, sym: &str) -> ExResult<Vec<OrderState>> {
        let l = self.c.open_orders(sym).await.map_err(bn_err)?;
        Ok(l.iter().map(to_state).collect())
    }
    async fn protect(
        &self,
        sym: &str,
        close_side: &str,
        typ: &str,
        trigger: f64,
        cid: &str,
    ) -> ExResult<String> {
        let info = self.info(sym)?;
        let mut p = bn::rest::Params::new();
        p.insert("symbol".into(), sym.into());
        p.insert("side".into(), close_side.into());
        p.insert("type".into(), typ.into());
        p.insert("triggerPrice".into(), xt::fmt_step(trigger, info.tick));
        // Demo/real USD-M algoOrder currently rejects closePosition=true with -4509 when no
        // position exists yet. A quantity+reduceOnly conditional stop identifies the exact
        // position to cover and works when the position exists; refuse to place protection without
        // a real position quantity (never guess a lot size).
        let ppos = self
            .c
            .position_risk()
            .await
            .map_err(bn_err)?
            .into_iter()
            .find(|x| x.symbol == sym && x.amt != 0.0);
        let Some(pos) = ppos else {
            return Err(ExchangeError::Bn(format!(
                "cannot place protection on {}: no open exchange position",
                sym
            )));
        };
        let qty = pos.amt.abs();
        let step = if info.market_step > 0.0 {
            info.market_step
        } else {
            info.step
        };
        p.insert("quantity".into(), xt::fmt_step(qty, step));
        p.insert("reduceOnly".into(), "true".into());
        p.insert("workingType".into(), "MARK_PRICE".into());
        p.insert("clientAlgoId".into(), cid.into());
        self.c.new_algo(&mut p).await.map_err(bn_err)
    }
    async fn protections(&self, sym: &str) -> ExResult<Vec<ProtectOrder>> {
        let l = self.c.open_algo_orders(sym).await.map_err(bn_err)?;
        Ok(l.into_iter()
            .map(|a| ProtectOrder {
                id: a.id,
                cid: a.cid,
                symbol: a.symbol,
                typ: a.typ,
                side: a.side,
                trigger: a.trigger,
                qty: if a.close_position { 0.0 } else { a.qty },
            })
            .collect())
    }
    async fn cancel_protect(&self, _sym: &str, id: &str) -> ExResult<()> {
        match self.c.cancel_algo(id).await {
            Ok(()) => Ok(()),
            Err(bn::Error::Api(ae)) if ae.code == -2011 => Ok(()),
            Err(e) => Err(bn_err(e)),
        }
    }
    async fn positions(&self) -> ExResult<std::collections::HashMap<String, ExPos>> {
        let l = self.c.position_risk().await.map_err(bn_err)?;
        let mut m = std::collections::HashMap::new();
        for p in l {
            if p.amt != 0.0 {
                m.insert(p.symbol.clone(), p);
            }
        }
        Ok(m)
    }
    async fn balance(&self) -> ExResult<(f64, f64)> {
        self.c.balance().await.map_err(bn_err)
    }
    async fn trades_since(&self, sym: &str, from: i64) -> ExResult<Vec<UserTrade>> {
        self.c.user_trades(sym, from).await.map_err(bn_err)
    }
    async fn funding_income(&self, sym: &str, from: i64, through: i64) -> ExResult<Vec<IncomeRec>> {
        self.c
            .income(sym, "FUNDING_FEE", from, through)
            .await
            .map_err(bn_err)
    }
}

pub const PFX_ENTRY: &str = "xc";
pub const PFX_CLOSE: &str = "xx";
pub const PFX_SL: &str = "xsl";
pub const PFX_TP: &str = "xtp";

pub fn is_our_protection(cid: &str) -> bool {
    cid.starts_with(PFX_SL) || cid.starts_with(PFX_TP)
}

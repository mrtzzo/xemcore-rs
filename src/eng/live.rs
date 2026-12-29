//! Exchange-mode execution: live entry/close, protection, cancel (Go: internal/eng/live.go).
use super::*;
use crate::bn::{self, Client, OrderResp, UserTrade};
use crate::xt;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Resolution {
    Accepted,
    Rejected,
    Unknown,
}

impl Engine {
    pub fn timings(&self) -> (Vec<Duration>, Duration, Duration) {
        let s = self.st.lock().unwrap();
        (s.confirm_delays.clone(), s.unknown_grace, s.protect_grace)
    }

    pub fn set_busy(&self, acct: &str, sym: &str, op: &str) -> bool {
        let mut s = self.st.lock().unwrap();
        if let Some(a) = s.accts.get_mut(acct) {
            if a.is_busy(sym) {
                return false;
            }
            a.busy.insert(sym.to_string(), op.to_string());
            return true;
        }
        false
    }
    pub fn clear_busy(&self, acct: &str, sym: &str) {
        let mut s = self.st.lock().unwrap();
        if let Some(a) = s.accts.get_mut(acct) {
            a.busy.remove(sym);
        }
    }
    pub fn set_busy_mut(a: &mut Account, sym: &str, op: &str) -> bool {
        if a.is_busy(sym) {
            return false;
        }
        a.busy.insert(sym.to_string(), op.to_string());
        true
    }
    pub fn touch(&self, acct: &str, sym: &str) {
        let mut s = self.st.lock().unwrap();
        if let Some(a) = s.accts.get_mut(acct) {
            a.touch(sym);
        }
    }

    async fn confirm(
        &self,
        ex: &Arc<dyn Exchange>,
        sym: &str,
        cid: &str,
    ) -> (OrderState, Option<ExchangeError>) {
        let delays = self.timings().0;
        let mut last_err: Option<ExchangeError> = None;
        for d in delays {
            if !d.is_zero() {
                tokio::time::sleep(d).await;
            }
            match ex.query(sym, cid).await {
                Ok(st) => {
                    if st.terminal() {
                        return (st, None);
                    }
                    last_err = None;
                }
                Err(ExchangeError::NotFound) => {
                    return (OrderState::default(), Some(ExchangeError::NotFound))
                }
                Err(e) => last_err = Some(e),
            }
        }
        // final check
        match ex.query(sym, cid).await {
            Ok(st) => (st, None),
            Err(ExchangeError::NotFound) => (OrderState::default(), Some(ExchangeError::NotFound)),
            Err(e) => {
                let _ = last_err;
                (OrderState::default(), Some(e))
            }
        }
    }

    async fn resolve_submit(
        &self,
        ex: &Arc<dyn Exchange>,
        sym: &str,
        cid: &str,
        submit_err: Option<ExchangeError>,
    ) -> (OrderState, Resolution) {
        match submit_err {
            None => (OrderState::default(), Resolution::Accepted),
            Some(e) => match ex.query(sym, cid).await {
                Ok(st) => (st, Resolution::Accepted),
                Err(ExchangeError::NotFound) => {
                    let (_, unknown, _) = self.timings();
                    let grace = unknown.min(Duration::from_secs(2));
                    tokio::time::sleep(grace).await;
                    match ex.query(sym, cid).await {
                        Ok(st) => (st, Resolution::Accepted),
                        Err(ExchangeError::NotFound) => {
                            // Still not found after the ambiguity grace period: the outcome cannot be
                            // proven as rejected (a slow/unknown-cid exchange path may have accepted
                            // it), so keep it explicitly UNKNOWN for reconciliation instead of
                            // deleting tracking and risking a duplicate order.
                            (OrderState::default(), Resolution::Unknown)
                        }
                        Err(_) => (OrderState::default(), Resolution::Unknown),
                    }
                }
                Err(_) => (OrderState::default(), Resolution::Unknown),
            },
        }
    }

    async fn poll_terminal(
        &self,
        ex: &Arc<dyn Exchange>,
        sym: &str,
        cid: &str,
        mut st: OrderState,
    ) -> OrderState {
        if st.terminal() {
            return st;
        }
        let delays = self.timings().0;
        for d in delays {
            if !d.is_zero() {
                tokio::time::sleep(d).await;
            }
            if let Ok(n) = ex.query(sym, cid).await {
                st = n;
                if st.terminal() {
                    return st;
                }
            }
        }
        st
    }

    pub async fn exec_live(&self, acct: &str, s: &xt::Signal) -> Result_ {
        match s.action.as_str() {
            "LONG" | "SHORT" => self.open_live(acct, s).await,
            "CLOSE" => {
                self.close_live(acct, &s.symbol, 1.0, &or_str(&s.reason, "signal CLOSE"))
                    .await
            }
            "PARTIAL_CLOSE" => {
                if s.fraction <= 0.0 || s.fraction >= 1.0 {
                    return rej("PARTIAL_CLOSE needs 0 < fraction < 1");
                }
                self.close_live(
                    acct,
                    &s.symbol,
                    s.fraction,
                    &or_str(&s.reason, "signal PARTIAL_CLOSE"),
                )
                .await
            }
            "UPDATE_SL" => self.update_prot_live(acct, s, true, false).await,
            "UPDATE_TP" => self.update_prot_live(acct, s, false, false).await,
            "CANCEL_ORDER" => self.cancel_live(acct, s).await,
            "BATCH" | "BATCH_ORDERS" => {
                if s.orders.is_empty() {
                    return rej("BATCH needs a non-empty orders list");
                }
                for one in &s.orders {
                    if one.action.is_empty() || matches!(one.action.as_str(), "BATCH" | "BATCH_ORDERS") {
                        return rej("BATCH item needs an action");
                    }
                    let r = match one.action.as_str() {
                        "LONG" | "SHORT" => self.open_live(acct, one).await,
                        "CLOSE" => self.close_live(acct, &one.symbol, 1.0, &or_str(&one.reason, "signal CLOSE")).await,
                        "PARTIAL_CLOSE" => self.close_live(acct, &one.symbol, one.fraction, &or_str(&one.reason, "signal PARTIAL_CLOSE")).await,
                        "CANCEL_ORDER" => self.cancel_live(acct, one).await,
                        _ => rej(format!("unsupported BATCH item action {:?}", one.action)),
                    };
                    if !r.ok {
                        return r;
                    }
                }
                ok()
            }
            "AMEND_ORDER" | "MODIFY_ORDER" => {
                let key = if !s.order_ref.is_empty() { s.order_ref.clone() } else { s.id.clone() };
                let (mode, sym) = {
                    let st = self.st.lock().unwrap();
                    let Some(a) = st.accts.get(acct) else { return rej("unknown account"); };
                    let Some(o) = a.ord.get(&key) else { return rej(format!("order {:?} not found for amend", key)); };
                    (a.raw.mode.clone(), o.symbol.clone())
                };
                let ex = match self.exchange(&mode) {
                    Some(e) => e,
                    None => return rej("exchange unavailable"),
                };
                match ex.amend(&sym, &key, s.price, s.qty, s.stop_price).await {
                    Ok(ost) => {
                        let mut st = self.st.lock().unwrap();
                        if let Some(a) = st.accts.get_mut(acct) {
                            if let Some(o) = a.ord.get_mut(&key) {
                                if s.price > 0.0 { o.price = s.price; }
                                if s.stop_price > 0.0 { o.stop_price = s.stop_price; }
                                if s.qty > 0.0 { o.qty = s.qty; }
                                if s.activation_price > 0.0 { o.activation_price = s.activation_price; }
                                if s.callback_rate > 0.0 { o.callback_rate = s.callback_rate; }
                                o.updated = self.now();
                                if !ost.status.is_empty() { o.status = ost.status; }
                                a.dirty = true;
                                let _ = self.persist_err(a);
                            }
                        }
                        Result_ { ok: true, reason: String::new(), id: key, retry: false }
                    }
                    Err(e) => rej(format!("amend order failed: {}", e)),
                }
            }
            "SET_TP_LADDER" | "TP_LADDER" => {
                self.set_tp_ladder_live(acct, &s.symbol, &s.tp_ladder).await
            }
            _ => rej(format!("unknown action {:?}", s.action)),
        }
    }

    pub fn apply_entry_state(&self, a: &mut Account, o: &mut xt::Order, st: &OrderState) -> bool {
        // cumulative executed qty is monotonic: never move it backwards on a reordered/stale message
        let stale = st.exec_qty < o.exec_qty;
        let new_exec = if st.exec_qty > o.exec_qty {
            st.exec_qty
        } else {
            o.exec_qty
        };
        let changed = new_exec != o.exec_qty
            || (st.avg_price > 0.0 && o.avg_px != st.avg_price)
            || (st.terminal() && o.status != st.status);
        o.exec_qty = new_exec;
        // a stale average must not replace the one belonging to the higher cumulative quantity
        if !stale && st.avg_price > 0.0 && st.avg_price.is_finite() {
            o.avg_px = st.avg_price;
        }
        if !st.exch_id.is_empty() && o.exch_id != st.exch_id {
            o.exch_id = st.exch_id.clone();
        }
        // a terminal status is final; never downgrade a terminal order back to a non-terminal state
        if st.terminal()
            && !matches!(
                o.status.as_str(),
                "FILLED" | "CANCELED" | "EXPIRED" | "REJECTED" | "EXPIRED_IN_MATCH"
            )
        {
            o.status = st.status.clone();
        } else if !st.terminal()
            && !matches!(
                o.status.as_str(),
                "FILLED" | "CANCELED" | "EXPIRED" | "REJECTED" | "EXPIRED_IN_MATCH"
            )
            && !st.status.is_empty()
        {
            o.status = st.status.clone();
        }
        o.updated = self.now();
        if changed {
            a.dirty = true;
        }
        changed
    }

    /// Canonical entry-fill application: applies ONLY the not-yet-applied quantity of an order
    /// (monotonic cumulative exec_qty), deduplicated by exchange trade id (prefix "t:") and by a
    /// synthetic cumulative key for REST-only confirmations (prefix "c:"). Safe to call from WS,
    /// REST confirmation and reconciliation in any order, any number of times.
    ///
    /// `trade_id` > 0 is the exchange execution id (Binance trade id); 0 means a REST/cumulative
    /// confirmation without a trade id (keyed by order id + resulting cumulative qty).
    pub fn apply_entry_fills(
        &self,
        a: &mut Account,
        o_in: &xt::Order,
        exch_id: i64,
        cum_qty: f64,
        avg_px: f64,
        last_qty: f64,
        last_px: f64,
        trade_id: i64,
        fee_override: Option<f64>,
        fee_asset: &str,
    ) -> f64 {
        let mut applied_total = 0.0f64;
        let mut applied_notional = 0.0f64;
        let quote = xt::quote_asset(&o_in.symbol);
        // A commission is only an exact quote-currency amount when its asset is absent/legacy or
        // matches the symbol's quote currency. A commission in another asset (e.g. BNB) must not be
        // added to quote fees: fall back to the modeled quote estimate instead.
        let exact_asset_ok = fee_asset.is_empty()
            || quote.is_empty()
            || fee_asset.eq_ignore_ascii_case(&quote)
            || o_in.symbol.ends_with(fee_asset);
        let fee_override = if exact_asset_ok { fee_override } else { None };
        let fee_asset = if exact_asset_ok { fee_asset } else { "" };
        // A late individual execution (trade id) may arrive AFTER a REST/cumulative confirmation
        // already booked the same quantity with an estimated fee. Correct the estimated commission
        // provenance on the position exactly once per trade id instead of double-booking the qty.
        if trade_id > 0
            && last_qty > 0.0
            && last_px > 0.0
            && last_qty.is_finite()
            && last_px.is_finite()
            && cum_qty.is_finite()
            && cum_qty <= o_in.exec_qty + 1e-12
        {
            let key = format!("t:{}", trade_id);
            if !a.exec_seen(&key) {
                a.exec_mark(&key);
                if let Some(f) = fee_override {
                    if self.correct_entry_commission(a, &o_in.symbol, last_qty, f, fee_asset) {
                        a.dirty = true;
                    }
                }
            }
            return 0.0;
        }
        if !cum_qty.is_finite() || cum_qty <= o_in.exec_qty + 1e-12 {
            return 0.0;
        }
        let delta_cum = cum_qty - o_in.exec_qty;
        // 1) individual execution (WS trade id) with its own quantity/price and exchange commission.
        if trade_id > 0 && last_qty > 0.0 && last_px > 0.0 {
            let key = format!("t:{}", trade_id);
            let qty = (last_qty.min(delta_cum)).max(0.0);
            // an already booked trade id does not prove the rest of the cumulative quantity was
            // booked: fall through so the remainder is still applied
            if !a.exec_seen(&key) && qty > 0.0 {
                a.exec_mark(&key);
                let fee_exact = fee_override.is_some();
                let fee = fee_override.unwrap_or(qty * last_px * a.raw.cfg.taker_fee);
                self.add_entry_fill(
                    a, o_in, qty, last_px, fee, exch_id, true, fee_exact, fee_asset,
                );
                applied_total = qty;
                applied_notional = qty * last_px;
                if qty >= delta_cum - 1e-12 {
                    return applied_total;
                }
            }
        }
        // the commission of one execution never covers the other (missed) executions
        let fee_override = if trade_id > 0 { None } else { fee_override };
        // 2) cumulative path (REST confirmation / missed WS fills). The attached avg_px is the
        // CUMULATIVE average: derive the incremental price from the cumulative notional difference,
        // never apply the cumulative average as the price of the incremental quantity.
        let key = format!("c:{}:{}", o_in.id, format_cum(cum_qty));
        if a.exec_seen(&key) {
            return applied_total;
        }
        let rem = delta_cum - applied_total;
        if rem <= 1e-12 {
            return applied_total;
        }
        // incremental price = (cumulative notional - already booked notional) / remaining quantity
        let mut derived = false;
        let mut px = 0.0;
        if avg_px > 0.0 && (o_in.exec_qty <= 0.0 || o_in.avg_px > 0.0) {
            let inc = (cum_qty * avg_px - o_in.exec_qty * o_in.avg_px - applied_notional) / rem;
            if inc > 0.0 && inc.is_finite() {
                px = inc;
                derived = true;
            }
        }
        if !derived {
            px = if avg_px > 0.0 {
                avg_px
            } else if last_px > 0.0 {
                last_px
            } else {
                o_in.avg_px
            };
        }
        if px <= 0.0 {
            return applied_total;
        }
        a.exec_mark(&key);
        let fee_exact = fee_override.is_some();
        let fee = fee_override.unwrap_or(rem * px * a.raw.cfg.taker_fee);
        // the price is exact only when it follows from exchange averages
        self.add_entry_fill(
            a, o_in, rem, px, fee, exch_id, derived, fee_exact, fee_asset,
        );
        applied_total + rem
    }

    /// Corrects an estimated entry commission when the authoritative individual WS execution
    /// arrives after the quantity was already booked from REST/cumulative confirmation. Adjusts
    /// only the estimated portion corresponding to `qty` and marks the remainder exact once the
    /// estimated pool is exhausted.
    pub(crate) fn correct_entry_commission(
        &self,
        a: &mut Account,
        sym: &str,
        qty: f64,
        actual_fee: f64,
        fee_asset: &str,
    ) -> bool {
        if !(qty > 0.0 && qty.is_finite() && actual_fee.is_finite() && actual_fee >= 0.0) {
            return false;
        }
        let Some(p) = a.pos.get_mut(sym) else {
            return false;
        };
        if p.entry_est_qty <= 0.0 || p.entry_est_fees <= 0.0 {
            return false;
        }
        let take = qty.min(p.entry_est_qty);
        if take <= 1e-12 {
            return false;
        }
        let old_est = p.entry_est_fees * (take / p.entry_est_qty);
        let actual_part = actual_fee * (take / qty);
        let delta = actual_part - old_est;
        if delta.is_finite() {
            p.fees += delta;
            if p.fees < 0.0 && p.fees > -1e-9 {
                p.fees = 0.0;
            }
            a.raw.fees += delta;
            a.raw.balance -= delta;
        }
        p.entry_est_fees -= old_est;
        p.entry_est_qty -= take;
        if p.entry_est_fees <= 1e-12 {
            p.entry_est_fees = 0.0;
        }
        if p.entry_est_qty <= 1e-12 {
            p.entry_est_qty = 0.0;
        }
        if p.entry_est_qty <= 0.0 && p.entry_est_fees <= 0.0 {
            p.entry_fee_exact = true;
            let quote = xt::quote_asset(sym);
            if !fee_asset.is_empty() {
                p.fee_asset = fee_asset.to_string();
            } else if p.fee_asset.is_empty() && !quote.is_empty() {
                p.fee_asset = quote;
            }
        }
        a.dirty = true;
        true
    }

    /// Applies the canonical exchange order state to a tracked order AND books only the new fills.
    /// Returns true when the order state changed. Safe for WS, REST and reconcile callers.
    pub fn apply_entry_update(
        &self,
        a: &mut Account,
        oid: &str,
        st: &OrderState,
        trade_id: i64,
        last_qty: f64,
        last_px: f64,
        fee_override: Option<f64>,
    ) -> bool {
        self.apply_entry_update_detail(a, oid, st, trade_id, last_qty, last_px, fee_override)
            .0
    }

    /// Detailed update: returns `(changed, applied_qty, applied_fee, applied_fee_exact)` so callers
    /// can enforce atomic durability and correct closed-trade accounting after settlement.
    pub fn apply_entry_update_detail(
        &self,
        a: &mut Account,
        oid: &str,
        st: &OrderState,
        trade_id: i64,
        last_qty: f64,
        last_px: f64,
        fee_override: Option<f64>,
    ) -> (bool, f64, f64, bool) {
        let Some(oo) = a.ord.get(oid).cloned() else {
            return (false, 0.0, 0.0, false);
        };
        let had_pos = a.pos.contains_key(&oo.symbol);
        let fee_before = a.raw.fees;
        // book only the delta beyond what was already applied (old cumulative exec_qty on the order)
        let exch_id: i64 = st.exch_id.parse().unwrap_or(0);
        let new_exec = st.exec_qty.max(oo.exec_qty);
        let applied = self.apply_entry_fills(
            a,
            &oo,
            exch_id,
            new_exec,
            st.avg_price,
            last_qty,
            last_px,
            trade_id,
            fee_override,
            &st.commission_asset,
        );
        let applied_fee = a.raw.fees - fee_before;
        let applied_fee_exact = fee_override.is_some()
            && (st.commission_asset.is_empty()
                || xt::quote_asset(&st.symbol).is_empty()
                || st
                    .commission_asset
                    .eq_ignore_ascii_case(&xt::quote_asset(&st.symbol)));
        let unpriced = applied <= 0.0
            && new_exec > oo.exec_qty + 1e-12
            && st.avg_price <= 0.0
            && last_px <= 0.0
            && oo.avg_px <= 0.0;
        let booked_before = oo.exec_qty;
        let status_before = oo.status.clone();
        let mut oo = oo;
        let mut changed = self.apply_entry_state(a, &mut oo, st);
        if unpriced {
            // executed quantity without any price: keep the order unresolved so it is queried again
            oo.exec_qty = booked_before;
            oo.status = xt::ST_UNKNOWN.to_string();
            a.ord.insert(oid.to_string(), oo);
            a.raw
                .mark_recon("PENDING", &format!("order {} filled without a price", oid));
            a.dirty = true;
            return (true, applied, applied_fee, applied_fee_exact);
        }
        if !had_pos && oo.typ == "LIMIT" {
            if let Some(p) = a.pos.get(&oo.symbol).cloned() {
                self.record_pending_filled_audit(a, &oo, &p);
            }
        }
        if applied > 0.0 || oo.status != status_before {
            changed = true;
        }
        if st.terminal() {
            a.ord.remove(oid);
            a.dirty = true;
            return (true, applied, applied_fee, applied_fee_exact);
        }
        if changed {
            a.ord.insert(oid.to_string(), oo);
            a.dirty = true;
        }
        (changed, applied, applied_fee, applied_fee_exact)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn add_entry_fill(
        &self,
        a: &mut Account,
        o: &xt::Order,
        qty: f64,
        px: f64,
        fee: f64,
        order_id: i64,
        price_exact: bool,
        fee_exact: bool,
        fee_asset: &str,
    ) {
        if !(qty > 0.0 && px > 0.0 && qty.is_finite() && px.is_finite() && fee.is_finite()) {
            return;
        }
        let sym = o.symbol.clone();
        let quote = xt::quote_asset(&sym);
        let asset_for_fee = if fee_exact && !fee_asset.is_empty() {
            fee_asset.to_string()
        } else {
            quote.clone()
        };
        // direction of the incoming fill: explicit action first, then side fallback
        let long = match o.action.as_str() {
            "LONG" => true,
            "SHORT" => false,
            _ => o.side.eq_ignore_ascii_case("BUY"),
        };
        if let Some(p) = a.pos.get(&sym).cloned() {
            let pos_long = p.side.eq_ignore_ascii_case("LONG");
            if pos_long == long {
                let mut p = p;
                let old_qty = p.qty;
                let new_qty = old_qty + qty;
                p.entry = (p.entry * old_qty + px * qty) / new_qty;
                p.qty = new_qty;
                p.fees += fee;
                if !fee_exact {
                    p.entry_est_fees += fee;
                    p.entry_est_qty += qty;
                }
                p.entry_fee_exact = p.entry_fee_exact && fee_exact;
                p.entry_price_exact = p.entry_price_exact && price_exact;
                if fee_exact {
                    p.observed_fee = fee;
                    p.observed_fee_asset = asset_for_fee.clone();
                }
                if p.fee_asset.is_empty() {
                    p.fee_asset = asset_for_fee;
                } else if p.entry_fee_exact
                    && p.fee_asset != asset_for_fee
                    && !asset_for_fee.is_empty()
                {
                    // mixed commission assets cannot be represented as one exact asset
                    p.fee_asset = quote;
                }
                p.margin = new_qty * p.entry / p.lev.max(1) as f64;
                p.last_px = px;
                if o.sl > 0.0 {
                    p.risk0 = (p.entry - o.sl).abs() * p.qty;
                }
                p.liq = liq_price(a, &p);
                a.pos.insert(sym.clone(), p);
                a.raw.balance -= fee;
                a.raw.fees += fee;
                a.dirty = true;
                return;
            }
            // Opposite side: reduce/close the existing position (realizing PnL and releasing its
            // margin/fees) before opening any residual on the new side. The old entry price/lev
            // must never be reused for the reversed exposure.
            let old_qty = p.qty;
            let close_qty = qty.min(old_qty);
            let close_fee = if qty > 0.0 {
                fee * (close_qty / qty)
            } else {
                0.0
            };
            let fq = FillQuality {
                fee_exact,
                pnl_exact: false,
                funding_exact: false,
                simulated: false,
                realized: None,
                fee_asset: if fee_exact {
                    asset_for_fee.clone()
                } else {
                    quote
                },
            };
            // Atomic reversal: settle the old exposure WITHOUT persisting yet, then create the
            // residual opposite position, and commit settlement + residual + progress + dedupe keys
            // in one SQLite transaction. Any persist failure is surfaced (never ignored).
            let pre_state = (
                a.raw.balance,
                a.raw.realized,
                a.raw.fees,
                a.raw.wins,
                a.raw.losses,
                a.raw.gross_win,
                a.raw.gross_loss,
                a.raw.applied_execs.clone(),
                a.pos.clone(),
                a.pend.len(),
                a.raw.accounting.clone(),
            );
            let sr = self.settle_core(
                a,
                &p,
                close_qty,
                px,
                close_fee,
                "position reversed by entry fill",
                false,
                &fq,
                false,
            );
            if !sr.ok {
                // restore untouched state: reversal must never be half-applied
                a.raw.balance = pre_state.0;
                a.raw.realized = pre_state.1;
                a.raw.fees = pre_state.2;
                a.raw.wins = pre_state.3;
                a.raw.losses = pre_state.4;
                a.raw.gross_win = pre_state.5;
                a.raw.gross_loss = pre_state.6;
                a.raw.applied_execs = pre_state.7;
                a.pos = pre_state.8;
                a.pend.truncate(pre_state.9);
                a.raw.accounting = pre_state.10;
                a.raw
                    .mark_recon("PENDING", "position reversal settlement failed");
                a.dirty = true;
                return;
            }
            if qty > old_qty + 1e-12 {
                let rem = qty - old_qty;
                let rem_fee = (fee - close_fee).max(0.0);
                self.add_entry_fill(
                    a,
                    o,
                    rem,
                    px,
                    rem_fee,
                    order_id,
                    price_exact,
                    fee_exact,
                    fee_asset,
                );
                // Reversal residual must require protection even when the order carried no SL/TP.
                if let Some(np) = a.pos.get_mut(&sym) {
                    if np.side == if long { "LONG" } else { "SHORT" } {
                        np.reversal_protection_required = true;
                    }
                }
            }
            if let Err(e) = self.persist_err(a) {
                // Never claim success when reversal settlement/residual was not committed. Keep the
                // in-memory state dirty for Flush retry and surface the persistence failure.
                a.raw.mark_recon(
                    "PENDING",
                    &format!("position reversal not durable (will retry): {}", e),
                );
                a.dirty = true;
            }
            return;
        }
        let mut p = xt::Position {
            id: o.id.clone(),
            acct: a.raw.id.clone(),
            symbol: sym.clone(),
            side: if long { "LONG".into() } else { "SHORT".into() },
            qty,
            entry: px,
            mark: px,
            lev: o.lev,
            margin_mode: o.margin_mode.clone(),
            margin: qty * px / o.lev.max(1) as f64,
            sl: o.sl,
            tp: o.tp,
            trail_pct: o.trail_pct,
            trail_ref: px,
            be_pct: o.be_pct,
            opened: self.now(),
            fees: fee,
            fee_asset: asset_for_fee.clone(),
            entry_fee_exact: fee_exact,
            entry_price_exact: price_exact,
            observed_fee: if fee_exact { fee } else { 0.0 },
            observed_fee_asset: if fee_exact {
                asset_for_fee.clone()
            } else {
                String::new()
            },
            order_cid: o.id.clone(),
            entry_order_id: order_id,
            entry_intent_ms: o.created,
            reversal_protection_required: false,
            reason: o.reason.clone(),
            tp_ladder: {
                let step = self.o.syms.get(&sym).map(|i| i.step).unwrap_or(0.0);
                super::execution::fill_tp_ladder(qty, &o.tp_ladder, step)
            },
            last_px: px,
            ..Default::default()
        };
        if !fee_exact {
            p.entry_est_fees = fee;
            p.entry_est_qty = qty;
        }
        if o.sl > 0.0 {
            p.risk0 = (px - o.sl).abs() * qty;
        }
        p.liq = liq_price(a, &p);
        a.raw.balance -= fee;
        a.raw.fees += fee;
        a.pos.insert(sym.clone(), p);
        a.dirty = true;
    }

    fn short_id(id: &str) -> String {
        id.chars()
            .rev()
            .take(8)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect()
    }

    pub async fn place_protect(
        &self,
        ex: &Arc<dyn Exchange>,
        sym: &str,
        side: &str,
        typ: &str,
        trigger: f64,
        cid: &str,
    ) -> Result<String, ExchangeError> {
        ex.protect(sym, side, typ, trigger, cid).await
    }

    async fn confirm_open_fills(&self, ex: &Arc<dyn Exchange>, acct: &str, sym: &str, cid: &str) {
        let _ = (ex, acct, sym, cid);
    }

    pub async fn open_live(&self, acct: &str, s: &xt::Signal) -> Result_ {
        let mode = {
            let st = self.st.lock().unwrap();
            match st.accts.get(acct) {
                Some(a) => a.raw.mode.clone(),
                None => return rej(format!("unknown account {}", acct)),
            }
        };
        let _ = mode;
        let ex = match self.exchange(&{
            let st = self.st.lock().unwrap();
            st.accts
                .get(acct)
                .map(|a| a.raw.mode.clone())
                .unwrap_or_default()
        }) {
            Some(e) => e,
            None => return rej("exchange adapter unavailable"),
        };
        // -------- phase 1: validate + persist intent under the lock --------
        let plan = {
            let mut st = self.st.lock().unwrap();
            if !st.accts.contains_key(acct) {
                return rej(format!("unknown account {}", acct));
            }
            let mut a = st.accts.remove(acct).unwrap();
            let (pl, r) = self.validate_open(&st, &mut a, s);
            let out = match pl {
                None => {
                    st.accts.insert(acct.to_string(), a);
                    return r;
                }
                Some(pl) => pl,
            };
            let cid = out.cid.clone();
            let o = xt::Order {
                id: cid.clone(),
                acct: a.raw.id.clone(),
                symbol: out.sym.clone(),
                side: out.side.clone(),
                action: s.action.clone(),
                typ: out.otype.clone(),
                price: if matches!(out.otype.as_str(), "LIMIT" | "STOP" | "TAKE_PROFIT") { out.r#ref } else { 0.0 },
                qty: out.qty,
                sl: out.sl,
                tp: out.tp,
                trail_pct: s.trail_pct,
                be_pct: s.be_pct,
                stop_price: s.stop_price,
                activation_price: s.activation_price,
                callback_rate: s.callback_rate,
                time_in_force: s.time_in_force.clone(),
                post_only: s.post_only,
                iceberg_qty: s.iceberg_qty,
                reduce_only: false,
                tp_ladder: s.tp_ladder.clone(),
                lev: out.lev,
                margin_mode: out.mm.clone(),
                created: self.now(),
                status: xt::ST_PENDING_SUBMIT.to_string(),
                reason: out.reason.clone(),
                reserved: out.need,
                ..Default::default()
            };
            if matches!(out.otype.as_str(), "LIMIT" | "STOP" | "STOP_MARKET" | "TAKE_PROFIT" | "TAKE_PROFIT_MARKET" | "TRAILING_STOP_MARKET") {
                let mut ad = serde_json::Map::new();
                ad.insert("acct".into(), serde_json::Value::String(a.raw.id.clone()));
                ad.insert("action".into(), serde_json::Value::String("PENDING".into()));
                ad.insert("symbol".into(), serde_json::Value::String(out.sym.clone()));
                ad.insert("side".into(), serde_json::Value::String(out.side.clone()));
                ad.insert("typ".into(), serde_json::Value::String("LIMIT".into()));
                ad.insert(
                    "price".into(),
                    serde_json::Value::Number(
                        serde_json::Number::from_f64(out.r#ref).unwrap_or_else(|| 0.into()),
                    ),
                );
                ad.insert(
                    "qty".into(),
                    serde_json::Value::Number(
                        serde_json::Number::from_f64(out.qty).unwrap_or_else(|| 0.into()),
                    ),
                );
                ad.insert(
                    "reason".into(),
                    serde_json::Value::String("limit order persisted (pending submit)".into()),
                );
                ad.insert("ok".into(), serde_json::Value::Bool(true));
                ad.insert("ref".into(), serde_json::Value::String(cid.clone()));
                self.record_audit("pending", ad);
            }
            a.ord.insert(cid.clone(), o);
            a.busy.insert(out.sym.clone(), "open".into());
            a.dirty = true;
            let perr = self.persist_err(&mut a);
            st.accts.insert(acct.to_string(), a);
            if let Err(e) = perr {
                // `st` is still held here; locking again would deadlock the engine.
                let a = st.accts.get_mut(acct).unwrap();
                a.ord.remove(&cid);
                a.busy.remove(&out.sym);
                return persist_reject("new exchange entry", &e);
            }
            (out, ex.clone())
        };
        let (pl, ex) = plan;
        // -------- phase 2: exchange setup + submit (no lock held) --------
        let setup_res = ex.setup(&pl.sym, pl.lev, &pl.mm).await;
        if let Err(e) = setup_res {
            self.clear_busy(acct, &pl.sym);
            let mut st = self.st.lock().unwrap();
            if let Some(a) = st.accts.get_mut(acct) {
                a.ord.remove(&pl.cid);
                a.dirty = true;
                self.persist(a);
            }
            return rej(format!("{}", e));
        }
        let req = OrderReq {
            symbol: pl.sym.clone(),
            side: pl.side.clone(),
            typ: pl.otype.clone(),
            qty: pl.qty,
            price: pl.r#ref,
            reduce_only: false,
            cid: pl.cid.clone(),
            stop_price: pl.sig.stop_price,
            activation_price: pl.sig.activation_price,
            callback_rate: pl.sig.callback_rate,
            time_in_force: pl.sig.time_in_force.clone(),
            post_only: pl.sig.post_only,
            iceberg_qty: pl.sig.iceberg_qty,
        };
        let (submit_err,) = {
            let (st, err) = ex.submit(req).await;
            if let Some(e) = &err {
                // Code 0 = NotSent-like? treat any error as potentially ambiguous; resolve_submit queries by cid.
                (Some((e.clone(), st)),)
            } else {
                (None,)
            }
        };
        match submit_err {
            None => {}
            Some((e, _)) => {
                let (st, resolution) = self
                    .resolve_submit(&ex, &pl.sym, &pl.cid, Some(e.clone()))
                    .await;
                match resolution {
                    Resolution::Rejected => {
                        self.clear_busy(acct, &pl.sym);
                        let mut stt = self.st.lock().unwrap();
                        if let Some(a) = stt.accts.get_mut(acct) {
                            a.ord.remove(&pl.cid);
                            a.dirty = true;
                            self.persist(a);
                        }
                        self.kick(&self.mode_of(acct));
                        return rej(format!("exchange rejected order: {}", e));
                    }
                    Resolution::Unknown => {
                        let mut stt = self.st.lock().unwrap();
                        if let Some(a) = stt.accts.get_mut(acct) {
                            if let Some(o) = a.ord.get_mut(&pl.cid) {
                                o.status = xt::ST_UNKNOWN.to_string();
                            }
                            a.dirty = true;
                            self.persist(a);
                        }
                        return Result_ {
                            ok: false,
                            reason: format!("order outcome unknown (will reconcile): {}", e),
                            id: pl.cid.clone(),
                            retry: true,
                        };
                    }
                    Resolution::Accepted => {
                        let mut stt = self.st.lock().unwrap();
                        if let Some(a) = stt.accts.get_mut(acct) {
                            let _ = self.apply_entry_update(a, &pl.cid, &st, 0, 0.0, 0.0, None);
                            a.dirty = true;
                            self.persist(a);
                        }
                    }
                }
            }
        }
        // -------- phase 3: confirm fills / place protection --------
        let mut terminal = false;
        let mut last_state = OrderState::default();
        {
            let (st, err) = self.confirm(&ex, &pl.sym, &pl.cid).await;
            if err.is_none() {
                last_state = st;
                terminal = last_state.terminal();
            }
        }
        if terminal {
            let mut stt = self.st.lock().unwrap();
            if stt.accts.contains_key(acct) {
                let mut a = stt.accts.remove(acct).unwrap();
                if a.ord.contains_key(&pl.cid) {
                    self.apply_entry_update(&mut a, &pl.cid, &last_state, 0, 0.0, 0.0, None);
                }
                a.busy.remove(&pl.sym);
                a.dirty = true;
                self.persist(&mut a);
                stt.accts.insert(acct.to_string(), a);
            }
        } else {
            // still working (LIMIT): keep the pending order and book what already executed
            let mut executed = false;
            {
                let mut stt = self.st.lock().unwrap();
                if let Some(a) = stt.accts.get_mut(acct) {
                    if last_state.status.is_empty() {
                        // confirmation failed: leave it for reconcile to query
                        if let Some(o) = a.ord.get_mut(&pl.cid) {
                            o.status = xt::ST_UNKNOWN.to_string();
                        }
                    } else {
                        self.apply_entry_update(a, &pl.cid, &last_state, 0, 0.0, 0.0, None);
                        executed = last_state.exec_qty > 0.0;
                    }
                    a.busy.remove(&pl.sym);
                    a.dirty = true;
                    self.persist(a);
                }
            }
            if executed {
                let _ = self.ensure_protection(acct, &pl.sym).await;
            }
            self.kick(&self.mode_of(acct));
            return Result_ {
                ok: true,
                reason: "order working".into(),
                id: pl.cid.clone(),
                retry: false,
            };
        }
        self.kick(&self.mode_of(acct));
        // protection
        let protection = self.ensure_protection(acct, &pl.sym).await;
        Result_ {
            // the entry executed, so it stays `ok`; an unconfirmed protection is stated
            ok: true,
            reason: match protection {
                Ok(()) => String::new(),
                Err(e) => format!("filled, protection NOT confirmed: {}", e),
            },
            id: pl.cid,
            retry: false,
        }
    }

    fn mode_of(&self, acct: &str) -> String {
        let st = self.st.lock().unwrap();
        st.accts
            .get(acct)
            .map(|a| a.raw.mode.clone())
            .unwrap_or_default()
    }

    /// Ensures the position has the native SL/TP on the exchange. Protection state is only marked
    /// "OK" after the exchange confirms the protective order is present AND valid (type, trigger,
    /// closing side, positive trigger). Query failures are never treated as "no orders". Failure marks
    /// FAILED and engages the fail-closed risk gate (`kill`); the fail-safe (emergency close) runs
    /// only after `protect_grace` has elapsed.
    /// Plans cancellation of our stale/invalid or duplicate protective orders. Manual orders
    /// (empty/foreign client id) are NEVER cancelled; a duplicated manual protective order is
    /// surfaced as unresolved (fail closed) instead.
    pub(crate) fn protection_cancel_plan(
        p: &xt::Position,
        list: &[ProtectOrder],
    ) -> (Vec<ProtectOrder>, bool) {
        let mut cancel_ids: Vec<String> = Vec::new();
        let mut add = |id: &str| {
            if !cancel_ids.iter().any(|x| x == id) {
                cancel_ids.push(id.to_string());
            }
        };
        let mut manual_dup = false;
        for is_sl in [true, false] {
            let valid: Vec<&ProtectOrder> = list
                .iter()
                .filter(|o| protection_valid(p, o, is_sl))
                .collect();
            if valid.is_empty() {
                continue;
            }
            // keep a valid manual order when present; otherwise keep the first valid ours
            let keep = valid
                .iter()
                .position(|o| !is_our_protection(&o.cid))
                .unwrap_or(0);
            for (i, o) in valid.iter().enumerate() {
                if i == keep {
                    continue;
                }
                if is_our_protection(&o.cid) {
                    add(&o.id);
                } else {
                    manual_dup = true;
                }
            }
        }
        // any of our protective orders that match neither the desired SL nor TP is stale/invalid
        for o in list {
            if is_our_protection(&o.cid)
                && !protection_valid(p, o, true)
                && !protection_valid(p, o, false)
            {
                add(&o.id);
            }
        }
        let cancel = list
            .iter()
            .filter(|o| cancel_ids.iter().any(|x| x == &o.id))
            .cloned()
            .collect();
        (cancel, manual_dup)
    }

    /// Cancels stale/duplicate managed protective orders, re-queries authoritatively, places any
    /// missing SL/TP and verifies the resulting set. Any cancel/query/placement failure is an Err
    /// (fail closed). Manual empty/foreign-cid orders are preserved and re-verified.
    pub(crate) async fn enforce_protection_orders(
        &self,
        ex: &Arc<dyn Exchange>,
        sym: &str,
        p: &xt::Position,
        mut list: Vec<ProtectOrder>,
    ) -> Result<(), String> {
        if p.reversal_protection_required && p.sl <= 0.0 && p.tp <= 0.0 {
            return Err("reversed position has no protective SL/TP configured".into());
        }
        for attempt in 0..2 {
            let (cancel, manual_dup) = Self::protection_cancel_plan(p, &list);
            if !cancel.is_empty() {
                if attempt > 0 {
                    return Err(
                        "stale/duplicate protective orders still present after cancellation".into(),
                    );
                }
                for o in cancel {
                    if let Err(e) = ex.cancel_protect(sym, &o.id).await {
                        return Err(format!(
                            "cancel stale/duplicate protective order {} failed: {}",
                            o.id, e
                        ));
                    }
                }
                list = ex
                    .protections(sym)
                    .await
                    .map_err(|e| format!("protection verification query failed: {}", e))?;
                continue;
            }
            if manual_dup {
                return Err("duplicate unmanaged protective orders present".into());
            }
            break;
        }
        let close_side = if p.side == "LONG" { "SELL" } else { "BUY" };
        let has_sl = p.sl <= 0.0 || list.iter().any(|o| protection_valid(p, o, true));
        if !has_sl {
            let cid = format!("{}{}", PFX_SL, Self::short_id(&p.id));
            ex.protect(sym, close_side, "STOP_MARKET", p.sl, &cid)
                .await
                .map_err(|e| format!("SL protection rejected: {}", e))?;
            // request acknowledged only: confirm it is actually listed and valid before claiming protection
            list = ex
                .protections(sym)
                .await
                .map_err(|e| format!("SL protection verification query failed: {}", e))?;
            if !list.iter().any(|o| protection_valid(p, o, true)) {
                return Err(
                    "SL protective order not visible/valid on exchange after placement".into(),
                );
            }
        }
        let has_tp = p.tp <= 0.0 || list.iter().any(|o| protection_valid(p, o, false));
        if !has_tp {
            let cid = format!("{}{}", PFX_TP, Self::short_id(&p.id));
            ex.protect(sym, close_side, "TAKE_PROFIT_MARKET", p.tp, &cid)
                .await
                .map_err(|e| format!("TP protection rejected: {}", e))?;
            list = ex
                .protections(sym)
                .await
                .map_err(|e| format!("TP protection verification query failed: {}", e))?;
            if !list.iter().any(|o| protection_valid(p, o, false)) {
                return Err(
                    "TP protective order not visible/valid on exchange after placement".into(),
                );
            }
        }
        let (remaining_cancel, manual_dup) = Self::protection_cancel_plan(p, &list);
        if !remaining_cancel.is_empty() || manual_dup {
            return Err("stale or duplicate protective orders present after verification".into());
        }
        Ok(())
    }

    /// Ensures each TP-ladder level exists as a reduce-only LIMIT order on the exchange.
    /// Existing matching orders (same price/qty, reduce-only) are adopted instead of duplicated.
    pub async fn ensure_tp_ladder_live(&self, acct: &str, sym: &str) -> Result<(), String> {
        let (mode, p) = {
            let st = self.st.lock().unwrap();
            let Some(a) = st.accts.get(acct) else {
                return Err("account missing".into());
            };
            let Some(p) = a.pos.get(sym).cloned() else {
                return Ok(());
            };
            (a.raw.mode.clone(), p)
        };
        if p.tp_ladder.is_empty() || p.closing {
            return Ok(());
        }
        let ex = self
            .exchange(&mode)
            .ok_or_else(|| "exchange unavailable".to_string())?;
        let open = ex
            .open_orders(sym)
            .await
            .map_err(|e| format!("tp ladder open_orders failed: {}", e))?;
        let info = self.o.syms.get(sym).unwrap_or_default();
        let close_side = if p.side == "LONG" { "SELL" } else { "BUY" };
        let mut updates: Vec<(usize, String, bool)> = Vec::new();
        for (i, lv) in p.tp_ladder.iter().enumerate() {
            if lv.done || lv.qty <= 0.0 || lv.price <= 0.0 {
                continue;
            }
            if !lv.cid.is_empty() && open.iter().any(|o| o.cid == lv.cid) {
                continue;
            }
            if let Some(m) = open.iter().find(|o| {
                o.reduce_only
                    && (o.price - lv.price).abs() <= info.tick.max(1e-9)
                    && (o.orig_qty - lv.qty).abs() <= 1e-9
                    && o.side.eq_ignore_ascii_case(close_side)
            }) {
                updates.push((i, m.cid.clone(), false));
                continue;
            }
            let cid = if lv.cid.is_empty() {
                xt::new_id("xtp")
            } else {
                lv.cid.clone()
            };
            let req = OrderReq {
                symbol: sym.to_string(),
                side: close_side.to_string(),
                typ: "LIMIT".into(),
                qty: lv.qty,
                price: lv.price,
                reduce_only: true,
                cid: cid.clone(),
                stop_price: 0.0,
                activation_price: 0.0,
                callback_rate: 0.0,
                time_in_force: "GTC".into(),
                post_only: false,
                iceberg_qty: 0.0,
            };
            let (ost, err) = ex.submit(req).await;
            if let Some(e) = err {
                return Err(format!("tp ladder level {} placement failed: {}", lv.price, e));
            }
            updates.push((i, cid, ost.status == "FILLED"));
        }
        if !updates.is_empty() {
            let mut st = self.st.lock().unwrap();
            if let Some(a) = st.accts.get_mut(acct) {
                if let Some(pm) = a.pos.get_mut(sym) {
                    for (i, cid, done) in updates {
                        if let Some(l) = pm.tp_ladder.get_mut(i) {
                            l.cid = cid;
                            if done {
                                l.done = true;
                            }
                        }
                    }
                    a.dirty = true;
                    let _ = self.persist_err(a);
                }
            }
        }
        Ok(())
    }

    pub async fn set_tp_ladder_live(
        &self,
        acct: &str,
        sym: &str,
        levels: &[xt::TpLevel],
    ) -> Result_ {
        let (p0, info) = {
            let st = self.st.lock().unwrap();
            let Some(a) = st.accts.get(acct) else {
                return rej("unknown account");
            };
            let Some(p) = a.pos.get(sym) else {
                return rej(format!("no position on {}", sym));
            };
            (p.clone(), self.o.syms.get(sym).unwrap_or_default())
        };
        if levels.is_empty() {
            return rej("tp_ladder is empty");
        }
        let long = p0.side == "LONG";
        let mut norm = Vec::new();
        let mut sum = 0.0f64;
        for lv in levels {
            let px = xt::nearest(lv.price, info.tick);
            if !(px > 0.0 && px.is_finite()) || !(lv.fraction > 0.0 && lv.fraction.is_finite()) {
                return rej("tp_ladder level needs price > 0 and fraction > 0");
            }
            if (long && px <= p0.entry) || (!long && px >= p0.entry) {
                return rej(format!("tp_ladder level {} is on the wrong side of entry {}", px, p0.entry));
            }
            if sum + lv.fraction > 1.000001 {
                return rej("tp_ladder fractions sum > 1.0");
            }
            sum += lv.fraction;
            norm.push(xt::TpLevel { price: px, fraction: lv.fraction, qty: 0.0, done: false, cid: String::new() });
        }
        let filled = super::execution::fill_tp_ladder(p0.qty, &norm, info.step);
        let old_cids: Vec<String> = p0
            .tp_ladder
            .iter()
            .filter(|l| !l.done && !l.cid.is_empty())
            .map(|l| l.cid.clone())
            .collect();
        let mode = {
            let mut st = self.st.lock().unwrap();
            let Some(a) = st.accts.get_mut(acct) else {
                return rej("unknown account");
            };
            if let Some(pm) = a.pos.get_mut(sym) {
                pm.tp_ladder = filled;
                pm.prot = String::new();
                a.dirty = true;
                if let Err(e) = self.persist_err(a) {
                    return persist_reject("set tp ladder", &e);
                }
                a.raw.mode.clone()
            } else {
                return rej(format!("no position on {}", sym));
            }
        };
        if !old_cids.is_empty() {
            if let Some(ex) = self.exchange(&mode) {
                for c in old_cids {
                    let _ = ex.cancel(sym, &c).await;
                }
            }
        }
        if let Err(e) = self.ensure_tp_ladder_live(acct, sym).await {
            return rej(e);
        }
        if let Err(e) = self.ensure_protection(acct, sym).await {
            return rej(e);
        }
        ok()
    }

    pub async fn ensure_protection(&self, acct: &str, sym: &str) -> Result<(), String> {
        let mode = self.mode_of(acct);
        let ex = self
            .exchange(&mode)
            .ok_or_else(|| "exchange unavailable".to_string())?;
        let (p, protect_grace) = {
            let st = self.st.lock().unwrap();
            let a = st.accts.get(acct).ok_or("account missing")?;
            let Some(p) = a.pos.get(sym).cloned() else {
                return Ok(());
            };
            if p.closing {
                return Ok(());
            }
            if p.sl <= 0.0 && p.tp <= 0.0 {
                if p.reversal_protection_required {
                    // Reversed exposure with no protective levels cannot be confirmed; fail closed
                    // instead of silently bypassing the protection gate.
                    let err = "reversed position requires SL/TP levels before protection can be established";
                    let protect_grace = st.protect_grace;
                    drop(st);
                    self.set_prot_state(acct, sym, "FAILED", err);
                    self.set_kill(true);
                    let _ = self
                        .enforce_protection_fail_safe(acct, sym, protect_grace, err.to_string())
                        .await;
                    return Err(err.to_string());
                }
                return Ok(());
            }
            (p, st.protect_grace)
        };
        // query the exchange for the current protective orders (a failure is NOT "none exist")
        let prots = match ex.protections(sym).await {
            Ok(v) => v,
            Err(e) => {
                self.set_prot_state(
                    acct,
                    sym,
                    "FAILED",
                    &format!("protections query failed: {}", e),
                );
                self.set_kill(true);
                return Err(format!("protections query failed: {}", e));
            }
        };
        if let Err(err_msg) = self.enforce_protection_orders(&ex, sym, &p, prots).await {
            // fail closed: mark FAILED, block further risk exposure, run fail-safe after protect_grace
            self.set_prot_state(acct, sym, "FAILED", &err_msg);
            self.set_kill(true);
            self.enforce_protection_fail_safe(acct, sym, protect_grace, err_msg.clone())
                .await;
            return Err(err_msg);
        }
        self.set_prot_state(acct, sym, "OK", "");
        if let Err(e) = self.ensure_tp_ladder_live(acct, sym).await {
            self.log.log(
                2,
                "tp ladder placement failed",
                &[("acct", acct.to_string()), ("sym", sym.to_string()), ("err", e)],
            );
        }
        Ok(())
    }

    /// Explicit fail-safe after protection failure: observe protect_grace and, once expired (and
    /// the position is not already closing), emergency-close the unprotected exposure. Returns true
    /// when the grace period had expired.
    async fn enforce_protection_fail_safe(
        &self,
        acct: &str,
        sym: &str,
        protect_grace: Duration,
        err_msg: String,
    ) -> bool {
        let expired = {
            let mut st = self.st.lock().unwrap();
            if let Some(a) = st.accts.get_mut(acct) {
                if let Some(pm) = a.pos.get_mut(sym) {
                    if pm.unprot_since == 0 {
                        pm.unprot_since = self.now();
                    }
                    self.now() - pm.unprot_since >= protect_grace.as_millis() as i64 && !pm.closing
                } else {
                    false
                }
            } else {
                false
            }
        };
        if expired {
            self.log.log(
                2,
                "protection FAILED past grace; emergency close",
                &[
                    ("acct", acct.to_string()),
                    ("sym", sym.to_string()),
                    ("err", err_msg),
                ],
            );
            let _ = self
                .emergency_close(acct, sym, "protection failed (protect_grace expired)")
                .await;
        }
        expired
    }

    fn set_prot_state(&self, acct: &str, sym: &str, state: &str, err: &str) {
        let mut st = self.st.lock().unwrap();
        if let Some(a) = st.accts.get_mut(acct) {
            if let Some(p) = a.pos.get_mut(sym) {
                p.prot = state.to_string();
                if state == "OK" {
                    p.unprot_since = 0;
                } else if p.unprot_since == 0 {
                    p.unprot_since = self.now();
                }
                a.dirty = true;
                if state != "OK" {
                    self.log.log(
                        2,
                        "position protection not established",
                        &[
                            ("acct", acct.to_string()),
                            ("sym", sym.to_string()),
                            ("err", err.to_string()),
                        ],
                    );
                } else {
                    let _ = err;
                }
            }
        }
    }

    /// Cancels our protective orders after a close. A failed/uncertain cancellation is reported as an
    /// error (never silently ignored) so the caller knows protection state cannot be confirmed; the
    /// exchange-side tracking is left intact for reconciliation.
    pub async fn clear_protections(&self, mode: &str, sym: &str) -> Result<(), String> {
        let ex = self
            .exchange(mode)
            .ok_or_else(|| "exchange unavailable".to_string())?;
        let prots = match ex.protections(sym).await {
            Ok(v) => v,
            Err(e) => return Err(format!("protections query failed: {}", e)),
        };
        let mut first_err: Option<String> = None;
        for o in prots {
            if is_our_protection(&o.cid) {
                if let Err(e) = ex.cancel_protect(sym, &o.id).await {
                    if first_err.is_none() {
                        first_err = Some(format!("cancel protect {} failed: {}", o.id, e));
                    }
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Books the not-yet-applied executed quantity of the active close order exactly once.
    /// Returns `(applied_qty, position_closed)`. Deduplication key combines the close order identity
    /// (exchange order id, else client id) and the cumulative executed quantity (`x:<order>:<cum>`),
    /// persisted with the position/account in the same SQLite transaction as the settlement.
    pub(crate) fn apply_close_execution(
        &self,
        a: &mut Account,
        sym: &str,
        term: &OrderState,
        order_key: &str,
        reason: &str,
    ) -> (f64, bool) {
        self.apply_close_execution_tid(a, sym, term, order_key, 0, reason)
    }

    /// Same as apply_close_execution, with an optional individual exchange trade id. When a trade id
    /// is supplied it is recorded as its own persistent dedup identity (`x:<order>:t:<tid>`) so a
    /// replayed individual execution can never be applied twice.
    pub(crate) fn apply_close_execution_tid(
        &self,
        a: &mut Account,
        sym: &str,
        term: &OrderState,
        order_key: &str,
        trade_id: i64,
        reason: &str,
    ) -> (f64, bool) {
        let Some(p) = a.pos.get(sym).cloned() else {
            return (0.0, false);
        };
        let total = term.exec_qty.max(p.close_applied_qty);
        let delta = total - p.close_applied_qty;
        if delta <= 1e-12 {
            return (0.0, false);
        }
        let key = if trade_id > 0 {
            format!("x:{}:t:{}", order_key, trade_id)
        } else {
            format!("x:{}:{}", order_key, format_cum(total))
        };
        let already = a.exec_seen(&key);
        let qty = delta.min(p.qty);
        if qty <= 1e-12 {
            return (0.0, false);
        }
        if !already {
            a.exec_mark(&key);
        }
        // term.avg_price is cumulative: derive the price of the incremental quantity
        let prev = p.close_applied_qty;
        let mut exit = term.avg_price;
        if term.avg_price > 0.0 && prev > 0.0 && p.close_applied_notional > 0.0 {
            let inc = (total * term.avg_price - p.close_applied_notional) / delta;
            if inc > 0.0 && inc.is_finite() {
                exit = inc;
            }
        }
        if !(exit > 0.0 && exit.is_finite()) {
            exit = if p.mark > 0.0 { p.mark } else { p.entry };
        }
        // record cumulative applied close quantity on the position (monotonic)
        if let Some(pm) = a.pos.get_mut(sym) {
            pm.close_applied_qty = total;
            pm.close_applied_notional = total
                * if term.avg_price > 0.0 {
                    term.avg_price
                } else {
                    exit
                };
        }
        // provenance: commission/realized PnL are only exact when the exchange supplied them.
        // with a trade id the commission belongs to that execution, otherwise to the whole order.
        // A commission denominated in another asset (e.g. BNB) is never treated as quote fees.
        let quote = xt::quote_asset(sym);
        let comm = term.commission.filter(|c| {
            c.is_finite()
                && c.to_bits() != 0
                && (term.commission_asset.is_empty()
                    || quote.is_empty()
                    || term.commission_asset.eq_ignore_ascii_case(&quote)
                    || sym.ends_with(&term.commission_asset))
        });
        let fee = comm
            .map(|c| {
                if trade_id > 0 {
                    c
                } else {
                    c * (qty / total).max(0.0)
                }
            })
            .unwrap_or(qty * exit * a.raw.cfg.taker_fee);
        // realized PnL is usable (and exact) only when it belongs to this single execution
        let realized = if trade_id > 0 { term.realized } else { None };
        let fq = FillQuality {
            fee_exact: comm.is_some(),
            pnl_exact: realized.is_some(),
            funding_exact: false,
            simulated: false,
            realized,
            fee_asset: if comm.is_some() {
                if term.commission_asset.is_empty() {
                    quote
                } else {
                    term.commission_asset.clone()
                }
            } else {
                quote
            },
        };
        let before_qty = p.qty;
        let mut p = p;
        if p.close_order_id.is_empty() && !order_key.is_empty() {
            p.close_order_id = order_key.to_string();
            if let Some(pm) = a.pos.get_mut(sym) {
                pm.close_order_id = p.close_order_id.clone();
            }
        }
        if !already {
            self.settle(a, &p, qty, exit, fee, reason, false, &fq);
        }
        // settle() removes the position when fully closed
        let closed = !a.pos.contains_key(sym);
        let _ = before_qty;
        (if already { 0.0 } else { qty }, closed)
    }

    /// Marks the close intent as finished for the current exchange order without touching an order
    /// that is still nonterminal. For nonterminal orders this is a no-op returning false.
    fn close_intent_finished_elsewhere(&self, acct: &str, sym: &str) -> bool {
        let st = self.st.lock().unwrap();
        let Some(a) = st.accts.get(acct) else {
            return false;
        };
        let Some(p) = a.pos.get(sym) else {
            return false;
        };
        // an intent is finished only if it is not closing or its state is terminal/resolved
        !p.closing
            || matches!(
                p.close_state.as_str(),
                crate::eng::close_state::CLOSE_FAILED | crate::eng::close_state::OPEN
            )
    }

    pub async fn close_live(&self, acct: &str, sym: &str, frac: f64, reason: &str) -> Result_ {
        let (mode, p) = {
            let st = self.st.lock().unwrap();
            let Some(a) = st.accts.get(acct) else {
                return rej(format!("unknown account {}", acct));
            };
            let Some(p) = a.pos.get(sym).cloned() else {
                return rej(format!("no position on {}", sym));
            };
            (a.raw.mode.clone(), p)
        };
        let ex = match self.exchange(&mode) {
            Some(e) => e,
            None => return rej("exchange adapter unavailable"),
        };
        if frac >= 1.0 - 1e-12 && !p.tp_ladder.is_empty() {
            if let Ok(list) = ex.open_orders(sym).await {
                for o in list {
                    if p.tp_ladder.iter().any(|l| !l.cid.is_empty() && l.cid == o.cid) {
                        let _ = ex.cancel(sym, &o.cid).await;
                    }
                }
            }
        }
        let cid;
        let qty;
        // -------- phase 1: persist close intent BEFORE any exchange side effect --------
        {
            let mut st = self.st.lock().unwrap();
            let a = st.accts.get_mut(acct).unwrap();
            if !Self::set_busy_mut(a, sym, "close") {
                return rej(format!("another operation is in progress on {}", sym));
            }
            let p = a.pos.get(sym).unwrap().clone();
            let cur_state = p.close_state.clone();
            // duplicate close intent: an intent is already persisted/pending/unknown -> only allow
            // resuming an explicitly failed one; otherwise return the existing attempt id.
            if !matches!(
                cur_state.as_str(),
                crate::eng::close_state::OPEN | crate::eng::close_state::CLOSE_FAILED
            ) {
                a.busy.remove(sym);
                return Result_ {
                    ok: true,
                    reason: "close already in progress (intent reused)".into(),
                    id: p.close_cid.clone(),
                    retry: false,
                };
            }
            qty = if frac < 1.0 {
                xt::floor_step(
                    p.qty * frac,
                    self.o.syms.get(sym).map(|i| i.step).unwrap_or(0.0),
                )
            } else {
                p.qty
            };
            if qty <= 0.0 {
                a.busy.remove(sym);
                return rej("fraction too small for lot size");
            }
            let new_cid =
                if cur_state == crate::eng::close_state::CLOSE_FAILED && !p.close_cid.is_empty() {
                    // retry with a fresh client id to avoid exchange-side duplicate-id rejection
                    xt::new_id(PFX_CLOSE)
                } else {
                    xt::new_id(PFX_CLOSE)
                };
            cid = new_cid;
            let next_state = match crate::eng::close_state::transition(
                &cur_state,
                crate::eng::close_state::CLOSE_INTENT_PERSISTED,
            ) {
                Ok(s) => s,
                Err(e) => {
                    a.busy.remove(sym);
                    return rej(e.to_string());
                }
            };
            {
                let pm = a.pos.get_mut(sym).unwrap();
                pm.closing = true;
                pm.close_cid = cid.clone();
                pm.close_qty = qty;
                pm.close_since_ms = self.now();
                pm.close_state = next_state;
                pm.close_applied_qty = 0.0;
                pm.close_applied_notional = 0.0;
                pm.close_order_id.clear();
            }
            a.dirty = true;
            // durability: the intent MUST be persisted before any exchange call. On persistence
            // failure restore the original position state and refuse (no side effect happens).
            let perr = self.persist_err(a);
            if let Err(e) = perr {
                // restore from the pre-intent snapshot `p`
                if let Some(pm) = a.pos.get_mut(sym) {
                    pm.closing = p.closing;
                    pm.close_cid = p.close_cid.clone();
                    pm.close_qty = p.close_qty;
                    pm.close_since_ms = p.close_since_ms;
                    pm.close_state = p.close_state.clone();
                    pm.close_applied_qty = p.close_applied_qty;
                    pm.close_applied_notional = p.close_applied_notional;
                    pm.close_order_id = p.close_order_id.clone();
                }
                a.busy.remove(sym);
                return persist_reject("close intent", &e);
            }
        }
        let close_side = if p.side == "LONG" { "SELL" } else { "BUY" };
        let req = OrderReq {
            symbol: sym.to_string(),
            side: close_side.to_string(),
            typ: "MARKET".into(),
            qty,
            price: 0.0,
            reduce_only: true,
            cid: cid.clone(),
            stop_price: 0.0,
            activation_price: 0.0,
            callback_rate: 0.0,
            time_in_force: String::new(),
            post_only: false,
            iceberg_qty: 0.0,
        };
        // intent persisted -> request is about to be sent: mark CLOSE_PENDING durably.
        // If this durability step fails we MUST NOT send the exchange request.
        if let Err(e) = self.transition_close(acct, sym, crate::eng::close_state::CLOSE_PENDING) {
            // restore to a retryable failed state; position stays open
            let _ = self.transition_close(acct, sym, crate::eng::close_state::CLOSE_FAILED);
            self.clear_close_intent(acct, sym);
            return persist_reject("close pending", &e);
        }
        let (stt, err) = ex.submit(req).await;
        if let Some(e) = err {
            let (q, res) = self.resolve_submit(&ex, sym, &cid, Some(e.clone())).await;
            match res {
                Resolution::Rejected => {
                    let _ = self.transition_close(acct, sym, crate::eng::close_state::CLOSE_FAILED);
                    self.clear_close_intent(acct, sym);
                    return rej(format!("exchange rejected close: {}", e));
                }
                Resolution::Unknown => {
                    let _ =
                        self.transition_close(acct, sym, crate::eng::close_state::CLOSE_UNKNOWN);
                    return Result_ {
                        ok: false,
                        reason: format!("close outcome unknown (will reconcile): {}", e),
                        id: cid,
                        retry: false,
                    };
                }
                Resolution::Accepted => {
                    return self.finish_close_live(acct, sym, &q, reason).await;
                }
            }
        }
        let term = self.poll_terminal(&ex, sym, &cid, stt).await;
        self.finish_close_live(acct, sym, &term, reason).await
    }

    /// Restores the original close-intent fields after a failed intent persistence.
    fn restore_close_intent(&self, acct: &str, sym: &str, orig: &xt::Position) {
        let mut st = self.st.lock().unwrap();
        if let Some(a) = st.accts.get_mut(acct) {
            if let Some(p) = a.pos.get_mut(sym) {
                p.closing = orig.closing;
                p.close_cid = orig.close_cid.clone();
                p.close_qty = orig.close_qty;
                p.close_since_ms = orig.close_since_ms;
                p.close_state = orig.close_state.clone();
                a.dirty = true;
            }
        }
    }

    /// Persists a close-state transition; returns false when the transition is invalid. Persistence
    /// errors are recorded in the account `recon` state (kept dirty for the Flush retry) and surfaced
    /// as `Err` so callers never assume a durable transition.
    fn transition_close(&self, acct: &str, sym: &str, to: &str) -> Result<(), String> {
        let mut st = self.st.lock().unwrap();
        let Some(a) = st.accts.get_mut(acct) else {
            return Err("unknown account".into());
        };
        let Some(p) = a.pos.get_mut(sym) else {
            return Err("no position".into());
        };
        match crate::eng::close_state::transition(&p.close_state, to) {
            Ok(next) => {
                p.close_state = next;
                a.dirty = true;
                if let Err(e) = self.persist_err(a) {
                    a.raw.mark_recon(
                        "PENDING",
                        &format!("close state {} persist failed: {}", to, e),
                    );
                    self.log.log(
                        2,
                        "close state persistence failed",
                        &[
                            ("acct", acct.to_string()),
                            ("sym", sym.to_string()),
                            ("to", to.to_string()),
                            ("err", e.clone()),
                        ],
                    );
                    return Err(e);
                }
                Ok(())
            }
            Err(e) => {
                self.log.log(
                    2,
                    "invalid close state transition",
                    &[
                        ("acct", acct.to_string()),
                        ("sym", sym.to_string()),
                        ("err", e.to_string()),
                    ],
                );
                Err(e.to_string())
            }
        }
    }

    /// Ends the current close intent after the associated exchange order reached a terminal state.
    /// Never clears intent/tracking while the order is nonterminal.
    fn clear_close_intent(&self, acct: &str, sym: &str) {
        let mut st = self.st.lock().unwrap();
        if let Some(a) = st.accts.get_mut(acct) {
            if let Some(p) = a.pos.get_mut(sym) {
                // CLOSE_FAILED / CLOSE_PARTIALLY_FILLED both end with the position OPEN for the
                // next close attempt (the partially filled quantity was already settled).
                for cur in [
                    crate::eng::close_state::CLOSE_FAILED,
                    crate::eng::close_state::CLOSE_PARTIALLY_FILLED,
                ] {
                    if p.close_state == cur {
                        if let Ok(s) = crate::eng::close_state::transition(
                            &p.close_state,
                            crate::eng::close_state::OPEN,
                        ) {
                            p.close_state = s;
                        }
                    }
                }
                p.closing = false;
                p.close_cid = String::new();
                p.close_qty = 0.0;
                p.close_since_ms = 0;
                p.close_applied_qty = 0.0;
                p.close_order_id.clear();
                a.dirty = true;
                let _ = self.persist_err(a);
            }
            a.busy.remove(sym);
        }
    }

    /// Handles the exchange state of the close order. A nonterminal order NEVER clears the intent or
    /// tracking; a partially executed terminal order settles only the executed part and leaves the
    /// remainder open with a fresh intent slot.
    async fn finish_close_live(
        &self,
        acct: &str,
        sym: &str,
        term: &OrderState,
        reason: &str,
    ) -> Result_ {
        let order_key = if !term.exch_id.is_empty() {
            term.exch_id.clone()
        } else {
            term.cid.clone()
        };
        if !term.terminal() {
            // nonterminal (e.g. NEW/PARTIALLY_FILLED after confirm timeout): keep tracking, keep intent
            {
                let mut st = self.st.lock().unwrap();
                if let Some(a) = st.accts.get_mut(acct) {
                    if let Some(p) = a.pos.get_mut(sym) {
                        if p.close_order_id.is_empty() {
                            p.close_order_id = order_key.clone();
                        }
                    }
                    a.dirty = true;
                    let _ = self.persist(a);
                }
            }
            if term.exec_qty > 0.0 {
                let applied = {
                    let mut st = self.st.lock().unwrap();
                    if let Some(a) = st.accts.get_mut(acct) {
                        self.apply_close_execution(a, sym, term, &order_key, reason)
                    } else {
                        (0.0, false)
                    }
                };
                if applied.0 > 0.0 && !applied.1 {
                    let _ = self.transition_close(
                        acct,
                        sym,
                        crate::eng::close_state::CLOSE_PARTIALLY_FILLED,
                    );
                }
            }
            let st_name = term.status.clone();
            self.kick(&self.mode_of(acct));
            return Result_ {
                ok: true,
                reason: format!("close order still open ({}); will reconcile", st_name),
                id: term.cid.clone(),
                retry: false,
            };
        }
        // terminal: apply any executed quantity exactly once (also covers executions that arrived
        // after the terminal status was first observed by REST)
        let (applied, closed) = {
            let mut sttt = self.st.lock().unwrap();
            if let Some(a) = sttt.accts.get_mut(acct) {
                if a.pos.contains_key(sym) {
                    let prior_state = a
                        .pos
                        .get(sym)
                        .map(|p| p.close_state.clone())
                        .unwrap_or_default();
                    // always record the applied close qty on the position (independent of state)
                    let _ = prior_state;
                    let r = self.apply_close_execution(a, sym, term, &order_key, reason);
                    a.dirty = true;
                    if let Err(e) = self.persist_err(a) {
                        // keep the intent: reconcile finishes it once the database works again
                        return Result_ {
                            ok: false,
                            reason: format!("close executed but not durable: {}", e),
                            id: term.cid.clone(),
                            retry: false,
                        };
                    }
                    r
                } else {
                    (0.0, true)
                }
            } else {
                return rej("unknown account");
            }
        };
        let _ = &closed;
        let st_name = term.status.clone();
        let filled_status = st_name == "FILLED";
        let is_terminal_fail = matches!(st_name.as_str(), "CANCELED" | "EXPIRED" | "REJECTED");
        // read the resulting qty/state to decide the next close_state on the surviving position
        let (remaining, cur_state) = {
            let stt = self.st.lock().unwrap();
            let a = stt.accts.get(acct).unwrap();
            match a.pos.get(sym) {
                Some(p) => (p.qty, p.close_state.clone()),
                None => (0.0, crate::eng::close_state::CLOSED.to_string()),
            }
        };
        if remaining <= 0.0 {
            // position fully closed: protection cleanup is part of the normal close lifecycle
            let mode = self.mode_of(acct);
            match self.clear_protections(&mode, sym).await {
                Ok(()) => {}
                Err(e) => {
                    self.log.log(
                        2,
                        "protection cleanup after close failed (orphaned protection may remain)",
                        &[
                            ("acct", acct.to_string()),
                            ("sym", sym.to_string()),
                            ("err", e.clone()),
                        ],
                    );
                    let mut stt = self.st.lock().unwrap();
                    if let Some(a) = stt.accts.get_mut(acct) {
                        a.raw.mark_recon(
                            "PENDING",
                            &format!("protection cleanup failed for {}: {}", sym, e),
                        );
                        a.dirty = true;
                        let _ = self.persist_err(a);
                    }
                }
            }
            return ok();
        }
        // classify the remaining (still open) position
        if is_terminal_fail {
            if applied > 0.0 {
                // partially executed cancellation: remainder is still open, close intent ends
                let _ = self.transition_close(
                    acct,
                    sym,
                    crate::eng::close_state::CLOSE_PARTIALLY_FILLED,
                );
                let _ = cur_state;
                self.clear_close_intent(acct, sym);
                return ok();
            }
            let _ = self.transition_close(acct, sym, crate::eng::close_state::CLOSE_FAILED);
            self.clear_close_intent(acct, sym);
            return rej(format!("close order {}", st_name));
        }
        if filled_status || applied > 0.0 {
            // order filled (all or part): if any remains, it's a partial close
            let _ =
                self.transition_close(acct, sym, crate::eng::close_state::CLOSE_PARTIALLY_FILLED);
            self.clear_close_intent(acct, sym);
            if applied > 0.0 {
                return ok();
            }
            // FILLED but no fresh qty was applied here (already booked previously): intent ends
            return ok();
        }
        let _ = self.transition_close(acct, sym, crate::eng::close_state::CLOSE_UNKNOWN);
        rej("close did not fill")
    }

    pub async fn update_prot_live(
        &self,
        acct: &str,
        s: &xt::Signal,
        is_sl: bool,
        tighten_only: bool,
    ) -> Result_ {
        let mode = self.mode_of(acct);
        let ex = match self.exchange(&mode) {
            Some(e) => e,
            None => return rej("exchange adapter unavailable"),
        };
        let plan = {
            let mut st = self.st.lock().unwrap();
            if !st.accts.contains_key(acct) {
                return rej("unknown account");
            }
            let mut a = st.accts.remove(acct).unwrap();
            let out = self.update_prot_sim(&st, &mut a, s, is_sl);
            st.accts.insert(acct.to_string(), a);
            out
        };
        if !plan.ok {
            return plan;
        }
        let _ = ex;
        let _ = tighten_only;
        match self.ensure_protection(acct, &s.symbol).await {
            Ok(()) => ok(),
            Err(e) => rej(format!("protection NOT confirmed: {}", e)),
        }
    }

    pub async fn cancel_live(&self, acct: &str, s: &xt::Signal) -> Result_ {
        let mode = self.mode_of(acct);
        let ex = match self.exchange(&mode) {
            Some(e) => e,
            None => return rej("exchange adapter unavailable"),
        };
        let mut ids: Vec<String> = Vec::new();
        {
            let st = self.st.lock().unwrap();
            let Some(a) = st.accts.get(acct) else {
                return rej("unknown account");
            };
            if !s.order_ref.is_empty() {
                if !a.ord.contains_key(&s.order_ref) {
                    return rej(format!("order {} not found", s.order_ref));
                }
                ids.push(s.order_ref.clone());
            } else if !s.symbol.is_empty() {
                for (id, o) in a.ord.iter() {
                    if o.symbol == s.symbol {
                        ids.push(id.clone());
                    }
                }
                ids.sort();
            }
        }
        if ids.is_empty() {
            return rej("nothing to cancel");
        }
        for id in ids {
            let sym = {
                let st = self.st.lock().unwrap();
                st.accts
                    .get(acct)
                    .and_then(|a| a.ord.get(&id))
                    .map(|o| o.symbol.clone())
                    .unwrap_or_default()
            };
            let cancel_sym = if sym.is_empty() {
                s.symbol.clone()
            } else {
                sym
            };
            match ex.cancel(&cancel_sym, &id).await {
                Ok(ost) => {
                    // apply_entry_update books new fills and drops tracking only for a terminal state
                    let filled = ost.exec_qty > 0.0;
                    {
                        let mut st = self.st.lock().unwrap();
                        if let Some(a) = st.accts.get_mut(acct) {
                            if a.ord.contains_key(&id) {
                                self.apply_entry_update(a, &id, &ost, 0, 0.0, 0.0, None);
                                self.persist(a);
                            }
                        }
                    }
                    if filled {
                        let _ = self.ensure_protection(acct, &cancel_sym).await;
                    }
                    {
                        let mut ad = serde_json::Map::new();
                        ad.insert("acct".into(), serde_json::Value::String(acct.to_string()));
                        ad.insert("action".into(), serde_json::Value::String("CANCEL".into()));
                        ad.insert(
                            "symbol".into(),
                            serde_json::Value::String(cancel_sym.clone()),
                        );
                        ad.insert(
                            "reason".into(),
                            serde_json::Value::String(or_str(
                                &s.reason,
                                "cancelled via CANCEL_ORDER",
                            )),
                        );
                        ad.insert("ok".into(), serde_json::Value::Bool(true));
                        ad.insert("ref".into(), serde_json::Value::String(id.clone()));
                        self.record_audit("cancel", ad);
                    }
                }
                Err(ExchangeError::NotFound) => {
                    // unknown order: verify it is really absent before dropping tracking
                    // query first: the engine lock must not be held across an await
                    let gone = matches!(
                        ex.query(&cancel_sym, &id).await,
                        Err(ExchangeError::NotFound)
                    );
                    let mut st = self.st.lock().unwrap();
                    if let Some(a) = st.accts.get_mut(acct) {
                        if gone {
                            a.ord.remove(&id);
                            a.dirty = true;
                            self.persist(a);
                        }
                    }
                }
                Err(e) => {
                    // cancel rejected / timeout / transport: keep local tracking (never delete blindly)
                    let mut st = self.st.lock().unwrap();
                    if let Some(a) = st.accts.get_mut(acct) {
                        if a.ord.contains_key(&id) {
                            a.raw
                                .mark_recon("PENDING", &format!("cancel {} failed: {}", id, e));
                            a.dirty = true;
                            self.persist(a);
                        }
                    }
                    self.log.log(
                        2,
                        "cancel order failed; order remains tracked",
                        &[
                            ("acct", acct.to_string()),
                            ("order", id.clone()),
                            ("err", e.to_string()),
                        ],
                    );
                    {
                        let mut ad = serde_json::Map::new();
                        ad.insert("acct".into(), serde_json::Value::String(acct.to_string()));
                        ad.insert("action".into(), serde_json::Value::String("CANCEL".into()));
                        ad.insert(
                            "symbol".into(),
                            serde_json::Value::String(cancel_sym.clone()),
                        );
                        ad.insert(
                            "reason".into(),
                            serde_json::Value::String(format!("cancel rejected: {}", e)),
                        );
                        ad.insert("ok".into(), serde_json::Value::Bool(false));
                        ad.insert("ref".into(), serde_json::Value::String(id.clone()));
                        self.record_audit("cancel", ad);
                    }
                }
            }
        }
        self.kick(&mode);
        ok()
    }

    pub async fn emergency_close(&self, acct: &str, sym: &str, why: &str) -> Result_ {
        self.close_live(acct, sym, 1.0, why).await
    }
}

pub fn is_our_prot(cid: &str) -> bool {
    is_our_protection(cid)
}

pub use crate::bn::OrderResp as _OrderRespAlias;
pub type _UT = UserTrade;
pub type _CL = Client;

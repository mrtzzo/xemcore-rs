//! Engine part 2: signals, simulation, price handling, views (Go: internal/eng/engine.go rest).
use super::*;
use crate::bn::SymbolInfo;
use crate::xt;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// Converts tp_ladder fractions into concrete quantities (rounded down to the symbol step),
/// dropping levels that round to zero. Used for simulated/backtest and live positions.
pub fn fill_tp_ladder(qty: f64, levels: &[xt::TpLevel], step: f64) -> Vec<xt::TpLevel> {
    let mut out = Vec::new();
    for lv in levels {
        let mut q = if lv.fraction > 0.0 {
            let raw = qty * lv.fraction;
            if step > 0.0 { xt::floor_step(raw, step) } else { raw }
        } else {
            lv.qty
        };
        if lv.qty > 0.0 && lv.fraction <= 0.0 {
            q = if step > 0.0 { xt::floor_step(lv.qty, step) } else { lv.qty };
        }
        if q > 0.0 {
            out.push(xt::TpLevel {
                price: lv.price,
                fraction: lv.fraction,
                qty: q,
                done: lv.done,
                cid: lv.cid.clone(),
            });
        }
    }
    out
}

#[derive(Clone, Debug, Default)]
pub struct OpenPlan {
    pub sym: String,
    pub side: String,
    pub reason: String,
    pub cid: String,
    pub otype: String,
    pub mm: String,
    pub long: bool,
    pub r#ref: f64,
    pub sl: f64,
    pub tp: f64,
    pub qty: f64,
    pub need: f64,
    pub fee: f64,
    pub lev: i64,
    pub info: SymbolInfo,
    pub sig: xt::Signal,
}

#[derive(Clone, Debug, Default)]
pub struct FillQuality {
    pub fee_exact: bool,
    pub pnl_exact: bool,
    pub funding_exact: bool,
    pub simulated: bool,
    pub realized: Option<f64>,
    /// Currency/asset of the commission/fees on this fill (empty = unknown).
    pub fee_asset: String,
}

impl FillQuality {
    /// Exchange-confirmed fill: commission and realized PnL came from the exchange event.
    pub fn exact_fill(commission: f64, realized: Option<f64>) -> FillQuality {
        FillQuality {
            fee_exact: commission > 0.0,
            pnl_exact: realized.is_some(),
            funding_exact: false,
            simulated: false,
            realized,
            fee_asset: String::new(),
        }
    }
    /// Fill whose commission/realized PnL were NOT supplied: models estimate fees, so nothing may be
    /// labelled exact (accounting provenance must stay ESTIMATED/UNKNOWN, never EXACT).
    pub fn estimated_fill() -> FillQuality {
        FillQuality {
            fee_exact: false,
            pnl_exact: false,
            funding_exact: false,
            simulated: false,
            realized: None,
            fee_asset: String::new(),
        }
    }
}
pub fn sim_fill() -> FillQuality {
    FillQuality {
        simulated: true,
        ..Default::default()
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct AccountView {
    pub id: String,
    pub strategy: String,
    pub mode: xt::Mode,
    pub initial: f64,
    pub balance: f64,
    pub equity: f64,
    pub realized_pnl: f64,
    pub unrealized_pnl: f64,
    pub fees: f64,
    pub funding: f64,
    pub margin_used: f64,
    pub trades: i64,
    pub wins: i64,
    pub losses: i64,
    #[serde(flatten)]
    pub accounting: AccountingCounts,
    pub win_rate_pct: f64,
    pub profit_factor: f64,
    pub max_drawdown: f64,
    pub max_drawdown_pct: f64,
    pub halted: String,
    pub positions: i64,
    pub orders: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PosView {
    #[serde(flatten)]
    pub position: xt::Position,
    pub upnl: f64,
    pub upnl_pct: f64,
    pub duration_ms: i64,
    pub notional: f64,
    pub mode: xt::Mode,
    pub strategy: String,
    pub price_age_ms: i64,
    pub last_age_ms: i64,
    pub mark_age_ms: i64,
    pub book_age_ms: i64,
}

impl Engine {
    fn notify(&self, a: &Account, typ: &str, data: serde_json::Map<String, serde_json::Value>) {
        let ev = xt::Event {
            typ: typ.to_string(),
            ts: self.now(),
            data: Some(data),
            ..Default::default()
        };
        if self.o.backtest {
            if let Some(f) = self.emit_fn() {
                f(&a.raw.id, &ev);
            }
            return;
        }
        // critical event (order/position update): journal durably first, then enqueue. A content-derived
        // stable id makes replay idempotent across restarts (same logical event => same journal row).
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        use std::hash::{Hash, Hasher};
        typ.hash(&mut hasher);
        a.raw.id.hash(&mut hasher);
        ev.ts.hash(&mut hasher);
        if let Some(d) = &ev.data {
            serde_json::to_string(d)
                .unwrap_or_default()
                .hash(&mut hasher);
        }
        let content_id = format!("{}:{}:{:x}", typ, a.raw.id, hasher.finish());
        let delivered = self.push_out_journaled(&a.raw.id, ev, &content_id);
        if !delivered {
            // critical event (order/position update) could not be enqueued/persisted because
            // shutdown began or the journal failed: expose a degraded state, never report success.
            self.dropped.fetch_add(1, Ordering::SeqCst);
            self.log.log(
                2,
                "critical event not delivered",
                &[("acct", a.raw.id.clone()), ("type", typ.to_string())],
            );
        }
    }
    pub fn push_out(&self, acct: &str, ev: xt::Event) -> bool {
        // The same journal event already accepted by the current strategy generation must not be
        // enqueued twice by concurrent/replayed producers (idempotent delivery). A strategy restart
        // clears this generation set so unprocessed events can be replayed.
        if ev.recv > 0 && self.delivered.lock().unwrap().contains(&ev.recv) {
            return true;
        }
        let (m, cv) = &*self.pump_q;
        {
            let mut g = m.lock().unwrap();
            // shutdown has begun: do NOT accept new critical events (return false explicitly rather
            // than black-holing them into a queue whose pump thread is exiting).
            if g.stop {
                return false;
            }
            // Already queued/in-flight (duplicate replay or duplicate journal identity): the
            // durable entry is already owned by the pump, do not enqueue it twice.
            if ev.recv > 0 && g.seqs.contains(&ev.recv) {
                return true;
            }
            // bounded queue with explicit backpressure: block the producer (bounded wait) until the
            // pump drains a slot. The held event counts against capacity too, so a re-queue after
            // shutdown can never exceed the bound. Never drop; never grow unbounded.
            let used = |g: &PumpQ| g.q.len() + usize::from(g.held.is_some());
            if used(&g) >= PUMP_CAPACITY && !g.blocked {
                g.blocked = true;
            }
            while used(&g) >= PUMP_CAPACITY && !g.stop {
                g = cv
                    .wait_timeout(g, std::time::Duration::from_millis(200))
                    .unwrap()
                    .0;
            }
            if g.stop {
                return false;
            }
            if used(&g) < PUMP_CAPACITY {
                g.blocked = false;
            }
            if ev.recv > 0 {
                g.seqs.insert(ev.recv);
                let pos =
                    g.q.iter()
                        .position(|(_, e)| e.recv > 0 && e.recv > ev.recv)
                        .unwrap_or(g.q.len());
                g.q.insert(pos, (acct.to_string(), ev));
            } else {
                g.q.push_back((acct.to_string(), ev));
            }
        }
        cv.notify_all();
        true
    }

    fn symbol_owner(
        &self,
        s: &State,
        acct_id: &str,
        mode: &str,
        ex_mode: bool,
        sym: &str,
    ) -> String {
        if !ex_mode {
            return String::new();
        }
        for (id, b) in s.accts.iter() {
            if id == acct_id || b.raw.mode != mode {
                continue;
            }
            if b.pos.contains_key(sym) {
                return id.clone();
            }
            for o in b.ord.values() {
                if o.symbol == sym {
                    return id.clone();
                }
            }
        }
        String::new()
    }

    fn ref_price(&self, c: &RiskCfg, q: &xt::Quote, ex_mode: bool) -> (f64, String) {
        let (last, _mark) = qpx(q);
        if self.o.backtest || c.max_data_age_ms <= 0 {
            return (last, String::new());
        }
        let (la, ma, ba) = quote_ages(q, xt::now_ms());
        let last_ok = la >= 0 && la <= c.max_data_age_ms;
        let mark_ok = ma >= 0 && ma <= c.max_data_age_ms;
        if !last_ok && !mark_ok {
            return (
                0.0,
                format!(
                    "stale market data (last {}, mark {}, book {})",
                    age_txt(la),
                    age_txt(ma),
                    age_txt(ba)
                ),
            );
        }
        if ex_mode && !mark_ok {
            return (
                0.0,
                format!(
                    "stale mark price ({} old): native SL/TP trigger on mark",
                    age_txt(ma)
                ),
            );
        }
        if last_ok {
            return (last, String::new());
        }
        (_mark, String::new())
    }

    fn mode_risk(&self, s: &State, mode: &str) -> (f64, f64) {
        let mut risk = 0.0;
        let mut expo = 0.0;
        for b in s.accts.values() {
            if b.raw.mode != mode {
                continue;
            }
            risk += account_risk(b);
            expo += self.exposure(b);
        }
        (risk, expo)
    }

    fn exchange_reserved(&self, s: &State, mode: &str) -> f64 {
        let at = *s.ex_bal_at.get(mode).unwrap_or(&0);
        let mut total = 0.0;
        for a in s.accts.values() {
            if a.raw.mode != mode {
                continue;
            }
            for o in a.ord.values() {
                if o.created >= at
                    || o.status == xt::ST_PENDING_SUBMIT
                    || o.status == xt::ST_UNKNOWN
                {
                    total += o.reserved;
                }
            }
            for p in a.pos.values() {
                if p.opened >= at && !p.adopted {
                    total += p.margin + p.fees.max(0.0);
                }
            }
        }
        total
    }

    // ---------------- signals ----------------

    pub async fn submit_async(&self, acct: &str, sig: &xt::Signal) -> Result_ {
        // exchange-mode signals go through the async phased path; everything else is synchronous
        let ex_mode = {
            let s = self.st.lock().unwrap();
            s.accts.get(acct).map(|a| a.ex_mode()).unwrap_or(false)
        };
        if ex_mode {
            let mut s2 = sig.clone();
            s2.action = sig.action.to_uppercase();
            s2.symbol = sig.symbol.to_uppercase();
            if s2.action.is_empty() || s2.action == "HOLD" {
                return ok();
            }
            {
                let mut s = self.st.lock().unwrap();
                let Some(a) = s.accts.get_mut(acct) else {
                    return rej(format!("unknown account {}", acct));
                };
                if !s2.id.is_empty() {
                    if a.raw.seen.contains_key(&s2.id) {
                        return rej(format!("duplicate signal id {}", s2.id));
                    }
                    let now = self.now();
                    if a.raw.seen.len() > 2000 {
                        prune_seen(&mut a.raw.seen, now);
                    }
                    a.raw.seen.insert(s2.id.clone(), now);
                    a.dirty = true;
                }
            }
            let r = self.exec_live(acct, &s2).await;
            let mut s = self.st.lock().unwrap();
            if let Some(a2) = s.accts.get_mut(acct) {
                if r.retry && !s2.id.is_empty() {
                    a2.raw.seen.remove(&s2.id);
                    a2.dirty = true;
                }
                Self::notify_result_impl(self, a2, &s2, &r);
            }
            return r;
        }
        self.submit(acct, sig)
    }

    pub fn submit(&self, acct: &str, sig: &xt::Signal) -> Result_ {
        let mut s = self.st.lock().unwrap();
        let Some(a0) = s.accts.get(acct) else {
            return rej(format!("unknown account {}", acct));
        };
        let _ = a0;
        let ex_mode = false;
        let mut s2 = sig.clone();
        s2.action = sig.action.to_uppercase();
        s2.symbol = sig.symbol.to_uppercase();
        if s2.action.is_empty() || s2.action == "HOLD" {
            return ok();
        }
        if !s2.id.is_empty() {
            let now = self.now();
            let a = s.accts.get_mut(acct).unwrap();
            if a.raw.seen.contains_key(&s2.id) {
                return rej(format!("duplicate signal id {}", s2.id));
            }
            if a.raw.seen.len() > 2000 {
                prune_seen(&mut a.raw.seen, now);
            }
            a.raw.seen.insert(s2.id.clone(), now);
            a.dirty = true;
        }
        if ex_mode {
            return rej("exchange-mode signals must use submit_async");
        }
        // SIMULATED executes under the lock; take the account out of the map so &State and &mut Account coexist
        let r;
        {
            let mut a = s.accts.remove(acct).unwrap();
            r = self.exec(&s, &mut a, &s2);
            if r.retry && !s2.id.is_empty() {
                a.raw.seen.remove(&s2.id);
                a.dirty = true;
            }
            Self::notify_result_impl(self, &a, &s2, &r);
            s.accts.insert(acct.to_string(), a);
        }
        r
    }

    fn notify_result_impl(&self, a: &Account, s: &xt::Signal, r: &Result_) {
        // User-facing audit: every strategy signal that was evaluated (including rejects).
        {
            let mut ad = serde_json::Map::new();
            ad.insert("acct".into(), serde_json::Value::String(a.raw.id.clone()));
            ad.insert("action".into(), serde_json::Value::String(s.action.clone()));
            ad.insert("symbol".into(), serde_json::Value::String(s.symbol.clone()));
            ad.insert("ok".into(), serde_json::Value::Bool(r.ok));
            ad.insert("reason".into(), serde_json::Value::String(r.reason.clone()));
            ad.insert("ref".into(), serde_json::Value::String(r.id.clone()));
            if !s.order_type.is_empty() {
                ad.insert(
                    "order_type".into(),
                    serde_json::Value::String(s.order_type.clone()),
                );
            }
            if s.price > 0.0 {
                ad.insert(
                    "price".into(),
                    serde_json::Value::Number(
                        serde_json::Number::from_f64(s.price).unwrap_or_else(|| 0.into()),
                    ),
                );
            }
            self.record_audit("signal", ad);
        }
        let mut data = serde_json::Map::new();
        data.insert("signal_id".into(), serde_json::Value::String(s.id.clone()));
        data.insert("action".into(), serde_json::Value::String(s.action.clone()));
        data.insert("symbol".into(), serde_json::Value::String(s.symbol.clone()));
        data.insert("ok".into(), serde_json::Value::Bool(r.ok));
        data.insert("reason".into(), serde_json::Value::String(r.reason.clone()));
        data.insert("ref".into(), serde_json::Value::String(r.id.clone()));
        self.notify(a, "order_update", data);
        if !r.ok {
            self.log.log(
                1,
                "signal rejected",
                &[
                    ("acct", a.raw.id.clone()),
                    ("action", s.action.clone()),
                    ("symbol", s.symbol.clone()),
                    ("reason", r.reason.clone()),
                ],
            );
        }
    }

    fn run_queue(&self, s: &mut State, sym: &str) {
        if s.queue.is_empty() {
            return;
        }
        let q = std::mem::take(&mut s.queue);
        let mut rest = Vec::new();
        for it in q {
            if !it.sig.symbol.is_empty() && it.sig.symbol != sym {
                rest.push(it);
                continue;
            }
            let acc = s.accts.remove(&it.acct).unwrap();
            let mut acc = acc;
            let r = self.exec(&s, &mut acc, &it.sig);
            {
                let mut data = serde_json::Map::new();
                data.insert(
                    "signal_id".into(),
                    serde_json::Value::String(it.sig.id.clone()),
                );
                data.insert(
                    "action".into(),
                    serde_json::Value::String(it.sig.action.clone()),
                );
                data.insert(
                    "symbol".into(),
                    serde_json::Value::String(it.sig.symbol.clone()),
                );
                data.insert("ok".into(), serde_json::Value::Bool(r.ok));
                data.insert("reason".into(), serde_json::Value::String(r.reason.clone()));
                data.insert("ref".into(), serde_json::Value::String(r.id.clone()));
                let ev = xt::Event {
                    typ: "order_update".into(),
                    ts: self.now(),
                    data: Some(data),
                    ..Default::default()
                };
                if let Some(f) = self.emit_fn() {
                    f(&it.acct, &ev);
                }
            }
            s.accts.insert(it.acct.clone(), acc);
        }
        rest.extend(std::mem::take(&mut s.queue));
        s.queue = rest;
    }

    /// Executes a signal for SIMULATED / BACKTEST accounts (under the lock).
    pub fn exec(&self, st: &State, a: &mut Account, s: &xt::Signal) -> Result_ {
        match s.action.as_str() {
            "LONG" | "SHORT" => {
                let (pl, r) = self.validate_open(st, a, s);
                match pl {
                    None => r,
                    Some(pl) => self.commit_sim(st, a, &pl),
                }
            }
            "CLOSE" => self.close_sig(a, &s.symbol, 1.0, &or_str(&s.reason, "signal CLOSE")),
            "PARTIAL_CLOSE" => {
                if s.fraction <= 0.0 || s.fraction >= 1.0 {
                    return rej("PARTIAL_CLOSE needs 0 < fraction < 1");
                }
                self.close_sig(
                    a,
                    &s.symbol,
                    s.fraction,
                    &or_str(&s.reason, "signal PARTIAL_CLOSE"),
                )
            }
            "UPDATE_SL" => self.update_prot_sim(st, a, s, true),
            "UPDATE_TP" => self.update_prot_sim(st, a, s, false),
            "CANCEL_ORDER" => self.cancel_sim(a, s),
            "BATCH" | "BATCH_ORDERS" => {
                if s.orders.is_empty() {
                    return rej("BATCH needs a non-empty orders list");
                }
                for sub in &s.orders {
                    let mut one = sub.clone();
                    if one.action.is_empty() || matches!(one.action.as_str(), "BATCH" | "BATCH_ORDERS") {
                        return rej("BATCH item needs action LONG/SHORT/CLOSE/...");
                    }
                    let r = self.exec(st, a, &one);
                    if !r.ok {
                        return rej(format!("batch item {}: {}", one.action, r.reason));
                    }
                }
                ok()
            }
            "AMEND_ORDER" | "MODIFY_ORDER" => {
                let key = if !s.order_ref.is_empty() { s.order_ref.clone() } else { s.id.clone() };
                let Some(cur) = a.ord.get(&key).cloned() else {
                    return rej(format!("order {:?} not found for amend", key));
                };
                let info = self.o.syms.get(&cur.symbol).unwrap_or_default();
                let mut upd = cur.clone();
                if s.price > 0.0 {
                    upd.price = xt::nearest(s.price, info.tick);
                }
                if s.stop_price > 0.0 {
                    upd.stop_price = xt::nearest(s.stop_price, info.tick);
                }
                if s.activation_price > 0.0 {
                    upd.activation_price = xt::nearest(s.activation_price, info.tick);
                }
                if s.callback_rate > 0.0 {
                    upd.callback_rate = s.callback_rate;
                }
                if s.qty > 0.0 {
                    let step = if matches!(upd.typ.as_str(), "MARKET" | "STOP_MARKET" | "TAKE_PROFIT_MARKET" | "TRAILING_STOP_MARKET") && info.market_step > 0.0 {
                        info.market_step
                    } else {
                        info.step
                    };
                    let q = xt::floor_step(s.qty, step);
                    if q <= 0.0 || (info.min_qty > 0.0 && q < info.min_qty) {
                        return rej("amend quantity below minimum");
                    }
                    upd.qty = q;
                }
                if !s.time_in_force.is_empty() {
                    let t = s.time_in_force.trim().to_uppercase();
                    if !matches!(t.as_str(), "GTC" | "IOC" | "FOK" | "GTX") {
                        return rej("amend time_in_force must be GTC, IOC, FOK or GTX");
                    }
                    upd.time_in_force = t;
                }
                if s.post_only {
                    upd.post_only = true;
                    upd.time_in_force = "GTX".into();
                }
                upd.updated = self.now();
                a.ord.insert(key.clone(), upd);
                a.dirty = true;
                if let Err(e) = self.persist_err(a) {
                    a.ord.insert(key.clone(), cur);
                    return persist_reject("amend order", &e);
                }
                Result_ { ok: true, reason: String::new(), id: key, retry: false }
            }
            "SET_TP_LADDER" | "TP_LADDER" => {
                let Some(p0) = a.pos.get(&s.symbol).cloned() else {
                    return rej(format!("no position on {}", s.symbol));
                };
                let long = p0.side == "LONG";
                let info = self.o.syms.get(&s.symbol).unwrap_or_default();
                let mut levels = Vec::new();
                let mut sum = 0.0f64;
                for lv in &s.tp_ladder {
                    let px = xt::nearest(lv.price, info.tick);
                    if !(px > 0.0 && px.is_finite()) || !(lv.fraction > 0.0 && lv.fraction.is_finite()) {
                        return rej("tp_ladder level needs price > 0 and fraction > 0");
                    }
                    if (long && px <= p0.entry) || (!long && px >= p0.entry) {
                        return rej(format!("tp_ladder level {} is on the wrong side of entry {}", fmt_g8(px), fmt_g8(p0.entry)));
                    }
                    sum += lv.fraction;
                    levels.push(xt::TpLevel { price: px, fraction: lv.fraction, qty: 0.0, done: false, cid: String::new() });
                }
                if levels.is_empty() {
                    return rej("tp_ladder is empty");
                }
                if sum > 1.000001 {
                    return rej(format!("tp_ladder fractions sum to {:.4} (> 1.0)", sum));
                }
                let filled = fill_tp_ladder(p0.qty, &levels, info.step);
                let p = a.pos.get_mut(&s.symbol).unwrap();
                p.tp_ladder = filled;
                a.dirty = true;
                if let Err(e) = self.persist_err(a) {
                    if let Some(pm) = a.pos.get_mut(&s.symbol) {
                        pm.tp_ladder = p0.tp_ladder.clone();
                    }
                    return persist_reject("set tp ladder", &e);
                }
                let p = a.pos.get(&s.symbol).unwrap().clone();
                let mut data = serde_json::Map::new();
                data.insert("action".into(), serde_json::Value::String("UPDATE".into()));
                data.insert("position".into(), serde_json::to_value(&p).unwrap_or(serde_json::Value::Null));
                self.notify(a, "position_update", data);
                ok()
            }
            _ => rej(format!("unknown action {:?}", s.action)),
        }
    }

    /// Performs every check and sizing step. Call with st lock held.
    pub fn validate_open(
        &self,
        st: &State,
        a: &mut Account,
        s: &xt::Signal,
    ) -> (Option<OpenPlan>, Result_) {
        let ex_mode = a.ex_mode();
        if self.kill.load(Ordering::SeqCst) {
            return (None, rej("kill switch active"));
        }
        let rg = self.risk_gate("new entries");
        if !rg.ok {
            return (None, rg);
        }
        // Fail-closed risk gate: a position whose protection is not confirmed active blocks new risk.
        for p in a.pos.values() {
            if !p.prot.is_empty() && p.prot != "OK" {
                return (
                    None,
                    rej(format!(
                        "entries blocked: protection for {} is {}",
                        p.symbol, p.prot
                    )),
                );
            }
            if p.unprot_since > 0 && p.prot != "OK" {
                return (
                    None,
                    rej(format!(
                        "entries blocked: protection for {} is unconfirmed",
                        p.symbol
                    )),
                );
            }
            // A position created by an opposite-side reversal must have its protection confirmed,
            // even when the residual fill carried no SL/TP; empty prot before confirmation must not
            // bypass the protection gate.
            if p.reversal_protection_required && p.prot != "OK" {
                return (
                    None,
                    rej(format!(
                        "entries blocked: reversed position {} requires confirmed protection",
                        p.symbol
                    )),
                );
            }
        }
        if a.raw.mode == xt::REAL && !self.armed.load(Ordering::SeqCst) {
            return (None, rej("REAL is disarmed"));
        }
        if ex_mode && !st.ex.contains_key(&a.raw.mode) {
            return (
                None,
                rej(format!(
                    "{} exchange adapter unavailable (credentials not configured?)",
                    a.raw.mode
                )),
            );
        }
        if ex_mode && !self.db_required() {
            return (None, rej("durable database required for exchange entries"));
        }
        let c = a.raw.cfg.clone();
        let sym = s.symbol.clone();
        if !c.allow_symbols.is_empty() {
            let ok = c.allow_symbols.iter().any(|x| x.eq_ignore_ascii_case(&sym));
            if !ok {
                return (
                    None,
                    rej(format!("symbol {} not allowed for this strategy", sym)),
                );
            }
        }
        let info = match self.o.syms.get(&sym) {
            Some(i) if i.status == "TRADING" => i,
            _ => return (None, rej(format!("symbol {} unknown or not trading", sym))),
        };
        let q = match self.o.feed.quote(&sym) {
            Some(q) => q,
            None => return (None, rej(format!("no market data for {}", sym))),
        };
        let (last, why) = self.ref_price(&c, &q, ex_mode);
        if !why.is_empty() {
            return (None, rej(format!("{}: {}", sym, why)));
        }
        if last <= 0.0 {
            return (None, rej(format!("no market data for {}", sym)));
        }
        if a.pos.contains_key(&sym) {
            return (
                None,
                rej(format!(
                    "position already open on {} (use UPDATE_SL/UPDATE_TP/CLOSE)",
                    sym
                )),
            );
        }
        if a.is_busy(&sym) {
            return (
                None,
                rej(format!("another operation is in progress on {}", sym)),
            );
        }
        for o in a.ord.values() {
            if o.symbol == sym {
                return (None, rej(format!("pending order exists on {}", sym)));
            }
        }
        let owner = self.symbol_owner(st, &a.raw.id, &a.raw.mode, ex_mode, &sym);
        if !owner.is_empty() {
            return (
                None,
                rej(format!(
                    "symbol {} is held by {} on the same exchange account",
                    sym, owner
                )),
            );
        }
        let long = s.action == "LONG";
        let otype_raw = or_str(&s.order_type, "MARKET").to_uppercase();
        let otype = match otype_raw.as_str() {
            "STOP_LIMIT" => "STOP".to_string(),
            "MARKET" | "LIMIT" | "STOP" | "STOP_MARKET" | "TAKE_PROFIT"
            | "TAKE_PROFIT_MARKET" | "TRAILING_STOP_MARKET" => otype_raw.clone(),
            _ => {
                return (
                    None,
                    rej(format!(
                        "order_type must be MARKET, LIMIT, STOP, STOP_LIMIT, STOP_MARKET, TAKE_PROFIT, TAKE_PROFIT_MARKET or TRAILING_STOP_MARKET (got {:?})",
                        s.order_type
                    )),
                )
            }
        };
        let conditional = matches!(
            otype.as_str(),
            "STOP" | "STOP_MARKET" | "TAKE_PROFIT" | "TAKE_PROFIT_MARKET" | "TRAILING_STOP_MARKET"
        );
        let stop_price = xt::nearest(s.stop_price, info.tick);
        let mut activation_price = xt::nearest(s.activation_price, info.tick);
        let callback_rate = s.callback_rate;
        if matches!(otype.as_str(), "STOP" | "TAKE_PROFIT") {
            if s.price <= 0.0 {
                return (None, rej(format!("{} order needs limit price", otype)));
            }
            if stop_price <= 0.0 {
                return (None, rej(format!("{} order needs stop_price", otype)));
            }
        }
        if matches!(otype.as_str(), "STOP_MARKET" | "TAKE_PROFIT_MARKET") && stop_price <= 0.0 {
            return (None, rej(format!("{} order needs stop_price", otype)));
        }
        if otype == "TRAILING_STOP_MARKET" {
            if activation_price <= 0.0 && stop_price > 0.0 {
                activation_price = stop_price;
            }
            if activation_price <= 0.0 || !(callback_rate > 0.0 && callback_rate <= 100.0) {
                return (
                    None,
                    rej("TRAILING_STOP_MARKET needs activation_price > 0 (or stop_price) and 0 < callback_rate <= 100"),
                );
            }
        }
        let mut r#ref = last;
        if matches!(otype.as_str(), "LIMIT" | "STOP" | "TAKE_PROFIT") {
            if s.price <= 0.0 {
                return (None, rej(format!("{} order needs price", otype)));
            }
            r#ref = xt::nearest(s.price, info.tick);
        } else if matches!(
            otype.as_str(),
            "STOP_MARKET" | "TAKE_PROFIT_MARKET" | "TRAILING_STOP_MARKET"
        ) {
            r#ref = if stop_price > 0.0 { stop_price } else { activation_price };
        }
        let mut tif = s.time_in_force.trim().to_uppercase();
        if s.post_only {
            if !matches!(otype.as_str(), "LIMIT" | "STOP") {
                return (None, rej("post_only requires LIMIT or STOP order"));
            }
            tif = "GTX".into();
        }
        if tif.is_empty() {
            tif = if matches!(otype.as_str(), "LIMIT" | "STOP") { "GTC".into() } else { String::new() };
        }
        if !matches!(tif.as_str(), "" | "GTC" | "IOC" | "FOK" | "GTX") {
            return (None, rej(format!("time_in_force must be GTC, IOC, FOK or GTX (got {:?})", tif)));
        }
        if s.post_only && ((long && r#ref >= last) || (!long && r#ref <= last)) {
            return (None, rej(format!("post-only {} limit {} would cross market {}", otype, fmt_g8(r#ref), fmt_g8(last))));
        }
        if s.reduce_only {
            return (None, rej("reduce_only is not allowed on entry orders"));
        }
        if s.iceberg_qty > 0.0 && !matches!(otype.as_str(), "LIMIT" | "STOP") {
            return (None, rej("iceberg_qty requires LIMIT or STOP order"));
        }
        let sl = xt::nearest(s.sl, info.tick);
        let tp = xt::nearest(s.tp, info.tick);
        if sl > 0.0 && ((long && sl >= r#ref) || (!long && sl <= r#ref)) {
            return (
                None,
                rej(format!(
                    "SL {} is on the wrong side of entry {}",
                    fmt_g8(sl),
                    fmt_g8(r#ref)
                )),
            );
        }
        if tp > 0.0 && ((long && tp <= r#ref) || (!long && tp >= r#ref)) {
            return (
                None,
                rej(format!(
                    "TP {} is on the wrong side of entry {}",
                    fmt_g8(tp),
                    fmt_g8(r#ref)
                )),
            );
        }
        if c.require_sl && sl <= 0.0 {
            return (None, rej("risk policy requires a stop loss"));
        }
        if c.min_rr > 0.0 && sl > 0.0 && tp > 0.0 {
            let rr = (tp - r#ref).abs() / (r#ref - sl).abs();
            if rr < c.min_rr {
                return (
                    None,
                    rej(format!("RR {:.2} below minimum {:.2}", rr, c.min_rr)),
                );
            }
        }
        let mut ladder: Vec<xt::TpLevel> = Vec::new();
        if !s.tp_ladder.is_empty() {
            let mut sum = 0.0f64;
            let mut rr_sum = 0.0f64;
            let mut seen: Vec<f64> = Vec::new();
            for lv in &s.tp_ladder {
                let px = xt::nearest(lv.price, info.tick);
                if !(px > 0.0 && px.is_finite()) {
                    return (None, rej("tp_ladder level price must be > 0"));
                }
                if !(lv.fraction > 0.0 && lv.fraction.is_finite()) {
                    return (None, rej("tp_ladder level fraction must be > 0"));
                }
                if (long && px <= r#ref) || (!long && px >= r#ref) {
                    return (None, rej(format!("tp_ladder level {} is on the wrong side of entry {}", fmt_g8(px), fmt_g8(r#ref))));
                }
                if seen.iter().any(|x| (*x - px).abs() < 1e-12) {
                    return (None, rej(format!("duplicate tp_ladder price {}", fmt_g8(px))));
                }
                seen.push(px);
                sum += lv.fraction;
                rr_sum += ((px - r#ref).abs() / (r#ref - sl).abs().max(1e-12)) * lv.fraction;
                ladder.push(xt::TpLevel { price: px, fraction: lv.fraction, qty: 0.0, done: false, cid: String::new() });
            }
            if sum > 1.000001 {
                return (None, rej(format!("tp_ladder fractions sum to {:.4} (> 1.0)", sum)));
            }
            if c.min_rr > 0.0 && sl > 0.0 && sum > 0.0 && (rr_sum / sum) < c.min_rr {
                return (None, rej(format!("tp_ladder weighted RR {:.2} below minimum {:.2}", rr_sum / sum, c.min_rr)));
            }
        }
        let mut lev = if s.leverage <= 0 {
            c.leverage
        } else {
            s.leverage
        };
        if c.max_leverage > 0 && lev > c.max_leverage {
            return (
                None,
                rej(format!("leverage {} exceeds max {}", lev, c.max_leverage)),
            );
        }
        if lev < 1 {
            lev = 1;
        }
        // Margin mode: config/signal may use CROSS|CROSSED|ISOLATED; internal representation is
        // CROSS|ISOLATED. Invalid values are rejected (never silently substituted).
        let mm_raw = or_str(&s.margin_mode, &c.margin_mode);
        let mm = match crate::eng::margin::parse_margin_mode(&mm_raw) {
            Ok(m) => m.internal_name().to_string(),
            Err(e) => return (None, rej(e.to_string())),
        };
        let eq = self.equity_of(a);
        let qty;
        if s.qty > 0.0 {
            qty = s.qty;
        } else if s.notional > 0.0 {
            qty = s.notional / r#ref;
        } else if s.margin_usd > 0.0 {
            qty = s.margin_usd * lev as f64 / r#ref;
        } else {
            let rp = if s.risk_pct <= 0.0 {
                c.risk_pct
            } else {
                s.risk_pct
            };
            if rp <= 0.0 || sl <= 0.0 {
                return (
                    None,
                    rej("cannot size: give qty/notional/margin_usd, or risk_pct with sl"),
                );
            }
            qty = eq * rp / 100.0 / (r#ref - sl).abs();
        }
        let use_market = matches!(otype.as_str(), "MARKET" | "STOP_MARKET" | "TAKE_PROFIT_MARKET" | "TRAILING_STOP_MARKET");
        let eff_step = if use_market && info.market_step > 0.0 {
            info.market_step
        } else {
            info.step
        };
        let eff_min = if use_market && info.market_min_qty > 0.0 {
            info.market_min_qty
        } else {
            info.min_qty
        };
        let eff_max = if use_market && info.market_max_qty > 0.0 {
            info.market_max_qty
        } else {
            info.max_qty
        };
        let qty = xt::floor_step(qty, eff_step);
        if s.iceberg_qty > 0.0 && s.iceberg_qty >= qty {
            return (None, rej("iceberg_qty must be smaller than total order quantity"));
        }
        if qty <= 0.0 || qty < eff_min {
            return (
                None,
                rej(format!(
                    "quantity {} below minimum {}",
                    fmt_g8(qty),
                    fmt_g8(eff_min)
                )),
            );
        }
        if eff_max > 0.0 && qty > eff_max {
            return (
                None,
                rej(format!(
                    "quantity {} above exchange max {}",
                    fmt_g8(qty),
                    fmt_g8(eff_max)
                )),
            );
        }
        // PRICE_FILTER bounds (validate before submission)
        if info.min_price > 0.0 && r#ref < info.min_price {
            return (
                None,
                rej(format!(
                    "price {} below exchange min {}",
                    fmt_g8(r#ref),
                    fmt_g8(info.min_price)
                )),
            );
        }
        if info.max_price > 0.0 && r#ref > info.max_price {
            return (
                None,
                rej(format!(
                    "price {} above exchange max {}",
                    fmt_g8(r#ref),
                    fmt_g8(info.max_price)
                )),
            );
        }
        let notional = qty * r#ref;
        if info.min_notional > 0.0 && notional < info.min_notional {
            return (
                None,
                rej(format!(
                    "notional {:.2} below minimum {:.2}",
                    notional, info.min_notional
                )),
            );
        }
        if c.max_notional > 0.0 && notional > c.max_notional {
            return (
                None,
                rej(format!(
                    "notional {:.2} above limit {:.2}",
                    notional, c.max_notional
                )),
            );
        }
        if c.max_positions > 0 && (a.pos.len() + a.ord.len()) as i64 >= c.max_positions {
            return (
                None,
                rej(format!("max positions ({}) reached", c.max_positions)),
            );
        }
        if c.max_exposure_x > 0.0 && eq > 0.0 && self.exposure(a) + notional > c.max_exposure_x * eq
        {
            return (
                None,
                rej(format!(
                    "exposure limit {:.1}x equity exceeded",
                    c.max_exposure_x
                )),
            );
        }
        let need = notional / lev as f64;
        let fee = notional * c.taker_fee;
        let av = self.available(a);
        if need + fee > av {
            return (
                None,
                rej(format!(
                    "insufficient margin: need {:.2}, available {:.2}",
                    need + fee,
                    av
                )),
            );
        }
        let tmp = xt::Position {
            side: if long { "LONG".into() } else { "SHORT".into() },
            entry: r#ref,
            qty,
            lev,
            margin_mode: mm.clone(),
            ..Default::default()
        };
        let l = liq_price(a, &tmp);
        if sl > 0.0 && ((long && sl <= l) || (!long && sl >= l)) {
            return (
                None,
                rej(format!(
                    "SL {} is beyond estimated liquidation price {}",
                    fmt_g8(sl),
                    fmt_g8(l)
                )),
            );
        }
        // ---- hard risk limits ----
        let risk = trade_risk(&c, r#ref, sl, qty, lev);
        if eq <= 0.0 {
            return (
                None,
                rej(format!("account equity {:.2} is not positive", eq)),
            );
        }
        let lim = eq * c.max_trade_risk_pct / 100.0;
        if risk > lim {
            return (
                None,
                rej(format!(
                    "trade risk {:.2} exceeds the hard per-trade limit {:.2} ({:.2}% of equity {:.2}); reduce size or tighten the stop",
                    risk, lim, c.max_trade_risk_pct, eq
                )),
            );
        }
        let ar = account_risk(a);
        let lim2 = eq * c.max_account_risk_pct / 100.0;
        if ar + risk > lim2 {
            return (
                None,
                rej(format!(
                    "aggregate open risk {:.2} + new {:.2} exceeds the account limit {:.2} ({:.2}% of equity)",
                    ar, risk, lim2, c.max_account_risk_pct
                )),
            );
        }
        if ex_mode {
            let wallet = st.ex_bal.get(&a.raw.mode).map(|b| b[0]).unwrap_or(0.0);
            if wallet <= 0.0 {
                return (
                    None,
                    rej(format!(
                        "{} exchange wallet balance unknown: reconcile with the exchange first",
                        a.raw.mode
                    )),
                );
            }
            let (mr, mx) = self.mode_risk(st, &a.raw.mode);
            let lim3 = wallet * c.max_account_risk_pct / 100.0;
            if mr + risk > lim3 {
                return (
                    None,
                    rej(format!(
                        "exchange-wide open risk {:.2} + new {:.2} exceeds {:.2} ({:.2}% of wallet {:.2})",
                        mr, risk, lim3, c.max_account_risk_pct, wallet
                    )),
                );
            }
            if c.max_exposure_x > 0.0 && mx + notional > c.max_exposure_x * wallet {
                return (
                    None,
                    rej(format!(
                        "exchange-wide exposure {:.1}x wallet exceeded",
                        c.max_exposure_x
                    )),
                );
            }
            let reserved = self.exchange_reserved(st, &a.raw.mode);
            let avail_b = st.ex_bal.get(&a.raw.mode).map(|b| b[1]).unwrap_or(0.0) - reserved;
            if need + fee > avail_b {
                return (
                    None,
                    rej(format!(
                        "insufficient exchange available balance {:.2} (need {:.2}; {:.2} reserved since balance sample)",
                        avail_b, need + fee, reserved
                    )),
                );
            }
        }
        let cid = self.new_id(PFX_ENTRY);
        let mut sig_norm = s.clone();
        sig_norm.order_type = otype.clone();
        sig_norm.stop_price = stop_price;
        sig_norm.activation_price = activation_price;
        sig_norm.callback_rate = callback_rate;
        sig_norm.time_in_force = tif;
        sig_norm.tp_ladder = ladder;
        sig_norm.price = r#ref;
        let _ = conditional;
        (
            Some(OpenPlan {
                sym: sym.clone(),
                side: if long { "BUY".into() } else { "SELL".into() },
                reason: or_str(&s.reason, &s.action),
                cid,
                otype,
                mm,
                long,
                r#ref,
                sl,
                tp,
                qty,
                need,
                fee,
                lev,
                info,
                sig: sig_norm,
            }),
            ok(),
        )
    }

    pub fn commit_sim(&self, st: &State, a: &mut Account, pl: &OpenPlan) -> Result_ {
        let c = a.raw.cfg.clone();
        let sym = pl.sym.clone();
        let s = &pl.sig;
        let pending_type = matches!(
            pl.otype.as_str(),
            "LIMIT" | "STOP" | "STOP_MARKET" | "TAKE_PROFIT" | "TAKE_PROFIT_MARKET" | "TRAILING_STOP_MARKET"
        );
        if pending_type {
            if pl.otype == "LIMIT" && matches!(s.time_in_force.as_str(), "IOC" | "FOK") {
                let cur = self
                    .o
                    .feed
                    .quote(&sym)
                    .map(|q| {
                        let (l, m) = qpx(&q);
                        if l > 0.0 { l } else { m }
                    })
                    .unwrap_or(0.0);
                let marketable = cur > 0.0 && if pl.long { pl.r#ref >= cur } else { pl.r#ref <= cur };
                if !marketable {
                    return Result_ {
                        ok: true,
                        reason: format!("{} order not immediately fillable; cancelled", s.time_in_force),
                        id: pl.cid.clone(),
                        retry: false,
                    };
                }
                let slip = c.slippage_bps / 1e4;
                let mut fill = if pl.long {
                    cur.min(pl.r#ref) * (1.0 + slip)
                } else {
                    cur.max(pl.r#ref) * (1.0 - slip)
                };
                fill = xt::nearest(fill, pl.info.tick);
                let fee = pl.qty * fill * c.taker_fee;
                let p = self.new_position(
                    a,
                    &pl.cid,
                    &sym,
                    pl.long,
                    pl.qty,
                    fill,
                    pl.lev,
                    &pl.mm,
                    pl.sl,
                    pl.tp,
                    s.trail_pct,
                    s.be_pct,
                    fee,
                    &pl.reason,
                    s.tp_ladder.clone(),
                );
                if let Err(e) = self.commit_sim_position(a, p, None) {
                    return persist_reject("new simulated position", &e);
                }
                return Result_ {
                    ok: true,
                    reason: String::new(),
                    id: pl.cid.clone(),
                    retry: false,
                };
            }
            let o = xt::Order {
                id: pl.cid.clone(),
                acct: a.raw.id.clone(),
                symbol: sym.clone(),
                side: pl.side.clone(),
                action: s.action.clone(),
                typ: pl.otype.clone(),
                price: pl.r#ref,
                qty: pl.qty,
                sl: pl.sl,
                tp: pl.tp,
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
                lev: pl.lev,
                margin_mode: pl.mm.clone(),
                created: self.now(),
                status: "NEW".into(),
                reason: pl.reason.clone(),
                reserved: pl.need,
                ..Default::default()
            };
            a.ord.insert(pl.cid.clone(), o);
            a.dirty = true;
            if let Err(e) = self.persist_err(a) {
                a.ord.remove(&pl.cid);
                return persist_reject("new simulated order", &e);
            }
            {
                let mut ad = serde_json::Map::new();
                ad.insert("acct".into(), serde_json::Value::String(a.raw.id.clone()));
                ad.insert("action".into(), serde_json::Value::String("PENDING".into()));
                ad.insert("symbol".into(), serde_json::Value::String(sym.clone()));
                ad.insert("side".into(), serde_json::Value::String(pl.side.clone()));
                ad.insert("typ".into(), serde_json::Value::String(pl.otype.clone()));
                ad.insert(
                    "price".into(),
                    serde_json::Value::Number(
                        serde_json::Number::from_f64(pl.r#ref).unwrap_or_else(|| 0.into()),
                    ),
                );
                if s.stop_price > 0.0 {
                    ad.insert(
                        "stop_price".into(),
                        serde_json::Value::Number(
                            serde_json::Number::from_f64(s.stop_price).unwrap_or_else(|| 0.into()),
                        ),
                    );
                }
                ad.insert(
                    "qty".into(),
                    serde_json::Value::Number(
                        serde_json::Number::from_f64(pl.qty).unwrap_or_else(|| 0.into()),
                    ),
                );
                ad.insert(
                    "reason".into(),
                    serde_json::Value::String(format!("{} order placed (waiting for price)", pl.otype)),
                );
                ad.insert("ok".into(), serde_json::Value::Bool(true));
                ad.insert("ref".into(), serde_json::Value::String(pl.cid.clone()));
                self.record_audit("pending", ad);
            }
            a.touch(&sym);
            self.refresh_watch(&sym);
            return Result_ {
                ok: true,
                reason: String::new(),
                id: pl.cid.clone(),
                retry: false,
            };
        }
        let slip = c.slippage_bps / 1e4;
        let mut fill = if pl.long {
            pl.r#ref * (1.0 + slip)
        } else {
            pl.r#ref * (1.0 - slip)
        };
        fill = xt::nearest(fill, pl.info.tick);
        let fee = pl.qty * fill * c.taker_fee;
        let p = self.new_position(
            a,
            &pl.cid,
            &sym,
            pl.long,
            pl.qty,
            fill,
            pl.lev,
            &pl.mm,
            pl.sl,
            pl.tp,
            s.trail_pct,
            s.be_pct,
            fee,
            &pl.reason,
            s.tp_ladder.clone(),
        );
        if let Err(e) = self.commit_sim_position(a, p, None) {
            return persist_reject("new simulated position", &e);
        }
        Result_ {
            ok: true,
            reason: String::new(),
            id: pl.cid.clone(),
            retry: false,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_position(
        &self,
        a: &Account,
        id: &str,
        sym: &str,
        long: bool,
        qty: f64,
        px: f64,
        lev: i64,
        mm: &str,
        sl: f64,
        tp: f64,
        trail: f64,
        be: f64,
        fee: f64,
        reason: &str,
        ladder_in: Vec<xt::TpLevel>,
    ) -> xt::Position {
        let side = if long { "LONG" } else { "SHORT" };
        let step = self.o.syms.get(sym).map(|i| i.step).unwrap_or(0.0);
        let mut tp_ladder = fill_tp_ladder(qty, &ladder_in, step);
        let opened = self.now();
        let prot_hist = if self.o.backtest && (sl > 0.0 || tp > 0.0) {
            vec![xt::ProtMark { t: opened, sl, tp }]
        } else {
            Vec::new()
        };
        let mut p = xt::Position {
            id: id.to_string(),
            acct: a.raw.id.clone(),
            symbol: sym.to_string(),
            side: side.to_string(),
            qty,
            entry: px,
            mark: px,
            lev,
            margin_mode: mm.to_string(),
            margin: qty * px / lev as f64,
            sl,
            tp,
            trail_pct: trail,
            trail_ref: px,
            be_pct: be,
            opened,
            fees: fee,
            reason: reason.to_string(),
            prot_hist,
            tp_ladder: std::mem::take(&mut tp_ladder),
            last_px: px,
            ..Default::default()
        };
        if let Some(q) = self.o.feed.quote(sym) {
            if q.mark > 0.0 {
                p.mark = q.mark;
            }
        }
        if sl > 0.0 {
            p.risk0 = (px - sl).abs() * qty;
        }
        p.liq = liq_price(a, &p);
        p
    }

    fn install_position(a: &mut Account, p: xt::Position) {
        a.raw.balance -= p.fees;
        a.raw.fees += p.fees;
        a.pos.insert(p.symbol.clone(), p);
        a.dirty = true;
    }

    fn position_opened(&self, a: &Account, p: &xt::Position) {
        let mut data = serde_json::Map::new();
        data.insert("action".into(), serde_json::Value::String("OPEN".into()));
        data.insert(
            "position".into(),
            serde_json::to_value(p).unwrap_or(serde_json::Value::Null),
        );
        self.notify(a, "position_update", data);
    }

    /// User-facing audit when a pending order is actually filled and becomes an open position.
    pub(crate) fn record_pending_filled_audit(&self, a: &Account, o: &xt::Order, p: &xt::Position) {
        if self.o.backtest || a.raw.mode == xt::BACKTEST {
            return;
        }
        let mut ad = serde_json::Map::new();
        ad.insert("acct".into(), serde_json::Value::String(a.raw.id.clone()));
        ad.insert("action".into(), serde_json::Value::String("OPEN".into()));
        ad.insert("symbol".into(), serde_json::Value::String(p.symbol.clone()));
        ad.insert("side".into(), serde_json::Value::String(p.side.clone()));
        ad.insert("price".into(), serde_json::json!(p.entry));
        ad.insert("entry".into(), serde_json::json!(p.entry));
        ad.insert("qty".into(), serde_json::json!(p.qty));
        ad.insert("lev".into(), serde_json::json!(p.lev));
        ad.insert("sl".into(), serde_json::json!(p.sl));
        ad.insert("tp".into(), serde_json::json!(p.tp));
        ad.insert(
            "reason".into(),
            serde_json::Value::String(format!("pending {} {} placed (filled)", o.typ, o.side)),
        );
        ad.insert("ok".into(), serde_json::Value::Bool(true));
        ad.insert("ref".into(), serde_json::Value::String(o.id.clone()));
        self.record_audit("open", ad);
    }

    pub fn commit_sim_position(
        &self,
        a: &mut Account,
        p: xt::Position,
        order: Option<&xt::Order>,
    ) -> Result<(), String> {
        let bal = a.raw.balance;
        let fees = a.raw.fees;
        if let Some(o) = order {
            a.ord.remove(&o.id);
        }
        let mut p = p;
        p.accounting = xt::ACCOUNTING_SIMULATED.to_string();
        let sym = p.symbol.clone();
        Self::install_position(a, p);
        if let Err(e) = self.persist_err(a) {
            a.raw.balance = bal;
            a.raw.fees = fees;
            a.pos.remove(&sym);
            if let Some(o) = order {
                a.ord.insert(o.id.clone(), o.clone());
            }
            return Err(e);
        }
        let p = a.pos.get(&sym).unwrap().clone();
        a.touch(&sym);
        self.refresh_watch(&sym);
        self.position_opened(a, &p);
        if let Some(o) = order {
            self.record_pending_filled_audit(a, o, &p);
        }
        Ok(())
    }

    pub fn close_side_of(p: &xt::Position) -> String {
        if p.side == "LONG" {
            "SELL".into()
        } else {
            "BUY".into()
        }
    }

    fn close_sig(&self, a: &mut Account, sym: &str, frac: f64, reason: &str) -> Result_ {
        let Some(p) = a.pos.get(sym).cloned() else {
            return rej(format!("no position on {}", sym));
        };
        let mut last = p.mark;
        if let Some(q) = self.o.feed.quote(sym) {
            let (l, _) = qpx(&q);
            if l > 0.0 {
                last = l;
            }
        }
        self.close_pos(a, sym, frac, last, reason, true, false)
    }

    pub fn close_pos(
        &self,
        a: &mut Account,
        sym: &str,
        frac: f64,
        px: f64,
        reason: &str,
        slip: bool,
        liquidated: bool,
    ) -> Result_ {
        let Some(p) = a.pos.get(sym).cloned() else {
            return rej(format!("no position on {}", sym));
        };
        let info = self.o.syms.get(sym).unwrap_or_default();
        let mut qty = p.qty;
        if frac < 1.0 {
            qty = xt::floor_step(p.qty * frac, info.step);
            if qty <= 0.0 {
                return rej("fraction too small for lot size");
            }
            if qty >= p.qty {
                qty = p.qty;
            }
        }
        let mut exit = px;
        if slip {
            exit = px * (1.0 - p.dir() * a.raw.cfg.slippage_bps / 1e4);
        }
        exit = xt::nearest(exit, info.tick);
        let fee = qty * exit * a.raw.cfg.taker_fee;
        self.settle(a, &p, qty, exit, fee, reason, liquidated, &sim_fill())
    }

    pub fn settle(
        &self,
        a: &mut Account,
        p: &xt::Position,
        qty: f64,
        exit: f64,
        fee: f64,
        reason: &str,
        liquidated: bool,
        q: &FillQuality,
    ) -> Result_ {
        self.settle_core(a, p, qty, exit, fee, reason, liquidated, q, true)
    }

    /// Core settlement. `persist == false` is used by atomic reversal so the old-position
    /// settlement, residual position and their dedupe keys are committed in ONE transaction.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn settle_core(
        &self,
        a: &mut Account,
        p: &xt::Position,
        mut qty: f64,
        exit: f64,
        fee: f64,
        reason: &str,
        liquidated: bool,
        q: &FillQuality,
        persist: bool,
    ) -> Result_ {
        let dir = p.dir();
        if qty > p.qty {
            qty = p.qty;
        }
        let mut pnl = (exit - p.entry) * qty * dir;
        if let Some(r) = q.realized {
            pnl = r;
        }
        let share = qty / p.qty;
        if liquidated && pnl < -p.margin * share {
            pnl = -p.margin * share;
        }
        let entry_fee = p.fees * share;
        let fund = p.funding * share;
        let risk = p.risk0 * share;
        a.raw.balance += pnl - fee;
        a.raw.realized += pnl;
        a.raw.fees += fee;
        let fee_exact = q.fee_exact && p.entry_fee_exact;
        let fee_asset = if !q.fee_asset.is_empty() {
            q.fee_asset.clone()
        } else if !p.fee_asset.is_empty() {
            p.fee_asset.clone()
        } else {
            xt::quote_asset(&p.symbol)
        };
        let exit_fee_est = if q.fee_exact { 0.0 } else { fee };
        let entry_fee_est = if p.entry_fee_exact { 0.0 } else { entry_fee };
        let mut tr = xt::Trade {
            id: self.new_id("t"),
            acct: a.raw.id.clone(),
            strategy: a.raw.strategy.clone(),
            mode: a.raw.mode.clone(),
            symbol: p.symbol.clone(),
            side: p.side.clone(),
            qty,
            entry: p.entry,
            exit,
            pnl,
            fees: fee + entry_fee,
            fee_asset,
            funding: fund,
            risk,
            prot_hist: p.prot_hist.clone(),
            lev: p.lev,
            opened: p.opened,
            closed: self.now(),
            entry_reason: p.reason.clone(),
            exit_reason: reason.to_string(),
            fee_exact,
            pnl_exact: q.pnl_exact,
            funding_exact: q.funding_exact,
            estimated_fee: exit_fee_est + entry_fee_est,
            estimated_entry_fee: entry_fee_est,
            estimated_exit_fee: exit_fee_est,
            estimated_pnl: if q.pnl_exact { 0.0 } else { pnl },
            estimated_funding: if q.funding_exact { 0.0 } else { fund },
            close_order_id: p.close_order_id.clone(),
            entry_order_cid: p.order_cid.clone(),
            entry_order_id: p.entry_order_id,
            funding_ids: if qty >= p.qty - 1e-12 {
                p.funding_ids.clone()
            } else {
                Vec::new()
            },
            ..Default::default()
        };
        tr.accounting = xt::accounting_label(tr.fee_exact, tr.pnl_exact, q.simulated);
        tr.net = pnl - tr.fees + fund;
        self.record_trade(a, &tr);
        let full_close = qty >= p.qty - 1e-12;
        // User-facing close audit (TP/SL/liquidation/reconcile/manual): drives the Telegram TP/SL
        // alert category. Backtests never record audit events (avoid flooding large runs).
        if !self.o.backtest && a.raw.mode != xt::BACKTEST {
            let mut ad = serde_json::Map::new();
            ad.insert("acct".into(), serde_json::Value::String(a.raw.id.clone()));
            ad.insert(
                "action".into(),
                serde_json::Value::String(
                    if full_close { "CLOSE" } else { "PARTIAL_CLOSE" }.into(),
                ),
            );
            ad.insert("symbol".into(), serde_json::Value::String(p.symbol.clone()));
            ad.insert("side".into(), serde_json::Value::String(p.side.clone()));
            ad.insert("qty".into(), serde_json::json!(qty));
            ad.insert("price".into(), serde_json::json!(exit));
            ad.insert("entry".into(), serde_json::json!(p.entry));
            ad.insert("pnl".into(), serde_json::json!(pnl));
            ad.insert("net".into(), serde_json::json!(tr.net));
            ad.insert("fees".into(), serde_json::json!(tr.fees));
            ad.insert("partial".into(), serde_json::Value::Bool(!full_close));
            ad.insert(
                "reason".into(),
                serde_json::Value::String(reason.to_string()),
            );
            ad.insert("ok".into(), serde_json::Value::Bool(true));
            ad.insert("ref".into(), serde_json::Value::String(tr.id.clone()));
            self.record_audit("close", ad);
        }
        if qty >= p.qty - 1e-12 {
            a.pos.remove(&p.symbol);
            a.touch(&p.symbol);
            self.refresh_watch(&p.symbol);
            let mut data = serde_json::Map::new();
            data.insert("action".into(), serde_json::Value::String("CLOSE".into()));
            data.insert("symbol".into(), serde_json::Value::String(p.symbol.clone()));
            data.insert(
                "trade".into(),
                serde_json::to_value(&tr).unwrap_or(serde_json::Value::Null),
            );
            self.notify(a, "position_update", data);
        } else {
            let old = p.qty;
            let pos = a.pos.get_mut(&p.symbol).unwrap();
            pos.fees -= entry_fee;
            pos.funding -= fund;
            pos.risk0 -= risk;
            pos.reduced_qty += qty;
            pos.qty -= qty;
            pos.margin *= pos.qty / old;
            let pos_clone = pos.clone();
            a.touch(&p.symbol);
            let mut data = serde_json::Map::new();
            data.insert("action".into(), serde_json::Value::String("PARTIAL".into()));
            data.insert(
                "position".into(),
                serde_json::to_value(&pos_clone).unwrap_or(serde_json::Value::Null),
            );
            data.insert(
                "trade".into(),
                serde_json::to_value(&tr).unwrap_or(serde_json::Value::Null),
            );
            self.notify(a, "position_update", data);
        }
        self.touch_equity(a);
        a.dirty = true;
        // Settlement must not claim success unless the durable state was committed. On write failure
        // the in-memory state stays dirty (Flush retries) but the caller gets a retryable rejection —
        // the position is never reported CLOSED while the commit is unconfirmed.
        if persist {
            if let Err(e) = self.persist_err(a) {
                return Result_ {
                    ok: false,
                    reason: format!("settlement not durable (will retry): {}", e),
                    id: tr.id,
                    retry: true,
                };
            }
        }
        Result_ {
            ok: true,
            reason: String::new(),
            id: tr.id,
            retry: false,
        }
    }

    fn record_trade(&self, a: &mut Account, tr: &xt::Trade) {
        if tr.net > 0.0 {
            a.raw.wins += 1;
            a.raw.gross_win += tr.net;
        } else {
            a.raw.losses += 1;
            a.raw.gross_loss += -tr.net;
        }
        a.raw.accounting.add(&tr.accounting_status());
        if tr.funding_exact {
            a.raw.accounting.funding_exact_trades += 1;
        }
        if self.o.backtest {
            self.bt_trades.lock().unwrap().push(tr.clone());
        } else if self.o.db.is_some() {
            a.pend.push(tr.clone());
        }
    }

    pub fn validate_prot_price(&self, p: &xt::Position, v: f64, is_sl: bool) -> String {
        if v <= 0.0 {
            return "price must be > 0".into();
        }
        if let Some(q) = self.o.feed.quote(&p.symbol) {
            let (_last, mark) = qpx(&q);
            let dir = p.dir();
            if is_sl && ((dir > 0.0 && v >= mark) || (dir < 0.0 && v <= mark)) {
                return format!("SL would trigger immediately (mark {})", fmt_g8(mark));
            }
            if !is_sl && ((dir > 0.0 && v <= mark) || (dir < 0.0 && v >= mark)) {
                return format!("TP would trigger immediately (mark {})", fmt_g8(mark));
            }
        }
        String::new()
    }

    pub fn validate_sl_risk(
        &self,
        st: &State,
        a: &Account,
        p: &xt::Position,
        new_sl: f64,
    ) -> String {
        let dir = p.dir();
        let l = liq_price(a, p);
        if l > 0.0 && ((dir > 0.0 && new_sl <= l) || (dir < 0.0 && new_sl >= l)) {
            return format!(
                "SL {} is beyond estimated liquidation price {}",
                fmt_g8(new_sl),
                fmt_g8(l)
            );
        }
        let new_risk = ((p.entry - new_sl) * dir * p.qty).max(0.0);
        let old_risk = pos_risk(p);
        if new_risk <= old_risk + 1e-9 {
            return String::new();
        }
        let eq = self.equity_of(a);
        if eq <= 0.0 {
            return "account equity is not positive".into();
        }
        let lim = eq * a.raw.cfg.max_trade_risk_pct / 100.0;
        if new_risk > lim {
            return format!(
                "widening the stop to {} raises trade risk to {:.2}, above the hard per-trade limit {:.2} ({:.2}% of equity {:.2})",
                fmt_g8(new_sl), new_risk, lim, a.raw.cfg.max_trade_risk_pct, eq
            );
        }
        let other = account_risk(a) - old_risk;
        let lim2 = eq * a.raw.cfg.max_account_risk_pct / 100.0;
        if other + new_risk > lim2 {
            return format!(
                "widening the stop to {} pushes aggregate open risk to {:.2}, above the account limit {:.2} ({:.2}% of equity)",
                fmt_g8(new_sl), other + new_risk, lim2, a.raw.cfg.max_account_risk_pct
            );
        }
        if a.ex_mode() {
            let wallet = st.ex_bal.get(&a.raw.mode).map(|b| b[0]).unwrap_or(0.0);
            if wallet > 0.0 {
                let (mut mr, _) = self.mode_risk(st, &a.raw.mode);
                mr -= old_risk;
                let lim3 = wallet * a.raw.cfg.max_account_risk_pct / 100.0;
                if mr + new_risk > lim3 {
                    return format!(
                        "widening the stop pushes exchange-wide open risk to {:.2}, above the limit {:.2} ({:.2}% of wallet {:.2})",
                        mr + new_risk, lim3, a.raw.cfg.max_account_risk_pct, wallet
                    );
                }
            }
        }
        String::new()
    }

    pub fn update_prot_sim(
        &self,
        st: &State,
        a: &mut Account,
        s: &xt::Signal,
        is_sl: bool,
    ) -> Result_ {
        let Some(p0) = a.pos.get(&s.symbol).cloned() else {
            return rej(format!("no position on {}", s.symbol));
        };
        let info = self.o.syms.get(&s.symbol).unwrap_or_default();
        let mut v = if is_sl { s.sl } else { s.tp };
        v = xt::nearest(v, info.tick);
        let why = self.validate_prot_price(&p0, v, is_sl);
        if !why.is_empty() {
            return rej(why);
        }
        let widen = widens_protection(&p0, s, v, is_sl);
        if widen {
            let r = self.risk_gate("loosening protection");
            if !r.ok {
                return r;
            }
        }
        let old = p0.clone();
        if is_sl {
            let why = self.validate_sl_risk(st, a, &p0, v);
            if !why.is_empty() {
                return rej(why);
            }
        }
        {
            let p = a.pos.get_mut(&s.symbol).unwrap();
            if is_sl {
                p.sl = v;
                p.last_sl_up = self.now();
                if s.trail_pct > 0.0 {
                    p.trail_pct = s.trail_pct;
                }
                if s.be_pct > 0.0 {
                    p.be_pct = s.be_pct;
                    p.be_done = false;
                }
            } else {
                p.tp = v;
            }
            if self.o.backtest && ((p.sl - p0.sl).abs() > 1e-12 || (p.tp - p0.tp).abs() > 1e-12) {
                let t = self.now();
                if p.prot_hist.last().map(|x| (x.sl - p.sl).abs() > 1e-12 || (x.tp - p.tp).abs() > 1e-12).unwrap_or(true) {
                    p.prot_hist.push(xt::ProtMark { t, sl: p.sl, tp: p.tp });
                }
            }
        }
        a.dirty = true;
        if self.persist_err(a).is_err() && widen {
            a.pos.insert(s.symbol.clone(), old);
            return persist_reject(
                "loosening protection",
                &self.dbs.lock().unwrap().status.last_error.clone(),
            );
        }
        a.touch(&s.symbol);
        let p = a.pos.get(&s.symbol).unwrap().clone();
        let mut data = serde_json::Map::new();
        data.insert("action".into(), serde_json::Value::String("UPDATE".into()));
        data.insert(
            "position".into(),
            serde_json::to_value(&p).unwrap_or(serde_json::Value::Null),
        );
        self.notify(a, "position_update", data);
        ok()
    }

    fn cancel_sim(&self, a: &mut Account, s: &xt::Signal) -> Result_ {
        let mut ids: Vec<String> = Vec::new();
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
        if ids.is_empty() {
            return rej("nothing to cancel");
        }
        for id in ids {
            if let Some(o) = a.ord.remove(&id) {
                let mut ad = serde_json::Map::new();
                ad.insert("acct".into(), serde_json::Value::String(a.raw.id.clone()));
                ad.insert("action".into(), serde_json::Value::String("CANCEL".into()));
                ad.insert("symbol".into(), serde_json::Value::String(o.symbol.clone()));
                ad.insert("side".into(), serde_json::Value::String(o.side.clone()));
                ad.insert("typ".into(), serde_json::Value::String(o.typ.clone()));
                ad.insert(
                    "reason".into(),
                    serde_json::Value::String(or_str(
                        &s.reason,
                        "cancelled by signal CANCEL_ORDER",
                    )),
                );
                ad.insert("ok".into(), serde_json::Value::Bool(true));
                ad.insert("ref".into(), serde_json::Value::String(id.clone()));
                self.record_audit("cancel", ad);
                a.touch(&o.symbol);
                self.refresh_watch(&o.symbol);
            }
        }
        a.dirty = true;
        self.persist(a);
        ok()
    }

    // ---------------- price handling ----------------

    pub fn on_event(&self, ev: &xt::Event) {
        match ev.typ.as_str() {
            "trade" => self.on_price(&ev.symbol, "last", ev.price, xt::now_ms(), false),
            "mark_price" => self.on_price(&ev.symbol, "mark", ev.mark, xt::now_ms(), false),
            "funding" => self.apply_funding(&ev.symbol, ev.funding, ev.mark),
            _ => {}
        }
    }

    pub fn on_price(&self, sym: &str, kind: &str, px: f64, ts: i64, gap: bool) {
        if !(px > 0.0 && px.is_finite()) {
            return;
        }
        let mut s = self.st.lock().unwrap();
        if self.o.backtest {
            self.run_queue(&mut s, sym);
        } else if !self.is_active(sym) {
            return;
        }
        let eval_prot = self.o.backtest || self.o.trigger_on == "both" || self.o.trigger_on == kind;
        let ids: Vec<String> = s.accts.keys().cloned().collect();
        for id in ids {
            let mut fills: Vec<(String, bool)> = Vec::new();
            {
                let a = s.accts.get_mut(&id).unwrap();
                if let Some(p) = a.pos.get_mut(sym) {
                    if kind == "mark" || p.mark == 0.0 {
                        p.mark = px;
                    }
                    if eval_prot {
                        let mut acc = s.accts.remove(&id).unwrap();
                        let p_clone = acc.pos.get(sym).unwrap().clone();
                        self.protect(&mut acc, &p_clone, px, ts, gap);
                        s.accts.insert(id.clone(), acc);
                    }
                    self.touch_equity(s.accts.get_mut(&id).unwrap());
                }
            }
            {
                let a = s.accts.get_mut(&id).unwrap();
                if (a.raw.mode == xt::SIM || a.raw.mode == xt::BACKTEST)
                    && self.dbs.lock().unwrap().failed.is_empty()
                    && (kind == "last" || self.o.backtest)
                {
                    let mut changed = false;
                    for (oid, o) in a.ord.iter_mut() {
                        if o.symbol != sym {
                            continue;
                        }
                        let typ = o.typ.to_uppercase();
                        let is_buy = o.side == "BUY";
                        let mut fire = false;
                        let mut as_market = false;
                        match typ.as_str() {
                            "LIMIT" => {
                                fire = if is_buy { px <= o.price } else { px >= o.price };
                            }
                            "STOP" | "TAKE_PROFIT" => {
                                let trig = if o.stop_price > 0.0 {
                                    if typ == "STOP" {
                                        if is_buy { px >= o.stop_price } else { px <= o.stop_price }
                                    } else if is_buy { px <= o.stop_price } else { px >= o.stop_price }
                                } else { false };
                                if trig {
                                    o.typ = "LIMIT".into();
                                    o.stop_price = 0.0;
                                    changed = true;
                                    fire = if is_buy { px <= o.price } else { px >= o.price };
                                }
                            }
                            "STOP_MARKET" | "TAKE_PROFIT_MARKET" => {
                                let trig = if o.stop_price > 0.0 {
                                    if typ == "STOP_MARKET" {
                                        if is_buy { px >= o.stop_price } else { px <= o.stop_price }
                                    } else if is_buy { px <= o.stop_price } else { px >= o.stop_price }
                                } else { false };
                                if trig {
                                    fire = true;
                                    as_market = true;
                                }
                            }
                            "TRAILING_STOP_MARKET" => {
                                let cb = o.callback_rate;
                                if cb > 0.0 {
                                    if is_buy {
                                        let armed = o.activation_price <= 0.0 || px <= o.activation_price;
                                        if armed {
                                            if o.trail_ref <= 0.0 || px < o.trail_ref {
                                                o.trail_ref = px;
                                                changed = true;
                                            }
                                            if px >= o.trail_ref * (1.0 + cb / 100.0) {
                                                fire = true;
                                                as_market = true;
                                            }
                                        }
                                    } else {
                                        let armed = o.activation_price <= 0.0 || px >= o.activation_price;
                                        if armed {
                                            if o.trail_ref <= 0.0 || px > o.trail_ref {
                                                o.trail_ref = px;
                                                changed = true;
                                            }
                                            if px <= o.trail_ref * (1.0 - cb / 100.0) {
                                                fire = true;
                                                as_market = true;
                                            }
                                        }
                                    }
                                }
                            }
                            _ => {}
                        }
                        if fire {
                            fills.push((oid.clone(), as_market));
                        }
                    }
                    if changed {
                        a.dirty = true;
                    }
                    fills.sort_by(|a, b| a.0.cmp(&b.0));
                }
            }
            for (oid, as_market) in fills {
                let acc = s.accts.get_mut(&id).unwrap();
                let Some(o) = acc.ord.get(&oid).cloned() else {
                    continue;
                };
                let cfg = acc.raw.cfg.clone();
                let (fill_px, fee) = if as_market {
                    let slip = cfg.slippage_bps / 1e4;
                    let mut f = if o.side == "BUY" { px * (1.0 + slip) } else { px * (1.0 - slip) };
                    if let Some(info) = self.o.syms.get(&o.symbol) {
                        f = xt::nearest(f, info.tick);
                    }
                    (f, o.qty * f * cfg.taker_fee)
                } else {
                    (o.price, o.qty * o.price * cfg.maker_fee)
                };
                let p = self.new_position(
                    acc,
                    &o.id,
                    &o.symbol,
                    o.side == "BUY",
                    o.qty,
                    fill_px,
                    o.lev,
                    &o.margin_mode,
                    o.sl,
                    o.tp,
                    o.trail_pct,
                    o.be_pct,
                    fee,
                    &o.reason,
                    o.tp_ladder.clone(),
                );
                if self.commit_sim_position(acc, p, Some(&o)).is_err() {
                    break;
                }
            }
        }
    }

    /// Executes any hit reduce-only TP ladder levels at their exact price (candle backtest uses
    /// level_fill so partial TPs fill at the limit level; tick mode slips at the passed price).
    /// Returns true if the whole position was closed.
    fn protect_tp_ladder(&self, a: &mut Account, sym: &str, px: f64, _ts: i64, gap: bool) -> bool {
        let step = self.o.syms.get(sym).map(|i| i.step).unwrap_or(0.0);
        loop {
            let Some(p) = a.pos.get(sym).cloned() else {
                return true;
            };
            let dir = p.dir();
            let hit = p.tp_ladder.iter().enumerate().find(|(_, lv)| {
                !lv.done
                    && lv.price > 0.0
                    && ((dir > 0.0 && px >= lv.price) || (dir < 0.0 && px <= lv.price))
            }).map(|(i, lv)| (i, lv.clone()));
            let Some((i, lv)) = hit else {
                return a.pos.get(sym).is_none();
            };
            let cur_qty = p.qty;
            if cur_qty <= 0.0 {
                return true;
            }
            let mut frac = if lv.qty > 0.0 {
                let target = if step > 0.0 { lv.qty + step * 0.5 } else { lv.qty };
                (target / cur_qty).min(1.0)
            } else {
                lv.fraction.min(1.0)
            };
            if frac <= 0.0 {
                if let Some(pm) = a.pos.get_mut(sym) {
                    if let Some(l) = pm.tp_ladder.get_mut(i) {
                        l.done = true;
                    }
                }
                continue;
            }
            if frac > 0.999999 {
                frac = 1.0;
            }
            if let Some(pm) = a.pos.get_mut(sym) {
                if let Some(l) = pm.tp_ladder.get_mut(i) {
                    l.done = true;
                }
            }
            let level_fill = self.o.level_fill && !gap;
            let exit = if level_fill { lv.price } else { px };
            self.close_pos(a, sym, frac, exit, "TP", !level_fill, false);
            if frac >= 1.0 || a.pos.get(sym).map(|x| x.qty <= 1e-12).unwrap_or(true) {
                return true;
            }
        }
    }

    pub fn protect(&self, a: &mut Account, p_in: &xt::Position, px: f64, ts: i64, gap: bool) {
        let sym = p_in.symbol.clone();
        let ex_mode = a.ex_mode();
        let info = self.o.syms.get(&sym).unwrap_or_default();
        let dir = p_in.dir();
        if let Some(p) = a.pos.get_mut(&sym) {
            p.last_px = px;
        }
        if !ex_mode
            && p_in.liq > 0.0
            && ((dir > 0.0 && px <= p_in.liq) || (dir < 0.0 && px >= p_in.liq))
        {
            self.close_pos(a, &sym, 1.0, p_in.liq, "LIQUIDATION", false, true);
            return;
        }
        if !ex_mode && self.protect_tp_ladder(a, &sym, px, ts, gap) {
            return;
        }
        {
            let busy = a.is_busy(&sym);
            let mut touched = false;
            let p = a.pos.get_mut(&sym).unwrap();
            if p.be_pct > 0.0 && !p.be_done && (px - p.entry) / p.entry * 100.0 * dir >= p.be_pct {
                if (dir > 0.0 && p.entry > p.sl) || (dir < 0.0 && (p.sl == 0.0 || p.entry < p.sl)) {
                    if ex_mode {
                        if !busy && ts - p.last_sl_up > 2000 {
                            p.sl = p.entry;
                            p.last_sl_up = ts;
                            p.be_done = true;
                            a.dirty = true;
                        }
                    } else {
                        p.be_done = true;
                        p.sl = p.entry;
                        p.last_sl_up = self.now();
                        touched = true;
                        a.dirty = true;
                    }
                } else {
                    p.be_done = true;
                }
            }
            if p.trail_pct > 0.0 {
                if (dir > 0.0 && px > p.trail_ref)
                    || (dir < 0.0 && px < p.trail_ref)
                    || p.trail_ref == 0.0
                {
                    p.trail_ref = px;
                }
                let cand = xt::nearest(p.trail_ref * (1.0 - dir * p.trail_pct / 100.0), info.tick);
                let better =
                    (dir > 0.0 && cand > p.sl) || (dir < 0.0 && (p.sl == 0.0 || cand < p.sl));
                if better {
                    if ex_mode {
                        if ts - p.last_sl_up > 2000 && !busy {
                            p.sl = cand;
                            p.last_sl_up = ts;
                            a.dirty = true;
                        }
                    } else {
                        p.sl = cand;
                        p.last_sl_up = self.now();
                        touched = true;
                        a.dirty = true;
                    }
                }
            }
            if self.o.backtest && ((p.sl - p_in.sl).abs() > 1e-12 || (p.tp - p_in.tp).abs() > 1e-12) {
                let t = if ts > 0 { ts } else { self.now() };
                if p.prot_hist.last().map(|x| (x.sl - p.sl).abs() > 1e-12 || (x.tp - p.tp).abs() > 1e-12).unwrap_or(true) {
                    p.prot_hist.push(xt::ProtMark { t, sl: p.sl, tp: p.tp });
                }
            }
            if touched {
                a.touch(&sym);
            }
        }
        let p = a.pos.get(&sym).cloned().unwrap_or_default();
        if p.sl > 0.0 && ((dir > 0.0 && px <= p.sl) || (dir < 0.0 && px >= p.sl)) {
            if ex_mode {
                let a_id = a.raw.id.clone();
                let busy = a.is_busy(&sym);
                let mode = a.raw.mode.clone();
                if let Some(pm) = a.pos.get_mut(&sym) {
                    if pm.breach == 0 {
                        pm.breach = ts;
                    } else if ts - pm.breach > 3000 && !busy && !pm.closing {
                        pm.breach = ts;
                        self.log.log(
                            2,
                            "native stop did not fire; closing at market",
                            &[("acct", a_id.clone()), ("sym", sym.clone())],
                        );
                        self.kick(&mode);
                    }
                }
                return;
            }
            let (exit, slip) = if self.o.level_fill && !gap {
                (p.sl, false)
            } else {
                (px, true)
            };
            self.close_pos(a, &sym, 1.0, exit, "SL", slip, false);
            return;
        }
        if let Some(pm) = a.pos.get_mut(&sym) {
            pm.breach = 0;
        }
        if p.tp > 0.0 && ((dir > 0.0 && px >= p.tp) || (dir < 0.0 && px <= p.tp)) && !ex_mode {
            let (exit, slip) = if self.o.level_fill && !gap {
                (p.tp, false)
            } else {
                (px, true)
            };
            self.close_pos(a, &sym, 1.0, exit, "TP", slip, false);
        }
    }

    pub fn apply_funding(&self, sym: &str, rate: f64, mark: f64) {
        let mut s = self.st.lock().unwrap();
        for a in s.accts.values_mut() {
            if a.raw.mode != xt::SIM && a.raw.mode != xt::BACKTEST {
                continue;
            }
            if let Some(p) = a.pos.get_mut(sym) {
                let pay = -p.dir() * p.qty * mark * rate;
                a.raw.balance += pay;
                a.raw.funding += pay;
                p.funding += pay;
                a.dirty = true;
            }
        }
    }

    pub fn close_all(&self, mode: &str, reason: &str) -> (i64, Vec<String>) {
        let mut s = self.st.lock().unwrap();
        let mut closed = 0i64;
        let mut errs: Vec<String> = Vec::new();
        let ids: Vec<String> = s.accts.keys().cloned().collect();
        for id in ids {
            let skip = {
                let a = s.accts.get(&id).unwrap();
                (!mode.is_empty() && a.raw.mode != mode) || a.ex_mode()
            };
            if skip {
                continue;
            }
            let syms: Vec<String> = s.accts.get(&id).unwrap().pos.keys().cloned().collect();
            for sym in syms {
                let (last, aid) = {
                    let a = s.accts.get(&id).unwrap();
                    let p = a.pos.get(&sym).unwrap();
                    let mut last = p.mark;
                    if let Some(q) = self.o.feed.quote(&p.symbol) {
                        let (l, _) = qpx(&q);
                        if l > 0.0 {
                            last = l;
                        }
                    }
                    (last, a.raw.id.clone())
                };
                let mut a = s.accts.remove(&id).unwrap();
                let r = self.close_pos(&mut a, &sym, 1.0, last, reason, true, false);
                let ords: Vec<(String, String)> = a
                    .ord
                    .iter()
                    .map(|(k, o)| (k.clone(), o.symbol.clone()))
                    .collect();
                for (oid, osym) in ords {
                    a.ord.remove(&oid);
                    a.touch(&osym);
                }
                s.accts.insert(id.clone(), a);
                if r.ok {
                    closed += 1;
                } else {
                    errs.push(format!("{} {}: {}", aid, sym, r.reason));
                }
                let osyms: Vec<String> = s
                    .accts
                    .get(&id)
                    .unwrap()
                    .ord
                    .values()
                    .map(|o| o.symbol.clone())
                    .collect();
                for o in osyms {
                    self.refresh_watch(&o);
                }
                let a = s.accts.get_mut(&id).unwrap();
                self.persist(a);
            }
        }
        (closed, errs)
    }

    pub fn flush(&self) {
        let _ = self.retry_pending_acks();
        let mut s = self.st.lock().unwrap();
        let now = xt::now_ms();
        let ids: Vec<String> = s.accts.keys().cloned().collect();
        for id in ids {
            let a = s.accts.get_mut(&id).unwrap();
            if a.dirty {
                self.persist(a);
            }
            if self.o.db.is_some() && !self.o.backtest && now - a.last_eq >= 60000 {
                a.last_eq = now;
                let eq = {
                    let a = s.accts.get(&id).unwrap();
                    self.equity_of(a)
                };
                if let Some(db) = &self.o.db {
                    db.insert_equity(&id, now, eq);
                }
            }
        }
    }

    // ---------------- views ----------------

    pub fn view(&self, _s: &State, a: &Account) -> AccountView {
        let mut v = AccountView {
            id: a.raw.id.clone(),
            strategy: a.raw.strategy.clone(),
            mode: a.raw.mode.clone(),
            initial: a.raw.initial,
            balance: a.raw.balance,
            realized_pnl: a.raw.realized,
            fees: a.raw.fees,
            funding: a.raw.funding,
            margin_used: self.margin_used(a),
            trades: a.raw.wins + a.raw.losses,
            wins: a.raw.wins,
            losses: a.raw.losses,
            max_drawdown: a.raw.max_dd,
            accounting: a.raw.accounting.clone(),
            halted: a.raw.halted.clone(),
            positions: a.pos.len() as i64,
            orders: a.ord.len() as i64,
            ..Default::default()
        };
        for p in a.pos.values() {
            v.unrealized_pnl += p.upnl();
        }
        v.equity = a.raw.balance + v.unrealized_pnl;
        if v.trades > 0 {
            v.win_rate_pct = a.raw.wins as f64 / v.trades as f64 * 100.0;
        }
        let n = v.trades - v.accounting.total();
        if n > 0 {
            if !a.ex_mode() {
                v.accounting.simulated_trades += n;
            } else {
                v.accounting.unknown_trades += n;
            }
        }
        if a.raw.gross_loss > 0.0 {
            v.profit_factor = a.raw.gross_win / a.raw.gross_loss;
        } else if a.raw.gross_win > 0.0 {
            v.profit_factor = 9999.0;
        }
        if a.raw.peak > 0.0 {
            v.max_drawdown_pct = a.raw.max_dd / a.raw.peak * 100.0;
        }
        v
    }

    pub fn views(&self) -> Vec<AccountView> {
        let s = self.st.lock().unwrap();
        let mut out: Vec<AccountView> = s.accts.values().map(|a| self.view(&s, a)).collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    pub fn position_views(&self, mode: &str, acct: &str) -> Vec<PosView> {
        let s = self.st.lock().unwrap();
        let mut out = Vec::new();
        for a in s.accts.values() {
            if (!mode.is_empty() && a.raw.mode != mode) || (!acct.is_empty() && a.raw.id != acct) {
                continue;
            }
            for p in a.pos.values() {
                let mut v = PosView {
                    position: p.clone(),
                    upnl: p.upnl(),
                    mode: a.raw.mode.clone(),
                    strategy: a.raw.strategy.clone(),
                    duration_ms: self.now() - p.opened,
                    notional: p.qty * p.mark.max(p.entry),
                    price_age_ms: -1,
                    last_age_ms: -1,
                    mark_age_ms: -1,
                    book_age_ms: -1,
                    ..Default::default()
                };
                if p.margin > 0.0 {
                    v.upnl_pct = v.upnl / p.margin * 100.0;
                }
                if let Some(q) = self.o.feed.quote(&p.symbol) {
                    let (la, ma, ba) = quote_ages(&q, xt::now_ms());
                    v.last_age_ms = la;
                    v.mark_age_ms = ma;
                    v.book_age_ms = ba;
                    for x in [la, ma, ba] {
                        if x >= 0 && (v.price_age_ms < 0 || x < v.price_age_ms) {
                            v.price_age_ms = x;
                        }
                    }
                }
                out.push(v);
            }
        }
        out.sort_by(|a, b| {
            if a.position.opened != b.position.opened {
                a.position.opened.cmp(&b.position.opened)
            } else {
                a.position.symbol.cmp(&b.position.symbol)
            }
        });
        out
    }

    pub fn order_views(&self, mode: &str, acct: &str) -> Vec<xt::Order> {
        let s = self.st.lock().unwrap();
        let mut out = Vec::new();
        for a in s.accts.values() {
            if (!mode.is_empty() && a.raw.mode != mode) || (!acct.is_empty() && a.raw.id != acct) {
                continue;
            }
            for o in a.ord.values() {
                out.push(o.clone());
            }
        }
        out.sort_by(|a, b| {
            if a.created != b.created {
                a.created.cmp(&b.created)
            } else {
                a.id.cmp(&b.id)
            }
        });
        out
    }

    pub fn exchange_balance(&self, m: &str) -> (f64, f64) {
        let s = self.st.lock().unwrap();
        let b = s.ex_bal.get(m).cloned().unwrap_or([0.0, 0.0]);
        (b[0], b[1])
    }

    pub fn set_exchange_balance(&self, m: &str, wallet: f64, avail: f64) {
        let now = self.now();
        let mut s = self.st.lock().unwrap();
        s.ex_bal.insert(m.to_string(), [wallet, avail]);
        s.ex_bal_at.insert(m.to_string(), now);
    }

    pub fn account_ids(&self, mode: &str) -> Vec<String> {
        let s = self.st.lock().unwrap();
        let mut ids: Vec<String> = s
            .accts
            .iter()
            .filter(|(_, a)| mode.is_empty() || a.raw.mode == mode)
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        ids
    }

    pub fn trades(&self, acct: &str, limit: i64) -> Vec<xt::Trade> {
        if self.o.backtest {
            return self
                .bt_trades
                .lock()
                .unwrap()
                .iter()
                .filter(|t| acct.is_empty() || t.acct == acct)
                .cloned()
                .collect();
        }
        let Some(db) = &self.o.db else {
            return Vec::new();
        };
        let mut t = db.trades(acct, limit).unwrap_or_default();
        for x in t.iter_mut() {
            x.accounting = x.accounting_status();
        }
        t
    }

    pub fn report_for(&self, id: &str, curve: Option<Vec<[f64; 2]>>) -> Option<Report> {
        let (initial, strat, mode) = {
            let s = self.st.lock().unwrap();
            let a = s.accts.get(id)?;
            (a.raw.initial, a.raw.strategy.clone(), a.raw.mode.clone())
        };
        let curve = match curve {
            Some(c) => c,
            None => {
                if let Some(db) = &self.o.db {
                    if !self.o.backtest {
                        db.equity(id, 5000)
                    } else {
                        Vec::new()
                    }
                } else {
                    Vec::new()
                }
            }
        };
        Some(build_report(
            initial,
            id,
            &strat,
            &mode,
            &self.trades(id, 0),
            &curve,
        ))
    }
}

pub fn fmt_g8(v: f64) -> String {
    if v == 0.0 {
        return "0".into();
    }
    let s = format!("{:.8}", v);
    let s = s.trim_end_matches('0').trim_end_matches('.').to_string();
    s
}

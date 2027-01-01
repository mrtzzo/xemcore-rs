//! Exchange reconciliation, user-stream handling, kill switch.
use super::*;
use crate::bn;
use crate::xt;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct KillReport {
    pub closed: i64,
    pub failed: Vec<String>,
    pub details: Vec<String>,
}

impl KillReport {
    pub fn add(&mut self, ok: bool, f: String) {
        if !ok {
            self.failed.push(f);
        }
    }
}

impl Engine {
    pub async fn reconcile(&self, mode: &str) -> Result<(), String> {
        let Some(ex) = self.exchange(mode) else {
            return Ok(());
        };
        // ---- fetch external view (no lock) ----
        // A failed snapshot MUST NOT be treated as an empty account: fail closed and mark pending.
        let ex_pos = match ex.positions().await {
            Ok(p) => p,
            Err(e) => {
                self.mark_recon(
                    mode,
                    "DEGRADED",
                    &format!("positions snapshot failed: {}", e),
                );
                return Err(format!("positions snapshot failed: {}", e));
            }
        };
        let ex_orders = match ex.open_orders("").await {
            Ok(o) => o,
            Err(e) => {
                self.mark_recon(
                    mode,
                    "DEGRADED",
                    &format!("open orders snapshot failed: {}", e),
                );
                return Err(format!("open orders snapshot failed: {}", e));
            }
        };
        let ex_prots = match ex.protections("").await {
            Ok(o) => o,
            Err(e) => {
                self.mark_recon(
                    mode,
                    "DEGRADED",
                    &format!("protection orders snapshot failed: {}", e),
                );
                return Err(format!("protection orders snapshot failed: {}", e));
            }
        };
        let bal = match ex.balance().await {
            Ok(b) => b,
            Err(e) => {
                self.mark_recon(mode, "DEGRADED", &format!("balance snapshot failed: {}", e));
                return Err(format!("balance snapshot failed: {}", e));
            }
        };

        let mut st = self.st.lock().unwrap();
        self.set_exchange_balance_locked(&mut st, mode, bal.0, bal.1);

        // ------------------------------------------------------------------
        // 1) pending/unknown engine orders: resolve against exchange orders
        // ------------------------------------------------------------------
        let order_by_cid: BTreeMap<String, OrderState> = ex_orders
            .iter()
            .map(|o| (o.cid.clone(), o.clone()))
            .collect();
        let acct_ids: Vec<String> = st
            .accts
            .iter()
            .filter(|(_, a)| a.raw.mode == mode)
            .map(|(id, _)| id.clone())
            .collect();
        for id in acct_ids {
            let mut a = st.accts.remove(&id).unwrap();
            let ord_ids: Vec<String> = a.ord.keys().cloned().collect();
            for oid in ord_ids {
                let Some(o) = a.ord.get(&oid).cloned() else {
                    continue;
                };
                if o.status != xt::ST_PENDING_SUBMIT && o.status != xt::ST_UNKNOWN {
                    continue;
                }
                let found = order_by_cid.get(&o.id).cloned();
                if let Some(ost) = found {
                    self.apply_entry_update(&mut a, &oid, &ost, 0, 0.0, 0.0, None);
                }
            }
            a.dirty = true;
            self.persist(&mut a);
            st.accts.insert(id, a);
        }
        // resolve unknown orders by direct query (drop lock briefly)
        let unknown_ids: Vec<(String, String, String)> = st
            .accts
            .iter()
            .filter(|(_, a)| a.raw.mode == mode)
            .flat_map(|(id, a)| {
                a.ord
                    .values()
                    .map(move |o| (id.clone(), o.symbol.clone(), o.id.clone()))
            })
            .collect();
        if !unknown_ids.is_empty() {
            drop(st);
            let mut results = Vec::new();
            for (acct, sym, cid) in &unknown_ids {
                let r = ex.query(sym, cid).await;
                results.push((acct.clone(), sym.clone(), cid.clone(), r));
            }
            st = self.st.lock().unwrap();
            for (acct, sym, cid, r) in results {
                match r {
                    Ok(ost) => {
                        if let Some(a) = st.accts.get_mut(&acct) {
                            if a.ord.contains_key(&cid) {
                                if ost.terminal() || ost.exec_qty > 0.0 {
                                    self.apply_entry_update(a, &cid, &ost, 0, 0.0, 0.0, None);
                                    a.busy.remove(&sym);
                                }
                                a.dirty = true;
                                self.persist(a);
                            }
                        }
                    }
                    Err(ExchangeError::NotFound) => {
                        if let Some(a) = st.accts.get_mut(&acct) {
                            // unknown order: the exchange never accepted it (or it has fully expired).
                            // A local order with no exchange id that the exchange never saw is a
                            // phantom (e.g. a persisted intent whose submit never reached Binance);
                            // drop it so it cannot hold reserved margin forever.
                            let drop_phantom = a
                                .ord
                                .get(&cid)
                                .map(|o| {
                                    o.status == xt::ST_UNKNOWN
                                        || (o.status != xt::ST_PENDING_SUBMIT
                                            && o.exch_id.is_empty())
                                })
                                .unwrap_or(false);
                            if drop_phantom {
                                a.ord.remove(&cid);
                                a.busy.remove(&sym);
                                a.dirty = true;
                                self.persist(a);
                            }
                        }
                    }
                    Err(e) => {
                        // transient query failure: leave state pending, surface as recon pending
                        if let Some(a) = st.accts.get_mut(&acct) {
                            a.raw.mark_recon(
                                "PENDING",
                                &format!("order {} query failed: {}", cid, e),
                            );
                        }
                    }
                }
            }
        }

        // ------------------------------------------------------------------
        // 2) close intents left over from a crash: resolve by querying cid
        // ------------------------------------------------------------------
        let closing: Vec<(String, String, String)> = st
            .accts
            .iter()
            .filter(|(_, a)| a.raw.mode == mode)
            .flat_map(|(id, a)| {
                a.pos
                    .values()
                    .filter(|p| {
                        p.closing
                            && !p.close_cid.is_empty()
                            && !p.close_state.is_empty()
                            && !matches!(
                                p.close_state.as_str(),
                                crate::eng::close_state::CLOSE_FAILED
                            )
                    })
                    .map(move |p| (id.clone(), p.symbol.clone(), p.close_cid.clone()))
            })
            .collect();
        if !closing.is_empty() {
            drop(st);
            let mut results = Vec::new();
            for (acct, sym, cid) in &closing {
                results.push((acct.clone(), sym.clone(), ex.query(sym, cid).await));
            }
            st = self.st.lock().unwrap();
            for (acct, sym, r) in results {
                match r {
                    Ok(ost) if ost.exec_qty > 0.0 => {
                        let order_key = if !ost.exch_id.is_empty() {
                            ost.exch_id.clone()
                        } else {
                            ost.cid.clone()
                        };
                        if let Some(a) = st.accts.get_mut(&acct) {
                            let prior_state = a
                                .pos
                                .get(&sym)
                                .map(|p| p.close_state.clone())
                                .unwrap_or_default();
                            let (applied, closed) = if a.pos.contains_key(&sym) {
                                self.apply_close_execution(
                                    a,
                                    &sym,
                                    &ost,
                                    &order_key,
                                    "close (reconciled)",
                                )
                            } else {
                                (0.0, true)
                            };
                            let _ = prior_state;
                            if closed {
                                a.busy.remove(&sym);
                            } else if ost.terminal() {
                                // terminal with partial execution: settle the executed part only, then end the
                                // intent so the remainder can be closed by a new signal
                                if let Some(p) = a.pos.get_mut(&sym) {
                                    let cur = if p.close_state.is_empty() {
                                        crate::eng::close_state::CLOSE_PENDING.to_string()
                                    } else {
                                        p.close_state.clone()
                                    };
                                    let _ = crate::eng::close_state::transition(
                                        &cur,
                                        crate::eng::close_state::CLOSE_PARTIALLY_FILLED,
                                    );
                                    if let Ok(s) = crate::eng::close_state::transition(
                                        crate::eng::close_state::CLOSE_PARTIALLY_FILLED,
                                        crate::eng::close_state::OPEN,
                                    ) {
                                        p.close_state = s;
                                    }
                                    p.closing = false;
                                    p.close_cid.clear();
                                    p.close_qty = 0.0;
                                    p.close_since_ms = 0;
                                    p.close_applied_qty = 0.0;
                                    p.close_order_id.clear();
                                    a.busy.remove(&sym);
                                }
                            } else {
                                // nonterminal order with partial execution: keep tracking the order
                                if let Some(p) = a.pos.get_mut(&sym) {
                                    p.close_state =
                                        crate::eng::close_state::CLOSE_PARTIALLY_FILLED.to_string();
                                }
                            }
                            a.dirty = true;
                            self.persist(a);
                        }
                    }
                    // A nonterminal order with no execution yet, or an unknown/absent order: never
                    // clear tracking of a still-open order; unknown order => CLOSE_FAILED/OPEN.
                    Err(ExchangeError::NotFound) => {
                        if let Some(a) = st.accts.get_mut(&acct) {
                            if let Some(p) = a.pos.get_mut(&sym) {
                                // close order never reached/never filled: mark failed explicitly, position stays open
                                if p.close_state == crate::eng::close_state::CLOSE_INTENT_PERSISTED
                                    || p.close_state == crate::eng::close_state::CLOSE_PENDING
                                    || p.close_state == crate::eng::close_state::CLOSE_UNKNOWN
                                {
                                    p.close_state =
                                        crate::eng::close_state::CLOSE_FAILED.to_string();
                                }
                                if p.close_state == crate::eng::close_state::CLOSE_FAILED {
                                    if let Ok(s) = crate::eng::close_state::transition(
                                        &p.close_state,
                                        crate::eng::close_state::OPEN,
                                    ) {
                                        p.close_state = s;
                                    }
                                }
                                p.closing = false;
                                p.close_cid.clear();
                                p.close_qty = 0.0;
                                p.close_since_ms = 0;
                                p.close_applied_qty = 0.0;
                                p.close_order_id.clear();
                                a.busy.remove(&sym);
                                a.dirty = true;
                                self.persist(a);
                            }
                        }
                    }
                    Ok(ost) => {
                        // nonterminal order, nothing executed yet: keep intent + tracking. A terminal
                        // order with no execution (CANCELED/EXPIRED/REJECTED) resolves to CLOSE_FAILED/OPEN.
                        if ost.terminal() {
                            if let Some(a) = st.accts.get_mut(&acct) {
                                if let Some(p) = a.pos.get_mut(&sym) {
                                    p.close_state =
                                        crate::eng::close_state::CLOSE_FAILED.to_string();
                                    if let Ok(s) = crate::eng::close_state::transition(
                                        &p.close_state,
                                        crate::eng::close_state::OPEN,
                                    ) {
                                        p.close_state = s;
                                    }
                                    p.closing = false;
                                    p.close_cid.clear();
                                    p.close_qty = 0.0;
                                    p.close_since_ms = 0;
                                    p.close_applied_qty = 0.0;
                                    p.close_order_id.clear();
                                    a.busy.remove(&sym);
                                    a.dirty = true;
                                    self.persist(a);
                                }
                            }
                        }
                    }
                    Err(e) => {
                        if let Some(a) = st.accts.get_mut(&acct) {
                            a.raw.mark_recon(
                                "PENDING",
                                &format!("close intent query failed: {}", e),
                            );
                            if let Some(p) = a.pos.get_mut(&sym) {
                                // unknown outcome stays explicitly unresolved until a successful query
                                if p.close_state.is_empty()
                                    || p.close_state
                                        == crate::eng::close_state::CLOSE_INTENT_PERSISTED
                                {
                                    p.close_state =
                                        crate::eng::close_state::CLOSE_UNKNOWN.to_string();
                                }
                            }
                        }
                    }
                }
            }
        }

        // ------------------------------------------------------------------
        // 3) position reconciliation: compare exchange snapshot with local state
        // ------------------------------------------------------------------
        let tracked: BTreeSet<String> = st
            .accts
            .values()
            .filter(|a| a.raw.mode == mode)
            .flat_map(|a| a.pos.keys().cloned())
            .collect();
        let syms: Vec<String> = ex_pos.keys().cloned().collect();
        for sym in syms {
            let ep = &ex_pos[&sym];
            if tracked.contains(&sym) {
                // validate existing local position against the exchange snapshot
                let owner: Option<(String, xt::Position)> = st
                    .accts
                    .iter()
                    .filter(|(_, a)| a.raw.mode == mode)
                    .find_map(|(id, a)| a.pos.get(&sym).map(|p| (id.clone(), p.clone())));
                let in_flight = st.accts.values().any(|a| {
                    a.raw.mode == mode
                        && (a.is_busy(&sym) || a.pos.get(&sym).map(|p| p.closing).unwrap_or(false))
                });
                if let Some((aid, lp)) = owner.filter(|_| !in_flight) {
                    let ex_long = ep.amt > 0.0;
                    let local_long = lp.side == "LONG";
                    let ex_qty = ep.amt.abs();
                    let qty_mismatch = (lp.qty - ex_qty).abs() > 1e-9;
                    if ex_long != local_long {
                        // External side flip: settle the entire old exposure at the exchange mark
                        // (estimated) and adopt a fresh snapshot position for the new side. The old
                        // entry/PnL/protection state must never be carried into the opposite side.
                        if let Some(a) = st.accts.get_mut(&aid) {
                            let old = lp.clone();
                            let exit = if ep.mark > 0.0 {
                                ep.mark
                            } else if old.mark > 0.0 {
                                old.mark
                            } else {
                                old.entry
                            };
                            let fee = old.qty * exit * a.raw.cfg.taker_fee;
                            self.settle(
                                a,
                                &old,
                                old.qty,
                                exit,
                                fee,
                                "position flipped on exchange (reconciled)",
                                false,
                                &FillQuality::estimated_fill(),
                            );
                            let entry_px = if ep.entry > 0.0 { ep.entry } else { exit };
                            let mark_px = if ep.mark > 0.0 { ep.mark } else { entry_px };
                            let lev = if ep.lev > 0 { ep.lev } else { old.lev.max(1) };
                            let margin = if ep.margin > 0.0 {
                                ep.margin
                            } else {
                                ex_qty * entry_px / lev.max(1) as f64
                            };
                            let np = xt::Position {
                                id: xt::new_id("rc"),
                                acct: aid.clone(),
                                symbol: sym.clone(),
                                side: if ex_long {
                                    "LONG".into()
                                } else {
                                    "SHORT".into()
                                },
                                qty: ex_qty,
                                entry: entry_px,
                                mark: mark_px,
                                lev,
                                margin_mode: if ep.isolated {
                                    "ISOLATED".into()
                                } else {
                                    "CROSS".into()
                                },
                                margin,
                                opened: self.now(),
                                accounting: xt::ACCOUNTING_UNKNOWN.to_string(),
                                liq: ep.liq,
                                reason: "position flipped on exchange (reconciled)".into(),
                                ..Default::default()
                            };
                            a.pos.insert(sym.clone(), np);
                            a.dirty = true;
                            a.raw.mark_recon(
                                "PENDING",
                                &format!("position {} flipped externally; accounting reset", sym),
                            );
                            self.persist(a);
                        }
                    } else if qty_mismatch {
                        if let Some(a) = st.accts.get_mut(&aid) {
                            if ex_qty > lp.qty + 1e-9 {
                                // External increase: the added exposure has no locally observed
                                // fill/commission. Adopt the exchange snapshot and mark accounting
                                // UNKNOWN instead of fabricating exact entry/fee provenance.
                                let mut p = lp.clone();
                                p.qty = ex_qty;
                                if ep.entry > 0.0 {
                                    p.entry = ep.entry;
                                }
                                if ep.mark > 0.0 {
                                    p.mark = ep.mark;
                                }
                                if ep.lev > 0 {
                                    p.lev = ep.lev;
                                }
                                if ep.margin > 0.0 {
                                    p.margin = ep.margin;
                                }
                                p.accounting = xt::ACCOUNTING_UNKNOWN.to_string();
                                p.entry_fee_exact = false;
                                p.entry_price_exact = false;
                                p.entry_est_fees = 0.0;
                                p.entry_est_qty = 0.0;
                                a.pos.insert(sym.clone(), p);
                                a.dirty = true;
                                a.raw.mark_recon(
                                    "PENDING",
                                    &format!(
                                        "position {} increased externally; accounting unknown",
                                        sym
                                    ),
                                );
                                self.persist(a);
                            } else if ex_qty > 0.0 {
                                // External partial close: settle only the reduced quantity at the
                                // estimated mark price, then refresh the surviving snapshot fields.
                                let reduced = lp.qty - ex_qty;
                                let exit = if ep.mark > 0.0 { ep.mark } else { lp.entry };
                                let fee = reduced * exit * a.raw.cfg.taker_fee;
                                self.settle(
                                    a,
                                    &lp,
                                    reduced,
                                    exit,
                                    fee,
                                    "reduced on exchange (reconciled)",
                                    false,
                                    &FillQuality::estimated_fill(),
                                );
                                let mut p = a.pos.get(&sym).cloned().unwrap_or(lp.clone());
                                if ep.entry > 0.0 {
                                    p.entry = ep.entry;
                                }
                                if ep.mark > 0.0 {
                                    p.mark = ep.mark;
                                }
                                if ep.lev > 0 {
                                    p.lev = ep.lev;
                                }
                                if ep.margin > 0.0 {
                                    p.margin = ep.margin;
                                }
                                a.pos.insert(sym.clone(), p);
                                a.dirty = true;
                                a.raw.mark_recon(
                                    "PENDING",
                                    &format!("position {} re-synced from exchange", sym),
                                );
                                self.persist(a);
                            } else {
                                // Exchange reports a zero residual: settle the whole remaining
                                // position at the authoritative mark (never leave a phantom).
                                let exit = if ep.mark > 0.0 {
                                    ep.mark
                                } else if lp.mark > 0.0 {
                                    lp.mark
                                } else {
                                    lp.entry
                                };
                                let fee = lp.qty * exit * a.raw.cfg.taker_fee;
                                self.settle(
                                    a,
                                    &lp,
                                    lp.qty,
                                    exit,
                                    fee,
                                    "closed on exchange (reconciled)",
                                    false,
                                    &FillQuality::estimated_fill(),
                                );
                                a.raw.mark_recon(
                                    "PENDING",
                                    &format!("position {} missing on exchange", sym),
                                );
                                a.dirty = true;
                                self.persist(a);
                            }
                        }
                    }
                }
                continue;
            }
            // an entry still in flight explains the position: do not adopt it a second time
            if st.accts.values().any(|a| {
                a.raw.mode == mode && (a.is_busy(&sym) || a.ord.values().any(|o| o.symbol == sym))
            }) {
                continue;
            }
            // external position not tracked locally: adopt it (never overwrite local state blindly)
            let acct_id = format!("adopted:{}:{}", mode, sym);
            let a = st.accts.entry(acct_id.clone()).or_insert_with(|| Account {
                raw: AccountRaw {
                    id: acct_id.clone(),
                    strategy: "adopted".into(),
                    mode: mode.to_string(),
                    initial: bal.0,
                    balance: bal.0,
                    peak: bal.0,
                    created: self.now(),
                    ..Default::default()
                },
                ..Default::default()
            });
            let long = ep.amt > 0.0;
            let p = xt::Position {
                id: xt::new_id("ad"),
                acct: acct_id.clone(),
                symbol: sym.clone(),
                side: if long { "LONG".into() } else { "SHORT".into() },
                qty: ep.amt.abs(),
                entry: ep.entry,
                mark: ep.mark,
                lev: ep.lev,
                margin_mode: if ep.isolated {
                    "ISOLATED".into()
                } else {
                    "CROSS".into()
                },
                margin: ep.margin,
                opened: self.now(),
                adopted: true,
                accounting: xt::ACCOUNTING_UNKNOWN.to_string(),
                liq: ep.liq,
                reason: "adopted external position".into(),
                ..Default::default()
            };
            a.pos.insert(sym.clone(), p);
            a.dirty = true;
            a.raw
                .mark_recon("PENDING", &format!("adopted external position {}", sym));
            self.persist(a);
            self.refresh_watch(&sym);
        }
        // tracked positions missing on the exchange: close them (validated snapshot already fetched)
        let ex_syms: BTreeSet<String> = ex_pos.keys().cloned().collect();
        let mut missing: Vec<(String, String)> = Vec::new();
        for (id, a) in st.accts.iter().filter(|(_, a)| a.raw.mode == mode) {
            for (s, p) in a.pos.iter() {
                if !ex_syms.contains(s) && !a.is_busy(s) && !p.closing {
                    missing.push((id.clone(), s.clone()));
                }
            }
        }
        for (acct, sym) in missing {
            if let Some(a) = st.accts.get_mut(&acct) {
                if let Some(p) = a.pos.get(&sym).cloned() {
                    let exit = if p.mark > 0.0 { p.mark } else { p.entry };
                    let fee = p.qty * exit * a.raw.cfg.taker_fee;
                    let fq = FillQuality {
                        fee_exact: false,
                        pnl_exact: false,
                        funding_exact: false,
                        simulated: false,
                        realized: None,
                        fee_asset: String::new(),
                    };
                    self.settle(
                        a,
                        &p,
                        p.qty,
                        exit,
                        fee,
                        "closed on exchange (reconciled)",
                        false,
                        &fq,
                    );
                    a.raw
                        .mark_recon("PENDING", &format!("position {} missing on exchange", sym));
                    a.dirty = true;
                    self.persist(a);
                }
            }
        }

        // ------------------------------------------------------------------
        // 4) protections: verify every open position has its native SL/TP
        // ------------------------------------------------------------------
        let prot_by_sym: BTreeMap<String, Vec<ProtectOrder>> = {
            let mut m: BTreeMap<String, Vec<ProtectOrder>> = BTreeMap::new();
            for p in &ex_prots {
                m.entry(p.symbol.clone()).or_default().push(p.clone());
            }
            m
        };
        let need_prot: Vec<(String, String)> = st
            .accts
            .iter()
            .filter(|(_, a)| a.raw.mode == mode)
            .flat_map(|(id, a)| {
                a.pos
                    .values()
                    .filter(|p| (p.sl > 0.0 || p.tp > 0.0) && !p.closing)
                    .map(move |p| (id.clone(), p.symbol.clone()))
            })
            .collect();
        // orphaned protective orders: protective records on the exchange for symbols with NO local
        // position (e.g. left after a close whose cleanup failed). They are flagged and cancelled so
        // they can never be mistaken for valid protection of a future position.
        let local_pos_syms: BTreeSet<String> = st
            .accts
            .values()
            .filter(|a| a.raw.mode == mode)
            .flat_map(|a| a.pos.keys().cloned())
            .collect();
        let orphan_syms: Vec<String> = prot_by_sym
            .keys()
            .filter(|s| is_our_protection_prot(&prot_by_sym[*s]) && !local_pos_syms.contains(*s))
            .cloned()
            .collect();
        for sym in orphan_syms {
            let list = prot_by_sym.get(&sym).cloned().unwrap_or_default();
            drop(st);
            let mut failed = false;
            for o in &list {
                if is_our_protection(&o.cid) {
                    if let Err(e) = ex.cancel_protect(&sym, &o.id).await {
                        failed = true;
                        let _ = e;
                    }
                }
            }
            st = self.st.lock().unwrap();
            if failed {
                // unsuccessful cleanup is recorded, never silently ignored
                for a in st.accts.values_mut() {
                    if a.raw.mode == mode {
                        a.raw.mark_recon(
                            "PENDING",
                            &format!("orphan protection cleanup failed for {}", sym),
                        );
                    }
                }
            }
        }
        for (acct, sym) in need_prot {
            let p = {
                let Some(a) = st.accts.get(&acct) else {
                    continue;
                };
                let Some(p) = a.pos.get(&sym) else { continue };
                p.clone()
            };
            let list = prot_by_sym.get(&sym).cloned().unwrap_or_default();
            // network/cancel/replace without holding the engine lock
            drop(st);
            let verified = self.enforce_protection_orders(&ex, &sym, &p, list).await;
            st = self.st.lock().unwrap();
            if let Some(a) = st.accts.get_mut(&acct) {
                if let Some(pm) = a.pos.get_mut(&sym) {
                    if verified.is_ok() {
                        pm.prot = "OK".into();
                        pm.unprot_since = 0;
                    } else {
                        pm.prot = "FAILED".into();
                        if pm.unprot_since == 0 {
                            pm.unprot_since = self.now();
                        }
                        let msg = verified.as_ref().err().cloned().unwrap_or_default();
                        a.raw.mark_recon(
                            "PENDING",
                            &format!("protection enforcement for {} failed: {}", sym, msg),
                        );
                    }
                    a.dirty = true;
                }
            }
        }
        // ------------------------------------------------------------------
        // 5) execution history & funding income reconciliation (dedup by exchange id)
        // Includes closed-position trades persisted in SQLite so closed accounting can be corrected
        // from authoritative exchange execution/funding history (offline mock fixtures in tests).
        // ------------------------------------------------------------------
        let mut tracked_syms: BTreeSet<String> = st
            .accts
            .values()
            .filter(|a| a.raw.mode == mode)
            .flat_map(|a| {
                a.pos
                    .keys()
                    .cloned()
                    .chain(a.ord.values().map(|o| o.symbol.clone()))
            })
            .collect();
        let closed_trades: Vec<xt::Trade> = match &self.o.db {
            Some(db) if !self.o.backtest => db
                .trades("", 0)
                .unwrap_or_default()
                .into_iter()
                .filter(|t| t.mode == mode)
                .collect(),
            _ => Vec::new(),
        };
        for t in &closed_trades {
            tracked_syms.insert(t.symbol.clone());
        }
        // fetch first: the engine lock must never be held across a network call
        drop(st);
        let mut histories = Vec::new();
        for sym in tracked_syms.clone() {
            let r = ex.trades_since(&sym, 0).await;
            histories.push((sym, r));
        }
        st = self.st.lock().unwrap();
        for (sym, history) in histories {
            // execution history: fills not yet applied (by trade id). Incomplete/failed fetch ->
            // PENDING (never treated as "no executions").
            match history {
                Ok(trades) => {
                    for t in trades {
                        if t.id <= 0 || !t.qty.is_finite() || t.qty <= 0.0 {
                            continue;
                        }
                        // 5a) open position: correct modeled entry/exit accounting or backfill a
                        // missed close execution. Never duplicate a trade id already applied.
                        let acct_for = st
                            .accts
                            .iter()
                            .find(|(_, a)| a.raw.mode == mode && a.pos.contains_key(&sym))
                            .map(|(id, _)| id.clone());
                        if let Some(aid) = acct_for {
                            if let Some(a) = st.accts.get_mut(&aid) {
                                let seen_t = a.exec_seen(&format!("t:{}", t.id))
                                    || a.exec_seen(&format!("t:{}", t.id));
                                if !seen_t {
                                    let order_id = t.order_id.to_string();
                                    let known_order = a.ord.values().any(|o| o.exch_id == order_id)
                                        || a.pos
                                            .get(&sym)
                                            .map(|p| {
                                                p.close_order_id == order_id
                                                    || p.entry_order_id == t.order_id
                                                    || p.order_cid == order_id
                                            })
                                            .unwrap_or(false);
                                    if known_order {
                                        if self.correct_open_from_history(a, &sym, &t) {
                                            a.dirty = true;
                                        }
                                    } else {
                                        a.raw.mark_recon(
                                            "PENDING",
                                            &format!(
                                                "unattributed execution {} on {} (order {})",
                                                t.id, sym, t.order_id
                                            ),
                                        );
                                    }
                                }
                            }
                        }
                        // 5b) closed trade rows for this symbol: attributable executions correct
                        // only the estimated fee/PnL components, exactly once per fill id.
                        let db = match &self.o.db {
                            Some(db) if !self.o.backtest => db.clone(),
                            _ => continue,
                        };
                        let rows = db.trades("", 0).unwrap_or_default();
                        for tr_old in rows {
                            if tr_old.mode != mode
                                || tr_old.symbol != sym
                                || tr_old.fill_ids.contains(&t.id)
                            {
                                continue;
                            }
                            let order_id = t.order_id.to_string();
                            let is_close = !tr_old.close_order_id.is_empty()
                                && tr_old.close_order_id == order_id;
                            let is_entry = (!tr_old.entry_order_cid.is_empty()
                                && tr_old.entry_order_cid == order_id)
                                || (tr_old.entry_order_id > 0
                                    && tr_old.entry_order_id == t.order_id);
                            let no_ids = tr_old.close_order_id.is_empty()
                                && tr_old.entry_order_cid.is_empty()
                                && tr_old.entry_order_id == 0;
                            let fallback_ok = no_ids
                                && t.time > 0
                                && tr_old.opened > 0
                                && tr_old.closed > 0
                                && t.time >= tr_old.opened
                                && t.time <= tr_old.closed;
                            if !(is_close || is_entry || fallback_ok) {
                                continue;
                            }
                            let mut tr = tr_old.clone();
                            let acct_id = tr.acct.clone();
                            let attr_close = is_close || (!is_entry && !no_ids);
                            if self.apply_history_to_trade(
                                &mut tr,
                                &t,
                                &acct_id,
                                attr_close && (is_close || !is_entry),
                            ) {
                                if let Some(a) = st.accts.get_mut(&acct_id) {
                                    apply_trade_account_delta(a, &tr_old, &tr);
                                    a.dirty = true;
                                    let _ = self.persist_err_trade(a, Some(&tr));
                                    a.dirty = false;
                                } else {
                                    let _ = db.update_trade(&tr);
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    for a in st.accts.values_mut() {
                        if a.raw.mode == mode
                            && (a.pos.contains_key(&sym)
                                || closed_trades.iter().any(|t| t.symbol == sym))
                        {
                            a.raw.mark_recon(
                                "PENDING",
                                &format!("execution history query failed for {}: {}", sym, e),
                            );
                        }
                    }
                }
            }
        }
        // funding income: dedup by canonical transaction id; applied to open positions AND closed
        // trade records of the symbol (closed-position accounting correction). Only quote-asset
        // funding rows change quote balance; non-quote rows are recorded as provenance.
        let mut targets: Vec<(String, String)> = st
            .accts
            .iter()
            .filter(|(_, a)| a.raw.mode == mode)
            .flat_map(|(id, a)| a.pos.iter().map(move |(s, _)| (id.clone(), s.clone())))
            .collect();
        let mut closed_fund_syms: BTreeSet<String> = BTreeSet::new();
        for t in &closed_trades {
            closed_fund_syms.insert(t.symbol.clone());
        }
        for sym in &closed_fund_syms {
            if !targets.iter().any(|(_, x)| x == sym) {
                targets.push((String::new(), sym.clone()));
            }
        }
        drop(st);
        let mut fundings = Vec::new();
        for (aid, sym) in targets {
            let r = ex.funding_income(&sym, 0, 0).await;
            fundings.push((aid, sym, r));
        }
        st = self.st.lock().unwrap();
        for (aid, sym, result) in fundings {
            match result {
                Ok(recs) => {
                    for r in recs {
                        if r.tran.is_empty() {
                            continue;
                        }
                        let typ_ok = r.typ.is_empty()
                            || r.typ.eq_ignore_ascii_case("FUNDING_FEE")
                            || r.typ.to_ascii_lowercase().contains("funding");
                        if !typ_ok {
                            continue;
                        }
                        let quote = xt::quote_asset(&sym);
                        let asset_ok = r.asset.is_empty()
                            || quote.is_empty()
                            || r.asset.eq_ignore_ascii_case(&quote);
                        let key = format!("fund:{}", r.tran);
                        if !aid.is_empty() {
                            if let Some(a) = st.accts.get_mut(&aid) {
                                let mut pos = a.pos.get(&sym).cloned();
                                if let Some(p) = pos.as_mut() {
                                    if r.time > 0 && r.time < p.opened {
                                        continue;
                                    }
                                    if p.funding_ids.iter().any(|x| x == &key)
                                        || a.raw.applied_execs.contains(&key)
                                    {
                                        continue;
                                    }
                                    p.funding_ids.push(key.clone());
                                    if asset_ok {
                                        a.exec_mark(&key);
                                        p.funding += r.amount;
                                        a.raw.funding += r.amount;
                                        a.raw.balance += r.amount;
                                    } else {
                                        p.observed_fee = p.observed_fee.max(r.amount.abs());
                                        p.observed_fee_asset = r.asset.clone();
                                    }
                                    a.dirty = true;
                                }
                                if let Some(p) = pos {
                                    a.pos.insert(sym.clone(), p);
                                }
                            }
                        }
                        // closed-trade funding correction (dedup by funding transaction id)
                        if let Some(db) = &self.o.db {
                            if !self.o.backtest {
                                let rows = db.trades("", 0).unwrap_or_default();
                                for tr_old in rows {
                                    if tr_old.mode != mode
                                        || tr_old.symbol != sym
                                        || tr_old.funding_ids.iter().any(|x| x == &key)
                                    {
                                        continue;
                                    }
                                    if r.time > 0 && tr_old.opened > 0 && r.time < tr_old.opened {
                                        continue;
                                    }
                                    if r.time > 0 && tr_old.closed > 0 && r.time > tr_old.closed {
                                        continue;
                                    }
                                    let mut tr = tr_old.clone();
                                    tr.funding_ids.push(key.clone());
                                    if asset_ok && r.amount.is_finite() {
                                        tr.funding += r.amount;
                                        tr.estimated_funding =
                                            (tr.estimated_funding - r.amount).max(0.0);
                                        tr.net = tr.pnl - tr.fees + tr.funding;
                                        let acct_id = if !tr.acct.is_empty() {
                                            tr.acct.clone()
                                        } else {
                                            aid.clone()
                                        };
                                        if let Some(a) = st.accts.get_mut(&acct_id) {
                                            apply_trade_account_delta(a, &tr_old, &tr);
                                            let _ = self.persist_err_trade(a, Some(&tr));
                                            a.dirty = false;
                                        } else {
                                            let _ = db.update_trade(&tr);
                                        }
                                    } else {
                                        tr.exchange_fee = tr.exchange_fee.max(r.amount.abs());
                                        tr.exchange_fee_asset = r.asset.clone();
                                        let _ = db.update_trade(&tr);
                                    }
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    if !aid.is_empty() {
                        if let Some(a) = st.accts.get_mut(&aid) {
                            a.raw.mark_recon(
                                "PENDING",
                                &format!("funding history query failed for {}: {}", sym, e),
                            );
                        }
                    } else {
                        for a in st.accts.values_mut() {
                            if a.raw.mode == mode {
                                a.raw.mark_recon(
                                    "PENDING",
                                    &format!(
                                        "closed-trade funding history query failed for {}: {}",
                                        sym, e
                                    ),
                                );
                            }
                        }
                    }
                }
            }
        }
        // accounts that had only clean snapshots are healthy again (a previous transient failure
        // must not leave the account stuck in DEGRADED with its old error message)
        for a in st.accts.values_mut() {
            if a.raw.mode == mode && (a.raw.recon.is_empty() || a.raw.recon == "DEGRADED") {
                a.raw.mark_recon("OK", "");
            }
        }
        // busy flags of exchange-mode accounts should not stay stuck after a restart
        for a in st.accts.values_mut() {
            if a.raw.mode == mode && !a.busy.is_empty() {
                // keep open/close busy only while intents exist; clear otherwise
                let syms: Vec<String> = a.busy.keys().cloned().collect();
                for s in syms {
                    let has_intent = a.ord.values().any(|o| o.symbol == s)
                        || a.pos.values().any(|p| p.symbol == s && p.closing);
                    if !has_intent {
                        a.busy.remove(&s);
                    }
                }
            }
        }
        Ok(())
    }

    fn set_exchange_balance_locked(&self, st: &mut State, mode: &str, wallet: f64, avail: f64) {
        let now = self.now();
        st.ex_bal.insert(mode.to_string(), [wallet, avail]);
        st.ex_bal_at.insert(mode.to_string(), now);
    }

    pub fn on_user_event(&self, mode: &str, ev: bn::UserEvent) {
        match ev.typ.as_str() {
            "ORDER_TRADE_UPDATE" => {
                if let Some(o) = &ev.order {
                    self.on_user_order(mode, o);
                }
            }
            "ALGO_UPDATE" => {
                if ev.algo.is_some() {
                    self.kick(mode);
                }
            }
            "ACCOUNT_UPDATE" => {
                self.kick(mode);
            }
            _ => {}
        }
    }

    fn on_user_order(&self, mode: &str, u: &bn::UserOrder) {
        // A commission is exact quote-currency accounting only when its asset is absent (legacy)
        // or matches the symbol's quote asset. Commission paid in another asset (e.g. BNB) must
        // never be treated as a quote fee: model the quote fee instead.
        let quote = xt::quote_asset(&u.symbol);
        let quote_ok = u.comm_asset.is_empty()
            || quote.is_empty()
            || u.comm_asset.eq_ignore_ascii_case(&quote)
            || u.symbol.ends_with(&u.comm_asset);
        let commission = if u.commission > 0.0 && u.commission.is_finite() && quote_ok {
            Some(u.commission)
        } else {
            None
        };
        let mut st = self.st.lock().unwrap();
        let acct_ids: Vec<String> = st
            .accts
            .iter()
            .filter(|(_, a)| a.raw.mode == mode)
            .map(|(id, _)| id.clone())
            .collect();
        for id in acct_ids {
            let mut a = st.accts.remove(&id).unwrap();
            let mut touched = false;
            // entry orders tracked by cid: canonical update (dedupe by trade id, monotonic cum qty)
            if a.ord.contains_key(&u.cid) {
                let st_order = OrderState {
                    exch_id: u.order_id.to_string(),
                    cid: u.cid.clone(),
                    symbol: u.symbol.clone(),
                    side: u.side.clone(),
                    status: u.status.clone(),
                    avg_price: u.avg_px,
                    exec_qty: u.cum_qty,
                    orig_qty: u.orig_qty,
                    price: a.ord.get(&u.cid).map(|o| o.price).unwrap_or(0.0),
                    reduce_only: u.reduce_only,
                    commission,
                    commission_asset: u.comm_asset.clone(),
                    realized: if u.realized != 0.0 {
                        Some(u.realized)
                    } else {
                        None
                    },
                };
                let fee = commission;
                let changed = self.apply_entry_update(
                    &mut a, &u.cid, &st_order, u.trade_id, u.last_qty, u.last_px, fee,
                );
                if changed {
                    touched = true;
                }
            } else if u.trade_id > 0
                && commission.is_some()
                && u.last_qty > 0.0
                && u.last_qty.is_finite()
                && !u.reduce_only
                && !u.close_pos
            {
                // The entry order was already removed (terminal confirmation) before this
                // individual WS execution arrived. A late authoritative commission can still
                // correct the modeled fee booked from REST/cumulative confirmation.
                let key = format!("t:{}", u.trade_id);
                if !a.exec_seen(&key) {
                    let entry_fill = a
                        .pos
                        .get(&u.symbol)
                        .map(|p| {
                            !p.closing
                                && ((p.side == "LONG" && u.side.eq_ignore_ascii_case("BUY"))
                                    || (p.side == "SHORT" && u.side.eq_ignore_ascii_case("SELL")))
                        })
                        .unwrap_or(false);
                    if entry_fill {
                        a.exec_mark(&key);
                        if self.correct_entry_commission(
                            &mut a,
                            &u.symbol,
                            u.last_qty,
                            commission.unwrap(),
                            &u.comm_asset,
                        ) {
                            touched = true;
                        }
                    }
                }
            }
            // reduce-only close fills: settle the individual execution once, keyed by trade id.
            // If the fill has no trade id (cannot be uniquely identified), leave it for reconcile
            // rather than inventing an unreliable identity.
            if (u.reduce_only || u.close_pos || u.exec_type == "TRADE")
                && u.trade_id > 0
                && u.last_qty > 0.0
                && u.last_px > 0.0
            {
                if let Some(p) = a.pos.get(&u.symbol).cloned() {
                    if p.closing {
                        // only attribute fills belonging to the tracked close order when a cid is known
                        let matches_close = p.close_cid.is_empty()
                            || u.cid == p.close_cid
                            || (!p.close_order_id.is_empty()
                                && u.order_id.to_string() == p.close_order_id);
                        if matches_close {
                            // exchange cid is the authoritative order identity
                            let st = OrderState {
                                exch_id: u.order_id.to_string(),
                                cid: u.cid.clone(),
                                symbol: u.symbol.clone(),
                                side: u.side.clone(),
                                status: u.status.clone(),
                                avg_price: u.avg_px,
                                exec_qty: u.cum_qty,
                                orig_qty: u.orig_qty,
                                price: 0.0,
                                reduce_only: true,
                                commission,
                                commission_asset: u.comm_asset.clone(),
                                realized: if u.realized != 0.0 {
                                    Some(u.realized)
                                } else {
                                    None
                                },
                            };
                            // missed earlier fills: this event's commission and PnL cover only
                            // its own quantity, so the combined booking is an estimate
                            let mut st = st;
                            if u.cum_qty - p.close_applied_qty > u.last_qty + 1e-9 {
                                st.commission = None;
                                st.realized = None;
                            }
                            let order_key = if !u.order_id.to_string().is_empty() {
                                u.order_id.to_string()
                            } else {
                                p.close_cid.clone()
                            };
                            let (applied, closed) = self.apply_close_execution_tid(
                                &mut a,
                                &u.symbol,
                                &st,
                                &order_key,
                                u.trade_id,
                                "close (ws fill)",
                            );
                            if applied > 0.0 || closed {
                                touched = true;
                            }
                        }
                    }
                }
            }
            if touched {
                a.dirty = true;
            }
            if a.dirty {
                self.persist(&mut a);
            }
            st.accts.insert(id, a);
        }
        drop(st);
        self.kick(mode);
    }

    pub async fn wait_idle(&self, d: Duration) -> Vec<String> {
        let deadline = tokio::time::Instant::now() + d;
        loop {
            {
                let st = self.st.lock().unwrap();
                let busy: Vec<String> = st
                    .accts
                    .iter()
                    .flat_map(|(id, a)| {
                        a.busy
                            .iter()
                            .filter(|(_, v)| !v.is_empty())
                            .map(move |(s, _)| format!("{}:{}", id, s))
                    })
                    .collect();
                if busy.is_empty() {
                    return Vec::new();
                }
                if tokio::time::Instant::now() >= deadline {
                    return busy;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Returns `(tracked order count, has position)` for one account and symbol.
    fn open_on_symbol(&self, acct: &str, sym: &str) -> (usize, bool) {
        let st = self.st.lock().unwrap();
        match st.accts.get(acct) {
            Some(a) => (
                a.ord.values().filter(|o| o.symbol == sym).count(),
                a.pos.contains_key(sym),
            ),
            None => (0, false),
        }
    }

    pub async fn kill_switch(&self, close_positions: bool, idle_wait: Duration) -> KillReport {
        let mut rep = KillReport::default();
        self.set_kill(true);
        if let Err(e) = self.persist_kill(true) {
            rep.add(
                false,
                format!("kill switch will not survive a restart: {}", e),
            );
        }
        let busy = self.wait_idle(idle_wait).await;
        for b in &busy {
            rep.add(false, format!("still busy: {}", b));
        }
        let modes = vec![xt::DEMO.to_string(), xt::REAL.to_string()];
        for mode in modes {
            if !self.has_exchange(&mode) {
                continue;
            }
            if let Err(e) = self.reconcile(&mode).await {
                rep.add(false, format!("reconcile {}: {}", mode, e));
                continue;
            }
            let targets: Vec<(String, String)> = {
                let st = self.st.lock().unwrap();
                st.accts
                    .iter()
                    .filter(|(_, a)| a.raw.mode == mode)
                    .flat_map(|(id, a)| {
                        let syms = a
                            .ord
                            .values()
                            .map(|o| (id.clone(), o.symbol.clone(), String::new()));
                        let pos = a
                            .pos
                            .values()
                            .filter(|_| close_positions)
                            .map(|p| (id.clone(), p.symbol.clone(), p.side.clone()));
                        syms.chain(pos).map(|(i, s, _)| (i, s)).collect::<Vec<_>>()
                    })
                    .collect()
            };
            let mut seen = BTreeSet::new();
            for (acct, sym) in targets {
                if !seen.insert((acct.clone(), sym.clone())) {
                    continue;
                }
                let _ = self
                    .cancel_live(
                        &acct,
                        &xt::Signal {
                            action: "CANCEL_ORDER".into(),
                            symbol: sym.clone(),
                            ..Default::default()
                        },
                    )
                    .await;
                let (orders_left, has_position) = self.open_on_symbol(&acct, &sym);
                if orders_left > 0 {
                    rep.add(
                        false,
                        format!(
                            "cancel {} {}: {} order(s) still open",
                            acct, sym, orders_left
                        ),
                    );
                }
                if close_positions && has_position {
                    let r = self.close_live(&acct, &sym, 1.0, "kill switch").await;
                    if !r.ok {
                        rep.add(false, format!("close {} {}: {}", acct, sym, r.reason));
                    } else if self.open_on_symbol(&acct, &sym).1 {
                        rep.add(false, format!("close {} {}: not yet confirmed", acct, sym));
                    } else {
                        rep.closed += 1;
                    }
                }
            }
        }
        rep
    }

    pub async fn verify_adapter(&self, mode: &str) -> Result<Vec<String>, String> {
        let Some(ex) = self.exchange(mode) else {
            return Ok(vec!["no exchange adapter".into()]);
        };
        let mut mm: Vec<String> = Vec::new();
        match ex.positions().await {
            Ok(p) => {
                let st = self.st.lock().unwrap();
                let tracked: BTreeMap<String, xt::Position> = st
                    .accts
                    .values()
                    .filter(|a| a.raw.mode == mode)
                    .flat_map(|a| a.pos.iter().map(|(k, v)| (k.clone(), v.clone())))
                    .collect();
                for (sym, ep) in p.iter() {
                    match tracked.get(sym) {
                        None => mm.push(format!("extra exchange position {}", sym)),
                        Some(tp) => {
                            if (tp.qty - ep.amt.abs()).abs() > 1e-9 {
                                mm.push(format!(
                                    "qty mismatch {}: local {} exchange {}",
                                    sym,
                                    tp.qty,
                                    ep.amt.abs()
                                ));
                            }
                        }
                    }
                }
                for sym in tracked.keys() {
                    if !p.contains_key(sym) {
                        mm.push(format!("missing exchange position {}", sym));
                    }
                }
            }
            Err(e) => mm.push(format!("positions: {}", e)),
        }
        Ok(mm)
    }

    pub fn has_open_state(&self, mode: &str) -> bool {
        let st = self.st.lock().unwrap();
        st.accts
            .values()
            .filter(|a| a.raw.mode == mode)
            .any(|a| !a.pos.is_empty() || !a.ord.is_empty())
    }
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

/// Adjusts account aggregates after a closed trade record was corrected (fees, realized PnL,
/// win/loss buckets and accounting classification). `net` is recomputed on the corrected trade.
fn apply_trade_account_delta(a: &mut Account, old: &xt::Trade, new: &xt::Trade) {
    let dfee = new.fees - old.fees;
    let dpnl = new.pnl - old.pnl;
    let dfund = new.funding - old.funding;
    if dfee.is_finite() {
        a.raw.fees += dfee;
        a.raw.balance -= dfee;
    }
    if dpnl.is_finite() {
        a.raw.realized += dpnl;
        a.raw.balance += dpnl;
    }
    if dfund.is_finite() {
        a.raw.funding += dfund;
        a.raw.balance += dfund;
    }
    let old_net = old.pnl - old.fees + old.funding;
    let new_net = new.pnl - new.fees + new.funding;
    if old_net != new_net {
        if old_net > 0.0 {
            a.raw.wins = (a.raw.wins - 1).max(0);
            a.raw.gross_win = (a.raw.gross_win - old_net).max(0.0);
        } else {
            a.raw.losses = (a.raw.losses - 1).max(0);
            a.raw.gross_loss = (a.raw.gross_loss + old_net).max(0.0);
        }
        if new_net > 0.0 {
            a.raw.wins += 1;
            a.raw.gross_win += new_net;
        } else {
            a.raw.losses += 1;
            a.raw.gross_loss += -new_net;
        }
    }
    let old_acct = old.accounting_status();
    let new_acct = new.accounting_status();
    if old_acct != new_acct {
        a.raw.accounting.remove(&old_acct);
        a.raw.accounting.add(&new_acct);
    }
    a.dirty = true;
}

impl Engine {
    /// Applies one authoritative execution to an open position's *estimated* entry/exit accounting.
    /// Only adjusts modeled components (never overwrites exact exchange values) and records the
    /// fill id as applied for replay dedupe. Returns true when the position was changed.
    pub(crate) fn correct_open_from_history(
        &self,
        a: &mut Account,
        sym: &str,
        t: &bn::UserTrade,
    ) -> bool {
        if t.id <= 0 || !t.qty.is_finite() || t.qty <= 0.0 {
            return false;
        }
        let key = format!("hist:fill:{}", t.id);
        let already = a.raw.applied_execs.contains(&key);
        let quote = xt::quote_asset(sym);
        let asset_ok =
            t.fee_asset.is_empty() || quote.is_empty() || t.fee_asset.eq_ignore_ascii_case(&quote);
        let mut changed = false;
        let mut gap = false;
        let mut fee_delta = 0.0f64;
        let mut mark_extra = false;
        {
            let Some(p) = a.pos.get_mut(sym) else {
                return false;
            };
            gap = p.fill_attribution_gap;
            if already && !gap {
                mark_extra = true;
            } else {
                let is_entry = p.order_cid == t.order_id.to_string()
                    || p.entry_order_id == t.order_id
                    || ((p.side == "LONG" && t.side.eq_ignore_ascii_case("BUY"))
                        || (p.side == "SHORT" && t.side.eq_ignore_ascii_case("SELL")));
                if asset_ok && t.fee.is_finite() && t.fee >= 0.0 {
                    if is_entry {
                        let take = t.qty.min(p.entry_est_qty.max(0.0));
                        if take > 1e-12 && p.entry_est_qty > 0.0 {
                            let old = p.entry_est_fees * (take / p.entry_est_qty);
                            let actual = t.fee * (take / t.qty);
                            let delta = actual - old;
                            p.fees += delta;
                            fee_delta = delta;
                            p.entry_est_fees = (p.entry_est_fees - old).max(0.0);
                            p.entry_est_qty = (p.entry_est_qty - take).max(0.0);
                            if p.entry_est_qty <= 1e-12 {
                                p.entry_est_qty = 0.0;
                            }
                            if p.entry_est_fees <= 1e-12 {
                                p.entry_est_fees = 0.0;
                            }
                            if p.entry_est_qty == 0.0 && p.entry_est_fees == 0.0 {
                                p.entry_fee_exact = true;
                                p.fee_asset = if t.fee_asset.is_empty() {
                                    quote.clone()
                                } else {
                                    t.fee_asset.clone()
                                };
                            }
                            changed = true;
                        }
                        p.entry_corrected_qty += take.min(t.qty);
                        p.observed_fee = t.fee;
                        p.observed_fee_asset = if t.fee_asset.is_empty() {
                            quote.clone()
                        } else {
                            t.fee_asset.clone()
                        };
                    }
                } else if !asset_ok && t.fee.is_finite() {
                    // non-quote commission: keep exact quote fee estimate, record provenance only
                    p.observed_fee = t.fee;
                    p.observed_fee_asset = t.fee_asset.clone();
                    changed = true;
                }
                p.fill_attribution_gap = false;
            }
        }
        if fee_delta.is_finite() {
            a.raw.fees += fee_delta;
            a.raw.balance -= fee_delta;
        }
        a.exec_mark(&key);
        a.exec_mark(&format!("t:{}", t.id));
        if mark_extra {
            return false;
        }
        if changed {
            a.dirty = true;
        }
        changed
    }

    /// Applies one authoritative execution to a persisted closed trade record. Only adjusts the
    /// estimated portions (fees/PnL) with the exact exchange commission/PnL, using fill-id dedupe
    /// and per-side quantity attribution so replays cannot double-apply. Non-quote commissions
    /// never alter quote fees (provenance fields record them instead). Returns true when modified.
    pub(crate) fn apply_history_to_trade(
        &self,
        tr: &mut xt::Trade,
        t: &bn::UserTrade,
        _acct: &str,
        pretarget_close: bool,
    ) -> bool {
        if t.id <= 0 || !t.qty.is_finite() || t.qty <= 0.0 {
            return false;
        }
        if tr.fill_ids.contains(&t.id) {
            return false;
        }
        let quote = xt::quote_asset(&tr.symbol);
        let asset_ok =
            t.fee_asset.is_empty() || quote.is_empty() || t.fee_asset.eq_ignore_ascii_case(&quote);
        let order_id = t.order_id.to_string();
        let side_is_close = (tr.side == "LONG" && t.side.eq_ignore_ascii_case("SELL"))
            || (tr.side == "SHORT" && t.side.eq_ignore_ascii_case("BUY"));
        let side_is_entry = (tr.side == "LONG" && t.side.eq_ignore_ascii_case("BUY"))
            || (tr.side == "SHORT" && t.side.eq_ignore_ascii_case("SELL"));
        let id_close = !tr.close_order_id.is_empty() && tr.close_order_id == order_id;
        let id_entry = (!tr.entry_order_cid.is_empty() && tr.entry_order_cid == order_id)
            || (tr.entry_order_id > 0 && tr.entry_order_id == t.order_id);
        let _ = pretarget_close;
        let is_close = id_close || (!id_entry && side_is_close);
        let is_entry = id_entry || (!is_close && side_is_entry);
        let remaining = if is_close {
            (tr.qty - tr.exit_corrected_qty.max(0.0)).max(0.0)
        } else if is_entry {
            (tr.qty - tr.entry_corrected_qty.max(0.0)).max(0.0)
        } else {
            (tr.qty - tr.corrected_qty.max(0.0)).max(0.0)
        };
        if remaining <= 1e-12 {
            tr.fill_ids.push(t.id);
            return false;
        }
        let take = t.qty.min(remaining);
        let frac = if t.qty > 0.0 {
            (take / t.qty).max(0.0)
        } else {
            0.0
        };
        let share_of_trade = (take / remaining).min(1.0);
        let mut changed = false;
        if t.fee.is_finite() && t.fee >= 0.0 {
            let actual_part = t.fee * frac;
            if asset_ok {
                let pool = if is_entry {
                    tr.estimated_entry_fee
                } else if is_close {
                    tr.estimated_exit_fee
                } else {
                    tr.estimated_fee
                };
                let est_part = if pool > 0.0 {
                    (pool * share_of_trade).min(pool)
                } else if tr.estimated_fee > 0.0 {
                    (tr.estimated_fee * share_of_trade).min(tr.estimated_fee)
                } else {
                    0.0
                };
                let delta = actual_part - est_part;
                if est_part > 0.0 {
                    if delta.is_finite() && delta.abs() > 1e-15 {
                        tr.fees += delta;
                    }
                    tr.estimated_fee = (tr.estimated_fee - est_part).max(0.0);
                    if is_entry {
                        tr.estimated_entry_fee = (tr.estimated_entry_fee - est_part).max(0.0);
                    } else if is_close {
                        tr.estimated_exit_fee = (tr.estimated_exit_fee - est_part).max(0.0);
                    }
                    changed = true;
                }
                if actual_part > 0.0 {
                    tr.exchange_fee = actual_part.max(tr.exchange_fee);
                    tr.exchange_fee_asset = if t.fee_asset.is_empty() {
                        quote.clone()
                    } else {
                        t.fee_asset.clone()
                    };
                    changed = true;
                }
            } else if t.fee > 0.0 {
                tr.exchange_fee = t.fee.max(tr.exchange_fee);
                tr.exchange_fee_asset = t.fee_asset.clone();
                changed = true;
            }
        }
        if t.pnl.is_finite() && is_close && take > 1e-12 {
            let est_part = (tr.estimated_pnl * share_of_trade)
                .min(tr.estimated_pnl)
                .max(0.0);
            let delta = t.pnl - est_part;
            if delta.is_finite() && delta.abs() > 1e-15 {
                tr.pnl += delta;
            }
            if est_part > 0.0 {
                tr.estimated_pnl = (tr.estimated_pnl - est_part).max(0.0);
                changed = true;
            }
        }
        tr.fill_ids.push(t.id);
        if take > 0.0 {
            if is_close {
                tr.exit_corrected_qty += take;
            } else if is_entry {
                tr.entry_corrected_qty += take;
            } else {
                tr.corrected_qty += take;
            }
            changed = true;
        }
        if changed {
            tr.net = tr.pnl - tr.fees + tr.funding;
            if tr.estimated_fee <= 1e-12 {
                tr.fee_exact = true;
            }
            if tr.estimated_pnl <= 1e-12 {
                tr.pnl_exact = true;
            }
            tr.accounting = xt::accounting_label(
                tr.fee_exact,
                tr.pnl_exact,
                tr.mode == xt::SIM || tr.mode == xt::BACKTEST,
            );
        }
        changed
    }
}

fn is_our_protection_prot(list: &[ProtectOrder]) -> bool {
    list.iter().any(|o| is_our_protection(&o.cid))
}

impl Engine {
    /// Marks every exchange-mode account of a mode with a reconciliation state (OK|PENDING|DEGRADED).
    pub fn mark_recon(&self, mode: &str, state: &str, err: &str) {
        let mut st = self.st.lock().unwrap();
        for a in st.accts.values_mut() {
            if a.raw.mode == mode {
                a.raw.mark_recon(state, err);
                a.dirty = true;
            }
        }
    }
}

fn fmt_cum(v: f64) -> String {
    format!("{:.12}", v)
}

pub fn format_cum(v: f64) -> String {
    fmt_cum(v)
}

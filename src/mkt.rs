//! Shared market-data hub (Go: internal/mkt). Symbols, Builder, Hub.
use crate::bn;
use crate::logx::Logger;
use crate::store::Store;
use crate::xt;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

// ---------------- symbols ----------------

pub struct Symbols {
    m: RwLock<HashMap<String, bn::SymbolInfo>>,
    pub updated: AtomicI64,
}

impl Symbols {
    pub fn new() -> Arc<Symbols> {
        Arc::new(Symbols {
            m: RwLock::new(HashMap::new()),
            updated: AtomicI64::new(0),
        })
    }
    pub async fn refresh(&self, c: &bn::Client) -> Result<(), String> {
        let list = c.exchange_info().await.map_err(|e| e.to_string())?;
        let mut m = HashMap::with_capacity(list.len());
        for x in list {
            m.insert(x.symbol.clone(), x);
        }
        *self.m.write().unwrap() = m;
        self.updated.store(xt::now_ms(), Ordering::SeqCst);
        Ok(())
    }
    pub fn get(&self, sym: &str) -> Option<bn::SymbolInfo> {
        self.m.read().unwrap().get(sym).cloned()
    }
    pub fn count(&self) -> usize {
        self.m.read().unwrap().len()
    }
    pub fn trading(&self) -> Vec<String> {
        let m = self.m.read().unwrap();
        let mut out: Vec<String> = m
            .iter()
            .filter(|(_, v)| v.status == "TRADING" && v.contract == "PERPETUAL")
            .map(|(k, _)| k.clone())
            .collect();
        out.sort();
        out
    }
}

impl crate::eng::SymTable for Symbols {
    fn get(&self, sym: &str) -> Option<bn::SymbolInfo> {
        Symbols::get(self, sym)
    }
}

// ---------------- bar builder ----------------

pub type BarFn = Arc<dyn Fn(xt::Event) + Send + Sync>;

pub struct BuilderInner {
    pub cur: xt::Event,
    pub forming: bool,
    ring: Vec<xt::Event>,
    head: usize,
    max: usize,
    cnt: i64,
    seed_at: i64,
}
pub struct Builder {
    pub sym: String,
    pub iv: xt::Interval,
    pub on_bar: Mutex<Option<BarFn>>,
    partial: AtomicBool,
    pub refs: i64,
    pub partial_refs: i64,
    mu: Mutex<BuilderInner>,
}

impl Builder {
    pub fn new(sym: &str, iv: xt::Interval, max: usize) -> Arc<Builder> {
        let max = if max == 0 { 1000 } else { max };
        Arc::new(Builder {
            sym: sym.to_string(),
            iv,
            on_bar: Mutex::new(None),
            partial: AtomicBool::new(false),
            refs: 0,
            partial_refs: 0,
            mu: Mutex::new(BuilderInner {
                cur: xt::Event::default(),
                forming: false,
                ring: Vec::new(),
                head: 0,
                max,
                cnt: 0,
                seed_at: 0,
            }),
        })
    }
    fn merge_locked(&self, g: &mut BuilderInner, ts: i64, o: f64, h: f64, l: f64, c: f64, v: f64) {
        if !g.forming {
            g.cur = xt::Event {
                typ: "candle".into(),
                symbol: self.sym.clone(),
                interval: self.iv.raw.clone(),
                ts,
                o,
                h,
                l,
                c,
                v,
                ..Default::default()
            };
            g.forming = true;
            return;
        }
        if h > g.cur.h {
            g.cur.h = h;
        }
        if l < g.cur.l {
            g.cur.l = l;
        }
        g.cur.c = c;
        g.cur.v += v;
    }
    fn latest_locked(g: &BuilderInner) -> Option<xt::Event> {
        let n = g.ring.len();
        if n > 0 {
            Some(g.ring[(g.head + n - 1) % n].clone())
        } else {
            None
        }
    }
    fn start_time_locked(&self, g: &mut BuilderInner, st: i64) -> bool {
        if g.forming {
            if st < g.cur.ts {
                return false;
            }
            if st > g.cur.ts {
                self.close_with_emit(g, true);
            }
        } else if let Some(last) = Self::latest_locked(g) {
            if st <= last.ts {
                return false;
            }
        }
        true
    }
    fn close_with_emit(&self, g: &mut BuilderInner, allow_emit: bool) {
        if !g.forming {
            return;
        }
        let mut e = g.cur.clone();
        e.closed = true;
        if g.ring.len() < g.max {
            g.ring.push(e.clone());
        } else {
            g.ring[g.head] = e.clone();
            g.head += 1;
            if g.head == g.ring.len() {
                g.head = 0;
            }
        }
        g.forming = false;
        g.cnt = 0;
        if allow_emit {
            if let Some(cb) = self.on_bar.lock().unwrap().clone() {
                // Avoid nested lock: on_bar lock is separate from `mu`.
                cb(e);
            }
        }
    }

    pub fn add_trade(&self, ts: i64, px: f64, qty: f64) {
        let mut g = self.mu.lock().unwrap();
        if self.iv.kind == "time" {
            let st = self.iv.start(ts);
            if !self.start_time_locked(&mut g, st) {
                return;
            }
            self.merge_locked(&mut g, st, px, px, px, px, qty);
        } else {
            self.merge_locked(&mut g, ts, px, px, px, px, qty);
            g.cnt += 1;
            let should_close = match self.iv.kind.as_str() {
                "tick" => (g.cnt as f64) >= self.iv.n,
                "vol" => g.cur.v >= self.iv.n,
                "range" => g.cur.h - g.cur.l >= self.iv.n,
                _ => false,
            };
            if should_close {
                self.close_with_emit(&mut g, true);
                return;
            }
        }
        if let Some(cb) = self.on_bar.lock().unwrap().clone() {
            let ev = g.cur.clone();
            drop(g); // release data lock before callback (dispatch_bar locks hub, not builder)
            cb(ev);
        }
    }

    pub fn add_bar(&self, ts: i64, o: f64, h: f64, l: f64, c: f64, v: f64) {
        let mut g = self.mu.lock().unwrap();
        let st = self.iv.start(ts);
        if self.start_time_locked(&mut g, st) {
            self.merge_locked(&mut g, st, o, h, l, c, v);
        }
    }

    pub fn flush(&self, now: i64) {
        if self.iv.kind != "time" {
            return;
        }
        let mut g = self.mu.lock().unwrap();
        if g.forming && now >= self.iv.end(g.cur.ts) {
            self.close_with_emit(&mut g, true);
        }
    }

    pub fn seed(&self, bars: &[xt::Event]) {
        self.seed_before(bars, 0, 0);
    }

    /// before=0 means no boundary; requested=0 means no freshness check.
    pub fn seed_before(&self, bars_in: &[xt::Event], mut before: i64, requested: i64) {
        if bars_in.is_empty() {
            return;
        }
        let mut owned;
        let bars: &[xt::Event] = if !bars_in.windows(2).all(|w| w[0].ts <= w[1].ts) {
            owned = bars_in.to_vec();
            owned.sort_by_key(|b| b.ts);
            &owned
        } else {
            bars_in
        };
        let mut g = self.mu.lock().unwrap();
        if requested != 0 {
            if requested <= g.seed_at {
                return;
            }
            g.seed_at = requested;
        }
        if g.forming && (before == 0 || g.cur.ts < before) {
            before = g.cur.ts;
        }
        let n = g.ring.len();
        let total = g.max.min(n + bars.len());
        let mut out: Vec<xt::Event> = vec![xt::Event::default(); total];
        let mut k = total as i64;
        let mut i = n as i64 - 1;
        let mut j = bars.len() as i64 - 1;
        while k > 0 && (i >= 0 || j >= 0) {
            if j >= 0 {
                let bj = &bars[j as usize];
                if !bj.closed || (before != 0 && bj.ts >= before) {
                    j -= 1;
                    continue;
                }
            }
            let local = if i >= 0 {
                Some(g.ring[((g.head as i64 + i) as usize) % n].clone())
            } else {
                None
            };
            k -= 1;
            if j < 0 || (i >= 0 && local.as_ref().unwrap().ts > bars[j as usize].ts) {
                out[k as usize] = local.unwrap();
                i -= 1;
            } else {
                let bj = bars[j as usize].clone();
                out[k as usize] = bj.clone();
                if i >= 0 && local.as_ref().unwrap().ts == bj.ts {
                    i -= 1;
                }
                let ts = bj.ts;
                while j >= 0 && bars[j as usize].ts == ts {
                    j -= 1;
                }
            }
        }
        g.ring = out.split_off(k as usize);
        g.head = 0;
    }

    pub fn history(&self, limit: usize) -> Vec<xt::Event> {
        let g = self.mu.lock().unwrap();
        let n = g.ring.len();
        let limit = if limit == 0 || limit > n { n } else { limit };
        if limit == 0 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(limit);
        let start = (g.head + n - limit) % n;
        for i in 0..limit {
            out.push(g.ring[(start + i) % n].clone());
        }
        out
    }

    pub fn set_partial(&self, on: bool) {
        self.partial.store(on, Ordering::SeqCst);
    }
}

// ---------------- hub ----------------

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct State {
    pub symbol: String,
    pub last: f64,
    pub bid: f64,
    pub ask: f64,
    pub bid_qty: f64,
    pub ask_qty: f64,
    pub mark: f64,
    pub index: f64,
    pub funding: f64,
    pub next_funding: i64,
    pub open_interest: f64,
    pub last_ts: i64,
    pub last_recv: i64,
    pub book_recv: i64,
    pub mark_recv: i64,
    pub oi_recv: i64,
    pub trades: i64,
    pub src: String,
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct WSStatus {
    pub name: String,
    pub url: String,
    pub connected: bool,
    pub streams: usize,
    pub last_msg_age_ms: i64,
    pub reconnects: i64,
    pub msgs: i64,
    pub last_err: String,
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Status {
    pub ws: Vec<WSStatus>,
    pub symbols_known: usize,
    pub events: i64,
    pub by_type: BTreeMap<String, i64>,
    pub last_event_age_ms: i64,
    pub event_lag_ms: i64,
    pub rest_rtt_ms: i64,
    pub clock_offset_ms: i64,
    pub rest_fallback_active: bool,
    pub listeners: i64,
}

#[derive(Clone)]
pub struct Listener {
    pub id: String,
    pub subs: Vec<xt::Sub>,
    pub f: Arc<dyn Fn(xt::Event) + Send + Sync>,
}

struct HubInner {
    st: HashMap<String, State>,
    lst: HashMap<String, Listener>,
    bld: HashMap<String, Arc<Builder>>,
    bsym: HashMap<String, Vec<Arc<Builder>>>,
    refs: HashMap<String, i64>,
    oi: HashMap<String, i64>,
    taps: Vec<Arc<dyn Fn(xt::Event) + Send + Sync>>,
}

pub type EvCb = Arc<dyn Fn(xt::Event) + Send + Sync>;

#[derive(Clone, Debug, Default)]
struct DepthBook {
    bids: BTreeMap<u64, f64>,
    asks: BTreeMap<u64, f64>,
    last_id: i64,
    ready: bool,
    /// Timestamp when the book last became ready from a REST snapshot (for gap-backoff reset).
    ready_since: i64,
    pending: Vec<(i64, i64, i64, Vec<[f64; 2]>, Vec<[f64; 2]>)>,
}

pub struct Hub {
    pub log: Logger,
    pub rest: Arc<bn::Client>,
    pub db: Option<Arc<Store>>,
    pub syms: Arc<Symbols>,
    pub ws_m: Arc<bn::WsHandle>,
    pub ws_p: Arc<bn::WsHandle>,
    pub hist_max: usize,
    inner: Mutex<HubInner>,
    depth: Mutex<HashMap<String, DepthBook>>,
    depth_want: Mutex<std::collections::HashSet<String>>,
    /// Per-symbol next retry timestamp and consecutive failure count for REST depth snapshots.
    depth_retry: Mutex<HashMap<String, (i64, u32)>>,
    counts: Mutex<HashMap<String, i64>>,
    recent: Mutex<Vec<String>>,
    pub reseed: tokio::sync::Notify,
    pub total: AtomicI64,
    pub last_ev: AtomicI64,
    pub lag: AtomicI64,
    pub offset: AtomicI64,
    pub fallback: AtomicBool,
}

impl Hub {
    pub fn new(
        log: Logger,
        rest: Arc<bn::Client>,
        db: Option<Arc<Store>>,
        syms: Arc<Symbols>,
        ws_market: &str,
        ws_public: &str,
        hist_max: usize,
    ) -> Arc<Hub> {
        let hist_max = if hist_max == 0 { 1000 } else { hist_max };
        // The hub is built first with placeholder WS handles (onMsg needs the hub).
        // We create a shared cell: callbacks look up the hub via a Weak.
        let hub = Arc::new_cyclic(|weak: &std::sync::Weak<Hub>| {
            let wm = weak.clone();
            let on_msg: Arc<dyn Fn(Vec<u8>) + Send + Sync> = Arc::new(move |raw: Vec<u8>| {
                if let Some(h) = wm.upgrade() {
                    h.on_msg(&raw);
                }
            });
            let mut ws_m = bn::new_ws("market", ws_market, log.clone(), on_msg.clone());
            let mut ws_p = bn::new_ws("public", ws_public, log.clone(), on_msg);
            // reseed on reconnect is wired later via set on_state (needs hub weak)
            let wm2 = weak.clone();
            ws_m.on_state = Some(Arc::new(move |up: bool| {
                if up {
                    if let Some(h) = wm2.upgrade() {
                        h.reseed.notify_one();
                    }
                }
                crate::tg::notify(
                    "market",
                    if up {
                        "[MARKET] WebSocket market connected"
                    } else {
                        "[MARKET] WebSocket market disconnected; REST fallback covers gaps"
                    },
                );
            }));
            let wp = weak.clone();
            ws_p.on_state = Some(Arc::new(move |up: bool| {
                if wp.upgrade().is_some() {
                    crate::tg::notify(
                        "market",
                        if up {
                            "[MARKET] WebSocket public connected"
                        } else {
                            "[MARKET] WebSocket public disconnected"
                        },
                    );
                }
            }));
            Hub {
                log: log.clone(),
                rest: rest.clone(),
                db: db.clone(),
                syms: syms.clone(),
                ws_m: Arc::new(ws_m),
                ws_p: Arc::new(ws_p),
                hist_max,
                inner: Mutex::new(HubInner {
                    st: HashMap::new(),
                    lst: HashMap::new(),
                    bld: HashMap::new(),
                    bsym: HashMap::new(),
                    refs: HashMap::new(),
                    oi: HashMap::new(),
                    taps: Vec::new(),
                }),
                depth: Mutex::new(HashMap::new()),
                depth_want: Mutex::new(std::collections::HashSet::new()),
                depth_retry: Mutex::new(HashMap::new()),
                counts: Mutex::new(HashMap::new()),
                recent: Mutex::new(Vec::new()),
                reseed: tokio::sync::Notify::new(),
                total: AtomicI64::new(0),
                last_ev: AtomicI64::new(0),
                lag: AtomicI64::new(0),
                offset: AtomicI64::new(0),
                fallback: AtomicBool::new(false),
            }
        });
        hub
    }

    pub fn now(&self) -> i64 {
        xt::now_ms() + self.offset.load(Ordering::SeqCst)
    }

    pub fn add_tap(&self, f: EvCb) {
        self.inner.lock().unwrap().taps.push(f);
    }

    pub fn start(self: &Arc<Hub>) {
        let h = self.clone();
        tokio::spawn(async move { h.ws_m.run().await });
        let h = self.clone();
        tokio::spawn(async move { h.ws_p.run().await });
        let h = self.clone();
        tokio::spawn(async move {
            // time sync every minute
            loop {
                h.time_sync().await;
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            }
        });
        let h = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                h.flush_bars();
            }
        });
        let h = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                h.fallback_poll().await;
            }
        });
        let h = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(15)).await;
                h.poll_oi().await;
            }
        });
        let h = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                h.sync_depths().await;
            }
        });
        let h = self.clone();
        tokio::spawn(async move { h.reseed_loop().await });
        let h = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(30 * 60)).await;
                if let Err(e) = h.syms.refresh(&h.rest).await {
                    h.log.log(2, "symbol refresh failed", &[("err", e)]);
                }
            }
        });
    }

    async fn time_sync(&self) {
        match self.rest.sync_time().await {
            Ok(_) => {
                self.offset.store(self.rest.offset(), Ordering::SeqCst);
            }
            Err(e) => self
                .log
                .log(2, "time sync failed", &[("err", e.to_string())]),
        }
    }

    // ---------------- WS parsing ----------------

    fn on_msg(&self, raw: &[u8]) {
        if raw.is_empty() {
            return;
        }
        let recv = xt::now_ms();
        if raw[0] == b'[' {
            if let Ok(arr) = serde_json::from_slice::<Vec<serde_json::Value>>(raw) {
                for m in &arr {
                    self.handle(m, recv);
                }
            }
            return;
        }
        if let Ok(m) = serde_json::from_slice::<serde_json::Value>(raw) {
            let e = m.get("e").and_then(|x| x.as_str()).unwrap_or("");
            if e.is_empty() {
                return;
            }
            self.handle(&m, recv);
        }
    }

    fn depth_trigger(&self, sym: &str) {
        if !sym.is_empty() {
            self.depth_want.lock().unwrap().insert(sym.to_string());
        }
    }

    fn apply_depth_update(
        &self,
        sym: &str,
        big_u: i64,
        u: i64,
        pu: i64,
        bids: Vec<[f64; 2]>,
        asks: Vec<[f64; 2]>,
    ) {
        if sym.is_empty() || u <= 0 {
            return;
        }
        let mut reset_backoff = false;
        let mut gap_backoff = false;
        let need_sync = {
            let mut g = self.depth.lock().unwrap();
            let db = g.entry(sym.to_string()).or_default();
            if !db.ready {
                if db.pending.len() < 8000 {
                    db.pending.push((big_u, u, pu, bids, asks));
                }
                true
            } else if u <= db.last_id {
                false
            } else {
                let gap = if big_u > 0 {
                    big_u > db.last_id + 1
                } else {
                    pu != 0 && pu != db.last_id
                };
                if gap {
                    let now = xt::now_ms();
                    if db.ready_since > 0 && now.saturating_sub(db.ready_since) >= 5000 {
                        reset_backoff = true;
                    }
                    db.ready = false;
                    db.ready_since = 0;
                    db.pending.clear();
                    if db.pending.len() < 8000 {
                        db.pending.push((big_u, u, pu, bids, asks));
                    }
                    gap_backoff = true;
                    true
                } else {
                    apply_depth_levels(&mut db.bids, &bids);
                    apply_depth_levels(&mut db.asks, &asks);
                    db.last_id = u;
                    false
                }
            }
        };
        if reset_backoff {
            self.depth_retry_clear(sym);
        }
        if gap_backoff {
            // A stream gap requires a fresh REST snapshot; schedule it with backoff so a
            // persistent gap cannot hammer /fapi/v1/depth and burn Binance IP weight.
            self.depth_backoff(sym, 1000);
        }
        if need_sync {
            self.depth_trigger(sym);
        }
    }

    fn depth_backoff(&self, sym: &str, min_ms: i64) {
        let now = xt::now_ms();
        let mut m = self.depth_retry.lock().unwrap();
        let e = m.entry(sym.to_string()).or_insert((0, 0));
        e.1 = e.1.saturating_add(1);
        // 1s, 2s, 4s, 8s, 16s, 30s cap; never retry before the exchange backoff ends.
        let shift = (e.1 - 1).min(5);
        let wait = (1000i64 << shift).min(30_000).max(min_ms);
        e.0 = now.saturating_add(wait);
    }

    fn depth_retry_clear(&self, sym: &str) {
        self.depth_retry.lock().unwrap().remove(sym);
    }

    async fn sync_depths(self: &Arc<Hub>) {
        let syms: Vec<String> = {
            let mut w = self.depth_want.lock().unwrap();
            w.drain().collect()
        };
        for sym in syms {
            let wait_until = self
                .depth_retry
                .lock()
                .unwrap()
                .get(&sym)
                .map(|x| x.0)
                .unwrap_or(0);
            if wait_until > xt::now_ms() {
                self.depth_want.lock().unwrap().insert(sym);
                continue;
            }
            match self.rest.depth(&sym, 1000).await {
                Ok(snap) => {
                    let mut ready_event: Option<xt::Event> = None;
                    let mut retrigger = false;
                    {
                        let mut g = self.depth.lock().unwrap();
                        let db = g.entry(sym.clone()).or_default();
                        db.bids = snap
                            .bids
                            .into_iter()
                            .filter(|(p, q)| *p > 0.0 && *q > 0.0)
                            .map(|(p, q)| (p.to_bits(), q))
                            .collect();
                        db.asks = snap
                            .asks
                            .into_iter()
                            .filter(|(p, q)| *p > 0.0 && *q > 0.0)
                            .map(|(p, q)| (p.to_bits(), q))
                            .collect();
                        db.last_id = snap.last_update_id;
                        let pending = std::mem::take(&mut db.pending);
                        let mut ok = true;
                        for (big_u, u, pu, bids, asks) in pending {
                            if u <= db.last_id {
                                continue;
                            }
                            let gap = if big_u > 0 {
                                big_u > db.last_id + 1
                            } else {
                                pu != 0 && pu != db.last_id
                            };
                            if gap {
                                ok = false;
                                break;
                            }
                            apply_depth_levels(&mut db.bids, &bids);
                            apply_depth_levels(&mut db.asks, &asks);
                            db.last_id = u;
                        }
                        db.ready = ok;
                        db.ready_since = if ok { xt::now_ms() } else { 0 };
                        if !ok {
                            db.pending.clear();
                            retrigger = true;
                        } else {
                            let bids: Vec<[f64; 2]> = db
                                .bids
                                .iter()
                                .rev()
                                .take(100)
                                .map(|(p, q)| [f64::from_bits(*p), *q])
                                .collect();
                            let asks: Vec<[f64; 2]> = db
                                .asks
                                .iter()
                                .take(100)
                                .map(|(p, q)| [f64::from_bits(*p), *q])
                                .collect();
                            let now = xt::now_ms();
                            let mut data = serde_json::Map::new();
                            data.insert("snapshot".into(), serde_json::Value::Bool(true));
                            data.insert("last_update_id".into(), serde_json::json!(db.last_id));
                            ready_event = Some(xt::Event {
                                typ: "orderbook".into(),
                                symbol: sym.clone(),
                                ts: now,
                                recv: now,
                                bids,
                                asks,
                                data: Some(data),
                                ..Default::default()
                            });
                        }
                    }
                    // Every snapshot attempt consumes weight (limit=1000 costs 20). Enforce a
                    // minimum 1s spacing and grow exponentially while resyncs keep failing or
                    // the stream keeps gapping shortly after a snapshot. The counter is reset
                    // in apply_depth_update only after the book stayed healthy for >=5s.
                    self.depth_backoff(&sym, 1000);
                    if retrigger {
                        // A gap means the snapshot and buffered diff stream did not overlap;
                        // retry with backoff instead of hammering REST every 200ms.
                        self.depth_trigger(&sym);
                    } else if let Some(ev) = ready_event {
                        self.emit(ev);
                    }
                }
                Err(e) => {
                    self.log.log(
                        2,
                        "orderbook snapshot failed",
                        &[("sym", sym.clone()), ("err", e.to_string())],
                    );
                    self.depth_backoff(&sym, self.rest.rate_limit_remaining_ms().max(1000));
                    self.depth_want.lock().unwrap().insert(sym);
                }
            }
        }
    }

    pub fn depth_view(&self, sym: &str, limit: usize) -> serde_json::Value {
        let lim = limit.clamp(1, 1000);
        let g = self.depth.lock().unwrap();
        let Some(db) = g.get(sym) else {
            return serde_json::json!({"symbol": sym, "ready": false, "bids": [], "asks": []});
        };
        let bids: Vec<[f64; 2]> = db.bids.iter().rev().take(lim).map(|(p, q)| [f64::from_bits(*p), *q]).collect();
        let asks: Vec<[f64; 2]> = db.asks.iter().take(lim).map(|(p, q)| [f64::from_bits(*p), *q]).collect();
        serde_json::json!({
            "symbol": sym, "ready": db.ready, "last_update_id": db.last_id,
            "bids": bids, "asks": asks
        })
    }

    fn handle(&self, m: &serde_json::Value, recv: i64) {
        let gs = |k: &str| m.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
        let gi = |k: &str| m.get(k).and_then(|x| x.as_i64()).unwrap_or(0);
        let e = gs("e");
        let ev: xt::Event;
        match e.as_str() {
            "aggTrade" => {
                let side = if m.get("m").and_then(|x| x.as_bool()).unwrap_or(false) {
                    "SELL"
                } else {
                    "BUY"
                };
                ev = xt::Event {
                    typ: "trade".into(),
                    symbol: gs("s"),
                    ts: gi("T"),
                    price: xt::f(&gs("p")),
                    qty: xt::f(&gs("q")),
                    side: side.into(),
                    recv,
                    ..Default::default()
                };
            }
            "markPriceUpdate" => {
                ev = xt::Event {
                    typ: "mark_price".into(),
                    symbol: gs("s"),
                    ts: gi("E"),
                    mark: xt::f(&gs("p")),
                    index: xt::f(&gs("i")),
                    funding: xt::f(&gs("r")),
                    next_funding: gi("T"),
                    recv,
                    ..Default::default()
                };
            }
            "bookTicker" => {
                let bid = xt::f(&gs("b"));
                let ask = xt::f(&gs("a"));
                let mut ts = gi("T");
                if ts == 0 {
                    ts = gi("E");
                }
                ev = xt::Event {
                    typ: "tick".into(),
                    symbol: gs("s"),
                    ts,
                    bid,
                    ask,
                    bid_qty: xt::f(&gs("B")),
                    ask_qty: xt::f(&gs("A")),
                    price: (bid + ask) / 2.0,
                    recv,
                    ..Default::default()
                };
            }
            "depthUpdate" => {
                let sym_d = gs("s");
                let bids = levels(m.get("b"));
                let asks = levels(m.get("a"));
                let u = gi("u");
                let pu = gi("pu");
                let big_u = m.get("U").and_then(|x| x.as_i64()).unwrap_or(0);
                self.apply_depth_update(&sym_d, big_u, u, pu, bids.clone(), asks.clone());
                ev = xt::Event {
                    typ: "orderbook".into(),
                    symbol: sym_d,
                    ts: gi("E"),
                    bids,
                    asks,
                    recv,
                    ..Default::default()
                };
            }
            "forceOrder" => {
                let Some(o) = m.get("o") else { return };
                let gso = |k: &str| o.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
                let mut data = serde_json::Map::new();
                data.insert(
                    "order_price".into(),
                    serde_json::Value::from(xt::f(&gso("p"))),
                );
                data.insert("status".into(), serde_json::Value::String(gso("X")));
                ev = xt::Event {
                    typ: "liquidation".into(),
                    symbol: gso("s"),
                    ts: o.get("T").and_then(|x| x.as_i64()).unwrap_or(0),
                    side: gso("S"),
                    qty: xt::f(&gso("q")),
                    price: xt::f(&gso("ap")),
                    data: Some(data),
                    recv,
                    ..Default::default()
                };
            }
            _ => return,
        }
        let evt = gi("E");
        if evt > 0 {
            self.lag.store(
                recv + self.offset.load(Ordering::SeqCst) - evt,
                Ordering::SeqCst,
            );
        }
        self.emit(ev);
    }

    fn emit(&self, ev: xt::Event) {
        self.emit_since(ev, 0);
    }

    fn emit_since(&self, ev: xt::Event, since: i64) {
        let rest = since != 0;
        let mut fund: Option<xt::Event> = None;
        let mut fns: Vec<EvCb> = Vec::new();
        let mut blds: Vec<Arc<Builder>> = Vec::new();
        let mut taps: Vec<EvCb> = Vec::new();
        {
            let mut g = self.inner.lock().unwrap();
            let s = g.st.entry(ev.symbol.clone()).or_insert_with(|| State {
                symbol: ev.symbol.clone(),
                ..Default::default()
            });
            match ev.typ.as_str() {
                "trade" => {
                    if rest && s.last_recv >= since {
                        return;
                    }
                    s.last = ev.price;
                    s.last_ts = ev.ts;
                    s.last_recv = ev.recv;
                    if rest {
                        s.src = "rest".into();
                    } else {
                        s.trades += 1;
                        s.src = "ws".into();
                    }
                }
                "tick" => {
                    s.bid = ev.bid;
                    s.ask = ev.ask;
                    s.bid_qty = ev.bid_qty;
                    s.ask_qty = ev.ask_qty;
                    s.book_recv = ev.recv;
                }
                "mark_price" => {
                    if rest
                        && (s.mark_recv >= since
                            || (ev.next_funding > 0 && ev.next_funding < s.next_funding))
                    {
                        return;
                    }
                    let prev_next = s.next_funding;
                    let prev_rate = s.funding;
                    s.mark = ev.mark;
                    s.index = ev.index;
                    s.funding = ev.funding;
                    s.next_funding = ev.next_funding;
                    s.mark_recv = ev.recv;
                    if prev_next > 0 && ev.next_funding > prev_next {
                        fund = Some(xt::Event {
                            typ: "funding".into(),
                            symbol: ev.symbol.clone(),
                            ts: prev_next,
                            funding: prev_rate,
                            mark: ev.mark,
                            recv: ev.recv,
                            ..Default::default()
                        });
                    }
                }
                "open_interest" => {
                    s.open_interest = ev.qty;
                    s.oi_recv = ev.recv;
                }
                _ => {}
            }
            taps = g.taps.clone();
            for l in g.lst.values() {
                let mut matched = false;
                for sub in &l.subs {
                    if sub.stream == ev.typ && (sub.symbol == ev.symbol || sub.symbol == "ALL") {
                        matched = true;
                        break;
                    }
                }
                if matched {
                    fns.push(l.f.clone());
                }
            }
            if ev.typ == "trade" && !rest {
                blds = g.bsym.get(&ev.symbol).cloned().unwrap_or_default();
            }
            let total = self.total.fetch_add(1, Ordering::SeqCst) + 1;
            self.last_ev.store(ev.recv, Ordering::SeqCst);
            {
                let mut c = self.counts.lock().unwrap();
                *c.entry(ev.typ.clone()).or_insert(0) += 1;
            }
            if total % 50 == 0 || ev.typ == "liquidation" {
                let ts = ev.recv;
                let dt = chrono::DateTime::from_timestamp_millis(ts)
                    .unwrap_or_else(|| chrono::Utc::now().into());
                let line = format!(
                    "{} {:<6} {:<10} px={:.6}",
                    dt.format("%H:%M:%S%.3f"),
                    ev.typ,
                    ev.symbol,
                    first_nz(&[ev.price, ev.mark, ev.bid])
                );
                let mut r = self.recent.lock().unwrap();
                r.push(line);
                if r.len() > 40 {
                    let excess = r.len() - 40;
                    r.drain(0..excess);
                }
            }
            drop(g);
        }
        // Taps and listeners run after releasing the hub state lock: engine callbacks may query the
        // hub (e.g. quote() during a simulated limit fill) and a non-reentrant mutex held here would
        // deadlock the whole market feed and web dashboard.
        for t in &taps {
            t(ev.clone());
            if let Some(f) = &fund {
                t(f.clone());
            }
        }
        for f in fns {
            f(ev.clone());
        }
        for b in blds {
            b.add_trade(ev.ts, ev.price, ev.qty);
        }
    }

    fn dispatch_bar(&self, b: &Arc<Builder>, mut ev: xt::Event) {
        let fns: Vec<EvCb>;
        {
            let g = self.inner.lock().unwrap();
            let key = format!("{}|{}", b.sym, b.iv.raw);
            match g.bld.get(&key) {
                Some(x) if Arc::ptr_eq(x, b) => {}
                _ => return,
            }
            fns = g
                .lst
                .values()
                .filter(|l| {
                    l.subs.iter().any(|sub| {
                        sub.stream == "candle"
                            && sub.symbol == ev.symbol
                            && sub.interval == ev.interval
                            && (ev.closed || sub.partial)
                    })
                })
                .map(|l| l.f.clone())
                .collect();
        }
        ev.recv = xt::now_ms();
        for f in fns {
            f(ev.clone());
        }
    }

    // ---------------- registration ----------------

    fn stream_for(s: &xt::Sub) -> Result<(String, String), String> {
        let sym = s.symbol.to_lowercase();
        let all = s.symbol == "ALL";
        match s.stream.as_str() {
            "trade" | "candle" => {
                if all {
                    return Err(format!("symbol ALL is not supported for {}; list symbols explicitly", s.stream));
                }
                Ok(("market".into(), format!("{}@aggTrade", sym)))
            }
            "mark_price" => {
                if all {
                    Ok(("market".into(), "!markPrice@arr@1s".into()))
                } else {
                    Ok(("market".into(), format!("{}@markPrice@1s", sym)))
                }
            }
            "tick" => {
                if all {
                    Ok(("public".into(), "!bookTicker".into()))
                } else {
                    Ok(("public".into(), format!("{}@bookTicker", sym)))
                }
            }
            "orderbook" => {
                if all {
                    return Err("symbol ALL is not supported for orderbook".into());
                }
                // Full depth diff stream (snapshot is fetched via REST and merged in Hub);
                // partial 5/10/20 streams lack the event/symbol envelope and only give a tiny top.
                Ok(("public".into(), format!("{}@depth@100ms", sym)))
            }
            "liquidation" => {
                if all {
                    Ok(("market".into(), "!forceOrder@arr".into()))
                } else {
                    Ok(("market".into(), format!("{}@forceOrder", sym)))
                }
            }
            "open_interest" => Ok((String::new(), String::new())),
            _ => Err(format!(
                "unknown stream {:?} (tick trade candle mark_price orderbook liquidation open_interest)",
                s.stream
            )),
        }
    }

    fn ws_for(&self, route: &str) -> Arc<bn::WsHandle> {
        if route == "public" {
            self.ws_p.clone()
        } else {
            self.ws_m.clone()
        }
    }

    pub async fn register(
        self: &Arc<Hub>,
        id: &str,
        subs_in: &[xt::Sub],
        f: EvCb,
    ) -> Result<(), String> {
        let mut subs: Vec<xt::Sub> = subs_in.to_vec();
        for (i, s) in subs.iter_mut().enumerate() {
            s.symbol = s.symbol.trim().to_uppercase();
            if s.symbol.is_empty() {
                return Err(format!("subscription {} has no symbol", i + 1));
            }
            Self::stream_for(s)?;
            if s.stream == "candle" {
                xt::parse_interval(&s.interval)?;
            }
        }
        let mut new_b: Vec<Arc<Builder>> = Vec::new();
        let old: Option<Listener>;
        {
            let mut g = self.inner.lock().unwrap();
            old = g.lst.get(id).cloned();
            for s in &subs {
                let (route, name) = Self::stream_for(s).unwrap_or_default();
                if !name.is_empty() {
                    let k = format!("{}|{}", route, name);
                    let c = g.refs.entry(k.clone()).or_insert(0);
                    *c += 1;
                    if *c == 1 {
                        self.ws_for(&route).subscribe(&[name]);
                    }
                }
                match s.stream.as_str() {
                    "open_interest" => *g.oi.entry(s.symbol.clone()).or_insert(0) += 1,
                    "candle" => {
                        let key = format!("{}|{}", s.symbol, s.interval);
                        let b = match g.bld.get(&key) {
                            Some(b) => b.clone(),
                            None => {
                                let iv = xt::parse_interval(&s.interval)?;
                                let b = Builder::new(&s.symbol, iv, self.hist_max);
                                let hub = Arc::downgrade(self);
                                let bw = b.clone();
                                *b.on_bar.lock().unwrap() = Some(Arc::new(move |ev: xt::Event| {
                                    if let Some(h) = hub.upgrade() {
                                        h.dispatch_bar(&bw, ev);
                                    }
                                }));
                                g.bld.insert(key.clone(), b.clone());
                                g.bsym.entry(s.symbol.clone()).or_default().push(b.clone());
                                new_b.push(b.clone());
                                b
                            }
                        };
                        // refs are i64 on the builder; mutate through the Arc is fine because the
                        // builder is not cloned structurally (only Arc pointers).
                        unsafe {
                            let bp = Arc::as_ptr(&b) as *mut Builder;
                            (*bp).refs += 1;
                            if s.partial {
                                (*bp).partial_refs += 1;
                                (*bp).set_partial(true);
                            }
                        }
                    }
                    _ => {}
                }
            }
            if let Some(o) = old {
                self.release_subs_locked(&mut g, &o.subs);
            }
            g.lst.insert(
                id.to_string(),
                Listener {
                    id: id.to_string(),
                    subs: subs.clone(),
                    f,
                },
            );
        }
        for b in new_b {
            if let Err(e) = self.seed(&b, 0).await {
                self.log.log(
                    2,
                    "bar seed failed",
                    &[("sym", b.sym.clone()), ("iv", b.iv.raw.clone()), ("err", e)],
                );
            }
        }
        Ok(())
    }

    fn release_subs_locked(&self, g: &mut HubInner, subs: &[xt::Sub]) {
        for s in subs {
            let (route, name) = Self::stream_for(s).unwrap_or_default();
            if !name.is_empty() {
                let k = format!("{}|{}", route, name);
                let c = g.refs.entry(k.clone()).or_insert(0);
                *c -= 1;
                if *c <= 0 {
                    g.refs.remove(&k);
                    self.ws_for(&route).unsubscribe(&[name]);
                }
            }
            match s.stream.as_str() {
                "open_interest" => {
                    let c = g.oi.entry(s.symbol.clone()).or_insert(0);
                    *c -= 1;
                    if *c <= 0 {
                        g.oi.remove(&s.symbol);
                    }
                }
                "candle" => {
                    let key = format!("{}|{}", s.symbol, s.interval);
                    let Some(b) = g.bld.get(&key).cloned() else {
                        continue;
                    };
                    unsafe {
                        let bp = Arc::as_ptr(&b) as *mut Builder;
                        if s.partial {
                            (*bp).partial_refs -= 1;
                            (*bp).set_partial((*bp).partial_refs > 0);
                        }
                        (*bp).refs -= 1;
                        if (*bp).refs <= 0 {
                            g.bld.remove(&key);
                            if let Some(list) = g.bsym.get_mut(&s.symbol) {
                                list.retain(|x| !Arc::ptr_eq(x, &b));
                                if list.is_empty() {
                                    g.bsym.remove(&s.symbol);
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    pub fn unregister(&self, id: &str) {
        let mut g = self.inner.lock().unwrap();
        if let Some(l) = g.lst.remove(id) {
            self.release_subs_locked(&mut g, &l.subs);
        }
    }

    pub async fn watch(self: &Arc<Hub>, id: &str, symbols: &[String]) -> Result<(), String> {
        let mut subs = Vec::new();
        for s in symbols {
            for st in ["trade", "mark_price", "tick", "orderbook"] {
                subs.push(xt::Sub {
                    symbol: s.clone(),
                    stream: st.to_string(),
                    ..Default::default()
                });
            }
        }
        self.register(id, &subs, Arc::new(|_| {})).await
    }

    fn flush_bars(&self) {
        let bs: Vec<Arc<Builder>> = {
            let g = self.inner.lock().unwrap();
            g.bld
                .values()
                .filter(|b| b.iv.kind == "time")
                .cloned()
                .collect()
        };
        let now = self.now();
        for b in bs {
            b.flush(now);
        }
    }

    fn watched_symbols(&self) -> Vec<String> {
        let g = self.inner.lock().unwrap();
        let mut set: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for l in g.lst.values() {
            for s in &l.subs {
                if s.symbol != "ALL" && (s.stream == "mark_price" || s.stream == "trade") {
                    set.insert(s.symbol.clone());
                }
            }
        }
        set.into_iter().collect()
    }

    fn set_fallback(&self, on: bool) {
        let prev = self.fallback.swap(on, Ordering::SeqCst);
        if prev != on {
            if on {
                crate::tg::notify(
                    "market",
                    "[MARKET] live WebSocket feed stale/disconnected; REST fallback active",
                );
            } else {
                crate::tg::notify(
                    "market",
                    "[MARKET] live WebSocket feed restored; REST fallback ended",
                );
            }
        }
    }

    async fn fallback_poll(&self) {
        if self.ws_m.connected() && xt::now_ms() - self.ws_m.last_msg.load(Ordering::SeqCst) < 5000
        {
            self.set_fallback(false);
            return;
        }
        let syms = self.watched_symbols();
        self.set_fallback(!syms.is_empty());
        if syms.is_empty() {
            return;
        }
        let emit_mark = |sym: &str, p: bn::Premium, since: i64| {
            if p.mark > 0.0 {
                let mut data = serde_json::Map::new();
                data.insert("src".into(), serde_json::Value::String("rest".into()));
                self.emit_since(
                    xt::Event {
                        typ: "mark_price".into(),
                        symbol: sym.into(),
                        ts: p.time,
                        recv: xt::now_ms(),
                        mark: p.mark,
                        index: p.index,
                        funding: p.rate,
                        next_funding: p.next_funding,
                        data: Some(data),
                        ..Default::default()
                    },
                    since,
                );
            }
        };
        let emit_last = |sym: &str, p: bn::Ticker, since: i64| {
            if p.price > 0.0 {
                let mut ts = p.time;
                if ts == 0 {
                    ts = since;
                }
                let mut data = serde_json::Map::new();
                data.insert("src".into(), serde_json::Value::String("rest".into()));
                self.emit_since(
                    xt::Event {
                        typ: "trade".into(),
                        symbol: sym.into(),
                        ts,
                        recv: xt::now_ms(),
                        price: p.price,
                        data: Some(data),
                        ..Default::default()
                    },
                    since,
                );
            }
        };
        if syms.len() >= 10 {
            let since = xt::now_ms();
            if let Ok(rows) = self.rest.premium_indexes().await {
                for sym in &syms {
                    if let Some(p) = rows.get(sym) {
                        emit_mark(sym, p.clone(), since);
                    }
                }
            }
        } else {
            for sym in &syms {
                let since = xt::now_ms();
                if let Ok(p) = self.rest.premium_index(sym).await {
                    emit_mark(sym, p, since);
                }
            }
        }
        if self.ws_m.connected() && xt::now_ms() - self.ws_m.last_msg.load(Ordering::SeqCst) < 5000
        {
            self.set_fallback(false);
            return;
        }
        let since = xt::now_ms();
        if syms.len() >= 2 {
            if let Ok(rows) = self.rest.ticker_prices().await {
                for sym in &syms {
                    if let Some(p) = rows.get(sym) {
                        emit_last(sym, p.clone(), since);
                    }
                }
            }
        } else if let Ok(p) = self.rest.ticker(&syms[0]).await {
            emit_last(&syms[0], p, since);
        }
    }

    async fn poll_oi(&self) {
        let syms: Vec<String> = {
            let g = self.inner.lock().unwrap();
            g.oi.keys().cloned().collect()
        };
        for sym in syms {
            if let Ok(v) = self.rest.open_interest(&sym).await {
                let now = xt::now_ms();
                self.emit(xt::Event {
                    typ: "open_interest".into(),
                    symbol: sym,
                    ts: now,
                    recv: now,
                    qty: v,
                    ..Default::default()
                });
            }
        }
    }

    // ---------------- queries ----------------

    pub fn state(&self, sym: &str) -> Option<State> {
        self.inner.lock().unwrap().st.get(sym).cloned()
    }
    pub fn states(&self) -> Vec<State> {
        let g = self.inner.lock().unwrap();
        let mut out: Vec<State> = g.st.values().cloned().collect();
        out.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        out
    }
    pub fn price(&self, sym: &str) -> (f64, f64, i64, bool) {
        let g = self.inner.lock().unwrap();
        let Some(s) = g.st.get(sym) else {
            return (0.0, 0.0, 0, false);
        };
        let mut last = s.last;
        let mut mark = s.mark;
        if last == 0.0 {
            last = mark;
        }
        if mark == 0.0 {
            mark = last;
        }
        let recv = s.last_recv.max(s.mark_recv).max(s.book_recv);
        (last, mark, recv, last > 0.0)
    }
    pub fn quote(&self, sym: &str) -> Option<xt::Quote> {
        let g = self.inner.lock().unwrap();
        let s = g.st.get(sym)?;
        let q = xt::Quote {
            last: s.last,
            mark: s.mark,
            bid: s.bid,
            ask: s.ask,
            last_recv: s.last_recv,
            mark_recv: s.mark_recv,
            book_recv: s.book_recv,
        };
        if q.last > 0.0 || q.mark > 0.0 {
            Some(q)
        } else {
            None
        }
    }
    pub fn status(&self) -> Status {
        let now = xt::now_ms();
        // Never nest the counts and inner locks: emit_since() locks inner then counts, so taking
        // them in the opposite order here can deadlock the market feed and every status/snapshot.
        let by_type = {
            let c = self.counts.lock().unwrap();
            c.iter().map(|(k, v)| (k.clone(), *v)).collect()
        };
        let listeners = self.inner.lock().unwrap().lst.len() as i64;
        let mut st = Status {
            ws: Vec::new(),
            symbols_known: self.syms.count(),
            events: self.total.load(Ordering::SeqCst),
            by_type,
            last_event_age_ms: {
                let le = self.last_ev.load(Ordering::SeqCst);
                if le > 0 {
                    now - le
                } else {
                    -1
                }
            },
            event_lag_ms: self.lag.load(Ordering::SeqCst),
            rest_rtt_ms: self.rest.last_rtt.load(Ordering::SeqCst),
            clock_offset_ms: self.offset.load(Ordering::SeqCst),
            rest_fallback_active: self.fallback.load(Ordering::SeqCst),
            listeners,
        };
        for w in [&self.ws_m, &self.ws_p] {
            let lm = w.last_msg.load(Ordering::SeqCst);
            st.ws.push(WSStatus {
                name: w.name.clone(),
                url: w.url.clone(),
                connected: w.connected(),
                streams: w.stream_count(),
                last_msg_age_ms: if lm > 0 { now - lm } else { -1 },
                reconnects: w.reconnects.load(Ordering::SeqCst),
                msgs: w.msgs.load(Ordering::SeqCst),
                last_err: w.last_error(),
            });
        }
        st
    }
    pub fn recent(&self) -> Vec<String> {
        self.recent.lock().unwrap().clone()
    }
    pub fn fresh(&self, sym: &str, max_age_ms: i64) -> bool {
        let (_, _, recv, ok) = self.price(sym);
        ok && xt::now_ms() - recv <= max_age_ms
    }

    // ---------------- REST history ----------------

    async fn fetch_history(
        &self,
        sym: &str,
        iv: &xt::Interval,
        limit: usize,
        fresh_after_ms: i64,
        save: bool,
    ) -> (Vec<xt::Event>, i64, i64, Option<String>) {
        // Simple per-call implementation (no cross-request cache): fetch full page from REST.
        let before_ms = iv.start(xt::now_ms() + self.rest.offset());
        let page_size = history_page_size(limit);
        let raw = self.rest.klines(sym, &iv.raw, 0, 0, page_size as i64).await;
        let (raw, err) = match raw {
            Ok(r) => (r, None),
            Err(e) => (Vec::new(), Some(e.to_string())),
        };
        let mut bars = Vec::new();
        for k in raw {
            if k.closed && k.ts < before_ms {
                bars.push(k);
            }
        }
        if save {
            if let Some(db) = &self.db {
                if !bars.is_empty() {
                    if let Err(e) = db.put_klines(sym, &iv.raw, &bars) {
                        self.log.log(
                            2,
                            "history cache disk write failed",
                            &[("sym", sym.into()), ("iv", iv.raw.clone()), ("err", e)],
                        );
                    }
                }
            }
        }
        let _ = fresh_after_ms;
        (bars, before_ms, xt::now_ms(), err)
    }

    pub async fn history(
        &self,
        sym_in: &str,
        iv_raw: &str,
        limit: usize,
    ) -> Result<Vec<xt::Event>, String> {
        let sym = sym_in.to_uppercase();
        let iv = xt::parse_interval(iv_raw)?;
        let limit = if limit == 0 { 200 } else { limit };
        let b = {
            let g = self.inner.lock().unwrap();
            g.bld.get(&format!("{}|{}", sym, iv_raw)).cloned()
        };
        if let Some(b) = b {
            return Ok(b.history(limit));
        }
        if !iv.native() {
            return Err(format!(
                "custom interval {} has no history unless a strategy subscribes to it",
                iv_raw
            ));
        }
        let (bars, _, _, err) = self
            .fetch_history(&sym, &iv, limit.min(1499) + 1, 0, true)
            .await;
        if let Some(e) = err {
            return Err(e);
        }
        let start = bars.len().saturating_sub(limit);
        Ok(bars[start..].to_vec())
    }

    async fn seed(&self, b: &Arc<Builder>, fresh_after: i64) -> Result<(), String> {
        if !b.iv.native() {
            return Ok(());
        }
        let active = {
            let g = self.inner.lock().unwrap();
            g.bld
                .get(&format!("{}|{}", b.sym, b.iv.raw))
                .map(|x| Arc::ptr_eq(x, b))
                .unwrap_or(false)
        };
        if !active {
            return Ok(());
        }
        let n = b_refs_max(b).min(1000);
        let (bars, before, started, err) = self
            .fetch_history(&b.sym, &b.iv, (n + 1).min(1000), fresh_after, false)
            .await;
        if let Some(e) = err {
            return Err(e);
        }
        let start = bars.len().saturating_sub(n);
        b.seed_before(&bars[start..], before, started);
        Ok(())
    }

    async fn reseed_loop(self: &Arc<Hub>) {
        loop {
            self.reseed.notified().await;
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            let fresh_after = xt::now_ms();
            let bs: Vec<Arc<Builder>> = {
                let g = self.inner.lock().unwrap();
                g.bld.values().filter(|b| b.iv.native()).cloned().collect()
            };
            for b in bs {
                if let Err(e) = self.seed(&b, fresh_after).await {
                    self.log.log(
                        2,
                        "bar reseed failed",
                        &[("sym", b.sym.clone()), ("iv", b.iv.raw.clone()), ("err", e)],
                    );
                }
            }
        }
    }
}

fn b_refs_max(b: &Arc<Builder>) -> usize {
    let _ = b;
    1000
}

pub fn history_page_size(n: usize) -> usize {
    if n < 100 {
        99
    } else if n <= 500 {
        500
    } else if n <= 1000 {
        1000
    } else {
        1500
    }
}

fn first_nz(v: &[f64]) -> f64 {
    for x in v {
        if *x != 0.0 {
            return *x;
        }
    }
    0.0
}

fn unq_value(v: Option<&serde_json::Value>) -> f64 {
    match v {
        Some(serde_json::Value::String(s)) => xt::f(s),
        Some(serde_json::Value::Number(n)) => n.as_f64().unwrap_or(0.0),
        _ => 0.0,
    }
}

fn apply_depth_levels(book: &mut BTreeMap<u64, f64>, upd: &[[f64; 2]]) {
    for l in upd {
        if l[0] <= 0.0 || !l[0].is_finite() || !l[1].is_finite() {
            continue;
        }
        let k = l[0].to_bits();
        if l[1] <= 0.0 {
            book.remove(&k);
        } else {
            book.insert(k, l[1]);
        }
    }
}

fn levels(v: Option<&serde_json::Value>) -> Vec<[f64; 2]> {
    let Some(serde_json::Value::Array(arr)) = v else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(arr.len());
    for l in arr {
        if let Some(a) = l.as_array() {
            if a.len() >= 2 {
                out.push([unq_value(Some(&a[0])), unq_value(Some(&a[1]))]);
            }
        }
    }
    out
}

#[cfg(test)]
mod hub_tests {
    use super::*;

    #[test]
    fn emit_tap_can_reenter_hub_without_deadlock() {
        let log = crate::logx::Logger::stderr("error");
        let rest = Arc::new(bn::Client::new(bn::mainnet(), "", ""));
        let syms = Symbols::new();
        let hub = Hub::new(
            log,
            rest,
            None,
            syms,
            "wss://example.invalid/ws",
            "wss://example.invalid/ws",
            100,
        );
        let w = Arc::downgrade(&hub);
        hub.add_tap(Arc::new(move |ev: xt::Event| {
            if let Some(h) = w.upgrade() {
                let _ = h.quote(&ev.symbol);
                let _ = h.price(&ev.symbol);
                let _ = h.status();
            }
        }));
        let now = xt::now_ms();
        hub.emit(xt::Event {
            typ: "trade".into(),
            symbol: "BTCUSDT".into(),
            price: 100.0,
            qty: 1.0,
            ts: now,
            recv: now,
            ..Default::default()
        });
        let (last, _, _, ok) = hub.price("BTCUSDT");
        assert!(ok);
        assert_eq!(last, 100.0);
    }

    #[test]
    fn emit_listener_can_reenter_hub_without_deadlock() {
        let log = crate::logx::Logger::stderr("error");
        let rest = Arc::new(bn::Client::new(bn::mainnet(), "", ""));
        let syms = Symbols::new();
        let hub = Hub::new(
            log,
            rest,
            None,
            syms,
            "wss://example.invalid/ws",
            "wss://example.invalid/ws",
            100,
        );
        let w = Arc::downgrade(&hub);
        {
            let mut g = hub.inner.lock().unwrap();
            g.lst.insert(
                "reenter".into(),
                Listener {
                    id: "reenter".into(),
                    subs: vec![xt::Sub {
                        symbol: "BTCUSDT".into(),
                        stream: "trade".into(),
                        ..Default::default()
                    }],
                    f: Arc::new(move |ev: xt::Event| {
                        if let Some(h) = w.upgrade() {
                            let _ = h.quote(&ev.symbol);
                        }
                    }),
                },
            );
        }
        let now = xt::now_ms();
        hub.emit(xt::Event {
            typ: "trade".into(),
            symbol: "BTCUSDT".into(),
            price: 101.0,
            qty: 2.0,
            ts: now,
            recv: now,
            ..Default::default()
        });
        assert_eq!(hub.price("BTCUSDT").0, 101.0);
    }
}

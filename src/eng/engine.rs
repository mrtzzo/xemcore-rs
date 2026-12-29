//! Risk engine, order manager, simulated execution (Go: internal/eng/engine.go).
use super::*;
use crate::logx::Logger;
use crate::store::Store;
use crate::xt;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

pub trait Feed: Send + Sync {
    fn quote(&self, sym: &str) -> Option<xt::Quote>;
    fn now(&self) -> i64;
}

#[derive(Clone)]
pub struct Options {
    pub feed: Arc<dyn Feed>,
    pub syms: Arc<dyn SymTable>,
    pub db: Option<Arc<Store>>,
    pub log: Logger,
    pub global: RiskCfg,
    pub backtest: bool,
    pub level_fill: bool,
    pub trigger_on: String, // mark | last | both
    pub watch: Option<Arc<dyn Fn(&str, bool) + Send + Sync>>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct AccountRaw {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub strategy: String,
    #[serde(default)]
    pub mode: xt::Mode,
    #[serde(default)]
    pub cfg: RiskCfg,
    #[serde(default)]
    pub strat: RiskCfg,
    #[serde(default)]
    pub balance: f64,
    #[serde(default)]
    pub initial: f64,
    #[serde(default)]
    pub realized: f64,
    #[serde(default)]
    pub fees: f64,
    #[serde(default)]
    pub funding: f64,
    #[serde(default)]
    pub wins: i64,
    #[serde(default)]
    pub losses: i64,
    #[serde(default)]
    pub gross_win: f64,
    #[serde(default)]
    pub gross_loss: f64,
    #[serde(flatten)]
    pub accounting: AccountingCounts,
    #[serde(default)]
    pub peak: f64,
    #[serde(default)]
    pub max_dd: f64,
    #[serde(default)]
    pub day_start: i64,
    #[serde(default)]
    pub day_eq: f64,
    #[serde(default)]
    pub halted: String,
    #[serde(default)]
    pub created: i64,
    #[serde(default)]
    pub seen: BTreeMap<String, i64>,
    #[serde(default)]
    pub rev: i64,
    /// Applied exchange execution identities (dedupe for WS/REST fill accounting).
    #[serde(default)]
    pub applied_execs: BTreeSet<String>,
    /// Reconciliation state of the account: OK | PENDING | DEGRADED.
    #[serde(default)]
    pub recon: String,
    #[serde(default)]
    pub recon_error: String,
}

impl AccountRaw {
    pub fn mark_recon(&mut self, state: &str, err: &str) {
        if self.recon != state || (!err.is_empty() && self.recon_error != err) {
            self.recon = state.to_string();
            self.recon_error = err.to_string();
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Account {
    pub raw: AccountRaw,
    pub pos: BTreeMap<String, xt::Position>,
    pub ord: BTreeMap<String, xt::Order>,
    pub dirty: bool,
    pub last_eq: i64,
    pub pend: Vec<xt::Trade>,
    pub busy: BTreeMap<String, String>,
    pub ver: BTreeMap<String, i64>,
    pub deferred: BTreeSet<String>,
}

impl Account {
    pub fn touch(&mut self, sym: &str) {
        *self.ver.entry(sym.to_string()).or_insert(0) += 1;
    }
    pub fn exec_seen(&self, key: &str) -> bool {
        self.raw.applied_execs.contains(key)
    }
    /// Records an applied execution identity; returns false if it was already applied.
    /// Duplicates are retained for the account lifetime (persisted in the account record), so a
    /// previously processed execution can never be applied again after eviction.
    pub fn exec_mark(&mut self, key: &str) -> bool {
        if self.raw.applied_execs.contains(key) {
            return false;
        }
        self.raw.applied_execs.insert(key.to_string());
        true
    }
    pub fn ex_mode(&self) -> bool {
        self.raw.mode == xt::DEMO || self.raw.mode == xt::REAL
    }
    pub fn is_busy(&self, sym: &str) -> bool {
        self.busy.get(sym).map(|s| !s.is_empty()).unwrap_or(false)
    }
    pub fn id(&self) -> &str {
        &self.raw.id
    }
    pub fn mode(&self) -> &str {
        &self.raw.mode
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Result_ {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    #[serde(skip)]
    pub retry: bool,
}

pub fn rej<S: Into<String>>(s: S) -> Result_ {
    Result_ {
        ok: false,
        reason: s.into(),
        id: String::new(),
        retry: false,
    }
}
pub fn ok() -> Result_ {
    Result_ {
        ok: true,
        reason: String::new(),
        id: String::new(),
        retry: false,
    }
}

#[derive(Clone, Debug)]
pub struct Queued {
    pub acct: String,
    pub sig: xt::Signal,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DBStatus {
    pub healthy: bool,
    pub pending_accounts: i64,
    pub failures: i64,
    pub last_error: String,
    pub last_ok_ms: i64,
}

#[derive(Default)]
pub struct DBTrack {
    pub failed: BTreeSet<String>,
    pub status: DBStatus,
}

pub struct State {
    pub accts: BTreeMap<String, Account>,
    pub ex: HashMap<String, Arc<dyn Exchange>>,
    pub queue: Vec<Queued>,
    pub trades: Vec<xt::Trade>,
    pub ex_bal: HashMap<String, [f64; 2]>,
    pub ex_bal_at: HashMap<String, i64>,
    pub global: RiskCfg,
    pub seq: u64,
    pub confirm_delays: Vec<std::time::Duration>,
    pub unknown_grace: std::time::Duration,
    pub protect_grace: std::time::Duration,
}

pub type EmitFn = Arc<dyn Fn(&str, &xt::Event) + Send + Sync>;

/// Delivery-aware emitter: returns true only when the consumer accepted the event (e.g. it was
/// written to the strategy process). A false result leaves the durable journal entry pending.
pub type DeliverFn = Arc<dyn Fn(&str, &xt::Event) -> bool + Send + Sync>;

/// Bounded in-process critical event queue drained by one pump thread. Producers block (explicit
/// backpressure) when the queue is full; no critical event is ever dropped and memory is bounded.
pub struct PumpQ {
    pub q: std::collections::VecDeque<(String, xt::Event)>,
    pub stop: bool,
    pub blocked: bool,
    /// Event popped by the pump whose delivery is waiting for a sink (consumer disconnected). Held
    /// outside the bounded queue so a re-queue can never exceed capacity, and still delivered first.
    pub held: Option<(String, xt::Event)>,
    /// Journal sequence numbers currently queued/in-flight in this pump (dedupes replay/duplicate
    /// journal appends without rescanning the queue).
    pub seqs: std::collections::BTreeSet<i64>,
    /// Journal seqs whose failed delivery attempt was already persisted (avoid a DB write per retry).
    pub failed_marked: std::collections::BTreeSet<i64>,
}

/// Inserts a journaled event in sequence order relative to other journaled events, preserving FIFO
/// for non-journaled (recv == 0) market/timer events.
fn q_insert_ordered(
    q: &mut std::collections::VecDeque<(String, xt::Event)>,
    item: (String, xt::Event),
) {
    if item.1.recv <= 0 {
        q.push_back(item);
        return;
    }
    let pos = q
        .iter()
        .position(|(_, e)| e.recv > 0 && e.recv > item.1.recv)
        .unwrap_or(q.len());
    q.insert(pos, item);
}

pub const PUMP_CAPACITY: usize = 8192;

fn cv_notify(q: &Arc<(Mutex<PumpQ>, std::sync::Condvar)>) {
    q.1.notify_all();
}

pub struct Engine {
    pub o: Options,
    pub log: Logger,
    pub st: Mutex<State>,
    pub dbs: Mutex<DBTrack>,
    pub active: Mutex<HashMap<String, bool>>,
    pub bt_trades: Mutex<Vec<xt::Trade>>,
    watch_tx: Option<std::sync::mpsc::Sender<String>>,
    pub armed: AtomicBool,
    pub kill: AtomicBool,
    pub dropped: AtomicI64,
    id_seq: AtomicI64,
    emit: RwLock<Option<EmitFn>>,
    deliver: RwLock<Option<DeliverFn>>,
    pub(crate) pump_q: Arc<(Mutex<PumpQ>, std::sync::Condvar)>,
    pump_started: AtomicBool,
    pump_handle: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Journal seqs accepted by the consumer in the current strategy-delivery generation. Cleared
    /// on strategy restart so pending (unprocessed) events can be replayed safely.
    pub(crate) delivered: Mutex<std::collections::BTreeSet<i64>>,
    /// Delivered marks whose DB write failed; retried by flush/retry_pending_acks.
    delivered_retry: Mutex<std::collections::BTreeSet<i64>>,
    /// Processed ACKs whose DB write failed; retried until durable.
    ack_retry: Mutex<std::collections::BTreeSet<i64>>,
    /// Bounded audit trail for user-facing alerts: detected signals, pending orders and cancel
    /// reasons (surfaced to the dashboard and Telegram bot).
    audit: Mutex<std::collections::VecDeque<serde_json::Value>>,
    /// Monotonic count of audit records ever pushed; lets watchers track new entries even after the
    /// bounded trail starts discarding old ones.
    audit_total: AtomicI64,
    kick_tx: tokio::sync::mpsc::UnboundedSender<String>,
    pub kick_rx: Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<String>>>,
}

/// Removes explicit JSON `null` values recursively so legacy rows (written by older versions with
/// null lists/objects) deserialize using each field's serde default instead of failing startup.
pub(crate) fn strip_json_nulls(v: &mut serde_json::Value) {
    match v {
        serde_json::Value::Object(m) => {
            m.retain(|_, x| !x.is_null());
            for x in m.values_mut() {
                strip_json_nulls(x);
            }
        }
        serde_json::Value::Array(a) => {
            for x in a.iter_mut() {
                strip_json_nulls(x);
            }
        }
        _ => {}
    }
}

impl Engine {
    pub fn new(mut o: Options) -> Arc<Engine> {
        if o.trigger_on.is_empty() {
            o.trigger_on = "both".into();
        }
        let log = o.log.clone();
        let global = o.global.clone();
        let (kick_tx, kick_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let dbs = Mutex::new(DBTrack {
            failed: BTreeSet::new(),
            status: DBStatus {
                healthy: true,
                ..Default::default()
            },
        });
        let st = State {
            accts: BTreeMap::new(),
            ex: HashMap::new(),
            queue: Vec::new(),
            trades: Vec::new(),
            ex_bal: HashMap::new(),
            ex_bal_at: HashMap::new(),
            global,
            seq: 0,
            confirm_delays: vec![
                std::time::Duration::from_millis(0),
                std::time::Duration::from_millis(200),
                std::time::Duration::from_millis(500),
                std::time::Duration::from_millis(1000),
                std::time::Duration::from_millis(2000),
            ],
            unknown_grace: std::time::Duration::from_secs(60),
            protect_grace: std::time::Duration::from_secs(10),
        };
        let (watch_tx, watch_rx) = std::sync::mpsc::channel::<String>();
        let eng = Arc::new(Engine {
            o,
            log,
            st: Mutex::new(st),
            dbs,
            active: Mutex::new(HashMap::new()),
            bt_trades: Mutex::new(Vec::new()),
            watch_tx: Some(watch_tx),
            armed: AtomicBool::new(false),
            kill: AtomicBool::new(false),
            dropped: AtomicI64::new(0),
            id_seq: AtomicI64::new(0),
            emit: RwLock::new(None),
            deliver: RwLock::new(None),
            pump_q: Arc::new((
                Mutex::new(PumpQ {
                    q: std::collections::VecDeque::new(),
                    stop: false,
                    blocked: false,
                    held: None,
                    seqs: std::collections::BTreeSet::new(),
                    failed_marked: std::collections::BTreeSet::new(),
                }),
                std::sync::Condvar::new(),
            )),
            pump_started: AtomicBool::new(false),
            pump_handle: Mutex::new(None),
            delivered: Mutex::new(std::collections::BTreeSet::new()),
            delivered_retry: Mutex::new(std::collections::BTreeSet::new()),
            ack_retry: Mutex::new(std::collections::BTreeSet::new()),
            audit: Mutex::new(std::collections::VecDeque::new()),
            audit_total: AtomicI64::new(0),
            kick_tx,
            kick_rx: Mutex::new(Some(kick_rx)),
        });
        // watcher thread: same semantics as Go refreshWatch (called with the engine lock held): it reads
        // positions/orders and calls the watch callback. Here it runs asynchronously and recomputes on
        // demand for the requested symbols (coalesced).
        let w = Arc::downgrade(&eng);
        std::thread::spawn(move || {
            while let Ok(first) = watch_rx.recv() {
                let mut syms = vec![first];
                while let Ok(s) = watch_rx.try_recv() {
                    syms.push(s);
                }
                syms.sort();
                syms.dedup();
                if let Some(eng) = w.upgrade() {
                    let any: Vec<(String, bool)> = {
                        let st = eng.st.lock().unwrap();
                        syms.iter()
                            .map(|sym| {
                                let mut a_any = false;
                                for a in st.accts.values() {
                                    if a.pos.contains_key(sym) {
                                        a_any = true;
                                    }
                                    for o in a.ord.values() {
                                        if &o.symbol == sym {
                                            a_any = true;
                                        }
                                    }
                                }
                                (sym.clone(), a_any)
                            })
                            .collect()
                    };
                    for (sym, a_any) in any {
                        eng.active.lock().unwrap().insert(sym.clone(), a_any);
                        if let Some(cb) = &eng.o.watch {
                            cb(&sym, a_any);
                        }
                    }
                }
            }
        });
        eng
    }

    /// Starts the single ordered event pump (live modes). Idempotent: exactly one pump runs per
    /// engine. Events queued before the pump starts (or while the sink is not yet installed) are kept
    /// in order and delivered as soon as a sink exists; nothing is silently dropped.
    pub fn start_pump(self: &Arc<Engine>) {
        if self.o.backtest {
            return;
        }
        if self.pump_started.swap(true, Ordering::SeqCst) {
            return;
        }
        {
            // re-arm the queue for a fresh pump (a previous stop_pump left stop=true)
            let (m, _) = &*self.pump_q;
            m.lock().unwrap().stop = false;
        }
        let q = self.pump_q.clone();
        let w = Arc::downgrade(self);
        let h = std::thread::Builder::new()
            .name("xemcore-pump".into())
            .spawn(move || loop {
                // When no delivery sink is installed (consumer disconnected), the pending event stays
                // in `held` OUTSIDE the bounded queue (never requeued -> capacity never exceeded, no
                // drop, no growth) and is retried until a sink appears or shutdown stops the pump.
                let item = loop {
                    let (m, cv) = &*q;
                    let mut g = m.lock().unwrap();
                    if let Some(h) = g.held.take() {
                        // Preserve journal sequence order: if a lower-sequence journaled event is
                        // waiting in the queue (e.g. replayed after restart), deliver it first and
                        // put the held higher-sequence event back in sequence position.
                        if h.1.recv > 0 {
                            if let Some(pos) =
                                g.q.iter()
                                    .position(|(_, e)| e.recv > 0 && e.recv < h.1.recv)
                            {
                                let earlier = g.q.remove(pos).unwrap();
                                q_insert_ordered(&mut g.q, h);
                                break Some(earlier);
                            }
                        }
                        break Some(h);
                    }
                    while g.q.is_empty() && !g.stop {
                        g = cv.wait(g).unwrap();
                    }
                    if g.stop && g.q.is_empty() {
                        return;
                    }
                    break g.q.pop_front();
                };
                let Some((acct, ev)) = item else { continue };
                cv_notify(&q);
                if let Some(eng) = w.upgrade() {
                    let deliver = eng.deliver_fn();
                    let emit = eng.emit_fn();
                    if deliver.is_none() && emit.is_none() {
                        // no sink installed yet (strategy not running): keep the event pending,
                        // outside the bounded queue, and retry without dropping or spinning.
                        let (m, _) = &*q;
                        let mut g = m.lock().unwrap();
                        if g.stop {
                            g.q.push_front((acct, ev));
                            return;
                        }
                        g.held = Some((acct, ev));
                        drop(g);
                        cv_notify(&q);
                        std::thread::sleep(std::time::Duration::from_millis(10));
                        continue;
                    }
                    let accepted = if let Some(d) = &deliver {
                        d(&acct, &ev)
                    } else if let Some(f) = &emit {
                        f(&acct, &ev);
                        true
                    } else {
                        false
                    };
                    if accepted {
                        if ev.recv > 0 && !eng.o.backtest {
                            eng.delivered.lock().unwrap().insert(ev.recv);
                            if let Some(db) = &eng.o.db {
                                if deliver.is_some() {
                                    // Delivery-aware path: the event was accepted by the strategy
                                    // process. Mark it delivered; only the consumer's processed-ACK
                                    // (`done` after processing) marks it acknowledged. A storage
                                    // failure is queued for retry and never treated as processed.
                                    if let Err(e) = db.journal_delivered(ev.recv) {
                                        eng.delivered_retry.lock().unwrap().insert(ev.recv);
                                        eng.log.log(
                                            2,
                                            "journal delivered mark failed (will retry)",
                                            &[("seq", ev.recv.to_string()), ("err", e)],
                                        );
                                    }
                                } else {
                                    // Compatibility sink (sync callback): accepted == processed.
                                    if let Err(e) = db.journal_ack(ev.recv) {
                                        let _ = db.journal_mark_ack_pending(ev.recv);
                                        eng.ack_retry.lock().unwrap().insert(ev.recv);
                                        eng.log.log(
                                            2,
                                            "journal ack failed (will retry)",
                                            &[("seq", ev.recv.to_string()), ("err", e)],
                                        );
                                    }
                                }
                            }
                        }
                        {
                            let (m, _) = &*q;
                            let mut g = m.lock().unwrap();
                            g.seqs.remove(&ev.recv);
                            g.failed_marked.remove(&ev.recv);
                        }
                        continue;
                    }
                    // consumer rejected/deferred delivery (e.g. not running or stdin closed):
                    // hold the event at the head and retry until accepted or shutdown. Never ACK.
                    let recv_seq = ev.recv;
                    let mark_failed = {
                        let (m, _) = &*q;
                        let mut g = m.lock().unwrap();
                        if g.stop {
                            g.q.push_front((acct, ev));
                            return;
                        }
                        let mark = recv_seq > 0 && g.failed_marked.insert(recv_seq);
                        g.held = Some((acct, ev));
                        mark && deliver.is_some() && !eng.o.backtest
                    };
                    if mark_failed {
                        if let Some(db) = &eng.o.db {
                            let _ = db.journal_delivery_failed(recv_seq);
                        }
                    }
                    cv_notify(&q);
                    std::thread::sleep(std::time::Duration::from_millis(10));
                    continue;
                }
                return;
            })
            .expect("spawn pump");
        *self.pump_handle.lock().unwrap() = Some(h);
    }

    /// Signals the pump to stop after draining the queue and joins it.
    pub fn stop_pump(&self) {
        let (m, cv) = &*self.pump_q;
        {
            let mut g = m.lock().unwrap();
            g.stop = true;
        }
        cv.notify_all();
        if let Some(h) = self.pump_handle.lock().unwrap().take() {
            let _ = h.join();
        }
        self.pump_started.store(false, Ordering::SeqCst);
    }

    /// Durably journals a critical event (idempotent by stable id) and enqueues it for the pump.
    /// Returns true when accepted. On journal failure the event is NOT delivered as success and the
    /// caller observes `false` (degraded) — critical events are never silently dropped.
    pub fn push_out_journaled(&self, acct: &str, ev: xt::Event, stable_id: &str) -> bool {
        let mut seq: i64 = 0;
        if let Some(db) = &self.o.db {
            if !self.o.backtest {
                let j = serde_json::to_string(&ev).unwrap_or_default();
                match db.journal_append("event", stable_id, acct, &j) {
                    Ok(s) => {
                        seq = s;
                        // Already processed earlier (idempotent duplicate): never re-deliver.
                        if db.journal_is_acked(s).unwrap_or(false) {
                            return true;
                        }
                        // Already delivered to the live strategy in this generation and awaiting
                        // processed-ACK: a duplicate producer call must not double-deliver.
                        if self.delivered.lock().unwrap().contains(&s) {
                            return true;
                        }
                    }
                    Err(e) => {
                        self.dropped.fetch_add(1, Ordering::SeqCst);
                        self.log.log(
                            3,
                            "critical event journal append failed",
                            &[
                                ("acct", acct.to_string()),
                                ("id", stable_id.to_string()),
                                ("err", e),
                            ],
                        );
                        return false;
                    }
                }
            }
        }
        let ok = self.push_out(acct, xt::Event { recv: seq, ..ev });
        if !ok && seq > 0 {
            // shutdown race: the durable entry stays pending and is replayed on the next start
            // (queued seqs are tracked in-memory only after acceptance, so nothing leaks).
            return false;
        }
        ok
    }

    /// Marks a durable critical event as processed/acknowledged (consumer confirmed handling).
    pub fn ack_journal(&self, seq: i64) -> Result<(), String> {
        let Some(db) = &self.o.db else { return Ok(()) };
        if self.o.backtest {
            return Ok(());
        }
        match db.journal_ack(seq) {
            Ok(()) => {
                self.delivered.lock().unwrap().remove(&seq);
                self.ack_retry.lock().unwrap().remove(&seq);
                self.delivered_retry.lock().unwrap().remove(&seq);
                Ok(())
            }
            Err(e) => {
                self.ack_retry.lock().unwrap().insert(seq);
                let _ = db.journal_mark_ack_pending(seq);
                Err(e)
            }
        }
    }

    /// Registers a processed event whose durable ACK write failed; retried by `retry_pending_acks`.
    pub fn queue_ack_retry(&self, seq: i64) {
        if seq > 0 {
            self.ack_retry.lock().unwrap().insert(seq);
        }
    }

    /// Retries durable delivery marks and processed ACKs that previously failed.
    pub fn retry_pending_acks(&self) -> usize {
        let Some(db) = &self.o.db else { return 0 };
        if self.o.backtest {
            return 0;
        }
        let mut done = 0usize;
        let delivered: Vec<i64> = self
            .delivered_retry
            .lock()
            .unwrap()
            .iter()
            .copied()
            .collect();
        for s in delivered {
            if db.journal_delivered(s).is_ok() {
                self.delivered_retry.lock().unwrap().remove(&s);
                done += 1;
            }
        }
        let mut pending: std::collections::BTreeSet<i64> =
            self.ack_retry.lock().unwrap().iter().copied().collect();
        if let Ok(v) = db.journal_ack_pending() {
            pending.extend(v);
        }
        for s in pending {
            if db.journal_ack_retry(s).is_ok() {
                self.ack_retry.lock().unwrap().remove(&s);
                self.delivered.lock().unwrap().remove(&s);
                done += 1;
            }
        }
        done
    }

    /// Starts a new strategy-delivery generation: previously delivered but unprocessed events are
    /// eligible for replay to the restarted consumer.
    pub fn reset_delivery_generation(&self) {
        self.delivered.lock().unwrap().clear();
        self.delivered_retry.lock().unwrap().clear();
    }

    /// Replays unacknowledged journal entries into the pump (crash recovery / strategy restart).
    /// Processed events whose ACK write is pending are not redelivered; they are queued for ACK
    /// retry instead. Returns the number of entries replayed. Fails closed on a corrupt journal.
    pub fn replay_journal(&self) -> Result<usize, String> {
        let Some(db) = &self.o.db else { return Ok(0) };
        db.journal_validate()?;
        if let Ok(acks) = db.journal_ack_pending() {
            for s in acks {
                self.ack_retry.lock().unwrap().insert(s);
            }
        }
        let _ = self.retry_pending_acks();
        let pending = db.journal_pending()?;
        let mut n = 0;
        for (seq, _kind, _id, acct, j) in pending {
            let mut ev = serde_json::from_str::<xt::Event>(&j)
                .map_err(|e| format!("journal entry {} is malformed: {}", seq, e))?;
            ev.recv = seq;
            if self.push_out(&acct, ev) {
                n += 1;
            }
        }
        Ok(n)
    }

    pub fn pump_pending(&self) -> usize {
        let (m, _) = &*self.pump_q;
        let g = m.lock().unwrap();
        g.q.len() + if g.held.is_some() { 1 } else { 0 }
    }

    pub fn set_timings(
        &self,
        confirm: Vec<std::time::Duration>,
        unknown_grace: std::time::Duration,
        protect_grace: std::time::Duration,
    ) {
        let mut s = self.st.lock().unwrap();
        s.confirm_delays = confirm;
        s.unknown_grace = unknown_grace;
        s.protect_grace = protect_grace;
    }
    pub fn set_emit(&self, f: EmitFn) {
        *self.emit.write().unwrap() = Some(f);
        *self.deliver.write().unwrap() = None;
    }
    /// Installs a delivery-aware sink for the pump (returns whether the consumer accepted the
    /// event). Also installs a compatibility emitter wrapper for direct (non-journaled) emitters.
    pub fn set_emit_delivery(&self, f: DeliverFn) {
        let f2 = f.clone();
        *self.emit.write().unwrap() = Some(Arc::new(move |acct: &str, ev: &xt::Event| {
            let _ = f2(acct, ev);
        }));
        *self.deliver.write().unwrap() = Some(f);
    }
    pub fn emit_fn(&self) -> Option<EmitFn> {
        self.emit.read().unwrap().clone()
    }
    pub fn deliver_fn(&self) -> Option<DeliverFn> {
        self.deliver.read().unwrap().clone()
    }
    /// Records a bounded audit event (signals, pending orders, cancel reasons). Also emits an
    /// informational log line. Kept in memory (bounded to 500 entries).
    pub fn record_audit(&self, kind: &str, mut data: serde_json::Map<String, serde_json::Value>) {
        let now = self.now();
        data.entry("kind".to_string())
            .or_insert_with(|| serde_json::Value::String(kind.to_string()));
        data.entry("ts".to_string())
            .or_insert_with(|| serde_json::Value::Number(now.into()));
        let v = serde_json::Value::Object(data);
        let mut g = self.audit.lock().unwrap();
        g.push_back(v);
        while g.len() > 500 {
            g.pop_front();
        }
        self.audit_total.fetch_add(1, Ordering::SeqCst);
    }
    /// Returns the total audit count so far and every buffered event newer than `seen_total`.
    /// Watchers keep the returned total as their cursor so rotation of the bounded trail never
    /// causes newly detected signals/orders/closes to be skipped.
    pub fn audit_since(&self, seen_total: i64) -> (i64, Vec<serde_json::Value>) {
        let g = self.audit.lock().unwrap();
        let total = self.audit_total.load(Ordering::SeqCst);
        let keep = (total - seen_total).clamp(0, g.len() as i64) as usize;
        let skip = g.len().saturating_sub(keep);
        (total, g.iter().skip(skip).cloned().collect())
    }
    pub fn audit_events(&self) -> Vec<serde_json::Value> {
        self.audit.lock().unwrap().iter().cloned().collect()
    }
    pub fn dropped_events(&self) -> i64 {
        self.dropped.load(Ordering::SeqCst)
    }
    pub fn now(&self) -> i64 {
        self.o.feed.now()
    }
    pub fn new_id(&self, prefix: &str) -> String {
        if self.o.backtest {
            let n = self.id_seq.fetch_add(1, Ordering::SeqCst) + 1;
            return format!("{}{:08}", prefix, n);
        }
        xt::new_id(prefix)
    }

    pub fn set_exchange(&self, mode: &str, x: Arc<dyn Exchange>) {
        self.st.lock().unwrap().ex.insert(mode.to_string(), x);
    }
    pub fn clear_exchange(&self, mode: &str) {
        let mut s = self.st.lock().unwrap();
        s.ex.remove(mode);
        s.ex_bal.remove(mode);
        s.ex_bal_at.remove(mode);
    }
    pub fn has_exchange(&self, mode: &str) -> bool {
        self.st.lock().unwrap().ex.contains_key(mode)
    }
    pub fn exchange(&self, mode: &str) -> Option<Arc<dyn Exchange>> {
        self.st.lock().unwrap().ex.get(mode).cloned()
    }
    pub fn set_global(&self, r: RiskCfg) {
        let mut s = self.st.lock().unwrap();
        s.global = r.clone();
        for a in s.accts.values_mut() {
            a.raw.cfg = effective(&r, &a.raw.strat);
            a.dirty = true;
        }
    }
    pub fn global(&self) -> RiskCfg {
        self.st.lock().unwrap().global.clone()
    }
    pub fn arm(&self, on: bool) {
        self.armed.store(on, Ordering::SeqCst);
    }
    pub fn armed(&self) -> bool {
        self.armed.load(Ordering::SeqCst)
    }
    pub fn set_kill(&self, on: bool) {
        self.kill.store(on, Ordering::SeqCst);
    }
    /// Stores the operator's kill switch choice so that it survives a restart.
    pub fn persist_kill(&self, on: bool) -> Result<(), String> {
        if !self.db_required() {
            return Ok(());
        }
        let db = self.o.db.as_ref().unwrap();
        db.kv_set("engine", "kill", if on { "1" } else { "0" })
    }
    pub fn killed(&self) -> bool {
        self.kill.load(Ordering::SeqCst)
    }
    pub fn kick(&self, m: &str) {
        let _ = self.kick_tx.send(m.to_string());
    }

    // ---------------- persistence ----------------

    pub fn db_required(&self) -> bool {
        self.o.db.is_some() && !self.o.backtest
    }

    pub fn persist(&self, a: &mut Account) {
        let _ = self.persist_err(a);
    }

    /// Writes account + positions + orders + new trades in ONE transaction. Call with st lock held.
    pub fn persist_err(&self, a: &mut Account) -> Result<(), String> {
        self.persist_err_trade(a, None)
    }

    /// Atomic persistence with an optional closed-trade accounting correction row. Call with st lock held.
    pub fn persist_err_trade(
        &self,
        a: &mut Account,
        corrected: Option<&xt::Trade>,
    ) -> Result<(), String> {
        if !self.db_required() {
            return Ok(());
        }
        a.raw.rev += 1;
        let db = self.o.db.as_ref().unwrap();
        let acct_val = match serde_json::to_value(&a.raw) {
            Ok(v) => v,
            Err(e) => return Err(e.to_string()),
        };
        // one bad record aborts the whole transaction: save_account replaces all rows, so an
        // omitted record would be deleted. NaN/Infinity would be written as null.
        let finite = |v: &[f64]| v.iter().all(|x| x.is_finite());
        if !finite(&[a.raw.balance, a.raw.realized, a.raw.fees, a.raw.funding]) {
            return self.persist_failed(a, "non-finite account value".into());
        }
        let mut positions: Vec<(String, serde_json::Value)> = Vec::new();
        for p in a.pos.values() {
            if !finite(&[p.qty, p.entry, p.margin, p.fees, p.funding, p.sl, p.tp]) {
                let e = format!("non-finite value in position {}", p.id);
                return self.persist_failed(a, e);
            }
            match serde_json::to_value(p) {
                Ok(v) => positions.push((p.id.clone(), v)),
                Err(e) => return self.persist_failed(a, e.to_string()),
            }
        }
        let mut orders: Vec<(String, serde_json::Value)> = Vec::new();
        for o in a.ord.values() {
            if !finite(&[o.qty, o.price, o.exec_qty, o.avg_px]) {
                let e = format!("non-finite value in order {}", o.id);
                return self.persist_failed(a, e);
            }
            match serde_json::to_value(o) {
                Ok(v) => orders.push((o.id.clone(), v)),
                Err(e) => return self.persist_failed(a, e.to_string()),
            }
        }
        let res = db.save_account_with_trade(
            &a.raw.id, &acct_val, &positions, &orders, &a.pend, corrected,
        );
        match res {
            Ok(()) => {
                a.pend.clear();
                a.dirty = false;
                let mut d = self.dbs.lock().unwrap();
                d.failed.remove(&a.raw.id);
                d.status.last_ok_ms = xt::now_ms();
                Ok(())
            }
            Err(e) => self.persist_failed(a, e),
        }
    }

    /// Records a failed account write: the account stays dirty and the database is degraded.
    fn persist_failed(&self, a: &mut Account, e: String) -> Result<(), String> {
        a.dirty = true;
        {
            let mut d = self.dbs.lock().unwrap();
            d.failed.insert(a.raw.id.clone());
            d.status.failures += 1;
            d.status.last_error = e.clone();
        }
        self.log.log(
            3,
            "persist account failed (will retry)",
            &[("acct", a.raw.id.clone()), ("err", e.clone())],
        );
        Err(e)
    }

    pub fn db_status(&self) -> DBStatus {
        let d = self.dbs.lock().unwrap();
        let mut st = d.status.clone();
        st.pending_accounts = d.failed.len() as i64;
        st.healthy = st.pending_accounts == 0;
        st
    }

    pub fn risk_gate(&self, what: &str) -> Result_ {
        let d = self.dbs.lock().unwrap();
        if d.failed.is_empty() {
            ok()
        } else {
            persist_reject(what, &d.status.last_error)
        }
    }

    /// Restores accounts, positions and pending orders after a restart.
    pub fn load(&self) -> Result<(), String> {
        let db = match &self.o.db {
            Some(d) => d,
            None => return Ok(()),
        };
        if self.db_required() && db.kv_get("engine", "kill").as_deref() == Some("1") {
            self.set_kill(true);
        }
        let mut bad: Vec<String> = Vec::new();
        let mut s = self.st.lock().unwrap();
        for (rid, _sess, j) in db.all("accounts")? {
            let raw_res = serde_json::from_str::<serde_json::Value>(&j)
                .map_err(|e| e.to_string())
                .and_then(|mut v| {
                    strip_json_nulls(&mut v);
                    serde_json::from_value::<AccountRaw>(v).map_err(|e| e.to_string())
                });
            match raw_res {
                Ok(raw) => {
                    let a = Account {
                        raw,
                        ..Default::default()
                    };
                    s.accts.insert(a.raw.id.clone(), a);
                }
                Err(e) => bad.push(format!("account {:?}: {}", rid, e)),
            }
        }
        for (rid, sess, j) in db.all("positions")? {
            let v: serde_json::Value = match serde_json::from_str(&j) {
                Ok(v) => v,
                Err(e) => {
                    bad.push(format!("position {:?}: {}", rid, e));
                    continue;
                }
            };
            let entry_exid = v
                .get("entry_exid")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            let booked_id = v.get("booked_id").and_then(|x| x.as_i64()).unwrap_or(0);
            let fund_since = v.get("fund_since").and_then(|x| x.as_i64()).unwrap_or(0);
            let mut v = v;
            strip_json_nulls(&mut v);
            let mut p: xt::Position = match serde_json::from_value(v) {
                Ok(p) => p,
                Err(e) => {
                    bad.push(format!("position {:?}: {}", rid, e));
                    continue;
                }
            };
            let acct = match s.accts.get_mut(&sess) {
                Some(a) => a,
                None => {
                    bad.push(format!(
                        "position {:?}: owning account {:?} is missing or unreadable",
                        rid, sess
                    ));
                    continue;
                }
            };
            p.last_px = p.mark;
            if p.entry_order_id == 0 {
                p.entry_order_id = entry_exid.parse().unwrap_or(0);
            }
            p.legacy_booked_id = p.legacy_booked_id.max(booked_id);
            p.legacy_funding_from = p.legacy_funding_from.max(fund_since);
            if p.accounting.is_empty() {
                p.accounting = if !acct.ex_mode() {
                    xt::ACCOUNTING_SIMULATED.to_string()
                } else {
                    xt::ACCOUNTING_UNKNOWN.to_string()
                };
            }
            acct.pos.insert(p.symbol.clone(), p);
        }
        for (rid, sess, j) in db.all("orders")? {
            let o_res = serde_json::from_str::<serde_json::Value>(&j)
                .map_err(|e| e.to_string())
                .and_then(|mut v| {
                    strip_json_nulls(&mut v);
                    serde_json::from_value::<xt::Order>(v).map_err(|e| e.to_string())
                });
            let o: xt::Order = match o_res {
                Ok(o) => o,
                Err(e) => {
                    bad.push(format!("order {:?}: {}", rid, e));
                    continue;
                }
            };
            let acct = match s.accts.get_mut(&sess) {
                Some(a) => a,
                None => {
                    bad.push(format!(
                        "order {:?}: owning account {:?} is missing or unreadable",
                        rid, sess
                    ));
                    continue;
                }
            };
            acct.ord.insert(o.id.clone(), o);
        }
        if !bad.is_empty() {
            s.accts.clear();
            let total = bad.len();
            if bad.len() > 5 {
                bad.truncate(5);
                bad.push(format!("... and {} more", total - 5));
            }
            return Err(format!(
                "refusing to start: {} unreadable state row(s) (database left untouched): {}",
                total,
                bad.join("; ")
            ));
        }
        let syms: Vec<String> = s
            .accts
            .values()
            .flat_map(|a| {
                let mut v: Vec<String> = a.pos.keys().cloned().collect();
                v.extend(a.ord.values().map(|o| o.symbol.clone()));
                v
            })
            .collect();
        drop(s);
        for sym in syms {
            self.refresh_watch(&sym);
        }
        Ok(())
    }

    /// Creates the account (balance = capital) or refreshes its risk config, keeping balances.
    pub fn ensure_account(&self, id: &str, strategy: &str, mode: &str, strat: RiskCfg) {
        let mut s = self.st.lock().unwrap();
        let global = s.global.clone();
        let cfg = effective(&global, &strat);
        let now = self.now();
        let a = s.accts.entry(id.to_string()).or_insert_with(|| {
            let raw = AccountRaw {
                id: id.to_string(),
                strategy: strategy.to_string(),
                mode: mode.to_string(),
                initial: cfg.capital,
                balance: cfg.capital,
                peak: cfg.capital,
                created: now,
                ..Default::default()
            };
            Account {
                raw,
                ..Default::default()
            }
        });
        a.raw.cfg = cfg;
        a.raw.strat = strat;
        a.dirty = true;
        let _ = self.persist_err(a);
    }

    pub fn account_view_one(&self, id: &str) -> Option<AccountView> {
        let s = self.st.lock().unwrap();
        let a = s.accts.get(id)?;
        Some(self.view(&s, a))
    }

    pub fn resume(&self, id: &str) -> bool {
        if !self.risk_gate("clearing account halt").ok {
            return false;
        }
        let mut s = self.st.lock().unwrap();
        if !s.accts.contains_key(id) {
            return false;
        }
        let eq = self.equity_of(s.accts.get(id).unwrap());
        let a = s.accts.get_mut(id).unwrap();
        let halt = a.raw.halted.clone();
        let peak = a.raw.peak;
        a.raw.halted = String::new();
        a.raw.peak = eq;
        if self.persist_err(a).is_err() {
            a.raw.halted = halt;
            a.raw.peak = peak;
            return false;
        }
        true
    }

    // ---------------- accounting helpers ----------------

    pub fn equity_of(&self, a: &Account) -> f64 {
        let mut eq = a.raw.balance;
        for p in a.pos.values() {
            eq += p.upnl();
        }
        eq
    }
    pub fn margin_used(&self, a: &Account) -> f64 {
        let mut m = 0.0;
        for p in a.pos.values() {
            m += p.margin;
        }
        for o in a.ord.values() {
            m += o.reserved;
        }
        m
    }
    pub fn available(&self, a: &Account) -> f64 {
        let mut av = a.raw.balance - self.margin_used(a);
        for p in a.pos.values() {
            av += p.upnl().min(0.0);
        }
        av
    }
    pub fn exposure(&self, a: &Account) -> f64 {
        let mut x = 0.0;
        for p in a.pos.values() {
            let mut px = p.mark;
            if px <= 0.0 {
                px = p.entry;
            }
            x += p.qty * px;
        }
        for o in a.ord.values() {
            x += (o.qty - o.exec_qty).max(0.0) * o.price;
        }
        x
    }

    pub fn touch_equity(&self, a: &mut Account) {
        let eq = self.equity_of(a);
        if eq > a.raw.peak {
            a.raw.peak = eq;
        }
        let d = a.raw.peak - eq;
        if d > a.raw.max_dd {
            a.raw.max_dd = d;
        }
    }

    pub fn check_halts(&self, a: &mut Account) -> String {
        let eq = self.equity_of(a);
        let day = self.now() / 86400000;
        if a.raw.day_start != day {
            a.raw.day_start = day;
            a.raw.day_eq = eq;
            if a.raw.halted.starts_with("daily loss") {
                a.raw.halted = String::new();
            }
        }
        let c = a.raw.cfg.clone();
        if c.daily_loss_pct > 0.0
            && a.raw.day_eq > 0.0
            && (a.raw.day_eq - eq) / a.raw.day_eq * 100.0 >= c.daily_loss_pct
        {
            a.raw.halted = format!("daily loss limit {:.1}% reached", c.daily_loss_pct);
        }
        if c.max_drawdown_pct > 0.0
            && a.raw.peak > 0.0
            && (a.raw.peak - eq) / a.raw.peak * 100.0 >= c.max_drawdown_pct
        {
            a.raw.halted = format!(
                "max drawdown {:.1}% reached (resume manually)",
                c.max_drawdown_pct
            );
        }
        a.raw.halted.clone()
    }

    pub fn refresh_watch(&self, sym: &str) {
        // Callers may hold the state lock, so the actual lookup runs on the watcher thread (live app
        // only; backtests have no watch callback).
        if let Some(tx) = &self.watch_tx {
            let _ = tx.send(sym.to_string());
        }
    }
    pub fn is_active(&self, sym: &str) -> bool {
        *self.active.lock().unwrap().get(sym).unwrap_or(&false)
    }
}

pub fn persist_reject(what: &str, err: &str) -> Result_ {
    Result_ {
        ok: false,
        reason: format!(
            "database persistence is degraded ({}); refusing {} until pending writes recover",
            err, what
        ),
        id: String::new(),
        retry: true,
    }
}

pub fn liq_price(a: &Account, p: &xt::Position) -> f64 {
    let dir = p.dir();
    let mmr = a.raw.cfg.mmr;
    if p.margin_mode == "CROSS" {
        return (p.entry - dir * (a.raw.balance / p.qty) * (1.0 - mmr)).max(0.0);
    }
    p.entry * (1.0 - dir / p.lev as f64 + dir * mmr)
}

pub fn qpx(q: &xt::Quote) -> (f64, f64) {
    let mut last = q.last;
    let mut mark = q.mark;
    if last == 0.0 {
        last = mark;
    }
    if mark == 0.0 {
        mark = last;
    }
    (last, mark)
}

pub fn quote_ages(q: &xt::Quote, now: i64) -> (i64, i64, i64) {
    let f = |t: i64| if t <= 0 { -1 } else { now - t };
    (f(q.last_recv), f(q.mark_recv), f(q.book_recv))
}

pub fn age_txt(ms: i64) -> String {
    if ms < 0 {
        "never".into()
    } else {
        format!("{}ms", ms)
    }
}

pub fn pos_risk(p: &xt::Position) -> f64 {
    if p.sl > 0.0 {
        return ((p.entry - p.sl) * p.dir() * p.qty).max(0.0);
    }
    p.qty * p.entry / (p.lev.max(1) as f64)
}

pub fn order_risk(o: &xt::Order) -> f64 {
    let rem = (o.qty - o.exec_qty).max(0.0);
    if o.sl > 0.0 {
        (o.price - o.sl).abs() * rem
    } else {
        rem * o.price / (o.lev.max(1) as f64)
    }
}

pub fn account_risk(a: &Account) -> f64 {
    let mut r = 0.0;
    for p in a.pos.values() {
        r += pos_risk(p);
    }
    for o in a.ord.values() {
        r += order_risk(o);
    }
    r
}

pub fn trade_risk(c: &RiskCfg, r#ref: f64, sl: f64, qty: f64, lev: i64) -> f64 {
    let notional = qty * r#ref;
    let cost = notional * (2.0 * c.taker_fee + c.slippage_bps / 1e4);
    if sl > 0.0 {
        (r#ref - sl).abs() * qty + cost
    } else {
        notional / (lev.max(1) as f64) + cost
    }
}

pub fn widens_protection(p: &xt::Position, s: &xt::Signal, v: f64, is_sl: bool) -> bool {
    if !is_sl {
        return p.tp > 0.0 && (v - p.tp) * p.dir() > 0.0;
    }
    (p.sl > 0.0 && (v - p.sl) * p.dir() < 0.0)
        || (p.trail_pct > 0.0 && s.trail_pct > p.trail_pct)
        || (p.be_pct > 0.0 && !p.be_done && s.be_pct > p.be_pct)
}

pub fn prune_seen(seen: &mut BTreeMap<String, i64>, now: i64) {
    const HARD_CAP: usize = 5000;
    seen.retain(|_, t| now - *t <= 3600000);
    if seen.len() <= HARD_CAP {
        return;
    }
    let mut keys: Vec<String> = seen.keys().cloned().collect();
    keys.sort_by(|a, b| {
        let ta = seen[a];
        let tb = seen[b];
        if ta != tb {
            ta.cmp(&tb)
        } else {
            a.cmp(b)
        }
    });
    let drop_n = keys.len() - HARD_CAP / 2;
    for k in &keys[..drop_n] {
        seen.remove(k);
    }
}

pub fn or_str(a: &str, b: &str) -> String {
    if !a.is_empty() {
        a.to_string()
    } else {
        b.to_string()
    }
}

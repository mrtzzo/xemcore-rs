//! Backtest runner: candle/tick replay through the risk engine (Go: internal/bt).
use crate::bn;
use crate::eng::{self, Engine, Feed as FeedTrait};
use crate::logx::Logger;
use crate::mkt;
use crate::store::{self, Store};
use crate::sup;
use crate::xt;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const MIN_HISTORY_MS: i64 = 1567900800000;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Cfg {
    pub strategy: String,
    pub from: i64,
    pub to: i64,
    pub symbols: Vec<String>,
    pub timeframe: String,
    pub capital: f64,
    pub leverage: i64,
    pub taker_fee: f64,
    pub maker_fee: f64,
    pub slippage_bps: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_gaps: Option<bool>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct JobView {
    pub id: String,
    pub cfg: Cfg,
    pub status: String,
    pub progress_pct: f64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    pub started: i64,
    pub ended: i64,
    pub events: i64,
    pub clock: i64,
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<eng::Report>,
}

pub struct JobInner {
    pub status: String,
    pub progress: f64,
    pub error: String,
    pub started: i64,
    pub ended: i64,
    pub events: i64,
    pub clock: i64,
    pub warnings: Vec<String>,
    pub report: Option<eng::Report>,
    pub logs: Vec<String>,
}

pub struct Job {
    pub id: String,
    pub cfg: Cfg,
    pub status: Mutex<JobInner>,
    pub pause: AtomicBool,
    pub cancel: AtomicBool,
}

impl Job {
    pub fn set<F: FnOnce(&mut JobInner)>(&self, f: F) {
        let mut g = self.status.lock().unwrap();
        f(&mut g);
    }
    pub fn snapshot(&self, _with_report: bool) -> JobView {
        let g = self.status.lock().unwrap();
        JobView {
            id: self.id.clone(),
            cfg: self.cfg.clone(),
            status: g.status.clone(),
            progress_pct: g.progress,
            error: g.error.clone(),
            started: g.started,
            ended: g.ended,
            events: g.events,
            clock: g.clock,
            warnings: g.warnings.clone(),
            report: g.report.clone(),
        }
    }
    pub fn control(&self, op: &str) {
        match op {
            "pause" => {
                self.pause.store(true, Ordering::SeqCst);
                self.set(|g| {
                    if g.status == "running" {
                        g.status = "paused".into();
                    }
                });
            }
            "resume" => {
                self.pause.store(false, Ordering::SeqCst);
                self.set(|g| {
                    if g.status == "paused" {
                        g.status = "running".into();
                    }
                });
            }
            "cancel" => self.cancel.store(true, Ordering::SeqCst),
            _ => {}
        }
    }
}

pub struct Limits {
    pub max_concurrent: usize,
    pub memory_mb: i64,
    pub cpu_percent: f64,
    pub nice: i32,
    pub procs: i64,
}

pub struct Runner {
    pub paths: xt::Paths,
    pub log: Logger,
    pub db: Option<Arc<Store>>,
    pub syms: Arc<mkt::Symbols>,
    pub client: Arc<bn::Client>,
    pub global: Option<Arc<dyn Fn() -> eng::RiskCfg + Send + Sync>>,
    pub all_symbols: Arc<dyn Fn() -> Vec<String> + Send + Sync>,
    pub python: String,
    pub sdk_dir: String,
    pub user: String,
    pub allow_same_uid: bool,
    pub allow_network: bool,
    pub cgroup_root: String,
    pub limits: Limits,
    pub jobs: Mutex<BTreeMap<String, Arc<Job>>>,
    pub max_concurrent: usize,
    sem: Arc<tokio::sync::Semaphore>,
    /// Per-(symbol, from, to) funding history cache so repeated backtests see identical
    /// funding data even if a later exchange request times out or is rate-limited.
    funding_cache: Mutex<std::collections::HashMap<String, Vec<bn::FundingPoint>>>,
}

impl Runner {
    pub fn new(
        paths: xt::Paths,
        log: Logger,
        db: Option<Arc<Store>>,
        syms: Arc<mkt::Symbols>,
        client: Arc<bn::Client>,
        python: String,
        sdk_dir: String,
        max_concurrent: usize,
    ) -> Arc<Runner> {
        let mc = max_concurrent.max(1);
        let r = Runner {
            paths,
            log,
            db,
            syms,
            client,
            global: None,
            all_symbols: Arc::new(|| Vec::new()),
            python,
            sdk_dir,
            user: String::new(),
            allow_same_uid: true,
            allow_network: false,
            cgroup_root: String::new(),
            limits: Limits {
                max_concurrent,
                memory_mb: 0,
                cpu_percent: 0.0,
                nice: 0,
                procs: 1,
            },
            jobs: Mutex::new(BTreeMap::new()),
            max_concurrent: mc,
            sem: Arc::new(tokio::sync::Semaphore::new(mc)),
            funding_cache: Mutex::new(std::collections::HashMap::new()),
        };
        if let Some(db) = &r.db {
            let _ = db.bt_mark_orphans(xt::now_ms());
        }
        Arc::new(r)
    }

    /// Executes an already-recorded job row (called by the isolated backtest worker process).
    pub async fn run_existing(self: &Arc<Self>, id: &str) -> Result<(), String> {
        let db = self
            .db
            .as_ref()
            .ok_or_else(|| "backtest worker requires a database".to_string())?;
        let (row, _) = db
            .bt_get(id, false)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("unknown backtest {}", id))?;
        let cfg: Cfg =
            serde_json::from_value(row.cfg.clone()).map_err(|e| format!("backtest cfg: {}", e))?;
        let warnings: Vec<String> =
            serde_json::from_value(row.warnings.clone()).unwrap_or_default();
        let job = Arc::new(Job {
            id: id.to_string(),
            cfg,
            status: Mutex::new(JobInner {
                status: row.status.clone(),
                progress: row.progress,
                error: row.err.clone(),
                started: row.started,
                ended: 0,
                events: row.events,
                clock: row.clock,
                warnings,
                report: None,
                logs: Vec::new(),
            }),
            pause: AtomicBool::new(row.status == "paused"),
            cancel: AtomicBool::new(false),
        });
        let _ = db.bt_set_pid(id, std::process::id() as i64);
        self.supervise(&job).await;
        Ok(())
    }

    pub fn legacy_pending(&self) -> i64 {
        self.db
            .as_ref()
            .map(|d| d.legacy_backtest_count())
            .unwrap_or(0)
    }

    pub fn start(self: &Arc<Self>, cfg_in: Cfg) -> Result<Arc<Job>, String> {
        let mut c = cfg_in;
        let d = std::path::Path::new(&self.paths.strategies).join(&c.strategy);
        let _spec = sup::load_spec(&d.to_string_lossy())
            .map_err(|e| format!("strategy {:?}: {}", c.strategy, e))?;
        if c.from < 100_000_000_000 || c.to < 100_000_000_000 {
            return Err(format!(
                "from/to must be unix MILLISECONDS (got {} / {}: looks like seconds)",
                c.from, c.to
            ));
        }
        if c.from < MIN_HISTORY_MS {
            return Err(
                "--from is before Binance USD-M futures history begins (2019-09-08)".into(),
            );
        }
        if c.to <= c.from {
            return Err("--to must be after --from".into());
        }
        let now = xt::now_ms();
        if c.from >= now {
            return Err("--from is in the future".into());
        }
        let mut warnings: Vec<String> = Vec::new();
        if c.to > now {
            c.to = now;
            warnings.push("--to is in the future and was clamped to now".into());
        }
        if c.timeframe.is_empty() {
            c.timeframe = "1m".into();
        }
        if c.timeframe != "tick" {
            match xt::parse_interval(&c.timeframe) {
                Ok(iv)
                    if iv.kind == "time"
                        && iv.native()
                        && c.timeframe != "1M"
                        && c.timeframe != "1w" => {}
                _ => {
                    return Err(format!(
                        "timeframe must be 'tick' or a native binance interval up to 3d, got {:?}",
                        c.timeframe
                    ))
                }
            }
        }
        if c.capital <= 0.0 {
            c.capital = 1000.0;
        }
        let id = format!("bt-{}", xt::new_id(""));
        let started = xt::now_ms();
        if c.timeframe == "tick" && c.to - c.from > 7 * 86400000 {
            warnings.push(format!(
                "tick backtest over {:.0} days downloads every aggTrade and may take very long",
                (c.to - c.from) as f64 / 86400000.0
            ));
        }
        if let Some(db) = &self.db {
            let job_row = store::BTJob {
                id: id.clone(),
                strategy: c.strategy.clone(),
                tf: c.timeframe.clone(),
                status: "queued".into(),
                started,
                from: c.from,
                to: c.to,
                cfg: serde_json::to_value(&c).unwrap_or(serde_json::Value::Null),
                warnings: serde_json::json!(warnings),
                ..Default::default()
            };
            if let Err(e) = db.bt_insert(&job_row) {
                return Err(format!("cannot record backtest: {}", e));
            }
        }
        // Keep only a lightweight handle for the caller (job id/config); actual execution happens
        // in a separate worker process so a long backtest cannot grow the core daemon's RSS.
        // Progress, pause/resume/cancel and the final report flow through SQLite, not daemon memory.
        let j = Arc::new(Job {
            id: id.clone(),
            cfg: c,
            status: Mutex::new(JobInner {
                status: "queued".into(),
                progress: 0.0,
                error: String::new(),
                started,
                ended: 0,
                events: 0,
                clock: 0,
                warnings,
                report: None,
                logs: Vec::new(),
            }),
            pause: AtomicBool::new(false),
            cancel: AtomicBool::new(false),
        });
        let r = self.clone();
        let jid = id.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                // global (shared across the whole runner) concurrency limit
                let _permit = r.sem.clone().acquire_owned().await.unwrap();
                let mark_failed = |msg: String| {
                    if let Some(db) = &r.db {
                        if let Ok(Some((row, _))) = db.bt_get(&jid, false) {
                            if row.status == "queued"
                                || row.status == "running"
                                || row.status == "paused"
                            {
                                let _ = db.bt_finish(
                                    &jid,
                                    &store::BTResult {
                                        status: "failed".into(),
                                        err: msg,
                                        ended: xt::now_ms(),
                                        clock: row.clock,
                                        events: row.events,
                                        progress: row.progress,
                                        warnings: row.warnings.clone(),
                                        ..Default::default()
                                    },
                                );
                            }
                        }
                    }
                };
                let exe = match std::env::current_exe() {
                    Ok(p) => p,
                    Err(e) => {
                        mark_failed(format!("cannot locate worker executable: {}", e));
                        return;
                    }
                };
                let status = std::process::Command::new(&exe)
                    .arg("__backtest-worker")
                    .arg(&jid)
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::inherit())
                    .status();
                match status {
                    Ok(s) if s.success() => {}
                    Ok(s) => mark_failed(format!("backtest worker exited with {}", s)),
                    Err(e) => mark_failed(format!("failed to start backtest worker: {}", e)),
                }
            });
        });
        Ok(j)
    }

    async fn supervise(self: &Arc<Self>, j: &Arc<Job>) {
        if j.cancel.load(Ordering::SeqCst) {
            j.set(|g| {
                g.status = "cancelled".into();
                g.ended = xt::now_ms();
            });
            self.persist_final(j);
            return;
        }
        j.set(|g| g.status = "running".into());
        let stop_flusher = if let Some(db) = &self.db {
            let d2 = db.clone();
            let j2 = j.clone();
            let done = Arc::new(AtomicBool::new(false));
            let d3 = done.clone();
            let h = std::thread::spawn(move || {
                while !d3.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_secs(1));
                    if d3.load(Ordering::SeqCst) {
                        break;
                    }
                    // Control requests are persisted by the core daemon in bt_jobs.ctl; the worker
                    // polls and applies them so pause/resume/cancel work across processes.
                    let ctl = d2.bt_ctl(&j2.id);
                    if !ctl.is_empty() {
                        j2.control(&ctl);
                        let _ = d2.bt_set_ctl(&j2.id, "");
                    }
                    let s = j2.snapshot(false);
                    if s.status == "running" || s.status == "paused" || s.status == "queued" {
                        let _ = d2.bt_progress(
                            &s.id,
                            &s.status,
                            s.progress_pct,
                            s.events,
                            s.clock,
                            xt::now_ms(),
                            &serde_json::json!(s.warnings),
                        );
                    }
                }
            });
            Some((done, h))
        } else {
            None
        };
        let err = self.execute(j).await;
        if let Some((done, h)) = stop_flusher {
            done.store(true, Ordering::SeqCst);
            let _ = h.join();
        }
        j.set(|g| {
            g.ended = xt::now_ms();
            if j.cancel.load(Ordering::SeqCst) {
                g.status = "cancelled".into();
            } else if let Some(e) = &err {
                g.status = "failed".into();
                g.error = e.clone();
            } else {
                g.status = "done".into();
                g.progress = 100.0;
            }
        });
        self.persist_final(j);
        if self.db.is_some() {
            j.set(|g| g.report = None);
        }
    }

    fn persist_final(&self, j: &Arc<Job>) {
        let Some(db) = &self.db else { return };
        let s = j.snapshot(true);
        let mut res = store::BTResult {
            status: s.status.clone(),
            err: s.error.clone(),
            ended: s.ended,
            progress: s.progress_pct,
            events: s.events,
            clock: s.clock,
            warnings: serde_json::json!(s.warnings),
            ..Default::default()
        };
        if let Some(rep) = &s.report {
            let mut r2 = rep.clone();
            let trades = std::mem::take(&mut r2.trade_list);
            let curve = std::mem::take(&mut r2.equity_curve);
            let sum = serde_json::to_value(&r2).ok();
            let mut e: Option<String> = None;
            if let Some(sumv) = &sum {
                if let Err(x) = db.bt_put_trades(&s.id, &trades, 1000) {
                    e = Some(x);
                }
                if e.is_none() && !curve.is_empty() {
                    if let Err(x) = db.bt_put_curve(&s.id, &serde_json::json!(curve)) {
                        e = Some(x);
                    }
                }
                if let Some(x) = e {
                    res.status = "failed".into();
                    res.err = format!("saving report: {}", x);
                } else {
                    res.summary = Some(sumv.clone());
                    res.trades = r2.trades;
                    res.net_pnl = r2.net_pnl;
                    res.roi = r2.roi_pct;
                    res.win_rate = r2.win_rate_pct;
                    res.profit_factor = r2.profit_factor;
                    res.max_dd_pct = r2.max_drawdown_pct;
                }
            }
        }
        let _ = db.bt_finish(&s.id, &res);
    }

    pub fn view(&self, id: &str) -> Option<JobView> {
        if let Some(j) = self.jobs.lock().unwrap().get(id).cloned() {
            return Some(j.snapshot(false));
        }
        let db = self.db.as_ref()?;
        match db.bt_get(id, true) {
            Ok(Some((row, sum))) => Some(view_from_row(&row, sum)),
            _ => {
                let _ = db.migrate_legacy_one(id);
                match db.bt_get(id, true) {
                    Ok(Some((row, sum))) => Some(view_from_row(&row, sum)),
                    _ => None,
                }
            }
        }
    }

    pub fn report(&self, id: &str, with_lists: bool) -> Result<(eng::Report, JobView), String> {
        let Some(db) = &self.db else {
            let j = self
                .jobs
                .lock()
                .unwrap()
                .get(id)
                .cloned()
                .ok_or_else(|| format!("unknown backtest {}", id))?;
            let s = j.snapshot(true);
            let rep = s
                .report
                .clone()
                .ok_or_else(|| format!("backtest {} has no report (status {})", id, s.status))?;
            return Ok((rep, s));
        };
        let v = self
            .view(id)
            .ok_or_else(|| format!("unknown backtest {}", id))?;
        let mut rep = v
            .report
            .clone()
            .ok_or_else(|| format!("backtest {} has no report (status {})", id, v.status))?;
        if with_lists {
            let mut trades = Vec::new();
            db.bt_each_trade(id, |raw| {
                if let Ok(t) = serde_json::from_str::<xt::Trade>(raw) {
                    trades.push(t);
                }
                Ok(())
            })?;
            rep.trade_list = trades;
        }
        if let Ok(Some(cv)) = db.bt_curve(id) {
            if let Ok(c) = serde_json::from_value::<Vec<[f64; 2]>>(cv) {
                rep.equity_curve = c;
            }
        }
        Ok((rep, v))
    }

    pub fn exit_reasons(&self, id: &str) -> Result<BTreeMap<String, i64>, String> {
        let mut m: BTreeMap<String, i64> = BTreeMap::new();
        let Some(db) = &self.db else {
            if let Some(j) = self.jobs.lock().unwrap().get(id) {
                let s = j.snapshot(true);
                if let Some(r) = s.report {
                    for t in r.trade_list {
                        *m.entry(t.exit_reason).or_insert(0) += 1;
                    }
                }
            }
            return Ok(m);
        };
        db.bt_each_trade(id, |raw| {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(raw) {
                let k = v
                    .get("exit_reason")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                *m.entry(k).or_insert(0) += 1;
            }
            Ok(())
        })?;
        Ok(m)
    }

    pub fn list_page(&self, q: &store::BTQuery) -> (Vec<JobView>, i64, Result<(), String>) {
        let Some(db) = &self.db else {
            let jobs = self.jobs.lock().unwrap();
            let mut out: Vec<JobView> = jobs.values().map(|j| j.snapshot(false)).collect();
            out.sort_by(|a, b| b.started.cmp(&a.started));
            let n = out.len() as i64;
            return (out, n, Ok(()));
        };
        match db.bt_list(q) {
            Ok((rows, total)) => (
                rows.iter().map(|r| view_from_row(r, r.summary.clone())).collect(),
                total,
                Ok(()),
            ),
            Err(e) => (Vec::new(), 0, Err(e)),
        }
    }

    pub fn control(&self, id: &str, op: &str) -> Result<(), String> {
        if op != "pause" && op != "resume" && op != "cancel" {
            return Ok(());
        }
        let j = self.jobs.lock().unwrap().get(id).cloned();
        if let Some(j) = j {
            j.control(op);
            return Ok(());
        }
        if let Some(db) = &self.db {
            if let Ok(Some((row, _))) = db.bt_get(id, false) {
                if row.status == "queued" || row.status == "running" || row.status == "paused" {
                    db.bt_set_ctl(id, op).map_err(|e| e.to_string())?;
                }
                return Ok(());
            }
        }
        if self.db.is_none() || self.view(id).is_none() {
            return Err(format!("unknown backtest {}", id));
        }
        Ok(())
    }
}

/// Worker process entry point: runs one queued/running backtest row from SQLite and exits.
/// Only lightweight per-job state lives here; the core daemon's RSS is unaffected by backtests.
pub fn worker_main(paths: xt::Paths, id: &str) -> Result<(), String> {
    let cfg = crate::app::load_config(&paths.config)?;
    // Bound the worker itself (the Python strategy child gets its own rlimit in sup.rs). This
    // guarantees a runaway/leaky backtest can never exhaust the host or the core daemon's RAM.
    #[cfg(unix)]
    unsafe {
        let mem_mb = if cfg.backtest.memory_mb > 0 { cfg.backtest.memory_mb } else { 640 };
        let bytes = (mem_mb as u64).saturating_mul(1024 * 1024);
        let lim = libc::rlimit { rlim_cur: bytes, rlim_max: bytes };
        let _ = libc::setrlimit(libc::RLIMIT_AS, &lim);
        if cfg.backtest.nice > 0 {
            let _ = libc::setpriority(libc::PRIO_PROCESS, 0, cfg.backtest.nice);
        }
    }
    let log = Logger::stderr(&cfg.log.level);
    let db = Arc::new(store::open_store_worker(&paths.db).map_err(|e| format!("database: {}", e))?);
    let client = Arc::new(bn::Client::new(bn::mainnet(), "", ""));
    let syms = mkt::Symbols::new();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let mut last_err = String::new();
    let mut ok = false;
    for _ in 0..30 {
        match rt.block_on(syms.refresh(&client)) {
            Ok(()) => {
                ok = true;
                break;
            }
            Err(e) => {
                last_err = e;
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    }
    if !ok {
        return Err(format!("exchange info unavailable: {}", last_err));
    }
    // Pass db=None to Runner::new first so the worker does not sweep active rows as orphans.
    let mut runner = Runner::new(
        paths.clone(),
        log,
        None,
        syms.clone(),
        client,
        cfg.strategy.python.clone(),
        paths.sdk.clone(),
        1,
    );
    {
        let r = Arc::get_mut(&mut runner).ok_or_else(|| "runner not unique".to_string())?;
        r.db = Some(db.clone());
        r.user = cfg.strategy.user.clone();
        r.allow_same_uid = cfg.strategy.allow_same_uid;
        r.allow_network = cfg.strategy.network == "allow";
        r.cgroup_root = cfg.strategy.cgroup_root.clone();
        r.limits.memory_mb = cfg.backtest.memory_mb;
        r.limits.cpu_percent = cfg.backtest.cpu_percent;
        r.limits.nice = cfg.backtest.nice;
        r.limits.procs = cfg.backtest.procs;
        let g = cfg.risk.clone();
        r.global = Some(Arc::new(move || g.clone()));
        let s2 = syms.clone();
        r.all_symbols = Arc::new(move || s2.trading());
    }
    rt.block_on(async move { runner.run_existing(id).await })
}

fn view_from_row(row: &store::BTJob, sum: Option<serde_json::Value>) -> JobView {
    let mut v = JobView {
        id: row.id.clone(),
        status: row.status.clone(),
        progress_pct: row.progress,
        error: row.err.clone(),
        started: row.started,
        ended: row.ended,
        events: row.events,
        clock: row.clock,
        ..Default::default()
    };
    if let Ok(c) = serde_json::from_value::<Cfg>(row.cfg.clone()) {
        v.cfg = c;
    }
    if let Ok(w) = serde_json::from_value::<Vec<String>>(row.warnings.clone()) {
        v.warnings = w;
    }
    if let Some(s) = sum {
        if !s.is_null() {
            if let Ok(rep) = serde_json::from_value::<eng::Report>(s) {
                v.report = Some(rep);
            }
        }
    } else if let Some(net) = row.net_pnl {
        let init = if v.cfg.capital > 0.0 { v.cfg.capital } else { 0.0 };
        let mut rep = eng::Report {
            initial: init,
            final_balance: init + net,
            trades: row.trades,
            net_pnl: net,
            ..Default::default()
        };
        if let Some(x) = row.roi {
            rep.roi_pct = x;
        }
        if let Some(x) = row.win_rate {
            rep.win_rate_pct = x;
        }
        if let Some(x) = row.profit_factor {
            rep.profit_factor = x;
        }
        if let Some(x) = row.max_dd_pct {
            rep.max_drawdown_pct = x;
        }
        v.report = Some(rep);
    }
    v
}

// ---------------- replay ----------------

struct Feed {
    px: Mutex<HashMap<String, f64>>,
    now: AtomicI64,
}
impl eng::Feed for Feed {
    fn quote(&self, sym: &str) -> Option<xt::Quote> {
        let g = self.px.lock().unwrap();
        let p = *g.get(sym)?;
        let n = self.now.load(Ordering::SeqCst);
        Some(xt::Quote {
            last: p,
            mark: p,
            last_recv: n,
            mark_recv: n,
            ..Default::default()
        })
    }
    fn now(&self) -> i64 {
        self.now.load(Ordering::SeqCst)
    }
}
impl Feed {
    fn set(&self, sym: &str, p: f64) {
        self.px.lock().unwrap().insert(sym.to_string(), p);
    }
}

struct BtHost {
    en: Arc<Engine>,
    fe: Arc<Feed>,
    acct: String,
    blds: Arc<Mutex<HashMap<String, Arc<mkt::Builder>>>>,
    state: Mutex<String>,
    syms: Arc<mkt::Symbols>,
    job: Arc<Job>,
}

impl sup::Host for BtHost {
    fn history(&self, sym: &str, iv: &str, limit: i64) -> Result<Vec<xt::Event>, String> {
        let key = format!("{}|{}", sym.to_uppercase(), iv);
        let b = self.blds.lock().unwrap().get(&key).cloned();
        let Some(b) = b else {
            return Err(format!("{} {} is not subscribed in this backtest", sym, iv));
        };
        let lim = if limit <= 0 { 200 } else { limit as usize };
        Ok(b.history(lim))
    }
    fn signal(&self, s: xt::Signal) {
        let _ = self.en.submit(&self.acct, &s);
    }
    fn get_state(&self) -> String {
        self.state.lock().unwrap().clone()
    }
    fn set_state(&self, v: &str) {
        *self.state.lock().unwrap() = v.to_string();
    }
    fn account(&self) -> serde_json::Value {
        self.en
            .account_view_one(&self.acct)
            .and_then(|v| serde_json::to_value(v).ok())
            .unwrap_or(serde_json::Value::Null)
    }
    fn positions(&self) -> serde_json::Value {
        serde_json::to_value(self.en.position_views("", &self.acct))
            .unwrap_or(serde_json::Value::Null)
    }
    fn orders(&self) -> serde_json::Value {
        serde_json::to_value(self.en.order_views("", &self.acct)).unwrap_or(serde_json::Value::Null)
    }
    fn price(&self, sym: &str) -> serde_json::Value {
        let q = self.fe.quote(&sym.to_uppercase());
        match q {
            Some(q) => serde_json::json!({"symbol": sym, "last": q.last, "mark": q.mark}),
            None => serde_json::json!({"symbol": sym, "last": 0.0, "mark": 0.0}),
        }
    }
    fn sym_info(&self, sym: &str) -> serde_json::Value {
        self.syms
            .get(&sym.to_uppercase())
            .and_then(|i| serde_json::to_value(i).ok())
            .unwrap_or(serde_json::Value::Null)
    }
    fn log(&self, level: &str, msg: &str) {
        let mut g = self.job.status.lock().unwrap();
        g.logs.push(format!("{}: {}", level, msg));
        if g.logs.len() > 200 {
            g.logs.remove(0);
        }
    }
}

type Deliver = Arc<dyn Fn(xt::Event) -> Result<(), String> + Send + Sync>;

// kline source paging for candles
struct KSrc {
    sym: String,
    ms: i64,
    to: i64,
    cursor: i64,
    buf: Vec<xt::Event>,
    pos: usize,
    cur: xt::Event,
    err: Option<String>,
    n: i64,
    gaps: i64,
    first_ts: i64,
    prev_ts: i64,
    started: bool,
    done: bool,
}

impl KSrc {
    async fn advance(&mut self, r: &Runner, iv: &str, db: Option<&Arc<Store>>) -> bool {
        if self.done && self.pos >= self.buf.len() {
            return false;
        }
        loop {
            if self.pos < self.buf.len() {
                let x = self.buf[self.pos].clone();
                self.pos += 1;
                if x.ts + self.ms - 1 > self.to {
                    self.cursor = self.to + 1;
                    self.buf.clear();
                    self.pos = 0;
                    return false;
                }
                if self.n > 0 && x.ts <= self.prev_ts {
                    continue;
                }
                if self.n > 0 {
                    let miss = (x.ts - self.prev_ts) / self.ms - 1;
                    if miss > 0 {
                        self.gaps += miss;
                    }
                } else {
                    self.first_ts = x.ts;
                }
                self.prev_ts = x.ts;
                self.n += 1;
                self.cur = x;
                return true;
            }
            if self.cursor >= self.to || self.err.is_some() {
                return false;
            }
            let mut end = self.cursor + 1500 * self.ms - 1;
            if end > self.to {
                end = self.to;
            }
            let want = ((end - self.cursor + 1) / self.ms) as usize;
            let mut bars: Vec<xt::Event> = Vec::new();
            let mut got_from_db = false;
            if let Some(db) = db {
                if let Ok(c) = db.get_klines(&self.sym, iv, self.cursor, end) {
                    if c.len() >= want {
                        bars = c;
                        got_from_db = true;
                    }
                }
            }
            if !got_from_db {
                match r.client.klines(&self.sym, iv, self.cursor, end, 1500).await {
                    Ok(got) => {
                        for x in got {
                            if x.closed && x.ts >= self.cursor && x.ts <= end {
                                bars.push(x);
                            }
                        }
                        if let Some(db) = db {
                            let _ = db.put_klines(&self.sym, iv, &bars);
                        }
                    }
                    Err(e) => {
                        self.err = Some(format!("klines {}: {}", self.sym, e));
                        return false;
                    }
                }
            }
            self.buf = bars;
            self.pos = 0;
            self.cursor = end + 1;
        }
    }
}

struct TSrc {
    sym: String,
    from: i64,
    to: i64,
    win: i64,
    next_id: i64,
    last_id: i64,
    started: bool,
    done: bool,
    past_end: bool,
    buf: Vec<bn::AggTrade>,
    pos: usize,
    cur: bn::AggTrade,
    has_cur: bool,
    err: Option<String>,
    allow_gaps: bool,
    n: i64,
    gaps: i64,
    first_t: i64,
    last_t: i64,
}

impl TSrc {
    async fn advance(&mut self, c: &bn::Client) -> bool {
        self.has_cur = false;
        loop {
            if self.pos >= self.buf.len() {
                if self.done || self.err.is_some() {
                    return false;
                }
                let first = !self.started;
                let res: Vec<bn::AggTrade>;
                if first {
                    if self.win > self.to {
                        self.done = true;
                        return false;
                    }
                    let end = self.win + (self.to - self.win).min(3600000 - 1);
                    match c.agg_trades(&self.sym, self.win, end, 0, 1000).await {
                        Ok(r) => res = r,
                        Err(e) => {
                            self.err = Some(format!("aggTrades {}: {}", self.sym, e));
                            return false;
                        }
                    }
                    if res.is_empty() {
                        if end == self.to {
                            self.done = true;
                            return false;
                        }
                        self.win = end + 1;
                        continue;
                    }
                    self.started = true;
                } else {
                    match c.agg_trades(&self.sym, 0, 0, self.next_id, 1000).await {
                        Ok(r) => res = r,
                        Err(e) => {
                            self.err = Some(format!("aggTrades {}: {}", self.sym, e));
                            return false;
                        }
                    }
                    if res.is_empty() {
                        self.done = true;
                        return false;
                    }
                }
                let mut prev = self.last_id;
                let mut last_t = self.last_t;
                let mut got: Vec<bn::AggTrade> = Vec::new();
                for x in res {
                    if (!first && x.id < self.next_id) || (!got.is_empty() && x.id <= prev) {
                        continue;
                    }
                    if x.t < self.from && last_t == 0 && !self.past_end {
                        continue;
                    }
                    if x.t > self.to {
                        self.done = true;
                        self.past_end = true;
                        continue;
                    }
                    if self.past_end
                        || x.id < 0
                        || !(x.price > 0.0)
                        || !(x.qty > 0.0)
                        || !x.price.is_finite()
                        || !x.qty.is_finite()
                        || x.t < last_t
                    {
                        self.err = Some(format!(
                            "aggTrades {}: invalid or out-of-order trade at id {}",
                            self.sym, x.id
                        ));
                        return false;
                    }
                    if (self.n > 0 || !got.is_empty()) && x.id - prev > 1 {
                        self.gaps += x.id - prev - 1;
                    }
                    prev = x.id;
                    last_t = x.t;
                    got.push(x);
                }
                if self.gaps > 0 && !self.allow_gaps {
                    self.err = Some(format!(
                        "aggTrades {}: {} trade id(s) missing (incomplete history around id {}); refusing a biased backtest (set allow_gaps to override)",
                        self.sym, self.gaps, self.last_id
                    ));
                    return false;
                }
                if got.is_empty() {
                    if !self.done {
                        self.err = Some(format!(
                            "aggTrades {}: non-advancing page for cursor {}",
                            self.sym, self.next_id
                        ));
                    }
                    return false;
                }
                self.last_id = prev;
                if prev == i64::MAX {
                    self.done = true;
                } else {
                    self.next_id = prev + 1;
                }
                self.buf = got;
                self.pos = 0;
            }
            self.cur = self.buf[self.pos].clone();
            self.pos += 1;
            if self.n == 0 {
                self.first_t = self.cur.t;
            }
            self.last_t = self.cur.t;
            self.n += 1;
            self.has_cur = true;
            return true;
        }
    }
}

impl Runner {
    async fn execute(self: &Arc<Self>, j: &Arc<Job>) -> Option<String> {
        let c = j.cfg.clone();
        let spec = match sup::load_spec(
            &std::path::Path::new(&self.paths.strategies)
                .join(&c.strategy)
                .to_string_lossy(),
        ) {
            Ok(s) => s,
            Err(e) => return Some(e),
        };
        let tick_mode = c.timeframe == "tick";
        let base_ms = if tick_mode {
            0
        } else {
            xt::parse_interval(&c.timeframe)
                .map(|i| i.ms)
                .unwrap_or(60000)
        };
        let warn: Arc<dyn Fn(String) + Send + Sync> = {
            let jj = j.clone();
            Arc::new(move |msg: String| {
                jj.set(|g| g.warnings.push(msg));
            })
        };
        // symbols
        let mut syms: Vec<String> = Vec::new();
        if c.symbols.len() == 1 && c.symbols[0].eq_ignore_ascii_case("ALL") {
            syms = (self.all_symbols)();
        } else if !c.symbols.is_empty() {
            for s in &c.symbols {
                syms.push(s.to_uppercase());
            }
        } else {
            for s in &spec.subscriptions {
                if s.symbol != "ALL" {
                    syms.push(s.symbol.clone());
                }
            }
        }
        let mut seen: BTreeSet<String> = BTreeSet::new();
        syms.retain(|s| seen.insert(s.clone()));
        syms.sort();
        if syms.is_empty() {
            return Some(
                "no symbols to test (pass --symbols or subscribe to explicit symbols)".into(),
            );
        }
        if tick_mode && syms.len() > 5 {
            warn(format!(
                "tick backtest over {} symbols will take a very long time and many API calls",
                syms.len()
            ));
        }
        // usable subscriptions
        let mut subs: Vec<xt::Sub> = Vec::new();
        let mut unsupported = 0usize;
        for s in &spec.subscriptions {
            let (ok, reason) = match s.stream.as_str() {
                "candle" => {
                    let iv = xt::parse_interval(&s.interval).unwrap_or_default();
                    let ok = tick_mode
                        || (iv.kind == "time" && iv.ms >= base_ms && iv.ms % base_ms == 0);
                    (
                        ok,
                        format!(
                            "candle {} cannot be built from the {} base resolution (custom/non-time intervals need --timeframe tick)",
                            s.interval, c.timeframe
                        ),
                    )
                }
                "trade" | "tick" => (
                    tick_mode,
                    format!(
                        "{} stream needs --timeframe tick (current: {})",
                        s.stream, c.timeframe
                    ),
                ),
                _ => (
                    false,
                    format!("stream {:?} has no historical data source", s.stream),
                ),
            };
            if !ok {
                unsupported += 1;
                warn(format!(
                    "UNSUPPORTED STREAM IGNORED: {} {} {}: {}. The strategy will NEVER receive these events in this backtest.",
                    s.symbol, s.stream, s.interval, reason
                ));
                continue;
            }
            subs.push(s.clone());
        }
        if subs.is_empty() {
            return Some(format!(
                "none of the strategy subscriptions can be served at timeframe {} (unsupported: {} stream(s)); see warnings",
                c.timeframe, unsupported
            ));
        }
        if tick_mode {
            warn("tick backtest: mark price is approximated by the last trade price; 'tick' events are derived from trades (no historical bid/ask)".into());
        } else {
            warn("candle backtest: intrabar path is O->adverse extreme->favourable extreme->C (conservative); SL/TP fill at their level unless the bar gapped; all symbols advance on ONE global clock".into());
        }
        let mut expanded = Vec::new();
        for s in &subs {
            if s.symbol == "ALL" {
                for sym in &syms {
                    let mut x = s.clone();
                    x.symbol = sym.clone();
                    expanded.push(x);
                }
            } else if seen.contains(&s.symbol) {
                expanded.push(s.clone());
            }
        }
        let subs = expanded;

        let mut base = match &self.global {
            Some(g) => g(),
            None => eng::default_risk(),
        };
        if c.leverage > base.max_leverage {
            base.max_leverage = c.leverage;
        }
        let mut strat = spec.risk.clone();
        strat.capital = c.capital;
        if c.leverage > 0 {
            strat.leverage = c.leverage;
        }
        if c.taker_fee > 0.0 {
            strat.taker_fee = c.taker_fee;
        }
        if c.maker_fee > 0.0 {
            strat.maker_fee = c.maker_fee;
        }
        if c.slippage_bps > 0.0 {
            strat.slippage_bps = c.slippage_bps;
        }
        let fe = Arc::new(Feed {
            px: Mutex::new(HashMap::new()),
            now: AtomicI64::new(c.from),
        });
        let syms_tbl: Arc<dyn eng::SymTable> = self.syms.clone();
        let en = Engine::new(eng::Options {
            feed: fe.clone(),
            syms: syms_tbl,
            db: self.db.clone(),
            log: self.log.clone(),
            global: base,
            backtest: true,
            level_fill: !tick_mode,
            trigger_on: "both".into(),
            watch: None,
        });
        let acct = format!("{}:{}", spec.name, xt::BACKTEST);
        en.ensure_account(&acct, &spec.name, xt::BACKTEST, strat);
        let evq: Arc<Mutex<Vec<xt::Event>>> = Arc::new(Mutex::new(Vec::new()));
        {
            let q = evq.clone();
            en.set_emit(Arc::new(move |_acct: &str, ev: &xt::Event| {
                q.lock().unwrap().push(ev.clone());
            }));
        }

        let start_aligned = if !tick_mode && c.from % base_ms != 0 {
            c.from - c.from % base_ms + base_ms
        } else {
            c.from
        };
        let mut builder_ms: HashMap<usize, i64> = HashMap::new();
        let mut blds: HashMap<String, Arc<mkt::Builder>> = HashMap::new();
        let mut by_sym: HashMap<String, Vec<Arc<mkt::Builder>>> = HashMap::new();
        let bar_q: Arc<Mutex<Vec<xt::Event>>> = Arc::new(Mutex::new(Vec::new()));
        for s in &subs {
            if s.stream != "candle" {
                continue;
            }
            let key = format!("{}|{}", s.symbol, s.interval);
            if blds.contains_key(&key) {
                continue;
            }
            let iv = xt::parse_interval(&s.interval).unwrap_or_default();
            let b = mkt::Builder::new(&s.symbol, iv.clone(), 1000);
            {
                let bq = bar_q.clone();
                *b.on_bar.lock().unwrap() = Some(Arc::new(move |ev: xt::Event| {
                    if ev.closed {
                        bq.lock().unwrap().push(ev);
                    }
                }));
            }
            if iv.native() {
                let mut cached: Option<Vec<xt::Event>> = None;
                if let Some(db) = &self.db {
                    if iv.ms > 0 {
                        if let Ok(c) = db.get_klines(
                            &s.symbol,
                            &s.interval,
                            start_aligned - 500 * iv.ms,
                            start_aligned - 1,
                        ) {
                            if c.len() == 500 && c.iter().all(|k| k.ts + iv.ms <= start_aligned) {
                                cached = Some(c);
                            }
                        }
                    }
                }
                if let Some(c) = cached {
                    b.seed(&c);
                } else {
                    match self
                        .client
                        .klines(&s.symbol, &s.interval, 0, start_aligned - 1, 500)
                        .await
                    {
                        Ok(bars) => {
                            let closed: Vec<xt::Event> = bars
                                .into_iter()
                                .filter(|k| k.closed && k.ts + iv.ms <= start_aligned)
                                .collect();
                            b.seed(&closed);
                            if let Some(db) = &self.db {
                                let _ = db.put_klines(&s.symbol, &s.interval, &closed);
                            }
                        }
                        Err(e) => warn(format!(
                            "warm-up history for {} {} unavailable: {}",
                            s.symbol, s.interval, e
                        )),
                    }
                }
            }
            if iv.kind == "time" {
                builder_ms.insert(Arc::as_ptr(&b) as usize, iv.ms);
            }
            blds.insert(key, b.clone());
            by_sym.entry(s.symbol.clone()).or_default().push(b);
        }
        let mut want_trade: BTreeSet<String> = BTreeSet::new();
        let mut want_tick: BTreeSet<String> = BTreeSet::new();
        for s in &subs {
            if s.stream == "trade" {
                want_trade.insert(s.symbol.clone());
            }
            if s.stream == "tick" {
                want_tick.insert(s.symbol.clone());
            }
        }

        let blds_arc = Arc::new(Mutex::new(blds.clone()));
        let host = Arc::new(BtHost {
            en: en.clone(),
            fe: fe.clone(),
            acct: acct.clone(),
            blds: blds_arc,
            state: Mutex::new(String::new()),
            syms: self.syms.clone(),
            job: j.clone(),
        });
        let opts = sup::ChildOpts {
            spec: spec.clone(),
            mode: xt::BACKTEST.to_string(),
            account: acct.clone(),
            sync: true,
            host: Some(host.clone()),
            params: spec.params.clone(),
            capital: c.capital,
            python: self.python.clone(),
            sdk_dir: self.sdk_dir.clone(),
            log: self.log.clone(),
            log_target: None,
            user: self.user.clone(),
            allow_same_uid: self.allow_same_uid,
            allow_network: self.allow_network,
            cgroup_root: self.cgroup_root.clone(),
        };
        let child = match sup::Child::start(opts) {
            Ok(c) => c,
            Err(e) => return Some(e),
        };
        if let Err(e) = child.wait_ready(Duration::from_secs(15)) {
            child.stop(Duration::from_secs(3));
            return Some(e);
        }

        // funding history (cached per range; retry transient network errors before warning)
        let mut funding: Vec<(String, bn::FundingPoint)> = Vec::new();
        for s in &syms {
            let key = format!("{}|{}|{}", s, c.from, c.to);
            let cached = self.funding_cache.lock().unwrap().get(&key).cloned();
            let pts = if let Some(p) = cached {
                p
            } else {
                let mut got: Option<Vec<bn::FundingPoint>> = None;
                let mut last_err = String::new();
                for attempt in 0..4u64 {
                    match self.client.funding_rates(s, c.from, c.to).await {
                        Ok(p) => {
                            got = Some(p);
                            break;
                        }
                        Err(e) => {
                            last_err = e.to_string();
                            if attempt < 3 {
                                tokio::time::sleep(std::time::Duration::from_secs(attempt + 1))
                                    .await;
                            }
                        }
                    }
                }
                match got {
                    Some(p) => {
                        self.funding_cache.lock().unwrap().insert(key, p.clone());
                        p
                    }
                    None => {
                        warn(format!(
                            "funding history for {} incomplete: {}",
                            s, last_err
                        ));
                        Vec::new()
                    }
                }
            };
            for p in pts {
                funding.push((s.clone(), p));
            }
        }
        funding.sort_by(|a, b| a.1.t.cmp(&b.1.t));
        let fi = AtomicI64::new(0);
        let apply_funding = |upto: i64| {
            let mut i = fi.load(Ordering::SeqCst) as usize;
            while i < funding.len() && funding[i].1.t <= upto {
                let (sym, p) = &funding[i];
                if let Some(q) = fe.quote(sym) {
                    en.apply_funding(sym, p.rate, q.last);
                }
                i += 1;
            }
            fi.store(i as i64, Ordering::SeqCst);
        };

        let span = (c.to - c.from) as f64;
        let curve: Arc<Mutex<Vec<[f64; 2]>>> = Arc::new(Mutex::new(Vec::new()));
        let mut step = ((c.to - c.from) as f64 / 1000.0) as i64;
        if step < 60000 {
            step = 60000;
        }
        let next_sample = Arc::new(AtomicI64::new(c.from));
        let next_timer = Arc::new(AtomicI64::new(0));
        let deliver: Deliver = {
            let ch = child.clone();
            let jj2 = j.clone();
            Arc::new(move |ev: xt::Event| {
                ch.send_sync(ev, Duration::from_secs(60))?;
                jj2.set(|g| g.events += 1);
                Ok(())
            })
        };
        let drain_engine: Arc<dyn Fn() -> Result<(), String> + Send + Sync> = {
            let q = evq.clone();
            let d = deliver.clone();
            Arc::new(move || -> Result<(), String> {
                let evs: Vec<xt::Event> = std::mem::take(&mut *q.lock().unwrap());
                for ev in evs {
                    d(ev)?;
                }
                Ok(())
            })
        };
        let flush_bars: Arc<dyn Fn() -> Result<(), String> + Send + Sync> = {
            let bq = bar_q.clone();
            let subs2 = subs.clone();
            let d = deliver.clone();
            let de = drain_engine.clone();
            Arc::new(move || -> Result<(), String> {
                let bs: Vec<xt::Event> = std::mem::take(&mut *bq.lock().unwrap());
                for b in bs {
                    for s in &subs2 {
                        if s.stream == "candle" && s.symbol == b.symbol && s.interval == b.interval
                        {
                            d(b.clone())?;
                            de()?;
                            break;
                        }
                    }
                }
                Ok(())
            })
        };
        let checkpoint: Arc<dyn Fn(i64) -> Result<(), String> + Send + Sync> = {
            let jj = j.clone();
            let fe = fe.clone();
            let en = en.clone();
            let curve = curve.clone();
            let next_sample = next_sample.clone();
            let next_timer = next_timer.clone();
            let d = deliver.clone();
            let de = drain_engine.clone();
            let acct2 = acct.clone();
            Arc::new(move |now: i64| -> Result<(), String> {
                while jj.pause.load(Ordering::SeqCst) && !jj.cancel.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(150));
                }
                if jj.cancel.load(Ordering::SeqCst) {
                    return Err("cancelled".into());
                }
                fe.now.store(now, Ordering::SeqCst);
                jj.set(|g| {
                    g.clock = now;
                    g.progress = (now - jj.cfg.from) as f64 / span * 100.0;
                });
                if now >= next_sample.load(Ordering::SeqCst) {
                    if let Some(v) = en.account_view_one(&acct2) {
                        curve.lock().unwrap().push([now as f64, v.equity]);
                    }
                    next_sample.store(now + step, Ordering::SeqCst);
                }
                if spec.timer_ms > 0 && now >= next_timer.load(Ordering::SeqCst) {
                    let nt = next_timer.load(Ordering::SeqCst);
                    if nt != 0 {
                        d(xt::Event {
                            typ: "timer".into(),
                            ts: now,
                            ..Default::default()
                        })?;
                        de()?;
                    }
                    next_timer.store(now + spec.timer_ms, Ordering::SeqCst);
                }
                Ok(())
            })
        };

        let run_res: Result<(), String> = if tick_mode {
            run_ticks(
                self,
                &syms,
                &c,
                &fe,
                &en,
                &by_sym,
                &builder_ms,
                &want_trade,
                &want_tick,
                &deliver,
                &drain_engine,
                &flush_bars,
                &checkpoint,
                &apply_funding,
                &warn,
            )
            .await
        } else {
            run_candles(
                self,
                &syms,
                &c,
                base_ms,
                start_aligned,
                &fe,
                &en,
                &by_sym,
                &builder_ms,
                &deliver,
                &drain_engine,
                &flush_bars,
                &checkpoint,
                &apply_funding,
                &warn,
            )
            .await
        };
        if let Err(e) = run_res {
            child.stop(Duration::from_secs(3));
            if e == "cancelled" {
                return None;
            }
            return Some(e);
        }
        let open = en.position_views("", &acct).len();
        if open > 0 {
            warn(format!(
                "{} position(s) were still open at the end and were closed at the last price",
                open
            ));
            let _ = en.close_all("", "end of backtest");
        }
        if let Some(mut rep) = en.report_for(&acct, Some(curve.lock().unwrap().clone())) {
            let w = j.snapshot(false).warnings;
            rep.warnings.extend(w);
            rep.from = c.from;
            rep.to = c.to;
            j.set(|g| g.report = Some(rep));
        }
        child.stop(Duration::from_secs(3));
        None
    }
}

#[derive(Clone)]
struct MEv {
    t: i64,
    kind: i32,
    sym: String,
    idx: i32,
    seq: i64,
    bar_idx: usize,
}
impl PartialEq for MEv {
    fn eq(&self, o: &Self) -> bool {
        self.t == o.t && self.seq == o.seq && self.kind == o.kind
    }
}
impl Eq for MEv {}
impl PartialOrd for MEv {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for MEv {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        // min-heap by (t, kind, sym, seq): BinaryHeap is max-heap, so reverse
        (o.t, o.kind, o.sym.clone(), o.seq).cmp(&(self.t, self.kind, self.sym.clone(), self.seq))
    }
}
#[derive(Clone)]
struct KItem {
    ts: i64,
    sym: String,
    idx: usize,
}
impl PartialEq for KItem {
    fn eq(&self, o: &Self) -> bool {
        self.ts == o.ts && self.sym == o.sym && self.idx == o.idx
    }
}
impl Eq for KItem {}
impl PartialOrd for KItem {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for KItem {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        (o.ts, o.sym.clone()).cmp(&(self.ts, self.sym.clone()))
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_candles(
    r: &Arc<Runner>,
    syms: &[String],
    c: &Cfg,
    base_ms: i64,
    start_aligned: i64,
    fe: &Arc<Feed>,
    en: &Arc<Engine>,
    by_sym: &HashMap<String, Vec<Arc<mkt::Builder>>>,
    builder_ms: &HashMap<usize, i64>,
    deliver: &Deliver,
    drain: &Arc<dyn Fn() -> Result<(), String> + Send + Sync>,
    flush: &Arc<dyn Fn() -> Result<(), String> + Send + Sync>,
    check: &Arc<dyn Fn(i64) -> Result<(), String> + Send + Sync>,
    funding: &impl Fn(i64),
    warn: &Arc<dyn Fn(String) + Send + Sync>,
) -> Result<(), String> {
    let _ = deliver;
    let mut srcs: Vec<KSrc> = syms
        .iter()
        .map(|s| KSrc {
            sym: s.clone(),
            ms: base_ms,
            to: c.to,
            cursor: start_aligned,
            buf: Vec::new(),
            pos: 0,
            cur: xt::Event::default(),
            err: None,
            n: 0,
            gaps: 0,
            first_ts: 0,
            prev_ts: 0,
            started: false,
            done: false,
        })
        .collect();
    let mut heap: std::collections::BinaryHeap<KItem> = std::collections::BinaryHeap::new();
    for (idx, k) in srcs.iter_mut().enumerate() {
        if k.advance(r, &c.timeframe, r.db.as_ref()).await {
            heap.push(KItem {
                ts: k.cur.ts,
                sym: k.sym.clone(),
                idx,
            });
        }
    }
    let mut pend: std::collections::BinaryHeap<MEv> = std::collections::BinaryHeap::new();
    let mut seq: i64 = 0;
    let mut prev_close: HashMap<String, f64> = HashMap::new();
    let mut fed: BTreeSet<usize> = BTreeSet::new();
    let mut skipped = 0i64;
    let mut bars: Vec<xt::Event> = Vec::new();
    let mut bar_px: Vec<[f64; 4]> = Vec::new();
    let mut bar_ready: Vec<bool> = Vec::new();
    loop {
        // expand every bar that opens at or before the next pending event
        while let Some(KItem { idx, .. }) = heap.peek().cloned() {
            let top_ts = srcs[idx].cur.ts;
            let next_pend = pend.peek().map(|e| e.t).unwrap_or(i64::MAX);
            if top_ts > next_pend {
                break;
            }
            heap.pop();
            let k = &mut srcs[idx];
            let bar = k.cur.clone();
            if k.advance(r, &c.timeframe, r.db.as_ref()).await {
                heap.push(KItem {
                    ts: k.cur.ts,
                    sym: k.sym.clone(),
                    idx,
                });
            }
            let bi = bars.len();
            for i in 0..4i64 {
                let mut t = bar.ts + i * base_ms / 4;
                if i == 3 {
                    t = bar.ts + base_ms - 1;
                }
                seq += 1;
                pend.push(MEv {
                    t,
                    kind: 1,
                    sym: bar.symbol.clone(),
                    idx: i as i32,
                    seq,
                    bar_idx: bi,
                });
            }
            seq += 1;
            pend.push(MEv {
                t: bar.ts + base_ms,
                kind: 0,
                sym: bar.symbol.clone(),
                idx: 0,
                seq,
                bar_idx: bi,
            });
            bars.push(bar);
            bar_px.push([0.0; 4]);
            bar_ready.push(false);
        }
        let Some(ev) = pend.pop() else { break };
        funding(ev.t);
        check(ev.t)?;
        let k = &bars[ev.bar_idx];
        if ev.kind == 0 {
            if let Some(list) = by_sym.get(&ev.sym) {
                for b in list {
                    let key = Arc::as_ptr(b) as usize;
                    if let Some(&ms) = builder_ms.get(&key) {
                        if !fed.contains(&key) {
                            if b.iv.start(k.ts) != k.ts {
                                skipped += 1;
                                continue;
                            }
                            fed.insert(key);
                        }
                        let _ = ms;
                    }
                    b.add_bar(k.ts, k.o, k.h, k.l, k.c, k.v);
                    // Close/emit the completed candle at its actual close timestamp instead of
                    // waiting for the next bar's add_bar (which delayed 1h strategy events by a
                    // full bar and caused stale-candle SL/BE decisions).
                    b.flush(ev.t);
                }
            }
            prev_close.insert(ev.sym.clone(), k.c);
            flush()?;
            continue;
        }
        if ev.idx == 1 {
            // choose intrabar path now, knowing position side after open-price fills
            let mut long = k.c >= k.o;
            for p in en.position_views("", "") {
                if p.position.symbol == ev.sym {
                    long = p.position.side == "LONG";
                    break;
                }
            }
            let (x1, x2) = if long { (k.l, k.h) } else { (k.h, k.l) };
            if !bar_ready[ev.bar_idx] {
                bar_px[ev.bar_idx] = [k.o, x1, x2, k.c];
                bar_ready[ev.bar_idx] = true;
            }
        }
        if !bar_ready[ev.bar_idx] {
            bar_px[ev.bar_idx] = [k.o, k.o, k.o, k.c];
        }
        let px = bar_px[ev.bar_idx][ev.idx as usize];
        let gap = ev.idx == 0
            && prev_close
                .get(&ev.sym)
                .map(|p| *p > 0.0 && *p != px)
                .unwrap_or(false);
        fe.set(&ev.sym, px);
        en.on_price(&ev.sym, "mark", px, ev.t, gap);
        drain()?;
    }
    let mut total = 0i64;
    for s in &srcs {
        if let Some(e) = &s.err {
            return Err(e.clone());
        }
        total += s.n;
        if s.n == 0 {
            warn(format!("RANGE: no candles returned for {} between the requested dates (symbol not listed yet / no data)", s.sym));
        } else {
            let late = s.first_ts - start_aligned;
            if late > 2 * base_ms && late > 3600000 {
                warn(format!(
                    "RANGE: {} data starts {:?} after the requested start",
                    s.sym,
                    Duration::from_millis(late as u64)
                ));
            }
            let early = c.to - (s.prev_ts + base_ms);
            if early > 2 * base_ms && early > 3600000 {
                warn(format!(
                    "RANGE: {} data ends {:?} before the requested end",
                    s.sym,
                    Duration::from_millis(early as u64)
                ));
            }
            if s.gaps > 0 {
                warn(format!("DATA: {} has {} missing {} bar(s) inside the range (no trades in those periods or an exchange data gap)", s.sym, s.gaps, c.timeframe));
            }
        }
    }
    if skipped > 0 {
        warn(format!("the first partial higher-timeframe window was skipped for {} bar(s) so no incomplete candle is ever delivered", skipped));
    }
    if total == 0 {
        return Err("no historical candles at all for the requested symbols and date range".into());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_ticks(
    r: &Arc<Runner>,
    syms: &[String],
    c: &Cfg,
    fe: &Arc<Feed>,
    en: &Arc<Engine>,
    by_sym: &HashMap<String, Vec<Arc<mkt::Builder>>>,
    builder_ms: &HashMap<usize, i64>,
    want_trade: &BTreeSet<String>,
    want_tick: &BTreeSet<String>,
    deliver: &Deliver,
    drain: &Arc<dyn Fn() -> Result<(), String> + Send + Sync>,
    flush: &Arc<dyn Fn() -> Result<(), String> + Send + Sync>,
    check: &Arc<dyn Fn(i64) -> Result<(), String> + Send + Sync>,
    funding: &impl Fn(i64),
    warn: &Arc<dyn Fn(String) + Send + Sync>,
) -> Result<(), String> {
    let mut srcs: Vec<TSrc> = syms
        .iter()
        .map(|s| TSrc {
            sym: s.clone(),
            from: c.from,
            to: c.to,
            win: c.from,
            next_id: 0,
            last_id: 0,
            started: false,
            done: false,
            past_end: false,
            buf: Vec::new(),
            pos: 0,
            cur: bn::AggTrade::default(),
            has_cur: false,
            err: None,
            allow_gaps: c.allow_gaps.unwrap_or(false),
            n: 0,
            gaps: 0,
            first_t: 0,
            last_t: 0,
        })
        .collect();
    for s in srcs.iter_mut() {
        s.advance(&r.client).await;
    }
    let mut all: Vec<Arc<mkt::Builder>> = Vec::new();
    let mut boundary: HashMap<usize, i64> = HashMap::new();
    for s in syms {
        if let Some(list) = by_sym.get(s) {
            for b in list {
                all.push(b.clone());
                let key = Arc::as_ptr(b) as usize;
                if builder_ms.contains_key(&key) {
                    let mut bn_ = b.iv.start(c.from);
                    if bn_ < c.from {
                        bn_ = b.iv.end(bn_);
                    }
                    boundary.insert(key, bn_);
                }
            }
        }
    }
    loop {
        let mut best: Option<usize> = None;
        for (i, s) in srcs.iter().enumerate() {
            if !s.has_cur {
                continue;
            }
            match best {
                None => best = Some(i),
                Some(b) => {
                    let bs = &srcs[b];
                    if (s.cur.t, &s.sym) < (bs.cur.t, &bs.sym) {
                        best = Some(i);
                    }
                }
            }
        }
        let Some(bi) = best else { break };
        let a = srcs[bi].cur.clone();
        let sym = srcs[bi].sym.clone();
        srcs[bi].advance(&r.client).await;
        check(a.t)?;
        funding(a.t);
        for b in &all {
            b.flush(a.t);
        }
        flush()?;
        fe.set(&sym, a.price);
        en.on_price(&sym, "mark", a.price, a.t, false);
        drain()?;
        let side = if a.maker { "SELL" } else { "BUY" };
        if want_trade.contains(&sym) {
            deliver(xt::Event {
                typ: "trade".into(),
                symbol: sym.clone(),
                ts: a.t,
                price: a.price,
                qty: a.qty,
                side: side.into(),
                ..Default::default()
            })?;
            drain()?;
        }
        if want_tick.contains(&sym) {
            let mut data = serde_json::Map::new();
            data.insert("src".into(), serde_json::json!("aggTrade"));
            deliver(xt::Event {
                typ: "tick".into(),
                symbol: sym.clone(),
                ts: a.t,
                price: a.price,
                data: Some(data),
                ..Default::default()
            })?;
            drain()?;
        }
        if let Some(list) = by_sym.get(&sym) {
            for b in list {
                let key = Arc::as_ptr(b) as usize;
                if let Some(&bn_) = boundary.get(&key) {
                    if a.t < bn_ {
                        continue;
                    }
                }
                b.add_trade(a.t, a.price, a.qty);
            }
        }
        flush()?;
    }
    let mut total = 0i64;
    for s in &srcs {
        if let Some(e) = &s.err {
            return Err(e.clone());
        }
        total += s.n;
        if s.n == 0 {
            warn(format!("RANGE: no aggTrades returned for {} between the requested dates (symbol not listed yet / no data)", s.sym));
            continue;
        }
        let late = s.first_t - c.from;
        if late > 3600000 {
            warn(format!(
                "RANGE: {} trade data starts {:?} after the requested start",
                s.sym,
                Duration::from_millis(late as u64)
            ));
        }
        if !s.past_end {
            let early = c.to - s.last_t;
            if early > 3600000 {
                warn(format!("RANGE: {} trade data ends {:?} before the requested end (reached the end of available data)", s.sym, Duration::from_millis(early as u64)));
            }
        }
        if s.gaps > 0 {
            warn(format!(
                "DATA: {} has {} missing aggTrade id(s) (allow_gaps was set)",
                s.sym, s.gaps
            ));
        }
    }
    if total == 0 {
        return Err("no aggTrades at all for the requested symbols and date range".into());
    }
    Ok(())
}

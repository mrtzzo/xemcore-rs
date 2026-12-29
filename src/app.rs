//! Application wiring + control commands (Go: internal/app).
use crate::bn;
use crate::bt;
use crate::creds;
use crate::ctl;
use crate::eng::{self, Engine};
use crate::logx;
use crate::mkt;
use crate::store::{self, Store};
use crate::sup;
use crate::sysmon;
use crate::web;
use crate::xt;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct WebCfg {
    pub enabled: bool,
    pub bind: String,
    pub allow_ips: Vec<String>,
    pub hide_real: bool,
    pub real_only: bool,
    /// Optional dashboard login. When `web.username` and `web.password` are set (password as
    /// `sha256:<hex>` or `plain:<value>`), all pages/APIs require a signed session cookie.
    /// An empty username/password keeps the legacy no-login read-only dashboard.
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    /// HMAC secret for session cookies (hex). If empty it is generated and persisted in SQLite kv.
    #[serde(default)]
    pub session_secret: String,
    #[serde(default = "default_cookie_name")]
    pub cookie_name: String,
    #[serde(default = "default_session_ttl")]
    pub session_ttl: i64,
}
fn default_cookie_name() -> String {
    "xemcore_session".into()
}
fn default_session_ttl() -> i64 {
    43200
}
impl Default for WebCfg {
    fn default() -> Self {
        // Secure default: localhost only, REAL data hidden.
        WebCfg {
            enabled: true,
            bind: "127.0.0.1:8080".into(),
            allow_ips: Vec::new(),
            hide_real: true,
            real_only: false,
            username: String::new(),
            password: String::new(),
            session_secret: String::new(),
            cookie_name: default_cookie_name(),
            session_ttl: default_session_ttl(),
        }
    }
}
impl WebCfg {
    pub fn shows_mode(&self, mode: &str) -> bool {
        if mode == "REAL" {
            !self.hide_real
        } else {
            !self.real_only
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct StrategyCfg {
    pub user: String,
    pub allow_same_uid: bool,
    pub python: String,
    pub max_running: i64,
    pub network: String,
    /// Delegated cgroup v2 root for aggregate CPU/memory limits (empty = process-group only).
    pub cgroup_root: String,
}
impl Default for StrategyCfg {
    fn default() -> Self {
        StrategyCfg {
            user: "xemstrat".into(),
            allow_same_uid: false,
            python: "python3".into(),
            max_running: 0,
            network: "deny".into(),
            cgroup_root: String::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct MarketCfg {
    pub demo_ws: String,
    pub history_bars: i64,
    pub trigger_on: String,
}
impl Default for MarketCfg {
    fn default() -> Self {
        MarketCfg {
            demo_ws: "wss://demo-fstream.binance.com/ws".into(),
            history_bars: 1000,
            trigger_on: "both".into(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct LogCfg {
    pub level: String,
    pub max_mb: i64,
    pub keep: i32,
}
impl Default for LogCfg {
    fn default() -> Self {
        LogCfg {
            level: "info".into(),
            max_mb: 20,
            keep: 5,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct BacktestCfg {
    pub isolate: bool,
    pub memory_mb: i64,
    pub cpu_percent: f64,
    pub nice: i32,
    pub procs: i64,
}
impl Default for BacktestCfg {
    fn default() -> Self {
        BacktestCfg {
            isolate: true,
            memory_mb: 640,
            cpu_percent: 0.0,
            nice: 10,
            procs: 1,
        }
    }
}

/// Returns true for config keys whose values must never be printed to a terminal or log.
pub fn is_secret_config_key(key: &str) -> bool {
    let l = key.to_ascii_lowercase();
    l.contains("token") || l.contains("password") || l.contains("secret") || l.contains("api_key")
}

/// Recursively masks secret config values for safe display.
pub fn redact_secrets(v: &serde_json::Value) -> serde_json::Value {
    match v {
        serde_json::Value::Object(m) => {
            let mut out = serde_json::Map::new();
            for (k, x) in m {
                let masked = if is_secret_config_key(k) {
                    serde_json::Value::String("***".into())
                } else {
                    redact_secrets(x)
                };
                out.insert(k.clone(), masked);
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(a) => {
            serde_json::Value::Array(a.iter().map(redact_secrets).collect())
        }
        _ => v.clone(),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub server_label: String,
    pub web: WebCfg,
    pub watch_symbols: Vec<String>,
    pub risk: eng::RiskCfg,
    pub strategy: StrategyCfg,
    pub market: MarketCfg,
    pub max_concurrent_backtests: i64,
    pub backtest: BacktestCfg,
    pub log: LogCfg,
    pub require_sim_readonly: bool,
    pub trading_real_only: bool,
    pub trading_simulated_only: bool,
    pub reconcile_sec: i64,
    #[serde(default)]
    pub telegram: crate::tg::TgCfg,
}
impl Default for Config {
    fn default() -> Self {
        Config {
            server_label: String::new(),
            web: WebCfg::default(),
            watch_symbols: vec!["BTCUSDT".into(), "ETHUSDT".into()],
            risk: eng::default_risk(),
            strategy: StrategyCfg::default(),
            market: MarketCfg::default(),
            max_concurrent_backtests: 2,
            backtest: BacktestCfg::default(),
            log: LogCfg::default(),
            require_sim_readonly: true,
            trading_real_only: false,
            trading_simulated_only: false,
            reconcile_sec: 5,
            telegram: crate::tg::TgCfg::default(),
        }
    }
}

impl Config {
    pub fn mode_enabled(&self, mode: &str) -> bool {
        if self.trading_simulated_only {
            return mode != "DEMO" && mode != "REAL";
        }
        !self.trading_real_only || (mode != "DEMO" && mode != "SIMULATED")
    }
    pub fn json(&self) -> String {
        let v = serde_json::to_value(self).unwrap_or_else(|_| serde_json::json!({}));
        serde_json::to_string_pretty(&redact_secrets(&v)).unwrap_or_default()
    }
    pub fn validate(&mut self) -> Result<(), String> {
        if self.trading_real_only && self.trading_simulated_only {
            return Err(
                "trading_real_only and trading_simulated_only are mutually exclusive".into(),
            );
        }
        if !matches!(self.market.trigger_on.as_str(), "mark" | "last" | "both") {
            return Err("market.trigger_on must be mark, last or both".into());
        }
        if self.strategy.network.is_empty() {
            self.strategy.network = "deny".into();
        }
        if self.strategy.network != "deny" && self.strategy.network != "allow" {
            return Err("strategy.network must be deny or allow".into());
        }
        if self.risk.max_trade_risk_pct < 0.0 || self.risk.max_account_risk_pct < 0.0 {
            return Err(
                "risk.max_trade_risk_pct / max_account_risk_pct must not be negative".into(),
            );
        }
        if self.risk.leverage < 0 || self.risk.capital < 0.0 {
            return Err("risk values must not be negative".into());
        }
        if self.reconcile_sec < 2 {
            self.reconcile_sec = 2;
        }
        if self.max_concurrent_backtests < 1 {
            self.max_concurrent_backtests = 1;
        }
        if self.backtest.memory_mb < 0
            || (self.backtest.memory_mb > 0 && self.backtest.memory_mb < 128)
        {
            return Err("backtest.memory_mb must be 0 (unlimited) or at least 128".into());
        }
        if self.backtest.cpu_percent < 0.0 || self.backtest.cpu_percent >= 100.0 {
            return Err("backtest.cpu_percent must be between 0 and 99".into());
        }
        if self.backtest.nice < 0 || self.backtest.nice > 19 {
            return Err("backtest.nice must be between 0 and 19".into());
        }
        if self.backtest.procs < 1 {
            self.backtest.procs = 1;
        }
        Ok(())
    }
}

pub fn load_config(path: &str) -> Result<Config, String> {
    let mut c = Config::default();
    let b = match std::fs::read_to_string(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(c),
        Err(e) => return Err(e.to_string()),
    };
    if let Err(e) = serde_json::from_str::<Config>(&b) {
        return Err(format!("{}: {}", path, e));
    }
    let parsed: Config = serde_json::from_str(&b).map_err(|e| format!("{}: {}", path, e))?;
    c = parsed;
    c.validate().map_err(|e| format!("{}: {}", path, e))?;
    Ok(c)
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Args {
    pub name: String,
    pub mode: String,
    pub symbol: String,
    pub symbols: Vec<String>,
    pub profile: String,
    pub key: String,
    pub secret: String,
    pub confirm: String,
    pub id: String,
    pub format: String,
    pub path: String,
    pub a: String,
    pub b: String,
    pub timeframe: String,
    pub capital: f64,
    pub leverage: i64,
    pub taker_fee: f64,
    pub maker_fee: f64,
    pub slippage_bps: f64,
    pub from: i64,
    pub to: i64,
    pub limit: i64,
    pub on: bool,
    pub close: bool,
    pub force: bool,
    pub allow_gaps: bool,
}

pub fn okr(text: impl Into<String>, data: Option<serde_json::Value>) -> ctl::Resp {
    ctl::Resp {
        ok: true,
        err: String::new(),
        text: text.into(),
        data,
    }
}
pub fn bad(msg: impl Into<String>) -> ctl::Resp {
    ctl::Resp {
        ok: false,
        err: msg.into(),
        text: String::new(),
        data: None,
    }
}

pub fn tbl(head: &[&str], rows: &[Vec<String>]) -> String {
    // replicate Go tabwriter with padding=2, space
    let ncol = head.len();
    let mut widths = vec![0usize; ncol];
    for (i, h) in head.iter().enumerate() {
        widths[i] = h.len();
    }
    for r in rows {
        for (i, c) in r.iter().enumerate() {
            if i < ncol {
                widths[i] = widths[i].max(c.len());
            }
        }
    }
    let mut sb = String::new();
    let fmt = |cells: &[String], sb: &mut String| {
        for (i, c) in cells.iter().enumerate() {
            if i + 1 == cells.len() {
                sb.push_str(c);
            } else {
                let pad = widths[i].saturating_sub(c.len()) + 2;
                sb.push_str(c);
                for _ in 0..pad {
                    sb.push(' ');
                }
            }
        }
        sb.push('\n');
    };
    fmt(
        &head.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
        &mut sb,
    );
    for r in rows {
        let mut cells: Vec<String> = r.clone();
        while cells.len() < ncol {
            cells.push(String::new());
        }
        fmt(&cells, &mut sb);
    }
    sb
}

pub fn ts(ms: i64) -> String {
    if ms <= 0 {
        return "-".into();
    }
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|d| d.format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_else(|| "-".into())
}
pub fn f2(v: f64) -> String {
    format!("{:.2}", v)
}
pub fn g(v: f64) -> String {
    format!("{:.8}", v)
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_string()
}
pub fn age_str(ms: i64) -> String {
    if ms < 0 {
        "never".into()
    } else if ms < 1000 {
        format!("{}ms", ms)
    } else if ms < 60000 {
        format!("{:.1}s", ms as f64 / 1000.0)
    } else {
        format!("{}m{:02}s", ms / 60000, ms / 1000 % 60)
    }
}
pub fn dur_str(ms: i64) -> String {
    let s = ms / 1000;
    if s < 60 {
        format!("{}s", s)
    } else if s < 3600 {
        format!("{}m{:02}s", s / 60, s % 60)
    } else {
        format!("{}h{:02}m", s / 3600, s % 3600 / 60)
    }
}

pub struct App {
    pub p: xt::Paths,
    pub cfg: Mutex<Config>,
    pub log: logx::Logger,
    pub db: Arc<Store>,
    pub creds: Arc<creds::Store>,
    pub syms: Arc<mkt::Symbols>,
    pub hub: Arc<mkt::Hub>,
    pub log_rot: Arc<logx::Rotator>,
    pub eng: Arc<Engine>,
    pub mgr: Arc<sup::Manager>,
    pub bt: Arc<bt::Runner>,
    pub mon: Arc<sysmon::Monitor>,
    pub web: Mutex<Option<Arc<web::Server>>>,
    pub rest: Arc<bn::Client>,
    pub started: Instant,
    pub clients: Mutex<HashMap<String, Arc<bn::Client>>>,
    pub streams: Mutex<
        HashMap<
            String,
            (
                Arc<AtomicBool>,
                tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
            ),
        >,
    >,
    /// Cooperative stop flags for the per-mode user streams (set when a stream is replaced).
    pub stream_stops: Mutex<HashMap<String, Arc<AtomicBool>>>,
    pub watching: Mutex<HashMap<String, bool>>,
    pub cli_watch: Mutex<HashMap<String, bool>>,
    pub snap: Mutex<Option<(serde_json::Value, i64)>>,
    pub last_err: Mutex<HashMap<String, i64>>,
    pub web_err: Mutex<String>,
    pub watch_q: std::sync::mpsc::Sender<(String, bool)>,
    pub watch_rx: Mutex<Option<std::sync::mpsc::Receiver<(String, bool)>>>,
    pub armed_flag: AtomicBool,
    pub real_adapter_ok: Mutex<HashMap<String, bool>>,
    /// Telegram bot handle (when configured and enabled).
    /// Cached standalone exchange-API account overview (balance/positions/history read directly
    /// from the exchange with the configured API key, independent of strategy engine accounts).
    pub ex_overview_cache: Mutex<Option<(i64, Vec<serde_json::Value>)>>,
    pub tg_bot: Mutex<Option<Arc<crate::tg::Bot>>>,
    /// Sender for categorized alert texts (category, text) consumed by the Telegram bot task.
    pub tg_tx: Mutex<Option<tokio::sync::mpsc::UnboundedSender<(String, String)>>>,
    /// Serializes read-modify-write updates of persisted market alerts.
    pub alert_lock: Mutex<()>,
}

pub fn demo_base(u: &str) -> String {
    for suf in ["/ws", "/stream"] {
        if u.len() > suf.len() && u.ends_with(suf) {
            return u[..u.len() - suf.len()].to_string();
        }
    }
    u.to_string()
}

impl App {
    pub fn new(p: xt::Paths) -> Result<Arc<App>, (String, i32)> {
        let mut cfg = Config::default();
        let mut cfg_err: Option<String> = None;
        match load_config(&p.config) {
            Ok(c) => cfg = c,
            Err(e) => cfg_err = Some(e),
        }
        for d in [&p.lib, &p.log, &p.strat_logs, &p.run, &p.backups] {
            if let Err(e) = std::fs::create_dir_all(d) {
                return Err((e.to_string(), 1));
            }
        }
        let rot = logx::Rotator::new(
            &format!("{}/xemcore.log", p.log),
            cfg.log.max_mb << 20,
            cfg.log.keep,
        )
        .map_err(|e| (format!("log: {}", e), 1))?;
        let rot = Arc::new(rot);
        struct RotW(Arc<logx::Rotator>);
        impl std::io::Write for RotW {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.write_all(buf)?;
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let log = logx::Logger::new(Box::new(RotW(rot.clone())), &cfg.log.level);
        if let Some(e) = &cfg_err {
            log.log(
                3,
                "config invalid, refusing to start",
                &[("err", e.clone())],
            );
            return Err((format!("config invalid: {}", e), 78));
        }
        let creds = creds::Store::load(&p.creds).map_err(|e| (e, 1))?;
        let db = store::open_store(&p.db, &p.backups).map_err(|e: String| {
            let code = if e.contains(store::ERR_RECOVERY_REQUIRED)
                || e.contains(store::ERR_SCHEMA_TOO_NEW)
            {
                78
            } else {
                1
            };
            (format!("database: {}", e), code)
        })?;
        let db = Arc::new(db);
        let rest = Arc::new(bn::Client::new(bn::mainnet(), "", ""));
        let syms = mkt::Symbols::new();
        let hub = mkt::Hub::new(
            log.clone(),
            rest.clone(),
            Some(db.clone()),
            syms.clone(),
            &format!("{}/market/ws", bn::mainnet().ws),
            &format!("{}/public/ws", bn::mainnet().ws),
            cfg.market.history_bars as usize,
        );
        let (wtx, wrx) = std::sync::mpsc::channel::<(String, bool)>();
        let watch_q = wtx;
        let watch_cb: Arc<dyn Fn(&str, bool) + Send + Sync> = {
            let tx = watch_q.clone();
            Arc::new(move |sym: &str, on: bool| {
                let _ = tx.send((sym.to_string(), on));
            })
        };
        let eng = Engine::new(eng::Options {
            feed: hub.clone(),
            syms: syms.clone(),
            db: Some(db.clone()),
            log: log.clone(),
            global: cfg.risk.clone(),
            backtest: false,
            level_fill: false,
            trigger_on: cfg.market.trigger_on.clone(),
            watch: Some(watch_cb),
        });
        // Route critical events: the manager installs its emit sink right after; the pump is started
        // in the cyclic init below (exactly one pump per engine).
        {
            let e2 = eng.clone();
            hub.add_tap(Arc::new(move |ev: xt::Event| e2.on_event(&ev)));
        }
        // Audit events (signals / pending orders / cancel reasons) are forwarded as alerts when a
        // Telegram bot is configured. The channel is installed in App::run after the bot exists.
        if let Err(e) = eng.load() {
            return Err((format!("restoring engine state: {}", e), 1));
        }
        let mon = sysmon::Monitor::new(&p.lib);

        let app = Arc::new_cyclic(|weak: &std::sync::Weak<App>| {
            let pre: Option<Arc<dyn Fn(&str, &str) -> Result<(), String> + Send + Sync>> = {
                let w = weak.clone();
                Some(Arc::new(move |name: &str, mode: &str| {
                    if let Some(a) = w.upgrade() {
                        a.pre_start(name, mode)
                    } else {
                        Ok(())
                    }
                }))
            };
            let mgr = sup::Manager::new(sup::Env {
                paths: p.clone(),
                hub: hub.clone(),
                eng: eng.clone(),
                db: Some(db.clone()),
                syms: syms.clone(),
                log: log.clone(),
                python: cfg.strategy.python.clone(),
                user: cfg.strategy.user.clone(),
                allow_same_uid: cfg.strategy.allow_same_uid,
                allow_network: cfg.strategy.network == "allow",
                cgroup_root: cfg.strategy.cgroup_root.clone(),
                log_max_bytes: 2 << 20,
                log_keep: 3,
                pre_start: pre,
            });
            {
                let m2 = mgr.clone();
                eng.set_emit_delivery(Arc::new(move |acct: &str, ev: &xt::Event| {
                    m2.route(acct, ev.clone())
                }));
            }
            eng.start_pump();
            let mut bt = bt::Runner::new(
                p.clone(),
                log.clone(),
                Some(db.clone()),
                syms.clone(),
                rest.clone(),
                cfg.strategy.python.clone(),
                p.sdk.clone(),
                cfg.max_concurrent_backtests as usize,
            );
            let e_global = eng.clone();
            let s_trading = syms.clone();
            {
                let btr = Arc::get_mut(&mut bt).expect("bt runner not yet shared");
                btr.user = cfg.strategy.user.clone();
                btr.allow_same_uid = cfg.strategy.allow_same_uid;
                btr.allow_network = cfg.strategy.network == "allow";
                btr.limits.memory_mb = cfg.backtest.memory_mb;
                btr.limits.cpu_percent = cfg.backtest.cpu_percent;
                btr.limits.nice = cfg.backtest.nice;
                btr.limits.procs = cfg.backtest.procs;
                btr.global = Some(Arc::new(move || e_global.global()));
                btr.all_symbols = Arc::new(move || s_trading.trading());
            }
            App {
                p: p.clone(),
                cfg: Mutex::new(cfg.clone()),
                log: log.clone(),
                db: db.clone(),
                creds: creds.clone(),
                syms: syms.clone(),
                hub: hub.clone(),
                eng: eng.clone(),
                mgr,
                bt,
                mon: mon.clone(),
                web: Mutex::new(None),
                rest: rest.clone(),
                log_rot: rot.clone(),
                started: Instant::now(),
                clients: Mutex::new(HashMap::new()),
                streams: Mutex::new(HashMap::new()),
                stream_stops: Mutex::new(HashMap::new()),
                watching: Mutex::new(HashMap::new()),
                cli_watch: Mutex::new(HashMap::new()),
                snap: Mutex::new(None),
                last_err: Mutex::new(HashMap::new()),
                web_err: Mutex::new(String::new()),
                watch_q,
                watch_rx: Mutex::new(Some(wrx)),
                armed_flag: AtomicBool::new(false),
                real_adapter_ok: Mutex::new(HashMap::new()),
                ex_overview_cache: Mutex::new(None),
                tg_bot: Mutex::new(None),
                tg_tx: Mutex::new(None),
                alert_lock: Mutex::new(()),
            }
        });
        // Crash recovery: validate the durable event journal and replay unacknowledged critical
        // events. A corrupt journal fails closed (reported, not silently ignored).
        if let Err(e) = app.eng.replay_journal() {
            app.log.log(
                3,
                "event journal recovery failed (fail closed)",
                &[("err", e.clone())],
            );
            return Err((format!("event journal recovery failed: {}", e), 78));
        }
        if let Some(d) = app.eng.o.db.as_ref() {
            let _ = d.journal_prune();
        }
        // setup exchanges for enabled modes
        {
            let c = app.cfg.lock().unwrap();
            if c.mode_enabled(xt::DEMO) {
                app.setup_exchange(xt::DEMO).ok();
            }
            if c.mode_enabled(xt::REAL) {
                app.setup_exchange(xt::REAL).ok();
            }
        }
        Ok(app)
    }

    fn pre_start(&self, _name: &str, mode: &str) -> Result<(), String> {
        let cfg = self.cfg.lock().unwrap().clone();
        if !cfg.mode_enabled(mode) {
            return Err(format!(
                "{} mode is disabled by the trading configuration",
                mode
            ));
        }
        match mode {
            xt::SIM => {
                if cfg.require_sim_readonly && !self.creds.configured("SIMULATED") {
                    return Err("SIMULATED read-only credentials are not configured (run: xemcore api configure simulated)".into());
                }
            }
            xt::DEMO => {
                if !self.eng.has_exchange(xt::DEMO) {
                    return Err("DEMO credentials are not configured or invalid (run: xemcore api configure demo)".into());
                }
            }
            xt::REAL => {
                if !self.eng.has_exchange(xt::REAL) {
                    return Err(
                        "REAL credentials are not configured (run: xemcore api configure real)"
                            .into(),
                    );
                }
                if !self.eng.armed() {
                    return Err("REAL is disarmed (run: xemcore real arm)".into());
                }
            }
            _ => {}
        }
        if cfg.strategy.max_running > 0 {
            let n = self
                .mgr
                .statuses()
                .iter()
                .filter(|s| s.state != "stopped" && s.state != "failed")
                .count() as i64;
            if n >= cfg.strategy.max_running {
                return Err(format!(
                    "max_running ({}) strategies reached",
                    cfg.strategy.max_running
                ));
            }
        }
        Ok(())
    }

    pub fn setup_exchange(&self, mode: &str) -> Result<(), String> {
        let prof = mode.to_string();
        let (key, secret, ok) = self.creds.get(&prof);
        if !ok {
            return Err(format!("{} credentials not configured", prof));
        }
        let env = if mode == xt::DEMO {
            bn::demo()
        } else {
            bn::mainnet()
        };
        let c = Arc::new(bn::Client::new(env.clone(), &key, &secret));
        let syms: Arc<dyn eng::SymTable> = self.syms.clone();
        let g = self.eng.global();
        let ex: Arc<dyn eng::Exchange> = Arc::new(eng::BnExchange {
            c: c.clone(),
            syms,
            taker: g.taker_fee,
            label: mode.to_string(),
        });
        self.clients
            .lock()
            .unwrap()
            .insert(mode.to_string(), c.clone());
        self.eng.set_exchange(mode, ex);
        self.real_adapter_ok
            .lock()
            .unwrap()
            .insert(mode.to_string(), true);
        Ok(())
    }

    pub fn client(&self, mode: &str) -> Option<Arc<bn::Client>> {
        self.clients.lock().unwrap().get(mode).cloned()
    }

    /// Drop cached exchange adapter, API client and private user stream for a removed profile.
    pub fn teardown_exchange(&self, mode: &str) {
        self.clients.lock().unwrap().remove(mode);
        self.eng.clear_exchange(mode);
        self.real_adapter_ok.lock().unwrap().remove(mode);
        if let Some(stop) = self.stream_stops.lock().unwrap().remove(mode) {
            stop.store(true, Ordering::SeqCst);
        }
        self.streams.lock().unwrap().remove(mode);
    }

    pub fn user_stream_up(&self, mode: &str) -> bool {
        self.streams
            .lock()
            .unwrap()
            .get(mode)
            .map(|(c, _)| c.load(Ordering::SeqCst))
            .unwrap_or(false)
    }

    /// Starts (or safely replaces) the private user-data stream for `mode`. Any previous stream for
    /// the same mode is signalled to stop first, so `api set` with new credentials cannot leave an
    /// old authenticated stream (old listen key) running. Runs on a dedicated thread/runtime so it
    /// can be called from command handlers outside the daemon's async runtime.
    pub(crate) fn ensure_user_stream(&self, mode: &str) {
        let Some(c) = self.client(mode) else { return };
        let cfg = self.cfg.lock().unwrap().clone();
        let mut base = if mode == xt::DEMO {
            bn::demo().ws
        } else {
            bn::mainnet().ws
        };
        let mut routed = mode == xt::REAL;
        if mode == xt::DEMO && !cfg.market.demo_ws.is_empty() {
            base = demo_base(&cfg.market.demo_ws);
            routed = false;
        }
        let up = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        // stop a previous stream for this mode before installing the new one
        {
            let mut stops = self.stream_stops.lock().unwrap();
            if let Some(old) = stops.insert(mode.to_string(), stop.clone()) {
                old.store(true, Ordering::SeqCst);
            }
        }
        let up2 = up.clone();
        let eng = self.eng.clone();
        let mode_s = mode.to_string();
        let mut us = bn::UserStream::new(mode, c, &base, routed, self.log.clone());
        us.stop = stop;
        us.on_event = Some(Arc::new(move |ev: bn::UserEvent| {
            eng.on_user_event(&mode_s, ev);
        }));
        let eng2 = self.eng.clone();
        let mode_s2 = mode.to_string();
        let up3 = up2.clone();
        us.on_state = Some(Arc::new(move |is_up: bool| {
            up3.store(is_up, Ordering::SeqCst);
            if is_up {
                eng2.kick(&mode_s2);
            }
        }));
        self.streams
            .lock()
            .unwrap()
            .insert(mode.to_string(), (up, tokio::sync::Mutex::new(None)));
        let name = format!("user-stream-{}", mode.to_lowercase());
        let _ = std::thread::Builder::new().name(name).spawn(move || {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt.block_on(async move {
                    us.run().await;
                }),
                Err(e) => {
                    us.log.log(
                        3,
                        "could not start user stream runtime",
                        &[("stream", us.name.clone()), ("err", e.to_string())],
                    );
                }
            }
        });
    }

    pub async fn run(
        self: &Arc<App>,
        mut ctx: tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), String> {
        let unclean_start = self.db.kv_get("system", "running").as_deref() == Some("1");
        let _ = self.db.kv_set("system", "running", "1");
        let app = self.clone();
        let handler: ctl::Handler =
            Arc::new(move |cmd: &str, args: Option<&serde_json::Value>| app.handle(cmd, args));
        let srv = ctl::listen(&self.p.sock, &self.p.lock, handler, self.log.clone())?;
        self.log.log(
            1,
            "xemcore starting",
            &[
                ("version", xt::version().to_string()),
                ("arch", std::env::consts::ARCH.to_string()),
                ("socket", self.p.sock.clone()),
            ],
        );
        for m in [xt::DEMO, xt::REAL] {
            if self.client(m).is_some() {
                self.ensure_user_stream(m);
            }
        }
        // watch worker
        {
            let app = self.clone();
            let rx = self.watch_rx.lock().unwrap().take();
            if let Some(rx) = rx {
                std::thread::spawn(move || {
                    while let Ok((sym, on)) = rx.recv() {
                        let have = *app.watching.lock().unwrap().get(&sym).unwrap_or(&false);
                        let hub = app.hub.clone();
                        let result = sup::futures_block_on(async move {
                            if on && !have {
                                hub.watch(&format!("eng:{}", sym), &[sym.clone()])
                                    .await
                                    .map(|_| (sym.clone(), true))
                            } else if !on && have {
                                hub.unregister(&format!("eng:{}", sym));
                                Ok((sym.clone(), false))
                            } else {
                                Ok((sym.clone(), have))
                            }
                        });
                        if let Ok((s, v)) = result {
                            app.watching.lock().unwrap().insert(s, v);
                        }
                    }
                });
            }
        }
        self.hub.start();
        self.mon.start();
        // init symbols loop
        {
            let app = self.clone();
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    loop {
                        match app.syms.refresh(&app.rest).await {
                            Ok(()) => break,
                            Err(e) => {
                                app.log.log(
                                    2,
                                    "exchange info unavailable, retrying",
                                    &[("err", e)],
                                );
                                tokio::time::sleep(Duration::from_secs(10)).await;
                            }
                        }
                    }
                    let ws = app.cfg.lock().unwrap().watch_symbols.clone();
                    if !ws.is_empty() {
                        if let Err(e) = app.hub.watch("core", &ws).await {
                            app.log.log(2, "watch_symbols invalid", &[("err", e)]);
                        }
                    }
                    app.reconcile_all().await;
                    app.mgr.resume();
                });
            });
        }
        // flush loop
        {
            let eng = self.eng.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    eng.flush();
                }
            });
        }
        // reconcile loop (own thread + current-thread runtime: reconcile holds guards across awaits
        // like the Go code holds e.mu across phases - safe on a single-threaded runtime)
        {
            let app = self.clone();
            let kicks = self.eng.kick_rx.lock().unwrap().take();
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let base = Duration::from_secs(app.cfg.lock().unwrap().reconcile_sec.max(2) as u64);
                    let mut kicks = kicks;
                    loop {
                        tokio::select! {
                            m = async {
                                match kicks.as_mut() {
                                    Some(rx) => rx.recv().await.unwrap_or_default(),
                                    None => { tokio::time::sleep(Duration::from_secs(3600)).await; String::new() }
                                }
                            } => {
                                if !m.is_empty() {
                                    app.reconcile_mode(&m).await;
                                    if let Some(rx) = kicks.as_mut() {
                                        while rx.try_recv().is_ok() {}
                                    }
                                }
                            }
                            _ = tokio::time::sleep(base) => {
                                app.reconcile_all().await;
                            }
                        }
                    }
                });
            });
        }
        // web
        {
            let cfg = self.cfg.lock().unwrap().clone();
            if cfg.web.enabled {
                let app = self.clone();
                let mut secret = cfg.web.session_secret.clone();
                if cfg.web.username.is_empty() || cfg.web.password.is_empty() {
                    secret.clear();
                } else if secret.is_empty() {
                    // generate and persist a session secret so restarts keep valid cookies
                    if let Some(existing) = self.db.kv_get("web", "session_secret") {
                        secret = existing;
                    }
                    if secret.len() < 32 {
                        use rand::RngCore;
                        let mut b = [0u8; 32];
                        rand::thread_rng().fill_bytes(&mut b);
                        secret = hex::encode(b);
                        let _ = self.db.kv_set("web", "session_secret", &secret);
                    }
                }
                let auth_cfg = if secret.is_empty() {
                    None
                } else {
                    Some(web::AuthCfg {
                        username: cfg.web.username.clone(),
                        password: cfg.web.password.clone(),
                        secret: hex::decode(&secret)
                            .map(|_| secret.clone())
                            .unwrap_or_else(|_| hex::encode(secret.as_bytes())),
                        cookie_name: cfg.web.cookie_name.clone(),
                        session_ttl: cfg.web.session_ttl,
                    })
                };
                let srv = Arc::new(web::Server {
                    addr: cfg.web.bind.clone(),
                    allow: cfg.web.allow_ips.clone(),
                    snapshot: Arc::new({
                        let a = app.clone();
                        move || a.snapshot()
                    }),
                    live: Some(Arc::new({
                        let a = app.clone();
                        move || {
                            let mut v = a.snapshot();
                            if let Some(o) = v.as_object_mut() {
                                o.remove("backtests");
                                o.remove("backtests_total");
                            }
                            v
                        }
                    })),
                    history: Some(Arc::new({
                        let a = app.clone();
                        move |path, q| a.history(path, q)
                    })),
                    api: Some(Arc::new({
                        let a = app.clone();
                        move |path, q| a.web_api(path, q)
                    })),
                    act: Some(Arc::new({
                        let a = app.clone();
                        move |path, body| a.web_alert_action(path, body)
                    })),
                    auth: auth_cfg,
                    log: self.log.clone(),
                    stop: Arc::new(AtomicBool::new(false)),
                });
                match web::start(&srv) {
                    Ok(()) => {
                        self.log
                            .log(1, "dashboard listening", &[("addr", cfg.web.bind.clone())]);
                        *self.web.lock().unwrap() = Some(srv);
                    }
                    Err(e) => {
                        *self.web_err.lock().unwrap() = e.clone();
                        self.log.log(3, "dashboard disabled", &[("err", e)]);
                    }
                }
            }
        }
        // Telegram bot (optional): alerts for signals / TP-SL / market prices / system / errors.
        {
            let tgc = self.cfg.lock().unwrap().telegram.clone();
            if tgc.enabled && !tgc.token.is_empty() {
                let app_q = self.clone();
                let query: crate::tg::QueryFn = Arc::new(move |what: &str| app_q.tg_query(what));
                let bot = crate::tg::Bot::new(tgc.clone(), self.log.clone(), query);
                *self.tg_bot.lock().unwrap() = Some(bot.clone());
                let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<(String, String)>();
                *self.tg_tx.lock().unwrap() = Some(tx.clone());
                // Global notifier for background components (API client, market hub, user stream,
                // strategy manager). No-op when Telegram is disabled.
                {
                    let tx_n = tx.clone();
                    crate::tg::set_notifier(Some(Arc::new(move |cat: &str, msg: &str| {
                        let _ = tx_n.send((cat.to_string(), msg.to_string()));
                    })));
                }
                // background watcher: forwards new engine audit entries to the bot channel
                let eng_w = self.eng.clone();
                let tx_w = tx.clone();
                let stop_w = bot.stop.clone();
                std::thread::spawn(move || {
                    // start after existing history so old audit entries are not replayed as alerts
                    let mut seen = eng_w.audit_since(0).0;
                    loop {
                        if stop_w.load(Ordering::SeqCst) {
                            return;
                        }
                        let (total, evs) = eng_w.audit_since(seen);
                        for v in &evs {
                            if let Some((cat, msg)) = crate::tg::format_audit_alert_cat(v) {
                                let _ = tx_w.send((cat.to_string(), msg));
                            }
                        }
                        seen = total;
                        std::thread::sleep(std::time::Duration::from_millis(500));
                    }
                });
                // market price-alert watcher: checks live hub prices against user levels and
                // removes triggered alerts persistently.
                let app_w = self.clone();
                let tx_m = tx.clone();
                let stop_m = bot.stop.clone();
                std::thread::spawn(move || loop {
                    if stop_m.load(Ordering::SeqCst) {
                        return;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(500));
                    if stop_m.load(Ordering::SeqCst) {
                        return;
                    }
                    for (a, last) in app_w.check_market_alerts() {
                        let _ = tx_m.send(("market".into(), a.trigger_message(last)));
                    }
                });
                let bot_run = bot.clone();
                tokio::spawn(async move {
                    bot_run.run(rx).await;
                });
                // Startup / reboot / unclean-shutdown notification.
                let mon = self.mon.get();
                let note = if unclean_start {
                    "restarted after unclean shutdown/reboot"
                } else {
                    "started"
                };
                let startup_msg = {
                    let we = self.web_err.lock().unwrap().clone();
                    format!(
                        "[SYSTEM] xemcore {} {} on {} ({} {}), host uptime {}s{}",
                        xt::version(),
                        note,
                        mon.hostname,
                        mon.os,
                        mon.arch,
                        mon.uptime_sec,
                        if we.is_empty() {
                            String::new()
                        } else {
                            format!(", dashboard disabled: {}", we)
                        }
                    )
                };
                let bot_start = bot.clone();
                tokio::spawn(async move {
                    let _ = tokio::time::timeout(
                        Duration::from_secs(5),
                        bot_start.alert_category("system", &startup_msg),
                    )
                    .await;
                });
            }
        }
        // wait for shutdown signal
        loop {
            if *ctx.borrow() {
                break;
            }
            if ctx.changed().await.is_err() {
                break;
            }
        }
        self.log.log(1, "shutting down (positions stay protected: SIMULATED by restart recovery, DEMO/REAL by exchange-native orders)", &[]);
        let _ = self.db.kv_set("system", "running", "0");
        if let Some(bot) = self.tg_bot.lock().unwrap().clone() {
            let mon = self.mon.get();
            let msg = format!(
                "[SYSTEM] xemcore shutting down on {} ({}), host uptime {}s",
                mon.hostname, mon.arch, mon.uptime_sec
            );
            let _ =
                tokio::time::timeout(Duration::from_secs(3), bot.alert_category("system", &msg))
                    .await;
            bot.stop.store(true, Ordering::SeqCst);
        }
        crate::tg::set_notifier(None);
        if let Some(w) = self.web.lock().unwrap().take() {
            w.stop.store(true, Ordering::SeqCst);
        }
        self.mgr.stop_all();
        self.eng.flush();
        self.eng.stop_pump();
        let _ = self.db.backup(&self.p.backups, 7);
        srv.close();
        let _ = self.db.checkpoint();
        Ok(())
    }

    async fn reconcile_mode(&self, m: &str) {
        // Reconcile whenever an adapter exists: the exchange wallet/positions snapshot must be
        // refreshed even before any strategy account exists in that mode (otherwise the dashboard
        // portfolio shows a zero wallet after entering credentials).
        if !self.eng.has_exchange(m) {
            return;
        }
        let r = self.eng.reconcile(m).await;
        // Persist an equity point for the standalone exchange API account (read directly from the
        // API key, not from strategy accounts) so its overview chart has history.
        if r.is_ok() {
            let (w, _av) = self.eng.exchange_balance(m);
            let pos_upnl: f64 = self.eng.position_views(m, "").iter().map(|p| p.upnl).sum();
            let _ = self
                .db
                .insert_equity(&format!("EXCHANGE:{}", m), xt::now_ms(), w + pos_upnl);
        }
        if let Err(e) = r {
            let last = *self.last_err.lock().unwrap().get(m).unwrap_or(&0);
            self.last_err
                .lock()
                .unwrap()
                .insert(m.to_string(), xt::now_ms());
            if xt::now_ms() - last > 60000 {
                crate::tg::notify("errors", &format!("[RECONCILE] {} failed: {}", m, e));
                self.log.log(
                    2,
                    "reconcile failed",
                    &[("mode", m.to_string()), ("err", e)],
                );
            }
        }
    }
    async fn reconcile_all(&self) {
        self.reconcile_mode(xt::DEMO).await;
        self.reconcile_mode(xt::REAL).await;
    }

    // ---------------- market price alerts (persisted in SQLite kv) ----------------

    pub fn market_alerts(&self) -> Vec<crate::tg::PriceAlert> {
        self.db
            .kv_get("tg", "market_alerts")
            .and_then(|s| serde_json::from_str::<Vec<crate::tg::PriceAlert>>(&s).ok())
            .unwrap_or_default()
    }

    fn save_market_alerts(&self, als: &[crate::tg::PriceAlert]) -> Result<(), String> {
        let s = serde_json::to_string(als).map_err(|e| e.to_string())?;
        self.db
            .kv_set("tg", "market_alerts", &s)
            .map_err(|e| e.to_string())
    }

    pub fn add_market_alert(
        &self,
        symbol: &str,
        dir: &str,
        price: f64,
        note: &str,
    ) -> Result<crate::tg::PriceAlert, String> {
        let _g = self.alert_lock.lock().unwrap();
        let sym = crate::tg::normalize_symbol(symbol)
            .ok_or_else(|| "invalid symbol (use e.g. BTCUSDT)".to_string())?;
        let dir = crate::tg::normalize_dir(dir)
            .ok_or_else(|| "direction must be above or below".to_string())?;
        if !(price > 0.0 && price.is_finite()) {
            return Err("price must be positive and finite".into());
        }
        let mut als = self.market_alerts();
        if als.len() >= 100 {
            return Err("too many market alerts (max 100); remove some first".into());
        }
        if let Some(e) = als
            .iter()
            .find(|a| a.symbol == sym && a.dir == dir && (a.price - price).abs() < 1e-12)
        {
            return Err(format!("alert already exists: {}", e.describe()));
        }
        let a = crate::tg::PriceAlert {
            id: xt::new_id("a"),
            symbol: sym,
            dir,
            price,
            created: xt::now_ms(),
            note: note.trim().chars().take(200).collect(),
        };
        als.push(a.clone());
        self.save_market_alerts(&als)?;
        Ok(a)
    }

    /// Removes by alert id, or all alerts for a symbol, or all alerts (`all`).
    pub fn remove_market_alert(&self, key: &str) -> Result<usize, String> {
        let _g = self.alert_lock.lock().unwrap();
        let k = key.trim();
        if k.is_empty() {
            return Err("usage: /unalert ID|SYMBOL|all".into());
        }
        let mut als = self.market_alerts();
        let before = als.len();
        if k.eq_ignore_ascii_case("all") {
            als.clear();
        } else if als.iter().any(|a| a.id.eq_ignore_ascii_case(k)) {
            als.retain(|a| !a.id.eq_ignore_ascii_case(k));
        } else if let Some(sym) = crate::tg::normalize_symbol(k) {
            als.retain(|a| a.symbol != sym);
        }
        let removed = before - als.len();
        if removed == 0 {
            return Err(format!("no market alert matches {:?}", k));
        }
        self.save_market_alerts(&als)?;
        Ok(removed)
    }

    /// Equity snapshot per trading mode plus the 24-hour percentage change, without any grand
    /// total (each mode is reported independently for Telegram `/saldo`).
    pub fn mode_balances(&self) -> Vec<(String, Option<f64>, Option<f64>)> {
        let now = xt::now_ms();
        let since = now - 86_400_000;
        let views = self.eng.views();
        let mut out: Vec<(String, Option<f64>, Option<f64>)> = Vec::new();
        for mode in [xt::REAL, xt::SIM, xt::DEMO] {
            let accts: Vec<_> = views.iter().filter(|a| a.mode == mode).collect();
            let (equity, base) = if !accts.is_empty() {
                let eq: f64 = accts.iter().map(|a| a.equity).sum();
                let mut base: Option<f64> = Some(0.0);
                for a in &accts {
                    match self.db.equity_at(&a.id, since) {
                        Some(p) if p[1] > 0.0 => {
                            base = base.map(|b| b + p[1]);
                        }
                        _ => {
                            base = None;
                            break;
                        }
                    }
                }
                (Some(eq), base)
            } else {
                let (w, _av) = self.eng.exchange_balance(mode);
                let pos_upnl: f64 = self
                    .eng
                    .position_views(mode, "")
                    .iter()
                    .map(|p| p.upnl)
                    .sum();
                if self.eng.has_exchange(mode) || w > 0.0 {
                    let eq = w + pos_upnl;
                    let base = self
                        .db
                        .equity_at(&format!("EXCHANGE:{}", mode), since)
                        .map(|p| p[1])
                        .filter(|v| *v > 0.0);
                    (Some(eq), base)
                } else {
                    (None, None)
                }
            };
            // Only show modes that actually exist in this xemcore instance, so Telegram always
            // matches the live engine data (no phantom REAL/DEMO accounts from old databases).
            if equity.is_none() {
                continue;
            }
            let pct = match (equity, base) {
                (Some(e), Some(b)) if b > 0.0 => Some((e - b) / b * 100.0),
                _ => None,
            };
            out.push((mode.to_string(), equity, pct));
        }
        out
    }

    /// Checks configured alerts against live hub prices; triggered alerts are returned with the
    /// observed price and removed persistently (one-shot).
    pub fn check_market_alerts(&self) -> Vec<(crate::tg::PriceAlert, f64)> {
        let _g = self.alert_lock.lock().unwrap();
        let als = self.market_alerts();
        if als.is_empty() {
            return Vec::new();
        }
        let mut trig: Vec<(crate::tg::PriceAlert, f64)> = Vec::new();
        for a in &als {
            let (last, _, _, ok) = self.hub.price(&a.symbol);
            if ok && last > 0.0 && a.triggered(last) {
                trig.push((a.clone(), last));
            }
        }
        if !trig.is_empty() {
            let keep: Vec<crate::tg::PriceAlert> = als
                .into_iter()
                .filter(|a| !trig.iter().any(|(t, _)| t.id == a.id))
                .collect();
            if let Err(e) = self.save_market_alerts(&keep) {
                self.log.log(
                    2,
                    "could not persist triggered market alert removal",
                    &[("err", e)],
                );
            }
        }
        trig
    }

    /// Web dashboard mutation endpoints for market price alerts (right-click menu).
    pub fn web_alert_action(
        &self,
        path: &str,
        body: &str,
    ) -> Result<serde_json::Value, (u16, String)> {
        let v: serde_json::Value = serde_json::from_str(if body.trim().is_empty() { "{}" } else { body })
            .map_err(|e| (400u16, format!("invalid JSON body: {}", e)))?;
        let s = |k: &str| v.get(k).and_then(|x| x.as_str()).unwrap_or("").trim().to_string();
        match path {
            "/api/alert" => {
                let sym = s("symbol");
                let dir = s("dir");
                let note = s("note");
                let price = v.get("price").and_then(|x| x.as_f64()).unwrap_or(0.0);
                match self.add_market_alert(&sym, &dir, price, &note) {
                    Ok(a) => Ok(serde_json::json!({"ok": true, "alert": a, "alerts": self.market_alerts()})),
                    Err(e) => Err((400u16, e)),
                }
            }
            "/api/alert/remove" => {
                let id = s("id");
                let sym = s("symbol");
                let key = if !id.is_empty() { id } else { sym };
                match self.remove_market_alert(&key) {
                    Ok(n) => Ok(serde_json::json!({"ok": true, "removed": n, "alerts": self.market_alerts()})),
                    Err(e) => Err((400u16, e)),
                }
            }
            _ => Err((404u16, "unknown alert action".into())),
        }
    }

    /// Builds read-only Telegram command replies from current engine/dashboard data.
    pub fn tg_query(&self, what: &str) -> String {
        use crate::tg::{fmt_duration_ms, fmt_pct, fmt_price, fmt_signed_usdt, fmt_usdt, now_wib};
        let snap = self.snapshot();
        let f = |v: &serde_json::Value, k: &str| v.get(k).and_then(|x| x.as_f64()).unwrap_or(0.0);
        let s = |v: &serde_json::Value, k: &str| -> String {
            v.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string()
        };
        match what.trim() {
            "balance" => {
                let rows = self.mode_balances();
                if rows.is_empty() {
                    return format!(
                        "💰 BALANCE\n\nNo active accounts / balances yet.\nUpdated: {}",
                        now_wib()
                    );
                }
                let mut out = String::from("💰 BALANCE\n\n");
                for (mode, eq, pct) in rows {
                    out.push_str(&crate::tg::format_balance_line(&mode, eq, pct));
                    out.push('\n');
                }
                out.push_str(&format!("Updated: {}", now_wib()));
                out
            }
            "positions" => {
                let ps: Vec<serde_json::Value> = self
                    .eng
                    .position_views("", "")
                    .into_iter()
                    .filter_map(|p| serde_json::to_value(p).ok())
                    .collect();
                if ps.is_empty() {
                    return "📈 OPEN POSITIONS\n\nNo open positions.".into();
                }
                let mut out = format!("📈 OPEN POSITIONS ({})\n", ps.len());
                let mut total_upnl = 0.0;
                for (i, p) in ps.iter().enumerate() {
                    let side = s(p, "side");
                    let dir = if side.eq_ignore_ascii_case("SHORT") {
                        -1.0
                    } else {
                        1.0
                    };
                    let entry = f(p, "entry");
                    let mark = f(p, "mark");
                    let qty = f(p, "qty");
                    let lev = p.get("leverage").and_then(|x| x.as_i64()).unwrap_or(0);
                    let sl = f(p, "sl");
                    let tp = f(p, "tp");
                    let upnl = f(p, "upnl");
                    let upnl_pct = f(p, "upnl_pct");
                    let margin = if f(p, "margin") > 0.0 {
                        f(p, "margin")
                    } else if lev > 0 && entry > 0.0 {
                        qty * entry / lev as f64
                    } else {
                        0.0
                    };
                    let move_pct = if entry > 0.0 && mark > 0.0 {
                        Some((mark - entry) / entry * 100.0 * dir)
                    } else {
                        None
                    };
                    total_upnl += upnl;
                    out.push_str(&format!(
                        "\n{}) {} · {} {}x\n   Account: {} · {}\n   Entry  : {}  ({})\n   Mark   : {}  ({})\n   PnL    : {} USDT  ({})\n   Margin : {} USDT\n   SL / TP: {} / {}\n   Age    : {}\n",
                        i + 1,
                        s(p, "symbol"),
                        if side.is_empty() { "?" } else { &side },
                        lev,
                        s(p, "strategy"),
                        s(p, "mode"),
                        fmt_price(entry),
                        if qty > 0.0 {
                            format!("qty {}", fmt_price(qty))
                        } else {
                            "qty ?".into()
                        },
                        fmt_price(mark),
                        fmt_pct(move_pct),
                        fmt_signed_usdt(upnl),
                        fmt_pct(Some(upnl_pct)),
                        fmt_usdt(margin),
                        if sl > 0.0 { fmt_price(sl) } else { "—".into() },
                        if tp > 0.0 { fmt_price(tp) } else { "—".into() },
                        fmt_duration_ms(p.get("duration_ms").and_then(|x| x.as_i64()).unwrap_or(0)),
                    ));
                }
                out.push_str(&format!(
                    "\nTotal Floating: {} USDT",
                    fmt_signed_usdt(total_upnl)
                ));
                out
            }
            "pending" => {
                let os: Vec<serde_json::Value> = self
                    .eng
                    .order_views("", "")
                    .into_iter()
                    .filter_map(|o| serde_json::to_value(o).ok())
                    .collect();
                if os.is_empty() {
                    return "⏳ PENDING ORDERS\n\nNo pending orders.".into();
                }
                let mut out = format!("⏳ PENDING ORDERS ({})\n", os.len());
                for (i, o) in os.iter().enumerate() {
                    let sl = f(o, "sl");
                    let tp = f(o, "tp");
                    let created = o.get("created").and_then(|x| x.as_i64()).unwrap_or(0);
                    let age = if created > 0 {
                        fmt_duration_ms(xt::now_ms() - created)
                    } else {
                        "—".into()
                    };
                    out.push_str(&format!(
                        "\n{}) {} · {} {}\n   Account: {}\n   Price  : {}\n   Qty    : {}\n   SL / TP: {} / {}\n   Status : {}\n   Age    : {}\n",
                        i + 1,
                        s(o, "symbol"),
                        s(o, "side"),
                        s(o, "typ"),
                        s(o, "acct"),
                        fmt_price(f(o, "price")),
                        fmt_price(f(o, "qty")),
                        if sl > 0.0 { fmt_price(sl) } else { "—".into() },
                        if tp > 0.0 { fmt_price(tp) } else { "—".into() },
                        s(o, "status"),
                        age,
                    ));
                    let cr = s(o, "cancel_reason");
                    if !cr.is_empty() {
                        out.push_str(&format!("   Reason : {}\n", cr));
                    }
                }
                out
            }
            "signals" => {
                let mut msgs: Vec<String> = Vec::new();
                for v in self.eng.audit_events().iter().rev() {
                    if let Some(m) = crate::tg::format_audit_alert(v) {
                        msgs.push(m);
                        if msgs.len() >= 10 {
                            break;
                        }
                    }
                }
                if msgs.is_empty() {
                    return "🔔 LATEST SIGNALS\n\nNo signals / alerts yet.".into();
                }
                format!(
                    "🔔 LATEST SIGNALS ({})\n\n{}",
                    msgs.len(),
                    msgs.join("\n\n")
                )
            }
            "alerts" => {
                let als = self.market_alerts();
                if als.is_empty() {
                    "🔔 MARKET ALERTS\n\nNo market alerts yet.\nUse: /alert SYMBOL above|below PRICE"
                        .into()
                } else {
                    let mut out = format!("🔔 MARKET ALERTS ({})\n", als.len());
                    for a in &als {
                        let (last, _, _, ok) = self.hub.price(&a.symbol);
                        let px = if ok && last > 0.0 {
                            crate::tg::fmt_price(last)
                        } else {
                            "n/a".into()
                        };
                        out.push_str(&format!("\n{}\n  Last : {}\n", a.describe(), px));
                    }
                    out.trim_end().to_string()
                }
            }
            "alert" => {
                "Usage: /alert SYMBOL above|below PRICE\nExample: /alert BTCUSDT above 100000"
                    .into()
            }
            w if w.starts_with("alert ") => {
                let args = w[6..].trim();
                match crate::tg::parse_alert_command(args) {
                    Ok((sym, dir, price)) => match self.add_market_alert(&sym, &dir, price, "") {
                        Ok(a) => format!(
                            "Market alert set: {}\nTriggers when the last price is {} {} and appears on the web chart.",
                            a.describe(),
                            a.dir,
                            crate::tg::fmt_price(a.price)
                        ),
                        Err(e) => format!("Failed to set alert: {}", e),
                    },
                    Err(e) => format!("{}\nUsage: /alert SYMBOL above|below PRICE", e),
                }
            }
            "unalert" => "Usage: /unalert ID|SYMBOL|all".into(),
            w if w.starts_with("unalert ") => {
                let key = w[8..].trim();
                match self.remove_market_alert(key) {
                    Ok(n) => format!("Removed {} market alert(s).", n),
                    Err(e) => e,
                }
            }
            _ => {
                let sv = snap.get("server").cloned().unwrap_or_default();
                let mk = snap.get("market").cloned().unwrap_or_default();
                let flags = snap.get("flags").cloned().unwrap_or_default();
                let mut out = String::from("⚙️ XEMCORE STATUS\n\n");
                out.push_str(&format!(
                    "Version : {}\nUptime  : {}\nHost    : {} · {}\nTime    : {}\n",
                    s(&sv, "version"),
                    fmt_duration_ms(
                        sv.get("uptime_sec").and_then(|x| x.as_i64()).unwrap_or(0) * 1000
                    ),
                    s(&sv, "hostname"),
                    s(&sv, "arch"),
                    now_wib()
                ));
                let mode = if flags
                    .get("sim_only")
                    .and_then(|x| x.as_bool())
                    .unwrap_or(false)
                {
                    "SIMULATED ONLY"
                } else if flags
                    .get("real_only")
                    .and_then(|x| x.as_bool())
                    .unwrap_or(false)
                {
                    "REAL ONLY"
                } else {
                    "ALL MODES"
                };
                out.push_str(&format!(
                    "Mode    : {}\nKill    : {} · REAL armed: {}\n",
                    mode,
                    if flags.get("kill").and_then(|x| x.as_bool()).unwrap_or(false) {
                        "ACTIVE"
                    } else {
                        "off"
                    },
                    if flags
                        .get("real_armed")
                        .and_then(|x| x.as_bool())
                        .unwrap_or(false)
                    {
                        "yes"
                    } else {
                        "no"
                    }
                ));
                if let Some(ss) = snap.get("strategies").and_then(|x| x.as_array()) {
                    out.push_str("\nSTRATEGIES:\n");
                    if ss.is_empty() {
                        out.push_str("  (none)\n");
                    }
                    for st in ss {
                        out.push_str(&format!(
                            "  {} ({}) : {}\n",
                            s(st, "name"),
                            s(st, "mode"),
                            s(st, "state")
                        ));
                    }
                }
                let ws_parts: Vec<String> = mk
                    .get("ws")
                    .and_then(|x| x.as_array())
                    .map(|arr| {
                        arr.iter()
                            .map(|w| {
                                format!(
                                    "{}={}",
                                    s(w, "name"),
                                    if w.get("connected")
                                        .and_then(|x| x.as_bool())
                                        .unwrap_or(false)
                                    {
                                        "connected"
                                    } else {
                                        "DOWN"
                                    }
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                out.push_str(&format!(
                    "\nMARKET:\n  WebSocket : {}\n  Fallback  : {}\n",
                    if ws_parts.is_empty() {
                        "—".into()
                    } else {
                        ws_parts.join(" ")
                    },
                    if mk
                        .get("rest_fallback_active")
                        .and_then(|x| x.as_bool())
                        .unwrap_or(false)
                    {
                        "active"
                    } else {
                        "inactive"
                    }
                ));
                if let Some(ps) = snap.get("prices").and_then(|x| x.as_array()) {
                    for p in ps.iter().take(5) {
                        let last = f(p, "last");
                        let mark = f(p, "mark");
                        out.push_str(&format!(
                            "  {} : {} (mark {})\n",
                            s(p, "symbol"),
                            fmt_price(if last > 0.0 { last } else { mark }),
                            fmt_price(mark)
                        ));
                    }
                }
                out.trim_end().to_string()
            }
        }
    }

    pub fn snapshot(&self) -> serde_json::Value {
        let cfg = self.cfg.lock().unwrap().clone();
        let sim_only = cfg.trading_simulated_only;
        let web = cfg.web.clone();
        let label = cfg.server_label.clone();
        let shows_mode = |mode: &str| -> bool {
            if sim_only {
                mode == xt::SIM
            } else {
                web.shows_mode(mode)
            }
        };
        let mon = self.mon.get();
        let now = xt::now_ms();
        let mut prices: Vec<serde_json::Value> = Vec::new();
        for s in self.hub.states() {
            let recv = s.last_recv.max(s.mark_recv).max(s.book_recv);
            let age = if recv > 0 { now - recv } else { -1 };
            let ag = |t: i64| if t <= 0 { -1 } else { now - t };
            prices.push(serde_json::json!({
                "symbol": s.symbol, "last": s.last, "mark": s.mark, "bid": s.bid, "ask": s.ask, "funding": s.funding,
                "age_ms": age, "last_age_ms": ag(s.last_recv), "mark_age_ms": ag(s.mark_recv), "book_age_ms": ag(s.book_recv),
            }));
            if prices.len() >= 60 {
                break;
            }
        }
        let mut pos = self.eng.position_views("", "");
        let mut accts = self.eng.views();
        let mut strategies = self.mgr.statuses();
        let mut orders = self.eng.order_views("", "");
        if web.hide_real || web.real_only || sim_only {
            pos.retain(|p| shows_mode(&p.mode));
            accts.retain(|a| shows_mode(&a.mode));
            strategies.retain(|s| shows_mode(&s.mode));
            let allowed: std::collections::BTreeSet<String> =
                accts.iter().map(|a| a.id.clone()).collect();
            orders.retain(|o| allowed.contains(&o.acct));
        }
        let audit: Vec<serde_json::Value> = self
            .eng
            .audit_events()
            .into_iter()
            .filter(|v| {
                if !(web.hide_real || web.real_only || sim_only) {
                    return true;
                }
                let acct = v.get("acct").and_then(|x| x.as_str()).unwrap_or("");
                accts.iter().any(|a| a.id == acct)
            })
            .collect();
        let mut ex = serde_json::Map::new();
        for m in [xt::DEMO, xt::REAL] {
            if !shows_mode(m) {
                continue;
            }
            if self.eng.has_exchange(m) {
                let (w, av) = self.eng.exchange_balance(m);
                ex.insert(
                    m.to_string(),
                    serde_json::json!({"wallet": w, "available": av}),
                );
            }
        }
        let (backtests, bt_total) = if !web.real_only {
            self.snapshot_backtests()
        } else {
            (serde_json::json!([]), 0)
        };
        let snap = serde_json::json!({
            "now": now,
            "server": {
                "label": label, "hostname": mon.hostname, "os": mon.os, "arch": mon.arch, "cpus": mon.cpus, "cpu_pct": mon.cpu_pct,
                "mem_total_mb": mon.mem_total_mb, "mem_used_mb": mon.mem_used_mb, "disk_total_gb": mon.disk_total_gb, "disk_free_gb": mon.disk_free_gb,
                "uptime_sec": mon.uptime_sec, "version": xt::version(), "core_rss_mb": mon.proc_rss_mb, "load1": mon.load1,
            },
            "market": self.hub.status(),
            "persistence": self.eng.db_status(),
            "prices": prices,
            "strategies": strategies,
            "positions": pos,
            "orders": orders,
            "audit": audit,
            "market_alerts": self.market_alerts(),
            "accounts": accts,
            "exchange": ex,
            "backtests": backtests,
            "backtests_total": bt_total,
            "flags": {"real_armed": self.eng.armed() && shows_mode(xt::REAL), "kill": self.eng.killed(), "hide_real": !shows_mode(xt::REAL), "real_only": web.real_only && !sim_only, "sim_only": sim_only},
        });
        *self.snap.lock().unwrap() = Some((snap.clone(), now));
        snap
    }

    fn snapshot_backtests(&self) -> (serde_json::Value, i64) {
        let (act, _, _) = self.bt.list_page(&store::BTQuery {
            active: true,
            limit: 50,
            ..Default::default()
        });
        let (recent, total, _) = self.bt.list_page(&store::BTQuery {
            limit: 25,
            ..Default::default()
        });
        let mut seen = std::collections::BTreeSet::new();
        let mut out: Vec<bt::JobView> = Vec::new();
        for v in act.into_iter().chain(recent) {
            if seen.insert(v.id.clone()) {
                out.push(v);
            }
        }
        (
            serde_json::to_value(out).unwrap_or(serde_json::Value::Null),
            total,
        )
    }

    /// Fetches standalone account overviews directly from the exchange using the configured API
    /// key for each enabled mode (DEMO / REAL). These are independent of strategy engine accounts:
    /// balance, positions, open orders, income (realized PnL / fees / funding) and execution
    /// history are queried over the official REST endpoints. Results are cached briefly so the
    /// dashboard polling does not hammer the exchange.
    pub fn exchange_overview_accounts(&self, real_only: bool) -> Vec<serde_json::Value> {
        let now = xt::now_ms();
        {
            let g = self.ex_overview_cache.lock().unwrap();
            if let Some((t, v)) = g.as_ref() {
                if now - *t < 3000 {
                    return v
                        .iter()
                        .filter(|a| {
                            !real_only || a.get("mode").and_then(|x| x.as_str()) == Some(xt::REAL)
                        })
                        .cloned()
                        .collect();
                }
            }
        }
        use crate::eng::Exchange;
        let mut out: Vec<serde_json::Value> = Vec::new();
        for mode in [xt::DEMO, xt::REAL] {
            if real_only && mode != xt::REAL {
                continue;
            }
            if !self.eng.has_exchange(mode) || !self.creds.configured(mode) {
                continue;
            }
            let Some(ex) = self.eng.exchange(mode) else {
                continue;
            };
            let client = self.client(mode);
            let watch = self.cfg.lock().unwrap().watch_symbols.clone();
            let fetched = sup::futures_block_on(async {
                let bal = ex.balance().await;
                let pos = ex.positions().await;
                let open_orders = ex.open_orders("").await;
                let mut income: Vec<bn::IncomeRec> = Vec::new();
                if let Some(c) = &client {
                    if let Ok(v) = c.income("", "", 0, 0).await {
                        income = v;
                    }
                }
                let mut syms: std::collections::BTreeSet<String> = watch.iter().cloned().collect();
                if let Ok(ps) = &pos {
                    for p in ps.keys() {
                        syms.insert(p.clone());
                    }
                }
                let mut fills: Vec<(String, bn::UserTrade)> = Vec::new();
                if let Some(c) = &client {
                    for s in syms.iter().take(30) {
                        if let Ok(v) = c.user_trades(s, 0).await {
                            for t in v {
                                fills.push((s.clone(), t));
                            }
                        }
                    }
                }
                (bal, pos, open_orders, income, fills)
            });
            let (bal, pos, open_orders, income, fills) = fetched;
            let (wallet, avail, bal_err) = match bal {
                Ok((w, a)) => (w, a, String::new()),
                Err(e) => (0.0, 0.0, e.to_string()),
            };
            let positions_map = pos.unwrap_or_default();
            let mut positions: Vec<serde_json::Value> = Vec::new();
            let mut upnl_sum = 0.0f64;
            for (sym, p) in positions_map.iter() {
                let long = p.amt > 0.0;
                let qty = p.amt.abs();
                if qty <= 0.0 {
                    continue;
                }
                let dir = if long { 1.0 } else { -1.0 };
                let upnl = if p.mark > 0.0 {
                    (p.mark - p.entry) * qty * dir
                } else {
                    0.0
                };
                let margin = if p.margin > 0.0 {
                    p.margin
                } else if p.lev > 0 {
                    qty * p.entry / p.lev as f64
                } else {
                    0.0
                };
                let upnl_pct = if margin > 0.0 {
                    upnl / margin * 100.0
                } else {
                    0.0
                };
                upnl_sum += upnl;
                positions.push(serde_json::json!({
                    "acct": format!("EXCHANGE:{}", mode),
                    "strategy": "exchange-api",
                    "mode": mode,
                    "symbol": sym,
                    "side": if long { "LONG" } else { "SHORT" },
                    "qty": qty,
                    "entry": p.entry,
                    "mark": p.mark,
                    "sl": 0.0,
                    "tp": 0.0,
                    "leverage": p.lev,
                    "lev": p.lev,
                    "margin": margin,
                    "upnl": upnl,
                    "upnl_pct": upnl_pct,
                    "duration_ms": 0,
                    "accounting": xt::ACCOUNTING_EXACT,
                    "price_age_ms": -1,
                    "notice": if bal_err.is_empty() { "" } else { bal_err.as_str() },
                }));
            }
            let mut open_rows: Vec<serde_json::Value> = Vec::new();
            if let Ok(oo) = open_orders {
                for o in oo.iter() {
                    if o.terminal() {
                        continue;
                    }
                    open_rows.push(serde_json::json!({
                        "id": o.cid, "exch_id": o.exch_id, "acct": format!("EXCHANGE:{}", mode),
                        "symbol": o.symbol, "side": o.side, "type": o.status,
                        "typ": "LIMIT", "price": o.price, "qty": o.orig_qty,
                        "exec_qty": o.exec_qty, "avg_px": o.avg_price,
                        "status": o.status, "created": now, "cancel_reason": "",
                        "reason": "exchange open order",
                    }));
                }
            }
            // Income breakdown (exact exchange figures).
            let (mut realized, mut fees, mut funding) = (0.0f64, 0.0f64, 0.0f64);
            for r in &income {
                let t = r.typ.to_ascii_uppercase();
                if t == "REALIZED_PNL" {
                    realized += r.amount;
                } else if t == "COMMISSION" || t == "COMMISSION_REBATE" || t == "API_REBATE" {
                    // commission income is negative; rebates positive -> fees cost is -amount
                    fees -= r.amount;
                } else if t.contains("FUNDING") {
                    funding += r.amount;
                }
            }
            // Execution history -> trade rows (per fill; exact commission and realized PnL).
            let mut trade_rows: Vec<serde_json::Value> = Vec::new();
            let mut daily: std::collections::BTreeMap<i64, (i64, i64, i64, f64, f64)> =
                std::collections::BTreeMap::new();
            let (mut wins, mut losses, mut fees_from_fills) = (0i64, 0i64, 0.0f64);
            for (fill_sym, t) in &fills {
                let quote = xt::quote_asset(fill_sym);
                let asset_ok = t.fee_asset.is_empty()
                    || quote.is_empty()
                    || t.fee_asset.eq_ignore_ascii_case(&quote);
                let fee = if asset_ok { t.fee } else { 0.0 };
                if asset_ok {
                    fees_from_fills += t.fee;
                }
                let net = t.pnl - fee;
                let basis = if asset_ok {
                    xt::ACCOUNTING_EXACT
                } else {
                    xt::ACCOUNTING_ESTIMATED
                };
                if t.pnl > 0.0 {
                    wins += 1;
                } else if t.pnl < 0.0 {
                    losses += 1;
                }
                let row = serde_json::json!({
                    "closed": t.time, "opened": t.time, "sym": fill_sym,
                    "side": if t.side.eq_ignore_ascii_case("BUY") { "LONG" } else { "SHORT" },
                    "entry": t.price, "exit": t.price, "net": net, "pnl": t.pnl,
                    "fees": fee, "funding": 0.0, "qty": t.qty, "lev": 0,
                    "tf": "", "acct": basis, "exit_reason": "exchange fill",
                    "account": format!("EXCHANGE:{}", mode), "account_mode": mode,
                    "fee_asset": t.fee_asset,
                });
                trade_rows.push(row);
                if t.time > 0 {
                    let day = (t.time / 86_400_000) * 86_400_000;
                    let e = daily.entry(day).or_insert((0, 0, 0, 0.0, 0.0));
                    e.0 += 1;
                    if net > 0.0 {
                        e.1 += 1;
                    } else if net < 0.0 {
                        e.2 += 1;
                    }
                    e.3 += t.pnl;
                    e.4 += fee;
                }
            }
            trade_rows.sort_by_key(|r| r.get("closed").and_then(|x| x.as_i64()).unwrap_or(0));
            trade_rows.reverse();
            trade_rows.truncate(2000);
            let mut cum = 0.0;
            let daily_rows: Vec<serde_json::Value> = daily
                .iter()
                .map(|(t, (n, w, l, gross, f))| {
                    let net = gross - f;
                    cum += net;
                    serde_json::json!({
                        "t": t, "n": n, "wins": w, "losses": l,
                        "gross": gross, "fees": f, "net": net, "cum": cum,
                    })
                })
                .collect();
            // Equity history: persisted snapshots + live wallet+uPnL point.
            let mut series_pts = self.db.equity(&format!("EXCHANGE:{}", mode), 5000);
            let equity_now = wallet + upnl_sum;
            series_pts.push([now as f64, equity_now]);
            let series: Vec<serde_json::Value> = series_pts
                .iter()
                .map(|p| serde_json::json!([p[0] as i64, p[1]]))
                .collect();
            let closed_n = wins + losses;
            let fee_use = if fees_from_fills > 0.0 {
                fees_from_fills
            } else {
                fees
            };
            let net_pnl = realized - fee_use + funding;
            let win_rate = if closed_n > 0 {
                wins as f64 / closed_n as f64 * 100.0
            } else {
                0.0
            };
            let gross_profit: f64 = fills
                .iter()
                .filter(|(_, t)| t.pnl > 0.0)
                .map(|(_, t)| t.pnl)
                .sum();
            let gross_loss: f64 = fills
                .iter()
                .filter(|(_, t)| t.pnl < 0.0)
                .map(|(_, t)| -t.pnl)
                .sum();
            let profit_factor = if gross_loss > 0.0 {
                gross_profit / gross_loss
            } else if gross_profit > 0.0 {
                9999.0
            } else {
                0.0
            };
            let avg_win = if wins > 0 {
                fills
                    .iter()
                    .filter(|(_, t)| t.pnl > 0.0)
                    .map(|(_, t)| t.pnl)
                    .sum::<f64>()
                    / wins as f64
            } else {
                0.0
            };
            let avg_loss = if losses > 0 {
                fills
                    .iter()
                    .filter(|(_, t)| t.pnl < 0.0)
                    .map(|(_, t)| -t.pnl)
                    .sum::<f64>()
                    / losses as f64
            } else {
                0.0
            };
            // drawdown from trade-close cumulative curve (income-realized or fills)
            let (mut peak, mut max_dd, mut run) = (0.0f64, 0.0f64, 0.0f64);
            for (_, t) in fills.iter().rev() {
                run += t.pnl;
                if run > peak {
                    peak = run;
                }
                let dd = peak - run;
                if dd > max_dd {
                    max_dd = dd;
                }
            }
            out.push(serde_json::json!({
                "id": format!("EXCHANGE:{}", mode),
                "source": "exchange",
                "strategy": "exchange-api",
                "mode": mode,
                "currency": "USDT",
                "initial": 0.0,
                "balance": wallet,
                "equity": equity_now,
                "exchange_wallet": wallet,
                "exchange_available": avail,
                "realized_pnl": realized,
                "unrealized_pnl": upnl_sum,
                "fees": fee_use,
                "funding": funding,
                "margin_used": positions_map.values().map(|p| p.margin).sum::<f64>(),
                "trades": closed_n,
                "wins": wins,
                "losses": losses,
                "win_rate_pct": win_rate,
                "profit_factor": profit_factor,
                "max_drawdown": max_dd,
                "max_drawdown_pct": if peak > 0.0 { max_dd / peak * 100.0 } else { 0.0 },
                "error": bal_err,
                "open_orders": open_rows.len(),
                "metrics": {
                    "closed_trades": closed_n,
                    "wins": wins,
                    "losses": losses,
                    "breakevens": 0,
                    "net_pnl": net_pnl,
                    "gross_pnl": realized,
                    "fees": fee_use,
                    "win_rate": win_rate,
                    "profit_factor": profit_factor,
                    "avg_win": avg_win,
                    "avg_loss": avg_loss,
                    "avg_win_loss_ratio": if avg_loss > 0.0 { avg_win / avg_loss } else { 0.0 },
                    "expectancy": if closed_n > 0 { net_pnl / closed_n as f64 } else { 0.0 },
                    "largest_win": gross_profit,
                    "largest_loss": -gross_loss,
                    "max_win_streak": 0,
                    "max_loss_streak": 0,
                    "current_streak": 0,
                    "avg_duration_ms": 0.0,
                    "max_drawdown": max_dd,
                    "max_drawdown_pct": if peak > 0.0 { max_dd / peak * 100.0 } else { 0.0 },
                    "recovery_factor": if max_dd > 0.0 { net_pnl / max_dd } else { 0.0 },
                    "trading_days": daily.len(),
                },
                "series": series,
                "trade_curve": [],
                "daily_rows": daily_rows,
                "trade_rows": trade_rows,
                "positions": positions,
                "orders": open_rows,
            }));
        }
        *self.ex_overview_cache.lock().unwrap() = Some((now, out.clone()));
        out
    }

    /// JSON API endpoints used by the legacy XEMCORE dashboard: candles, backtest detail and
    /// portfolio history (equity curves, daily rows, closed trade rows, live wallet).
    pub fn web_api(
        &self,
        path: &str,
        q: &HashMap<String, String>,
    ) -> Result<serde_json::Value, (u16, String)> {
        let get = |k: &str| q.get(k).cloned().unwrap_or_default();
        match path {
            "/api/candles" => {
                let sym = get("symbol").to_uppercase();
                if sym.is_empty() {
                    return Err((400, "symbol required".into()));
                }
                let iv = {
                    let v = get("iv");
                    if v.is_empty() {
                        "15m".to_string()
                    } else {
                        v
                    }
                };
                let from = get("from").parse::<i64>().unwrap_or(0);
                let to = get("to").parse::<i64>().unwrap_or(0);
                let limit = get("limit").parse::<i64>().unwrap_or(1000).clamp(1, 1500);
                // Always go to the exchange for the requested range first (public market data,
                // read-only). The SQLite cache is only a fallback when REST is unavailable, so a
                // marketwatch chart never silently shows stale/partial cached bars.
                let mut bars: Vec<xt::Event> = Vec::new();
                let r = sup::futures_block_on(async {
                    self.rest.klines(&sym, &iv, from, to, limit).await
                });
                if let Ok(fetched) = r {
                    if !fetched.is_empty() {
                        let _ = self.db.put_klines(&sym, &iv, &fetched);
                        bars = fetched;
                    }
                }
                if bars.is_empty() {
                    bars = self
                        .db
                        .get_klines(&sym, &iv, from, if to > 0 { to } else { i64::MAX })
                        .unwrap_or_default();
                }
                if bars.is_empty() {
                    // fall back to the latest page when no range bars were available
                    if let Ok(fetched) = sup::futures_block_on(async {
                        self.rest.klines(&sym, &iv, 0, 0, limit).await
                    }) {
                        bars = fetched;
                    }
                }
                if bars.len() > limit as usize {
                    let start = bars.len() - limit as usize;
                    bars = bars[start..].to_vec();
                }
                let candles: Vec<serde_json::Value> = bars
                    .iter()
                    .map(|b| serde_json::json!([b.ts, b.o, b.h, b.l, b.c]))
                    .collect();
                Ok(serde_json::json!({"symbol": sym, "iv": iv, "candles": candles}))
            }
            "/api/price" => {
                let sym = get("symbol").to_uppercase();
                if sym.is_empty() {
                    return Err((400, "symbol required".into()));
                }
                let (last, mark, recv, ok) = self.hub.price(&sym);
                if !ok {
                    return Err((404, format!("no price for {}", sym)));
                }
                let now = xt::now_ms();
                let age_ms = if recv > 0 { now - recv } else { -1 };
                Ok(serde_json::json!({
                    "symbol": sym, "last": last, "mark": mark, "ts": now, "age_ms": age_ms
                }))
            }
            "/api/depth" => {
                let sym = get("symbol").to_uppercase();
                if sym.is_empty() {
                    return Err((400, "symbol required".into()));
                }
                let limit = get("limit").parse::<usize>().unwrap_or(100);
                Ok(self.hub.depth_view(&sym, limit))
            }
            "/api/backtest" => {
                let id = get("id");
                if id.is_empty() {
                    return Err((400, "id required".into()));
                }
                let (rep, view) = self.bt.report(&id, true).map_err(|e| (404u16, e))?;
                let mut rv = serde_json::to_value(&rep).unwrap_or(serde_json::Value::Null);
                if let Some(o) = rv.as_object_mut() {
                    o.entry("final")
                        .or_insert(serde_json::json!(rep.final_balance));
                }
                Ok(serde_json::json!({
                    "id": view.id,
                    "status": view.status,
                    "cfg": view.cfg,
                    "report": rv,
                }))
            }
            "/api/history" => {
                let real_only = self.cfg.lock().unwrap().web.real_only;
                if !get("wallet").is_empty() {
                    let (w, av) = self.eng.exchange_balance(xt::REAL);
                    return Ok(serde_json::json!({
                        "t": xt::now_ms(), "wallet": w, "available": av,
                        "source": if self.eng.has_exchange(xt::REAL) { "binance" } else { "unavailable" }
                    }));
                }
                let now = xt::now_ms();
                // Wallet snapshot per exchange mode (dashboard portfolio selector).
                let mut wallets = serde_json::Map::new();
                for m in [xt::DEMO, xt::REAL] {
                    if real_only && m != xt::REAL {
                        continue;
                    }
                    if self.eng.has_exchange(m) {
                        let (w, av) = self.eng.exchange_balance(m);
                        wallets.insert(
                            m.to_string(),
                            serde_json::json!({"wallet": w, "available": av}),
                        );
                    }
                }
                let mut modes: serde_json::Map<String, serde_json::Value> = serde_json::Map::new();
                let mut all_mode_series: std::collections::BTreeMap<i64, f64> =
                    std::collections::BTreeMap::new();
                let mut all_daily: std::collections::BTreeMap<i64, (i64, i64, i64, f64, f64)> =
                    std::collections::BTreeMap::new();
                let mut all_trade_rows: Vec<serde_json::Value> = Vec::new();
                let mut accounts_out: Vec<serde_json::Value> = Vec::new();
                // Standalone exchange API accounts (read directly from the API key, independent of
                // strategy engine accounts). These are listed first in the dashboard selector.
                let exch = self.exchange_overview_accounts(real_only);
                for ea in &exch {
                    if let Some(rows) = ea.get("trade_rows").and_then(|x| x.as_array()) {
                        for r in rows {
                            all_trade_rows.push(r.clone());
                        }
                    }
                    if let Some(days) = ea.get("daily_rows").and_then(|x| x.as_array()) {
                        for d in days {
                            let t = d.get("t").and_then(|x| x.as_i64()).unwrap_or(0);
                            let n = d.get("n").and_then(|x| x.as_i64()).unwrap_or(0);
                            let w = d.get("wins").and_then(|x| x.as_i64()).unwrap_or(0);
                            let l = d.get("losses").and_then(|x| x.as_i64()).unwrap_or(0);
                            let gross = d.get("gross").and_then(|x| x.as_f64()).unwrap_or(0.0);
                            let fees = d.get("fees").and_then(|x| x.as_f64()).unwrap_or(0.0);
                            if t > 0 {
                                let e = all_daily.entry(t).or_insert((0, 0, 0, 0.0, 0.0));
                                e.0 += n;
                                e.1 += w;
                                e.2 += l;
                                e.3 += gross;
                                e.4 += fees;
                            }
                        }
                    }
                }
                accounts_out.extend(exch);

                for a in self.eng.views() {
                    if a.mode != xt::SIM {
                        continue;
                    }
                    // Full trade history for this account: the journal is per-account (account 1
                    // DEMO, account 2 SIMULATED, account 3 REAL, ... can be switched independently).
                    let mut trades = self.eng.trades(&a.id, 0);
                    trades.sort_by_key(|t| (t.closed, t.opened));
                    let mut acct_series_pts = self.db.equity(&a.id, 5000);
                    // append live equity snapshot point
                    acct_series_pts.push([now as f64, a.equity]);
                    let acct_series: Vec<serde_json::Value> = acct_series_pts
                        .iter()
                        .map(|p| serde_json::json!([p[0] as i64, p[1]]))
                        .collect();
                    let entry = modes
                        .entry(a.mode.clone())
                        .or_insert_with(|| serde_json::json!([]));
                    let mut merged: Vec<(i64, f64)> = entry
                        .as_array()
                        .unwrap_or(&Vec::new())
                        .iter()
                        .filter_map(|p| Some((p.get(0)?.as_i64()?, p.get(1)?.as_f64()?)))
                        .collect();
                    merged.extend(acct_series_pts.iter().map(|p| (p[0] as i64, p[1])));
                    merged.sort_by_key(|p| p.0);
                    let mut dedup: Vec<serde_json::Value> = Vec::new();
                    for (t, v) in merged {
                        if let Some(last) = dedup.last_mut() {
                            if last.get(0).and_then(|x| x.as_i64()) == Some(t) {
                                *last = serde_json::json!([t, v]);
                                continue;
                            }
                        }
                        dedup.push(serde_json::json!([t, v]));
                    }
                    *entry = serde_json::Value::Array(dedup);
                    for p in &acct_series_pts {
                        *all_mode_series.entry(p[0] as i64).or_insert(0.0) += p[1];
                    }

                    let mut daily: std::collections::BTreeMap<i64, (i64, i64, i64, f64, f64)> =
                        std::collections::BTreeMap::new();
                    let mut trade_rows: Vec<serde_json::Value> = Vec::new();
                    let mut series_cum = 0.0;
                    let mut curve_pts: Vec<(i64, f64)> = Vec::new();
                    let (
                        mut wins,
                        mut losses,
                        mut breakeven,
                        mut streak,
                        mut max_win_streak,
                        mut max_loss_streak,
                    ) = (0i64, 0i64, 0i64, 0i64, 0i64, 0i64);
                    let (
                        mut gross_profit,
                        mut gross_loss,
                        mut net_sum,
                        mut fee_sum,
                        mut gross_pnl_sum,
                    ) = (0.0f64, 0.0f64, 0.0f64, 0.0f64, 0.0f64);
                    let (mut win_sum, mut loss_sum, mut dur_sum, mut dur_n) =
                        (0.0f64, 0.0f64, 0.0f64, 0i64);
                    for t in trades.iter().rev() {
                        let acct_label = t.accounting_status();
                        let net = if t.net != 0.0 {
                            t.net
                        } else {
                            t.pnl - t.fees + t.funding
                        };
                        trade_rows.push(serde_json::json!({
                            "closed": t.closed, "opened": t.opened, "sym": t.symbol,
                            "side": t.side, "entry": t.entry, "exit": t.exit,
                            "net": net, "pnl": t.pnl, "fees": t.fees, "funding": t.funding,
                            "qty": t.qty, "lev": t.lev, "opened_at": t.opened,
                            "tf": "", "acct": acct_label, "exit_reason": t.exit_reason,
                            "account": a.id, "account_mode": a.mode,
                        }));
                        all_trade_rows.push(serde_json::json!({
                            "closed": t.closed, "opened": t.opened, "sym": t.symbol,
                            "side": t.side, "entry": t.entry, "exit": t.exit,
                            "net": net, "pnl": t.pnl, "fees": t.fees, "funding": t.funding,
                            "qty": t.qty, "lev": t.lev, "tf": "", "acct": acct_label,
                            "exit_reason": t.exit_reason, "account": a.id, "account_mode": a.mode,
                        }));
                        if t.closed > 0 {
                            let day = (t.closed / 86_400_000) * 86_400_000;
                            let e = daily.entry(day).or_insert((0, 0, 0, 0.0, 0.0));
                            e.0 += 1;
                            if net > 0.0 {
                                e.1 += 1;
                                wins += 1;
                                gross_profit += net;
                                win_sum += net;
                                streak = if streak > 0 { streak + 1 } else { 1 };
                                max_win_streak = max_win_streak.max(streak);
                            } else if net < 0.0 {
                                e.2 += 1;
                                losses += 1;
                                gross_loss += -net;
                                loss_sum += -net;
                                streak = if streak < 0 { streak - 1 } else { -1 };
                                max_loss_streak = max_loss_streak.max(-streak);
                            } else {
                                breakeven += 1;
                            }
                            e.3 += t.pnl;
                            e.4 += t.fees;
                            let ad = all_daily.entry(day).or_insert((0, 0, 0, 0.0, 0.0));
                            ad.0 += 1;
                            if net > 0.0 {
                                ad.1 += 1;
                            } else if net < 0.0 {
                                ad.2 += 1;
                            }
                            ad.3 += t.pnl;
                            ad.4 += t.fees;
                            if t.closed > t.opened && t.opened > 0 {
                                dur_sum += (t.closed - t.opened) as f64;
                                dur_n += 1;
                            }
                            series_cum += net;
                            curve_pts.push((t.closed, series_cum));
                            net_sum += net;
                            fee_sum += t.fees;
                            gross_pnl_sum += t.pnl;
                        }
                    }
                    // closed-trade equity curve aligned to trade close time
                    let trade_curve: Vec<serde_json::Value> = curve_pts
                        .iter()
                        .map(|p| serde_json::json!([p.0, p.1]))
                        .collect();
                    trade_rows.truncate(2000);
                    let mut cum = 0.0;
                    let daily_rows: Vec<serde_json::Value> = daily
                        .iter()
                        .map(|(t, (n, w, l, gross, fees))| {
                            let net = gross - fees;
                            cum += net;
                            serde_json::json!({
                                "t": t, "n": n, "wins": w, "losses": l,
                                "gross": gross, "fees": fees, "net": net, "cum": cum,
                            })
                        })
                        .collect();
                    let closed_n = wins + losses + breakeven;
                    let win_rate = if closed_n > 0 {
                        wins as f64 / closed_n as f64 * 100.0
                    } else {
                        0.0
                    };
                    let profit_factor = if gross_loss > 0.0 {
                        gross_profit / gross_loss
                    } else if gross_profit > 0.0 {
                        9999.0
                    } else {
                        0.0
                    };
                    let avg_win = if wins > 0 { win_sum / wins as f64 } else { 0.0 };
                    let avg_loss = if losses > 0 {
                        loss_sum / losses as f64
                    } else {
                        0.0
                    };
                    let expectancy = if closed_n > 0 {
                        net_sum / closed_n as f64
                    } else {
                        0.0
                    };
                    let avg_duration_ms = if dur_n > 0 {
                        dur_sum / dur_n as f64
                    } else {
                        0.0
                    };
                    // Drawdown from the trade-close curve anchored at initial capital.
                    let (mut peak, mut max_dd) = (a.initial + 0.0f64.max(0.0), 0.0f64);
                    let mut run_eq = a.initial;
                    for (_t, pnl) in curve_pts.iter() {
                        run_eq += *pnl;
                        if run_eq > peak {
                            peak = run_eq;
                        }
                        let dd = (peak - run_eq).max(0.0);
                        if dd > max_dd {
                            max_dd = dd;
                        }
                    }
                    let max_dd_pct = if peak > 0.0 {
                        max_dd / peak * 100.0
                    } else {
                        0.0
                    };
                    let positions: Vec<serde_json::Value> = self
                        .eng
                        .position_views(&a.mode, &a.id)
                        .into_iter()
                        .map(|p| {
                            serde_json::json!({
                                "symbol": p.position.symbol, "side": p.position.side,
                                "qty": p.position.qty, "entry": p.position.entry,
                                "mark": p.position.mark, "sl": p.position.sl, "tp": p.position.tp,
                                "lev": p.position.lev, "upnl": p.upnl, "upnl_pct": p.upnl_pct,
                                "opened": p.position.opened, "duration_ms": p.duration_ms,
                                "accounting": p.position.accounting, "account": a.id,
                                "mode": p.mode, "strategy": p.strategy,
                            })
                        })
                        .collect();
                    let wallet = if a.mode == xt::DEMO || a.mode == xt::REAL {
                        self.eng.exchange_balance(&a.mode)
                    } else {
                        (0.0, 0.0)
                    };
                    accounts_out.push(serde_json::json!({
                        "id": a.id,
                        "strategy": a.strategy,
                        "mode": a.mode,
                        "currency": "USDT",
                        "initial": a.initial,
                        "balance": a.balance,
                        "equity": a.equity,
                        "realized_pnl": a.realized_pnl,
                        "unrealized_pnl": a.unrealized_pnl,
                        "fees": a.fees,
                        "funding": a.funding,
                        "margin_used": a.margin_used,
                        "trades": a.trades,
                        "wins": a.wins,
                        "losses": a.losses,
                        "win_rate_pct": a.win_rate_pct,
                        "profit_factor": a.profit_factor,
                        "max_drawdown": a.max_drawdown,
                        "max_drawdown_pct": a.max_drawdown_pct,
                        "exchange_wallet": wallet.0,
                        "exchange_available": wallet.1,
                        "metrics": {
                            "closed_trades": closed_n,
                            "wins": wins,
                            "losses": losses,
                            "breakevens": breakeven,
                            "net_pnl": net_sum,
                            "gross_pnl": gross_pnl_sum,
                            "fees": fee_sum,
                            "win_rate": win_rate,
                            "profit_factor": profit_factor,
                            "avg_win": avg_win,
                            "avg_loss": avg_loss,
                            "avg_win_loss_ratio": if avg_loss > 0.0 { avg_win / avg_loss } else { 0.0 },
                            "expectancy": expectancy,
                            "largest_win": win_sum.max(0.0),
                            "largest_loss": -loss_sum,
                            "max_win_streak": max_win_streak,
                            "max_loss_streak": max_loss_streak,
                            "current_streak": streak,
                            "avg_duration_ms": avg_duration_ms,
                            "max_drawdown": max_dd,
                            "max_drawdown_pct": max_dd_pct,
                            "recovery_factor": if max_dd > 0.0 { net_sum / max_dd } else { 0.0 },
                            "trading_days": daily.len(),
                        },
                        "series": acct_series,
                        "trade_curve": trade_curve,
                        "daily_rows": daily_rows,
                        "trade_rows": trade_rows,
                        "positions": positions,
                    }));
                }
                // Merge per-strategy SIMULATED accounts into one SIMULATED portfolio record.
                {
                    let sim_entries: Vec<serde_json::Value> = accounts_out
                        .iter()
                        .filter(|a| a.get("mode").and_then(|x| x.as_str()) == Some(xt::SIM))
                        .cloned()
                        .collect();
                    accounts_out
                        .retain(|a| a.get("mode").and_then(|x| x.as_str()) != Some(xt::SIM));
                    if !sim_entries.is_empty() {
                        let g = |a: &serde_json::Value, k: &str| {
                            a.get(k).and_then(|x| x.as_f64()).unwrap_or(0.0)
                        };
                        let mut rec = serde_json::Map::new();
                        rec.insert("id".into(), serde_json::json!("SIMULATED"));
                        rec.insert("source".into(), serde_json::json!("simulated"));
                        rec.insert("strategy".into(), serde_json::json!("simulated"));
                        rec.insert("mode".into(), serde_json::json!(xt::SIM));
                        rec.insert("currency".into(), serde_json::json!("USDT"));
                        for k in [
                            "initial",
                            "balance",
                            "equity",
                            "realized_pnl",
                            "unrealized_pnl",
                            "fees",
                            "funding",
                            "margin_used",
                        ] {
                            let sum: f64 = sim_entries.iter().map(|a| g(a, k)).sum();
                            rec.insert(k.into(), serde_json::json!(sum));
                        }
                        rec.insert("exchange_wallet".into(), serde_json::json!(0.0));
                        rec.insert("exchange_available".into(), serde_json::json!(0.0));
                        let trades: i64 = sim_entries
                            .iter()
                            .map(|a| a.get("trades").and_then(|x| x.as_i64()).unwrap_or(0))
                            .sum();
                        let wins: i64 = sim_entries
                            .iter()
                            .map(|a| a.get("wins").and_then(|x| x.as_i64()).unwrap_or(0))
                            .sum();
                        let losses: i64 = sim_entries
                            .iter()
                            .map(|a| a.get("losses").and_then(|x| x.as_i64()).unwrap_or(0))
                            .sum();
                        rec.insert("trades".into(), serde_json::json!(trades));
                        rec.insert("wins".into(), serde_json::json!(wins));
                        rec.insert("losses".into(), serde_json::json!(losses));
                        rec.insert(
                            "win_rate_pct".into(),
                            serde_json::json!(if trades > 0 {
                                wins as f64 / trades as f64 * 100.0
                            } else {
                                0.0
                            }),
                        );
                        rec.insert("profit_factor".into(), serde_json::json!(0.0));
                        rec.insert(
                            "max_drawdown".into(),
                            serde_json::json!(sim_entries
                                .iter()
                                .map(|a| g(a, "max_drawdown"))
                                .fold(0.0f64, f64::max)),
                        );
                        rec.insert(
                            "max_drawdown_pct".into(),
                            serde_json::json!(sim_entries
                                .iter()
                                .map(|a| g(a, "max_drawdown_pct"))
                                .fold(0.0f64, f64::max)),
                        );
                        rec.insert("error".into(), serde_json::json!(""));
                        // aggregate metrics
                        let mg = |k: &str| -> f64 {
                            sim_entries
                                .iter()
                                .map(|a| {
                                    a.get("metrics")
                                        .and_then(|m| m.get(k))
                                        .and_then(|x| x.as_f64())
                                        .unwrap_or(0.0)
                                })
                                .sum()
                        };
                        let closed = mg("closed_trades");
                        let gw = mg("gross_pnl");
                        let wins_m = mg("wins");
                        let losses_m = mg("losses");
                        let avg_win = if wins_m > 0.0 {
                            mg("avg_win") * wins_m / wins_m
                        } else {
                            0.0
                        };
                        let avg_loss = if losses_m > 0.0 { mg("avg_loss") } else { 0.0 };
                        let sim_metrics = serde_json::json!({
                            "closed_trades": closed,
                            "wins": wins_m,
                            "losses": losses_m,
                            "breakevens": mg("breakevens"),
                            "net_pnl": mg("net_pnl"),
                            "gross_pnl": gw,
                            "fees": mg("fees"),
                            "win_rate": if closed > 0.0 { wins_m / closed * 100.0 } else { 0.0 },
                            "profit_factor": if mg("avg_loss") * losses_m > 0.0 { (mg("avg_win") * wins_m) / (mg("avg_loss") * losses_m) } else if gw > 0.0 { 9999.0 } else { 0.0 },
                            "avg_win": mg("avg_win"),
                            "avg_loss": mg("avg_loss"),
                            "avg_win_loss_ratio": if avg_loss > 0.0 { avg_win / avg_loss } else { 0.0 },
                            "expectancy": if closed > 0.0 { mg("net_pnl") / closed } else { 0.0 },
                            "largest_win": sim_entries.iter().map(|a| a.get("metrics").and_then(|m| m.get("largest_win")).and_then(|x| x.as_f64()).unwrap_or(0.0)).sum::<f64>(),
                            "largest_loss": sim_entries.iter().map(|a| a.get("metrics").and_then(|m| m.get("largest_loss")).and_then(|x| x.as_f64()).unwrap_or(0.0)).sum::<f64>(),
                            "max_win_streak": sim_entries.iter().map(|a| a.get("metrics").and_then(|m| m.get("max_win_streak")).and_then(|x| x.as_i64()).unwrap_or(0)).max().unwrap_or(0),
                            "max_loss_streak": sim_entries.iter().map(|a| a.get("metrics").and_then(|m| m.get("max_loss_streak")).and_then(|x| x.as_i64()).unwrap_or(0)).max().unwrap_or(0),
                            "current_streak": sim_entries.iter().map(|a| a.get("metrics").and_then(|m| m.get("current_streak")).and_then(|x| x.as_i64()).unwrap_or(0)).sum::<i64>(),
                            "avg_duration_ms": if closed > 0.0 { mg("avg_duration_ms") / closed.max(1.0) } else { 0.0 },
                            "max_drawdown": sim_entries.iter().map(|a| a.get("metrics").and_then(|m| m.get("max_drawdown")).and_then(|x| x.as_f64()).unwrap_or(0.0)).fold(0.0f64, f64::max),
                            "max_drawdown_pct": sim_entries.iter().map(|a| a.get("metrics").and_then(|m| m.get("max_drawdown_pct")).and_then(|x| x.as_f64()).unwrap_or(0.0)).fold(0.0f64, f64::max),
                            "recovery_factor": 0.0,
                            "trading_days": sim_entries.iter().map(|a| a.get("metrics").and_then(|m| m.get("trading_days")).and_then(|x| x.as_i64()).unwrap_or(0)).sum::<i64>(),
                        });
                        rec.insert("metrics".into(), sim_metrics);
                        // merge series by timestamp
                        let mut pts: std::collections::BTreeMap<i64, f64> =
                            std::collections::BTreeMap::new();
                        for a in &sim_entries {
                            if let Some(arr) = a.get("series").and_then(|x| x.as_array()) {
                                for p in arr {
                                    let t = p.get(0).and_then(|x| x.as_i64()).unwrap_or(0);
                                    let v = p.get(1).and_then(|x| x.as_f64()).unwrap_or(0.0);
                                    *pts.entry(t).or_insert(0.0) += v;
                                }
                            }
                        }
                        rec.insert(
                            "series".into(),
                            serde_json::json!(pts
                                .into_iter()
                                .map(|(t, v)| serde_json::json!([t, v]))
                                .collect::<Vec<_>>()),
                        );
                        rec.insert("trade_curve".into(), serde_json::json!([]));
                        // merge daily rows
                        let mut days: std::collections::BTreeMap<i64, (i64, i64, i64, f64, f64)> =
                            std::collections::BTreeMap::new();
                        for a in &sim_entries {
                            if let Some(arr) = a.get("daily_rows").and_then(|x| x.as_array()) {
                                for d in arr {
                                    let t = d.get("t").and_then(|x| x.as_i64()).unwrap_or(0);
                                    let e = days.entry(t).or_insert((0, 0, 0, 0.0, 0.0));
                                    e.0 += d.get("n").and_then(|x| x.as_i64()).unwrap_or(0);
                                    e.1 += d.get("wins").and_then(|x| x.as_i64()).unwrap_or(0);
                                    e.2 += d.get("losses").and_then(|x| x.as_i64()).unwrap_or(0);
                                    e.3 += d.get("gross").and_then(|x| x.as_f64()).unwrap_or(0.0);
                                    e.4 += d.get("fees").and_then(|x| x.as_f64()).unwrap_or(0.0);
                                }
                            }
                        }
                        let mut cum = 0.0;
                        let daily_rows: Vec<serde_json::Value> = days
                            .into_iter()
                            .map(|(t, (n, w, l, gross, fees))| {
                                let net = gross - fees;
                                cum += net;
                                serde_json::json!({"t": t, "n": n, "wins": w, "losses": l, "gross": gross, "fees": fees, "net": net, "cum": cum})
                            })
                            .collect();
                        rec.insert("daily_rows".into(), serde_json::json!(daily_rows));
                        let mut rows: Vec<serde_json::Value> = Vec::new();
                        for a in &sim_entries {
                            if let Some(arr) = a.get("trade_rows").and_then(|x| x.as_array()) {
                                rows.extend(arr.iter().cloned());
                            }
                        }
                        rows.sort_by_key(|r| r.get("closed").and_then(|x| x.as_i64()).unwrap_or(0));
                        rows.reverse();
                        rec.insert("trade_rows".into(), serde_json::json!(rows));
                        let mut pos: Vec<serde_json::Value> = Vec::new();
                        for a in &sim_entries {
                            if let Some(arr) = a.get("positions").and_then(|x| x.as_array()) {
                                pos.extend(arr.iter().cloned());
                            }
                        }
                        rec.insert("positions".into(), serde_json::json!(pos));
                        accounts_out.push(serde_json::Value::Object(rec));
                    }
                }
                let (w, av) = self.eng.exchange_balance(xt::REAL);
                let mode_series: Vec<serde_json::Value> = all_mode_series
                    .into_iter()
                    .map(|(t, v)| serde_json::json!([t, v]))
                    .collect();
                let mut cum = 0.0;
                let daily_rows: Vec<serde_json::Value> = all_daily
                    .iter()
                    .map(|(t, (n, w, l, gross, fees))| {
                        let net = gross - fees;
                        cum += net;
                        serde_json::json!({
                            "t": t, "n": n, "wins": w, "losses": l,
                            "gross": gross, "fees": fees, "net": net, "cum": cum,
                        })
                    })
                    .collect();
                all_trade_rows.truncate(2000);
                let wallet_series: Vec<serde_json::Value> = modes
                    .get("REAL")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                Ok(serde_json::json!({
                    "series": mode_series,
                    "modes": modes,
                    "wallet": wallet_series,
                    "wallets": wallets,
                    "daily_rows": daily_rows,
                    "trade_rows": all_trade_rows,
                    "accounts": accounts_out,
                    "wallet_live": {"t": now, "wallet": w, "available": av, "source": "binance"},
                }))
            }
            _ => Err((404, "not found".into())),
        }
    }

    fn history(
        &self,
        path: &str,
        q: &HashMap<String, String>,
    ) -> Result<serde_json::Value, (u16, String)> {
        let real_only = self.cfg.lock().unwrap().web.real_only;
        let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
        if parts.is_empty() || parts[0] != "backtests" {
            return Err((404, "not found".into()));
        }
        if real_only {
            return Err((404, "not found".into()));
        }
        let get = |k: &str| q.get(k).cloned().unwrap_or_default();
        let atoi = |k: &str| get(k).parse::<i64>().unwrap_or(0);
        match parts.len() {
            1 => {
                let bq = store::BTQuery {
                    status: get("status"),
                    strategy: get("strategy"),
                    search: get("q"),
                    sort: get("sort"),
                    desc: get("dir") != "asc",
                    limit: atoi("limit"),
                    offset: atoi("offset"),
                    ..Default::default()
                };
                let (items, total, err) = self.bt.list_page(&bq);
                if let Err(e) = err {
                    return Err(hist_err(e));
                }
                Ok(
                    serde_json::json!({"items": items, "total": total, "offset": bq.offset, "legacy_pending": self.bt.legacy_pending()}),
                )
            }
            2 => match self.bt.view(parts[1]) {
                Some(v) => Ok(serde_json::to_value(v).unwrap_or(serde_json::Value::Null)),
                None => Err((404, "not found".into())),
            },
            3 => {
                let id = parts[1];
                if self.bt.view(id).is_none() {
                    return Err((404, "not found".into()));
                }
                match parts[2] {
                    "trades" => {
                        let tq = store::BTTradeQuery {
                            symbol: get("symbol"),
                            side: get("side"),
                            sort: get("sort"),
                            desc: get("dir") == "desc",
                            limit: atoi("limit"),
                            offset: atoi("offset"),
                        };
                        match self.db.bt_trades(id, &tq) {
                            Ok((items, total)) => Ok(
                                serde_json::json!({"items": items, "total": total, "offset": atoi("offset")}),
                            ),
                            Err(e) => Err(hist_err(e)),
                        }
                    }
                    "curve" => match self.db.bt_curve(id) {
                        Ok(Some(v)) => Ok(v),
                        Ok(None) => Ok(serde_json::json!([])),
                        Err(e) => Err(hist_err(e)),
                    },
                    _ => Err((404, "not found".into())),
                }
            }
            _ => Err((404, "not found".into())),
        }
    }
}

impl eng::Feed for mkt::Hub {
    fn quote(&self, sym: &str) -> Option<xt::Quote> {
        mkt::Hub::quote(self, sym)
    }
    fn now(&self) -> i64 {
        mkt::Hub::now(self)
    }
}

impl serde::Serialize for mkt::Hub {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut st = s.serialize_struct("Hub", 1)?;
        st.serialize_field("symbols_known", &self.syms.count())?;
        st.end()
    }
}

pub fn hist_err(e: String) -> (u16, String) {
    if e.contains(store::ERR_BAD_QUERY) {
        (400, e)
    } else {
        (500, format!("history query failed: {}", e))
    }
}

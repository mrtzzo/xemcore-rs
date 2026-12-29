//! Telegram bot integration: alerts for detected signals, pending orders, cancel reasons,
//! TP/SL/position closes, market alerts, system start/stop and handled errors; plus read-only
//! queries and market-price alerts (persisted in SQLite kv by the app layer).
//!
//! Configuration lives in `Config.telegram` (disabled by default). The bot polls Telegram's
//! getUpdates API over the existing reqwest client and sends messages via sendMessage. It never
//! places or cancels orders: all commands are read-only queries or local price alerts.
use crate::logx::Logger;
use crate::xt;
use chrono::{Datelike, FixedOffset, TimeZone, Timelike, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct TgCfg {
    pub enabled: bool,
    /// Bot token from @BotFather.
    pub token: String,
    /// Authorized chat ids (numeric strings). Empty => bot ignores all commands.
    pub allow_chat_ids: Vec<String>,
    /// Master switch for all alerts.
    pub alerts: bool,
    /// Per-category switches (default true; the master `alerts` flag still gates everything).
    pub alerts_signals: bool,
    pub alerts_tpsl: bool,
    pub alerts_market: bool,
    pub alerts_system: bool,
    pub alerts_errors: bool,
    pub poll_sec: i64,
    /// When false, the bot still sends alerts but does not poll getUpdates for commands (prevents
    /// two instances sharing one bot token from conflicting over long polling).
    pub poll_commands: bool,
}

impl Default for TgCfg {
    fn default() -> Self {
        TgCfg {
            enabled: false,
            token: String::new(),
            allow_chat_ids: Vec::new(),
            alerts: true,
            alerts_signals: true,
            alerts_tpsl: true,
            alerts_market: true,
            alerts_system: true,
            alerts_errors: true,
            poll_sec: 5,
            poll_commands: true,
        }
    }
}

impl TgCfg {
    pub fn category_enabled(&self, category: &str) -> bool {
        match category {
            "signals" => self.alerts_signals,
            "tpsl" => self.alerts_tpsl,
            "market" => self.alerts_market,
            "system" => self.alerts_system,
            "errors" => self.alerts_errors,
            _ => true,
        }
    }
}

/// Callback the bot uses for the read-only commands and local market-alert management.
pub type QueryFn = Arc<dyn Fn(&str) -> String + Send + Sync>;

/// A user-configured market price alert (also exposed in `/api/state` for the chart).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct PriceAlert {
    pub id: String,
    pub symbol: String,
    /// "above" or "below"
    pub dir: String,
    pub price: f64,
    #[serde(default)]
    pub created: i64,
    /// Optional user note shown in Telegram when the alert triggers.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
}

impl PriceAlert {
    pub fn triggered(&self, last: f64) -> bool {
        if !(self.price > 0.0 && self.price.is_finite() && last > 0.0 && last.is_finite()) {
            return false;
        }
        match self.dir.as_str() {
            "above" => last >= self.price,
            "below" => last <= self.price,
            _ => false,
        }
    }
    pub fn describe(&self) -> String {
        format!(
            "{} {} {} (id {})",
            self.symbol,
            self.dir,
            fmt_price(self.price),
            self.id
        )
    }
    pub fn trigger_message(&self, last: f64) -> String {
        let mut m = format!(
            "[MARKET ALERT] {} last {} is {} alert {} (id {})\ntime: {}",
            self.symbol,
            fmt_price(last),
            self.dir,
            fmt_price(self.price),
            self.id,
            now_wib()
        );
        if !self.note.trim().is_empty() {
            m.push_str(&format!("\nnote: {}", self.note.trim()));
        }
        m
    }
}

pub fn fmt_price(v: f64) -> String {
    if !v.is_finite() {
        return "?".into();
    }
    let s = format!("{}", v);
    if s.contains('.') || s.contains('e') || s.contains('E') {
        format!("{:.8}", v)
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_string()
    } else {
        s
    }
}

/// Formats a USDT amount with 2 decimals using comma thousands separators.
pub fn fmt_usdt(v: f64) -> String {
    if !v.is_finite() {
        return "—".into();
    }
    let s = format!("{:.2}", v);
    let (sign, body) = if let Some(rest) = s.strip_prefix('-') {
        ("-", rest)
    } else {
        ("", s.as_str())
    };
    let (int, frac) = body.split_once('.').unwrap_or((body, "00"));
    let mut grouped = String::new();
    for (i, c) in int.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(c);
    }
    let int_g: String = grouped.chars().rev().collect();
    format!("{}{}.{}", sign, int_g, frac)
}

/// Signed USDT amount, e.g. `+1.25` / `-0.60`.
pub fn fmt_signed_usdt(v: f64) -> String {
    if !v.is_finite() {
        return "—".into();
    }
    let body = fmt_usdt(v.abs());
    if v > 0.0 {
        format!("+{}", body)
    } else if v < 0.0 {
        format!("-{}", body)
    } else {
        body
    }
}

/// Signed percentage, e.g. `+10.00%` / `-90.00%`; `None` => `—`.
pub fn fmt_pct(v: Option<f64>) -> String {
    let Some(v) = v else {
        return "—".into();
    };
    if !v.is_finite() {
        return "—".into();
    }
    let body = format!("{:.2}%", v.abs());
    if v > 0.0000001 {
        format!("+{}", body)
    } else if v < -0.0000001 {
        format!("-{}", body)
    } else {
        body
    }
}

/// Formats milliseconds as a compact English duration (`2h 15m`, `45m`, `12d 3h`).
pub fn fmt_duration_ms(ms: i64) -> String {
    let s = (ms.max(0)) / 1000;
    if s < 60 {
        return format!("{}s", s);
    }
    let m = s / 60;
    if m < 60 {
        return format!("{}m", m);
    }
    let h = m / 60;
    if h < 24 {
        let rem = m % 60;
        return if rem > 0 {
            format!("{}h {}m", h, rem)
        } else {
            format!("{}h", h)
        };
    }
    let d = h / 24;
    let rem_h = h % 24;
    if rem_h > 0 {
        format!("{}d {}h", d, rem_h)
    } else {
        format!("{}d", d)
    }
}

/// Formats a unix millisecond timestamp in WIB (Asia/Jakarta, UTC+7).
pub fn fmt_wib(ts_ms: i64) -> String {
    if ts_ms <= 0 {
        return "—".into();
    }
    let Some(dt) = Utc.timestamp_millis_opt(ts_ms).single() else {
        return "—".into();
    };
    let wib = FixedOffset::east_opt(7 * 3600).unwrap();
    let d = dt.with_timezone(&wib);
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let mon = MONTHS[(d.month0() as usize).min(11)];
    format!(
        "{:02} {} {} {:02}.{:02} WIB",
        d.day(),
        mon,
        d.year(),
        d.hour(),
        d.minute()
    )
}

pub fn now_wib() -> String {
    fmt_wib(xt::now_ms())
}

/// Formats one `/balance` mode line without any grand total.
pub fn format_balance_line(mode: &str, equity: Option<f64>, pct_24h: Option<f64>) -> String {
    match equity {
        Some(eq) if eq.is_finite() => format!(
            "{:<10}: {} USDT  ({} / 24h)",
            mode,
            fmt_usdt(eq),
            fmt_pct(pct_24h)
        ),
        _ => format!("{:<10}: —", mode),
    }
}

pub fn normalize_symbol(s: &str) -> Option<String> {
    let u = s.trim().to_ascii_uppercase();
    if u.len() < 2 || u.len() > 30 || !u.chars().all(|c| c.is_ascii_alphanumeric()) {
        return None;
    }
    Some(u)
}

pub fn normalize_dir(s: &str) -> Option<String> {
    match s.trim().to_ascii_lowercase().as_str() {
        "above" | "over" | ">" | "gt" | ">=" => Some("above".into()),
        "below" | "under" | "<" | "lt" | "<=" => Some("below".into()),
        _ => None,
    }
}

/// Parses `/alert SYMBOL above|below PRICE` arguments into (symbol, direction, price).
pub fn parse_alert_command(args: &str) -> Result<(String, String, f64), String> {
    let toks: Vec<&str> = args.split_whitespace().collect();
    if toks.len() != 3 {
        return Err("usage: /alert SYMBOL above|below PRICE".into());
    }
    let sym =
        normalize_symbol(toks[0]).ok_or_else(|| "invalid symbol (use e.g. BTCUSDT)".to_string())?;
    let dir =
        normalize_dir(toks[1]).ok_or_else(|| "direction must be above or below".to_string())?;
    let p: f64 = toks[2]
        .replace(',', "")
        .parse()
        .map_err(|_| "price must be a number".to_string())?;
    if !(p > 0.0 && p.is_finite()) {
        return Err("price must be positive and finite".into());
    }
    Ok((sym, dir, p))
}

pub struct Bot {
    pub cfg: TgCfg,
    pub log: Logger,
    pub base: String,
    pub query: QueryFn,
    pub stop: Arc<AtomicBool>,
    pub alert_cursor: AtomicI64,
    pub sent: AtomicI64,
    pub last_error: Mutex<String>,
    pub client: reqwest::Client,
    /// Shared dedupe timestamps for system/error alerts (identical text is suppressed for 60s).
    dedupe: Arc<Mutex<HashMap<String, Instant>>>,
    /// Shared sliding-window budget for handled error alerts (max 20 per minute).
    err_window: Arc<Mutex<(Instant, i64)>>,
}

impl Bot {
    pub fn new(cfg: TgCfg, log: Logger, query: QueryFn) -> Arc<Bot> {
        let base = "https://api.telegram.org".to_string();
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(35))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        if !cfg.token.is_empty() {
            crate::logx::add_secret(&cfg.token);
        }
        Arc::new(Bot {
            cfg,
            log,
            base,
            query,
            stop: Arc::new(AtomicBool::new(false)),
            alert_cursor: AtomicI64::new(xt::now_ms()),
            sent: AtomicI64::new(0),
            last_error: Mutex::new(String::new()),
            client,
            dedupe: Arc::new(Mutex::new(HashMap::new())),
            err_window: Arc::new(Mutex::new((Instant::now(), 0))),
        })
    }

    pub fn enabled(&self) -> bool {
        self.cfg.enabled && !self.cfg.token.is_empty()
    }

    fn chat_allowed(&self, chat: &str) -> bool {
        self.cfg.allow_chat_ids.iter().any(|x| x.trim() == chat)
    }

    async fn api(&self, method: &str, body: Value) -> Result<Value, String> {
        let url = format!("{}/bot{}/{}", self.base, self.cfg.token, method);
        let r = self
            .client
            .post(&url)
            .json(&body)
            .send()
            .await
            .map_err(|e| format!("telegram {}: {}", method, e))?;
        let status = r.status();
        let text = r.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(format!(
                "telegram {} HTTP {}: {}",
                method,
                status,
                redact(&text, &self.cfg.token)
            ));
        }
        serde_json::from_str(&text).map_err(|e| format!("telegram {} decode: {}", method, e))
    }

    pub async fn send_message(&self, chat: &str, text: &str) -> Result<(), String> {
        let text = crate::logx::redact(text);
        let body = serde_json::json!({
            "chat_id": chat,
            "text": text,
            "disable_web_page_preview": true,
        });
        self.api("sendMessage", body).await.map(|_| {
            self.sent.fetch_add(1, Ordering::SeqCst);
        })
    }

    /// Broadcasts a category-filtered alert to every allowed chat id. System/error alerts are
    /// deduplicated and error alerts are capped per minute; the category flag is checked before
    /// any message is sent.
    pub async fn alert_category(&self, category: &str, text: &str) {
        if !self.enabled() || !self.cfg.alerts || !self.cfg.category_enabled(category) {
            return;
        }
        if category == "errors" {
            let mut w = self.err_window.lock().unwrap();
            if w.0.elapsed() >= Duration::from_secs(60) {
                *w = (Instant::now(), 0);
            }
            if w.1 >= 20 {
                return;
            }
            w.1 += 1;
        }
        if category == "errors" || category == "system" {
            let key = format!("{}:{}", category, text);
            let now = Instant::now();
            let mut g = self.dedupe.lock().unwrap();
            if let Some(t) = g.get(&key) {
                if now.duration_since(*t) < Duration::from_secs(60) {
                    return;
                }
            }
            g.insert(key, now);
            if g.len() > 256 {
                g.retain(|_, t| now.duration_since(*t) < Duration::from_secs(600));
            }
        }
        let redacted = crate::logx::redact(text);
        let with_time;
        let text = if redacted.contains("WIB") {
            redacted
        } else {
            with_time = format!("{}\ntime: {}", redacted, now_wib());
            with_time
        };
        for chat in &self.cfg.allow_chat_ids {
            let c = chat.trim();
            if c.is_empty() {
                continue;
            }
            if let Err(e) = self.send_message(c, &text).await {
                *self.last_error.lock().unwrap() = e.clone();
                self.log.log(2, "telegram alert failed", &[("err", e)]);
            }
        }
    }

    /// Backwards-compatible broadcast (subject to the master + per-category switches).
    pub async fn alert(&self, text: &str) {
        self.alert_category("", text).await;
    }

    fn help_text() -> &'static str {
        "xemcore bot (read-only + local price alerts)\n\
/balance — balances & equity per mode (plus exchange wallet)\n\
/positions — open positions with SL/TP and uPnL\n\
/pending — pending orders and cancel reasons\n\
/signals — recently detected signals & alerts\n\
/alert SYMBOL above|below PRICE — set a market price alert\n\
/alerts — list market price alerts\n\
/unalert ID|SYMBOL|all — remove market alert(s)\n\
/status — system / strategies status\n\
/help — this help"
    }

    /// Runs the long-polling command loop. Stops when `stop` is set.
    pub async fn run(
        self: &Arc<Bot>,
        alerts_rx: tokio::sync::mpsc::UnboundedReceiver<(String, String)>,
    ) {
        if !self.enabled() {
            return;
        }
        use futures_util::StreamExt;
        // Separate alert stream task: broadcasts categorized alerts as they arrive.
        let alerts = {
            let this = self.clone();
            tokio::spawn(async move {
                let mut rx = alerts_rx;
                while let Some((cat, msg)) = rx.recv().await {
                    if this.stop.load(Ordering::SeqCst) {
                        return;
                    }
                    this.alert_category(&cat, &msg).await;
                }
            })
        };
        if !self.cfg.poll_commands {
            while !self.stop.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            alerts.abort();
            return;
        }
        let mut offset: i64 = 0;
        let poll = Duration::from_secs(self.cfg.poll_sec.clamp(1, 60) as u64);
        let mut stream = Box::pin(futures_util::stream::unfold((), |_| async move {
            Some((tokio::time::sleep(Duration::from_millis(10)), ()))
        }));
        while !self.stop.load(Ordering::SeqCst) {
            let _ = stream.next().await;
            let body = serde_json::json!({
                "offset": offset,
                "timeout": poll.as_secs().min(25),
                "allowed_updates": ["message"],
            });
            match self.api("getUpdates", body).await {
                Ok(v) => {
                    if let Some(arr) = v.get("result").and_then(|x| x.as_array()) {
                        for u in arr {
                            if let Some(id) = u.get("update_id").and_then(|x| x.as_i64()) {
                                if id >= offset {
                                    offset = id + 1;
                                }
                            }
                            let Some(msg) = u.get("message") else {
                                continue;
                            };
                            let chat = msg
                                .get("chat")
                                .and_then(|c| c.get("id"))
                                .and_then(|x| x.as_i64())
                                .map(|x| x.to_string())
                                .unwrap_or_default();
                            let text = msg
                                .get("text")
                                .and_then(|x| x.as_str())
                                .unwrap_or("")
                                .trim()
                                .to_string();
                            if chat.is_empty() || text.is_empty() {
                                continue;
                            }
                            if !self.chat_allowed(&chat) {
                                let _ = self
                                    .send_message(&chat, "chat id is not authorized for this bot")
                                    .await;
                                continue;
                            }
                            let reply = self.dispatch(&text);
                            let _ = self.send_message(&chat, &reply).await;
                        }
                    }
                }
                Err(e) => {
                    *self.last_error.lock().unwrap() = e.clone();
                    self.log.log(2, "telegram getUpdates failed", &[("err", e)]);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
        alerts.abort();
    }

    fn dispatch(&self, text: &str) -> String {
        let mut parts = text.trim().splitn(2, char::is_whitespace);
        let first = parts.next().unwrap_or("");
        let rest = parts.next().unwrap_or("").trim();
        let cmd = first.split('@').next().unwrap_or("").to_lowercase();
        match cmd.as_str() {
            "/balance" | "/saldo" => (self.query)("balance"),
            "/positions" | "/position" | "/posisi" => (self.query)("positions"),
            "/pending" | "/orders" => (self.query)("pending"),
            "/signals" | "/signal" | "/sinyal" => (self.query)("signals"),
            "/alert" | "/setalert" | "/pricealert" => (self.query)(&format!("alert {}", rest)),
            "/alerts" | "/pricealerts" | "/listalerts" => (self.query)("alerts"),
            "/unalert" | "/delalert" | "/removealert" => (self.query)(&format!("unalert {}", rest)),
            "/clearalerts" => (self.query)("unalert all"),
            "/status" => (self.query)("status"),
            "/help" | "/start" => Self::help_text().to_string(),
            _ => format!("unknown command. Try /help\n{}", Self::help_text()),
        }
    }
}

fn redact(s: &str, token: &str) -> String {
    if token.is_empty() {
        s.to_string()
    } else {
        s.replace(token, "[REDACTED]")
    }
}

/// Global alert notifier installed by the running App. Background components (market hub,
/// exchange client, strategy manager) call `notify` without holding an App reference.
pub type NotifyFn = Arc<dyn Fn(&str, &str) + Send + Sync>;
static NOTIFY_FN: OnceLock<RwLock<Option<NotifyFn>>> = OnceLock::new();
fn notify_fn_lock() -> &'static RwLock<Option<NotifyFn>> {
    NOTIFY_FN.get_or_init(|| RwLock::new(None))
}
pub fn set_notifier(f: Option<NotifyFn>) {
    if let Ok(mut g) = notify_fn_lock().write() {
        *g = f;
    }
}
/// Sends a categorized alert to the running Telegram bot (no-op when Telegram is not active).
/// Identical notifications are suppressed for 30s to avoid flooding on repeated handled errors.
pub fn notify(category: &str, text: &str) {
    let f = match notify_fn_lock().read() {
        Ok(g) => g.clone(),
        Err(_) => None,
    };
    let Some(f) = f else { return };
    static LAST: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();
    let last = LAST.get_or_init(|| Mutex::new(HashMap::new()));
    let key = format!("{}:{}", category, text);
    let now = Instant::now();
    if let Ok(mut g) = last.lock() {
        if let Some(t) = g.get(&key) {
            if now.duration_since(*t) < Duration::from_secs(30) {
                return;
            }
        }
        g.insert(key, now);
        if g.len() > 512 {
            g.retain(|_, t| now.duration_since(*t) < Duration::from_secs(600));
        }
    }
    f(category, text);
}

fn close_label(reason: &str) -> &'static str {
    let r = reason.to_ascii_uppercase();
    let has = |needle: &str| {
        r.split(|c: char| !c.is_ascii_alphanumeric())
            .any(|w| w == needle)
    };
    if r.contains("TAKE PROFIT") || has("TP") {
        "TAKE PROFIT"
    } else if r.contains("STOP LOSS") || r.contains("STOP-LOSS") || has("SL") {
        "STOP LOSS"
    } else if r.contains("LIQUIDATION") || has("LIQ") {
        "LIQUIDATION"
    } else {
        "POSITION CLOSED"
    }
}

/// Formats an audit event into (alert category, Telegram text).
pub fn format_audit_alert_cat(v: &Value) -> Option<(&'static str, String)> {
    let kind = v.get("kind").and_then(|x| x.as_str()).unwrap_or("");
    let acct = v.get("acct").and_then(|x| x.as_str()).unwrap_or("");
    let action = v.get("action").and_then(|x| x.as_str()).unwrap_or("");
    let sym = v.get("symbol").and_then(|x| x.as_str()).unwrap_or("");
    let reason = v.get("reason").and_then(|x| x.as_str()).unwrap_or("");
    let ok = v.get("ok").and_then(|x| x.as_bool()).unwrap_or(true);
    let (cat, kind_label) = match kind {
        "pending" => ("signals", "PENDING ORDER"),
        "cancel" => ("signals", "CANCEL ORDER"),
        "signal" => ("signals", "SIGNAL"),
        "open" => ("signals", "POSITION OPENED"),
        "close" => ("tpsl", close_label(reason)),
        _ => return None,
    };
    let head = format!(
        "[{}] {} {} {} ({})",
        kind_label,
        if ok { "OK" } else { "FAILED" },
        action,
        sym,
        acct
    );
    let mut lines = vec![head];
    if let Some(side) = v.get("side").and_then(|x| x.as_str()) {
        if !side.is_empty() {
            lines.push(format!("side: {}", side));
        }
    }
    if let Some(p) = v.get("price").and_then(|x| x.as_f64()) {
        if p > 0.0 {
            lines.push(format!("price: {}", p));
        }
    }
    if let Some(e) = v.get("entry").and_then(|x| x.as_f64()) {
        if e > 0.0 {
            lines.push(format!("entry: {}", e));
        }
    }
    if let Some(q) = v.get("qty").and_then(|x| x.as_f64()) {
        if q > 0.0 {
            lines.push(format!("qty: {}", q));
        }
    }
    if let Some(lev) = v.get("lev").and_then(|x| x.as_i64()) {
        if lev > 0 {
            lines.push(format!("leverage: {}x", lev));
        }
    }
    if let Some(sl) = v.get("sl").and_then(|x| x.as_f64()) {
        if sl > 0.0 {
            lines.push(format!("sl: {}", fmt_price(sl)));
        }
    }
    if let Some(tp) = v.get("tp").and_then(|x| x.as_f64()) {
        if tp > 0.0 {
            lines.push(format!("tp: {}", fmt_price(tp)));
        }
    }
    if let Some(pnl) = v.get("pnl").and_then(|x| x.as_f64()) {
        lines.push(format!("pnl: {:+.4}", pnl));
    }
    if let Some(net) = v.get("net").and_then(|x| x.as_f64()) {
        lines.push(format!("net: {:+.4}", net));
    }
    if let Some(fees) = v.get("fees").and_then(|x| x.as_f64()) {
        if fees > 0.0 {
            lines.push(format!("fees: {}", fees));
        }
    }
    if v.get("partial").and_then(|x| x.as_bool()).unwrap_or(false) {
        lines.push("partial close".into());
    }
    if !reason.is_empty() {
        lines.push(format!("reason: {}", reason));
    }
    if let Some(r) = v.get("ref").and_then(|x| x.as_str()) {
        if !r.is_empty() {
            lines.push(format!("ref: {}", r));
        }
    }
    if let Some(ts) = v.get("ts").and_then(|x| x.as_i64()) {
        if ts > 0 {
            lines.push(format!("time: {}", fmt_wib(ts)));
        }
    }
    Some((cat, lines.join("\n")))
}

/// Formats the audit event stream into a Telegram alert text (signal / pending / cancel / close).
pub fn format_audit_alert(v: &Value) -> Option<String> {
    format_audit_alert_cat(v).map(|(_, msg)| msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_telegram_config_defaults_new_category_switches_true() {
        let c: TgCfg = serde_json::from_str(
            r#"{"enabled":true,"token":"abc","allow_chat_ids":["1"],"alerts":true,"poll_sec":7}"#,
        )
        .unwrap();
        assert!(c.enabled && c.alerts && c.poll_sec == 7);
        assert!(c.alerts_signals && c.alerts_tpsl && c.alerts_market);
        assert!(c.alerts_system && c.alerts_errors);
        assert!(c.category_enabled("tpsl"));
        let d = TgCfg::default();
        assert!(!d.enabled && d.alerts && d.alerts_errors && d.poll_sec == 5);
    }

    #[test]
    fn category_switches_gate_alerts() {
        let mut c = TgCfg::default();
        c.alerts = true;
        c.alerts_tpsl = false;
        assert!(!c.category_enabled("tpsl"));
        assert!(c.category_enabled("signals"));
        c.alerts = false;
        // master gate is checked by Bot::alert_category; category itself remains true
        assert!(c.category_enabled("signals"));
    }

    #[test]
    fn parse_alert_command_and_trigger() {
        let (sym, dir, px) = parse_alert_command("btcusdt above 100,000.5").unwrap();
        assert_eq!(sym, "BTCUSDT");
        assert_eq!(dir, "above");
        assert!((px - 100000.5).abs() < 1e-9);
        let (_, dir, _) = parse_alert_command("ETHUSDT < 2500").unwrap();
        assert_eq!(dir, "below");
        assert!(parse_alert_command("BTCUSDT 100").is_err());
        assert!(parse_alert_command("BTC USDT above 1").is_err());
        assert!(parse_alert_command("BTCUSDT sideways 1").is_err());
        assert!(parse_alert_command("BTCUSDT above -1").is_err());
        assert!(parse_alert_command("BTCUSDT above NaN").is_err());
        let a = PriceAlert {
            id: "a1".into(),
            symbol: "BTCUSDT".into(),
            dir: "above".into(),
            price: 100.0,
            created: 0,
            note: String::new(),
        };
        assert!(a.triggered(100.0));
        assert!(a.triggered(100.1));
        assert!(!a.triggered(99.9));
        assert!(!a.triggered(0.0));
        let b = PriceAlert {
            dir: "below".into(),
            price: 90.0,
            ..a.clone()
        };
        assert!(b.triggered(90.0));
        assert!(b.triggered(89.0));
        assert!(!b.triggered(90.1));
        assert!(a.trigger_message(101.0).contains("MARKET ALERT"));
    }

    #[test]
    fn market_alerts_persist_as_json_and_survive_reload() {
        let dir = std::env::temp_dir().join(format!(
            "xemcore-tg-alerts-{}-{}",
            std::process::id(),
            xt::now_ms()
        ));
        let _ = std::fs::create_dir_all(dir.join("backups"));
        let db_path = dir.join("xemcore.db");
        let backup = dir.join("backups");
        let db = crate::store::open_store(&db_path.to_string_lossy(), &backup.to_string_lossy())
            .expect("open test store");
        let als = vec![
            PriceAlert {
                id: "a1".into(),
                symbol: "BTCUSDT".into(),
                dir: "above".into(),
                price: 123456.5,
                created: 1,
                note: String::new(),
            },
            PriceAlert {
                id: "a2".into(),
                symbol: "ETHUSDT".into(),
                dir: "below".into(),
                price: 2000.0,
                created: 2,
                note: String::new(),
            },
        ];
        let json = serde_json::to_string(&als).unwrap();
        db.kv_set("tg", "market_alerts", &json).unwrap();
        let back: Vec<PriceAlert> =
            serde_json::from_str(&db.kv_get("tg", "market_alerts").unwrap()).unwrap();
        assert_eq!(back, als);
        // removing and rewriting (as the app does when an alert triggers) persists correctly
        db.kv_set("tg", "market_alerts", "[]").unwrap();
        let empty: Vec<PriceAlert> =
            serde_json::from_str(&db.kv_get("tg", "market_alerts").unwrap()).unwrap();
        assert!(empty.is_empty());
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn formatting_helpers_use_wib_and_plain_usdt_numbers() {
        assert_eq!(fmt_usdt(90.0), "90.00");
        assert_eq!(fmt_usdt(-1234.5), "-1,234.50");
        assert_eq!(fmt_signed_usdt(1.25), "+1.25");
        assert_eq!(fmt_signed_usdt(-0.6), "-0.60");
        assert_eq!(fmt_pct(Some(10.0)), "+10.00%");
        assert_eq!(fmt_pct(Some(-90.0)), "-90.00%");
        assert_eq!(fmt_pct(None), "—");
        assert_eq!(fmt_duration_ms(45 * 60 * 1000), "45m");
        assert_eq!(fmt_duration_ms((2 * 60 + 15) * 60 * 1000), "2h 15m");
        // 2026-12-27 06:47 UTC == 13:47 WIB
        assert_eq!(fmt_wib(1_798_354_020_000), "27 Dec 2026 13.47 WIB");
        assert_eq!(
            format_balance_line("REAL", Some(90.0), Some(-90.0)),
            "REAL      : 90.00 USDT  (-90.00% / 24h)"
        );
        assert_eq!(
            format_balance_line("SIMULATED", Some(110.0), Some(10.0)),
            "SIMULATED : 110.00 USDT  (+10.00% / 24h)"
        );
        assert_eq!(format_balance_line("REAL", None, None), "REAL      : —");
    }

    #[test]
    fn open_alert_formats_pending_filled_and_keeps_existing_kinds() {
        let ev = serde_json::json!({
            "kind": "open", "acct": "sim:1", "action": "OPEN", "symbol": "SOLUSDT",
            "side": "LONG", "qty": 1.66, "price": 59.72, "entry": 59.72,
            "lev": 40, "sl": 58.52, "tp": 0.0, "ok": true,
            "reason": "pending LIMIT BUY placed (filled)", "ts": 1_798_354_020_000i64
        });
        let (cat, msg) = format_audit_alert_cat(&ev).unwrap();
        assert_eq!(cat, "signals");
        assert!(msg.contains("POSITION OPENED") && msg.contains("pending LIMIT BUY placed"));
        assert!(msg.contains("leverage: 40x") && msg.contains("sl: 58.52"));
        assert!(msg.contains("time: 27 Dec 2026 13.47 WIB"));
    }

    #[test]
    fn audit_close_formats_tp_sl_and_keeps_existing_kinds() {
        let ev = serde_json::json!({
            "kind": "close", "acct": "sim:1", "action": "CLOSE", "symbol": "BTCUSDT",
            "side": "LONG", "qty": 0.1, "price": 110.0, "entry": 100.0,
            "pnl": 1.0, "net": 0.89, "fees": 0.11, "reason": "TP", "ok": true, "ref": "t1"
        });
        let (cat, msg) = format_audit_alert_cat(&ev).unwrap();
        assert_eq!(cat, "tpsl");
        assert!(msg.contains("TAKE PROFIT") && msg.contains("net: +0.8900") && msg.contains("TP"));
        let mut ev2 = ev.clone();
        ev2["reason"] = serde_json::json!("SL");
        let (cat2, msg2) = format_audit_alert_cat(&ev2).unwrap();
        assert_eq!(cat2, "tpsl");
        assert!(msg2.contains("STOP LOSS"));
        let sig = serde_json::json!({"kind":"signal","acct":"a","action":"LONG","symbol":"BTCUSDT","ok":true});
        assert_eq!(format_audit_alert_cat(&sig).unwrap().0, "signals");
        let pend = serde_json::json!({"kind":"pending","acct":"a","action":"PENDING","symbol":"BTCUSDT","ok":true});
        assert_eq!(format_audit_alert_cat(&pend).unwrap().0, "signals");
        let cancel = serde_json::json!({"kind":"cancel","acct":"a","action":"CANCEL","symbol":"BTCUSDT","reason":"x","ok":true});
        assert_eq!(format_audit_alert_cat(&cancel).unwrap().0, "signals");
        assert!(format_audit_alert_cat(&serde_json::json!({"kind":"other"})).is_none());
    }
}

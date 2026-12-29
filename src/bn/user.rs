//! Binance private user-data stream (Go: internal/bn/user.go).
use super::rest::Client;
use crate::logx::Logger;
use crate::xt;
use futures_util::{SinkExt, StreamExt};
use rand::Rng;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone, Debug, Default)]
pub struct UserOrder {
    pub symbol: String,
    pub cid: String,
    pub side: String,
    pub typ: String,
    pub exec_type: String,
    pub status: String,
    pub order_id: i64,
    pub trade_id: i64,
    pub orig_qty: f64,
    pub last_qty: f64,
    pub last_px: f64,
    pub cum_qty: f64,
    pub avg_px: f64,
    pub commission: f64,
    pub comm_asset: String,
    pub realized: f64,
    pub reduce_only: bool,
    pub close_pos: bool,
}

#[derive(Clone, Debug, Default)]
pub struct UserAlgo {
    pub cid: String,
    pub algo_id: String,
    pub symbol: String,
    pub status: String,
    pub side: String,
    pub typ: String,
    pub trigger: f64,
}

#[derive(Clone, Debug, Default)]
pub struct UserPos {
    pub symbol: String,
    pub amt: f64,
    pub entry: f64,
}

#[derive(Clone, Debug, Default)]
pub struct UserEvent {
    pub typ: String,
    pub time: i64,
    pub order: Option<UserOrder>,
    pub algo: Option<UserAlgo>,
    pub positions: Vec<UserPos>,
}

/// Strict WS numeric field: missing/null or empty string is zero (absent optional field), a
/// present malformed or non-finite value is a parse error.
fn ws_num(key: &str, o: &serde_json::Value) -> Result<f64, String> {
    match o.get(key) {
        None | Some(serde_json::Value::Null) => Ok(0.0),
        Some(serde_json::Value::Number(n)) => n
            .as_f64()
            .filter(|x| x.is_finite())
            .ok_or_else(|| format!("invalid number in {}", key)),
        Some(serde_json::Value::String(s)) => {
            let t = s.trim();
            if t.is_empty() {
                Ok(0.0)
            } else {
                t.parse::<f64>()
                    .ok()
                    .filter(|x| x.is_finite())
                    .ok_or_else(|| format!("invalid number in {}: {:?}", key, s))
            }
        }
        _ => Err(format!("invalid number in {}", key)),
    }
}

fn ws_i64(key: &str, o: &serde_json::Value) -> Result<i64, String> {
    match o.get(key) {
        None | Some(serde_json::Value::Null) => Ok(0),
        Some(serde_json::Value::Number(n)) => n
            .as_i64()
            .ok_or_else(|| format!("invalid integer in {}", key)),
        Some(serde_json::Value::String(s)) => {
            let t = s.trim();
            if t.is_empty() {
                Ok(0)
            } else {
                t.parse::<i64>()
                    .map_err(|_| format!("invalid integer in {}: {:?}", key, s))
            }
        }
        _ => Err(format!("invalid integer in {}", key)),
    }
}

fn parse_order_obj(o: &serde_json::Value) -> Result<UserOrder, String> {
    let gs = |k: &str| o.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
    let gb = |k: &str| match o.get(k) {
        None | Some(serde_json::Value::Null) => Ok(false),
        Some(serde_json::Value::Bool(b)) => Ok(*b),
        _ => Err(format!("invalid boolean in {}", k)),
    };
    Ok(UserOrder {
        symbol: gs("s"),
        cid: gs("c"),
        side: gs("S"),
        typ: gs("o"),
        exec_type: gs("x"),
        status: gs("X"),
        order_id: ws_i64("i", o)?,
        trade_id: ws_i64("t", o)?,
        orig_qty: ws_num("q", o)?,
        last_qty: ws_num("l", o)?,
        last_px: ws_num("L", o)?,
        cum_qty: ws_num("z", o)?,
        avg_px: ws_num("ap", o)?,
        commission: ws_num("n", o)?,
        comm_asset: gs("N"),
        realized: ws_num("rp", o)?,
        reduce_only: gb("R")?,
        close_pos: gb("cp")?,
    })
}

fn parse_algo_obj(o: &serde_json::Value) -> Result<UserAlgo, String> {
    let gs = |k: &str| o.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
    let id = match o.get("aid") {
        Some(serde_json::Value::Number(n)) => n.to_string(),
        Some(serde_json::Value::String(s)) => s.trim().to_string(),
        None | Some(serde_json::Value::Null) => String::new(),
        _ => return Err("invalid algo id".into()),
    };
    Ok(UserAlgo {
        cid: gs("caid"),
        algo_id: id,
        symbol: gs("s"),
        status: gs("X"),
        side: gs("S"),
        typ: gs("o"),
        trigger: ws_num("tp", o)?,
    })
}

/// Decodes a raw private-stream message. Unknown event types come back as OTHER.
pub fn parse_user_event(raw_in: &[u8]) -> Result<UserEvent, String> {
    // unwrap {"stream":..., "data":{...}} envelopes
    let mut v: serde_json::Value = serde_json::from_slice(raw_in).map_err(|e| e.to_string())?;
    let e_empty = v
        .get("e")
        .and_then(|x| x.as_str())
        .map(|s| s.is_empty())
        .unwrap_or(true);
    if e_empty {
        if let Some(d) = v.get("data") {
            if d.is_object() {
                v = d.clone();
            }
        }
    }
    let e = v
        .get("e")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
    let ev_type = v.get("E").and_then(|x| x.as_i64()).unwrap_or(0);
    let t = v.get("T").and_then(|x| x.as_i64()).unwrap_or(0);
    let mut ev = UserEvent {
        typ: "OTHER".into(),
        time: if t == 0 { ev_type } else { t },
        order: None,
        algo: None,
        positions: Vec::new(),
    };
    match e.as_str() {
        "ORDER_TRADE_UPDATE" => {
            let o = v.get("o").ok_or("ORDER_TRADE_UPDATE without order")?;
            if o.is_null() {
                return Err("ORDER_TRADE_UPDATE without order".into());
            }
            ev.typ = e;
            ev.order = Some(parse_order_obj(o)?);
        }
        "ALGO_UPDATE" => {
            let o = match v.get("o") {
                Some(o) if !o.is_null() => o,
                _ => match v.get("ao") {
                    Some(o) if !o.is_null() => o,
                    _ => return Err("ALGO_UPDATE without order".into()),
                },
            };
            ev.typ = e;
            ev.algo = Some(parse_algo_obj(o)?);
        }
        "ACCOUNT_UPDATE" => {
            ev.typ = e;
            if let Some(ps) = v
                .get("a")
                .and_then(|a| a.get("P"))
                .and_then(|p| p.as_array())
            {
                for p in ps {
                    let gs = |k: &str| p.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
                    ev.positions.push(UserPos {
                        symbol: gs("s"),
                        amt: ws_num("pa", p)?,
                        entry: ws_num("ep", p)?,
                    });
                }
            }
        }
        "listenKeyExpired" => ev.typ = "LISTEN_KEY_EXPIRED".into(),
        _ => {}
    }
    Ok(ev)
}

pub type EventCb = Arc<dyn Fn(UserEvent) + Send + Sync>;
pub type StateCb = Arc<dyn Fn(bool) + Send + Sync>;

#[derive(Clone)]
pub struct UserStream {
    pub name: String,
    pub client: Arc<Client>,
    pub ws_base: String,
    pub routed: bool,
    pub log: Logger,
    pub on_event: Option<EventCb>,
    pub on_state: Option<StateCb>,
    pub keep_alive_every: Duration,
    pub ping_every: Duration,
    connected: Arc<AtomicBool>,
    pub last_msg: Arc<AtomicI64>,
    pub reconnects: Arc<AtomicI64>,
    pub events: Arc<AtomicI64>,
    /// Cooperative stop flag: when set the stream exits its retry/session loop.
    pub stop: Arc<AtomicBool>,
    last_err: Arc<std::sync::Mutex<String>>,
}

impl UserStream {
    pub fn new(
        name: &str,
        client: Arc<Client>,
        ws_base: &str,
        routed: bool,
        log: Logger,
    ) -> UserStream {
        UserStream {
            name: name.to_string(),
            client,
            ws_base: ws_base.to_string(),
            routed,
            log,
            on_event: None,
            on_state: None,
            keep_alive_every: Duration::from_secs(25 * 60),
            ping_every: Duration::from_secs(30),
            connected: Arc::new(AtomicBool::new(false)),
            last_msg: Arc::new(AtomicI64::new(0)),
            reconnects: Arc::new(AtomicI64::new(0)),
            events: Arc::new(AtomicI64::new(0)),
            stop: Arc::new(AtomicBool::new(false)),
            last_err: Arc::new(std::sync::Mutex::new(String::new())),
        }
    }
    pub fn connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }
    fn url(&self, key: &str) -> String {
        // Official USDⓈ-M user data stream path: the listen key is a stream name on the private
        // route: {base}/private/stream?streams=<listenKey>. Messages arrive wrapped in
        // {"stream":...,"data":...} which parse_user_event already unwraps.
        let _ = self.routed;
        format!("{}/private/stream?streams={}", self.ws_base, key)
    }

    pub async fn run(&self) {
        let mut backoff = Duration::from_secs(1);
        loop {
            if self.stop.load(Ordering::SeqCst) {
                return;
            }
            let started = Instant::now();
            let res = self.session().await;
            if self.connected.swap(false, Ordering::SeqCst) {
                if let Some(cb) = &self.on_state {
                    cb(false);
                }
            }
            if self.stop.load(Ordering::SeqCst) {
                return;
            }
            {
                let mut le = self.last_err.lock().unwrap();
                *le = res
                    .as_ref()
                    .err()
                    .cloned()
                    .unwrap_or_else(|| "<nil>".to_string());
            }
            self.reconnects.fetch_add(1, Ordering::SeqCst);
            if started.elapsed() > Duration::from_secs(30) {
                backoff = Duration::from_secs(1);
            }
            let err = res.err().unwrap_or_default();
            self.log.log(
                2,
                "user stream disconnected (REST reconciliation continues)",
                &[
                    ("stream", self.name.clone()),
                    ("err", err.clone()),
                    ("retry_in", format!("{:?}", backoff)),
                ],
            );
            crate::tg::notify(
                "errors",
                &format!(
                    "[USER STREAM] {} disconnected: {} (REST reconciliation continues, retry in {:?})",
                    self.name,
                    if err.is_empty() { "connection closed" } else { &err },
                    backoff
                ),
            );
            let jitter = Duration::from_millis(rand::thread_rng().gen_range(0..500));
            let until = Instant::now() + backoff + jitter;
            while Instant::now() < until {
                if self.stop.load(Ordering::SeqCst) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            if backoff < Duration::from_secs(30) {
                backoff *= 2;
            }
        }
    }

    async fn session(&self) -> Result<(), String> {
        let key = self
            .client
            .start_listen_key()
            .await
            .map_err(|e| format!("listen key: {}", e))?;
        let res = self.session_inner(&key).await;
        // defer: close this listen key when the session ends
        if let Err(cerr) = self.client.close_listen_key().await {
            self.log.log(
                0,
                "closing listen key failed (it will expire on its own)",
                &[("stream", self.name.clone()), ("err", cerr.to_string())],
            );
        }
        res
    }

    async fn session_inner(&self, key: &str) -> Result<(), String> {
        let (ws, _) = tokio_tungstenite::connect_async(self.url(key))
            .await
            .map_err(|e| format!("dial: {}", e))?;
        let (mut sink, mut stream) = ws.split();
        let ping = if self.ping_every.is_zero() {
            Duration::from_secs(30)
        } else {
            self.ping_every
        };
        let ka = if self.keep_alive_every.is_zero() {
            Duration::from_secs(25 * 60)
        } else {
            self.keep_alive_every
        };
        let read_win = 3 * ping + Duration::from_secs(10);
        let (stop_tx, mut stop_rx) = mpsc::unbounded_channel::<()>();
        // background ping + keepalive via a helper task that signals closure through stop/close channel
        let (close_tx, mut close_rx) = mpsc::unbounded_channel::<()>();
        let client = self.client.clone();
        let log = self.log.clone();
        let name = self.name.clone();
        let key = key.to_string();
        let ping_task = tokio::spawn(async move {
            let mut pt = tokio::time::interval(ping);
            pt.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut kt = tokio::time::interval(ka);
            kt.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // first ticks fire immediately; skip them
            pt.tick().await;
            kt.tick().await;
            let mut fails = 0;
            loop {
                tokio::select! {
                    _ = stop_rx.recv() => return, // session ended: stop without closing
                    _ = pt.tick() => {
                        // signal the read loop to send a ping? sink is owned by reader; use close as failure proxy:
                        // we instead close on ping failure through keepalive below.
                    }
                    _ = kt.tick() => {
                        if let Err(e) = client.keep_alive_listen_key_for(&key).await {
                            fails += 1;
                            if fails >= 2 {
                                log.log(2, "listen key keep-alive failed twice; reconnecting", &[("err", e.to_string())]);
                                let _ = close_tx.send(());
                                return;
                            }
                        } else {
                            fails = 0;
                        }
                    }
                }
            }
        });
        self.connected.store(true, Ordering::SeqCst);
        self.last_msg.store(xt::now_ms(), Ordering::SeqCst);
        if let Some(cb) = &self.on_state {
            cb(true);
        }
        self.log
            .log(1, "user stream connected", &[("stream", self.name.clone())]);
        let mut ping_iv = tokio::time::interval(ping);
        ping_iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ping_iv.tick().await;
        let stop = self.stop.clone();
        let stop_fut = async move {
            loop {
                if stop.load(Ordering::SeqCst) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::pin!(stop_fut);
        let result: Result<(), String> = loop {
            tokio::select! {
                _ = &mut stop_fut => { break Err("stopped".into()); }
                _ = close_rx.recv() => { break Err("listen key keep-alive failed".into()); }
                _ = ping_iv.tick() => {
                    if let Err(e) = sink.send(Message::Ping(Vec::new())).await {
                        break Err(e.to_string());
                    }
                }
                r = tokio::time::timeout(read_win, stream.next()) => {
                    match r {
                        Err(_) => break Err("read timeout".into()),
                        Ok(None) => break Err("connection closed".into()),
                        Ok(Some(Err(e))) => break Err(e.to_string()),
                        Ok(Some(Ok(msg))) => {
                            self.last_msg.store(xt::now_ms(), Ordering::SeqCst);
                            match msg {
                                Message::Text(t) => {
                                    let ev = match parse_user_event(t.as_bytes()) {
                                        Ok(ev) => ev,
                                        Err(pe) => {
                                            self.log.log(2, "unparsable user stream message", &[("err", pe)]);
                                            continue;
                                        }
                                    };
                                    self.events.fetch_add(1, Ordering::SeqCst);
                                    if ev.typ == "LISTEN_KEY_EXPIRED" {
                                        break Err("listen key expired".into());
                                    }
                                    if let Some(cb) = &self.on_event {
                                        cb(ev);
                                    }
                                }
                                Message::Binary(b) => {
                                    if let Ok(ev) = parse_user_event(&b) {
                                        self.events.fetch_add(1, Ordering::SeqCst);
                                        if let Some(cb) = &self.on_event {
                                            cb(ev);
                                        }
                                    }
                                }
                                Message::Close(_) => break Err("connection closed".into()),
                                _ => {}
                            }
                        }
                    }
                }
            }
        };
        let _ = stop_tx.send(());
        let _ = ping_task.await;
        let _ = sink.close().await;
        result
    }
}

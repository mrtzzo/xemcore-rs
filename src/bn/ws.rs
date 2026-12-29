//! Auto-reconnecting Binance WebSocket (Go: internal/bn/ws.go).
use crate::logx::Logger;
use futures_util::{SinkExt, StreamExt};
use rand::Rng;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

type WsSink = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    Message,
>;

struct Inner {
    streams: BTreeSet<String>,
    id: i64,
    cmd_tx: Option<mpsc::UnboundedSender<String>>,
}

#[derive(Clone)]
pub struct WsHandle {
    pub name: String,
    pub url: String,
    pub log: Logger,
    pub on_msg: Arc<dyn Fn(Vec<u8>) + Send + Sync>,
    pub on_state: Option<Arc<dyn Fn(bool) + Send + Sync>>,
    pub stale_after: Duration,
    inner: Arc<Mutex<Inner>>,
    connected: Arc<AtomicBool>,
    pub last_msg: Arc<AtomicI64>,
    pub reconnects: Arc<AtomicI64>,
    pub msgs: Arc<AtomicI64>,
    last_err: Arc<Mutex<String>>,
}

impl WsHandle {
    pub fn subscribe(&self, streams: &[String]) {
        let mut g = self.inner.lock().unwrap();
        let mut fresh = Vec::new();
        for s in streams {
            if g.streams.insert(s.clone()) {
                fresh.push(s.clone());
            }
        }
        if let Some(tx) = g.cmd_tx.as_ref() {
            if !fresh.is_empty() {
                let _ = tx.send(format!("SUBSCRIBE\t{}", fresh.join("\t")));
            }
        }
    }
    pub fn unsubscribe(&self, streams: &[String]) {
        let mut g = self.inner.lock().unwrap();
        let mut gone = Vec::new();
        for s in streams {
            if g.streams.remove(s) {
                gone.push(s.clone());
            }
        }
        if let Some(tx) = g.cmd_tx.as_ref() {
            if !gone.is_empty() {
                let _ = tx.send(format!("UNSUBSCRIBE\t{}", gone.join("\t")));
            }
        }
    }
    pub fn connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }
    pub fn stream_count(&self) -> usize {
        self.inner.lock().unwrap().streams.len()
    }
    pub fn last_error(&self) -> String {
        self.last_err.lock().unwrap().clone()
    }
}

pub fn new_ws(
    name: &str,
    url: &str,
    log: Logger,
    on_msg: Arc<dyn Fn(Vec<u8>) + Send + Sync>,
) -> WsHandle {
    WsHandle {
        name: name.to_string(),
        url: url.to_string(),
        log,
        on_msg,
        on_state: None,
        stale_after: Duration::from_secs(45),
        inner: Arc::new(Mutex::new(Inner {
            streams: BTreeSet::new(),
            id: 0,
            cmd_tx: None,
        })),
        connected: Arc::new(AtomicBool::new(false)),
        last_msg: Arc::new(AtomicI64::new(0)),
        reconnects: Arc::new(AtomicI64::new(0)),
        msgs: Arc::new(AtomicI64::new(0)),
        last_err: Arc::new(Mutex::new(String::new())),
    }
}

async fn send_cmd(
    sink: &mut WsSink,
    g: &Mutex<Inner>,
    method: &str,
    streams: &[String],
) -> Result<(), String> {
    let mut i = 0;
    while i < streams.len() {
        let j = (i + 100).min(streams.len());
        let id = {
            let mut inner = g.lock().unwrap();
            inner.id += 1;
            inner.id
        };
        let msg = serde_json::json!({"method": method, "params": &streams[i..j], "id": id});
        sink.send(Message::Text(msg.to_string()))
            .await
            .map_err(|e| e.to_string())?;
        i = j;
    }
    Ok(())
}

impl WsHandle {
    /// Runs until the task is cancelled, reconnecting with exponential backoff.
    pub async fn run(&self) {
        let mut backoff = Duration::from_secs(1);
        loop {
            let started = Instant::now();
            let res = self.session().await;
            self.connected.store(false, Ordering::SeqCst);
            if let Some(cb) = &self.on_state {
                cb(false);
            }
            {
                let mut le = self.last_err.lock().unwrap();
                *le = match &res {
                    Err(e) => e.clone(),
                    Ok(()) => "<nil>".to_string(),
                };
            }
            self.reconnects.fetch_add(1, Ordering::SeqCst);
            if started.elapsed() > Duration::from_secs(30) {
                backoff = Duration::from_secs(1);
            }
            self.log.log(
                2,
                "ws disconnected",
                &[
                    ("ws", self.name.clone()),
                    ("err", res.err().unwrap_or_default()),
                    ("retry_in", format!("{:?}", backoff)),
                ],
            );
            let jitter = Duration::from_millis(rand::thread_rng().gen_range(0..500));
            tokio::time::sleep(backoff + jitter).await;
            if backoff < Duration::from_secs(30) {
                backoff *= 2;
            }
        }
    }

    async fn session(&self) -> Result<(), String> {
        let (ws, _) = tokio_tungstenite::connect_async(&self.url)
            .await
            .map_err(|e| format!("dial: {}", e))?;
        let (mut sink, mut stream) = ws.split();
        let (ctx, mut cmd_rx) = mpsc::unbounded_channel::<String>();
        let all: Vec<String> = {
            let mut g = self.inner.lock().unwrap();
            let all: Vec<String> = g.streams.iter().cloned().collect();
            g.cmd_tx = Some(ctx);
            all
        };
        if !all.is_empty() {
            send_cmd(&mut sink, &self.inner, "SUBSCRIBE", &all).await?;
        }
        let all = all.len();
        let (close_tx, mut close_rx) = mpsc::unbounded_channel::<()>();
        // ping/heartbeat task is driven inside this loop via select! instead of a separate writer task
        // because we own the sink here.
        self.connected.store(true, Ordering::SeqCst);
        self.last_msg.store(crate::xt::now_ms(), Ordering::SeqCst);
        if let Some(cb) = &self.on_state {
            cb(true);
        }
        self.log.log(
            1,
            "ws connected",
            &[("ws", self.name.clone()), ("streams", all.to_string())],
        );
        let hb = {
            let mut h = Duration::from_secs(20);
            if !self.stale_after.is_zero() && self.stale_after / 3 < h {
                h = self.stale_after / 3;
            }
            if h < Duration::from_millis(100) {
                h = Duration::from_millis(100);
            }
            h
        };
        let mut ticker = tokio::time::interval(hb);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let result: Result<(), String> = {
            let dl = || {
                if self.inner.lock().unwrap().streams.is_empty() {
                    Duration::from_secs(300)
                } else {
                    self.stale_after
                }
            };
            loop {
                let read_fut = tokio::time::timeout(dl(), stream.next());
                tokio::select! {
                    _ = close_rx.recv() => { break Ok(()); }
                    cmd = cmd_rx.recv() => {
                        if let Some(cmd) = cmd {
                            let mut parts = cmd.splitn(2, '\t');
                            let method = parts.next().unwrap_or("");
                            let list: Vec<String> = parts.next().map(|s| s.split('\t').map(|x| x.to_string()).collect()).unwrap_or_default();
                            if let Err(e) = send_cmd(&mut sink, &self.inner, method, &list).await {
                                self.log.log(2, "ws subscribe failed (will resubscribe on reconnect)", &[("ws", self.name.clone()), ("err", e.clone())]);
                            }
                        }
                    }
                    _ = ticker.tick() => {
                        if let Err(e) = sink.send(Message::Ping(Vec::new())).await {
                            break Err(e.to_string());
                        }
                    }
                    r = read_fut => {
                        match r {
                            Err(_) => break Err("read timeout".to_string()),
                            Ok(None) => break Err("connection closed".to_string()),
                            Ok(Some(Err(e))) => break Err(e.to_string()),
                            Ok(Some(Ok(msg))) => {
                                match msg {
                                    Message::Text(t) => {
                                        self.last_msg.store(crate::xt::now_ms(), Ordering::SeqCst);
                                        self.msgs.fetch_add(1, Ordering::SeqCst);
                                        (self.on_msg)(t.as_bytes().to_vec());
                                    }
                                    Message::Binary(b) => {
                                        self.last_msg.store(crate::xt::now_ms(), Ordering::SeqCst);
                                        self.msgs.fetch_add(1, Ordering::SeqCst);
                                        (self.on_msg)(b);
                                    }
                                    Message::Ping(_) => {
                                        self.last_msg.store(crate::xt::now_ms(), Ordering::SeqCst);
                                    }
                                    Message::Close(_) => break Err("connection closed".to_string()),
                                    _ => {}
                                }
                            }
                        }
                    }
                }
            }
        };
        {
            let mut g = self.inner.lock().unwrap();
            g.cmd_tx = None;
        }
        let _ = close_tx.send(());
        let _ = sink.close().await;
        result
    }
}

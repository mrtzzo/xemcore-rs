//! Binance REST client (Go: internal/bn/rest.go).
use super::errors::*;
use crate::xt;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct Env {
    pub name: String,
    pub rest: String,
    pub ws: String,
    pub routed: bool,
}
pub fn mainnet() -> Env {
    Env {
        name: "mainnet".into(),
        rest: "https://fapi.binance.com".into(),
        ws: "wss://fstream.binance.com".into(),
        routed: true,
    }
}
pub fn demo() -> Env {
    Env {
        name: "demo".into(),
        rest: "https://demo-fapi.binance.com".into(),
        ws: "wss://demo-fstream.binance.com".into(),
        routed: false,
    }
}
pub const SAPI_BASE: &str = "https://api.binance.com";
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(12);

pub type Params = BTreeMap<String, String>;

/// Test safety switch: refuse state-changing requests to a real Binance host.
pub static BLOCK_REAL_WRITES: AtomicBool = AtomicBool::new(false);

pub struct Client {
    pub env: Env,
    pub sapi: String,
    pub key: String,
    pub secret: String,
    pub hc: reqwest::Client,
    pub timeout_ms: AtomicI64,
    pub offset: AtomicI64,
    mu: Mutex<Instant>,
    pub weight: AtomicI64,
    pub ban_until: AtomicI64,
    pub hard_until: AtomicI64,
    pub calls: AtomicI64,
    pub last_rtt: AtomicI64,
}

fn store_max(v: &AtomicI64, n: i64) {
    loop {
        let cur = v.load(Ordering::SeqCst);
        if n <= cur
            || v.compare_exchange(cur, n, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return;
        }
    }
}

fn is_real_host(base: &str) -> bool {
    let u = match url::Url::parse(base) {
        Ok(u) => u,
        Err(_) => return true,
    };
    let h = u.host_str().unwrap_or("").to_lowercase();
    h == "fapi.binance.com"
        || h == "api.binance.com"
        || h == "fstream.binance.com"
        || (h.ends_with(".binance.com") && !h.contains("demo") && !h.contains("testnet"))
}

fn urgent_request(method: &str, p: &Params) -> bool {
    method == "DELETE"
        || p.get("reduceOnly").map(|s| s == "true").unwrap_or(false)
        || p.get("closePosition").map(|s| s == "true").unwrap_or(false)
}

pub fn encode_params(p: &Params) -> String {
    let mut pairs: Vec<(String, String)> = p.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(k, v)| format!("{}={}", urlencoding::encode(k), urlencoding::encode(v)))
        .collect::<Vec<_>>()
        .join("&")
}

impl Client {
    pub fn new(env: Env, key: &str, secret: &str) -> Client {
        let hc = reqwest::Client::builder()
            .timeout(DEFAULT_TIMEOUT)
            .connect_timeout(Duration::from_secs(5))
            .pool_max_idle_per_host(4)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Client {
            env,
            sapi: SAPI_BASE.to_string(),
            key: key.to_string(),
            secret: secret.to_string(),
            hc,
            timeout_ms: AtomicI64::new(DEFAULT_TIMEOUT.as_millis() as i64),
            offset: AtomicI64::new(0),
            mu: Mutex::new(Instant::now() - Duration::from_secs(60)),
            weight: AtomicI64::new(0),
            ban_until: AtomicI64::new(0),
            hard_until: AtomicI64::new(0),
            calls: AtomicI64::new(0),
            last_rtt: AtomicI64::new(0),
        }
    }
    pub fn has_keys(&self) -> bool {
        !self.key.is_empty() && !self.secret.is_empty()
    }
    pub fn set_timeout(&self, d: Duration) {
        self.timeout_ms
            .store(d.as_millis() as i64, Ordering::SeqCst);
    }
    fn throttle(&self) {
        let mut last = self.mu.lock().unwrap();
        let elapsed = last.elapsed();
        let target = Duration::from_millis(40);
        if elapsed < target {
            std::thread::sleep(target - elapsed);
        }
        *last = Instant::now();
    }
    pub fn offset(&self) -> i64 {
        self.offset.load(Ordering::SeqCst)
    }
    /// Milliseconds until the local 429/IP-ban backoff expires (0 when not rate-limited).
    pub fn rate_limit_remaining_ms(&self) -> i64 {
        let now = xt::now_ms();
        let hard = self.hard_until.load(Ordering::SeqCst);
        let ban = self.ban_until.load(Ordering::SeqCst);
        hard.max(ban).saturating_sub(now).max(0)
    }

    pub async fn do_req(
        &self,
        method: &str,
        base: &str,
        path: &str,
        p: Option<&Params>,
        signed: bool,
    ) -> Result<Vec<u8>> {
        if BLOCK_REAL_WRITES.load(Ordering::SeqCst) && method != "GET" && is_real_host(base) {
            return Err(Error::NotSent(
                "BLOCKED: state-changing request to a real Binance host refused (test safety switch)".into(),
            ));
        }
        let mut p: Params = p.cloned().unwrap_or_default();
        let urgent = urgent_request(method, &p);
        let now_ms = xt::now_ms();
        let hard = self.hard_until.load(Ordering::SeqCst);
        if hard > now_ms {
            return Err(Error::NotSent(format!(
                "IP ban backoff active for another {}ms",
                hard - now_ms
            )));
        }
        let ban = self.ban_until.load(Ordering::SeqCst);
        if ban > now_ms && !urgent {
            return Err(Error::NotSent(format!(
                "rate-limit backoff active for another {}ms",
                ban - now_ms
            )));
        }
        if self.weight.load(Ordering::SeqCst) > 2000 && !urgent {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        // throttle (short synchronous mutex; sleep outside lock would be closer to Go, but 40ms max)
        self.throttle();
        if signed {
            if !self.has_keys() {
                return Err(Error::NotSent(
                    "no API credentials configured for this profile".into(),
                ));
            }
            p.insert(
                "timestamp".into(),
                (xt::now_ms() + self.offset.load(Ordering::SeqCst)).to_string(),
            );
            if !p.contains_key("recvWindow")
                || p.get("recvWindow").map(|s| s.is_empty()).unwrap_or(true)
            {
                p.insert("recvWindow".into(), "5000".into());
            }
        }
        let mut q = encode_params(&p);
        if signed {
            let mut mac = Hmac::<Sha256>::new_from_slice(self.secret.as_bytes())
                .map_err(|e| Error::Other(e.to_string()))?;
            mac.update(q.as_bytes());
            q.push_str("&signature=");
            q.push_str(&hex::encode(mac.finalize().into_bytes()));
        }
        let url = format!("{}{}?{}", base, path, q);
        let m = reqwest::Method::from_bytes(method.as_bytes())
            .map_err(|_| Error::NotSent("bad request".into()))?;
        let mut rb = self.hc.request(m, &url);
        if !self.key.is_empty() {
            rb = rb.header("X-MBX-APIKEY", &self.key);
        }
        let t0 = Instant::now();
        let resp = rb.send().await.map_err(|e| {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let msg = if e.is_timeout() {
                "timeout".to_string()
            } else if e.is_connect() {
                "connection error".to_string()
            } else {
                e.to_string()
                    .split(" for url")
                    .next()
                    .unwrap_or("transport error")
                    .to_string()
            };
            crate::tg::notify(
                "errors",
                &format!("[API ERROR] {} {} transport: {}", method, path, msg),
            );
            Error::Transport {
                op: format!("{} {}", method, path),
                err: msg,
            }
        })?;
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.last_rtt
            .store(t0.elapsed().as_millis() as i64, Ordering::SeqCst);
        let status = resp.status().as_u16() as i32;
        let headers = resp.headers().clone();
        let body = resp.bytes().await.map_err(|e| {
            crate::tg::notify(
                "errors",
                &format!("[API ERROR] {} {} response read: {}", method, path, e),
            );
            Error::Transport {
                op: format!("{} {} (reading response)", method, path),
                err: e.to_string(),
            }
        })?;
        let body = body.to_vec();
        if let Some(w) = headers.get("X-Mbx-Used-Weight-1m") {
            if let Ok(s) = w.to_str() {
                let n: i64 = s.parse().unwrap_or(0);
                self.weight.store(n, Ordering::SeqCst);
            }
        }
        if status == 429 || status == 418 {
            let ra: i64 = headers
                .get("Retry-After")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let ra = if ra <= 0 { 60 } else { ra };
            let until = xt::now_ms() + ra * 1000;
            store_max(&self.ban_until, until);
            if status == 418 {
                store_max(&self.hard_until, until);
            }
            crate::tg::notify(
                "errors",
                &format!(
                    "[API RATE LIMIT] {} {} HTTP {} ({}) backoff {}s",
                    method,
                    path,
                    status,
                    if status == 418 {
                        "IP ban"
                    } else {
                        "rate limit"
                    },
                    ra
                ),
            );
        }
        if status >= 400 {
            #[derive(serde::Deserialize, Default)]
            struct E {
                #[serde(default)]
                code: i32,
                #[serde(default)]
                msg: String,
            }
            let e: E = serde_json::from_slice(&body).unwrap_or_default();
            let msg = if e.msg.is_empty() {
                let s = String::from_utf8_lossy(&body);
                s.chars().take(200).collect::<String>()
            } else {
                e.msg
            };
            if status >= 500 {
                crate::tg::notify(
                    "errors",
                    &format!("[API ERROR] {} {} HTTP {}: {}", method, path, status, msg),
                );
            }
            return Err(Error::Api(APIError {
                http: status,
                code: e.code,
                msg,
            }));
        }
        Ok(body)
    }

    pub async fn get(&self, path: &str, p: Option<&Params>) -> Result<Vec<u8>> {
        self.do_req("GET", &self.env.rest, path, p, false).await
    }
    pub async fn signed(&self, method: &str, path: &str, p: Option<&Params>) -> Result<Vec<u8>> {
        self.do_req(method, &self.env.rest, path, p, true).await
    }
    pub async fn sapi_get(&self, path: &str, p: Option<&Params>) -> Result<Vec<u8>> {
        self.do_req("GET", &self.sapi, path, p, true).await
    }

    pub async fn sync_time(&self) -> Result<(i64, i64)> {
        let t0 = Instant::now();
        let b = self.get("/fapi/v1/time", None).await?;
        let t1 = Instant::now();
        #[derive(serde::Deserialize)]
        struct R {
            #[serde(rename = "serverTime")]
            server_time: i64,
        }
        let r: R = serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let rtt = (t1 - t0).as_millis() as i64;
        let t0ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
            - (t1 - t0).as_millis() as i64;
        let offset = r.server_time - (t0ms + rtt / 2);
        self.offset.store(offset, Ordering::SeqCst);
        Ok((offset, rtt))
    }
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct SymbolInfo {
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub contract: String,
    #[serde(default)]
    pub base: String,
    #[serde(default)]
    pub quote: String,
    #[serde(default)]
    pub price_prec: i64,
    #[serde(default)]
    pub qty_prec: i64,
    #[serde(default)]
    pub tick: f64,
    #[serde(default)]
    pub step: f64,
    #[serde(default)]
    pub min_qty: f64,
    #[serde(default)]
    pub max_qty: f64,
    #[serde(default)]
    pub min_notional: f64,
    #[serde(default)]
    pub min_price: f64,
    #[serde(default)]
    pub max_price: f64,
    #[serde(default)]
    pub market_step: f64,
    #[serde(default)]
    pub market_min_qty: f64,
    #[serde(default)]
    pub market_max_qty: f64,
}

pub fn rs(m: &serde_json::Value) -> f64 {
    match m {
        serde_json::Value::String(s) => xt::f(s),
        serde_json::Value::Number(n) => n.as_f64().unwrap_or(0.0),
        _ => 0.0,
    }
}

impl Client {
    pub async fn exchange_info(&self) -> Result<Vec<SymbolInfo>> {
        let b = self.get("/fapi/v1/exchangeInfo", None).await?;
        let v: serde_json::Value =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let mut out = Vec::new();
        if let Some(arr) = v.get("symbols").and_then(|x| x.as_array()) {
            for s in arr {
                let gs = |k: &str| s.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
                let gi = |k: &str| s.get(k).and_then(|x| x.as_i64()).unwrap_or(0);
                let mut si = SymbolInfo {
                    symbol: gs("symbol"),
                    status: gs("status"),
                    contract: gs("contractType"),
                    base: gs("baseAsset"),
                    quote: gs("quoteAsset"),
                    price_prec: gi("pricePrecision"),
                    qty_prec: gi("quantityPrecision"),
                    ..Default::default()
                };
                if let Some(filters) = s.get("filters").and_then(|x| x.as_array()) {
                    for f in filters {
                        let strf = |k: &str| parse_payload_num(k, f);
                        match f.get("filterType").and_then(|x| x.as_str()).unwrap_or("") {
                            "PRICE_FILTER" => {
                                si.tick = strf("tickSize")?;
                                si.min_price = strf("minPrice")?;
                                si.max_price = strf("maxPrice")?;
                            }
                            "LOT_SIZE" => {
                                si.step = strf("stepSize")?;
                                si.min_qty = strf("minQty")?;
                                si.max_qty = strf("maxQty")?;
                            }
                            // MARKET_LOT_SIZE is a separate filter from LOT_SIZE on Binance: market orders
                            // must respect its step/min/max, which can be looser than LOT_SIZE.
                            "MARKET_LOT_SIZE" => {
                                si.market_step = strf("stepSize")?;
                                si.market_min_qty = strf("minQty")?;
                                si.market_max_qty = strf("maxQty")?;
                            }
                            "MIN_NOTIONAL" => si.min_notional = strf("notional")?,
                            _ => {}
                        }
                    }
                }
                out.push(si);
            }
        }
        Ok(out)
    }

    pub async fn klines(
        &self,
        sym: &str,
        iv: &str,
        start: i64,
        end: i64,
        limit: i64,
    ) -> Result<Vec<xt::Event>> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        p.insert("interval".into(), iv.into());
        if start > 0 {
            p.insert("startTime".into(), start.to_string());
        }
        if end > 0 {
            p.insert("endTime".into(), end.to_string());
        }
        if limit > 0 {
            p.insert("limit".into(), limit.to_string());
        }
        let b = self.get("/fapi/v1/klines", Some(&p)).await?;
        let raw: Vec<Vec<serde_json::Value>> =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let now = xt::now_ms() + self.offset.load(Ordering::SeqCst);
        let mut out = Vec::with_capacity(raw.len());
        for r in raw {
            if r.len() < 7 {
                continue;
            }
            let t = r[0].as_i64().unwrap_or(0);
            let ct = r[6].as_i64().unwrap_or(0);
            out.push(xt::Event {
                typ: "candle".into(),
                symbol: sym.into(),
                interval: iv.into(),
                ts: t,
                o: rs(&r[1]),
                h: rs(&r[2]),
                l: rs(&r[3]),
                c: rs(&r[4]),
                v: rs(&r[5]),
                closed: ct < now,
                ..Default::default()
            });
        }
        Ok(out)
    }
}

#[derive(Clone, Debug, Default)]
pub struct AggTrade {
    pub id: i64,
    pub price: f64,
    pub qty: f64,
    pub t: i64,
    pub maker: bool,
}

impl Client {
    pub async fn agg_trades(
        &self,
        sym: &str,
        start: i64,
        end: i64,
        from_id: i64,
        limit: i64,
    ) -> Result<Vec<AggTrade>> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        if from_id > 0 {
            p.insert("fromId".into(), from_id.to_string());
        } else {
            if start > 0 {
                p.insert("startTime".into(), start.to_string());
            }
            if end > 0 {
                p.insert("endTime".into(), end.to_string());
            }
        }
        if limit > 0 {
            p.insert("limit".into(), limit.min(1000).to_string());
        }
        let b = self.get("/fapi/v1/aggTrades", Some(&p)).await?;
        #[derive(serde::Deserialize)]
        struct Row {
            a: i64,
            p: String,
            q: String,
            #[serde(rename = "T")]
            t: i64,
            #[serde(rename = "m")]
            maker: bool,
        }
        let raw: Vec<Row> = serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let mut out: Vec<AggTrade> = raw
            .into_iter()
            .map(|r| AggTrade {
                id: r.a,
                price: xt::f(&r.p),
                qty: xt::f(&r.q),
                t: r.t,
                maker: r.maker,
            })
            .collect();
        if !out.windows(2).all(|w| w[0].id <= w[1].id) {
            out.sort_by(|a, b| a.id.cmp(&b.id));
        }
        Ok(out)
    }
}

#[derive(Clone, Debug, Default)]
pub struct FundingPoint {
    pub t: i64,
    pub rate: f64,
    pub mark: f64,
}

pub fn finite_decimal(s: &str) -> Option<f64> {
    let x: f64 = s.trim().parse().ok()?;
    if x.is_nan() || x.is_infinite() {
        None
    } else {
        Some(x)
    }
}

impl Client {
    pub async fn funding_rates(
        &self,
        sym: &str,
        start: i64,
        end: i64,
    ) -> Result<Vec<FundingPoint>> {
        const PAGE_SIZE: usize = 1000;
        // Callers may pass 0 to mean "default range": never send startTime=0/endTime=0 (the exchange
        // returns all history; the old guard then saw an empty filtered page and failed).
        let now = xt::now_ms() + self.offset.load(Ordering::SeqCst);
        let end = if end <= 0 { now } else { end };
        let start = if start <= 0 {
            end - 7 * 24 * 3600 * 1000 + 1
        } else {
            start
        };
        if start > end {
            return Ok(Vec::new());
        }
        let mut out: Vec<FundingPoint> = Vec::new();
        let mut start = start;
        while start <= end {
            let mut p = Params::new();
            p.insert("symbol".into(), sym.into());
            p.insert("startTime".into(), start.to_string());
            p.insert("endTime".into(), end.to_string());
            p.insert("limit".into(), "1000".into());
            let b = match self.get("/fapi/v1/fundingRate", Some(&p)).await {
                Ok(b) => b,
                Err(e) => return Err(e),
            };
            #[derive(serde::Deserialize)]
            struct Row {
                #[serde(rename = "fundingTime")]
                t: i64,
                #[serde(rename = "fundingRate")]
                rate: String,
                #[serde(rename = "markPrice")]
                mark: String,
            }
            let mut raw: Vec<Row> =
                serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
            if raw.is_empty() {
                break;
            }
            if !raw.windows(2).all(|w| w[0].t <= w[1].t) {
                raw.sort_by(|a, b| a.t.cmp(&b.t));
            }
            let raw_len = raw.len();
            let mut page_last: Option<i64> = None;
            for r in &raw {
                page_last = Some(page_last.map_or(r.t, |x| x.max(r.t)));
                if r.t < start || r.t > end || out.last().map(|x| x.t == r.t).unwrap_or(false) {
                    continue;
                }
                let rate = match finite_decimal(&r.rate) {
                    Some(x) => x,
                    None => {
                        return Err(Error::Other(format!(
                            "fundingRate {}: invalid rate at {}",
                            sym, r.t
                        )));
                    }
                };
                let mark = finite_decimal(&r.mark).unwrap_or(0.0);
                out.push(FundingPoint { t: r.t, rate, mark });
            }
            let last = match page_last {
                Some(t) => t,
                None => break,
            };
            if last >= end || raw_len < PAGE_SIZE {
                break;
            }
            start = last + 1;
        }
        Ok(out)
    }
}

#[derive(Clone, Debug, Default)]
pub struct Premium {
    pub mark: f64,
    pub index: f64,
    pub rate: f64,
    pub next_funding: i64,
    pub time: i64,
}

#[derive(serde::Deserialize)]
struct PremiumRow {
    #[serde(default)]
    symbol: String,
    #[serde(rename = "markPrice", default)]
    mark: String,
    #[serde(rename = "indexPrice", default)]
    index: String,
    #[serde(rename = "lastFundingRate", default)]
    rate: String,
    #[serde(rename = "nextFundingTime", default)]
    next: i64,
    #[serde(default)]
    time: i64,
}
impl PremiumRow {
    fn value(&self) -> Result<Premium> {
        Ok(Premium {
            mark: strict_num("markPrice", &self.mark)?,
            index: strict_num("indexPrice", &self.index)?,
            rate: strict_num("lastFundingRate", &self.rate)?,
            next_funding: self.next,
            time: self.time,
        })
    }
}

impl Client {
    pub async fn premium_index(&self, sym: &str) -> Result<Premium> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        let b = self.get("/fapi/v1/premiumIndex", Some(&p)).await?;
        let r: PremiumRow = serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        r.value()
    }
    pub async fn premium_indexes(&self) -> Result<std::collections::HashMap<String, Premium>> {
        let b = self.get("/fapi/v1/premiumIndex", None).await?;
        let rows: Vec<PremiumRow> =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let mut out = std::collections::HashMap::new();
        for r in rows {
            out.insert(r.symbol.clone(), r.value()?);
        }
        Ok(out)
    }
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
pub struct Ticker24h {
    #[serde(default, rename = "lastPrice")]
    pub last_price: String,
    #[serde(default, rename = "openPrice")]
    pub open_price: String,
    #[serde(default, rename = "priceChangePercent")]
    pub change_pct: String,
    #[serde(default, rename = "highPrice")]
    pub high_price: String,
    #[serde(default, rename = "lowPrice")]
    pub low_price: String,
    #[serde(default, rename = "priceChange")]
    pub price_change: String,
    #[serde(default, rename = "quoteVolume")]
    pub quote_volume: String,
}

impl Ticker24h {
    /// Returns `(last, 24h change %)` computed from the absolute `priceChange` when available
    /// (more reliable for arbitrary 24h windows), falling back to Binance's `priceChangePercent`.
    pub fn parsed(&self) -> Option<(f64, f64)> {
        let last = self.last_price.parse::<f64>().ok().filter(|v| *v > 0.0)?;
        let open = self.open_price.parse::<f64>().ok().unwrap_or(0.0);
        let change = self.price_change.parse::<f64>().ok();
        if let (Some(c), true) = (change, open > 0.0) {
            return Some((last, c / open * 100.0));
        }
        let pct = self.change_pct.parse::<f64>().ok()?;
        Some((last, pct))
    }
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Ticker {
    pub price: f64,
    pub time: i64,
}
#[derive(serde::Deserialize)]
struct TickerRow {
    #[serde(default)]
    symbol: String,
    #[serde(default)]
    price: String,
    #[serde(default)]
    time: i64,
}

impl Client {
    pub async fn open_interest(&self, sym: &str) -> Result<f64> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        let b = self.get("/fapi/v1/openInterest", Some(&p)).await?;
        #[derive(serde::Deserialize)]
        struct R {
            #[serde(rename = "openInterest", default)]
            oi: String,
        }
        let r: R = serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        strict_num("openInterest", &r.oi)
    }
    pub async fn ticker_24hr(&self, sym: &str) -> Result<Ticker24h> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        let b = self.get("/fapi/v1/ticker/24hr", Some(&p)).await?;
        serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))
    }
    pub async fn ticker(&self, sym: &str) -> Result<Ticker> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        let b = self.get("/fapi/v1/ticker/price", Some(&p)).await?;
        let r: TickerRow = serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        Ok(Ticker {
            price: strict_num("price", &r.price)?,
            time: r.time,
        })
    }
    pub async fn ticker_price(&self, sym: &str) -> Result<f64> {
        Ok(self.ticker(sym).await?.price)
    }
    pub async fn ticker_prices(&self) -> Result<std::collections::HashMap<String, Ticker>> {
        let b = self.get("/fapi/v1/ticker/price", None).await?;
        let rows: Vec<TickerRow> =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let mut out = std::collections::HashMap::new();
        for r in rows {
            out.insert(
                r.symbol.clone(),
                Ticker {
                    price: strict_num("price", &r.price)?,
                    time: r.time,
                },
            );
        }
        Ok(out)
    }
}

#[derive(Clone, Debug, Default)]
pub struct ExPos {
    pub symbol: String,
    pub amt: f64,
    pub entry: f64,
    pub mark: f64,
    pub liq: f64,
    pub margin: f64,
    pub lev: i64,
    pub isolated: bool,
}

impl Client {
    pub async fn position_risk(&self) -> Result<Vec<ExPos>> {
        let b = self.signed("GET", "/fapi/v2/positionRisk", None).await?;
        let raw: Vec<serde_json::Value> =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        parse_positions(&raw)
    }

    pub async fn balance(&self) -> Result<(f64, f64)> {
        let b = self.signed("GET", "/fapi/v2/balance", None).await?;
        #[derive(serde::Deserialize)]
        struct Row {
            #[serde(default)]
            asset: String,
            #[serde(default)]
            balance: String,
            #[serde(rename = "availableBalance", default)]
            avail: String,
        }
        let raw: Vec<Row> = serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        for r in raw {
            if r.asset == "USDT" {
                return Ok((
                    strict_num("balance", &r.balance)?,
                    strict_num("availableBalance", &r.avail)?,
                ));
            }
        }
        Err(Error::Other("USDT balance row not found".into()))
    }

    pub async fn set_leverage(&self, sym: &str, lev: i64) -> Result<()> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        p.insert("leverage".into(), lev.to_string());
        self.signed("POST", "/fapi/v1/leverage", Some(&p)).await?;
        Ok(())
    }
    pub async fn set_margin_type(&self, sym: &str, mt: &str) -> Result<()> {
        // ehm... margin config is separate from payload construction: normalize through the pure
        // conversion layer (CROSS/CROSSED -> CROSSED, ISOLATED preserved). Invalid values fail loudly.
        let exchange = crate::eng::margin::to_exchange_margin_mode(mt)
            .map_err(|e| Error::Other(e.to_string()))?;
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        p.insert("marginType".into(), exchange.into());
        match self.signed("POST", "/fapi/v1/marginType", Some(&p)).await {
            Ok(_) => Ok(()),
            Err(Error::Api(ae)) if ae.code == -4046 => Ok(()),
            Err(e) => Err(e),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct DepthResp {
    pub last_update_id: i64,
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct OrderResp {
    #[serde(default)]
    pub order_id: i64,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub avg_price: f64,
    #[serde(default)]
    pub exec_qty: f64,
    #[serde(default)]
    pub price: f64,
    #[serde(default)]
    pub orig_qty: f64,
    #[serde(default)]
    pub client_id: String,
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub side: String,
    #[serde(default)]
    pub reduce_only: bool,
    #[serde(default)]
    pub update_time: i64,
}

/// Strict numeric parser for order payloads: a missing/null or empty field is zero, but a
/// present malformed/non-finite value is a decode error (never silently zero).
fn parse_payload_num(key: &str, r: &serde_json::Value) -> Result<f64> {
    match r.get(key) {
        None | Some(serde_json::Value::Null) => Ok(0.0),
        Some(serde_json::Value::Number(n)) => n
            .as_f64()
            .filter(|x| x.is_finite())
            .ok_or_else(|| Error::Decode(format!("invalid number in {}", key))),
        Some(serde_json::Value::String(s)) => {
            if s.trim().is_empty() {
                Ok(0.0)
            } else {
                strict_num(key, s)
            }
        }
        _ => Err(Error::Decode(format!("invalid number in {}", key))),
    }
}

fn parse_payload_i64(key: &str, r: &serde_json::Value) -> Result<i64> {
    match r.get(key) {
        None | Some(serde_json::Value::Null) => Ok(0),
        Some(serde_json::Value::Number(n)) => n
            .as_i64()
            .ok_or_else(|| Error::Decode(format!("invalid integer in {}", key))),
        Some(serde_json::Value::String(s)) => {
            if s.trim().is_empty() {
                Ok(0)
            } else {
                s.trim()
                    .parse::<i64>()
                    .map_err(|_| Error::Decode(format!("invalid integer in {}: {:?}", key, s)))
            }
        }
        _ => Err(Error::Decode(format!("invalid integer in {}", key))),
    }
}

pub fn parse_order(b: &[u8]) -> Result<OrderResp> {
    let r: serde_json::Value =
        serde_json::from_slice(b).map_err(|e| Error::Decode(e.to_string()))?;
    let gs = |k: &str| r.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
    let id = parse_payload_i64("orderId", &r)?;
    let cid = gs("clientOrderId");
    if id == 0 && cid.is_empty() {
        return Err(Error::Decode(
            "order response has neither orderId nor clientOrderId".into(),
        ));
    }
    Ok(OrderResp {
        order_id: id,
        status: gs("status"),
        avg_price: parse_payload_num("avgPrice", &r)?,
        exec_qty: parse_payload_num("executedQty", &r)?,
        price: parse_payload_num("price", &r)?,
        orig_qty: parse_payload_num("origQty", &r)?,
        client_id: cid,
        symbol: gs("symbol"),
        side: gs("side"),
        reduce_only: match r.get("reduceOnly") {
            None | Some(serde_json::Value::Null) => false,
            Some(serde_json::Value::Bool(b)) => *b,
            _ => return Err(Error::Decode("invalid boolean in reduceOnly".into())),
        },
        update_time: parse_payload_i64("updateTime", &r)?,
    })
}

impl Client {
    pub async fn new_order(&self, p: &mut Params) -> Result<OrderResp> {
        p.insert("newOrderRespType".into(), "RESULT".into());
        let b = self.signed("POST", "/fapi/v1/order", Some(p)).await?;
        parse_order(&b)
    }
    /// Amend an existing futures order (PUT /fapi/v1/order). The exchange rejects edits that
    /// change the order symbol/side; only price/quantity/stop price are sent by the adapter.
    pub async fn amend_order(&self, p: &mut Params) -> Result<OrderResp> {
        let b = self.signed("PUT", "/fapi/v1/order", Some(p)).await?;
        parse_order(&b)
    }
    /// Submit several orders in one request (POST /fapi/v1/batchOrders).
    pub async fn batch_orders(&self, orders: &[Params]) -> Result<Vec<OrderResp>> {
        let mut arr = Vec::new();
        for p in orders {
            let mut m = serde_json::Map::new();
            for (k, v) in p {
                m.insert(k.clone(), serde_json::Value::String(v.clone()));
            }
            arr.push(serde_json::Value::Object(m));
        }
        let mut p = Params::new();
        p.insert(
            "batchOrders".into(),
            serde_json::to_string(&arr).map_err(|e| Error::Decode(e.to_string()))?,
        );
        let b = self.signed("POST", "/fapi/v1/batchOrders", Some(&p)).await?;
        let raw: Vec<serde_json::Value> =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let mut out = Vec::new();
        for v in raw {
            out.push(parse_order(serde_json::to_string(&v).unwrap_or_default().as_bytes())?);
        }
        Ok(out)
    }
    /// Full orderbook snapshot (REST /fapi/v1/depth, max limit 1000).
    pub async fn depth(&self, sym: &str, limit: i64) -> Result<DepthResp> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        p.insert("limit".into(), limit.clamp(1, 1000).to_string());
        let b = self.get("/fapi/v1/depth", Some(&p)).await?;
        let v: serde_json::Value =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let parse_side = |key: &str| -> Result<Vec<(f64, f64)>> {
            let mut out = Vec::new();
            if let Some(arr) = v.get(key).and_then(|x| x.as_array()) {
                for row in arr {
                    let a = row.as_array().ok_or_else(|| Error::Decode(format!("bad depth {}", key)))?;
                    if a.len() < 2 {
                        continue;
                    }
                    let p = strict_num("price", a[0].as_str().unwrap_or(""))?;
                    let q = strict_num("qty", a[1].as_str().unwrap_or(""))?;
                    out.push((p, q));
                }
            }
            Ok(out)
        };
        Ok(DepthResp {
            last_update_id: parse_payload_i64("lastUpdateId", &v)?,
            bids: parse_side("bids")?,
            asks: parse_side("asks")?,
        })
    }
    pub async fn get_order(&self, sym: &str, id: i64) -> Result<OrderResp> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        p.insert("orderId".into(), id.to_string());
        let b = self.signed("GET", "/fapi/v1/order", Some(&p)).await?;
        parse_order(&b)
    }
    pub async fn get_order_by_cid(&self, sym: &str, cid: &str) -> Result<OrderResp> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        p.insert("origClientOrderId".into(), cid.into());
        let b = self.signed("GET", "/fapi/v1/order", Some(&p)).await?;
        parse_order(&b)
    }
    pub async fn cancel_order_by_cid(&self, sym: &str, cid: &str) -> Result<OrderResp> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        p.insert("origClientOrderId".into(), cid.into());
        let b = self.signed("DELETE", "/fapi/v1/order", Some(&p)).await?;
        parse_order(&b)
    }
    pub async fn cancel_order(&self, sym: &str, id: i64) -> Result<()> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        p.insert("orderId".into(), id.to_string());
        self.signed("DELETE", "/fapi/v1/order", Some(&p)).await?;
        Ok(())
    }
    pub async fn cancel_all_orders(&self, sym: &str) -> Result<()> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        self.signed("DELETE", "/fapi/v1/allOpenOrders", Some(&p))
            .await?;
        Ok(())
    }
    pub async fn open_orders(&self, sym: &str) -> Result<Vec<OrderResp>> {
        let mut p = Params::new();
        if !sym.is_empty() {
            p.insert("symbol".into(), sym.into());
        }
        let b = self.signed("GET", "/fapi/v1/openOrders", Some(&p)).await?;
        let raw: Vec<serde_json::Value> =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let mut out = Vec::with_capacity(raw.len());
        for r in raw {
            // A malformed order row must fail the snapshot, never silently disappear.
            let b = serde_json::to_vec(&r).map_err(|e| Error::Decode(e.to_string()))?;
            out.push(parse_order(&b)?);
        }
        Ok(out)
    }
    pub async fn new_algo(&self, p: &mut Params) -> Result<String> {
        p.insert("algoType".into(), "CONDITIONAL".into());
        let b = self.signed("POST", "/fapi/v1/algoOrder", Some(p)).await?;
        let r: serde_json::Value =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let id = match r.get("algoId") {
            Some(serde_json::Value::Number(n)) => n.to_string(),
            Some(serde_json::Value::String(s)) => s.clone(),
            _ => String::new(),
        };
        if id.is_empty() {
            return Err(Error::Decode(format!(
                "algoOrder response had no algoId: {}",
                String::from_utf8_lossy(&b)
            )));
        }
        Ok(id)
    }
    pub async fn cancel_algo(&self, id: &str) -> Result<()> {
        let mut p = Params::new();
        p.insert("algoId".into(), id.into());
        self.signed("DELETE", "/fapi/v1/algoOrder", Some(&p))
            .await?;
        Ok(())
    }
    pub async fn cancel_all_algo(&self, sym: &str) -> Result<()> {
        let mut p = Params::new();
        p.insert("symbol".into(), sym.into());
        self.signed("DELETE", "/fapi/v1/algoOpenOrders", Some(&p))
            .await?;
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct AlgoOrder {
    pub id: String,
    pub cid: String,
    pub symbol: String,
    pub typ: String,
    pub side: String,
    pub trigger: f64,
    /// Quantity covered (0 = closePosition mode when the exchange reports it).
    pub qty: f64,
    pub close_position: bool,
    pub reduce_only: bool,
}

impl Client {
    pub async fn open_algo_orders(&self, sym: &str) -> Result<Vec<AlgoOrder>> {
        let mut p = Params::new();
        if !sym.is_empty() {
            p.insert("symbol".into(), sym.into());
        }
        let b = self
            .signed("GET", "/fapi/v1/openAlgoOrders", Some(&p))
            .await?;
        let raw: Vec<serde_json::Value> =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let mut out = Vec::with_capacity(raw.len());
        for r in raw {
            let gs = |k: &str| r.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
            let mut t = gs("orderType");
            if t.is_empty() {
                t = gs("type");
            }
            let id = match r.get("algoId") {
                Some(serde_json::Value::Number(n)) => n.to_string(),
                Some(serde_json::Value::String(s)) => s.trim().to_string(),
                _ => String::new(),
            };
            if id.is_empty() {
                return Err(Error::Decode("algo order without algoId".into()));
            }
            let trigger = parse_payload_num("triggerPrice", &r)?;
            let qty = parse_payload_num("quantity", &r)?;
            let close_position = match r.get("closePosition") {
                None | Some(serde_json::Value::Null) => false,
                Some(serde_json::Value::Bool(b)) => *b,
                Some(serde_json::Value::String(s)) => s.eq_ignore_ascii_case("true"),
                _ => return Err(Error::Decode("invalid boolean in closePosition".into())),
            };
            let reduce_only = match r.get("reduceOnly") {
                None | Some(serde_json::Value::Null) => false,
                Some(serde_json::Value::Bool(b)) => *b,
                Some(serde_json::Value::String(s)) => s.eq_ignore_ascii_case("true"),
                _ => return Err(Error::Decode("invalid boolean in reduceOnly".into())),
            };
            out.push(AlgoOrder {
                id,
                cid: gs("clientAlgoId"),
                symbol: gs("symbol"),
                typ: t,
                side: gs("side"),
                trigger,
                qty,
                close_position,
                reduce_only,
            });
        }
        Ok(out)
    }
    pub async fn open_algo(&self, sym: &str) -> Result<Vec<String>> {
        let mut p = Params::new();
        if !sym.is_empty() {
            p.insert("symbol".into(), sym.into());
        }
        let b = self
            .signed("GET", "/fapi/v1/openAlgoOrders", Some(&p))
            .await?;
        let raw: Vec<serde_json::Value> =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let mut ids = Vec::with_capacity(raw.len());
        for r in raw {
            let id = match r.get("algoId") {
                Some(serde_json::Value::Number(n)) => n.to_string(),
                Some(serde_json::Value::String(s)) => s.trim().to_string(),
                _ => String::new(),
            };
            if id.is_empty() {
                return Err(Error::Decode("algo order without algoId".into()));
            }
            ids.push(id);
        }
        Ok(ids)
    }
}

#[derive(Clone, Debug, Default)]
pub struct UserTrade {
    pub id: i64,
    pub order_id: i64,
    pub position_side: String,
    pub side: String,
    pub price: f64,
    pub qty: f64,
    pub pnl: f64,
    pub fee: f64,
    pub fee_asset: String,
    pub time: i64,
}

impl Client {
    /// Fills in ID order, from start up to a fixed exchange-clock cutoff.
    pub async fn user_trades(&self, sym: &str, start: i64) -> Result<Vec<UserTrade>> {
        use chrono::{Datelike, TimeZone, Utc};
        let snapshot = Utc
            .timestamp_millis_opt(xt::now_ms() + self.offset.load(Ordering::SeqCst))
            .unwrap();
        let end = snapshot.timestamp_millis();
        const WEEK: i64 = 7 * 24 * 3600 * 1000;
        const PAGE_SIZE: usize = 1000;
        let mut start = if start <= 0 {
            end - WEEK + 1
        } else {
            start.max((snapshot - chrono::Duration::days(183)).timestamp_millis())
        };
        // Go: snapshot.AddDate(0,-6,0): approximate via calendar months
        if start > end {
            return Ok(Vec::new());
        }
        let mut out: Vec<UserTrade> = Vec::new();
        let mut window = start;
        let mut cursor: i64 = 0;
        let mut last_t: i64 = 0;
        loop {
            let mut p = Params::new();
            p.insert("symbol".into(), sym.into());
            p.insert("limit".into(), "1000".into());
            let mut until = end;
            if cursor > 0 {
                p.insert("fromId".into(), cursor.to_string());
            } else {
                until = end.min(window + WEEK - 1);
                p.insert("startTime".into(), window.to_string());
                p.insert("endTime".into(), until.to_string());
            }
            let b = self.signed("GET", "/fapi/v1/userTrades", Some(&p)).await?;
            let mut raw: Vec<serde_json::Value> =
                serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
            if raw.is_empty() {
                if cursor != 0 || until == end {
                    return Ok(out);
                }
                window = until + 1;
                continue;
            }
            let gs = |r: &serde_json::Value, k: &str| {
                r.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string()
            };
            let gi =
                |r: &serde_json::Value, k: &str| r.get(k).and_then(|x| x.as_i64()).unwrap_or(0);
            let idv = |r: &serde_json::Value| gi(r, "id");
            if !raw.windows(2).all(|w| idv(&w[0]) <= idv(&w[1])) {
                raw.sort_by_key(|r| idv(r));
            }
            let mut prev_id = cursor - 1;
            let mut high_id = cursor - 1;
            let mut past_end = false;
            for r in &raw {
                let id = gi(r, "id");
                let rsym = gs(r, "symbol");
                if id < 0 || (!rsym.is_empty() && rsym != sym) {
                    return Err(Error::Other(format!(
                        "userTrades {}: invalid fill identity at id {}",
                        sym, id
                    )));
                }
                if id <= high_id {
                    continue;
                }
                high_id = id;
                let time = gi(r, "time");
                if time < window {
                    if last_t != 0 {
                        return Err(Error::Other(format!(
                            "userTrades {}: time went backwards at id {}",
                            sym, id
                        )));
                    }
                    continue;
                }
                if time > end {
                    past_end = true;
                    continue;
                }
                if (cursor == 0 && time > until) || past_end || time < last_t {
                    return Err(Error::Other(format!(
                        "userTrades {}: unexpected time {} at id {}",
                        sym, time, id
                    )));
                }
                let side = gs(r, "side");
                let price = finite_decimal(&gs(r, "price"));
                let qty = finite_decimal(&gs(r, "qty"));
                let pnl = finite_decimal(&gs(r, "realizedPnl"));
                let (price, qty, pnl) = match (price, qty, pnl) {
                    (Some(a), Some(b), Some(c))
                        if a > 0.0 && b > 0.0 && (side == "BUY" || side == "SELL") =>
                    {
                        (a, b, c)
                    }
                    _ => {
                        return Err(Error::Other(format!(
                            "userTrades {}: malformed fill at id {}",
                            sym, id
                        )));
                    }
                };
                let comm = gs(r, "commission");
                let (fee, fee_asset) = if comm.trim().is_empty() {
                    (0.0, String::new())
                } else {
                    let f = finite_decimal(&comm).ok_or_else(|| {
                        Error::Decode(format!(
                            "userTrades {}: invalid commission {:?} at id {}",
                            sym, comm, id
                        ))
                    })?;
                    (f, gs(r, "commissionAsset"))
                };
                out.push(UserTrade {
                    id,
                    order_id: gi(r, "orderId"),
                    position_side: gs(r, "positionSide"),
                    side,
                    price,
                    qty,
                    pnl,
                    fee,
                    fee_asset,
                    time,
                });
                last_t = time;
            }
            if high_id <= prev_id || (cursor == 0 && last_t == 0 && !past_end) {
                return Err(Error::Other(format!(
                    "userTrades {}: non-advancing page for cursor {}",
                    sym, cursor
                )));
            }
            if past_end
                || high_id == i64::MAX
                || (cursor == 0 && until == end && raw.len() < PAGE_SIZE)
            {
                return Ok(out);
            }
            cursor = high_id + 1;
            let _ = (&mut prev_id, &mut start);
        }
    }

    pub async fn futures_account(&self) -> Result<(bool, f64)> {
        let b = self.signed("GET", "/fapi/v2/account", None).await?;
        #[derive(serde::Deserialize)]
        struct R {
            #[serde(rename = "canTrade", default)]
            can_trade: bool,
            #[serde(rename = "totalWalletBalance", default)]
            wallet: String,
        }
        let r: R = serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        Ok((r.can_trade, xt::f(&r.wallet)))
    }
    pub async fn api_restrictions(&self) -> Result<serde_json::Map<String, serde_json::Value>> {
        let b = self
            .sapi_get("/sapi/v1/account/apiRestrictions", None)
            .await?;
        serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))
    }
    pub async fn spot_uid(&self) -> Result<String> {
        let mut p = Params::new();
        p.insert("omitZeroBalances".into(), "true".into());
        let b = self.sapi_get("/api/v3/account", Some(&p)).await?;
        let r: serde_json::Value =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        Ok(match r.get("uid") {
            Some(serde_json::Value::Number(n)) => n.to_string(),
            Some(serde_json::Value::String(s)) => s.clone(),
            _ => String::new(),
        })
    }
    /// listenKey lifecycle is authenticated by the X-MBX-APIKEY header only. This matches the
    /// official binance-connector-rust USDⓈ-M module (`signed = false` for all three calls).
    async fn listen_key_req(&self, method: &str, p: Option<&Params>) -> Result<Vec<u8>> {
        if !self.has_keys() {
            return Err(Error::NotSent(
                "no API credentials configured for this profile".into(),
            ));
        }
        self.do_req(method, &self.env.rest, "/fapi/v1/listenKey", p, false)
            .await
    }
    pub async fn start_listen_key(&self) -> Result<String> {
        let b = self.listen_key_req("POST", None).await?;
        let r: serde_json::Value =
            serde_json::from_slice(&b).map_err(|e| Error::Decode(e.to_string()))?;
        let key = r
            .get("listenKey")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        if key.is_empty() {
            return Err(Error::Decode("no listenKey in response".into()));
        }
        Ok(key)
    }
    pub async fn keep_alive_listen_key(&self) -> Result<()> {
        self.listen_key_req("PUT", None).await?;
        Ok(())
    }
    pub async fn keep_alive_listen_key_for(&self, key: &str) -> Result<()> {
        // Official connector sends no listenKey query parameter (the key is bound to the API key
        // session). Keep the named method for compatibility; still pass only when required by the
        // endpoint contract (none).
        let _ = key;
        self.listen_key_req("PUT", None).await?;
        Ok(())
    }
    pub async fn close_listen_key(&self) -> Result<()> {
        self.listen_key_req("DELETE", None).await?;
        Ok(())
    }
    pub async fn close_listen_key_for(&self, key: &str) -> Result<()> {
        let _ = key;
        self.listen_key_req("DELETE", None).await?;
        Ok(())
    }
}

/// Parses a required exchange number; a missing or malformed value is an error, never zero.
fn strict_num(key: &str, v: &str) -> Result<f64> {
    match v.trim().parse::<f64>() {
        Ok(x) if x.is_finite() => Ok(x),
        _ => Err(Error::Decode(format!("invalid number in {}: {:?}", key, v))),
    }
}

/// Parses a positionRisk response. Hedge mode is rejected because positions are keyed by symbol.
pub fn parse_positions(raw: &[serde_json::Value]) -> Result<Vec<ExPos>> {
    let mut out = Vec::new();
    for r in raw {
        let gs = |k: &str| r.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
        let num = |k: &str| match r.get(k) {
            Some(serde_json::Value::String(s)) => strict_num(k, s),
            Some(serde_json::Value::Number(n)) => n
                .as_f64()
                .filter(|x| x.is_finite())
                .ok_or_else(|| Error::Decode(format!("invalid number in {}", k))),
            _ => Err(Error::Decode(format!("missing number in {}", k))),
        };
        let symbol = gs("symbol");
        if symbol.is_empty() {
            return Err(Error::Decode("position without symbol".into()));
        }
        let amt = num("positionAmt")?;
        let side = gs("positionSide");
        if !side.is_empty() && side != "BOTH" {
            return Err(Error::Other(
                "hedge mode is not supported: switch the account to one-way mode".into(),
            ));
        }
        out.push(ExPos {
            symbol,
            amt,
            entry: num("entryPrice")?,
            mark: num("markPrice")?,
            liq: num("liquidationPrice")?,
            margin: num("isolatedMargin")?,
            lev: num("leverage")? as i64,
            isolated: gs("marginType").eq_ignore_ascii_case("isolated"),
        });
    }
    Ok(out)
}

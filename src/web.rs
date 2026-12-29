//! Read-only web dashboard (Go: internal/web). Minimal HTTP/1.1 server using tokio TCP.
use crate::logx::Logger;
use crate::xt;
use serde_json::Value;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

pub const INDEX_HTML: &str = include_str!("../assets/index.html");
pub const LOGIN_HTML: &str = include_str!("../assets/login.html");
pub const FAVICON_SVG: &[u8] = include_bytes!("../assets/favicon.svg");
pub const FAVICON_ICO: &[u8] = include_bytes!("../assets/favicon.ico");
pub const FAVICON_16: &[u8] = include_bytes!("../assets/favicon-16x16.png");
pub const FAVICON_32: &[u8] = include_bytes!("../assets/favicon-32x32.png");
pub const FAVICON_48: &[u8] = include_bytes!("../assets/favicon-48x48.png");
pub const FAVICON_192: &[u8] = include_bytes!("../assets/favicon-192x192.png");
pub const FAVICON_512: &[u8] = include_bytes!("../assets/favicon-512x512.png");
pub const APPLE_TOUCH_ICON: &[u8] = include_bytes!("../assets/apple-touch-icon.png");
pub const SITE_MANIFEST: &[u8] = include_bytes!("../assets/site.webmanifest");

/// Embedded XEM brand assets served without authentication (favicons, touch icon, manifest).
pub fn brand_asset(path: &str) -> Option<(&'static [u8], &'static str)> {
    match path {
        "/favicon.svg" => Some((FAVICON_SVG, "image/svg+xml")),
        "/favicon.ico" => Some((FAVICON_ICO, "image/x-icon")),
        "/favicon-16x16.png" => Some((FAVICON_16, "image/png")),
        "/favicon-32x32.png" => Some((FAVICON_32, "image/png")),
        "/favicon-48x48.png" => Some((FAVICON_48, "image/png")),
        "/favicon-192x192.png" => Some((FAVICON_192, "image/png")),
        "/favicon-512x512.png" => Some((FAVICON_512, "image/png")),
        "/apple-touch-icon.png" => Some((APPLE_TOUCH_ICON, "image/png")),
        "/site.webmanifest" => Some((SITE_MANIFEST, "application/manifest+json")),
        _ => None,
    }
}

/// Stable id of the embedded frontend assets. It is injected into the served HTML and
/// `/api/state` so an already-open dashboard can reload itself after a redeploy.
pub fn build_id() -> String {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    INDEX_HTML.hash(&mut h);
    LOGIN_HTML.hash(&mut h);
    format!("{:08x}", h.finish() as u32)
}

pub type SnapFn = Arc<dyn Fn() -> Value + Send + Sync>;
pub type HistoryFn = Arc<
    dyn Fn(&str, &std::collections::HashMap<String, String>) -> Result<Value, (u16, String)>
        + Send
        + Sync,
>;

#[derive(Clone, Debug, Default)]
pub struct AuthCfg {
    /// Empty => dashboard has no login (backward compatible). When set, every page/API requires a
    /// valid signed session cookie and POST /login verifies username + password hash.
    pub username: String,
    /// Password specification: `plain:<password>` or `sha256:<hex>` (legacy compatible). A `scrypt$...`
    /// spec is verified through `password_matches`.
    pub password: String,
    /// HMAC secret used to sign session cookies (hex). Generated/persisted by the app if login is on.
    pub secret: String,
    pub cookie_name: String,
    pub session_ttl: i64,
}

impl AuthCfg {
    pub fn enabled(&self) -> bool {
        !self.username.is_empty() && !self.password.is_empty() && !self.secret.is_empty()
    }
}

pub struct Server {
    pub addr: String,
    pub allow: Vec<String>,
    pub snapshot: SnapFn,
    pub live: Option<SnapFn>,
    pub history: Option<HistoryFn>,
    /// JSON endpoints used by the old dashboard (candles, backtest detail, portfolio history).
    pub api: Option<ApiFn>,
    /// Authenticated local mutation endpoints (market price alerts from the dashboard).
    pub act: Option<ActFn>,
    /// Cross-cutting data injected into the served HTML (auth user etc.).
    pub auth: Option<AuthCfg>,
    pub log: Logger,
    pub stop: Arc<AtomicBool>,
}

pub type ApiFn = Arc<
    dyn Fn(&str, &std::collections::HashMap<String, String>) -> Result<Value, (u16, String)>
        + Send
        + Sync,
>;
pub type ActFn = Arc<
    dyn Fn(&str, &str) -> Result<Value, (u16, String)> + Send + Sync,
>;

fn parse_ip(a: &str) -> Option<IpAddr> {
    a.trim().parse::<IpAddr>().ok()
}

/// Allowlist semantics (fail closed):
/// - no allow entries: remote clients are DENIED; only loopback is allowed
/// - entries present: only matching IP/CIDR clients are allowed
pub fn allowed(allow: &[String], remote: &str) -> bool {
    let ip = parse_ip(remote.split(':').next().unwrap_or(remote)).or_else(|| parse_ip(remote));
    let Some(ip) = ip else { return false };
    let is_loopback = ip.is_loopback();
    if allow.iter().all(|s| s.trim().is_empty()) {
        return is_loopback;
    }
    for a in allow {
        let a = a.trim();
        if a.is_empty() {
            continue;
        }
        if let Some((net, prefix)) = a.split_once('/') {
            if let (Some(na), Ok(p)) = (parse_ip(net), prefix.parse::<u32>()) {
                let (ipb, nb) = match (ip, na) {
                    (IpAddr::V4(x), IpAddr::V4(y)) => (u32::from(x), u32::from(y)),
                    (IpAddr::V6(x), IpAddr::V6(y)) => {
                        let mask = if p >= 128 {
                            u128::MAX
                        } else {
                            !((1u128 << (128 - p)) - 1)
                        };
                        if (u128::from(x) & mask) == (u128::from(y) & mask) {
                            return true;
                        }
                        continue;
                    }
                    _ => continue,
                };
                let mask = if p >= 32 {
                    u32::MAX
                } else if p == 0 {
                    0
                } else {
                    !((1u32 << (32 - p)) - 1)
                };
                if (ipb & mask) == (nb & mask) {
                    return true;
                }
            }
        } else if let Some(x) = parse_ip(a) {
            if x == ip {
                return true;
            }
        }
    }
    false
}

pub fn start(s: &Arc<Server>) -> Result<(), String> {
    let bind = s.addr.clone();
    // validate allow entries upfront
    for a in &s.allow {
        let t = a.trim();
        if t.is_empty() {
            continue;
        }
        if let Some((net, prefix)) = t.split_once('/') {
            if parse_ip(net).is_none() || prefix.parse::<u32>().is_err() {
                return Err(format!("bad allow_ips entry {:?}", a));
            }
        } else if parse_ip(t).is_none() {
            return Err(format!("bad allow_ips entry {:?}", a));
        }
    }
    // bind check synchronously
    let std_l = std::net::TcpListener::bind(&bind)
        .map_err(|e| format!("dashboard cannot bind {}: {}", bind, e))?;
    // warn when binding non-loopback without an IP allowlist (remote access would be denied)
    if let Some((host, _)) = bind.rsplit_once(':') {
        let loopback =
            host == "localhost" || parse_ip(host).map(|ip| ip.is_loopback()).unwrap_or(false);
        let has_allow = s.allow.iter().any(|a| !a.trim().is_empty());
        if !loopback && !has_allow {
            s.log.log(2, "dashboard bound to a non-loopback address with no allow_ips: remote clients will be denied (set web.allow_ips or bind 127.0.0.1)", &[("addr", bind.clone())]);
        }
    }
    std_l.set_nonblocking(true).map_err(|e| e.to_string())?;
    let lst = tokio::net::TcpListener::from_std(std_l).map_err(|e| e.to_string())?;
    let srv = s.clone();
    tokio::spawn(async move {
        loop {
            if srv.stop.load(Ordering::SeqCst) {
                return;
            }
            match lst.accept().await {
                Ok((stream, peer)) => {
                    let srv2 = srv.clone();
                    let remote = peer.ip().to_string();
                    tokio::spawn(async move {
                        let _ = handle_conn(stream, remote, srv2).await;
                    });
                }
                Err(_) => {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
        }
    });
    Ok(())
}

fn parse_cookies(headers: &str) -> std::collections::HashMap<String, String> {
    let mut out = std::collections::HashMap::new();
    for line in headers.lines() {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        if !k.trim().eq_ignore_ascii_case("cookie") {
            continue;
        }
        for part in v.split(';') {
            let (ck, cv) = part.trim().split_once('=').unwrap_or((part.trim(), ""));
            out.insert(ck.to_string(), cv.to_string());
        }
    }
    out
}

fn hex_sha256(s: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(s.as_bytes());
    hex::encode(h.finalize())
}

fn hmac_sha256(secret_hex: &str, msg: &str) -> String {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let key = hex::decode(secret_hex).unwrap_or_else(|_| secret_hex.as_bytes().to_vec());
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&key)
        .unwrap_or_else(|_| Hmac::<Sha256>::new_from_slice(b"").unwrap());
    mac.update(msg.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

fn b64url(b: &[u8]) -> String {
    const T: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    let mut i = 0;
    while i < b.len() {
        let (b0, b1, b2) = (
            b[i],
            *b.get(i + 1).unwrap_or(&0),
            *b.get(i + 2).unwrap_or(&0),
        );
        out.push(T[(b0 >> 2) as usize] as char);
        out.push(T[(((b0 & 3) << 4) | (b1 >> 4)) as usize] as char);
        if i + 1 < b.len() {
            out.push(T[(((b1 & 0xf) << 2) | (b2 >> 6)) as usize] as char);
        }
        if i + 2 < b.len() {
            out.push(T[(b2 & 0x3f) as usize] as char);
        }
        i += 3;
    }
    out
}

fn b64url_dec(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf: u32 = 0;
    let mut bits = 0;
    for c in s.bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => return None,
        };
        buf = (buf << 6) | v as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    Some(out)
}

/// Checks a password against the configured spec (`plain:`, `sha256:`, or `scrypt$N$r$p$salt_b64$hash_b64`).
pub fn password_matches(spec: &str, provided: &str) -> bool {
    if let Some(p) = spec.strip_prefix("plain:") {
        return constant_time_eq(p.as_bytes(), provided.as_bytes());
    }
    if let Some(h) = spec.strip_prefix("sha256:") {
        return constant_time_eq(h.as_bytes(), hex_sha256(provided).as_bytes());
    }
    if let Some(rest) = spec.strip_prefix("scrypt$") {
        // scrypt is not available in the dependency set; fall back to rejecting unsupported specs
        // explicitly instead of bypassing authentication. CLI converts to sha256: on configure.
        let _ = rest;
        return false;
    }
    false
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut d = 0u8;
    for i in 0..a.len() {
        d |= a[i] ^ b[i];
    }
    d == 0
}

fn make_session(auth: &AuthCfg, user: &str) -> String {
    let now = xt::now_ms() / 1000;
    let payload = format!(
        "{{\"sub\":\"{}\",\"iat\":{},\"exp\":{}}}",
        user.replace('"', ""),
        now,
        now + auth.session_ttl
    );
    let p = b64url(payload.as_bytes());
    let sig = hmac_sha256(&auth.secret, &p);
    format!("{}.{}", p, sig)
}

fn valid_session(auth: &AuthCfg, cookie: &str) -> Option<String> {
    let (p, sig) = cookie.split_once('.')?;
    if !constant_time_eq(sig.as_bytes(), hmac_sha256(&auth.secret, p).as_bytes()) {
        return None;
    }
    let raw = b64url_dec(p)?;
    let v: Value = serde_json::from_slice(&raw).ok()?;
    let sub = v.get("sub")?.as_str()?.to_string();
    let exp = v.get("exp")?.as_i64()?;
    if exp < xt::now_ms() / 1000 || sub != auth.username {
        return None;
    }
    Some(sub)
}

fn check_hdr(b: Vec<u8>, ctype: &str) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nX-Frame-Options: DENY\r\nReferrer-Policy: no-referrer\r\nContent-Security-Policy: default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; form-action 'self'; base-uri 'none'; frame-ancestors 'none'\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        ctype,
        b.len()
    ).as_bytes());
    out.extend_from_slice(&b);
    out
}

fn redirect(location: &str, set_cookie: Option<&str>, clear_cookie: bool) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(
        format!(
            "HTTP/1.1 302 Found\r\nLocation: {}\r\nCache-Control: no-store\r\n",
            location
        )
        .as_bytes(),
    );
    if let Some(c) = set_cookie {
        out.extend_from_slice(format!("Set-Cookie: {}\r\n", c).as_bytes());
    }
    if clear_cookie {
        out.extend_from_slice(
            b"Set-Cookie: xemcore_session=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax\r\n",
        );
    }
    out.extend_from_slice(b"Content-Length: 0\r\nConnection: close\r\n\r\n");
    out
}

fn header_value(head: &str, name: &str) -> Option<String> {
    for l in head.lines().skip(1) {
        if let Some((k, v)) = l.split_once(':') {
            if k.trim().eq_ignore_ascii_case(name) {
                let v = v.trim();
                if !v.is_empty() {
                    return Some(v.to_string());
                }
            }
        }
    }
    None
}

/// Effective client IP. When the dashboard is behind Caddy/loopback proxy, the real client is
/// reported through X-Forwarded-For / X-Real-IP; only trust those headers from loopback peers.
fn client_ip(remote: &str, head: &str) -> String {
    let peer_raw = remote.trim();
    let peer = if peer_raw.starts_with('[') {
        peer_raw.split(']').next().unwrap_or(peer_raw).trim_start_matches('[').to_string()
    } else if let Some((h, _)) = peer_raw.rsplit_once(':') {
        h.to_string()
    } else {
        peer_raw.to_string()
    };
    let loopback = peer == "127.0.0.1" || peer == "::1" || peer == "localhost";
    if loopback {
        if let Some(xff) = header_value(head, "x-forwarded-for") {
            if let Some(first) = xff.split(',').next() {
                let ip = first.trim();
                if !ip.is_empty() {
                    return ip.to_string();
                }
            }
        }
        if let Some(ip) = header_value(head, "x-real-ip") {
            return ip;
        }
    }
    peer
}

fn login_failures() -> &'static Mutex<std::collections::HashMap<String, (u32, i64)>> {
    static M: OnceLock<Mutex<std::collections::HashMap<String, (u32, i64)>>> = OnceLock::new();
    M.get_or_init(|| Mutex::new(std::collections::HashMap::new()))
}

async fn handle_conn(
    mut stream: tokio::net::TcpStream,
    remote: String,
    srv: Arc<Server>,
) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut buf = Vec::with_capacity(8192);
    let mut tmp = [0u8; 4096];
    let mut header_end = 0usize;
    loop {
        let n = tokio::time::timeout(std::time::Duration::from_secs(10), stream.read(&mut tmp))
            .await
            .unwrap_or(Ok(0))?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
        if buf.len() > 65536 {
            break;
        }
    }
    if header_end == 0 {
        return Ok(());
    }
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.lines();
    let reqline = lines.next().unwrap_or("");
    let mut parts = reqline.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("/");
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    };
    let mut qmap: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    for kv in query.split('&') {
        if kv.is_empty() {
            continue;
        }
        let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
        qmap.insert(
            urlencoding::decode(k)
                .map(|x| x.to_string())
                .unwrap_or_else(|_| k.to_string()),
            urlencoding::decode(v)
                .map(|x| x.to_string())
                .unwrap_or_else(|_| v.to_string()),
        );
    }
    if !allowed(&srv.allow, &remote) {
        return respond(&mut stream, 403, "text/plain", b"forbidden").await;
    }
    // Brand icons/manifest stay reachable before sign-in (needed by the login page and browser tabs).
    if method == "GET" || method == "HEAD" {
        if let Some((body, ctype)) = brand_asset(path) {
            let out = check_hdr(body.to_vec(), ctype);
            return stream.write_all(&out).await;
        }
    }
    let auth_on = srv.auth.as_ref().map(|a| a.enabled()).unwrap_or(false);
    let cookies = parse_cookies(&head);
    let auth = srv.auth.clone();

    // --- authentication endpoints ---
    if auth_on {
        let a = auth.as_ref().unwrap();
        if method == "POST" && path == "/login" {
            let mut clen = 0usize;
            for l in head.lines() {
                if let Some((k, v)) = l.split_once(':') {
                    if k.trim().eq_ignore_ascii_case("content-length") {
                        clen = v.trim().parse().unwrap_or(0);
                    }
                }
            }
            if clen > 4096 {
                return respond(&mut stream, 413, "text/plain", b"too large").await;
            }
            let mut body = buf[header_end..].to_vec();
            while body.len() < clen {
                let n =
                    tokio::time::timeout(std::time::Duration::from_secs(5), stream.read(&mut tmp))
                        .await
                        .unwrap_or(Ok(0))?;
                if n == 0 {
                    break;
                }
                body.extend_from_slice(&tmp[..n]);
            }
            let form = String::from_utf8_lossy(&body[..body.len().min(clen)]).to_string();
            let mut fu = String::new();
            let mut fp = String::new();
            for kv in form.split('&') {
                let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
                let dv = urlencoding::decode(v)
                    .map(|x| x.to_string())
                    .unwrap_or_else(|_| v.to_string())
                    .replace('+', " ");
                match urlencoding::decode(k)
                    .map(|x| x.to_string())
                    .unwrap_or_else(|_| k.to_string())
                    .as_str()
                {
                    "username" => fu = dv,
                    "password" => fp = dv,
                    _ => {}
                }
            }
            let ip = client_ip(&remote, &head);
            let now = xt::now_ms();
            let blocked_until = {
                let mut g = login_failures().lock().unwrap();
                match g.get(&ip).copied() {
                    Some((_, until)) if until > now => Some(until),
                    Some((_, until)) if until > 0 => {
                        // block expired: clear the old entry so a new streak starts
                        g.remove(&ip);
                        None
                    }
                    // no active block yet: preserve the accumulated failure count
                    _ => None,
                }
            };
            if let Some(until) = blocked_until {
                let _ = until;
                let out = redirect("/login?e=blocked", None, false);
                return stream.write_all(&out).await;
            }
            let user_ok = constant_time_eq(fu.trim().as_bytes(), a.username.as_bytes());
            let pw_ok = password_matches(&a.password, &fp);
            if !(user_ok && pw_ok) {
                let mut now_blocked = false;
                {
                    let mut g = login_failures().lock().unwrap();
                    let ent = g.entry(ip.clone()).or_insert((0, 0));
                    ent.0 += 1;
                    if ent.0 >= 3 {
                        ent.1 = now + 60_000;
                        ent.0 = 0;
                        now_blocked = true;
                    }
                }
                let out = redirect(if now_blocked { "/login?e=blocked" } else { "/login?e=1" }, None, false);
                return stream.write_all(&out).await;
            }
            {
                login_failures().lock().unwrap().remove(&ip);
            }
            srv.log.log(
                1,
                "dashboard login",
                &[("user", fu.trim().to_string()), ("ip", ip.clone())],
            );
            crate::tg::notify(
                "system",
                &format!(
                    "[LOGIN] Dashboard login successful\nuser: {}\nIP: {}\ntime: {}",
                    fu.trim(),
                    ip,
                    crate::tg::now_wib()
                ),
            );
            let ck = format!(
                "{}={}; Path=/; Max-Age={}; HttpOnly; SameSite=Lax",
                a.cookie_name,
                make_session(a, &a.username),
                a.session_ttl
            );
            let out = redirect("/", Some(&ck), false);
            return stream.write_all(&out).await;
        }
        if method == "GET" && path == "/login" {
            let out = check_hdr(LOGIN_HTML.as_bytes().to_vec(), "text/html; charset=utf-8");
            return stream.write_all(&out).await;
        }
        if path == "/logout" {
            let out = redirect("/login", None, true);
            return stream.write_all(&out).await;
        }
        // Health probes stay reachable without a session.
        if path == "/healthz" {
            let out = check_hdr(b"ok".to_vec(), "text/plain");
            return stream.write_all(&out).await;
        }
        let cookie = cookies.get(&a.cookie_name).cloned().unwrap_or_default();
        if valid_session(a, &cookie).is_none() {
            if path.starts_with("/api/") {
                return respond(
                    &mut stream,
                    401,
                    "application/json",
                    b"{\"error\":\"unauthorized\"}",
                )
                .await;
            }
            let out = redirect("/login", None, false);
            return stream.write_all(&out).await;
        }
    }

    // Local alert management is the only POST the dashboard may perform (no orders / no trading).
    if method == "POST" && (path == "/api/alert" || path == "/api/alert/remove") {
        let Some(act) = &srv.act else {
            return respond(&mut stream, 404, "text/plain", b"not found").await;
        };
        let mut clen = 0usize;
        for l in head.lines() {
            if let Some((k, v)) = l.split_once(':') {
                if k.trim().eq_ignore_ascii_case("content-length") {
                    clen = v.trim().parse().unwrap_or(0);
                }
            }
        }
        if clen > 16384 {
            return respond(&mut stream, 413, "text/plain", b"too large").await;
        }
        let mut body = buf.get(header_end..).map(|x| x.to_vec()).unwrap_or_default();
        while body.len() < clen {
            let n = tokio::time::timeout(std::time::Duration::from_secs(5), stream.read(&mut tmp))
                .await
                .unwrap_or(Ok(0))?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }
        let body_s = String::from_utf8_lossy(&body[..body.len().min(clen)]).to_string();
        return match act(path, &body_s) {
            Ok(v) => {
                let out = check_hdr(
                    serde_json::to_vec(&v).unwrap_or_default(),
                    "application/json",
                );
                stream.write_all(&out).await
            }
            Err((code, msg)) => {
                let body = serde_json::json!({"ok": false, "error": msg}).to_string();
                respond(&mut stream, code, "application/json", body.as_bytes()).await
            }
        };
    }
    if method != "GET" && method != "HEAD" {
        return respond(&mut stream, 405, "text/plain", b"read-only").await;
    }
    match path {
        "/" => {
            let bid = build_id();
            let mut html = INDEX_HTML.replace("__XEM_BUILD__", &bid);
            if auth_on {
                if let Some(a) = &auth {
                    let link = format!("<a id=\"logout-gate\" class=\"ghost logout\" href=\"/logout\" title=\"Sign out\">{}</a>", "Sign out");
                    if !html.contains("id=\"logout-gate\"") {
                        if let Some(i) = html.find("id=\"theme\"") {
                            if let Some(j) = html[i..].find("</button>") {
                                let pos = i + j + "</button>".len();
                                html.insert_str(pos, &link);
                            }
                        }
                    }
                    let _ = a;
                }
            }
            let out = check_hdr(html.into_bytes(), "text/html; charset=utf-8");
            return stream.write_all(&out).await;
        }
        "/healthz" => {
            let out = check_hdr(b"ok".to_vec(), "text/plain");
            return stream.write_all(&out).await;
        }
        "/api/state" => {
            let mut v = (srv.snapshot)();
            if let Some(o) = v.as_object_mut() {
                if let Some(a) = &auth {
                    o.insert("auth_user".into(), Value::String(a.username.clone()));
                }
                o.insert("web_build".into(), Value::String(build_id()));
            }
            let out = check_hdr(
                serde_json::to_vec(&v).unwrap_or_default(),
                "application/json",
            );
            return stream.write_all(&out).await;
        }
        "/api/live" => {
            let v = match &srv.live {
                Some(f) => f(),
                None => (srv.snapshot)(),
            };
            let out = check_hdr(
                serde_json::to_vec(&v).unwrap_or_default(),
                "application/json",
            );
            return stream.write_all(&out).await;
        }
        "/api/candles" | "/api/backtest" | "/api/history" | "/api/price" => {
            let Some(api) = &srv.api else {
                return respond(&mut stream, 404, "text/plain", b"not found").await;
            };
            match api(path, &qmap) {
                Ok(v) => {
                    let out = check_hdr(
                        serde_json::to_vec(&v).unwrap_or_default(),
                        "application/json",
                    );
                    return stream.write_all(&out).await;
                }
                Err((code, msg)) => {
                    return respond(&mut stream, code, "application/json", msg.as_bytes()).await;
                }
            }
        }
        p if p.starts_with("/api/history/") => {
            let Some(h) = &srv.history else {
                return respond(&mut stream, 404, "text/plain", b"not found").await;
            };
            let sub = &p["/api/history/".len()..];
            match h(sub, &qmap) {
                Ok(v) => {
                    let out = check_hdr(
                        serde_json::to_vec(&v).unwrap_or_default(),
                        "application/json",
                    );
                    return stream.write_all(&out).await;
                }
                Err((code, msg)) => {
                    return respond(&mut stream, code, "text/plain", msg.as_bytes()).await;
                }
            }
        }
        _ => return respond(&mut stream, 404, "text/plain", b"not found").await,
    }
}

async fn respond(
    stream: &mut tokio::net::TcpStream,
    code: u16,
    ctype: &str,
    body: &[u8],
) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let status = match code {
        400 => "400 Bad Request",
        401 => "401 Unauthorized",
        403 => "403 Forbidden",
        404 => "404 Not Found",
        405 => "405 Method Not Allowed",
        413 => "413 Payload Too Large",
        _ => "500 Internal Server Error",
    };
    let mut out = Vec::new();
    out.extend_from_slice(
        format!(
            "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            status,
            ctype,
            body.len()
        )
        .as_bytes(),
    );
    out.extend_from_slice(body);
    stream.write_all(&out).await
}

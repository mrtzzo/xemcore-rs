//! Dashboard access-control regression tests (allowlist semantics, read-only, no secret leak).
#![cfg(test)]
use crate::web::allowed;

#[test]
fn empty_allowlist_allows_loopback_only() {
    let allow: Vec<String> = vec![];
    assert!(allowed(&allow, "127.0.0.1"));
    assert!(allowed(&allow, "::1"));
    assert!(
        !allowed(&allow, "10.0.0.5"),
        "remote must be denied when allowlist is empty"
    );
    assert!(!allowed(&allow, "8.8.8.8"));
    assert!(!allowed(&allow, "not-an-ip"));
}

#[test]
fn allowlist_matches_exact_ip_and_cidr() {
    let allow = vec!["10.0.0.5".to_string(), "192.168.1.0/24".to_string()];
    assert!(allowed(&allow, "10.0.0.5"));
    assert!(!allowed(&allow, "10.0.0.6"));
    assert!(allowed(&allow, "192.168.1.42"));
    assert!(!allowed(&allow, "192.168.2.42"));
    assert!(
        !allowed(&allow, "127.0.0.1"),
        "with explicit entries only listed clients are allowed"
    );
}

#[test]
fn read_only_methods_are_enforced() {
    // Source-level guarantee: only GET/HEAD are accepted by the handler.
    let src = include_str!("web.rs");
    assert!(src.contains("method != \"GET\" && method != \"HEAD\""));
    assert!(src.contains("405"));
}

#[test]
fn default_bind_is_localhost() {
    let c = crate::app::Config::default();
    assert!(
        c.web.bind.starts_with("127.0.0.1"),
        "default dashboard bind must be loopback, got {}",
        c.web.bind
    );
    assert!(c.web.hide_real, "REAL data hidden by default");
}

#[test]
fn login_password_specs_and_session_tokens() {
    // sha256 spec
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(b"secret-pass");
    let hash = hex::encode(h.finalize());
    assert!(crate::web::password_matches(
        &format!("sha256:{}", hash),
        "secret-pass"
    ));
    assert!(!crate::web::password_matches(
        &format!("sha256:{}", hash),
        "wrong"
    ));
    assert!(crate::web::password_matches("plain:hello", "hello"));
    assert!(!crate::web::password_matches(
        "scrypt$16384$8$1$abc$def",
        "x"
    ));
    assert!(!crate::web::password_matches("", "x"));
}

#[test]
fn dashboard_build_id_and_live_price_route() {
    assert!(crate::web::INDEX_HTML.contains("__XEM_BUILD__"));
    assert_eq!(crate::web::build_id().len(), 8);
    assert!(crate::web::INDEX_HTML.contains("/api/price"));
}

#[test]
fn xem_brand_identity_assets_and_tokens_are_applied() {
    let html = crate::web::INDEX_HTML;
    let login = crate::web::LOGIN_HTML;
    for page in [html, login] {
        assert!(page.contains("XEM"));
        assert!(page.contains("XATRU EGO MANUNGSA"));
        assert!(page.contains("--xem-obsidian:#0B0B0B"));
        assert!(page.contains("--xem-gold:#C9A96E"));
        assert!(page.contains("--xem-ivory:#F5EFE0"));
        assert!(page.contains("--xem-bronze:#6B4F2F"));
        assert!(page.contains("--xem-charcoal:#2B2B2B"));
        assert!(page.contains("data-theme=light") || page.contains("html[data-theme=light]"));
        assert!(page.contains("rel=\"icon\"") || page.contains("rel=\"apple-touch-icon\""));
        assert!(page.contains("/favicon.svg"));
    }
    assert!(html.contains("XEM · Control Dashboard"));
    assert!(login.contains("XEM · Sign in"));
    assert!(login.contains("Sign in to the XEM control dashboard"));
    for path in [
        "/favicon.svg",
        "/favicon.ico",
        "/favicon-16x16.png",
        "/favicon-32x32.png",
        "/favicon-48x48.png",
        "/favicon-192x192.png",
        "/favicon-512x512.png",
        "/apple-touch-icon.png",
        "/site.webmanifest",
    ] {
        let (bytes, ctype) =
            crate::web::brand_asset(path).unwrap_or_else(|| panic!("missing {}", path));
        assert!(!bytes.is_empty());
        assert!(!ctype.is_empty());
    }
    let (svg, _) = crate::web::brand_asset("/favicon.svg").unwrap();
    assert!(std::str::from_utf8(svg).unwrap().contains("#C9A96E"));
    let (ico, _) = crate::web::brand_asset("/favicon.ico").unwrap();
    assert_eq!(&ico[..4], &[0, 0, 1, 0]);
    assert!(crate::web::brand_asset("/nope").is_none());
}

#[test]
fn market_alerts_are_wired_to_chart_and_commands() {
    let html = crate::web::INDEX_HTML;
    assert!(html.contains("market_alerts"));
    assert!(html.contains("mcAlertsFor"));
    assert!(html.contains("mcUpdateAlertLegend"));
    // Horizontally drawn alert level and alert legend update are included in the chart path.
    assert!(html.contains("level(n,warnC"));
    // Telegram bot advertises and parses /alert, /alerts, /unalert.
    let tg = include_str!("tg.rs");
    assert!(tg.contains("/alert SYMBOL above|below PRICE"));
    assert!(tg.contains("\"/alert\""));
    assert!(tg.contains("\"/alerts\""));
    assert!(tg.contains("\"/unalert\""));
    // App reads and writes market alerts with the same kv key so triggers can remove them.
    let app = include_str!("app.rs");
    assert!(app.contains(".kv_get(\"tg\", \"market_alerts\")"));
    assert!(app.contains(".kv_set(\"tg\", \"market_alerts\""));
    // /balance has no grand total and includes 24h percentages in WIB.
    assert!(app.contains("mode_balances"));
    assert!(app.contains("BALANCE"));
    assert!(!app.contains("TOTAL"));
    // WIB formatting and pending->position alert are present.
    let tg = include_str!("tg.rs");
    assert!(tg.contains("fmt_wib"));
    assert!(tg.contains("POSITION OPENED"));
}

#[test]
fn legacy_dashboard_assets_present() {
    // The old xemcore dashboard (portfolio, candles/backtest replay) with added pending orders and
    // signals tabs is embedded and the login page is bundled.
    assert!(crate::web::INDEX_HTML.contains("Pending Orders"));
    assert!(crate::web::INDEX_HTML.contains("Detected Signals"));
    assert!(crate::web::INDEX_HTML.contains("/api/candles"));
    assert!(crate::web::INDEX_HTML.contains("data-tab=\"backtests\""));
    assert!(crate::web::INDEX_HTML.contains("data-tab=\"markets\""));
    assert!(crate::web::LOGIN_HTML.contains("Sign in"));
    assert!(crate::web::LOGIN_HTML.contains("action=\"/login\""));
}

#[test]
fn web_server_enforces_allowlist_and_auth_when_configured() {
    // AuthCfg::enabled semantics
    let mut a = crate::web::AuthCfg::default();
    assert!(!a.enabled());
    a.username = "admin".into();
    a.password = "sha256:abc".into();
    a.secret = "00".repeat(32);
    assert!(a.enabled());
    a.secret.clear();
    assert!(!a.enabled());
    // allowlist still fail-closed
    let allow = vec!["10.0.0.0/8".to_string()];
    assert!(allowed(&allow, "10.9.8.7"));
    assert!(!allowed(&allow, "127.0.0.1"));
}

#[test]
fn web_login_flow_issues_session_cookie_and_blocks_unauthenticated_api() {
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        // pick an ephemeral port
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        drop(l);
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(b"pw-123456");
        let pass = format!("sha256:{}", hex::encode(h.finalize()));
        let srv = Arc::new(crate::web::Server {
            addr: addr.to_string(),
            allow: vec![],
            snapshot: Arc::new(|| serde_json::json!({"ok": true})),
            live: None,
            history: None,
            api: None,
            act: None,
            auth: Some(crate::web::AuthCfg {
                username: "admin".into(),
                password: pass,
                secret: "ab".repeat(32),
                cookie_name: "xemcore_session".into(),
                session_ttl: 3600,
            }),
            log: crate::logx::Logger::stderr("error"),
            stop: Arc::new(AtomicBool::new(false)),
        });
        crate::web::start(&srv).unwrap();
        async fn req(addr: std::net::SocketAddr, raw: String) -> String {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            s.write_all(raw.as_bytes()).await.unwrap();
            let mut buf = Vec::new();
            let _ = s.read_to_end(&mut buf).await;
            String::from_utf8_lossy(&buf).to_string()
        }
        // unauthenticated API -> 401
        let r = req(addr, "GET /api/state HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".into()).await;
        assert!(r.starts_with("HTTP/1.1 401"), "got {}", r.lines().next().unwrap_or(""));
        // unauthenticated page -> redirect to login
        let r = req(addr, "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".into()).await;
        assert!(r.starts_with("HTTP/1.1 302"), "got {}", r.lines().next().unwrap_or(""));
        // login page served
        let r = req(addr, "GET /login HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".into()).await;
        assert!(r.contains("Sign in"));
        // wrong password -> redirect with error flag, no cookie
        let body = "username=admin&password=bad";
        let r = req(addr, format!("POST /login HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body)).await;
        assert!(r.starts_with("HTTP/1.1 302"), "{}", r.lines().next().unwrap_or(""));
        assert!(r.contains("/login?e=1"));
        assert!(!r.to_lowercase().contains("set-cookie: xemcore_session="));
        // correct password -> cookie; use it for /api/state
        let body = "username=admin&password=pw-123456";
        let r = req(addr, format!("POST /login HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body)).await;
        assert!(r.starts_with("HTTP/1.1 302"), "{}", r.lines().next().unwrap_or(""));
        let cookie = r
            .lines()
            .find_map(|l| l.strip_prefix("Set-Cookie: "))
            .and_then(|l| l.split(';').next())
            .expect("session cookie")
            .to_string();
        let r = req(addr, format!("GET /api/state HTTP/1.1\r\nHost: x\r\nCookie: {}\r\nConnection: close\r\n\r\n", cookie)).await;
        assert!(r.contains("200 OK") && r.contains("\"ok\":true"), "{}", r);
        // invalid/tampered cookie -> 401
        let bad = cookie.replace("xemcore_session=", "xemcore_session=x");
        let r = req(addr, format!("GET /api/state HTTP/1.1\r\nHost: x\r\nCookie: {}\r\nConnection: close\r\n\r\n", bad)).await;
        assert!(r.starts_with("HTTP/1.1 401"));
    });
}

//! App command dispatcher and CLI-output commands (Go: internal/app/cmds.go, selftest.go).
use crate::app::*;
use crate::bt;
use crate::creds;
use crate::ctl;
use crate::eng;
use crate::store;
use crate::sup;
use crate::xt;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering as AO;
use std::time::Duration;

impl App {
    pub fn handle(&self, cmd: &str, raw: Option<&serde_json::Value>) -> ctl::Resp {
        let ar: Args = match raw {
            Some(v) if !v.is_null() => match serde_json::from_value(v.clone()) {
                Ok(a) => a,
                Err(e) => return bad(format!("bad arguments: {}", e)),
            },
            _ => Args::default(),
        };
        match cmd {
            "ping" => okr("pong", None),
            "status" => self.cmd_status(),
            "health" => self.cmd_health(),
            "config.show" => okr(self.cfg.lock().unwrap().json(), None),
            "config.reload" => self.cmd_config_reload(),
            "history.clear" => self.cmd_history_clear(&ar),
            "kill" => self.cmd_kill(&ar),
            "backup" => match self.db.backup(&self.p.backups, 7) {
                Ok(p) => okr(format!("backup written: {}", p), None),
                Err(e) => bad(e),
            },
            "api.set" => self.cmd_api_set(&ar),
            "api.remove" => self.cmd_api_remove(&ar),
            "api.status" => self.cmd_api_status(),
            "api.test" => self.cmd_api_test(&ar),
            "market.status" => self.cmd_market_status(),
            "market.symbols" => self.cmd_market_symbols(&ar),
            "market.price" => self.cmd_price(&ar, false),
            "market.mark" => self.cmd_price(&ar, true),
            "market.watch" => self.cmd_watch(&ar),
            "market.latency" => self.cmd_latency(),
            "market.events" => self.cmd_events(),
            "strategy.install" => match self.mgr.install(&ar.path, ar.force) {
                Ok(name) => okr(format!("installed strategy {:?} (not started). Validate: xemcore strategy validate {}", name, name), None),
                Err(e) => bad(e),
            },
            "strategy.list" => self.cmd_strategy_list(),
            "strategy.validate" => {
                let lines = self.mgr.validate(&ar.name);
                let mut r = okr(lines.join("\n"), None);
                for l in &lines {
                    if l.starts_with("FAIL") {
                        r.ok = false;
                        r.err = "validation failed".into();
                    }
                }
                r
            }
            "strategy.start" => self.cmd_strategy_start(&ar),
            "strategy.stop" => {
                let m = xt::parse_mode(&ar.mode).unwrap_or_default();
                match self.mgr.stop(&ar.name, &m) {
                    Ok(()) => okr(format!("stopped {} (open positions remain protected by the engine)", ar.name), None),
                    Err(e) => bad(e),
                }
            }
            "strategy.reload" => match self.mgr.reload(&ar.name) {
                Ok(()) => okr(format!("reload requested for {}", ar.name), None),
                Err(e) => bad(e),
            },
            "strategy.status" => self.cmd_strategy_status(&ar),
            "strategy.logs" => {
                let n = if ar.limit <= 0 { 100 } else { ar.limit as usize };
                okr(self.mgr.logs(&ar.name, n).join("\n"), None)
            }
            "strategy.remove" => match self.mgr.remove(&ar.name, ar.force) {
                Ok(()) => okr(format!("removed {}", ar.name), None),
                Err(e) => bad(e),
            },
            "strategy.resume" => {
                let ids = self.eng.account_ids("");
                let mut n = 0;
                for id in ids {
                    if id.starts_with(&format!("{}:", ar.name)) && self.eng.resume(&id) {
                        n += 1;
                    }
                }
                let db = self.eng.db_status();
                if !db.healthy {
                    return bad(format!("cleared halt on {} account(s); database persistence is degraded: {}", n, db.last_error));
                }
                okr(format!("cleared halt on {} account(s)", n), None)
            }
            "demo.test-order" => {
                if !self.cfg.lock().unwrap().mode_enabled("DEMO") {
                    return bad("DEMO mode is disabled by the trading configuration");
                }
                self.cmd_demo_test(&ar)
            }
            "backtest.start" => self.cmd_backtest_start(&ar),
            "backtest.list" => self.cmd_backtest_list(),
            "backtest.status" => self.cmd_backtest_status(&ar),
            "backtest.pause" => match self.bt.control(&ar.id, "pause") {
                Ok(()) => okr(format!("pause requested for {}", ar.id), None),
                Err(e) => bad(e),
            },
            "backtest.resume" => match self.bt.control(&ar.id, "resume") {
                Ok(()) => okr(format!("resume requested for {}", ar.id), None),
                Err(e) => bad(e),
            },
            "backtest.cancel" => match self.bt.control(&ar.id, "cancel") {
                Ok(()) => okr(format!("cancel requested for {}", ar.id), None),
                Err(e) => bad(e),
            },
            "backtest.report" => self.cmd_backtest_report(&ar),
            "backtest.delete" => self.cmd_backtest_delete(&ar),
            "backtest.clear" => self.cmd_backtest_clear(&ar),
            "positions" => self.cmd_positions(&ar),
            "orders" => self.cmd_orders(&ar),
            "trades" => self.cmd_trades(&ar),
            "balance" => self.cmd_balance(&ar),
            "pnl" => self.cmd_pnl(&ar),
            "report" => self.cmd_report(&ar),
            "report.compare" => self.cmd_compare(&ar),
            "real.arm" => self.cmd_real_arm(&ar),
            "real.disarm" => {
                self.eng.arm(false);
                okr("REAL disarmed: no new REAL orders. Exchange-native SL/TP keep protecting open positions.", None)
            }
            _ => bad(format!("unknown command {:?}", cmd)),
        }
    }

    fn cmd_status(&self) -> ctl::Resp {
        let ms = self.hub.status();
        let mon = self.mon.get();
        let mut sb = String::new();
        sb.push_str(&format!(
            "xemcore {}  pid={}  arch={}  uptime={}\n",
            xt::version(),
            std::process::id(),
            std::env::consts::ARCH,
            dur_str(self.started.elapsed().as_millis() as i64)
        ));
        sb.push_str(&format!(
            "host: {}  cpu={:.0}%  ram={:.0}/{:.0}MB  core_rss={:.0}MB  disk_free={:.1}GB\n",
            mon.os,
            mon.cpu_pct,
            mon.mem_used_mb,
            mon.mem_total_mb,
            mon.proc_rss_mb,
            mon.disk_free_gb
        ));
        for w in &ms.ws {
            let st = if w.connected {
                "connected"
            } else {
                "DISCONNECTED"
            };
            sb.push_str(&format!(
                "ws {:<7} {} streams={} last_msg={} reconnects={}\n",
                w.name,
                st,
                w.streams,
                age_str(w.last_msg_age_ms),
                w.reconnects
            ));
        }
        let run = self
            .mgr
            .statuses()
            .iter()
            .filter(|s| s.state == "running")
            .count();
        sb.push_str(&format!(
            "strategies running={} installed={}  accounts={}  symbols known={}\n",
            run,
            self.mgr.list().len(),
            self.eng.account_ids("").len(),
            ms.symbols_known
        ));
        let cfg = self.cfg.lock().unwrap().clone();
        sb.push_str(&format!(
            "credentials: DEMO={} SIMULATED={} REAL={}   REAL armed={}   kill switch={}\n",
            cfg.mode_enabled("DEMO") && self.creds.configured("DEMO"),
            cfg.mode_enabled("SIMULATED") && self.creds.configured("SIMULATED"),
            self.creds.configured("REAL"),
            self.eng.armed(),
            self.eng.killed()
        ));
        if cfg.trading_real_only {
            sb.push_str("trading modes: DEMO disabled, SIMULATED disabled\n");
        } else if cfg.trading_simulated_only {
            sb.push_str("trading modes: DEMO disabled, REAL disabled\n");
        }
        let db = self.eng.db_status();
        if db.healthy {
            sb.push_str(&format!(
                "account persistence: healthy (write failures={})\n",
                db.failures
            ));
        } else {
            sb.push_str(&format!(
                "account persistence: DEGRADED ({} account(s) awaiting writes): {}\n",
                db.pending_accounts, db.last_error
            ));
        }
        let we = self.web_err.lock().unwrap().clone();
        if !cfg.web.enabled {
            sb.push_str("dashboard: disabled\n");
        } else if !we.is_empty() {
            sb.push_str(&format!("dashboard: NOT RUNNING: {}\n", we));
        } else {
            sb.push_str(&format!(
                "dashboard: http://<server-ip> (bind {}, read-only)\n",
                cfg.web.bind
            ));
        }
        okr(sb, Some(serde_json::json!({"persistence": db})))
    }

    fn cmd_health(&self) -> ctl::Resp {
        let ms = self.hub.status();
        let mut healthy = true;
        let mut l: Vec<String> = Vec::new();
        let mut chk = |ok: bool,
                       pass: &str,
                       fail: String,
                       critical: bool,
                       l: &mut Vec<String>,
                       healthy: &mut bool| {
            if ok {
                l.push(format!("PASS {}", pass));
            } else if critical {
                *healthy = false;
                l.push(format!("FAIL {}", fail));
            } else {
                l.push(format!("WARN {}", fail));
            }
        };
        chk(
            self.db.ping().is_ok(),
            "database reachable",
            "database unreachable".into(),
            true,
            &mut l,
            &mut healthy,
        );
        let db = self.eng.db_status();
        chk(
            db.healthy,
            "no failed account writes pending",
            format!("database persistence degraded: {}", db.last_error),
            true,
            &mut l,
            &mut healthy,
        );
        chk(
            ms.symbols_known > 0,
            &format!("exchange info loaded ({} symbols)", ms.symbols_known),
            "exchange info not loaded yet".into(),
            true,
            &mut l,
            &mut healthy,
        );
        for w in &ms.ws {
            chk(
                w.connected,
                &format!("ws {} connected", w.name),
                format!("ws {} disconnected", w.name),
                true,
                &mut l,
                &mut healthy,
            );
        }
        chk(
            ms.last_event_age_ms >= 0 && ms.last_event_age_ms < 10000,
            &format!("market data fresh ({})", age_str(ms.last_event_age_ms)),
            format!(
                "market data stale or none ({})",
                age_str(ms.last_event_age_ms)
            ),
            true,
            &mut l,
            &mut healthy,
        );
        chk(
            !ms.rest_fallback_active,
            "no REST fallback active",
            "REST fallback active (websocket degraded)".into(),
            false,
            &mut l,
            &mut healthy,
        );
        chk(
            ms.clock_offset_ms.abs() < 1000,
            &format!("clock offset {}ms", ms.clock_offset_ms),
            format!("clock offset {}ms (>1s)", ms.clock_offset_ms),
            false,
            &mut l,
            &mut healthy,
        );
        let cfg = self.cfg.lock().unwrap().clone();
        for p in creds::PROFILES {
            if !cfg.mode_enabled(p) {
                continue;
            }
            chk(
                self.creds.configured(p),
                &format!("{} credentials configured", p),
                format!("{} credentials missing", p),
                false,
                &mut l,
                &mut healthy,
            );
        }
        for s in self.mgr.statuses() {
            chk(
                s.state == "running",
                &format!("strategy {} running", s.account),
                format!("strategy {} {}: {}", s.account, s.state, s.last_error),
                false,
                &mut l,
                &mut healthy,
            );
        }
        ctl::Resp {
            ok: true,
            err: String::new(),
            text: l.join("\n"),
            data: Some(serde_json::json!({"healthy": healthy})),
        }
    }

    fn cmd_config_reload(&self) -> ctl::Resp {
        let c = match load_config(&self.p.config) {
            Ok(c) => c,
            Err(e) => return bad(format!("config not applied (previous config kept): {}", e)),
        };
        {
            let mut g = self.cfg.lock().unwrap();
            g.risk = c.risk.clone();
            g.require_sim_readonly = c.require_sim_readonly;
            g.server_label = c.server_label.clone();
            g.web.hide_real = c.web.hide_real;
            g.web.real_only = c.web.real_only;
        }
        *self.snap.lock().unwrap() = None;
        self.eng.set_global(c.risk);
        okr("applied: risk limits, require_sim_readonly, server_label, web.hide_real, web.real_only.\nrequires restart: trading_real_only, trading_simulated_only, web bind/allow_ips, strategy user, market.trigger_on, log settings, watch_symbols.", None)
    }

    fn cmd_history_clear(&self, ar: &Args) -> ctl::Resp {
        if ar.confirm != "CLEAR HISTORY" {
            return bad("history clear requires confirmation (CLI: xemcore history clear --yes)");
        }
        match self.db.clear_history() {
            Ok((trades, equity)) => {
                *self.snap.lock().unwrap() = None;
                okr(
                format!(
                    "cleared portfolio history: {} trade(s) and {} equity point(s) removed (journal, accounts/positions, and klines kept)",
                    trades, equity
                ),
                Some(serde_json::json!({"trades": trades, "equity": equity})),
            )
            }
            Err(e) => bad(format!("could not clear portfolio history: {}", e)),
        }
    }

    fn cmd_backtest_delete(&self, ar: &Args) -> ctl::Resp {
        if ar.id.trim().is_empty() {
            return bad("backtest id is required");
        }
        if ar.confirm != "DELETE BACKTEST" {
            return bad("backtest delete requires confirmation (CLI: xemcore backtest delete <id> --yes)");
        }
        match self.db.bt_delete(&ar.id) {
            Ok(()) => {
                *self.snap.lock().unwrap() = None;
                okr(format!("deleted backtest {}", ar.id), None)
            }
            Err(e) => bad(e),
        }
    }

    fn cmd_backtest_clear(&self, ar: &Args) -> ctl::Resp {
        if ar.confirm != "CLEAR BACKTESTS" {
            return bad("backtest clear requires confirmation (CLI: xemcore backtest clear --yes)");
        }
        match self.db.bt_clear() {
            Ok((jobs, trades, curves, legacy)) => {
                *self.snap.lock().unwrap() = None;
                okr(
                    format!(
                        "cleared backtests: {} job(s), {} trade(s), {} curve(s), {} legacy record(s) removed",
                        jobs, trades, curves, legacy
                    ),
                    Some(serde_json::json!({
                        "jobs": jobs, "trades": trades, "curves": curves, "legacy": legacy
                    })),
                )
            }
            Err(e) => bad(e),
        }
    }

    fn cmd_kill(&self, ar: &Args) -> ctl::Resp {
        if !ar.on {
            if let Err(e) = self.eng.persist_kill(false) {
                return bad(format!("kill switch NOT released, could not save: {}", e));
            }
            self.eng.set_kill(false);
            return okr(
                "kill switch released; entries allowed again (REAL still needs arming)",
                None,
            );
        }
        self.log.log(
            2,
            "kill switch activated",
            &[("close", ar.close.to_string())],
        );
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        let rep = match rt {
            Ok(r) => r.block_on(async {
                self.eng
                    .kill_switch(ar.close, Duration::from_secs(15))
                    .await
            }),
            Err(e) => {
                // still block new entries even if the cleanup cannot run
                self.eng.set_kill(true);
                let mut rep = eng::KillReport::default();
                rep.add(false, format!("cleanup did not run: {}", e));
                if let Err(e) = self.eng.persist_kill(true) {
                    rep.add(
                        false,
                        format!("kill switch will not survive a restart: {}", e),
                    );
                }
                rep
            }
        };
        let mut text = "KILL SWITCH ON: all new entries rejected, REAL disarmed.".to_string();
        if ar.close {
            text.push_str(" Closing positions.");
        } else {
            text.push_str(
                " Pending entry orders cancelled; open positions keep their native SL/TP.",
            );
        }
        if !rep.failed.is_empty() {
            text.push_str("\nNOT CONFIRMED, check the exchange manually:");
            for f in &rep.failed {
                text.push_str(&format!("\n - {}", f));
            }
            return bad(text);
        }
        text.push_str("\nAll steps confirmed by the exchange.");
        okr(text, None)
    }

    fn cmd_api_set(&self, ar: &Args) -> ctl::Resp {
        let p = ar.profile.to_uppercase();
        if !creds::valid_profile(&p) {
            return bad("profile must be demo, simulated or real");
        }
        if !self.cfg.lock().unwrap().mode_enabled(&p) {
            return bad(format!(
                "{} mode is disabled by the trading configuration",
                p
            ));
        }
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let info = match rt.block_on(creds::validate(&p, &ar.key, &ar.secret)) {
            Ok(i) => i,
            Err(e) => {
                return bad(format!(
                    "validation failed, previous credentials kept: {}",
                    e
                ))
            }
        };
        let exchange_mode = p == "DEMO" || p == "REAL";
        if p == "REAL" {
            self.eng.arm(false);
        }
        if let Err(e) = self.creds.set(&p, &ar.key, &ar.secret, &info.identity) {
            return bad(format!("could not store credentials, previous kept: {}", e));
        }
        let mut msg = format!(
            "{} credentials activated ({}, identity {})",
            p, info.detail, info.identity
        );
        for w in &info.warnings {
            msg.push_str(&format!("\nWARN {}", w));
        }
        if exchange_mode {
            let _ = self.setup_exchange(&p);
            if !self.eng.account_ids(&p).is_empty() {
                match rt.block_on(self.eng.reconcile(&p)) {
                    Ok(()) => msg.push_str("\nreconciled positions with the exchange"),
                    Err(e) => msg.push_str(&format!(
                        "\nWARN reconcile with new credentials failed: {}",
                        e
                    )),
                }
            }
            // New credentials need a fresh private stream (old stream/listen key must not linger).
            self.ensure_user_stream(&p);
        }
        if p == "REAL" {
            msg.push_str("\nREAL is DISARMED. Re-arm explicitly with: xemcore real arm");
        }
        okr(msg, None)
    }

    fn cmd_api_remove(&self, ar: &Args) -> ctl::Resp {
        let p = ar.profile.to_uppercase();
        if !creds::valid_profile(&p) {
            return bad("profile must be demo, simulated or real");
        }
        let expected = format!("REMOVE {} API", p);
        if ar.confirm != expected {
            return bad(format!(
                "confirmation required: repeat with --yes (xemcore api remove {})",
                p.to_lowercase()
            ));
        }
        let running: Vec<String> = self
            .mgr
            .statuses()
            .into_iter()
            .filter(|s| s.mode == p && s.state != "stopped" && s.state != "failed")
            .map(|s| s.name)
            .collect();
        if !running.is_empty() {
            return bad(format!(
                "stop {} strategies first: xemcore strategy stop {}",
                p,
                running.join(", ")
            ));
        }
        let positions = self.eng.position_views(&p, "");
        let orders = self.eng.order_views(&p, "");
        if !positions.is_empty() || !orders.is_empty() {
            return bad(format!(
                "{} still has {} open position(s) and {} pending order(s); close/cancel them before removing credentials so they remain protected",
                p,
                positions.len(),
                orders.len()
            ));
        }
        if p == "REAL" {
            self.eng.arm(false);
        }
        let removed = match self.creds.remove(&p) {
            Ok(v) => v,
            Err(e) => return bad(format!("could not remove {} credentials: {}", p, e)),
        };
        if p != "SIMULATED" {
            self.teardown_exchange(&p);
        }
        let mut msg = if removed {
            format!("{} API credentials removed", p)
        } else {
            format!("{} API credentials were already absent", p)
        };
        if p == "REAL" {
            msg.push_str("\nREAL is DISARMED and the exchange adapter has been removed.");
        }
        let db = self.eng.db_status();
        if !db.healthy {
            msg.push_str(&format!(
                "\nWARN database persistence degraded: {}",
                db.last_error
            ));
        }
        okr(msg, None)
    }

    fn cmd_api_status(&self) -> ctl::Resp {
        let cfg = self.cfg.lock().unwrap().clone();
        let mut rows: Vec<Vec<String>> = Vec::new();
        for p in creds::PROFILES {
            if !cfg.mode_enabled(p) {
                rows.push(vec![
                    p.into(),
                    "disabled".into(),
                    "-".into(),
                    "-".into(),
                    "-".into(),
                ]);
                continue;
            }
            let ad = if p != "SIMULATED" {
                self.eng.has_exchange(p).to_string()
            } else {
                "-".into()
            };
            rows.push(vec![
                p.into(),
                self.creds.configured(p).to_string(),
                ts(self.creds.updated(p)),
                self.creds.identity(p),
                ad,
            ]);
        }
        okr(
            tbl(
                &[
                    "PROFILE",
                    "CONFIGURED",
                    "UPDATED(UTC)",
                    "IDENTITY",
                    "ADAPTER",
                ],
                &rows,
            ) + "(secrets are never displayed)",
            None,
        )
    }

    fn cmd_api_test(&self, ar: &Args) -> ctl::Resp {
        let profs: Vec<String> = if ar.profile.is_empty() {
            creds::PROFILES.iter().map(|x| x.to_string()).collect()
        } else {
            vec![ar.profile.to_uppercase()]
        };
        let mut l: Vec<String> = Vec::new();
        let mut ok_all = true;
        let cfg = self.cfg.lock().unwrap().clone();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        for p in &profs {
            if !cfg.mode_enabled(p) {
                if !ar.profile.is_empty() {
                    return bad(format!(
                        "{} mode is disabled by the trading configuration",
                        p
                    ));
                }
                l.push(format!("SKIP {}: disabled", p));
                continue;
            }
            let (k, s, ok) = self.creds.get(p);
            if !ok {
                l.push(format!("FAIL {}: not configured", p));
                ok_all = false;
                continue;
            }
            match rt.block_on(creds::validate(p, &k, &s)) {
                Ok(info) => l.push(format!("PASS {}: {}", p, info.detail)),
                Err(e) => {
                    l.push(format!("FAIL {}: {}", p, e));
                    ok_all = false;
                }
            }
        }
        let mut r = okr(l.join("\n"), None);
        if !ok_all {
            r.ok = false;
            r.err = "one or more profiles failed".into();
        }
        r
    }

    fn conn(&self) -> String {
        let st = self.hub.status();
        let mut parts: Vec<String> = Vec::new();
        for w in &st.ws {
            parts.push(format!(
                "{}={}",
                w.name,
                if w.connected { "up" } else { "DOWN" }
            ));
        }
        if st.rest_fallback_active {
            parts.push("REST-FALLBACK".into());
        }
        parts.join(" ")
    }

    fn cmd_market_status(&self) -> ctl::Resp {
        let s = self.hub.status();
        let mut rows: Vec<Vec<String>> = Vec::new();
        for w in &s.ws {
            rows.push(vec![
                w.name.clone(),
                w.connected.to_string(),
                w.streams.to_string(),
                age_str(w.last_msg_age_ms),
                w.msgs.to_string(),
                w.reconnects.to_string(),
                w.last_err.clone(),
            ]);
        }
        let mut t = tbl(
            &[
                "WS",
                "CONNECTED",
                "STREAMS",
                "LAST_MSG",
                "MSGS",
                "RECONNECTS",
                "LAST_ERROR",
            ],
            &rows,
        );
        t.push_str(&format!(
            "events={} last_event={} rest_rtt={}ms event_lag={}ms clock_offset={}ms rest_fallback={} listeners={}\n",
            s.events, age_str(s.last_event_age_ms), s.rest_rtt_ms, s.event_lag_ms, s.clock_offset_ms, s.rest_fallback_active, s.listeners
        ));
        okr(
            t,
            Some(serde_json::to_value(&s).unwrap_or(serde_json::Value::Null)),
        )
    }

    fn cmd_market_symbols(&self, ar: &Args) -> ctl::Resp {
        let all = self.syms.trading();
        let f = ar.symbol.to_uppercase();
        let mut rows: Vec<Vec<String>> = Vec::new();
        for s in &all {
            if !f.is_empty() && !s.contains(&f) {
                continue;
            }
            if let Some(i) = self.syms.get(s) {
                rows.push(vec![
                    s.clone(),
                    g(i.tick),
                    g(i.step),
                    g(i.min_qty),
                    g(i.min_notional),
                ]);
            }
            if rows.len() >= 500 {
                break;
            }
        }
        let t = tbl(
            &["SYMBOL", "TICK", "STEP", "MIN_QTY", "MIN_NOTIONAL"],
            &rows,
        ) + &format!(
            "{} shown, {} trading perpetual symbols total",
            rows.len(),
            all.len()
        );
        okr(t, None)
    }

    fn cli_watch_sym(&self, sym: &str) -> Result<(), String> {
        if *self.cli_watch.lock().unwrap().get(sym).unwrap_or(&false) {
            return Ok(());
        }
        if self.syms.count() > 0 && self.syms.get(sym).is_none() {
            return Err(format!("unknown symbol {}", sym));
        }
        let hub = self.hub.clone();
        let s = sym.to_string();
        sup::futures_block_on(async move { hub.watch(&format!("cli:{}", s), &[s]).await })?;
        self.cli_watch.lock().unwrap().insert(sym.to_string(), true);
        Ok(())
    }

    fn cmd_price(&self, ar: &Args, mark: bool) -> ctl::Resp {
        let sym = ar.symbol.to_uppercase();
        if sym.is_empty() {
            return bad("symbol required");
        }
        if let Err(e) = self.cli_watch_sym(&sym) {
            return bad(e);
        }
        let mut ok = false;
        for _ in 0..40 {
            if let Some(st) = self.hub.state(&sym) {
                if (!mark && st.last > 0.0) || (mark && st.mark > 0.0) {
                    ok = true;
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let st = self.hub.state(&sym).unwrap_or_default();
        let now = xt::now_ms();
        if !ok {
            let text = format!(
                "{}: NO DATA received yet (connection: {})",
                sym,
                self.conn()
            );
            return okr(text, serde_json::to_value(&st).ok());
        }
        if mark {
            let text = format!(
                "{} mark={} index={} funding={:.6}% next_funding={}\nreceived {} (age {})  connection: {}",
                sym, g(st.mark), g(st.index), st.funding * 100.0, ts(st.next_funding), ts(st.mark_recv), age_str(now - st.mark_recv), self.conn()
            );
            return okr(text, serde_json::to_value(&st).ok());
        }
        let text = format!(
            "{} last={} bid={} ask={}\nlast trade time {}, received {} (age {})  source={}  connection: {}",
            sym, g(st.last), g(st.bid), g(st.ask), ts(st.last_ts), ts(st.last_recv), age_str(now - st.last_recv), st.src, self.conn()
        );
        okr(text, serde_json::to_value(&st).ok())
    }

    fn cmd_watch(&self, ar: &Args) -> ctl::Resp {
        let syms: Vec<String> = if ar.symbols.is_empty() {
            self.cfg.lock().unwrap().watch_symbols.clone()
        } else {
            ar.symbols.clone()
        };
        let mut rows: Vec<Vec<String>> = Vec::new();
        let now = xt::now_ms();
        for s in &syms {
            let s = s.to_uppercase();
            if let Err(e) = self.cli_watch_sym(&s) {
                return bad(e);
            }
            let st = self.hub.state(&s).unwrap_or_default();
            let r = st.last_recv.max(st.mark_recv);
            let age = if r > 0 { now - r } else { -1 };
            rows.push(vec![
                s.clone(),
                g(st.last),
                g(st.mark),
                g(st.bid),
                g(st.ask),
                format!("{:.4}%", st.funding * 100.0),
                age_str(age),
            ]);
        }
        let t = tbl(
            &["SYMBOL", "LAST", "MARK", "BID", "ASK", "FUNDING", "AGE"],
            &rows,
        ) + "connection: "
            + &self.conn();
        okr(t, None)
    }

    fn cmd_latency(&self) -> ctl::Resp {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let res = rt.block_on(self.rest.sync_time());
        let s = self.hub.status();
        let mut t = match &res {
            Ok((off, rtt)) => format!("REST round-trip: {}ms (clock offset {}ms)\n", rtt, off),
            Err(e) => format!("REST probe failed: {}\n", e),
        };
        t.push_str(&format!(
            "websocket event lag (local receive - exchange event time): {}ms\n",
            s.event_lag_ms
        ));
        for w in &s.ws {
            t.push_str(&format!(
                "ws {}: connected={} last_msg={}\n",
                w.name,
                w.connected,
                age_str(w.last_msg_age_ms)
            ));
        }
        okr(t, None)
    }

    fn cmd_events(&self) -> ctl::Resp {
        let s = self.hub.status();
        let mut keys: Vec<String> = s.by_type.keys().cloned().collect();
        keys.sort();
        let mut t = format!(
            "total events: {}  last event: {} ago\n",
            s.events,
            age_str(s.last_event_age_ms)
        );
        for k in &keys {
            t.push_str(&format!("  {:<14} {}\n", k, s.by_type[k]));
        }
        t.push_str("recent (sampled):\n  ");
        t.push_str(&self.hub.recent().join("\n  "));
        okr(
            t,
            Some(serde_json::to_value(&s.by_type).unwrap_or(serde_json::Value::Null)),
        )
    }

    fn cmd_strategy_list(&self) -> ctl::Resp {
        let mut rows: Vec<Vec<String>> = Vec::new();
        for i in self.mgr.list() {
            let mut st = i.running.join(",");
            if st.is_empty() {
                st = "stopped".into();
            }
            let mut d = i.description.clone();
            if !i.err.is_empty() {
                d = format!("INVALID: {}", i.err);
            }
            rows.push(vec![
                i.name.clone(),
                i.version.clone(),
                i.language.clone(),
                i.subs.to_string(),
                st,
                d,
            ]);
        }
        okr(
            tbl(
                &["NAME", "VERSION", "LANG", "SUBS", "STATE", "DESCRIPTION"],
                &rows,
            ),
            None,
        )
    }

    fn cmd_strategy_start(&self, ar: &Args) -> ctl::Resp {
        let mode = if ar.mode.is_empty() {
            xt::SIM.to_string()
        } else {
            match xt::parse_mode(&ar.mode) {
                Some(m) if m != xt::BACKTEST => m,
                _ => return bad("mode must be simulated, demo or real"),
            }
        };
        if mode == xt::REAL && ar.confirm != "START REAL" {
            return bad("REAL requires explicit confirmation");
        }
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _g = rt.enter();
        match self.mgr.start(&ar.name, &mode, ar.capital) {
            Ok(()) => okr(format!("started {} in {} mode", ar.name, mode), None),
            Err(e) => bad(e),
        }
    }

    fn cmd_strategy_status(&self, ar: &Args) -> ctl::Resp {
        let st = self.mgr.status(&ar.name);
        if st.is_empty() {
            return okr(
                format!(
                    "strategy {} is not running (see: xemcore strategy list)",
                    ar.name
                ),
                None,
            );
        }
        let mut sb = String::new();
        for s in &st {
            sb.push_str(&format!(
                "{}  state={} pid={} restarts={}\n  symbols={} timeframes={}\n  heartbeat={} last_analysis={} pending={} dropped={} rss={:.0}MB cpu={:.0}%\n  last_signal={:?} ({} ago)\n",
                s.account, s.state, s.pid, s.restarts, s.symbols.join(","), s.timeframes.join(","), age_str(s.heartbeat_age_ms), age_str(s.last_analysis_age_ms),
                s.pending_events, s.dropped_events, s.rss_mb, s.cpu_pct, s.last_signal, age_str(xt::now_ms() - s.last_signal_at)
            ));
            if !s.last_error.is_empty() {
                sb.push_str(&format!("  last_error={}\n", s.last_error));
            }
            if let Some(v) = self.eng.account_view_one(&s.account) {
                sb.push_str(&format!(
                    "  equity={:.2} balance={:.2} trades={} win%={:.1} positions={} halted={:?}\n  accounting: {}\n",
                    v.equity, v.balance, v.trades, v.win_rate_pct, v.positions, v.halted, accounting_text(&v.accounting)
                ));
            }
        }
        okr(sb, serde_json::to_value(&st).ok())
    }

    fn mode_arg(&self, ar: &Args) -> String {
        xt::parse_mode(&ar.mode).unwrap_or_default()
    }
    fn ids_for(&self, ar: &Args) -> Vec<String> {
        let m = self.mode_arg(ar);
        self.eng
            .account_ids(&m)
            .into_iter()
            .filter(|id| ar.name.is_empty() || id.starts_with(&format!("{}:", ar.name)))
            .collect()
    }

    fn cmd_positions(&self, ar: &Args) -> ctl::Resp {
        let mut rows: Vec<Vec<String>> = Vec::new();
        for id in self.ids_for(ar) {
            for p in self.eng.position_views("", &id) {
                rows.push(vec![
                    p.strategy.clone(),
                    p.mode.clone(),
                    p.position.symbol.clone(),
                    p.position.side.clone(),
                    g(p.position.qty),
                    g(p.position.entry),
                    g(p.position.mark),
                    g(p.position.sl),
                    g(p.position.tp),
                    format!("{}x", p.position.lev),
                    f2(p.position.margin),
                    f2(p.upnl),
                    format!("{:.2}%", p.upnl_pct),
                    dur_str(p.duration_ms),
                    p.position.accounting.clone(),
                ]);
            }
        }
        okr(
            tbl(
                &[
                    "STRATEGY",
                    "MODE",
                    "SYMBOL",
                    "SIDE",
                    "QTY",
                    "ENTRY",
                    "MARK",
                    "SL",
                    "TP",
                    "LEV",
                    "MARGIN",
                    "PNL",
                    "PNL%",
                    "HELD",
                    "ENTRY_ACCOUNTING",
                ],
                &rows,
            ),
            None,
        )
    }

    fn cmd_orders(&self, ar: &Args) -> ctl::Resp {
        let mut rows: Vec<Vec<String>> = Vec::new();
        for id in self.ids_for(ar) {
            for o in self.eng.order_views("", &id) {
                rows.push(vec![
                    o.id,
                    o.acct,
                    o.symbol,
                    o.side,
                    o.typ,
                    g(o.price),
                    g(o.qty),
                    g(o.sl),
                    g(o.tp),
                    o.status,
                    ts(o.created),
                ]);
            }
        }
        okr(
            tbl(
                &[
                    "ID", "ACCOUNT", "SYMBOL", "SIDE", "TYPE", "PRICE", "QTY", "SL", "TP",
                    "STATUS", "CREATED",
                ],
                &rows,
            ),
            None,
        )
    }

    fn cmd_trades(&self, ar: &Args) -> ctl::Resp {
        let n = if ar.limit <= 0 { 20 } else { ar.limit };
        let mut all: Vec<xt::Trade> = Vec::new();
        for id in self.ids_for(ar) {
            all.extend(self.eng.trades(&id, n));
        }
        all.sort_by_key(|t| t.closed);
        if all.len() as i64 > n {
            let start = all.len() - n as usize;
            all = all[start..].to_vec();
        }
        if ar.format == "csv" {
            return okr(eng::trades_csv(&all), None);
        }
        let mut rows: Vec<Vec<String>> = Vec::new();
        for t in &all {
            rows.push(vec![
                ts(t.closed),
                t.acct.clone(),
                t.symbol.clone(),
                t.side.clone(),
                g(t.qty),
                g(t.entry),
                g(t.exit),
                f2(t.net),
                f2(t.fees),
                t.exit_reason.clone(),
                t.accounting_status(),
            ]);
        }
        okr(
            tbl(
                &[
                    "CLOSED(UTC)",
                    "ACCOUNT",
                    "SYMBOL",
                    "SIDE",
                    "QTY",
                    "ENTRY",
                    "EXIT",
                    "NET",
                    "FEES",
                    "EXIT_REASON",
                    "ACCOUNTING",
                ],
                &rows,
            ),
            serde_json::to_value(&all).ok(),
        )
    }

    fn cmd_balance(&self, ar: &Args) -> ctl::Resp {
        let m = self.mode_arg(ar);
        let mut rows: Vec<Vec<String>> = Vec::new();
        for v in self.eng.views() {
            if !m.is_empty() && v.mode != m {
                continue;
            }
            if !ar.name.is_empty() && !v.id.starts_with(&format!("{}:", ar.name)) {
                continue;
            }
            rows.push(vec![
                v.id,
                v.mode,
                f2(v.initial),
                f2(v.balance),
                f2(v.equity),
                f2(v.margin_used),
                f2(v.unrealized_pnl),
            ]);
        }
        let mut t = tbl(
            &[
                "ACCOUNT",
                "MODE",
                "INITIAL",
                "BALANCE",
                "EQUITY",
                "MARGIN_USED",
                "UNREALIZED",
            ],
            &rows,
        );
        for m in [xt::DEMO, xt::REAL] {
            if self.eng.has_exchange(m) {
                let (w, av) = self.eng.exchange_balance(m);
                t.push_str(&format!(
                    "{} exchange wallet: {:.2} USDT, available {:.2} (as of last reconcile)\n",
                    m, w, av
                ));
            }
        }
        okr(t, None)
    }

    fn cmd_pnl(&self, _ar: &Args) -> ctl::Resp {
        let mut agg: BTreeMap<String, (f64, f64, f64, f64)> = BTreeMap::new();
        for v in self.eng.views() {
            let e = agg.entry(v.mode).or_insert((0.0, 0.0, 0.0, 0.0));
            e.0 += v.realized_pnl;
            e.1 += v.unrealized_pnl;
            e.2 += v.fees;
            e.3 += v.funding;
        }
        let mut rows: Vec<Vec<String>> = Vec::new();
        for md in [xt::DEMO, xt::SIM, xt::REAL] {
            if let Some(x) = agg.get(md) {
                rows.push(vec![
                    md.to_string(),
                    f2(x.0),
                    f2(x.1),
                    f2(-x.2),
                    f2(x.3),
                    f2(x.0 + x.1 - x.2 + x.3),
                ]);
            }
        }
        okr(
            tbl(
                &[
                    "MODE",
                    "REALIZED(gross)",
                    "UNREALIZED",
                    "FEES",
                    "FUNDING",
                    "NET",
                ],
                &rows,
            ),
            None,
        )
    }

    fn format_report(
        &self,
        r: &eng::Report,
        format: &str,
        reasons: Option<&BTreeMap<String, i64>>,
    ) -> String {
        match format {
            "json" => serde_json::to_string_pretty(r).unwrap_or_default(),
            "csv" => eng::trades_csv(&r.trade_list),
            _ => {
                let mut m: BTreeMap<String, i64> = BTreeMap::new();
                if let Some(rs) = reasons {
                    m = rs.clone();
                } else {
                    for t in &r.trade_list {
                        *m.entry(t.exit_reason.clone()).or_insert(0) += 1;
                    }
                }
                let mut sb = String::new();
                sb.push_str(&format!("{}  [{}]\n", r.acct, r.mode));
                sb.push_str(&format!("  period        {} -> {}\n", ts(r.from), ts(r.to)));
                sb.push_str(&format!(
                    "  capital       {:.2} -> {:.2}   net PnL {:.2}   ROI {:.2}%\n",
                    r.initial, r.final_balance, r.net_pnl, r.roi_pct
                ));
                sb.push_str(&format!("  trades        {} (win {} / loss {})   win rate {:.1}%   profit factor {:.2}\n", r.trades, r.wins, r.losses, r.win_rate_pct, r.profit_factor));
                sb.push_str(&format!(
                    "  accounting    {} (gross PnL / fees)\n",
                    accounting_text(&r.accounting)
                ));
                sb.push_str(&format!(
                    "  avg win/loss  {:.2} / {:.2}   avg RR {:.2}   avg duration {}\n",
                    r.avg_win,
                    r.avg_loss,
                    r.avg_rr,
                    dur_str(r.avg_duration_ms)
                ));
                sb.push_str(&format!(
                    "  fees {:.2}   funding {:.2}   max drawdown {:.2} ({:.1}%)\n",
                    r.fees, r.funding, r.max_drawdown, r.max_drawdown_pct
                ));
                let keys: Vec<String> = m.keys().cloned().collect();
                if !keys.is_empty() {
                    sb.push_str("  exit reasons  ");
                    for k in keys {
                        sb.push_str(&format!("{}={}  ", k, m[&k]));
                    }
                    sb.push('\n');
                }
                if !r.equity_curve.is_empty() {
                    sb.push_str(&format!(
                        "  equity curve  {} points (use --json for the full curve)\n",
                        r.equity_curve.len()
                    ));
                }
                for w in &r.warnings {
                    sb.push_str(&format!("  note: {}\n", w));
                }
                sb
            }
        }
    }

    fn cmd_report(&self, ar: &Args) -> ctl::Resp {
        let mut out: Vec<String> = Vec::new();
        for id in self.ids_for(ar) {
            if let Some(r) = self.eng.report_for(&id, None) {
                out.push(self.format_report(&r, &ar.format, None));
            }
        }
        if out.is_empty() {
            return bad(format!("no account found for strategy {:?}", ar.name));
        }
        okr(out.join("\n"), None)
    }

    fn report_by_ref(&self, r: &str) -> Result<eng::Report, String> {
        if r.starts_with("bt-") {
            let (rep, _) = self.bt.report(r, false)?;
            return Ok(rep);
        }
        let mut best = eng::Report::default();
        let mut found = false;
        for id in self.eng.account_ids("") {
            if id.starts_with(&format!("{}:", r)) {
                if let Some(rep) = self.eng.report_for(&id, None) {
                    if !found || rep.trades > best.trades {
                        best = rep;
                        found = true;
                    }
                }
            }
        }
        if !found {
            return Err(format!(
                "nothing to report for {:?} (strategy name or backtest id)",
                r
            ));
        }
        Ok(best)
    }

    fn cmd_compare(&self, ar: &Args) -> ctl::Resp {
        let x = match self.report_by_ref(&ar.a) {
            Ok(r) => r,
            Err(e) => return bad(e),
        };
        let y = match self.report_by_ref(&ar.b) {
            Ok(r) => r,
            Err(e) => return bad(e),
        };
        let row = |n: &str, f: &dyn Fn(&eng::Report) -> String| vec![n.to_string(), f(&x), f(&y)];
        let rows = vec![
            row("mode", &|r| r.mode.clone()),
            row("trades", &|r| r.trades.to_string()),
            row("net PnL", &|r| f2(r.net_pnl)),
            row("ROI %", &|r| f2(r.roi_pct)),
            row("win rate %", &|r| f2(r.win_rate_pct)),
            row("profit factor", &|r| f2(r.profit_factor)),
            row("avg RR", &|r| f2(r.avg_rr)),
            row("max DD %", &|r| f2(r.max_drawdown_pct)),
            row("fees", &|r| f2(r.fees)),
            row("funding", &|r| f2(r.funding)),
            row("avg duration", &|r| dur_str(r.avg_duration_ms)),
        ];
        okr(tbl(&["METRIC", &x.acct, &y.acct], &rows), None)
    }

    fn cmd_backtest_start(&self, ar: &Args) -> ctl::Resp {
        let c = bt::Cfg {
            strategy: ar.name.clone(),
            from: ar.from,
            to: ar.to,
            symbols: ar.symbols.clone(),
            timeframe: ar.timeframe.clone(),
            capital: ar.capital,
            leverage: ar.leverage,
            taker_fee: ar.taker_fee,
            maker_fee: ar.maker_fee,
            slippage_bps: ar.slippage_bps,
            allow_gaps: if ar.allow_gaps { Some(true) } else { None },
        };
        match self.bt.start(c.clone()) {
            Ok(j) => okr(
                format!(
                    "backtest {} queued ({}, {} -> {}, tf={}). Watch: xemcore backtest status {}",
                    j.id,
                    ar.name,
                    ts(c.from),
                    ts(c.to),
                    c.timeframe,
                    j.id
                ),
                Some(serde_json::json!(j.id)),
            ),
            Err(e) => bad(e),
        }
    }

    fn cmd_backtest_list(&self) -> ctl::Resp {
        let mut rows: Vec<Vec<String>> = Vec::new();
        let (views, total, _) = self.bt.list_page(&store::BTQuery {
            limit: 100,
            ..Default::default()
        });
        for j in &views {
            let net = j
                .report
                .as_ref()
                .map(|r| f2(r.net_pnl))
                .unwrap_or_else(|| "-".into());
            rows.push(vec![
                j.id.clone(),
                j.cfg.strategy.clone(),
                j.cfg.timeframe.clone(),
                j.status.clone(),
                format!("{:.1}%", j.progress_pct),
                format!("{} -> {}", ts(j.cfg.from), ts(j.cfg.to)),
                net,
            ]);
        }
        let mut out = tbl(
            &["ID", "STRATEGY", "TF", "STATUS", "PROGRESS", "RANGE", "NET"],
            &rows,
        );
        if total > views.len() as i64 {
            out.push_str(&format!("\nshowing the newest {} of {} backtests (page through all of them in the web dashboard or the /api/history/backtests API)\n", views.len(), total));
        }
        let n = self.bt.legacy_pending();
        if n > 0 {
            out.push_str(&format!("\n{} backtest(s) from the previous version are still being moved to the new report tables; they appear here when done (or query one by id).\n", n));
        }
        okr(out, None)
    }

    fn cmd_backtest_status(&self, ar: &Args) -> ctl::Resp {
        let Some(s) = self.bt.view(&ar.id) else {
            return bad(format!("unknown backtest {}", ar.id));
        };
        let mut t = format!(
            "{}  {}  status={} progress={:.1}% events={} clock={}\n",
            s.id,
            s.cfg.strategy,
            s.status,
            s.progress_pct,
            s.events,
            ts(s.clock)
        );
        if !s.error.is_empty() {
            t.push_str(&format!("error: {}\n", s.error));
        }
        for w in &s.warnings {
            t.push_str(&format!("note: {}\n", w));
        }
        okr(t, None)
    }

    fn cmd_backtest_report(&self, ar: &Args) -> ctl::Resp {
        if ar.id.starts_with("bt-") {
            if ar.format == "json" || ar.format == "csv" {
                match self.bt.report(&ar.id, true) {
                    Ok((r, _)) => return okr(self.format_report(&r, &ar.format, None), None),
                    Err(e) => return bad(e),
                }
            }
            match self.bt.report(&ar.id, false) {
                Ok((r, _)) => match self.bt.exit_reasons(&ar.id) {
                    Ok(reasons) => return okr(self.format_report(&r, "", Some(&reasons)), None),
                    Err(e) => return bad(e),
                },
                Err(e) => return bad(e),
            }
        }
        match self.report_by_ref(&ar.id) {
            Ok(r) => okr(self.format_report(&r, &ar.format, None), None),
            Err(e) => bad(e),
        }
    }

    fn cmd_real_arm(&self, ar: &Args) -> ctl::Resp {
        if !self.cfg.lock().unwrap().mode_enabled("REAL") {
            return bad("REAL mode is disabled by trading_simulated_only");
        }
        if ar.confirm != "ARM REAL" {
            return bad("REAL arming requires typed confirmation");
        }
        self.eng.arm(true);
        okr("REAL ARMED: REAL strategies may now place REAL orders. Disarm with: xemcore real disarm", None)
    }

    fn cmd_demo_test(&self, ar: &Args) -> ctl::Resp {
        let db = self.eng.db_status();
        if !db.healthy {
            return bad(format!(
                "DEMO test-order refused while account persistence is degraded: {}",
                db.last_error
            ));
        }
        let mut sym = ar.symbol.to_uppercase();
        if sym.is_empty() {
            sym = "BTCUSDT".into();
        }
        let Some(c) = self.client(xt::DEMO) else {
            return bad("DEMO credentials are not configured (xemcore api configure demo)");
        };
        let Some(info) = self.syms.get(&sym) else {
            return bad(format!(
                "unknown symbol {} (exchange info not loaded?)",
                sym
            ));
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let ex = eng::BnExchange {
            c: c.clone(),
            syms: self.syms.clone(),
            taker: self.eng.global().taker_fee,
            label: "DEMO".into(),
        };
        let mut lines: Vec<String> = Vec::new();
        let mut all_ok = true;
        let mut step = |name: &str,
                        err: Option<String>,
                        detail: String,
                        lines: &mut Vec<String>,
                        all_ok: &mut bool|
         -> bool {
            match err {
                Some(e) => {
                    *all_ok = false;
                    lines.push(format!("FAIL {}: {}", name, e));
                    false
                }
                None => {
                    lines.push(format!("PASS {} {}", name, detail));
                    true
                }
            }
        };
        rt.block_on(async {
            use eng::Exchange;
            let cleanup = || async {
                let _ = c.cancel_all_orders(&sym).await;
                let _ = c.cancel_all_algo(&sym).await;
                if let Ok(pos) = ex.positions().await {
                    if let Some(p) = pos.get(&sym) {
                        let (side, q) = if p.amt < 0.0 {
                            ("BUY", -p.amt)
                        } else {
                            ("SELL", p.amt)
                        };
                        let req = eng::OrderReq {
                            symbol: sym.clone(),
                            side: side.into(),
                            typ: "MARKET".into(),
                            qty: q,
                            price: 0.0,
                            reduce_only: true,
                            cid: xt::new_id("xxcl"),
                            ..Default::default()
                        };
                        let (st, _) = ex.submit(req).await;
                        let _ = st;
                    }
                }
            };
            let px = match c.ticker_price(&sym).await {
                Ok(p) => p,
                Err(e) => {
                    step(
                        "demo price",
                        Some(e.to_string()),
                        String::new(),
                        &mut lines,
                        &mut all_ok,
                    );
                    return;
                }
            };
            step(
                "demo price",
                None,
                format!("{}={:.4}", sym, px),
                &mut lines,
                &mut all_ok,
            );
            match c.balance().await {
                Ok((w, av)) => {
                    step(
                        "demo balance",
                        None,
                        format!("wallet={:.2} available={:.2}", w, av),
                        &mut lines,
                        &mut all_ok,
                    );
                }
                Err(e) => {
                    step(
                        "demo balance",
                        Some(e.to_string()),
                        String::new(),
                        &mut lines,
                        &mut all_ok,
                    );
                }
            }
            let min_n = if info.min_notional > 0.0 {
                info.min_notional
            } else {
                100.0
            };
            let mut qty = xt::floor_step(min_n * 1.3 / px, info.step);
            while qty * px < min_n * 1.05 || qty < info.min_qty {
                qty += info.step;
            }
            step(
                "margin/leverage setup",
                ex.setup(&sym, 2, "ISOLATED")
                    .await
                    .err()
                    .map(|e| e.to_string()),
                "ISOLATED 2x".into(),
                &mut lines,
                &mut all_ok,
            );
            // 1. limit order place/cancel/verify
            let lp = xt::nearest(px * 0.9, info.tick);
            let lcid = xt::new_id("xctl");
            let (lst, lerr) = ex
                .submit(eng::OrderReq {
                    symbol: sym.clone(),
                    side: "BUY".into(),
                    typ: "LIMIT".into(),
                    qty,
                    price: lp,
                    reduce_only: false,
                    cid: lcid.clone(),
                    ..Default::default()
                })
                .await;
            if step(
                "limit order placed",
                lerr.map(|e| e.to_string()),
                format!(
                    "cid={} price={} qty={} status={}",
                    lcid, lp, qty, lst.status
                ),
                &mut lines,
                &mut all_ok,
            ) {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let n = ex.open_orders(&sym).await.map(|v| v.len()).unwrap_or(0);
                let na = c.open_algo(&sym).await.map(|v| v.len()).unwrap_or(0);
                step(
                    "limit order visible as open",
                    if n >= 1 {
                        None
                    } else {
                        Some("no open order found".into())
                    },
                    format!("open={} algos={}", n, na),
                    &mut lines,
                    &mut all_ok,
                );
                let cst = ex.cancel(&sym, &lcid).await;
                let cerr_s = cst.as_ref().err().map(|e| e.to_string());
                let cstatus = cst.as_ref().map(|x| x.status.clone()).unwrap_or_default();
                step(
                    "limit order cancelled (by client id)",
                    cerr_s.clone(),
                    format!("status={}", cstatus),
                    &mut lines,
                    &mut all_ok,
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
                let n = ex.open_orders(&sym).await.map(|v| v.len()).unwrap_or(0);
                step(
                    "cancellation verified",
                    if n == 0 {
                        None
                    } else {
                        Some("order still open".into())
                    },
                    String::new(),
                    &mut lines,
                    &mut all_ok,
                );
            }
            // 2. market entry + protections + close
            let db = self.eng.db_status();
            if !db.healthy {
                step(
                    "market entry",
                    Some(format!("account persistence degraded: {}", db.last_error)),
                    String::new(),
                    &mut lines,
                    &mut all_ok,
                );
                return;
            }
            let mreq = eng::OrderReq {
                symbol: sym.clone(),
                side: "BUY".into(),
                typ: "MARKET".into(),
                qty,
                price: 0.0,
                reduce_only: false,
                cid: xt::new_id("xctm"),
                ..Default::default()
            };
            let (st, merr) = ex.submit(mreq.clone()).await;
            let mut mok = true;
            if let Some(e) = merr {
                mok = step(
                    "market entry",
                    Some(e.to_string()),
                    String::new(),
                    &mut lines,
                    &mut all_ok,
                );
            } else {
                let mut st2 = st;
                if !st2.terminal() {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    if let Ok(g) = ex.query(&sym, &mreq.cid).await {
                        st2 = g;
                    }
                }
                if st2.exec_qty <= 0.0 {
                    mok = step(
                        "market entry",
                        Some(format!("order not filled (status {})", st2.status)),
                        String::new(),
                        &mut lines,
                        &mut all_ok,
                    );
                } else {
                    let fill = st2.avg_price;
                    let fq = st2.exec_qty;
                    let fee = fq * fill * ex.taker;
                    step(
                        "market entry",
                        None,
                        format!("fill={} qty={} est_fee={:.4}", fill, fq, fee),
                        &mut lines,
                        &mut all_ok,
                    );
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let pos = ex.positions().await.unwrap_or_default();
                    let has = pos
                        .get(&sym)
                        .map(|p| p.amt > 0.0 && (p.amt - fq).abs() < info.step / 2.0)
                        .unwrap_or(false);
                    step(
                        "reconciliation: position matches",
                        if has {
                            None
                        } else {
                            Some("exchange position does not match fill".into())
                        },
                        format!(
                            "exchange amt={}",
                            pos.get(&sym).map(|p| p.amt).unwrap_or(0.0)
                        ),
                        &mut lines,
                        &mut all_ok,
                    );
                    let sl = xt::nearest(fill * 0.9, info.tick);
                    let tp = xt::nearest(fill * 1.1, info.tick);
                    let slr = ex
                        .protect(&sym, "SELL", "STOP_MARKET", sl, &xt::new_id("xsltest"))
                        .await;
                    let tpr = ex
                        .protect(
                            &sym,
                            "SELL",
                            "TAKE_PROFIT_MARKET",
                            tp,
                            &xt::new_id("xtptest"),
                        )
                        .await;
                    let sl_id = slr.clone().unwrap_or_default();
                    let tp_id = tpr.clone().unwrap_or_default();
                    let ok1 = step(
                        "native SL placed (algoOrder)",
                        slr.err().map(|e| e.to_string()),
                        format!("id={} trigger={}", sl_id, sl),
                        &mut lines,
                        &mut all_ok,
                    );
                    let ok2 = step(
                        "native TP placed (algoOrder)",
                        tpr.err().map(|e| e.to_string()),
                        format!("id={} trigger={}", tp_id, tp),
                        &mut lines,
                        &mut all_ok,
                    );
                    if ok1 && ok2 {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        let ids = c.open_algo(&sym).await.unwrap_or_default();
                        let has2 = ids.contains(&sl_id) && ids.contains(&tp_id);
                        step(
                            "SL+TP visible on exchange",
                            if has2 {
                                None
                            } else {
                                Some("protective orders not listed".into())
                            },
                            format!("algos={:?}", ids),
                            &mut lines,
                            &mut all_ok,
                        );
                        step(
                            "SL cancelled",
                            ex.cancel_protect(&sym, &sl_id)
                                .await
                                .err()
                                .map(|e| e.to_string()),
                            String::new(),
                            &mut lines,
                            &mut all_ok,
                        );
                        step(
                            "TP cancelled",
                            ex.cancel_protect(&sym, &tp_id)
                                .await
                                .err()
                                .map(|e| e.to_string()),
                            String::new(),
                            &mut lines,
                            &mut all_ok,
                        );
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        let ids = c.open_algo(&sym).await.unwrap_or_default();
                        step(
                            "protective cancellation verified",
                            if ids.is_empty() {
                                None
                            } else {
                                Some("algo orders remain".into())
                            },
                            String::new(),
                            &mut lines,
                            &mut all_ok,
                        );
                    }
                    let creq = eng::OrderReq {
                        symbol: sym.clone(),
                        side: "SELL".into(),
                        typ: "MARKET".into(),
                        qty: fq,
                        price: 0.0,
                        reduce_only: true,
                        cid: xt::new_id("xxtc"),
                        ..Default::default()
                    };
                    let (cst, cerr) = ex.submit(creq).await;
                    let _ = cst;
                    step(
                        "reduce-only close",
                        cerr.map(|e| e.to_string()),
                        String::new(),
                        &mut lines,
                        &mut all_ok,
                    );
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let pos = ex.positions().await.unwrap_or_default();
                    step(
                        "flat after close",
                        if !pos.contains_key(&sym) {
                            None
                        } else {
                            Some("position still open".into())
                        },
                        String::new(),
                        &mut lines,
                        &mut all_ok,
                    );
                }
            }
            let _ = mok;
            cleanup().await;
            let n = ex.open_orders(&sym).await.map(|v| v.len()).unwrap_or(0);
            let na = c.open_algo(&sym).await.map(|v| v.len()).unwrap_or(0);
            step(
                "cleanup: no open orders/algos left",
                if n == 0 && na == 0 {
                    None
                } else {
                    Some("leftovers remain".into())
                },
                format!("orders={} algos={}", n, na),
                &mut lines,
                &mut all_ok,
            );
        });
        let mut r = ctl::Resp {
            ok: all_ok,
            err: String::new(),
            text: lines.join("\n"),
            data: None,
        };
        if !all_ok {
            r.err = "one or more DEMO checks failed".into();
        }
        r
    }
}

fn accounting_text(c: &eng::AccountingCounts) -> String {
    format!(
        "exact={} mixed={} estimated={} simulated={} unknown={}; funding confirmed={}",
        c.exact_trades,
        c.mixed_trades,
        c.estimated_trades,
        c.simulated_trades,
        c.unknown_trades,
        c.funding_exact_trades
    )
}

pub type _AO = AO;
pub type _S = store::BTQuery;

//! xemcore CLI + daemon (Go: cmd/xemcore/main.go).
use crate::app;
use crate::bt;
use crate::creds;
use crate::ctl;
use crate::sup;
use crate::xt;

const USAGE: &str = "xemcore %s - modular Binance USD-M Futures trading framework

  xemcore start|stop|restart|status|health|logs|version

  xemcore api setup | configure demo|simulated|real [--force] | remove demo|simulated|real [--yes] | status | test [profile]

  xemcore market status|symbols [filter]|price SYM|mark SYM|watch [SYM...]|latency|events

  xemcore strategy install <dir> [--force] | list | validate <name> | start <name> --mode simulated|demo|real [--capital N]
                   stop <name> | reload <name> | status <name> | logs <name> [-n N] | remove <name> [--force] | resume <name>

  xemcore demo test-order [--symbol BTCUSDT] | demo start <strategy>
  xemcore simulate <strategy> [--capital 1000]

  xemcore backtest <strategy> --from 2025-01-01 --to 2025-02-01 [--symbols ALL|A,B] [--timeframe tick|1m|...]
                   [--capital 1000] [--leverage 20] [--fee-taker 0.0005] [--fee-maker 0.0002] [--slippage 2]
  xemcore backtest list | status|pause|resume|cancel|report <id> [--json|--csv]
  xemcore backtest delete <id> [--yes] | backtest clear [--yes]

  xemcore history clear [--yes]
  xemcore clear [history|backtests|all] [--yes]   (no target opens an interactive menu)

  xemcore positions|orders|trades|balance|pnl [--strategy NAME] [--mode MODE] [--limit N]
  xemcore report <strategy> [--mode M] [--json|--csv] | report compare <A> <B>   (A/B: strategy name or backtest id)

  xemcore real arm | disarm | start <strategy>
  xemcore kill [--close] | kill off | backup
  xemcore config show|reload | get [path] | set <path> <value> [--apply] | mode simulated|real|all [--apply]
  xemcore web setlogin <username> [--apply]     (prompts password; stores sha256 hash in config.json)
  xemcore web passwd [--apply]                  (change dashboard password for current username)
  xemcore web clearlogin [--apply]              (disable dashboard login)
  xemcore telegram setup --token TOKEN --chat CHAT_ID[,CHAT_ID...] [--poll-sec N] [--no-commands] [--disable signals,tpsl,market] [--apply]
  xemcore telegram status | test | enable|disable [--apply]

Global flags: --json prints raw data where available.
";

fn usage() -> String {
    USAGE.replace("%s", xt::version())
}

fn bool_flags(k: &str) -> bool {
    matches!(
        k,
        "json"
            | "csv"
            | "close"
            | "force"
            | "yes"
            | "follow"
            | "f"
            | "no-commands"
            | "no-poll-commands"
            | "apply"
            | "install"
            | "allow-partial"
            | "allow-gaps"
    )
}

fn parse_args(a: &[String]) -> (Vec<String>, std::collections::HashMap<String, String>) {
    let mut pos = Vec::new();
    let mut fl = std::collections::HashMap::new();
    let mut i = 0;
    while i < a.len() {
        let s = &a[i];
        if !s.starts_with('-') || s == "-" {
            pos.push(s.clone());
            i += 1;
            continue;
        }
        let k = s.trim_start_matches('-').to_string();
        if let Some(eq) = k.find('=') {
            fl.insert(k[..eq].to_string(), k[eq + 1..].to_string());
            i += 1;
            continue;
        }
        if bool_flags(&k) || i + 1 >= a.len() || a[i + 1].starts_with("--") {
            fl.insert(k, "true".into());
            i += 1;
            continue;
        }
        fl.insert(k, a[i + 1].clone());
        i += 2;
    }
    (pos, fl)
}

fn first(p: &[String]) -> String {
    p.first().cloned().unwrap_or_default()
}
fn need(p: &[String], n: usize, u: &str) {
    if p.len() < n {
        eprintln!("usage: xemcore {}", u);
        std::process::exit(1);
    }
}
fn fatal(msg: impl AsRef<str>) -> ! {
    eprintln!("{}", msg.as_ref());
    std::process::exit(1);
}
fn num(s: Option<&String>) -> f64 {
    s.and_then(|x| x.parse::<f64>().ok()).unwrap_or(0.0)
}
fn fmt_flag(fl: &std::collections::HashMap<String, String>) -> String {
    if fl.contains_key("json") {
        "json".into()
    } else if fl.contains_key("csv") {
        "csv".into()
    } else {
        String::new()
    }
}

fn parse_time(s: Option<&String>) -> i64 {
    let s = match s {
        Some(s) if !s.is_empty() => s,
        _ => fatal("--from and --to are required"),
    };
    if let Ok(n) = s.parse::<i64>() {
        if n < 100_000_000_000 {
            return n * 1000;
        }
        return n;
    }
    use chrono::NaiveDateTime;
    if let Ok(t) = chrono::DateTime::parse_from_rfc3339(s) {
        return t.timestamp_millis();
    }
    for f in [
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%d",
    ] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(s, f) {
            return dt.and_utc().timestamp_millis();
        }
        if f == "%Y-%m-%d" {
            if let Ok(d) = chrono::NaiveDate::parse_from_str(s, f) {
                return d.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_millis();
            }
        }
    }
    fatal(format!(
        "cannot parse time {:?} (use YYYY-MM-DD, RFC3339 or unix seconds/ms; UTC)",
        s
    ));
}

fn print_resp(r: &ctl::Resp) {
    if !r.text.is_empty() {
        println!("{}", r.text.trim_end_matches('\n'));
    }
    if !r.ok && !r.err.is_empty() {
        eprintln!("error: {}", r.err);
    }
}

fn call(paths: &xt::Paths, cmd: &str, args: Option<serde_json::Value>) -> ctl::Resp {
    match ctl::call(&paths.sock, cmd, args, std::time::Duration::from_secs(600)) {
        Ok(r) => {
            print_resp(&r);
            if !r.ok {
                std::process::exit(1);
            }
            r
        }
        Err(e) => fatal(format!(
            "cannot reach xemcore ({}).\nIs it running? Try: sudo systemctl start xemcore   (user must be root or in group xemcore)",
            e
        )),
    }
}

pub fn run() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        print!("{}", usage());
        return;
    }
    if args[0] == "__strategy-shim" {
        shim_main(&args[1..]);
        return;
    }
    let paths = xt::default_paths();
    if args[0] == "__backtest-worker" {
        let id = args.get(1).cloned().unwrap_or_default();
        if id.is_empty() {
            eprintln!("usage: xemcore __backtest-worker <job-id>");
            std::process::exit(2);
        }
        if let Err(e) = bt::worker_main(paths, &id) {
            eprintln!("xemcore backtest worker {}: {}", id, e);
            std::process::exit(1);
        }
        return;
    }
    let (_pos_all, fl_all) = parse_args(&args[1..]);
    match args[0].as_str() {
        "daemon" => run_daemon(&paths),
        "version" | "--version" | "-v" => println!("xemcore {}", xt::version()),
        "help" | "--help" | "-h" => print!("{}", usage()),
        "start" | "stop" | "restart" => {
            let st = std::process::Command::new("systemctl")
                .args([args[0].as_str(), "xemcore"])
                .status();
            match st {
                Ok(s) if s.success() => println!("xemcore: {} ok", args[0]),
                Ok(s) => fatal(format!("systemctl {} xemcore failed: {}", args[0], s)),
                Err(e) => fatal(format!(
                    "systemctl {} xemcore failed: {} (run with sudo)",
                    args[0], e
                )),
            }
        }
        "logs" => tail_log(&paths, &fl_all),
        "status" | "health" => {
            let r = call(&paths, &args[0], None);
            if args[0] == "health" {
                if let Some(d) = &r.data {
                    if d.get("healthy").and_then(|x| x.as_bool()) == Some(false) {
                        std::process::exit(1);
                    }
                }
            }
        }
        "api" => {
            let (pos, fl) = parse_args(&args[1..]);
            cmd_api(&paths, &pos, &fl);
        }
        "market" => {
            let (pos, fl) = parse_args(&args[1..]);
            cmd_market(&paths, &pos, &fl);
        }
        "strategy" => {
            let (pos, fl) = parse_args(&args[1..]);
            cmd_strategy(&paths, &pos, &fl);
        }
        "demo" => {
            let (pos, fl) = parse_args(&args[1..]);
            match first(&pos).as_str() {
                "test-order" => {
                    let _ = call(
                        &paths,
                        "demo.test-order",
                        Some(
                            serde_json::json!({"symbol": fl.get("symbol").cloned().unwrap_or_default()}),
                        ),
                    );
                }
                "start" => {
                    need(&pos, 2, "demo start <strategy>");
                    let _ = call(
                        &paths,
                        "strategy.start",
                        Some(
                            serde_json::json!({"name": pos[1], "mode": "demo", "capital": num(fl.get("capital"))}),
                        ),
                    );
                }
                _ => fatal("usage: demo test-order [--symbol S] | demo start <strategy>"),
            }
        }
        "simulate" => {
            let (pos, fl) = parse_args(&args[1..]);
            need(&pos, 1, "simulate <strategy> [--capital N]");
            let _ = call(
                &paths,
                "strategy.start",
                Some(
                    serde_json::json!({"name": pos[0], "mode": "simulated", "capital": num(fl.get("capital"))}),
                ),
            );
        }
        "backtest" => {
            let (pos, fl) = parse_args(&args[1..]);
            cmd_backtest(&paths, &pos, &fl);
        }
        "history" => {
            let (pos, fl) = parse_args(&args[1..]);
            match first(&pos).as_str() {
                "clear" => clear_history_cmd(&paths, &fl),
                _ => fatal("usage: xemcore history clear [--yes]"),
            }
        }
        "clear" => {
            let (pos, fl) = parse_args(&args[1..]);
            cmd_clear(&paths, &pos, &fl);
        }
        "positions" | "orders" | "trades" | "balance" | "pnl" => {
            let (_, fl) = parse_args(&args[1..]);
            let _ = call(
                &paths,
                &args[0],
                Some(serde_json::json!({
                    "name": fl.get("strategy").cloned().unwrap_or_default(),
                    "mode": fl.get("mode").cloned().unwrap_or_default(),
                    "limit": num(fl.get("limit")) as i64,
                    "format": fmt_flag(&fl),
                })),
            );
        }
        "report" => {
            let (pos, fl) = parse_args(&args[1..]);
            if first(&pos) == "compare" {
                need(&pos, 3, "report compare <A> <B>");
                let _ = call(
                    &paths,
                    "report.compare",
                    Some(serde_json::json!({"a": pos[1], "b": pos[2]})),
                );
            } else {
                need(&pos, 1, "report <strategy>");
                let _ = call(
                    &paths,
                    "report",
                    Some(
                        serde_json::json!({"name": pos[0], "mode": fl.get("mode").cloned().unwrap_or_default(), "format": fmt_flag(&fl)}),
                    ),
                );
            }
        }
        "real" => {
            let (pos, fl) = parse_args(&args[1..]);
            cmd_real(&paths, &pos, &fl);
        }
        "kill" => {
            let (pos, _fl) = parse_args(&args[1..]);
            if first(&pos) == "off" {
                let _ = call(&paths, "kill", Some(serde_json::json!({"on": false})));
            } else {
                let close = _fl.contains_key("close");
                let _ = call(
                    &paths,
                    "kill",
                    Some(serde_json::json!({"on": true, "close": close})),
                );
            }
        }
        "backup" => {
            let _ = call(&paths, "backup", None);
        }
        "config" => {
            cmd_config(&paths, &args[1..]);
        }
        "web" => {
            let (pos, fl) = parse_args(&args[1..]);
            cmd_web_config(&paths, &pos, &fl);
        }
        "telegram" => {
            let (pos, fl) = parse_args(&args[1..]);
            cmd_telegram(&paths, &pos, &fl);
        }
        other => {
            eprintln!("unknown command {:?}\n", other);
            print!("{}", usage());
            std::process::exit(2);
        }
    }
}

fn read_config_json_strict(path: &str) -> Result<serde_json::Value, String> {
    match std::fs::read_to_string(path) {
        Ok(b) => {
            let v: serde_json::Value =
                serde_json::from_str(&b).map_err(|e| format!("{}: {}", path, e))?;
            if v.is_object() {
                Ok(v)
            } else {
                Err(format!("{}: config root must be a JSON object", path))
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(serde_json::json!({})),
        Err(e) => Err(format!("{}: {}", path, e)),
    }
}

fn config_default_schema() -> serde_json::Value {
    serde_json::to_value(app::Config::default()).unwrap_or_else(|_| serde_json::json!({}))
}

fn config_schema_at<'a>(
    schema: &'a serde_json::Value,
    path: &str,
) -> Result<&'a serde_json::Value, String> {
    if path.trim().is_empty() {
        return Err("config key path must not be empty".into());
    }
    let mut cur = schema;
    let mut seen: Vec<&str> = Vec::new();
    for seg in path.split('.') {
        if seg.is_empty() {
            return Err(format!("invalid config key {:?}", path));
        }
        let Some(obj) = cur.as_object() else {
            return Err(format!(
                "{:?} is not a config section",
                seen.join(".")
            ));
        };
        let Some(next) = obj.get(seg) else {
            return Err(format!("unknown config key {:?}", path));
        };
        seen.push(seg);
        cur = next;
    }
    Ok(cur)
}

fn parse_config_value(
    path: &str,
    schema: &serde_json::Value,
    raw: &str,
) -> Result<serde_json::Value, String> {
    match schema {
        serde_json::Value::Bool(_) => match raw.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "on" | "enable" | "enabled" => Ok(serde_json::json!(true)),
            "false" | "0" | "no" | "off" | "disable" | "disabled" => {
                Ok(serde_json::json!(false))
            }
            _ => Err(format!(
                "{} expects a boolean (true/false, on/off, yes/no)",
                path
            )),
        },
        serde_json::Value::Number(n) if n.is_i64() || n.is_u64() => {
            let t = raw.trim().replace(',', "");
            let v = t
                .parse::<i64>()
                .map_err(|_| format!("{} expects an integer (got {:?})", path, raw))?;
            Ok(serde_json::json!(v))
        }
        serde_json::Value::Number(_) => {
            let t = raw.trim().replace(',', "");
            let v = t
                .parse::<f64>()
                .map_err(|_| format!("{} expects a number (got {:?})", path, raw))?;
            if !v.is_finite() {
                return Err(format!("{} expects a finite number", path));
            }
            let Some(num) = serde_json::Number::from_f64(v) else {
                return Err(format!("{} expects a finite number", path));
            };
            Ok(serde_json::Value::Number(num))
        }
        serde_json::Value::String(_) => {
            if raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"') {
                if let Ok(serde_json::Value::String(s)) = serde_json::from_str::<serde_json::Value>(raw)
                {
                    return Ok(serde_json::Value::String(s));
                }
            }
            Ok(serde_json::Value::String(raw.to_string()))
        }
        serde_json::Value::Array(_) => {
            let t = raw.trim();
            let arr: Vec<serde_json::Value> = if t.starts_with('[') {
                match serde_json::from_str::<serde_json::Value>(t) {
                    Ok(serde_json::Value::Array(a)) => a,
                    _ => {
                        return Err(format!(
                            "{} expects a JSON array or comma-separated values",
                            path
                        ))
                    }
                }
            } else if t.is_empty() {
                Vec::new()
            } else {
                t.split(',')
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .map(|s| serde_json::Value::String(s.to_string()))
                    .collect()
            };
            let mut out = Vec::new();
            for x in arr {
                match x {
                    serde_json::Value::String(s) => {
                        let s = s.trim();
                        if !s.is_empty() {
                            out.push(serde_json::Value::String(s.to_string()));
                        }
                    }
                    serde_json::Value::Number(n) => {
                        out.push(serde_json::Value::String(n.to_string()))
                    }
                    _ => {
                        return Err(format!(
                            "{} expects a list of strings/numbers",
                            path
                        ))
                    }
                }
            }
            Ok(serde_json::Value::Array(out))
        }
        serde_json::Value::Object(_) => {
            let v: serde_json::Value = serde_json::from_str(raw)
                .map_err(|_| format!("{} expects a JSON object", path))?;
            if !v.is_object() {
                return Err(format!("{} expects a JSON object", path));
            }
            Ok(v)
        }
        serde_json::Value::Null => Ok(serde_json::Value::String(raw.to_string())),
    }
}

fn set_json_path(
    cur: &mut serde_json::Value,
    segs: &[&str],
    val: serde_json::Value,
) -> Result<(), String> {
    let Some((seg, rest)) = segs.split_first() else {
        return Err("config key path must not be empty".into());
    };
    let obj = cur
        .as_object_mut()
        .ok_or_else(|| "config root must be a JSON object".to_string())?;
    if rest.is_empty() {
        obj.insert((*seg).to_string(), val);
        return Ok(());
    }
    let child = obj
        .entry((*seg).to_string())
        .or_insert_with(|| serde_json::json!({}));
    if !child.is_object() {
        *child = serde_json::json!({});
    }
    set_json_path(child, rest, val)
}

fn json_get_path<'a>(
    root: &'a serde_json::Value,
    path: &str,
) -> Option<&'a serde_json::Value> {
    let mut cur = root;
    for seg in path.split('.') {
        if seg.is_empty() {
            return None;
        }
        cur = cur.as_object()?.get(seg)?;
    }
    Some(cur)
}

fn validate_config_value(v: &serde_json::Value) -> Result<(), String> {
    let body = serde_json::to_string(v).map_err(|e| e.to_string())?;
    let mut cfg: app::Config =
        serde_json::from_str(&body).map_err(|e| format!("validation failed: {}", e))?;
    cfg.validate().map_err(|e| format!("validation failed: {}", e))
}

fn config_value_display(path: &str, val: &serde_json::Value) -> String {
    let last = path.rsplit('.').next().unwrap_or(path);
    if app::is_secret_config_key(last) {
        return "***".into();
    }
    serde_json::to_string(&app::redact_secrets(val)).unwrap_or_else(|_| "?".into())
}

fn config_path_hot(path: &str) -> bool {
    path.starts_with("risk.")
        || matches!(
            path,
            "require_sim_readonly" | "server_label" | "web.hide_real" | "web.real_only"
        )
}

fn apply_service_restart() {
    let st = std::process::Command::new("systemctl")
        .args(["restart", "xemcore"])
        .status();
    match st {
        Ok(s) if s.success() => println!("xemcore restarted; configuration applied."),
        _ => fatal("configuration written, but automatic restart failed; run: sudo systemctl restart xemcore"),
    }
}

fn finalize_config_change(
    paths: &xt::Paths,
    fl: &std::collections::HashMap<String, String>,
    restart_needed: bool,
) {
    if fl.contains_key("apply") {
        if restart_needed {
            apply_service_restart();
        } else {
            let _ = call(paths, "config.reload", None);
        }
    } else if restart_needed {
        println!("Restart required: sudo systemctl restart xemcore (or repeat with --apply)");
    } else {
        println!("Hot-reloadable setting; apply with: xemcore config reload (or repeat with --apply)");
    }
}

fn cmd_config_get(paths: &xt::Paths, pos: &[String], json_out: bool) {
    let v = match read_config_json_strict(&paths.config) {
        Ok(v) => v,
        Err(e) => fatal(e),
    };
    if pos.len() < 2 || pos[1].trim().is_empty() {
        let safe = app::redact_secrets(&v);
        println!(
            "{}",
            serde_json::to_string_pretty(&safe).unwrap_or_else(|_| "{}".into())
        );
        return;
    }
    let path = pos[1].trim();
    let Some(val) = json_get_path(&v, path) else {
        fatal(format!(
            "config key {:?} is not set in {}",
            path, paths.config
        ));
    };
    let last = path.rsplit('.').next().unwrap_or(path);
    let safe = if app::is_secret_config_key(last) {
        serde_json::Value::String("***".into())
    } else {
        app::redact_secrets(val)
    };
    if json_out {
        println!(
            "{}",
            serde_json::to_string_pretty(&safe).unwrap_or_else(|_| "null".into())
        );
        return;
    }
    match &safe {
        serde_json::Value::String(s) => println!("{}", s),
        serde_json::Value::Bool(b) => println!("{}", b),
        serde_json::Value::Number(n) => println!("{}", n),
        _ => println!(
            "{}",
            serde_json::to_string_pretty(&safe).unwrap_or_else(|_| "null".into())
        ),
    }
}

fn cmd_config_set(paths: &xt::Paths, pos: &[String], apply: bool) {
    let (path, raw_val) = if pos.len() >= 3 {
        (pos[1].trim().to_string(), pos[2..].join(" "))
    } else if pos.len() == 2 {
        match pos[1].split_once('=') {
            Some((p, v)) if !p.trim().is_empty() => (p.trim().to_string(), v.to_string()),
            _ => fatal("usage: xemcore config set <path> <value> [--apply]"),
        }
    } else {
        fatal("usage: xemcore config set <path> <value> [--apply]");
    };
    let schema = config_default_schema();
    let schema_val = match config_schema_at(&schema, &path) {
        Ok(v) => v,
        Err(e) => fatal(e),
    };
    let new_val = match parse_config_value(&path, schema_val, &raw_val) {
        Ok(v) => v,
        Err(e) => fatal(e),
    };
    let mut v = match read_config_json_strict(&paths.config) {
        Ok(v) => v,
        Err(e) => fatal(e),
    };
    let segs: Vec<&str> = path.split('.').collect();
    if let Err(e) = set_json_path(&mut v, &segs, new_val.clone()) {
        fatal(e);
    }
    if let Err(e) = validate_config_value(&v) {
        fatal(format!("config not written: {}", e));
    }
    if let Err(e) = write_config_json_preserve(&paths.config, &v) {
        fatal(format!(
            "could not write {}: {} (run with sudo if the file is not writable)",
            paths.config, e
        ));
    }
    println!(
        "set {} = {} in {}",
        path,
        config_value_display(&path, &new_val),
        paths.config
    );
    let mut fl = std::collections::HashMap::new();
    if apply {
        fl.insert("apply".to_string(), "true".to_string());
    }
    finalize_config_change(paths, &fl, !config_path_hot(&path));
}

fn cmd_config_mode(paths: &xt::Paths, pos: &[String], apply: bool) {
    let requested = match pos.get(1) {
        Some(s) => s.trim().to_ascii_lowercase(),
        None => fatal("usage: xemcore config mode simulated|real|all [--apply]"),
    };
    let (sim_only, real_only, label) = match requested.as_str() {
        "simulated" | "sim" => (true, false, "SIMULATED only"),
        "real" => (false, true, "REAL only"),
        "all" | "both" => (false, false, "all modes (DEMO, SIMULATED, REAL)"),
        _ => fatal("usage: xemcore config mode simulated|real|all [--apply]"),
    };
    let mut v = match read_config_json_strict(&paths.config) {
        Ok(v) => v,
        Err(e) => fatal(e),
    };
    let Some(obj) = v.as_object_mut() else {
        fatal("config root must be a JSON object");
    };
    obj.insert(
        "trading_simulated_only".to_string(),
        serde_json::json!(sim_only),
    );
    obj.insert(
        "trading_real_only".to_string(),
        serde_json::json!(real_only),
    );
    if let Err(e) = validate_config_value(&v) {
        fatal(format!("config not written: {}", e));
    }
    if let Err(e) = write_config_json_preserve(&paths.config, &v) {
        fatal(format!(
            "could not write {}: {} (run with sudo if the file is not writable)",
            paths.config, e
        ));
    }
    println!(
        "trading mode set to {} (trading_simulated_only={}, trading_real_only={}) in {}",
        label, sim_only, real_only, paths.config
    );
    let mut fl = std::collections::HashMap::new();
    if apply {
        fl.insert("apply".to_string(), "true".to_string());
    }
    finalize_config_change(paths, &fl, true);
}

fn cmd_config(paths: &xt::Paths, raw: &[String]) {
    let mut pos: Vec<String> = Vec::new();
    let mut apply = false;
    let mut json_out = false;
    for a in raw {
        match a.as_str() {
            "--apply" => apply = true,
            "--json" => json_out = true,
            _ if a.starts_with("--") => fatal(format!("unknown config option {:?}", a)),
            _ => pos.push(a.clone()),
        }
    }
    match first(&pos).as_str() {
        "show" => {
            let _ = call(paths, "config.show", None);
        }
        "reload" => {
            let _ = call(paths, "config.reload", None);
        }
        "get" => cmd_config_get(paths, &pos, json_out),
        "set" => cmd_config_set(paths, &pos, apply),
        "mode" => cmd_config_mode(paths, &pos, apply),
        _ => fatal("usage: xemcore config show|reload | get [path] | set <path> <value> [--apply] | mode simulated|real|all [--apply]"),
    }
}

fn confirm_destructive(what: &str, yes: bool) {
    if yes {
        return;
    }
    let is_tty = unsafe { libc::isatty(0) } == 1;
    if !is_tty {
        fatal(format!(
            "confirmation required: repeat with --yes to {}",
            what
        ));
    }
    let ans = prompt(&format!("{}? Type YES to confirm: ", what));
    if ans.trim().to_ascii_uppercase() != "YES" {
        fatal("cancelled");
    }
}

fn clear_history_call(paths: &xt::Paths) {
    let _ = call(
        paths,
        "history.clear",
        Some(serde_json::json!({"confirm": "CLEAR HISTORY"})),
    );
}

fn clear_backtests_call(paths: &xt::Paths) {
    let _ = call(
        paths,
        "backtest.clear",
        Some(serde_json::json!({"confirm": "CLEAR BACKTESTS"})),
    );
}

fn clear_history_cmd(paths: &xt::Paths, fl: &std::collections::HashMap<String, String>) {
    confirm_destructive(
        "Clear portfolio history (all trades and equity points)",
        fl.contains_key("yes"),
    );
    clear_history_call(paths);
}

fn clear_backtests_cmd(paths: &xt::Paths, fl: &std::collections::HashMap<String, String>) {
    confirm_destructive(
        "Clear ALL backtest jobs and results",
        fl.contains_key("yes"),
    );
    clear_backtests_call(paths);
}

fn cmd_clear(
    paths: &xt::Paths,
    pos: &[String],
    fl: &std::collections::HashMap<String, String>,
) {
    let yes = fl.contains_key("yes");
    let mut target = first(pos).to_ascii_lowercase();
    if target.is_empty() || target == "menu" {
        let is_tty = unsafe { libc::isatty(0) } == 1;
        if !is_tty {
            fatal("usage: xemcore clear [history|backtests|all] [--yes]");
        }
        println!("What do you want to clear?");
        println!("  1) Portfolio history (trades + equity)");
        println!("  2) Backtests (jobs, trades, curves)");
        println!("  3) Both history and backtests");
        println!("  0) Cancel");
        let pick = prompt("Select [0-3]: ");
        target = match pick.trim() {
            "1" => "history".into(),
            "2" => "backtests".into(),
            "3" => "all".into(),
            "0" | "" => return,
            _ => fatal("invalid selection"),
        };
    }
    match target.as_str() {
        "history" => clear_history_cmd(paths, fl),
        "backtests" | "backtest" => clear_backtests_cmd(paths, fl),
        "all" => {
            confirm_destructive(
                "Clear ALL portfolio history AND ALL backtest jobs/results",
                yes,
            );
            // Clear backtests first so an active backtest aborts before history is touched.
            clear_backtests_call(paths);
            clear_history_call(paths);
        }
        _ => fatal("usage: xemcore clear [history|backtests|all] [--yes]"),
    }
}

fn cmd_web_config(
    paths: &xt::Paths,
    pos: &[String],
    fl: &std::collections::HashMap<String, String>,
) {
    match first(pos).as_str() {
        "setlogin" => {
            need(pos, 2, "web setlogin <username>");
            let user = pos[1].trim().to_string();
            if user.is_empty() {
                fatal("username must not be empty");
            }
            let pw = hidden("Dashboard password (min 8 chars, hidden): ");
            let pw2 = hidden("Repeat password: ");
            if pw != pw2 {
                fatal("passwords do not match");
            }
            if pw.len() < 8 {
                fatal("password too short (min 8 chars)");
            }
            use sha2::{Digest, Sha256};
            let mut h = Sha256::new();
            h.update(pw.as_bytes());
            let hash = hex::encode(h.finalize());
            match update_web_login(&paths.config, Some((&user, &hash)), None) {
                Ok(()) => println!(
                    "dashboard login enabled for {:?} in {}",
                    user, paths.config
                ),
                Err(e) => fatal(e),
            }
            finalize_config_change(paths, fl, true);
        }
        "passwd" | "password" | "setpassword" => {
            let v = read_config_json(&paths.config);
            let user = v
                .get("web")
                .and_then(|w| w.get("username"))
                .and_then(|u| u.as_str())
                .unwrap_or("")
                .trim()
                .to_string();
            if user.is_empty() {
                fatal("dashboard login is not enabled; use: xemcore web setlogin <username>");
            }
            let pw = hidden("New dashboard password (min 8 chars, hidden): ");
            let pw2 = hidden("Repeat new password: ");
            if pw != pw2 {
                fatal("passwords do not match");
            }
            if pw.len() < 8 {
                fatal("password too short (min 8 chars)");
            }
            use sha2::{Digest, Sha256};
            let mut h = Sha256::new();
            h.update(pw.as_bytes());
            let hash = hex::encode(h.finalize());
            match update_web_login(&paths.config, Some((&user, &hash)), None) {
                Ok(()) => println!(
                    "dashboard password for {:?} updated in {}",
                    user, paths.config
                ),
                Err(e) => fatal(e),
            }
            finalize_config_change(paths, fl, true);
        }
        "clearlogin" => {
            match update_web_login(&paths.config, Some(("", "")), None) {
                Ok(()) => println!("dashboard login disabled in {}", paths.config),
                Err(e) => fatal(e),
            }
            finalize_config_change(paths, fl, true);
        }
        "secret" => {
            match update_web_login(&paths.config, None, Some("")) {
                Ok(()) => println!("session secret regenerated in {}", paths.config),
                Err(e) => fatal(e),
            }
            finalize_config_change(paths, fl, true);
        }
        _ => fatal("usage: xemcore web setlogin <username> [--apply] | web passwd [--apply] | web clearlogin [--apply] | web secret [--apply]"),
    }
}

/// Updates only the login-related fields of config.json, preserving everything else verbatim.
fn update_web_login(
    path: &str,
    creds: Option<(&str, &str)>,
    reset_secret: Option<&str>,
) -> Result<(), String> {
    let mut v: serde_json::Value = match std::fs::read_to_string(path) {
        Ok(b) => serde_json::from_str(&b).map_err(|e| format!("{}: {}", path, e))?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => serde_json::json!({}),
        Err(e) => return Err(e.to_string()),
    };
    if !v.is_object() {
        v = serde_json::json!({});
    }
    let obj = v.as_object_mut().unwrap();
    let web = obj
        .entry("web".to_string())
        .or_insert_with(|| serde_json::json!({}));
    if !web.is_object() {
        *web = serde_json::json!({});
    }
    let w = web.as_object_mut().unwrap();
    if let Some((user, hash)) = creds {
        w.insert("username".into(), serde_json::json!(user));
        w.insert(
            "password".into(),
            if hash.is_empty() {
                serde_json::json!("")
            } else {
                serde_json::json!(format!("sha256:{}", hash))
            },
        );
    }
    if let Some(sec) = reset_secret {
        if sec.is_empty() {
            w.remove("session_secret");
        } else {
            w.insert("session_secret".into(), serde_json::json!(sec));
        }
    }
    let body = serde_json::to_vec_pretty(&v).map_err(|e| e.to_string())?;
    if let Some(dir) = std::path::Path::new(path).parent() {
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    }
    let tmp = format!("{}.tmp-{}", path, std::process::id());
    // Preserve the existing config's mode/owner. `sudo xemcore web setlogin` runs as root while
    // the daemon usually runs as a service user: replacing a 0644 root:root config with a 0600
    // root:root file would make the daemon fail on restart with "config invalid: Permission denied".
    let existing = std::fs::metadata(path).ok();
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mode = existing
            .as_ref()
            .map(|m| {
                use std::os::unix::fs::PermissionsExt;
                m.permissions().mode() & 0o777
            })
            .unwrap_or(0o600);
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(mode)
            .open(&tmp)
            .map_err(|e| e.to_string())?;
        f.write_all(&body).map_err(|e| e.to_string())?;
        f.sync_all().map_err(|e| e.to_string())?;
    }
    if let Some(m) = &existing {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        // chmod explicitly (creation mode is masked by umask); best-effort owner preservation.
        let _ = std::fs::set_permissions(
            &tmp,
            std::fs::Permissions::from_mode(m.permissions().mode() & 0o777),
        );
        let _ = std::os::unix::fs::chown(&tmp, Some(m.uid()), Some(m.gid()));
    }
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())?;
    Ok(())
}

#[cfg(test)]
mod web_login_tests {
    use super::*;

    #[test]
    fn update_web_login_preserves_existing_config_mode() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("xemcore-weblogin-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("config.json");
        std::fs::write(
            &p,
            br#"{"web":{"username":"old","password":"old"},"keep":1}"#,
        )
        .unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o644)).unwrap();
        update_web_login(
            &p.to_string_lossy(),
            Some(("admin", &"ab".repeat(32))),
            None,
        )
        .unwrap();
        let mode = std::fs::metadata(&p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o644);
        let v: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap();
        assert_eq!(v["web"]["username"], "admin");
        assert_eq!(v["web"]["password"], format!("sha256:{}", "ab".repeat(32)));
        assert_eq!(v["keep"], 1);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

fn tg_mask(token: &str) -> String {
    let t = token.trim();
    if t.is_empty() {
        return "(not set)".into();
    }
    let keep = t.len().min(4);
    format!("***{}", &t[t.len() - keep..])
}

fn read_config_json(path: &str) -> serde_json::Value {
    match std::fs::read_to_string(path) {
        Ok(b) => serde_json::from_str(&b).unwrap_or_else(|_| serde_json::json!({})),
        Err(_) => serde_json::json!({}),
    }
}

fn write_config_json_preserve(path: &str, v: &serde_json::Value) -> Result<(), String> {
    let body = serde_json::to_vec_pretty(v).map_err(|e| e.to_string())?;
    if let Some(dir) = std::path::Path::new(path).parent() {
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    }
    let tmp = format!("{}.tmp-{}", path, std::process::id());
    let existing = std::fs::metadata(path).ok();
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mode = existing
            .as_ref()
            .map(|m| {
                use std::os::unix::fs::PermissionsExt;
                m.permissions().mode() & 0o777
            })
            .unwrap_or(0o600);
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(mode)
            .open(&tmp)
            .map_err(|e| e.to_string())?;
        f.write_all(&body).map_err(|e| e.to_string())?;
        f.sync_all().map_err(|e| e.to_string())?;
    }
    if let Some(m) = &existing {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let _ = std::fs::set_permissions(
            &tmp,
            std::fs::Permissions::from_mode(m.permissions().mode() & 0o777),
        );
        let _ = std::os::unix::fs::chown(&tmp, Some(m.uid()), Some(m.gid()));
    }
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())?;
    Ok(())
}

fn tg_config_summary(v: &serde_json::Value) -> String {
    let t = v.get("telegram").cloned().unwrap_or_else(|| serde_json::json!({}));
    let g = |k: &str, d: &str| t.get(k).and_then(|x| x.as_str()).unwrap_or(d).to_string();
    let b = |k: &str, d: bool| t.get(k).and_then(|x| x.as_bool()).unwrap_or(d);
    let chats: Vec<String> = t
        .get("allow_chat_ids")
        .and_then(|x| x.as_array())
        .map(|a| a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect())
        .unwrap_or_default();
    let poll = t.get("poll_sec").and_then(|x| x.as_i64()).unwrap_or(5);
    format!(
        "enabled: {}\ntoken: {}\nchat_ids: {}\npoll_sec: {}\npoll_commands: {}\nalerts: {} (signals={} tpsl={} market={} system={} errors={})",
        b("enabled", false),
        tg_mask(&g("token", "")),
        if chats.is_empty() { "(none)".into() } else { chats.join(", ") },
        poll,
        b("poll_commands", true),
        b("alerts", true),
        b("alerts_signals", true),
        b("alerts_tpsl", true),
        b("alerts_market", true),
        b("alerts_system", true),
        b("alerts_errors", true),
    )
}

fn cmd_telegram(paths: &xt::Paths, pos: &[String], fl: &std::collections::HashMap<String, String>) {
    let sub = first(pos);
    match sub.as_str() {
        "setup" | "set" => {
            let mut token = fl.get("token").cloned().or_else(|| fl.get("bot-token").cloned()).unwrap_or_default();
            if token.trim().is_empty() {
                token = hidden("Telegram bot token from @BotFather (hidden): ");
            }
            let token = token.trim().to_string();
            if token.is_empty() {
                fatal("token is empty; use --token <TOKEN>");
            }
            let mut chats_raw = fl
                .get("chat")
                .cloned()
                .or_else(|| fl.get("chat-id").cloned())
                .or_else(|| fl.get("chat_id").cloned())
                .unwrap_or_default();
            if chats_raw.trim().is_empty() {
                print!("Telegram chat ID (multiple allowed, comma-separated): ");
                use std::io::Write;
                let _ = std::io::stdout().flush();
                let mut line = String::new();
                let _ = std::io::stdin().read_line(&mut line);
                chats_raw = line.trim().to_string();
            }
            let mut chats: Vec<String> = Vec::new();
            for c in chats_raw.split(|ch: char| ch == ',' || ch == ' ' || ch == ';') {
                let c = c.trim();
                if c.is_empty() {
                    continue;
                }
                if !c.trim_start_matches('-').chars().all(|x| x.is_ascii_digit()) {
                    fatal(format!("invalid chat ID: {:?} (must be digits, e.g. 123456789 or -100123456789)", c));
                }
                if !chats.iter().any(|x| x == c) {
                    chats.push(c.to_string());
                }
            }
            if chats.is_empty() {
                fatal("chat ID is empty; use --chat <ID[,ID...]>");
            }
            let poll_sec = fl
                .get("poll-sec")
                .and_then(|x| x.parse::<i64>().ok())
                .unwrap_or(5)
                .max(1);
            let no_cmds = fl.contains_key("no-commands") || fl.contains_key("no-poll-commands");
            let disabled: Vec<String> = fl
                .get("disable")
                .map(|x| x.split(',').map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty()).collect())
                .unwrap_or_default();
            let mut v = read_config_json(&paths.config);
            if !v.is_object() {
                v = serde_json::json!({});
            }
            let obj = v.as_object_mut().unwrap();
            let tg = obj
                .entry("telegram".to_string())
                .or_insert_with(|| serde_json::json!({}));
            if !tg.is_object() {
                *tg = serde_json::json!({});
            }
            let t = tg.as_object_mut().unwrap();
            t.insert("enabled".into(), serde_json::json!(true));
            t.insert("token".into(), serde_json::json!(token));
            t.insert("allow_chat_ids".into(), serde_json::json!(chats));
            t.insert("poll_sec".into(), serde_json::json!(poll_sec));
            t.insert("poll_commands".into(), serde_json::json!(!no_cmds));
            t.insert("alerts".into(), serde_json::json!(!disabled.iter().any(|x| x == "all")));
            for (cat, key) in [
                ("signals", "alerts_signals"),
                ("tpsl", "alerts_tpsl"),
                ("market", "alerts_market"),
                ("system", "alerts_system"),
                ("errors", "alerts_errors"),
            ] {
                t.insert(key.into(), serde_json::json!(!disabled.iter().any(|x| x == cat || x == "all")));
            }
            if let Err(e) = write_config_json_preserve(&paths.config, &v) {
                fatal(format!("could not save config {}: {}", paths.config, e));
            }
            println!("Telegram bot configured in {}", paths.config);
            println!("{}", tg_config_summary(&v));
            finalize_config_change(paths, fl, true);
        }
        "status" | "show" => {
            let v = read_config_json(&paths.config);
            println!("config: {}", paths.config);
            println!("{}", tg_config_summary(&v));
        }
        "enable" | "disable" => {
            let mut v = read_config_json(&paths.config);
            if !v.is_object() {
                v = serde_json::json!({});
            }
            let tg = v
                .as_object_mut()
                .unwrap()
                .entry("telegram".to_string())
                .or_insert_with(|| serde_json::json!({}));
            if !tg.is_object() {
                *tg = serde_json::json!({});
            }
            let en = sub == "enable";
            let has_token = tg.get("token").and_then(|x| x.as_str()).map(|s| !s.is_empty()).unwrap_or(false);
            let has_chat = tg.get("allow_chat_ids").and_then(|x| x.as_array()).map(|a| !a.is_empty()).unwrap_or(false);
            if en && (!has_token || !has_chat) {
                fatal("not configured yet; run first: xemcore telegram setup --token ... --chat ...");
            }
            tg.as_object_mut().unwrap().insert("enabled".into(), serde_json::json!(en));
            if let Err(e) = write_config_json_preserve(&paths.config, &v) {
                fatal(format!("could not save config: {}", e));
            }
            println!("telegram.enabled = {}", en);
            println!("{}", tg_config_summary(&v));
            finalize_config_change(paths, fl, true);
        }
        "test" => {
            let v = read_config_json(&paths.config);
            let t = v.get("telegram").cloned().unwrap_or_else(|| serde_json::json!({}));
            let token = fl
                .get("token")
                .cloned()
                .or_else(|| t.get("token").and_then(|x| x.as_str()).map(|s| s.to_string()))
                .unwrap_or_default();
            if token.trim().is_empty() {
                fatal("token is not set; run xemcore telegram setup ...");
            }
            let chat = fl
                .get("chat")
                .cloned()
                .or_else(|| {
                    t.get("allow_chat_ids")
                        .and_then(|x| x.as_array())
                        .and_then(|a| a.first())
                        .and_then(|x| x.as_str())
                        .map(|s| s.to_string())
                })
                .unwrap_or_default();
            if chat.trim().is_empty() {
                fatal("chat ID is not set; run xemcore telegram setup ...");
            }
            let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(r) => r,
                Err(e) => fatal(format!("runtime error: {}", e)),
            };
            let url = format!("https://api.telegram.org/bot{}/sendMessage", token.trim());
            let body = serde_json::json!({"chat_id": chat.trim(), "text": "xemcore test message: Telegram bot connected successfully."});
            let res: Result<(u16, serde_json::Value), String> = rt.block_on(async move {
                let cl = reqwest::Client::builder()
                    .timeout(std::time::Duration::from_secs(15))
                    .build()
                    .map_err(|e| e.to_string())?;
                let resp = cl.post(&url).json(&body).send().await.map_err(|e| e.to_string())?;
                let status = resp.status().as_u16();
                let v = resp.json::<serde_json::Value>().await.unwrap_or_else(|_| serde_json::json!({}));
                Ok((status, v))
            });
            match res {
                Ok((code, body)) if code == 200 && body.get("ok").and_then(|x| x.as_bool()) == Some(true) => {
                    println!("Telegram test message sent successfully to chat {}.", chat.trim());
                }
                Ok((code, body)) => {
                    let msg = body
                        .get("description")
                        .and_then(|x| x.as_str())
                        .unwrap_or("unknown error")
                        .replace(token.trim(), "***");
                    fatal(format!("Telegram rejected the test (HTTP {}): {}", code, msg));
                }
                Err(e) => {
                    let msg = e.replace(token.trim(), "***");
                    fatal(format!("failed to send Telegram test: {}", msg));
                }
            }
        }
        _ => fatal("usage: xemcore telegram setup --token TOKEN --chat ID[,ID...] [--poll-sec N] [--no-commands] [--disable signals,tpsl,market,system,errors] [--apply]\n       xemcore telegram status | enable | disable | test [--chat ID]"),
    }
}

fn tail_log(paths: &xt::Paths, fl: &std::collections::HashMap<String, String>) {
    let p = format!("{}/xemcore.log", paths.log);
    let n = fl.get("n").map(|s| num(Some(s)) as usize).unwrap_or(100);
    let b = match std::fs::read_to_string(&p) {
        Ok(b) => b,
        Err(e) => fatal(format!("cannot open {}: {}", p, e)),
    };
    let lines: Vec<&str> = b.lines().collect();
    let start = lines.len().saturating_sub(n);
    for l in &lines[start..] {
        println!("{}", l);
    }
    if !fl.contains_key("follow") && !fl.contains_key("f") {
        return;
    }
    loop {
        if let Ok(b) = std::fs::read_to_string(&p) {
            let lines: Vec<&str> = b.lines().collect();
            let start = lines.len().saturating_sub(n);
            for l in &lines[start..] {
                println!("{}", l);
            }
        }
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
}

fn prompt(label: &str) -> String {
    use std::io::Write;
    print!("{}", label);
    let _ = std::io::stdout().flush();
    let mut line = String::new();
    let _ = std::io::stdin().read_line(&mut line);
    line.trim().to_string()
}

fn hidden(label: &str) -> String {
    // read without echo using termios when stdin is a tty
    use std::io::Write;
    print!("{}", label);
    let _ = std::io::stdout().flush();
    let stdin_fd = 0;
    let is_tty = unsafe { libc::isatty(stdin_fd) } == 1;
    if is_tty {
        let mut term: libc::termios = unsafe { std::mem::zeroed() };
        if unsafe { libc::tcgetattr(stdin_fd, &mut term) } == 0 {
            let orig = term;
            term.c_lflag &= !libc::ECHO;
            unsafe {
                libc::tcsetattr(stdin_fd, libc::TCSANOW, &term);
            }
            let mut line = String::new();
            let _ = std::io::stdin().read_line(&mut line);
            unsafe {
                libc::tcsetattr(stdin_fd, libc::TCSANOW, &orig);
            }
            println!();
            return line.trim().to_string();
        }
    }
    let mut line = String::new();
    let _ = std::io::stdin().read_line(&mut line);
    line.trim().to_string()
}

fn run_daemon(paths: &xt::Paths) {
    let app = match app::App::new(paths.clone()) {
        Ok(a) => a,
        Err((e, code)) => {
            eprintln!("xemcore: {}", e);
            std::process::exit(code);
        }
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    rt.block_on(async move {
        let app2 = app.clone();
        let ctrl_tx = tx.clone();
        tokio::spawn(async move {
            let mut sigint =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).unwrap();
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
            tokio::select! {
                _ = sigint.recv() => {}
                _ = sigterm.recv() => {}
            }
            let _ = ctrl_tx.send(true);
        });
        if let Err(e) = app2.run(rx).await {
            eprintln!("xemcore: {}", e);
            std::process::exit(1);
        }
    });
}

fn cmd_real(paths: &xt::Paths, pos: &[String], fl: &std::collections::HashMap<String, String>) {
    match first(pos).as_str() {
        "arm" => {
            println!(
                "WARNING: arming REAL allows strategies to place REAL orders with REAL funds."
            );
            if prompt("Type ARM REAL to continue: ") != "ARM REAL" {
                fatal("not armed");
            }
            let _ = call(
                paths,
                "real.arm",
                Some(serde_json::json!({"confirm": "ARM REAL"})),
            );
        }
        "disarm" => {
            let _ = call(paths, "real.disarm", None);
        }
        "start" => {
            need(pos, 2, "real start <strategy>");
            println!("WARNING: {} will trade with REAL funds.", pos[1]);
            if prompt("Type START REAL to continue: ") != "START REAL" {
                fatal("not started");
            }
            let _ = call(
                paths,
                "strategy.start",
                Some(
                    serde_json::json!({"name": pos[1], "mode": "real", "capital": num(fl.get("capital")), "confirm": "START REAL"}),
                ),
            );
        }
        _ => fatal("usage: real arm|disarm|start <strategy>"),
    }
}

fn cmd_api(paths: &xt::Paths, pos: &[String], fl: &std::collections::HashMap<String, String>) {
    match first(pos).as_str() {
        "setup" => {
            let cfg = match app::load_config(&paths.config) {
                Ok(c) => c,
                Err(e) => fatal(e),
            };
            for p in creds::PROFILES {
                if cfg.mode_enabled(p) {
                    configure(
                        paths,
                        p,
                        fl.contains_key("install"),
                        fl.contains_key("force"),
                    );
                }
            }
            println!("\nEnabled credential profiles are configured and validated.");
        }
        "configure" => {
            need(pos, 2, "api configure demo|simulated|real");
            configure(
                paths,
                &pos[1].to_uppercase(),
                false,
                fl.contains_key("force"),
            );
        }
        "remove" | "delete" | "clear" => {
            need(pos, 2, "api remove demo|simulated|real [--yes]");
            let p = pos[1].to_uppercase();
            if !creds::valid_profile(&p) {
                fatal("profile must be demo, simulated or real");
            }
            confirm_destructive(
                &format!("Remove {} API credentials from xemcore", p),
                fl.contains_key("yes"),
            );
            let _ = call(
                paths,
                "api.remove",
                Some(serde_json::json!({
                    "profile": p,
                    "confirm": format!("REMOVE {} API", p),
                })),
            );
        }
        "status" => {
            let _ = call(paths, "api.status", None);
        }
        "test" => {
            let prof = pos.get(1).cloned().unwrap_or_default();
            let _ = call(
                paths,
                "api.test",
                Some(serde_json::json!({"profile": prof})),
            );
        }
        _ => fatal("usage: api setup | configure <profile> | remove <profile> [--yes] | status | test"),
    }
}

fn configure(paths: &xt::Paths, p: &str, _install: bool, force: bool) {
    if !creds::valid_profile(p) {
        fatal("profile must be demo, simulated or real");
    }
    let cfg = match app::load_config(&paths.config) {
        Ok(c) => c,
        Err(e) => fatal(e),
    };
    if !cfg.mode_enabled(p) {
        fatal(format!(
            "{} mode is disabled by the trading configuration",
            p
        ));
    }
    let help = match p {
        "DEMO" => "DEMO (Binance Futures demo trading, virtual funds): create keys at demo trading; needs Futures trading permission.",
        "SIMULATED" => "SIMULATED_READONLY (mainnet): create a key with ONLY 'Enable Reading'. No trading, no withdrawals.",
        _ => "REAL (mainnet): key with 'Enable Futures' only. NEVER enable withdrawals (xemcore rejects such keys). Restrict by IP if possible.",
    };
    println!("\n== {} ==\n{}", p, help);
    let env_name = if p == "SIMULATED" {
        "SIMULATED_READONLY"
    } else {
        p
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for attempt in 1..=3 {
        let mut key = std::env::var(format!("{}_API_KEY", env_name)).unwrap_or_default();
        let mut secret = std::env::var(format!("{}_API_SECRET", env_name)).unwrap_or_default();
        let is_tty = unsafe { libc::isatty(0) } == 1;
        if key.is_empty() || secret.is_empty() || is_tty {
            key = prompt(&format!("{}_API_KEY: ", env_name));
            secret = hidden(&format!("{}_API_SECRET (hidden): ", env_name));
        }
        println!("validating with Binance ...");
        let info = match rt.block_on(creds::validate(p, &key, &secret)) {
            Ok(i) => i,
            Err(e) => {
                eprintln!("FAILED: {}", e);
                if attempt == 3 {
                    fatal(format!(
                        "giving up on {} after 3 attempts; nothing was changed",
                        p
                    ));
                }
                continue;
            }
        };
        println!("OK: {} ({})", info.detail, info.identity);
        if let Ok(r) = ctl::call(
            &paths.sock,
            "api.set",
            Some(serde_json::json!({"profile": p, "key": key, "secret": secret, "force": force})),
            std::time::Duration::from_secs(60),
        ) {
            print_resp(&r);
            if !r.ok {
                fatal("daemon rejected the credentials");
            }
            return;
        }
        let st = match creds::Store::load(&paths.creds) {
            Ok(s) => s,
            Err(e) => fatal(e),
        };
        let old = st.identity(p);
        if !old.is_empty() && old != info.identity && !force {
            fatal("account identity changed and the daemon is not running, so open positions cannot be checked. Start the daemon and rotate through it, or repeat with --force");
        }
        for w in &info.warnings {
            println!("WARN {}", w);
        }
        if let Err(e) = st.set(p, &key, &secret, &info.identity) {
            fatal(format!(
                "cannot write {}: {} (run as root/xemcore user)",
                paths.creds, e
            ));
        }
        println!("stored in {} (0600)", paths.creds);
        return;
    }
}

fn cmd_market(paths: &xt::Paths, pos: &[String], _fl: &std::collections::HashMap<String, String>) {
    match first(pos).as_str() {
        "status" | "latency" | "events" => {
            let _ = call(paths, &format!("market.{}", pos[0]), None);
        }
        "symbols" => {
            let sym = pos.get(1).cloned().unwrap_or_default();
            let _ = call(
                paths,
                "market.symbols",
                Some(serde_json::json!({"symbol": sym})),
            );
        }
        "price" | "mark" => {
            need(pos, 2, "market price|mark SYMBOL");
            let _ = call(
                paths,
                &format!("market.{}", pos[0]),
                Some(serde_json::json!({"symbol": pos[1]})),
            );
        }
        "watch" => {
            let syms: Vec<String> = pos.iter().skip(1).cloned().collect();
            loop {
                print!("\x1b[H\x1b[2J");
                match ctl::call(
                    &paths.sock,
                    "market.watch",
                    Some(serde_json::json!({"symbols": syms})),
                    std::time::Duration::from_secs(10),
                ) {
                    Ok(r) => println!("{}{}", r.text, r.err),
                    Err(e) => println!("DISCONNECTED from xemcore: {}", e),
                }
                println!(
                    "\n(Ctrl-C to quit) {}",
                    chrono::Utc::now().format("%H:%M:%S")
                );
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        }
        _ => fatal("usage: market status|symbols|price SYM|mark SYM|watch [SYM...]|latency|events"),
    }
}

fn cmd_strategy(paths: &xt::Paths, pos: &[String], fl: &std::collections::HashMap<String, String>) {
    let sub = first(pos);
    match sub.as_str() {
        "list" => {
            let _ = call(paths, "strategy.list", None);
        }
        "install" => {
            need(pos, 2, "strategy install <dir>");
            let abs = match std::fs::canonicalize(&pos[1]) {
                Ok(a) => a.to_string_lossy().to_string(),
                Err(e) => fatal(e.to_string()),
            };
            let _ = call(
                paths,
                "strategy.install",
                Some(serde_json::json!({"path": abs, "force": fl.contains_key("force")})),
            );
        }
        "validate" | "stop" | "reload" | "status" | "logs" | "remove" | "resume" => {
            need(pos, 2, &format!("strategy {} <name>", sub));
            let _ = call(
                paths,
                &format!("strategy.{}", sub),
                Some(serde_json::json!({
                    "name": pos[1],
                    "mode": fl.get("mode").cloned().unwrap_or_default(),
                    "force": fl.contains_key("force"),
                    "limit": num(fl.get("n")) as i64,
                })),
            );
        }
        "start" => {
            need(pos, 2, "strategy start <name> --mode simulated|demo|real");
            let mode = fl.get("mode").cloned().unwrap_or_default();
            if mode.is_empty() {
                fatal("--mode simulated|demo|real is required");
            }
            if mode.eq_ignore_ascii_case("real") {
                fatal(format!("use: xemcore real start {}", pos[1]));
            }
            let _ = call(
                paths,
                "strategy.start",
                Some(
                    serde_json::json!({"name": pos[1], "mode": mode, "capital": num(fl.get("capital"))}),
                ),
            );
        }
        _ => fatal(
            "usage: strategy install|list|validate|start|stop|reload|status|logs|remove|resume",
        ),
    }
}

fn cmd_backtest(paths: &xt::Paths, pos: &[String], fl: &std::collections::HashMap<String, String>) {
    match first(pos).as_str() {
        "list" => {
            let _ = call(paths, "backtest.list", None);
            return;
        }
        "clear" => {
            clear_backtests_cmd(paths, fl);
            return;
        }
        "delete" => {
            need(pos, 2, "backtest delete <id> [--yes]");
            confirm_destructive(
                &format!("Delete backtest {}", pos[1]),
                fl.contains_key("yes"),
            );
            let _ = call(
                paths,
                "backtest.delete",
                Some(serde_json::json!({
                    "id": pos[1],
                    "confirm": "DELETE BACKTEST",
                })),
            );
            return;
        }
        "status" | "pause" | "resume" | "cancel" | "report" => {
            need(pos, 2, &format!("backtest {} <id>", pos[0]));
            let _ = call(paths, &format!("backtest.{}", pos[0]), Some(serde_json::json!({"id": pos[1], "format": fmt_flag(fl)})));
            return;
        }
        "" => fatal("usage: backtest <strategy> --from D --to D ... | backtest list | backtest status|pause|resume|cancel|report <id> | backtest delete <id> | backtest clear"),
        _ => {}
    }
    let mut syms: Vec<String> = Vec::new();
    if let Some(s) = fl.get("symbols") {
        for x in s.split(',') {
            let x = x.trim();
            if !x.is_empty() {
                syms.push(x.to_string());
            }
        }
    }
    let args = serde_json::json!({
        "name": pos[0],
        "from": parse_time(fl.get("from")),
        "to": parse_time(fl.get("to")),
        "symbols": syms,
        "timeframe": fl.get("timeframe").cloned().unwrap_or_default(),
        "capital": num(fl.get("capital")),
        "leverage": num(fl.get("leverage")) as i64,
        "taker_fee": num(fl.get("fee-taker")),
        "maker_fee": num(fl.get("fee-maker")),
        "slippage_bps": num(fl.get("slippage")),
        "allow_gaps": fl.contains_key("allow-gaps"),
    });
    let _ = call(paths, "backtest.start", Some(args));
}

// ---------------- strategy shim (seccomp net filter, Linux x86_64) ----------------

const PR_SET_NO_NEW_PRIVS: i32 = 38;
const PR_SET_SECCOMP: i32 = 22;
const SECCOMP_MODE_FILTER: u64 = 2;

#[repr(C)]
struct SockFilter {
    code: u16,
    jt: u8,
    jf: u8,
    k: u32,
}
#[repr(C)]
struct SockFprog {
    len: u16,
    filter: *const SockFilter,
}

fn install_net_filter() -> Result<(), String> {
    let bpf_ld_abs_w: u16 = 0x20;
    let bpf_jeq_k: u16 = 0x15;
    let bpf_ret_k: u16 = 0x06;
    let ret_allow: u32 = 0x7fff0000;
    let ret_kill: u32 = 0x80000000;
    let ret_eacces: u32 = 0x00050000 | 13;
    let arch: u32 = if cfg!(target_arch = "aarch64") {
        0xC00000B7
    } else {
        0xC000003E
    };
    let sys_socket: u32 = if cfg!(target_arch = "aarch64") {
        198
    } else {
        41
    };
    let sys_socketpair: u32 = if cfg!(target_arch = "aarch64") {
        199
    } else {
        53
    };
    let sys_io_uring_setup: u32 = 425;
    let af_unix: u32 = 1;
    let f = vec![
        SockFilter {
            code: bpf_ld_abs_w,
            jt: 0,
            jf: 0,
            k: 4,
        },
        SockFilter {
            code: bpf_jeq_k,
            jt: 1,
            jf: 0,
            k: arch,
        },
        SockFilter {
            code: bpf_ret_k,
            jt: 0,
            jf: 0,
            k: ret_kill,
        },
        SockFilter {
            code: bpf_ld_abs_w,
            jt: 0,
            jf: 0,
            k: 0,
        },
        SockFilter {
            code: bpf_jeq_k,
            jt: 3,
            jf: 0,
            k: sys_socket,
        },
        SockFilter {
            code: bpf_jeq_k,
            jt: 2,
            jf: 0,
            k: sys_socketpair,
        },
        SockFilter {
            code: bpf_jeq_k,
            jt: 4,
            jf: 0,
            k: sys_io_uring_setup,
        },
        SockFilter {
            code: bpf_ret_k,
            jt: 0,
            jf: 0,
            k: ret_allow,
        },
        SockFilter {
            code: bpf_ld_abs_w,
            jt: 0,
            jf: 0,
            k: 16,
        },
        SockFilter {
            code: bpf_jeq_k,
            jt: 0,
            jf: 1,
            k: af_unix,
        },
        SockFilter {
            code: bpf_ret_k,
            jt: 0,
            jf: 0,
            k: ret_allow,
        },
        SockFilter {
            code: bpf_ret_k,
            jt: 0,
            jf: 0,
            k: ret_eacces,
        },
    ];
    let prog = SockFprog {
        len: f.len() as u16,
        filter: f.as_ptr(),
    };
    unsafe {
        if libc::prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
            return Err(format!(
                "PR_SET_NO_NEW_PRIVS: {}",
                std::io::Error::last_os_error()
            ));
        }
        if libc::prctl(
            PR_SET_SECCOMP,
            SECCOMP_MODE_FILTER,
            &prog as *const SockFprog,
            0,
            0,
        ) != 0
        {
            return Err(format!(
                "seccomp filter: {}",
                std::io::Error::last_os_error()
            ));
        }
    }
    Ok(())
}

/// xemcore __strategy-shim <net:deny|allow> -- <program> [args...]
pub fn shim_main(args: &[String]) {
    if args.len() < 3 || args[1] != "--" {
        eprintln!("strategy shim: bad arguments");
        std::process::exit(126);
    }
    let net_mode = &args[0];
    let prog = &args[2];
    let argv: Vec<String> = args[2..].to_vec();
    unsafe {
        let lim = |res: u32, v: u64| -> Result<(), String> {
            let rl = libc::rlimit {
                rlim_cur: v,
                rlim_max: v,
            };
            if libc::setrlimit(res, &rl) != 0 {
                return Err(format!(
                    "setrlimit({}) failed: {}",
                    res,
                    std::io::Error::last_os_error()
                ));
            }
            Ok(())
        };
        // FAIL CLOSED: a strategy is never exec'd if its resource limits cannot be applied.
        if let Err(e) = lim(libc::RLIMIT_CORE, 0) {
            eprintln!("strategy shim: {}", e);
            std::process::exit(126);
        }
        // Confinement: never run the interpreter unsandboxed; apply memory rlimit (RLIMIT_AS) when set.
        let mem_mb: i64 = std::env::var("XEMCORE_STRATEGY_MEM_MB")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        if let Err(e) = lim(libc::RLIMIT_NOFILE, 512) {
            eprintln!("strategy shim: {}", e);
            std::process::exit(126);
        }
        if mem_mb > 0 {
            let bytes = (mem_mb as u64) * 1024 * 1024;
            if let Err(e) = lim(libc::RLIMIT_AS, bytes) {
                eprintln!("strategy shim: {}", e);
                std::process::exit(126);
            }
        }
        if let Err(e) = lim(libc::RLIMIT_FSIZE, 256 << 20) {
            eprintln!("strategy shim: {}", e);
            std::process::exit(126);
        }
        libc::umask(0o077);
    }
    if net_mode != "allow" {
        if let Err(e) = install_net_filter() {
            eprintln!(
                "strategy shim: cannot confine strategy ({}); refusing to start it unconfined",
                e
            );
            std::process::exit(126);
        }
    }
    use std::os::unix::process::CommandExt;
    let mut c = std::process::Command::new(prog);
    c.args(&argv[1..]);
    let err = c.exec();
    eprintln!("strategy shim: exec {}: {}", prog, err);
    std::process::exit(127);
}

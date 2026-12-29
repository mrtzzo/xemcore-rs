//! Strategy supervision: spec, child process JSONL IPC, manager (Go: internal/sup).
use crate::eng::{self, Engine};
use crate::logx;
use crate::mkt;
use crate::store::Store;
use crate::xt;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child as PChild, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Limits {
    pub cpu_percent: f64,
    pub memory_mb: i64,
    pub exec_timeout_ms: i64,
    pub heartbeat_timeout_ms: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Spec {
    pub name: String,
    pub version: String,
    pub description: String,
    pub language: String,
    pub entry: String,
    pub params: BTreeMap<String, serde_json::Value>,
    pub subscriptions: Vec<xt::Sub>,
    pub limits: Limits,
    pub timer_ms: i64,
    pub risk: eng::RiskCfg,
    #[serde(skip)]
    pub dir: String,
}

pub fn valid_name(name: &str) -> bool {
    let b = name.as_bytes();
    if b.is_empty() || b.len() > 40 {
        return false;
    }
    if !(b[0].is_ascii_lowercase() || b[0].is_ascii_digit()) {
        return false;
    }
    b.iter()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_' || *c == b'-')
}

pub fn load_spec(dir: &str) -> Result<Spec, String> {
    let p = Path::new(dir).join("strategy.yaml");
    let b = std::fs::read(&p).map_err(|e| format!("strategy.yaml: {}", e))?;
    let mut s: Spec = serde_yaml::from_slice(&b).map_err(|e| format!("strategy.yaml: {}", e))?;
    s.dir = dir.to_string();
    if s.language.is_empty() {
        s.language = "python".into();
    }
    if s.entry.is_empty() && s.language == "python" {
        s.entry = "strategy.py".into();
    }
    if s.limits.cpu_percent <= 0.0 {
        s.limits.cpu_percent = 50.0;
    }
    if s.limits.memory_mb <= 0 {
        s.limits.memory_mb = 256;
    }
    if s.limits.exec_timeout_ms <= 0 {
        s.limits.exec_timeout_ms = 5000;
    }
    if s.limits.heartbeat_timeout_ms <= 0 {
        s.limits.heartbeat_timeout_ms = 15000;
    }
    for sub in s.subscriptions.iter_mut() {
        sub.symbol = sub.symbol.to_uppercase();
    }
    s.validate()?;
    Ok(s)
}

impl Spec {
    pub fn validate(&self) -> Result<(), String> {
        if !valid_name(&self.name) {
            return Err(format!(
                "name {:?} invalid (lowercase letters, digits, _ and -, max 40)",
                self.name
            ));
        }
        if self.language != "python" && self.language != "go" {
            return Err("language must be python or go".into());
        }
        if self.entry.is_empty() || self.entry.contains('/') || self.entry.contains("..") {
            return Err(format!(
                "entry {:?} must be a file name inside the strategy directory",
                self.entry
            ));
        }
        let ep = Path::new(&self.dir).join(&self.entry);
        if !ep.exists() || ep.is_dir() {
            return Err(format!("entry file {} not found", self.entry));
        }
        if self.subscriptions.is_empty() {
            return Err("at least one subscription is required".into());
        }
        for (i, sub) in self.subscriptions.iter().enumerate() {
            if sub.symbol.is_empty() {
                return Err(format!("subscription {}: symbol missing", i + 1));
            }
            if !matches!(
                sub.stream.as_str(),
                "tick"
                    | "trade"
                    | "candle"
                    | "mark_price"
                    | "orderbook"
                    | "liquidation"
                    | "open_interest"
            ) {
                return Err(format!(
                    "subscription {}: unknown stream {:?}",
                    i + 1,
                    sub.stream
                ));
            }
            if sub.stream == "candle" {
                xt::parse_interval(&sub.interval)
                    .map_err(|e| format!("subscription {}: {}", i + 1, e))?;
                if sub.symbol == "ALL" {
                    return Err(format!(
                        "subscription {}: candle does not support symbol ALL",
                        i + 1
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Compiles (never runs) a Python entry file to catch syntax errors.
pub fn check_python(python: &str, file: &str) -> Result<(), String> {
    let py = if python.is_empty() { "python3" } else { python };
    let out = Command::new(py)
        .args([
            "-c",
            "import ast,sys; ast.parse(open(sys.argv[1]).read(), sys.argv[1])",
            file,
        ])
        .env_clear()
        .env("PATH", "/usr/local/bin:/usr/bin:/bin")
        .env("HOME", "/tmp")
        .output()
        .map_err(|e| format!("python syntax check failed: {}", e))?;
    if !out.status.success() {
        return Err(format!(
            "python syntax check failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(())
}

// ---------------- strategy host ----------------

pub trait Host: Send + Sync {
    fn history(&self, sym: &str, iv: &str, limit: i64) -> Result<Vec<xt::Event>, String>;
    fn signal(&self, s: xt::Signal);
    fn get_state(&self) -> String;
    fn set_state(&self, v: &str);
    fn account(&self) -> serde_json::Value;
    fn positions(&self) -> serde_json::Value;
    fn orders(&self) -> serde_json::Value;
    fn price(&self, sym: &str) -> serde_json::Value;
    fn sym_info(&self, sym: &str) -> serde_json::Value;
    fn log(&self, level: &str, msg: &str);
}

#[derive(Clone)]
pub struct ChildOpts {
    pub spec: Spec,
    pub mode: xt::Mode,
    pub account: String,
    pub sync: bool,
    pub host: Option<Arc<dyn Host>>,
    pub params: BTreeMap<String, serde_json::Value>,
    pub capital: f64,
    pub python: String,
    pub sdk_dir: String,
    pub log: logx::Logger,
    pub log_target: Option<Arc<dyn Fn(&str) + Send + Sync>>,
    pub user: String,
    pub allow_same_uid: bool,
    pub allow_network: bool,
    /// cgroup v2 delegation directory for aggregate CPU/memory enforcement (e.g. a delegated
    /// /sys/fs/cgroup/xemcore). Empty => process-group monitoring only (explicitly reported).
    pub cgroup_root: String,
}

/// cgroup v2 aggregate resource controller (best effort, capability-probed; never faked).
#[derive(Clone, Debug, Default)]
pub struct CgroupInfo {
    pub available: bool,
    pub path: String,
    pub error: String,
}

fn cgroup_v2_available(root: &str) -> bool {
    if root.is_empty() {
        return false;
    }
    let cg = format!("{}/cgroup.controllers", root);
    if let Ok(s) = std::fs::read_to_string(&cg) {
        s.split_whitespace().any(|c| c == "memory")
    } else {
        false
    }
}

/// Public capability probe for tests: whether a delegated cgroup v2 root is usable.
#[cfg(test)]
pub fn cgroup_available_for_tests(root: &str) -> bool {
    cgroup_v2_available(root)
}

/// Creates a delegated cgroup for the strategy and writes memory.max / cpu.max. Returns explicit
/// capability status (never claims aggregate isolation when not available).
fn cgroup_setup(root: &str, name: &str, pid: u32, memory_mb: i64, cpu_percent: f64) -> CgroupInfo {
    if !cgroup_v2_available(root) {
        return CgroupInfo {
            available: false,
            path: String::new(),
            error: "cgroup v2 delegation unavailable".into(),
        };
    }
    let path = format!("{}/{}", root.trim_end_matches('/'), name);
    if let Err(e) = std::fs::create_dir_all(&path) {
        return CgroupInfo {
            available: false,
            path,
            error: format!("mkdir: {}", e),
        };
    }
    let mut err = String::new();
    if memory_mb > 0 {
        if let Err(e) = std::fs::write(
            format!("{}/memory.max", path),
            (memory_mb * 1024 * 1024).to_string(),
        ) {
            err = format!("memory.max: {}", e);
        }
    }
    if cpu_percent > 0.0 && cpu_percent < 100.0 {
        // cpu.max format: "<quota> <period>"; quota = pct% of a 100000us period
        let quota = ((cpu_percent / 100.0) * 100000.0) as i64;
        if let Err(e) = std::fs::write(format!("{}/cpu.max", path), format!("{} 100000", quota)) {
            if err.is_empty() {
                err = format!("cpu.max: {}", e);
            }
        }
    }
    if let Err(e) = std::fs::write(format!("{}/cgroup.procs", path), pid.to_string()) {
        if err.is_empty() {
            err = format!("cgroup.procs: {}", e);
        }
    }
    CgroupInfo {
        available: err.is_empty(),
        path,
        error: err,
    }
}

fn cgroup_remove(path: &str) {
    if !path.is_empty() && path.starts_with('/') && path.contains("xemcore") {
        let _ = std::fs::remove_dir(path);
    }
}

pub struct Child {
    pub opts: ChildOpts,
    pub pid: u32,
    pub started: i64,
    stdin: Mutex<Option<std::process::ChildStdin>>,
    exited: Arc<AtomicBool>,
    exit_reason: Arc<Mutex<String>>,
    pub seq: AtomicI64,
    pub ack: AtomicI64,
    pub dropped: AtomicI64,
    pub sent: AtomicI64,
    pub last_msg: AtomicI64,
    pub last_ack: AtomicI64,
    pub pend_since: AtomicI64,
    pub rss_kb: AtomicI64,
    pub cpu_x10: AtomicI64,
    ready: Arc<AtomicBool>,
    stopping: Arc<AtomicBool>,
    pub cgroup: Mutex<CgroupInfo>,
    wait_done: Arc<Mutex<Option<std::process::Child>>>,
    done_tx: Mutex<Option<tokio::sync::mpsc::UnboundedSender<i64>>>,
    /// Serializes sequence allocation and the corresponding IPC write so concurrent senders can
    /// never duplicate/reorder sequence numbers on the wire.
    send_lock: Mutex<()>,
    /// Maps child event sequence -> durable journal sequence for events awaiting processed-ACK.
    journal_seqs: Mutex<HashMap<i64, i64>>,
    /// Called with a journal sequence once the strategy processed ("done") the event.
    ack_hook: Mutex<Option<Arc<dyn Fn(i64) + Send + Sync>>>,
}

fn now_ms() -> i64 {
    xt::now_ms()
}

impl Child {
    pub fn start(o: ChildOpts) -> Result<Arc<Child>, String> {
        let sp = o.spec.clone();
        let entry = Path::new(&sp.dir).join(&sp.entry);
        let (prog, args): (String, Vec<String>) = match sp.language.as_str() {
            "python" => {
                let py = if o.python.is_empty() {
                    "python3".to_string()
                } else {
                    o.python.clone()
                };
                (
                    py,
                    vec!["-u".to_string(), entry.to_string_lossy().to_string()],
                )
            }
            "go" => (entry.to_string_lossy().to_string(), vec![]),
            _ => return Err(format!("unsupported language {:?}", sp.language)),
        };
        // Sandbox path: re-exec this xemcore binary with the hidden "__strategy-shim" argument, which
        // (running as the de-privileged strategy user) applies rlimits, the seccomp network filter and
        // then execs the interpreter. FAIL CLOSED: if the shim cannot be located or the user cannot
        // be applied, the strategy is never started unsandboxed.
        let shim = match std::env::current_exe() {
            Ok(p) => p.to_string_lossy().to_string(),
            Err(e) => {
                return Err(format!(
                    "cannot locate the xemcore binary for the strategy shim: {}",
                    e
                ))
            }
        };
        let net_mode = if o.allow_network { "allow" } else { "deny" };

        // Resolve the configured strategy user (Go: credFor).
        #[cfg(unix)]
        let cred: Option<(u32, u32)> = {
            if o.user.is_empty() {
                if o.allow_same_uid {
                    None
                } else {
                    return Err("strategy.user is not configured; strategies must not run as the core user (set strategy.allow_same_uid=true to override)".into());
                }
            } else {
                let cname = std::ffi::CString::new(o.user.clone())
                    .map_err(|_| "invalid strategy user".to_string())?;
                let pw = unsafe { libc::getpwnam(cname.as_ptr()) };
                if pw.is_null() {
                    if o.allow_same_uid {
                        None
                    } else {
                        return Err(format!("strategy user {:?} unavailable; create it or set strategy.allow_same_uid=true (insecure)", o.user));
                    }
                } else {
                    let uid = unsafe { (*pw).pw_uid };
                    let gid = unsafe { (*pw).pw_gid };
                    if uid == unsafe { libc::geteuid() } {
                        None
                    } else {
                        Some((uid, gid))
                    }
                }
            }
        };
        #[cfg(not(unix))]
        let cred: Option<(u32, u32)> = None;

        let mut cmd = Command::new(&shim);
        cmd.arg("__strategy-shim");
        cmd.arg(net_mode);
        cmd.arg("--");
        cmd.arg(&prog);
        cmd.args(&args);
        cmd.current_dir(&sp.dir);
        cmd.env_clear();
        cmd.env("PATH", "/usr/local/bin:/usr/bin:/bin");
        cmd.env("HOME", "/tmp");
        cmd.env("LANG", "C.UTF-8");
        cmd.env("PYTHONUNBUFFERED", "1");
        cmd.env("PYTHONDONTWRITEBYTECODE", "1");
        cmd.env("PYTHONPATH", &o.sdk_dir);
        cmd.env("XEMCORE_STRATEGY", &sp.name);
        if o.spec.limits.memory_mb > 0 {
            cmd.env(
                "XEMCORE_STRATEGY_MEM_MB",
                o.spec.limits.memory_mb.to_string(),
            );
        }
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        #[cfg(unix)]
        unsafe {
            use std::os::unix::process::CommandExt;
            cmd.pre_exec(move || {
                libc::setpgid(0, 0);
                // Pdeathsig: kill the strategy if the daemon dies (Go: SysProcAttr.Pdeathsig=SIGKILL)
                libc::prctl(
                    libc::PR_SET_PDEATHSIG,
                    libc::SIGKILL as libc::c_ulong,
                    0,
                    0,
                    0,
                );
                if let Some((uid, gid)) = cred {
                    // Clear supplementary groups before dropping privileges (setgroups would fail
                    // after setuid, and inherited root groups would defeat isolation).
                    if libc::setgroups(0, std::ptr::null()) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    if libc::setgid(gid) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    if libc::setuid(uid) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    // Verify the privilege drop actually happened (never run with the daemon identity).
                    if libc::getuid() != uid || libc::geteuid() != uid {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            "uid drop not effective",
                        ));
                    }
                    if libc::getgid() != gid || libc::getegid() != gid {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            "gid drop not effective",
                        ));
                    }
                }
                Ok(())
            });
        }
        let mut proc = cmd.spawn().map_err(|e| format!("start strategy: {}", e))?;
        let pid = proc.id();
        let stdin = proc.stdin.take().unwrap();
        let stdout = proc.stdout.take().unwrap();
        let stderr = proc.stderr.take().unwrap();
        // aggregate resource enforcement via delegated cgroup v2 when available; otherwise report that
        // only process-group monitoring is active (never claim aggregate isolation otherwise).
        let cg = cgroup_setup(
            &o.cgroup_root,
            &format!("xemcore-{}-{}", sp.name, pid),
            pid,
            o.spec.limits.memory_mb,
            o.spec.limits.cpu_percent,
        );
        if !cg.available && !o.cgroup_root.is_empty() {
            // fall back to process-group rlimits/limits (memory limits are still enforced via RLIMIT_AS in shim)
        }
        let c = Arc::new(Child {
            opts: o.clone(),
            pid,
            started: now_ms(),
            stdin: Mutex::new(Some(stdin)),
            exited: Arc::new(AtomicBool::new(false)),
            exit_reason: Arc::new(Mutex::new(String::new())),
            seq: AtomicI64::new(0),
            ack: AtomicI64::new(0),
            dropped: AtomicI64::new(0),
            sent: AtomicI64::new(0),
            last_msg: AtomicI64::new(now_ms()),
            last_ack: AtomicI64::new(0),
            pend_since: AtomicI64::new(0),
            rss_kb: AtomicI64::new(0),
            cpu_x10: AtomicI64::new(0),
            ready: Arc::new(AtomicBool::new(false)),
            stopping: Arc::new(AtomicBool::new(false)),
            cgroup: Mutex::new(cg),
            wait_done: Arc::new(Mutex::new(None)),
            done_tx: Mutex::new(None),
            send_lock: Mutex::new(()),
            journal_seqs: Mutex::new(HashMap::new()),
            ack_hook: Mutex::new(None),
        });
        let (dtx, mut drx) = tokio::sync::mpsc::unbounded_channel::<i64>();
        *c.done_tx.lock().unwrap() = Some(dtx);
        // store done receiver inside child for SendSync
        *c.wait_done.lock().unwrap() = Some(proc);
        // stderr thread
        {
            let o2 = o.clone();
            std::thread::spawn(move || {
                let r = BufReader::new(stderr);
                for line in r.lines().map_while(|x| x.ok()) {
                    let msg = format!(
                        "{} [stderr] {}",
                        chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                        logx::redact(&line)
                    );
                    if let Some(f) = &o2.log_target {
                        f(&(msg.clone() + "\n"));
                    }
                }
            });
        }
        // stdout reader
        {
            let c2 = c.clone();
            std::thread::spawn(move || {
                let r = BufReader::new(stdout);
                for line in r.lines().map_while(|x| x.ok()) {
                    c2.on_line(&line);
                }
                c2.exited.store(true, Ordering::SeqCst);
            });
        }
        // wait thread
        {
            let c2 = c.clone();
            std::thread::spawn(move || {
                let mut ch = c2.wait_done.lock().unwrap().take();
                if let Some(ch) = ch.as_mut() {
                    let st = ch.wait();
                    let code_msg = match &st {
                        Ok(s) => format!("exit status: {}", s),
                        Err(e) => e.to_string(),
                    };
                    {
                        let mut er = c2.exit_reason.lock().unwrap();
                        if er.is_empty() {
                            *er = code_msg;
                        }
                    }
                }
                c2.exited.store(true, Ordering::SeqCst);
            });
        }
        let mut init = serde_json::Map::new();
        init.insert("v".into(), serde_json::json!(xt::PROTOCOL_VERSION));
        init.insert("t".into(), serde_json::json!("init"));
        init.insert("name".into(), serde_json::json!(sp.name));
        init.insert("version".into(), serde_json::json!(sp.version));
        init.insert("mode".into(), serde_json::json!(o.mode));
        init.insert("account".into(), serde_json::json!(o.account));
        init.insert(
            "params".into(),
            serde_json::to_value(&o.params).unwrap_or(serde_json::Value::Null),
        );
        init.insert(
            "subscriptions".into(),
            serde_json::to_value(&sp.subscriptions).unwrap_or(serde_json::Value::Null),
        );
        init.insert("timer_ms".into(), serde_json::json!(sp.timer_ms));
        init.insert("sync".into(), serde_json::json!(o.sync));
        init.insert("capital".into(), serde_json::json!(o.capital));
        init.insert("now".into(), serde_json::json!(now_ms()));
        if let Err(e) = c.write_json(&serde_json::Value::Object(init)) {
            c.kill("init write failed");
            return Err(e);
        }
        // monitor thread (resource limits / heartbeat)
        {
            let c2 = c.clone();
            std::thread::spawn(move || {
                let mut last_cpu: i64 = 0;
                let mut last_t = Instant::now();
                loop {
                    if c2.exited.load(Ordering::SeqCst) {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(500));
                    let now = now_ms();
                    let rss = read_rss_kb(c2.pid);
                    if rss > 0 {
                        c2.rss_kb.store(rss, Ordering::SeqCst);
                        let lim = c2.opts.spec.limits.memory_mb;
                        if lim > 0 && rss > lim * 1024 {
                            c2.kill(&format!(
                                "memory limit exceeded ({} MB > {} MB)",
                                rss / 1024,
                                lim
                            ));
                            return;
                        }
                    }
                    if !c2.opts.sync {
                        let exec_ms = c2.opts.spec.limits.exec_timeout_ms;
                        if c2.pending() > 0 && now - c2.pend_since.load(Ordering::SeqCst) > exec_ms
                        {
                            c2.kill(&format!(
                                "execution timeout: callback running longer than {}ms",
                                exec_ms
                            ));
                            return;
                        }
                        if now - c2.last_msg.load(Ordering::SeqCst)
                            > c2.opts.spec.limits.heartbeat_timeout_ms
                        {
                            c2.kill("heartbeat lost");
                            return;
                        }
                        if let Some(ticks) = read_cpu_ticks(c2.pid) {
                            let dt = last_t.elapsed().as_secs_f64();
                            if dt > 0.0 {
                                let pct = (ticks - last_cpu) as f64 / 100.0 / dt * 100.0;
                                last_cpu = ticks;
                                last_t = Instant::now();
                                c2.cpu_x10.store((pct * 10.0) as i64, Ordering::SeqCst);
                                let lim = c2.opts.spec.limits.cpu_percent;
                                if lim > 0.0 && pct > lim * 1.2 {
                                    let pause = (1000.0 * (1.0 - lim / pct)).min(1500.0);
                                    unsafe {
                                        libc::kill(-(c2.pid as i32), libc::SIGSTOP);
                                    }
                                    std::thread::sleep(Duration::from_millis(pause as u64));
                                    unsafe {
                                        libc::kill(-(c2.pid as i32), libc::SIGCONT);
                                    }
                                    last_t = Instant::now();
                                }
                            }
                        }
                    }
                }
            });
        }
        Ok(c)
    }

    fn on_line(&self, line: &str) {
        let v: serde_json::Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(_) => {
                if let Some(h) = &self.opts.host {
                    h.log(
                        "warn",
                        &format!(
                            "non-protocol output on stdout: {}",
                            truncate(&logx::redact(line), 200)
                        ),
                    );
                }
                return;
            }
        };
        self.last_msg.store(now_ms(), Ordering::SeqCst);
        let t = v.get("t").and_then(|x| x.as_str()).unwrap_or("");
        let seq = v.get("seq").and_then(|x| x.as_i64()).unwrap_or(0);
        match t {
            "ready" => {
                let ver = v.get("v").and_then(|x| x.as_i64()).unwrap_or(0);
                if ver != xt::PROTOCOL_VERSION as i64 {
                    self.kill(&format!(
                        "protocol version mismatch (core {}, strategy {})",
                        xt::PROTOCOL_VERSION,
                        ver
                    ));
                    return;
                }
                self.ready.store(true, Ordering::SeqCst);
            }
            "signal" => {
                if let Some(sigv) = v.get("signal") {
                    if let Ok(sig) = serde_json::from_value::<xt::Signal>(sigv.clone()) {
                        if let Some(h) = &self.opts.host {
                            h.signal(sig);
                        }
                    }
                }
            }
            "log" => {
                if let Some(h) = &self.opts.host {
                    let lv = v.get("level").and_then(|x| x.as_str()).unwrap_or("info");
                    let msg = v.get("msg").and_then(|x| x.as_str()).unwrap_or("");
                    h.log(lv, msg);
                }
            }
            "hb" => {
                // Live Python strategies report the last processed event sequence in their
                // heartbeat (Go parity: readLoop calls touchAck for "hb" too). Without advancing
                // ack here, live strategies accumulate pending events and are killed by the
                // 5000ms execution-timeout watchdog after their first market event.
                self.touch_ack(seq);
                self.ack_journal_upto(seq);
            }
            "done" => {
                // the event with this sequence has been processed by the strategy
                self.touch_ack(seq);
                self.ack_journal_upto(seq);
                if let Some(tx) = self.done_tx.lock().unwrap().as_ref() {
                    let _ = tx.send(seq);
                }
            }
            "rpc" => self.handle_rpc(&v),
            _ => {}
        }
    }

    /// A strategy event was processed up to `seq`: release the corresponding durable journal entries
    /// (processed-ACK) so they are not replayed after restart. Entries are removed before invoking
    /// the hook so a duplicate `done` can never acknowledge twice.
    fn ack_journal_upto(&self, seq: i64) {
        if seq <= 0 {
            return;
        }
        let completed: Vec<i64> = {
            let mut m = self.journal_seqs.lock().unwrap();
            let mut keys: Vec<i64> = m.keys().copied().filter(|k| *k <= seq).collect();
            keys.sort_unstable();
            keys.into_iter().filter_map(|k| m.remove(&k)).collect()
        };
        if completed.is_empty() {
            return;
        }
        let hook = self.ack_hook.lock().unwrap().clone();
        if let Some(f) = hook {
            for j in completed {
                f(j);
            }
        }
    }

    /// Registers the processed-ACK callback for journaled events delivered to this child.
    pub fn set_ack_hook(&self, f: Arc<dyn Fn(i64) + Send + Sync>) {
        *self.ack_hook.lock().unwrap() = Some(f);
    }

    fn touch_ack(&self, seq: i64) {
        let now = now_ms();
        self.last_msg.store(now, Ordering::SeqCst);
        if seq <= 0 {
            return;
        }
        // Never accept an acknowledgement beyond the highest sequence actually sent (a corrupt/
        // hostile done must not push pending negative).
        let cap = self.seq.load(Ordering::SeqCst);
        let target = seq.min(cap);
        loop {
            let cur = self.ack.load(Ordering::SeqCst);
            if target <= cur {
                break;
            }
            if self
                .ack
                .compare_exchange(cur, target, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                self.last_ack.store(now, Ordering::SeqCst);
                if target < self.seq.load(Ordering::SeqCst) {
                    self.pend_since.store(now, Ordering::SeqCst);
                }
                break;
            }
        }
    }

    fn handle_rpc(&self, v: &serde_json::Value) {
        let Some(h) = &self.opts.host else { return };
        let id = v.get("id").and_then(|x| x.as_i64()).unwrap_or(0);
        let method = v.get("method").and_then(|x| x.as_str()).unwrap_or("");
        let args = v.get("args").cloned().unwrap_or(serde_json::Value::Null);
        let gs = |k: &str| {
            args.get(k)
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string()
        };
        let gi = |k: &str| args.get(k).and_then(|x| x.as_i64()).unwrap_or(0);
        let mut out = serde_json::Map::new();
        out.insert("v".into(), serde_json::json!(xt::PROTOCOL_VERSION));
        out.insert("t".into(), serde_json::json!("rpc_result"));
        out.insert("id".into(), serde_json::json!(id));
        let mut err: Option<String> = None;
        let res: serde_json::Value = match method {
            "get_history" => match h.history(&gs("symbol"), &gs("interval"), gi("limit")) {
                Ok(evs) => serde_json::to_value(evs).unwrap_or(serde_json::Value::Null),
                Err(e) => {
                    err = Some(e);
                    serde_json::Value::Null
                }
            },
            "get_state" => serde_json::json!(h.get_state()),
            "set_state" => {
                h.set_state(&gs("value"));
                serde_json::json!(true)
            }
            "get_account" => h.account(),
            "get_positions" => h.positions(),
            "get_orders" => h.orders(),
            "get_price" => h.price(&gs("symbol").to_uppercase()),
            "symbol_info" => h.sym_info(&gs("symbol").to_uppercase()),
            _ => {
                err = Some(format!("unknown rpc method {:?}", method));
                serde_json::Value::Null
            }
        };
        out.insert("result".into(), res);
        if let Some(e) = err {
            out.insert("error".into(), serde_json::json!(e));
        }
        let _ = self.write_json(&serde_json::Value::Object(out));
    }

    pub fn write_json(&self, v: &serde_json::Value) -> Result<(), String> {
        let mut line = serde_json::to_string(v).map_err(|e| e.to_string())?;
        line.push('\n');
        self.write(line.as_bytes())
    }
    pub fn write(&self, line: &[u8]) -> Result<(), String> {
        let mut g = self.stdin.lock().unwrap();
        if let Some(s) = g.as_mut() {
            s.write_all(line).map_err(|e| e.to_string())?;
            s.flush().map_err(|e| e.to_string())?;
            Ok(())
        } else {
            Err("stdin closed".into())
        }
    }

    pub fn wait_ready(&self, d: Duration) -> Result<(), String> {
        let start = Instant::now();
        while start.elapsed() < d {
            if self.ready.load(Ordering::SeqCst) {
                return Ok(());
            }
            if self.exited.load(Ordering::SeqCst) {
                return Err(format!(
                    "strategy exited before becoming ready: {}",
                    self.exit_reason.lock().unwrap().clone()
                ));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        self.kill("not ready in time");
        Err(format!("strategy did not send ready within {:?}", d))
    }

    pub fn done_flag(&self) -> bool {
        self.exited.load(Ordering::SeqCst)
    }
    pub fn exit_err(&self) -> String {
        self.exit_reason.lock().unwrap().clone()
    }
    pub fn kill_reason(&self) -> String {
        self.exit_reason.lock().unwrap().clone()
    }
    pub fn pending(&self) -> i64 {
        self.seq.load(Ordering::SeqCst) - self.ack.load(Ordering::SeqCst)
    }

    /// Queues an event (live mode). Returns true only when the event was written to the strategy
    /// (accepted); false when stopping or the IPC write failed (caller must keep it durable/pending).
    /// Sequence allocation, the journal mapping and the wire write are serialized so concurrent
    /// producers can never duplicate or reorder sequence numbers.
    pub fn send(&self, ev: xt::Event) -> bool {
        let _send = self.send_lock.lock().unwrap();
        if self.stopping.load(Ordering::SeqCst) || self.exited.load(Ordering::SeqCst) {
            return false;
        }
        let prev = self.seq.load(Ordering::SeqCst);
        let seq = prev + 1;
        // publish the sequence before writing so a very fast "done" cannot be clamped below it
        self.seq.store(seq, Ordering::SeqCst);
        if ev.recv > 0 {
            self.journal_seqs.lock().unwrap().insert(seq, ev.recv);
        }
        let mut m = serde_json::Map::new();
        m.insert("v".into(), serde_json::json!(xt::PROTOCOL_VERSION));
        m.insert("t".into(), serde_json::json!("event"));
        m.insert("seq".into(), serde_json::json!(seq));
        m.insert(
            "event".into(),
            serde_json::to_value(&ev).unwrap_or(serde_json::Value::Null),
        );
        if self.write_json(&serde_json::Value::Object(m)).is_err() {
            // Nothing reached the peer: roll back the unpublished sequence so a failed send cannot
            // leave a phantom gap in the sequence/journal mapping.
            if ev.recv > 0 {
                self.journal_seqs.lock().unwrap().remove(&seq);
            }
            let _ = self
                .seq
                .compare_exchange(seq, prev, Ordering::SeqCst, Ordering::SeqCst);
            return false;
        }
        if prev == self.ack.load(Ordering::SeqCst) {
            self.pend_since.store(now_ms(), Ordering::SeqCst);
        }
        self.sent.fetch_add(1, Ordering::SeqCst);
        true
    }

    /// Delivers one event and waits until the strategy acknowledged (processed) it (backtests).
    pub fn send_sync(&self, ev: xt::Event, timeout: Duration) -> Result<(), String> {
        let seq = {
            let _send = self.send_lock.lock().unwrap();
            if self.stopping.load(Ordering::SeqCst) || self.exited.load(Ordering::SeqCst) {
                return Err("strategy stopping".into());
            }
            let prev = self.seq.load(Ordering::SeqCst);
            let seq = prev + 1;
            self.seq.store(seq, Ordering::SeqCst);
            if ev.recv > 0 {
                self.journal_seqs.lock().unwrap().insert(seq, ev.recv);
            }
            let mut m = serde_json::Map::new();
            m.insert("v".into(), serde_json::json!(xt::PROTOCOL_VERSION));
            m.insert("t".into(), serde_json::json!("event"));
            m.insert("seq".into(), serde_json::json!(seq));
            m.insert(
                "event".into(),
                serde_json::to_value(&ev).unwrap_or(serde_json::Value::Null),
            );
            if let Err(e) = self.write_json(&serde_json::Value::Object(m)) {
                if ev.recv > 0 {
                    self.journal_seqs.lock().unwrap().remove(&seq);
                }
                let _ = self
                    .seq
                    .compare_exchange(seq, prev, Ordering::SeqCst, Ordering::SeqCst);
                return Err(e);
            }
            self.sent.fetch_add(1, Ordering::SeqCst);
            seq
        };
        // poll ack counters (ack advances on "done"; live heartbeats also report processed seq)
        let start = Instant::now();
        loop {
            if self.ack.load(Ordering::SeqCst) >= seq {
                return Ok(());
            }
            if self.exited.load(Ordering::SeqCst) {
                return Err(format!(
                    "strategy exited during backtest: {}",
                    self.exit_err()
                ));
            }
            if start.elapsed() > timeout {
                self.kill("exec timeout in lock-step mode");
                return Err("strategy exec timeout".into());
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    pub fn kill(&self, reason: &str) {
        {
            let mut er = self.exit_reason.lock().unwrap();
            if er.is_empty() {
                *er = reason.to_string();
            }
        }
        // Ensure the whole process group (descendants too) is gone: kill the group, then reap any
        // surviving pids individually as a fallback.
        unsafe {
            libc::kill(-(self.pid as i32), libc::SIGKILL);
            libc::kill(self.pid as i32, libc::SIGKILL);
        }
        for p in group_pids(self.pid) {
            if p != self.pid {
                unsafe {
                    libc::kill(p as i32, libc::SIGKILL);
                }
            }
        }
        if let Ok(cg) = self.cgroup.lock() {
            cgroup_remove(&cg.path);
        }
    }

    pub fn stop(&self, grace: Duration) {
        if self.stopping.swap(true, Ordering::SeqCst) {
            return;
        }
        let mut m = serde_json::Map::new();
        m.insert("v".into(), serde_json::json!(xt::PROTOCOL_VERSION));
        m.insert("t".into(), serde_json::json!("shutdown"));
        let _ = self.write_json(&serde_json::Value::Object(m));
        self.stdin.lock().unwrap().take();
        let start = Instant::now();
        while !self.exited.load(Ordering::SeqCst) && start.elapsed() < grace {
            std::thread::sleep(Duration::from_millis(20));
        }
        if !self.exited.load(Ordering::SeqCst) {
            self.kill("shutdown grace expired");
            let start = Instant::now();
            while !self.exited.load(Ordering::SeqCst) && start.elapsed() < Duration::from_secs(2) {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn truncate(s: &str, n: usize) -> String {
    if s.len() > n {
        format!("{}...", &s[..n])
    } else {
        s.to_string()
    }
}

/// Returns every PID whose process group id equals `pgid` (the strategy leader and its descendants,
/// since children inherit the leader's process group). Reads /proc/<pid>/stat.
fn group_pids(pgid: u32) -> Vec<u32> {
    let mut out = Vec::new();
    let Ok(rd) = std::fs::read_dir("/proc") else {
        return out;
    };
    for e in rd.flatten() {
        let name = e.file_name();
        let Ok(pid) = name.to_string_lossy().parse::<u32>() else {
            continue;
        };
        let Ok(s) = std::fs::read_to_string(format!("/proc/{}/stat", pid)) else {
            continue;
        };
        let Some(i) = s.rfind(')') else { continue };
        let f: Vec<&str> = s[i + 1..].split_whitespace().collect();
        if f.len() < 3 {
            continue;
        }
        let pgrp: u32 = f[2].parse().unwrap_or(0);
        if pgrp == pgid {
            out.push(pid);
        }
    }
    out
}

/// RSS (KB) of the strategy process group: leader + descendants.
fn read_rss_kb(pid: u32) -> i64 {
    let mut total = 0i64;
    for p in group_pids(pid) {
        if let Ok(s) = std::fs::read_to_string(format!("/proc/{}/status", p)) {
            for l in s.lines() {
                if l.starts_with("VmRSS:") {
                    let f: Vec<&str> = l.split_whitespace().collect();
                    if f.len() >= 2 {
                        total += f[1].parse::<i64>().unwrap_or(0);
                    }
                }
            }
        }
    }
    total
}

/// CPU ticks (utime+stime) summed over the strategy process group: leader + descendants.
fn read_cpu_ticks(pid: u32) -> Option<i64> {
    let pids = group_pids(pid);
    if pids.is_empty() {
        return None;
    }
    let mut total = 0i64;
    for p in pids {
        let Ok(s) = std::fs::read_to_string(format!("/proc/{}/stat", p)) else {
            continue;
        };
        let Some(i) = s.rfind(')') else { continue };
        let f: Vec<&str> = s[i + 1..].split_whitespace().collect();
        if f.len() < 13 {
            continue;
        }
        let u: i64 = f[11].parse().unwrap_or(0);
        let k: i64 = f[12].parse().unwrap_or(0);
        total += u + k;
    }
    Some(total)
}

// ---------------- manager ----------------

pub struct Env {
    pub paths: xt::Paths,
    pub hub: Arc<mkt::Hub>,
    pub eng: Arc<Engine>,
    pub db: Option<Arc<Store>>,
    pub syms: Arc<mkt::Symbols>,
    pub log: logx::Logger,
    pub python: String,
    pub user: String,
    pub allow_same_uid: bool,
    pub allow_network: bool,
    pub cgroup_root: String,
    pub log_max_bytes: i64,
    pub log_keep: i32,
    pub pre_start: Option<Arc<dyn Fn(&str, &str) -> Result<(), String> + Send + Sync>>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RunStatus {
    pub name: String,
    pub mode: xt::Mode,
    pub account: String,
    pub state: String,
    pub pid: u32,
    pub restarts: i64,
    #[serde(default)]
    pub last_error: String,
    pub started: i64,
    pub heartbeat_age_ms: i64,
    pub last_analysis_age_ms: i64,
    pub last_signal: String,
    pub last_signal_at: i64,
    pub symbols: Vec<String>,
    pub timeframes: Vec<String>,
    pub dropped_events: i64,
    pub rss_mb: f64,
    pub cpu_pct: f64,
    pub pending_events: i64,
}

pub struct Run {
    pub name: String,
    pub acct: String,
    pub mode: xt::Mode,
    pub capital: f64,
    pub dir: String,
    pub mu: Mutex<RunInner>,
    pub stop: AtomicBool,
    pub reload: AtomicBool,
    pub done: Mutex<bool>,
    pub sigq: std::sync::mpsc::Sender<xt::Signal>,
}

pub struct RunInner {
    pub child: Option<Arc<Child>>,
    pub spec: Option<Spec>,
    pub state: String,
    pub restarts: i64,
    pub crashes: Vec<i64>,
    pub last_err: String,
    pub started: i64,
    pub last_sig: String,
    pub last_sig_at: i64,
    pub ring: Vec<String>,
}

pub struct Manager {
    pub env: Env,
    pub runs: Mutex<BTreeMap<String, Arc<Run>>>,
    hub: Weak<mkt::Hub>,
    eng: Arc<Engine>,
    syms: Arc<mkt::Symbols>,
    db: Option<Arc<Store>>,
}

impl Manager {
    pub fn new(env: Env) -> Arc<Manager> {
        let hub = Arc::downgrade(&env.hub);
        let eng = env.eng.clone();
        let syms = env.syms.clone();
        let db = env.db.clone();
        let _ = std::fs::create_dir_all(&env.paths.strategies);
        let _ = std::fs::create_dir_all(&env.paths.strat_logs);
        Arc::new(Manager {
            env,
            runs: Mutex::new(BTreeMap::new()),
            hub,
            eng,
            syms,
            db,
        })
    }

    fn logf(r: &Run, msg: &str) {
        let line = format!(
            "{} [core] {}\n",
            chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
            logx::redact(msg)
        );
        let mut g = r.mu.lock().unwrap();
        for l in line.trim_end().lines() {
            g.ring.push(l.to_string());
        }
        if g.ring.len() > 300 {
            let excess = g.ring.len() - 300;
            g.ring.drain(0..excess);
        }
    }

    pub fn install(&self, src: &str, force: bool) -> Result<String, String> {
        let src_abs = std::fs::canonicalize(src).map_err(|e| e.to_string())?;
        let src_s = src_abs.to_string_lossy().to_string();
        let spec = load_spec(&src_s).map_err(|e| format!("invalid strategy: {}", e))?;
        let dst = Path::new(&self.env.paths.strategies).join(&spec.name);
        if dst.exists() && !force {
            return Err(format!(
                "strategy {:?} already installed (use --force to replace; running instances are not touched until reload)",
                spec.name
            ));
        }
        let tmp = PathBuf::from(format!("{}.new", dst.to_string_lossy()));
        let _ = std::fs::remove_dir_all(&tmp);
        copy_tree(&src_abs, &tmp)?;
        if dst.exists() {
            let old = PathBuf::from(format!("{}.old", dst.to_string_lossy()));
            let _ = std::fs::remove_dir_all(&old);
            std::fs::rename(&dst, &old).map_err(|e| e.to_string())?;
        }
        std::fs::rename(&tmp, &dst).map_err(|e| e.to_string())?;
        let _ = std::fs::remove_dir_all(format!("{}.old", dst.to_string_lossy()));
        Ok(spec.name)
    }

    pub fn list(&self) -> Vec<StrategyInfo> {
        let mut out = Vec::new();
        let Ok(rd) = std::fs::read_dir(&self.env.paths.strategies) else {
            return out;
        };
        let mut names: Vec<String> = rd
            .flatten()
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        names.sort();
        let runs = self.runs.lock().unwrap();
        for name in names {
            if name.ends_with(".new") || name.ends_with(".old") {
                continue;
            }
            let d = Path::new(&self.env.paths.strategies).join(&name);
            if !d.is_dir() {
                continue;
            }
            let mut info = StrategyInfo {
                name: name.clone(),
                ..Default::default()
            };
            match load_spec(&d.to_string_lossy()) {
                Err(e) => info.err = e,
                Ok(s) => {
                    info.version = s.version;
                    info.language = s.language;
                    info.description = s.description;
                    info.subs = s.subscriptions.len();
                }
            }
            for r in runs.values() {
                if r.name == name {
                    info.running.push(format!("{}:{}", r.mode, r.state_now()));
                }
            }
            out.push(info);
        }
        out
    }

    fn dir_of(&self, name: &str) -> Result<String, String> {
        if !valid_name(name) {
            return Err(format!("invalid strategy name {:?}", name));
        }
        let d = Path::new(&self.env.paths.strategies).join(name);
        if !d.is_dir() {
            return Err(format!("strategy {:?} is not installed", name));
        }
        Ok(d.to_string_lossy().to_string())
    }

    pub fn validate(&self, name: &str) -> Vec<String> {
        let mut lines = Vec::new();
        let d = match self.dir_of(name) {
            Ok(d) => d,
            Err(e) => return vec![format!("FAIL {}", e)],
        };
        let s = match load_spec(&d) {
            Ok(s) => s,
            Err(e) => return vec![format!("FAIL {}", e)],
        };
        lines.push("PASS strategy.yaml valid, entry file present".into());
        if s.language == "python" {
            match check_python(
                &self.env.python,
                &Path::new(&d).join(&s.entry).to_string_lossy(),
            ) {
                Ok(()) => lines.push("PASS python syntax ok (compiled, not executed)".into()),
                Err(e) => lines.push(format!("FAIL {}", e)),
            }
        } else {
            let ep = Path::new(&d).join(&s.entry);
            match std::fs::metadata(&ep) {
                Ok(md) if md.permissions().mode() & 0o111 == 0 => {
                    lines.push("FAIL go entry is not executable (chmod +x)".into());
                }
                _ => lines.push("PASS go executable present".into()),
            }
        }
        for sub in &s.subscriptions {
            if sub.symbol != "ALL" && self.syms.get(&sub.symbol).is_none() && self.syms.count() > 0
            {
                lines.push(format!("FAIL unknown symbol {}", sub.symbol));
            }
        }
        if lines.len() == 2 {
            lines.push("PASS subscriptions reference known symbols".into());
        }
        lines
    }

    pub fn remove(&self, name: &str, force: bool) -> Result<(), String> {
        let d = self.dir_of(name)?;
        {
            let runs = self.runs.lock().unwrap();
            for r in runs.values() {
                if r.name == name {
                    let st = r.state_now();
                    if st != "stopped" && st != "failed" {
                        return Err(format!(
                            "strategy {} is running ({}); stop it first",
                            name, r.mode
                        ));
                    }
                }
            }
        }
        for id in self.eng.account_ids("") {
            if id.starts_with(&format!("{}:", name)) {
                for p in self.eng.position_views("", &id) {
                    if !force {
                        return Err(format!(
                            "account {} still has open position {}; engine keeps protecting it. Use --force to remove the strategy anyway",
                            id, p.position.symbol
                        ));
                    }
                }
            }
        }
        std::fs::remove_dir_all(&d).map_err(|e| e.to_string())
    }

    pub fn start(self: &Arc<Self>, name: &str, mode: &str, capital: f64) -> Result<(), String> {
        if mode == xt::BACKTEST {
            return Err("use 'backtest' for BACKTEST mode".into());
        }
        let d = self.dir_of(name)?;
        let spec = load_spec(&d)?;
        if spec.language == "python" {
            check_python(
                &self.env.python,
                &Path::new(&d).join(&spec.entry).to_string_lossy(),
            )?;
        }
        if let Some(ps) = &self.env.pre_start {
            ps(name, mode)?;
        }
        let id = format!("{}:{}", name, mode);
        {
            let runs = self.runs.lock().unwrap();
            if let Some(r) = runs.get(&id) {
                let st = r.state_now();
                if st != "stopped" && st != "failed" {
                    return Err(format!("{} is already running", id));
                }
            }
        }
        let mut risk = spec.risk.clone();
        if capital > 0.0 {
            risk.capital = capital;
        }
        self.eng.ensure_account(&id, name, mode, risk);
        let (tx, rx) = std::sync::mpsc::channel::<xt::Signal>();
        let r = Arc::new(Run {
            name: name.to_string(),
            acct: id.clone(),
            mode: mode.to_string(),
            capital,
            dir: d,
            mu: Mutex::new(RunInner {
                child: None,
                spec: None,
                state: "starting".into(),
                restarts: 0,
                crashes: Vec::new(),
                last_err: String::new(),
                started: 0,
                last_sig: String::new(),
                last_sig_at: 0,
                ring: Vec::new(),
            }),
            stop: AtomicBool::new(false),
            reload: AtomicBool::new(false),
            done: Mutex::new(false),
            sigq: tx,
        });
        self.runs.lock().unwrap().insert(id.clone(), r.clone());
        if let Some(db) = &self.db {
            let v = serde_json::json!({"name": name, "mode": mode, "capital": capital});
            let _ = db.put_json("runs", &id, &id, &v);
        }
        // signal worker thread
        {
            let eng = self.eng.clone();
            let acct = id.clone();
            let r2 = r.clone();
            std::thread::spawn(move || loop {
                if *r2.done.lock().unwrap() {
                    return;
                }
                match rx.recv_timeout(Duration::from_millis(200)) {
                    Ok(s) => {
                        let _ = eng.submit(&acct, &s);
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(_) => return,
                }
            });
        }
        // loop thread
        {
            let mgr = self.clone();
            let r2 = r.clone();
            std::thread::spawn(move || mgr.run_loop(r2));
        }
        Ok(())
    }

    fn host_for(self: &Arc<Self>, r: &Arc<Run>) -> Arc<LiveHost> {
        Arc::new(LiveHost {
            m: self.clone(),
            r: r.clone(),
        })
    }

    fn run_loop(self: &Arc<Self>, r: Arc<Run>) {
        let mut backoff = Duration::from_secs(1);
        let host = self.host_for(&r);
        loop {
            if r.stop.load(Ordering::SeqCst) {
                r.set_state("stopped");
                *r.done.lock().unwrap() = true;
                return;
            }
            let spec = match load_spec(&r.dir) {
                Ok(s) => s,
                Err(e) => {
                    r.fail(&format!("spec error: {}", e), &self.env);
                    if !r.sleep_or_stop(backoff) {
                        r.set_state("stopped");
                        *r.done.lock().unwrap() = true;
                        return;
                    }
                    backoff = next_backoff(backoff);
                    continue;
                }
            };
            {
                let mut g = r.mu.lock().unwrap();
                g.spec = Some(spec.clone());
            }
            let opts = ChildOpts {
                spec: spec.clone(),
                mode: r.mode.clone(),
                account: r.acct.clone(),
                sync: false,
                host: Some(host.clone()),
                params: spec.params.clone(),
                capital: r.capital,
                python: self.env.python.clone(),
                sdk_dir: self.env.paths.sdk.clone(),
                log: self.env.log.clone(),
                user: self.env.user.clone(),
                allow_same_uid: self.env.allow_same_uid,
                allow_network: self.env.allow_network,
                cgroup_root: self.env.cgroup_root.clone(),
                log_target: Some(Arc::new({
                    let r2 = r.clone();
                    move |line: &str| {
                        let mut g = r2.mu.lock().unwrap();
                        for l in line.trim_end().lines() {
                            g.ring.push(l.to_string());
                        }
                        if g.ring.len() > 300 {
                            let excess = g.ring.len() - 300;
                            g.ring.drain(0..excess);
                        }
                    }
                })),
            };
            let child = match Child::start(opts) {
                Ok(c) => c,
                Err(e) => {
                    r.fail(&e, &self.env);
                    if r.too_many_crashes() {
                        r.set_state("failed");
                        Self::logf(
                            &r,
                            "giving up after repeated crashes; fix the strategy and start it again",
                        );
                        *r.done.lock().unwrap() = true;
                        return;
                    }
                    if !r.sleep_or_stop(backoff) {
                        r.set_state("stopped");
                        *r.done.lock().unwrap() = true;
                        return;
                    }
                    backoff = next_backoff(backoff);
                    continue;
                }
            };
            if let Err(e) = child.wait_ready(Duration::from_secs(15)) {
                r.fail(&e, &self.env);
                if r.too_many_crashes() {
                    r.set_state("failed");
                    *r.done.lock().unwrap() = true;
                    return;
                }
                if !r.sleep_or_stop(backoff) {
                    r.set_state("stopped");
                    *r.done.lock().unwrap() = true;
                    return;
                }
                backoff = next_backoff(backoff);
                continue;
            }
            // New strategy process: events delivered to the previous process but not processed are
            // eligible for replay. Replay durable pending events into the ordered pump; the
            // consumer will receive them once the child is registered as running.
            self.eng.reset_delivery_generation();
            if let Some(db) = &self.db {
                match self.eng.replay_journal() {
                    Ok(_) => {
                        let _ = db.journal_prune();
                    }
                    Err(e) => {
                        Self::logf(
                            &r,
                            &format!("journal replay after strategy restart failed: {}", e),
                        );
                    }
                }
            }
            // From now on the strategy's processed-ACK ("done") marks journal entries acknowledged.
            {
                let db = self.db.clone();
                let lx = self.env.log.clone();
                let eng = self.eng.clone();
                child.set_ack_hook(Arc::new(move |jseq: i64| {
                    if let Some(db) = &db {
                        if let Err(e) = db.journal_ack(jseq) {
                            // Retry the durable ACK later (Flush/retry loop); never lose it.
                            eng.queue_ack_retry(jseq);
                            lx.log(
                                2,
                                "journal ack failed after strategy processed event (will retry)",
                                &[("seq", jseq.to_string()), ("err", e)],
                            );
                        }
                    }
                }));
            }
            {
                let mut g = r.mu.lock().unwrap();
                g.child = Some(child.clone());
                g.state = "running".into();
                g.started = now_ms();
            }
            Self::logf(&r, &format!("strategy started pid={}", child.pid));
            // register with hub
            let Some(hub) = self.hub.upgrade() else {
                return;
            };
            let c2 = child.clone();
            let reg_res = futures_block_on(hub.register(
                &r.acct,
                &spec.subscriptions,
                Arc::new(move |ev: xt::Event| {
                    // market-data fanout is high-rate/best-effort; a stopped/slow child is dropped
                    let _ = c2.send(ev);
                }),
            ));
            match reg_res {
                Err(e) => {
                    child.kill("subscription error");
                    r.fail(&format!("subscription error: {}", e), &self.env);
                }
                Ok(()) => {}
            }
            // timer thread
            let timer_stop = Arc::new(AtomicBool::new(false));
            if spec.timer_ms > 0 {
                let c3 = child.clone();
                let ts = timer_stop.clone();
                std::thread::spawn(move || loop {
                    if ts.load(Ordering::SeqCst) {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(spec.timer_ms as u64));
                    if ts.load(Ordering::SeqCst) {
                        return;
                    }
                    let _ = c3.send(xt::Event {
                        typ: "timer".into(),
                        ts: now_ms(),
                        ..Default::default()
                    });
                });
            }
            let started = Instant::now();
            // wait for exit / reload / stop
            loop {
                if child.done_flag() {
                    timer_stop.store(true, Ordering::SeqCst);
                    hub.unregister(&r.acct);
                    let mut reason = child.kill_reason();
                    if reason.is_empty() {
                        reason = format!("exited: {}", child.exit_err());
                    }
                    r.fail(&format!("strategy crashed: {}", reason), &self.env);
                    {
                        let mut g = r.mu.lock().unwrap();
                        g.restarts += 1;
                        g.child = None;
                    }
                    if started.elapsed() > Duration::from_secs(60) {
                        backoff = Duration::from_secs(1);
                    }
                    if r.too_many_crashes() {
                        r.set_state("failed");
                        Self::logf(&r, "giving up after repeated crashes; positions stay protected by the engine");
                        *r.done.lock().unwrap() = true;
                        return;
                    }
                    r.set_state("restarting");
                    if !r.sleep_or_stop(backoff) {
                        r.set_state("stopped");
                        *r.done.lock().unwrap() = true;
                        return;
                    }
                    backoff = next_backoff(backoff);
                    break;
                }
                if r.reload.swap(false, Ordering::SeqCst) {
                    timer_stop.store(true, Ordering::SeqCst);
                    hub.unregister(&r.acct);
                    child.stop(Duration::from_secs(5));
                    Self::logf(&r, "reloading strategy");
                    r.set_state("restarting");
                    backoff = Duration::from_secs(1);
                    break;
                }
                if r.stop.load(Ordering::SeqCst) {
                    timer_stop.store(true, Ordering::SeqCst);
                    hub.unregister(&r.acct);
                    child.stop(Duration::from_secs(5));
                    {
                        let mut g = r.mu.lock().unwrap();
                        g.child = None;
                    }
                    Self::logf(&r, "strategy stopped (open positions remain protected)");
                    r.set_state("stopped");
                    *r.done.lock().unwrap() = true;
                    return;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }

    pub fn find_runs(&self, name: &str, mode: &str) -> Vec<Arc<Run>> {
        let runs = self.runs.lock().unwrap();
        runs.values()
            .filter(|r| r.name == name && (mode.is_empty() || r.mode == mode))
            .cloned()
            .collect()
    }

    pub fn stop(&self, name: &str, mode: &str) -> Result<(), String> {
        let rs = self.find_runs(name, mode);
        let mut n = 0;
        for r in rs {
            let st = r.state_now();
            if st == "stopped" || st == "failed" {
                continue;
            }
            r.stop.store(true, Ordering::SeqCst);
            let start = Instant::now();
            while !*r.done.lock().unwrap() && start.elapsed() < Duration::from_secs(15) {
                std::thread::sleep(Duration::from_millis(50));
            }
            n += 1;
            if let Some(db) = &self.db {
                let _ = db.del("runs", &r.acct);
            }
        }
        if n == 0 {
            return Err(format!("strategy {} is not running", name));
        }
        Ok(())
    }

    pub fn stop_all(&self) {
        let rs: Vec<Arc<Run>> = self.runs.lock().unwrap().values().cloned().collect();
        for r in rs {
            let st = r.state_now();
            if st != "stopped" && st != "failed" {
                r.stop.store(true, Ordering::SeqCst);
                let start = Instant::now();
                while !*r.done.lock().unwrap() && start.elapsed() < Duration::from_secs(15) {
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }

    pub fn reload(&self, name: &str) -> Result<(), String> {
        let rs = self.find_runs(name, "");
        let mut n = 0;
        for r in rs {
            let st = r.state_now();
            if st == "stopped" || st == "failed" {
                continue;
            }
            r.reload.store(true, Ordering::SeqCst);
            n += 1;
        }
        if n == 0 {
            return Err(format!("strategy {} is not running", name));
        }
        Ok(())
    }

    pub fn resume(self: &Arc<Self>) {
        let Some(db) = &self.db else { return };
        let Ok(rows) = db.all("runs") else { return };
        for (_rid, _sess, j) in rows {
            #[derive(Deserialize)]
            struct V {
                #[serde(default)]
                name: String,
                #[serde(default)]
                mode: String,
                #[serde(default)]
                capital: f64,
            }
            let Ok(v) = serde_json::from_str::<V>(&j) else {
                continue;
            };
            if v.mode == xt::REAL {
                self.env.log.log(
                    2,
                    "REAL strategy not auto-resumed; arm REAL and start it explicitly",
                    &[("strategy", v.name.clone())],
                );
                continue;
            }
            if let Err(e) = self.start(&v.name, &v.mode, v.capital) {
                self.env.log.log(
                    2,
                    "could not resume strategy",
                    &[
                        ("strategy", v.name.clone()),
                        ("mode", v.mode.clone()),
                        ("err", e),
                    ],
                );
            }
        }
    }

    pub fn statuses(&self) -> Vec<RunStatus> {
        let rs: Vec<Arc<Run>> = self.runs.lock().unwrap().values().cloned().collect();
        let mut out = Vec::new();
        for r in rs {
            let g = r.mu.lock().unwrap();
            let mut st = RunStatus {
                name: r.name.clone(),
                mode: r.mode.clone(),
                account: r.acct.clone(),
                state: g.state.clone(),
                restarts: g.restarts,
                last_error: g.last_err.clone(),
                started: g.started,
                last_signal: g.last_sig.clone(),
                last_signal_at: g.last_sig_at,
                heartbeat_age_ms: -1,
                last_analysis_age_ms: -1,
                ..Default::default()
            };
            if let Some(sp) = &g.spec {
                let mut seen_s: Vec<String> = Vec::new();
                let mut seen_t: Vec<String> = Vec::new();
                for s in &sp.subscriptions {
                    if !seen_s.contains(&s.symbol) {
                        seen_s.push(s.symbol.clone());
                    }
                    if !s.interval.is_empty() && !seen_t.contains(&s.interval) {
                        seen_t.push(s.interval.clone());
                    }
                }
                st.symbols = seen_s;
                st.timeframes = seen_t;
            }
            if let Some(c) = &g.child {
                let now = now_ms();
                st.pid = c.pid;
                st.heartbeat_age_ms = now - c.last_msg.load(Ordering::SeqCst);
                let la = c.last_ack.load(Ordering::SeqCst);
                st.last_analysis_age_ms = if la > 0 { now - la } else { -1 };
                st.dropped_events = c.dropped.load(Ordering::SeqCst);
                st.rss_mb = c.rss_kb.load(Ordering::SeqCst) as f64 / 1024.0;
                st.cpu_pct = c.cpu_x10.load(Ordering::SeqCst) as f64 / 10.0;
                st.pending_events = c.pending();
            }
            out.push(st);
        }
        out.sort_by(|a, b| a.account.cmp(&b.account));
        out
    }

    pub fn status(&self, name: &str) -> Vec<RunStatus> {
        self.statuses()
            .into_iter()
            .filter(|s| s.name == name)
            .collect()
    }

    pub fn logs(&self, name: &str, n: usize) -> Vec<String> {
        let rs = self.find_runs(name, "");
        let mut out: Vec<String> = Vec::new();
        for r in rs {
            let g = r.mu.lock().unwrap();
            let l = &g.ring;
            let start = if n > 0 && l.len() > n { l.len() - n } else { 0 };
            out.extend(l[start..].iter().cloned());
        }
        if out.is_empty() {
            for mode in [xt::SIM, xt::DEMO, xt::REAL] {
                let p =
                    Path::new(&self.env.paths.strat_logs).join(format!("{}-{}.log", name, mode));
                if let Ok(b) = std::fs::read_to_string(&p) {
                    let mut ls: Vec<String> = b.trim_end().lines().map(|x| x.to_string()).collect();
                    if n > 0 && ls.len() > n {
                        ls = ls[ls.len() - n..].to_vec();
                    }
                    out.extend(ls);
                }
            }
        }
        out
    }

    /// Delivers engine events (order/position updates) to the owning strategy process.
    /// Returns true only when the strategy process actually accepted (wrote) the event; a missing
    /// run/child or a failed write returns false so the durable journal entry stays pending.
    pub fn route(&self, acct: &str, ev: xt::Event) -> bool {
        let r = self.runs.lock().unwrap().get(acct).cloned();
        let Some(r) = r else { return false };
        let c = r.mu.lock().unwrap().child.clone();
        match c {
            Some(c) => c.send(ev),
            None => false,
        }
    }
}

pub struct LiveHost {
    pub m: Arc<Manager>,
    pub r: Arc<Run>,
}

impl Host for LiveHost {
    fn history(&self, sym: &str, iv: &str, limit: i64) -> Result<Vec<xt::Event>, String> {
        let lim = if limit <= 0 { 200 } else { limit as usize };
        futures_block_on(self.m.env.hub.history(sym, iv, lim))
    }
    fn signal(&self, s: xt::Signal) {
        {
            let mut g = self.r.mu.lock().unwrap();
            g.last_sig = format!("{} {}", s.action, s.symbol);
            g.last_sig_at = now_ms();
        }
        if self.r.sigq.send(s).is_err() {
            // receiver was dropped: log in ring
            let mut g = self.r.mu.lock().unwrap();
            g.ring.push("ERROR signal queue closed".into());
        }
    }
    fn get_state(&self) -> String {
        match &self.m.db {
            None => String::new(),
            Some(db) => db
                .kv_get(&format!("state:{}", self.r.acct), "state")
                .unwrap_or_default(),
        }
    }
    fn set_state(&self, v: &str) {
        if let Some(db) = &self.m.db {
            if v.len() < 4 << 20 {
                let _ = db.kv_set(&format!("state:{}", self.r.acct), "state", v);
            }
        }
    }
    fn account(&self) -> serde_json::Value {
        self.m
            .eng
            .account_view_one(&self.r.acct)
            .and_then(|v| serde_json::to_value(v).ok())
            .unwrap_or(serde_json::Value::Null)
    }
    fn positions(&self) -> serde_json::Value {
        serde_json::to_value(self.m.eng.position_views("", &self.r.acct))
            .unwrap_or(serde_json::Value::Null)
    }
    fn orders(&self) -> serde_json::Value {
        serde_json::to_value(self.m.eng.order_views("", &self.r.acct))
            .unwrap_or(serde_json::Value::Null)
    }
    fn price(&self, sym: &str) -> serde_json::Value {
        self.m
            .env
            .hub
            .state(sym)
            .and_then(|s| serde_json::to_value(s).ok())
            .unwrap_or(serde_json::Value::Null)
    }
    fn sym_info(&self, sym: &str) -> serde_json::Value {
        self.m
            .syms
            .get(sym)
            .and_then(|i| serde_json::to_value(i).ok())
            .unwrap_or(serde_json::Value::Null)
    }
    fn log(&self, level: &str, msg: &str) {
        let mut g = self.r.mu.lock().unwrap();
        let line = format!(
            "{} [{}] {}",
            chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
            level,
            logx::redact(msg)
        );
        g.ring.push(line);
        if g.ring.len() > 300 {
            let excess = g.ring.len() - 300;
            g.ring.drain(0..excess);
        }
    }
}

pub fn futures_block_on<F: std::future::Future>(f: F) -> F::Output {
    match tokio::runtime::Handle::try_current() {
        Ok(h) => tokio::task::block_in_place(|| h.block_on(f)),
        Err(_) => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(f)
        }
    }
}

impl Run {
    pub fn state_now(&self) -> String {
        self.mu.lock().unwrap().state.clone()
    }
    pub fn set_state(&self, s: &str) {
        self.mu.lock().unwrap().state = s.to_string();
    }
    pub fn fail(&self, msg: &str, _env: &Env) {
        let mut g = self.mu.lock().unwrap();
        g.last_err = msg.to_string();
        g.crashes.push(now_ms());
        g.state = "restarting".into();
        drop(g);
        Manager::logf(self, &format!("ERROR {}", msg));
        crate::tg::notify(
            "errors",
            &format!("[STRATEGY] {} [{}] error: {}", self.name, self.mode, msg),
        );
    }
    pub fn too_many_crashes(&self) -> bool {
        let g = self.mu.lock().unwrap();
        let cut = now_ms() - 5 * 60000;
        g.crashes.iter().filter(|t| **t > cut).count() >= 6
    }
    pub fn sleep_or_stop(&self, d: Duration) -> bool {
        let start = Instant::now();
        while start.elapsed() < d {
            if self.stop.load(Ordering::SeqCst) {
                return false;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        true
    }
}

fn next_backoff(b: Duration) -> Duration {
    let n = b * 2;
    if n > Duration::from_secs(30) {
        Duration::from_secs(30)
    } else {
        n
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StrategyInfo {
    pub name: String,
    pub version: String,
    pub language: String,
    pub description: String,
    pub subs: usize,
    #[serde(default)]
    pub err: String,
    #[serde(default)]
    pub running: Vec<String>,
}

fn copy_tree(src: &Path, dst: &Path) -> Result<(), String> {
    std::fs::create_dir_all(dst).map_err(|e| e.to_string())?;
    let rd = std::fs::read_dir(src).map_err(|e| e.to_string())?;
    for e in rd.flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        if name.starts_with(".git") || name == "__pycache__" {
            continue;
        }
        let ft = e.file_type().map_err(|e| e.to_string())?;
        if ft.is_symlink() {
            continue;
        }
        let to = dst.join(&name);
        if ft.is_dir() {
            copy_tree(&e.path(), &to)?;
        } else {
            std::fs::copy(e.path(), &to).map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod seq_tests {
    use super::*;
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    use std::sync::{Arc, Mutex};

    fn test_child(cat_out: Arc<Mutex<Vec<String>>>) -> (Arc<Child>, std::process::Child) {
        let mut p = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdin = p.stdin.take().unwrap();
        let stdout = p.stdout.take().unwrap();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(|x| x.ok()) {
                cat_out.lock().unwrap().push(line);
            }
        });
        let opts = ChildOpts {
            spec: Spec::default(),
            mode: xt::Mode::from("SIM"),
            account: "t".into(),
            sync: false,
            host: None,
            params: BTreeMap::new(),
            capital: 0.0,
            python: String::new(),
            sdk_dir: String::new(),
            log: logx::Logger::stderr("error"),
            log_target: None,
            user: String::new(),
            allow_same_uid: true,
            allow_network: false,
            cgroup_root: String::new(),
        };
        let c = Arc::new(Child {
            opts,
            pid: p.id(),
            started: 0,
            stdin: Mutex::new(Some(stdin)),
            exited: Arc::new(AtomicBool::new(false)),
            exit_reason: Arc::new(Mutex::new(String::new())),
            seq: AtomicI64::new(0),
            ack: AtomicI64::new(0),
            dropped: AtomicI64::new(0),
            sent: AtomicI64::new(0),
            last_msg: AtomicI64::new(now_ms()),
            last_ack: AtomicI64::new(0),
            pend_since: AtomicI64::new(0),
            rss_kb: AtomicI64::new(0),
            cpu_x10: AtomicI64::new(0),
            ready: Arc::new(AtomicBool::new(true)),
            stopping: Arc::new(AtomicBool::new(false)),
            cgroup: Mutex::new(CgroupInfo::default()),
            wait_done: Arc::new(Mutex::new(None)),
            done_tx: Mutex::new(None),
            send_lock: Mutex::new(()),
            journal_seqs: Mutex::new(HashMap::new()),
            ack_hook: Mutex::new(None),
        });
        (c, p)
    }

    #[test]
    fn concurrent_sends_allocate_unique_contiguous_sequences() {
        let out = Arc::new(Mutex::new(Vec::new()));
        let (c, mut p) = test_child(out.clone());
        let mut hs = Vec::new();
        for t in 0..8 {
            let c = c.clone();
            hs.push(std::thread::spawn(move || {
                for i in 0..4 {
                    assert!(c.send(xt::Event {
                        typ: "order_update".into(),
                        side: format!("{}-{}", t, i),
                        ..Default::default()
                    }));
                }
            }));
        }
        for h in hs {
            h.join().unwrap();
        }
        assert_eq!(c.seq.load(Ordering::SeqCst), 32);
        assert_eq!(c.sent.load(Ordering::SeqCst), 32);
        let deadline = Instant::now() + Duration::from_secs(3);
        while out.lock().unwrap().len() < 32 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        let mut seqs: Vec<i64> = out
            .lock()
            .unwrap()
            .iter()
            .map(|l| {
                let v: serde_json::Value = serde_json::from_str(l).unwrap();
                v.get("seq").unwrap().as_i64().unwrap()
            })
            .collect();
        seqs.sort();
        assert_eq!(seqs, (1..=32).collect::<Vec<_>>());
        let _ = p.kill();
    }

    #[test]
    fn live_heartbeat_acks_processed_seq_and_done_releases_journal_mapping() {
        let out = Arc::new(Mutex::new(Vec::new()));
        let (c, mut p) = test_child(out);
        let acked: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
        let a2 = acked.clone();
        c.set_ack_hook(Arc::new(move |j| a2.lock().unwrap().push(j)));
        assert!(c.send(xt::Event {
            typ: "order_update".into(),
            recv: 101,
            ..Default::default()
        }));
        assert!(c.send(xt::Event {
            typ: "order_update".into(),
            recv: 102,
            ..Default::default()
        }));
        // Live SDK reports the last processed event in heartbeat seq (Go parity).
        c.on_line(r#"{"t":"hb","seq":2}"#);
        assert_eq!(c.ack.load(Ordering::SeqCst), 2);
        assert_eq!(c.pending(), 0);
        assert_eq!(acked.lock().unwrap().as_slice(), &[101, 102]);
        // Duplicate/old heartbeats and done never re-ack or double-release.
        c.on_line(r#"{"t":"hb","seq":1}"#);
        c.on_line(r#"{"t":"done","seq":2}"#);
        assert_eq!(c.ack.load(Ordering::SeqCst), 2);
        assert_eq!(acked.lock().unwrap().len(), 2);
        let _ = p.kill();
    }
}

//! Size-rotating, secret-redacting log writer (Go: internal/logx).
use regex::Regex;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::{Mutex, OnceLock, RwLock};

static SECRETS: OnceLock<RwLock<Vec<String>>> = OnceLock::new();
fn secrets() -> &'static RwLock<Vec<String>> {
    SECRETS.get_or_init(|| RwLock::new(Vec::new()))
}
fn sig_re() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| Regex::new(r"signature=[0-9a-fA-F]{32,}").unwrap())
}

pub fn add_secret(s: &str) {
    if s.len() < 6 {
        return;
    }
    let mut g = secrets().write().unwrap();
    if g.iter().any(|x| x == s) {
        return;
    }
    g.push(s.to_string());
}

pub fn redact(s: &str) -> String {
    let mut out = s.to_string();
    {
        let g = secrets().read().unwrap();
        for x in g.iter() {
            if out.contains(x.as_str()) {
                out = out.replace(x.as_str(), "[REDACTED]");
            }
        }
    }
    sig_re()
        .replace_all(&out, "signature=[REDACTED]")
        .into_owned()
}

/// Writer wrapper that redacts secrets in every write.
pub struct RedactWriter<W: Write> {
    pub w: W,
}
impl<W: Write> Write for RedactWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let s = String::from_utf8_lossy(buf);
        self.w.write_all(redact(&s).as_bytes())?;
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.w.flush()
    }
}

/// Rotator rotates path -> path.1 -> ... when it exceeds max bytes.
pub struct Rotator {
    mu: Mutex<RotState>,
    path: String,
    max: i64,
    keep: i32,
}
struct RotState {
    f: Option<File>,
    size: i64,
}
impl Rotator {
    pub fn new(path: &str, max: i64, keep: i32) -> io::Result<Rotator> {
        if let Some(dir) = Path::new(path).parent() {
            fs::create_dir_all(dir)?;
        }
        let r = Rotator {
            mu: Mutex::new(RotState { f: None, size: 0 }),
            path: path.to_string(),
            max,
            keep,
        };
        r.open()?;
        Ok(r)
    }
    fn open(&self) -> io::Result<()> {
        let f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        let mut st = self.mu.lock().unwrap();
        let size = f.metadata().map(|m| m.len() as i64).unwrap_or(0);
        st.f = Some(f);
        st.size = size;
        Ok(())
    }
    pub fn write_all(&self, p: &[u8]) -> io::Result<()> {
        let mut st = self.mu.lock().unwrap();
        if self.max > 0 && st.size + p.len() as i64 > self.max {
            st.f.take();
            for i in (1..self.keep).rev() {
                let _ = fs::rename(
                    format!("{}.{}", self.path, i),
                    format!("{}.{}", self.path, i + 1),
                );
            }
            let _ = fs::rename(&self.path, format!("{}.1", self.path));
            let f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.path)?;
            st.f = Some(f);
            st.size = 0;
        }
        if let Some(f) = st.f.as_mut() {
            f.write_all(p)?;
            st.size += p.len() as i64;
        }
        Ok(())
    }
    pub fn close(&self) {
        let mut st = self.mu.lock().unwrap();
        st.f.take();
    }
}

/// Simple text logger (replaces Go log/slog TextHandler output enough for CLI/daemon logs).
#[derive(Clone)]
pub struct Logger {
    pub out: std::sync::Arc<Mutex<Box<dyn Write + Send>>>,
    pub level: i32, // 0 debug,1 info,2 warn,3 error
}
impl Logger {
    pub fn new(w: Box<dyn Write + Send>, level: &str) -> Logger {
        let lv = match level.to_lowercase().as_str() {
            "debug" => 0,
            "warn" => 2,
            "error" => 3,
            _ => 1,
        };
        Logger {
            out: std::sync::Arc::new(Mutex::new(w)),
            level: lv,
        }
    }
    pub fn stderr(level: &str) -> Logger {
        Logger::new(Box::new(io::stderr()), level)
    }
    pub fn log(&self, lv: i32, msg: &str, kv: &[(&str, String)]) {
        if lv < self.level {
            return;
        }
        let name = match lv {
            0 => "DEBUG",
            1 => "INFO",
            2 => "WARN",
            _ => "ERROR",
        };
        let mut line = format!(
            "time={} level={} msg={:?}",
            chrono::Utc::now().to_rfc3339(),
            name,
            redact(msg)
        );
        for (k, v) in kv {
            line.push_str(&format!(" {}={:?}", k, redact(v)));
        }
        line.push('\n');
        if let Ok(mut g) = self.out.lock() {
            let _ = g.write_all(line.as_bytes());
        }
    }
    pub fn debug(&self, msg: &str, kv: &[(&str, String)]) {
        self.log(0, msg, kv);
    }
    pub fn info(&self, msg: &str, kv: &[(&str, String)]) {
        self.log(1, msg, kv);
    }
    pub fn warn(&self, msg: &str, kv: &[(&str, String)]) {
        self.log(2, msg, kv);
    }
    pub fn error(&self, msg: &str, kv: &[(&str, String)]) {
        self.log(3, msg, kv);
    }
    pub fn info1(&self, msg: &str, k: &str, v: String) {
        self.log(1, msg, &[(k, v)]);
    }
    pub fn warn1(&self, msg: &str, k: &str, v: String) {
        self.log(2, msg, &[(k, v)]);
    }
    pub fn error1(&self, msg: &str, k: &str, v: String) {
        self.log(3, msg, &[(k, v)]);
    }
}

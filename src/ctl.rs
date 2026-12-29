//! Unix-socket control channel + single-instance lock (Go: internal/ctl).
use crate::logx::Logger;
use serde::{Deserialize, Serialize};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Req {
    pub cmd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args: Option<serde_json::Value>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Resp {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub err: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

pub type Handler = Arc<dyn Fn(&str, Option<&serde_json::Value>) -> Resp + Send + Sync>;

pub struct Server {
    path: String,
    lock: std::fs::File,
    stop: Arc<std::sync::atomic::AtomicBool>,
}

impl Server {
    pub fn close(&self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = std::fs::remove_file(&self.path);
        unsafe {
            libc::flock(self.lock.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

/// Takes the single-instance lock, removes a stale socket and listens (mode 0660).
pub fn listen(sock: &str, lock_path: &str, h: Handler, log: Logger) -> Result<Arc<Server>, String> {
    if let Some(dir) = Path::new(sock).parent() {
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    }
    let lf = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(lock_path)
        .map_err(|e| e.to_string())?;
    let r = unsafe { libc::flock(lf.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if r != 0 {
        return Err("another xemcore instance is already running (lock held)".into());
    }
    if alive(sock) {
        return Err(format!("another xemcore instance answers on {}", sock));
    }
    let _ = std::fs::remove_file(sock);
    let old = unsafe { libc::umask(0o117) };
    let ln = UnixListener::bind(sock);
    unsafe {
        libc::umask(old);
    }
    let ln = ln.map_err(|e| e.to_string())?;
    let _ = std::fs::set_permissions(sock, std::fs::Permissions::from_mode(0o660));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop2 = stop.clone();
    let log2 = log.clone();
    std::thread::spawn(move || {
        for c in ln.incoming() {
            if stop2.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            match c {
                Ok(c) => {
                    let h = h.clone();
                    let lg = log2.clone();
                    std::thread::spawn(move || serve(c, h, lg));
                }
                Err(_) => return,
            }
        }
    });
    Ok(Arc::new(Server {
        path: sock.to_string(),
        lock: lf,
        stop,
    }))
}

fn serve(c: UnixStream, h: Handler, log: Logger) {
    let _ = c.set_read_timeout(Some(Duration::from_secs(600)));
    let _ = c.set_write_timeout(Some(Duration::from_secs(600)));
    let mut w = match c.try_clone() {
        Ok(x) => x,
        Err(_) => return,
    };
    let mut r = BufReader::with_capacity(1 << 20, c);
    let mut line = String::new();
    if r.read_line(&mut line).is_err() {
        return;
    }
    let req: Req = match serde_json::from_str(&line) {
        Ok(x) => x,
        Err(_) => {
            let resp = Resp {
                ok: false,
                err: "bad request".into(),
                ..Default::default()
            };
            let b = serde_json::to_vec(&resp).unwrap_or_default();
            let _ = w.write_all(&b);
            let _ = w.write_all(b"\n");
            return;
        }
    };
    let resp = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        h(&req.cmd, req.args.as_ref())
    })) {
        Ok(r) => r,
        Err(p) => {
            let msg = if let Some(s) = p.downcast_ref::<&str>() {
                s.to_string()
            } else if let Some(s) = p.downcast_ref::<String>() {
                s.clone()
            } else {
                "panic".into()
            };
            log.log(
                3,
                "command panicked",
                &[("cmd", req.cmd.clone()), ("panic", msg.clone())],
            );
            Resp {
                ok: false,
                err: format!("internal error: {}", msg),
                ..Default::default()
            }
        }
    };
    let b = serde_json::to_vec(&resp).unwrap_or_default();
    let _ = w.write_all(&b);
    let _ = w.write_all(b"\n");
}

pub fn alive(sock: &str) -> bool {
    matches!(call(sock, "ping", None, Duration::from_secs(2)), Ok(r) if r.ok)
}

pub fn call(
    sock: &str,
    cmd: &str,
    args: Option<serde_json::Value>,
    timeout: Duration,
) -> Result<Resp, String> {
    let c = UnixStream::connect(sock).map_err(|e| e.to_string())?;
    c.set_read_timeout(Some(timeout))
        .map_err(|e| e.to_string())?;
    c.set_write_timeout(Some(timeout))
        .map_err(|e| e.to_string())?;
    let mut w = c.try_clone().map_err(|e| e.to_string())?;
    let req = Req {
        cmd: cmd.to_string(),
        args,
    };
    let b = serde_json::to_vec(&req).map_err(|e| e.to_string())?;
    w.write_all(&b).map_err(|e| e.to_string())?;
    w.write_all(b"\n").map_err(|e| e.to_string())?;
    let mut r = BufReader::with_capacity(1 << 20, c);
    let mut line = String::new();
    r.read_line(&mut line).map_err(|e| e.to_string())?;
    serde_json::from_str::<Resp>(&line).map_err(|e| e.to_string())
}

pub type _M = Mutex<()>;

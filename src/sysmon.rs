//! System monitor (Go: internal/sysmon).
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Mon {
    pub hostname: String,
    pub os: String,
    pub arch: String,
    pub cpus: i64,
    pub cpu_pct: f64,
    pub mem_total_mb: f64,
    pub mem_used_mb: f64,
    pub disk_total_gb: f64,
    pub disk_free_gb: f64,
    pub uptime_sec: i64,
    pub proc_rss_mb: f64,
    pub load1: f64,
}

pub struct Monitor {
    pub lib: String,
    last: Mutex<Mon>,
    prev: Mutex<(std::time::Instant, u64)>,
}

fn read_cpu_times() -> (u64, u64) {
    if let Ok(s) = std::fs::read_to_string("/proc/stat") {
        if let Some(l) = s.lines().next() {
            let f: Vec<&str> = l.split_whitespace().collect();
            if f.len() > 4 {
                let vals: Vec<u64> = f[1..].iter().filter_map(|x| x.parse().ok()).collect();
                let idle = vals.get(3).copied().unwrap_or(0) + vals.get(4).copied().unwrap_or(0);
                let total: u64 = vals.iter().sum();
                return (idle, total);
            }
        }
    }
    (0, 1)
}

/// Own-process CPU ticks (utime+stime from /proc/self/stat). Used to report the daemon's own CPU
/// usage instead of whole-VM /proc/stat load.
fn read_proc_ticks() -> u64 {
    if let Ok(s) = std::fs::read_to_string("/proc/self/stat") {
        if let Some(i) = s.rfind(')') {
            let f: Vec<&str> = s[i + 1..].split_whitespace().collect();
            if f.len() > 13 {
                let u: u64 = f[11].parse().unwrap_or(0);
                let k: u64 = f[12].parse().unwrap_or(0);
                return u + k;
            }
        }
    }
    0
}

fn read_mem() -> (f64, f64) {
    let (mut total, mut avail) = (0.0, 0.0);
    if let Ok(s) = std::fs::read_to_string("/proc/meminfo") {
        for l in s.lines() {
            let f: Vec<&str> = l.split_whitespace().collect();
            if f.len() >= 2 {
                let v: f64 = f[1].parse().unwrap_or(0.0);
                if f[0] == "MemTotal:" {
                    total = v / 1024.0;
                }
                if f[0] == "MemAvailable:" {
                    avail = v / 1024.0;
                }
            }
        }
    }
    (total, (total - avail).max(0.0))
}

fn read_uptime() -> i64 {
    std::fs::read_to_string("/proc/uptime")
        .ok()
        .and_then(|s| {
            s.split_whitespace()
                .next()
                .and_then(|x| x.parse::<f64>().ok())
        })
        .map(|x| x as i64)
        .unwrap_or(0)
}

fn proc_rss_mb() -> f64 {
    if let Ok(s) = std::fs::read_to_string(format!("/proc/{}/status", std::process::id())) {
        for l in s.lines() {
            if l.starts_with("VmRSS:") {
                let f: Vec<&str> = l.split_whitespace().collect();
                if f.len() >= 2 {
                    return f[1].parse::<f64>().unwrap_or(0.0) / 1024.0;
                }
            }
        }
    }
    0.0
}

fn disk_stats(path: &str) -> (f64, f64) {
    let Ok(cpath) = std::ffi::CString::new(path) else {
        return (0.0, 0.0);
    };
    unsafe {
        let mut st: libc::statvfs = std::mem::zeroed();
        if libc::statvfs(cpath.as_ptr(), &mut st) == 0 {
            let fr = st.f_frsize as f64;
            let tot = st.f_blocks as f64 * fr / 1e9;
            let free = st.f_bavail as f64 * fr / 1e9;
            return (tot, free);
        }
    }
    (0.0, 0.0)
}

impl Monitor {
    pub fn new(lib: &str) -> Arc<Monitor> {
        let hostname = std::fs::read_to_string("/etc/hostname")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        let os = std::fs::read_to_string("/etc/os-release")
            .ok()
            .and_then(|s| {
                s.lines().find(|l| l.starts_with("PRETTY_NAME=")).map(|l| {
                    l.trim_start_matches("PRETTY_NAME=")
                        .trim_matches('"')
                        .to_string()
                })
            })
            .unwrap_or_else(|| "linux".into());
        let m = Mon {
            hostname,
            os,
            arch: std::env::consts::ARCH.to_string(),
            ..Default::default()
        };
        Arc::new(Monitor {
            lib: lib.to_string(),
            last: Mutex::new(m),
            prev: Mutex::new((std::time::Instant::now(), read_proc_ticks())),
        })
    }
    pub fn refresh(&self) -> Mon {
        let mut g = self.last.lock().unwrap();
        // Daemon's OWN CPU usage (Go: Info.ProcCPUPct = delta(proc ticks)/HZ/dt*100). The whole-VM
        // /proc/stat figure is not what "cpu" in status should show.
        let ticks = read_proc_ticks();
        let pct = {
            let mut p = self.prev.lock().unwrap();
            let (t0, k0) = *p;
            let dt = t0.elapsed().as_secs_f64();
            let v = if dt > 0.0 {
                (ticks.saturating_sub(k0)) as f64 / 100.0 / dt * 100.0
            } else {
                0.0
            };
            *p = (std::time::Instant::now(), ticks);
            v
        };
        let (mt, mu) = read_mem();
        let (dt, df) = disk_stats(&self.lib);
        let load1 = std::fs::read_to_string("/proc/loadavg")
            .ok()
            .and_then(|s| {
                s.split_whitespace()
                    .next()
                    .and_then(|x| x.parse::<f64>().ok())
            })
            .unwrap_or(0.0);
        g.cpus = std::thread::available_parallelism()
            .map(|x| x.get() as i64)
            .unwrap_or(1);
        g.cpu_pct = pct;
        g.mem_total_mb = mt;
        g.mem_used_mb = mu;
        g.disk_total_gb = dt;
        g.disk_free_gb = df;
        g.uptime_sec = read_uptime();
        g.proc_rss_mb = proc_rss_mb();
        g.load1 = load1;
        g.clone()
    }
    pub fn get(&self) -> Mon {
        self.refresh()
    }
    pub fn start(self: &Arc<Monitor>) {
        let m = self.clone();
        std::thread::spawn(move || loop {
            m.refresh();
            std::thread::sleep(std::time::Duration::from_secs(2));
        });
    }
}

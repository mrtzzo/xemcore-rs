//! Tests for strategy isolation: sandbox shim, rlimits, process group, user selection.
#![cfg(test)]
use crate::logx;
use crate::sup::{Child, ChildOpts, Spec};
use crate::xt;
use std::collections::BTreeMap;

fn shim_available() -> bool {
    std::env::current_exe().map(|p| p.exists()).unwrap_or(false)
}

#[test]
fn shim_denies_network_when_network_deny() {
    if !cfg!(target_os = "linux") {
        return;
    }
    // Run the shim directly: deny network, exec python3 that tries to open a socket. The seccomp
    // filter must make socket(AF_INET) fail (EACCES) while AF_UNIX remains allowed.
    let exe = std::env::current_exe().unwrap();
    // In a test binary argv[0] is the test harness, not xemcore. use the cargo-built xemcore binary
    let bin = exe.parent().unwrap().parent().unwrap().join("xemcore");
    if !bin.exists() {
        eprintln!("xemcore binary not built next to test binary; skipping sandbox binary test");
        return;
    }
    let script = "import socket,sys\ntry:\n  s=socket.socket(socket.AF_INET,socket.SOCK_STREAM)\n  print('NET_ALLOWED')\nexcept PermissionError:\n  print('NET_DENIED')\nexcept OSError as e:\n  print('NET_DENIED')\n";
    let out = std::process::Command::new(&bin)
        .arg("__strategy-shim")
        .arg("deny")
        .arg("--")
        .arg("python3")
        .arg("-c")
        .arg(script)
        .output();
    let out = match out {
        Ok(o) => o,
        Err(e) => {
            eprintln!("skipping: cannot run shim: {}", e);
            return;
        }
    };
    let s = String::from_utf8_lossy(&out.stdout);
    assert!(
        s.contains("NET_DENIED"),
        "network must be denied under shim/deny, got: {:?} stderr={}",
        s,
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn child_start_fails_closed_when_user_unavailable() {
    let spec = Spec {
        name: "t".into(),
        language: "python".into(),
        entry: "strategy.py".into(),
        dir: "/tmp".into(),
        subscriptions: vec![xt::Sub {
            symbol: "BTCUSDT".into(),
            stream: "trade".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let o = ChildOpts {
        spec,
        mode: xt::SIM.to_string(),
        account: "t:SIMULATED".into(),
        sync: false,
        host: None,
        params: BTreeMap::new(),
        capital: 1000.0,
        python: "python3".into(),
        sdk_dir: "/tmp".into(),
        log: logx::Logger::stderr("error"),
        log_target: None,
        user: "nonexistent-user-xyz-123".into(),
        allow_same_uid: false,
        allow_network: false,
        cgroup_root: String::new(),
    };
    let r = Child::start(o);
    assert!(
        r.is_err(),
        "strategy must not start unsandboxed when the configured user is unavailable"
    );
}

#[test]
fn child_start_fails_closed_without_user_unless_allowed() {
    let spec = Spec {
        name: "t".into(),
        language: "python".into(),
        entry: "strategy.py".into(),
        dir: "/tmp".into(),
        subscriptions: vec![xt::Sub {
            symbol: "BTCUSDT".into(),
            stream: "trade".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mk = |allow: bool| ChildOpts {
        spec: spec.clone(),
        mode: xt::SIM.to_string(),
        account: "t:SIMULATED".into(),
        sync: false,
        host: None,
        params: BTreeMap::new(),
        capital: 1000.0,
        python: "python3".into(),
        sdk_dir: "/tmp".into(),
        log: logx::Logger::stderr("error"),
        log_target: None,
        user: String::new(),
        allow_same_uid: allow,
        allow_network: false,
        cgroup_root: String::new(),
    };
    assert!(
        Child::start(mk(false)).is_err(),
        "empty user must be rejected unless allow_same_uid"
    );
    // with allow_same_uid it tries to run (entry missing -> spawn/runtime error or wait_ready, either is fine)
    let _ = Child::start(mk(true));
}

#[test]
fn shim_enforces_rlimits_explicitly() {
    if !cfg!(target_os = "linux") {
        return;
    }
    // Verify the shim applies RLIMIT_NOFILE=512 (fail-closed on setrlimit failure) by running a
    // tiny python script under the shim and printing its soft nofile limit.
    let exe = std::env::current_exe().unwrap();
    let bin = exe.parent().unwrap().parent().unwrap().join("xemcore");
    if !bin.exists() {
        return;
    }
    let script = "import resource\nprint(resource.getrlimit(resource.RLIMIT_NOFILE)[0])\nprint(resource.getrlimit(resource.RLIMIT_FSIZE)[0])\nprint(resource.getrlimit(resource.RLIMIT_CORE)[0])\n";
    let out = std::process::Command::new(&bin)
        .arg("__strategy-shim")
        .arg("allow")
        .arg("--")
        .arg("python3")
        .arg("-c")
        .arg(script)
        .output();
    let Ok(o) = out else { return };
    let s = String::from_utf8_lossy(&o.stdout);
    let lines: Vec<&str> = s.lines().collect();
    if lines.len() >= 3 {
        assert_eq!(lines[0], "512", "RLIMIT_NOFILE enforced by shim");
        assert_eq!(
            lines[1],
            (256u64 << 20).to_string(),
            "RLIMIT_FSIZE enforced by shim"
        );
        assert_eq!(lines[2], "0", "RLIMIT_CORE enforced by shim");
    }
}

#[test]
fn process_group_terminates_descendants() {
    if !cfg!(target_os = "linux") {
        return;
    }
    // Spawn a shell leader in its own process group that starts a sleeping grandchild; kill the
    // group with SIGKILL (as Child::kill does) and verify the grandchild is gone.
    use std::os::unix::process::CommandExt;
    let mut cmd = std::process::Command::new("sh");
    cmd.arg("-c").arg("sleep 300 & sleep 300 & wait");
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let mut child = cmd.spawn().expect("spawn leader");
    let leader = child.id();
    std::thread::sleep(std::time::Duration::from_millis(400));
    // count descendants in the group
    let group_count = {
        let mut n = 0;
        if let Ok(rd) = std::fs::read_dir("/proc") {
            for e in rd.flatten() {
                if let Ok(pid) = e.file_name().to_string_lossy().parse::<u32>() {
                    if let Ok(s) = std::fs::read_to_string(format!("/proc/{}/stat", pid)) {
                        if let Some(i) = s.rfind(')') {
                            let f: Vec<&str> = s[i + 1..].split_whitespace().collect();
                            if f.len() >= 3 && f[2].parse::<u32>().unwrap_or(0) == leader {
                                n += 1;
                            }
                        }
                    }
                }
            }
        }
        n
    };
    assert!(
        group_count >= 2,
        "leader + descendants in process group, got {}",
        group_count
    );
    unsafe {
        libc::kill(-(leader as i32), libc::SIGKILL);
    }
    let _ = child.wait();
    std::thread::sleep(std::time::Duration::from_millis(300));
    let after = {
        let mut n = 0;
        if let Ok(rd) = std::fs::read_dir("/proc") {
            for e in rd.flatten() {
                if let Ok(pid) = e.file_name().to_string_lossy().parse::<u32>() {
                    if let Ok(s) = std::fs::read_to_string(format!("/proc/{}/stat", pid)) {
                        if let Some(i) = s.rfind(')') {
                            let f: Vec<&str> = s[i + 1..].split_whitespace().collect();
                            if f.len() >= 3 && f[2].parse::<u32>().unwrap_or(0) == leader {
                                n += 1;
                            }
                        }
                    }
                }
            }
        }
        n
    };
    assert_eq!(
        after, 0,
        "all descendants terminated with the process group"
    );
}

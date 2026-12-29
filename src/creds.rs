//! Credential profiles stored in a 0600 file, validated against Binance (Go: internal/creds).
use crate::bn;
use crate::logx;
use crate::xt;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

pub const PROFILES: [&str; 3] = ["DEMO", "SIMULATED", "REAL"];

pub fn valid_profile(p: &str) -> bool {
    PROFILES.contains(&p)
}

fn readonly_name(p: &str) -> &str {
    if p == "SIMULATED" {
        "SIMULATED_READONLY"
    } else {
        p
    }
}
fn file_key(p: &str) -> String {
    format!("{}_API_KEY", readonly_name(p))
}
fn file_secret(p: &str) -> String {
    format!("{}_API_SECRET", readonly_name(p))
}

pub struct Store {
    pub path: String,
    data: RwLock<BTreeMap<String, String>>,
}

#[derive(Clone, Debug, Default)]
pub struct Info {
    pub detail: String,
    pub identity: String,
    pub strong: bool,
    pub warnings: Vec<String>,
}

impl Store {
    pub fn load(path: &str) -> Result<Arc<Store>, String> {
        let s = Store {
            path: path.to_string(),
            data: RwLock::new(BTreeMap::new()),
        };
        let b = match std::fs::read(path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Arc::new(s)),
            Err(e) => return Err(e.to_string()),
        };
        let map: BTreeMap<String, String> = serde_json::from_slice(&b)
            .map_err(|e| format!("credentials file is corrupt: {}", e))?;
        for p in PROFILES {
            if let Some(v) = map.get(&file_key(p)) {
                logx::add_secret(v);
            }
            if let Some(v) = map.get(&file_secret(p)) {
                logx::add_secret(v);
            }
        }
        *s.data.write().unwrap() = map;
        Ok(Arc::new(s))
    }
    pub fn get(&self, p: &str) -> (String, String, bool) {
        let g = self.data.read().unwrap();
        let k = g.get(&file_key(p)).cloned().unwrap_or_default();
        let s = g.get(&file_secret(p)).cloned().unwrap_or_default();
        let ok = !k.is_empty() && !s.is_empty();
        (k, s, ok)
    }
    pub fn configured(&self, p: &str) -> bool {
        self.get(p).2
    }
    pub fn updated(&self, p: &str) -> i64 {
        self.data
            .read()
            .unwrap()
            .get(&format!("{}_UPDATED", p))
            .and_then(|s| s.parse().ok())
            .unwrap_or(0)
    }
    pub fn identity(&self, p: &str) -> String {
        self.data
            .read()
            .unwrap()
            .get(&format!("{}_IDENTITY", p))
            .cloned()
            .unwrap_or_default()
    }
    pub fn set(&self, p: &str, key: &str, secret: &str, identity: &str) -> Result<(), String> {
        let mut next = self.data.read().unwrap().clone();
        next.insert(file_key(p), key.to_string());
        next.insert(file_secret(p), secret.to_string());
        next.insert(format!("{}_UPDATED", p), xt::now_ms().to_string());
        next.insert(format!("{}_IDENTITY", p), identity.to_string());
        let b = serde_json::to_vec_pretty(&next).map_err(|e| e.to_string())?;
        let dir = std::path::Path::new(&self.path)
            .parent()
            .map(|x| x.to_path_buf())
            .unwrap_or_else(|| std::path::PathBuf::from("."));
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let tmp = dir.join(format!(".cred-{}", std::process::id()));
        {
            use std::io::Write;
            use std::os::unix::fs::OpenOptionsExt;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)
                .map_err(|e| e.to_string())?;
            f.write_all(&b).map_err(|e| e.to_string())?;
            f.sync_all().map_err(|e| e.to_string())?;
        }
        if let Err(e) = std::fs::rename(&tmp, &self.path) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e.to_string());
        }
        if let Ok(d) = std::fs::File::open(&dir) {
            let _ = d.sync_all();
        }
        chown_to_service(&self.path);
        *self.data.write().unwrap() = next;
        logx::add_secret(key);
        logx::add_secret(secret);
        Ok(())
    }
    /// Remove one credential profile from the 0600 store. Returns true when something was removed.
    pub fn remove(&self, p: &str) -> Result<bool, String> {
        if !valid_profile(p) {
            return Err(format!("unknown profile {:?}", p));
        }
        let mut next = self.data.read().unwrap().clone();
        let mut changed = false;
        for k in [
            file_key(p),
            file_secret(p),
            format!("{}_UPDATED", p),
            format!("{}_IDENTITY", p),
        ] {
            if next.remove(&k).is_some() {
                changed = true;
            }
        }
        if !changed {
            return Ok(false);
        }
        let b = serde_json::to_vec_pretty(&next).map_err(|e| e.to_string())?;
        let dir = std::path::Path::new(&self.path)
            .parent()
            .map(|x| x.to_path_buf())
            .unwrap_or_else(|| std::path::PathBuf::from("."));
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let tmp = dir.join(format!(".cred-remove-{}", std::process::id()));
        {
            use std::io::Write;
            use std::os::unix::fs::OpenOptionsExt;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)
                .map_err(|e| e.to_string())?;
            f.write_all(&b).map_err(|e| e.to_string())?;
            f.sync_all().map_err(|e| e.to_string())?;
        }
        if let Err(e) = std::fs::rename(&tmp, &self.path) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e.to_string());
        }
        if let Ok(d) = std::fs::File::open(&dir) {
            let _ = d.sync_all();
        }
        chown_to_service(&self.path);
        *self.data.write().unwrap() = next;
        Ok(true)
    }
}

fn chown_to_service(path: &str) {
    if unsafe { libc::geteuid() } != 0 {
        return;
    }
    let Ok(cpath) = std::ffi::CString::new(path) else {
        return;
    };
    let Ok(cname) = std::ffi::CString::new("xemcore") else {
        return;
    };
    unsafe {
        let pw = libc::getpwnam(cname.as_ptr());
        if pw.is_null() {
            return;
        }
        let _ = libc::chown(cpath.as_ptr(), (*pw).pw_uid, (*pw).pw_gid);
    }
}

fn env_for(p: &str) -> bn::Env {
    if p == "DEMO" {
        bn::demo()
    } else {
        bn::mainnet()
    }
}

fn fingerprint(key: &str) -> String {
    let mut h = Sha256::new();
    h.update(key.as_bytes());
    format!("key:{}", hex::encode(&h.finalize()[..6]))
}

pub async fn validate(profile: &str, key: &str, secret: &str) -> Result<Info, String> {
    validate_with(env_for(profile), bn::SAPI_BASE, profile, key, secret).await
}

pub async fn validate_with(
    env: bn::Env,
    sapi: &str,
    profile: &str,
    key: &str,
    secret: &str,
) -> Result<Info, String> {
    if !valid_profile(profile) {
        return Err(format!("unknown profile {:?}", profile));
    }
    if key.is_empty() || secret.is_empty() {
        return Err("empty key or secret".into());
    }
    let mut c = bn::Client::new(env.clone(), key, secret);
    c.sapi = sapi.to_string();
    if let Err(e) = c.sync_time().await {
        return Err(format!("time sync: {}", e));
    }
    let (can_trade, wallet) = c
        .futures_account()
        .await
        .map_err(|e| format!("futures account check failed: {}", e))?;
    if profile != "SIMULATED" && !can_trade {
        return Err("key/account cannot trade futures (enable Futures trading permission)".into());
    }
    let mut info = Info {
        detail: format!("futures wallet={:.2} USDT", wallet),
        identity: fingerprint(key),
        strong: false,
        warnings: Vec::new(),
    };
    if env.name == "mainnet" {
        let r = c
            .api_restrictions()
            .await
            .map_err(|e| format!("cannot verify key permissions (apiRestrictions): {}", e))?;
        let flag = |k: &str| r.get(k).and_then(|v| v.as_bool()).unwrap_or(false);
        if flag("enableWithdrawals")
            || flag("enableInternalTransfer")
            || flag("permitsUniversalTransfer")
        {
            return Err("key has withdrawal/transfer permission; xemcore refuses such keys".into());
        }
        match profile {
            "SIMULATED" => {
                if flag("enableFutures")
                    || flag("enableSpotAndMarginTrading")
                    || flag("enableMargin")
                {
                    return Err(
                        "SIMULATED key must be read-only (disable trading permissions)".into(),
                    );
                }
                if !flag("enableReading") {
                    return Err("SIMULATED key needs 'Enable Reading'".into());
                }
            }
            "REAL" => {
                if !flag("enableFutures") {
                    return Err("REAL key needs 'Enable Futures'".into());
                }
                if flag("enableSpotAndMarginTrading") || flag("enableMargin") {
                    info.warnings.push(
                        "key also allows spot/margin trading (least privilege: disable it)".into(),
                    );
                }
            }
            _ => {}
        }
        if !flag("ipRestrict") {
            info.warnings.push("key has NO IP restriction (restrict it to this server's IP in the Binance API settings)".into());
        }
        let uid_res = c.spot_uid().await;
        match uid_res {
            Ok(uid) if !uid.is_empty() => {
                info.identity = format!("uid:{}", uid);
                info.strong = true;
            }
            Ok(_) if profile == "REAL" => {
                return Err("cannot determine the exchange account identity (empty uid); enable 'Enable Reading' on the key. REAL rotation without a provable account identity is refused".into());
            }
            Ok(_) => {
                info.warnings.push(
                    "account identity could not be read; falling back to a key fingerprint".into(),
                );
            }
            Err(e) => {
                if profile == "REAL" {
                    return Err(format!(
                        "cannot determine the exchange account identity ({}); enable 'Enable Reading' on the key. REAL rotation without a provable account identity is refused",
                        e
                    ));
                }
                info.warnings.push(
                    "account identity could not be read; falling back to a key fingerprint".into(),
                );
            }
        }
    }
    Ok(info)
}

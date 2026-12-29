//! Disk-first backtest storage (Go: internal/store/btstore.go).
use super::*;
use crate::xt;
use rusqlite::{params, OptionalExtension};

pub const BT_ACTIVE_SQL: &str = "status IN ('queued','running','paused')";
pub const BT_COLS: &str = "id,strategy,tf,status,started,ended,from_ms,to_ms,progress,events,clock,err,ctl,pid,hb,trades,net_pnl,roi,win_rate,profit_factor,max_dd_pct,cfg,warnings,summary";

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct BTJob {
    pub id: String,
    pub strategy: String,
    pub tf: String,
    pub status: String,
    pub err: String,
    pub ctl: String,
    pub started: i64,
    pub ended: i64,
    pub from: i64,
    pub to: i64,
    pub events: i64,
    pub clock: i64,
    pub pid: i64,
    pub hb: i64,
    pub progress: f64,
    pub trades: i64,
    pub net_pnl: Option<f64>,
    pub roi: Option<f64>,
    pub win_rate: Option<f64>,
    pub profit_factor: Option<f64>,
    pub max_dd_pct: Option<f64>,
    pub cfg: serde_json::Value,
    pub warnings: serde_json::Value,
    pub summary: Option<serde_json::Value>,
}

#[derive(Clone, Debug, Default)]
pub struct BTResult {
    pub status: String,
    pub err: String,
    pub ended: i64,
    pub progress: f64,
    pub events: i64,
    pub clock: i64,
    pub warnings: serde_json::Value,
    pub summary: Option<serde_json::Value>,
    pub trades: i64,
    pub net_pnl: f64,
    pub roi: f64,
    pub win_rate: f64,
    pub profit_factor: f64,
    pub max_dd_pct: f64,
}

#[derive(Clone, Debug, Default)]
pub struct BTQuery {
    pub status: String,
    pub strategy: String,
    pub search: String,
    pub active: bool,
    pub sort: String,
    pub desc: bool,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Clone, Debug, Default)]
pub struct BTTradeQuery {
    pub symbol: String,
    pub side: String,
    pub sort: String,
    pub desc: bool,
    pub limit: i64,
    pub offset: i64,
}

fn raw_json(s: &str) -> serde_json::Value {
    serde_json::from_str(s).unwrap_or(serde_json::Value::Null)
}

fn scan_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<BTJob> {
    Ok(BTJob {
        id: r.get(0)?,
        strategy: r.get(1)?,
        tf: r.get(2)?,
        status: r.get(3)?,
        started: r.get(4)?,
        ended: r.get(5)?,
        from: r.get(6)?,
        to: r.get(7)?,
        progress: r.get(8)?,
        events: r.get(9)?,
        clock: r.get(10)?,
        err: r.get(11)?,
        ctl: r.get(12)?,
        pid: r.get(13)?,
        hb: r.get(14)?,
        trades: r.get(15)?,
        net_pnl: r.get(16)?,
        roi: r.get(17)?,
        win_rate: r.get(18)?,
        profit_factor: r.get(19)?,
        max_dd_pct: r.get(20)?,
        cfg: raw_json(&r.get::<_, String>(21)?),
        warnings: raw_json(&r.get::<_, String>(22)?),
        summary: r.get::<_, Option<String>>(23)?.map(|s| raw_json(&s)),
    })
}

fn nz_cfg(v: &serde_json::Value) -> String {
    if v.is_null() {
        "{}".into()
    } else {
        v.to_string()
    }
}
fn nz_warn(v: &serde_json::Value) -> String {
    if v.is_null() {
        "[]".into()
    } else {
        v.to_string()
    }
}

fn esc_like(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn bt_sort_col(s: &str) -> Option<&'static str> {
    Some(match s {
        "started" => "started",
        "ended" => "ended",
        "net_pnl" => "net_pnl",
        "roi" => "roi",
        "win_rate" => "win_rate",
        "profit_factor" => "profit_factor",
        "max_dd_pct" => "max_dd_pct",
        "trades" => "trades",
        "strategy" => "strategy",
        "status" => "status",
        "progress" => "progress",
        "id" => "id",
        _ => return None,
    })
}
fn bt_trade_sort_col(s: &str) -> Option<&'static str> {
    Some(match s {
        "seq" => "seq",
        "closed" => "closed",
        "net" => "net",
        "symbol" => "symbol",
        _ => return None,
    })
}

fn clamp_page(limit: i64, offset: i64, def: i64, max: i64) -> (i64, i64) {
    let limit = if limit <= 0 { def } else { limit.min(max) };
    let offset = offset.clamp(0, 10_000_000);
    (limit, offset)
}

fn dirstr(desc: bool) -> &'static str {
    if desc {
        "DESC"
    } else {
        "ASC"
    }
}

impl Store {
    pub fn bt_insert(&self, j: &BTJob) -> SResult<()> {
        let c = self.db.lock().unwrap();
        c.execute(
            "INSERT INTO bt_jobs(id,strategy,tf,status,started,ended,from_ms,to_ms,progress,events,clock,err,ctl,pid,hb,trades,cfg,warnings) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18)",
            params![
                j.id, j.strategy, j.tf, j.status, j.started, j.ended, j.from, j.to, j.progress, j.events, j.clock,
                j.err, j.ctl, j.pid, j.hb, j.trades, nz_cfg(&j.cfg), nz_warn(&j.warnings)
            ],
        )
        .map(|_| ())
        .map_err(map_err)
    }
    pub fn bt_progress(
        &self,
        id: &str,
        status: &str,
        progress: f64,
        events: i64,
        clock: i64,
        hb: i64,
        warnings: &serde_json::Value,
    ) -> SResult<()> {
        let c = self.db.lock().unwrap();
        c.execute(
            &format!("UPDATE bt_jobs SET status=?1,progress=?2,events=?3,clock=?4,hb=?5,warnings=?6 WHERE id=?7 AND {}", BT_ACTIVE_SQL),
            params![status, progress, events, clock, hb, nz_warn(warnings), id],
        )
        .map(|_| ())
        .map_err(map_err)
    }
    pub fn bt_set_pid(&self, id: &str, pid: i64) -> SResult<()> {
        let c = self.db.lock().unwrap();
        c.execute(
            &format!(
                "UPDATE bt_jobs SET pid=?1 WHERE id=?2 AND {}",
                BT_ACTIVE_SQL
            ),
            params![pid, id],
        )
        .map(|_| ())
        .map_err(map_err)
    }
    pub fn bt_set_ctl(&self, id: &str, ctl: &str) -> SResult<()> {
        let c = self.db.lock().unwrap();
        c.execute(
            &format!(
                "UPDATE bt_jobs SET ctl=?1 WHERE id=?2 AND {}",
                BT_ACTIVE_SQL
            ),
            params![ctl, id],
        )
        .map(|_| ())
        .map_err(map_err)
    }
    pub fn bt_ctl(&self, id: &str) -> String {
        let c = self.db.lock().unwrap();
        c.query_row("SELECT ctl FROM bt_jobs WHERE id=?1", params![id], |r| {
            r.get::<_, String>(0)
        })
        .optional()
        .ok()
        .flatten()
        .unwrap_or_default()
    }
    pub fn bt_put_trades(&self, id: &str, trades: &[xt::Trade], chunk: usize) -> SResult<()> {
        let chunk = if chunk < 1 { 1000 } else { chunk };
        let mut off = 0;
        while off < trades.len() {
            let end = (off + chunk).min(trades.len());
            {
                let mut c = self.db.lock().unwrap();
                let tx = c.transaction().map_err(map_err)?;
                {
                    let mut st = tx.prepare("INSERT OR REPLACE INTO bt_trades(job,seq,symbol,side,closed,net,j) VALUES(?1,?2,?3,?4,?5,?6,?7)").map_err(map_err)?;
                    for i in off..end {
                        let t = &trades[i];
                        let b = serde_json::to_string(t).map_err(map_err)?;
                        st.execute(params![id, i as i64, t.symbol, t.side, t.closed, t.net, b])
                            .map_err(map_err)?;
                    }
                }
                tx.commit().map_err(map_err)?;
            }
            off = end;
            if off < trades.len() {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        Ok(())
    }
    pub fn bt_put_curve(&self, id: &str, curve: &serde_json::Value) -> SResult<()> {
        if curve.is_null() {
            return Ok(());
        }
        let c = self.db.lock().unwrap();
        c.execute(
            "INSERT OR REPLACE INTO bt_curve(job,j) VALUES(?1,?2)",
            params![id, curve.to_string()],
        )
        .map(|_| ())
        .map_err(map_err)
    }
    pub fn bt_finish(&self, id: &str, r: &BTResult) -> SResult<()> {
        let c = self.db.lock().unwrap();
        let has_sum = r.summary.is_some();
        let (net, roi, win, pf, dd, sum): (
            Option<f64>,
            Option<f64>,
            Option<f64>,
            Option<f64>,
            Option<f64>,
            Option<String>,
        ) = if has_sum {
            (
                Some(r.net_pnl),
                Some(r.roi),
                Some(r.win_rate),
                Some(r.profit_factor),
                Some(r.max_dd_pct),
                r.summary.as_ref().map(|s| s.to_string()),
            )
        } else {
            (None, None, None, None, None, None)
        };
        let n = c
            .execute(
                "UPDATE bt_jobs SET status=?1,err=?2,ended=?3,progress=?4,events=?5,clock=?6,ctl='',pid=0,warnings=?7,trades=?8,net_pnl=?9,roi=?10,win_rate=?11,profit_factor=?12,max_dd_pct=?13,summary=?14 WHERE id=?15",
                params![r.status, r.err, r.ended, r.progress, r.events, r.clock, nz_warn(&r.warnings), r.trades, net, roi, win, pf, dd, sum, id],
            )
            .map_err(map_err)?;
        if n == 0 {
            return Err(format!("backtest {} not found", id));
        }
        let _ = c.execute_batch("PRAGMA wal_checkpoint(PASSIVE)");
        Ok(())
    }
    pub fn bt_mark_orphans(&self, now: i64) -> SResult<i64> {
        let c = self.db.lock().unwrap();
        let mut ids = Vec::new();
        {
            let mut st = c
                .prepare(&format!("SELECT id FROM bt_jobs WHERE {}", BT_ACTIVE_SQL))
                .map_err(map_err)?;
            let mut rows = st.query([]).map_err(map_err)?;
            while let Some(r) = rows.next().map_err(map_err)? {
                if let Ok(id) = r.get::<_, String>(0) {
                    ids.push(id);
                }
            }
        }
        for id in &ids {
            let _ = c.execute(
                &format!("UPDATE bt_jobs SET status='failed',err='daemon restarted while running',ended=?1,ctl='',pid=0 WHERE id=?2 AND {}", BT_ACTIVE_SQL),
                params![now, id],
            );
            let _ = c.execute("DELETE FROM bt_trades WHERE job=?1", params![id]);
            let _ = c.execute("DELETE FROM bt_curve WHERE job=?1", params![id]);
        }
        Ok(ids.len() as i64)
    }
    pub fn bt_delete(&self, id: &str) -> SResult<()> {
        self.check_writes()?;
        let mut c = self.db.lock().unwrap();
        let tx = c.transaction().map_err(map_err)?;
        let status: Option<String> = tx
            .query_row(
                "SELECT status FROM bt_jobs WHERE id=?1",
                params![id],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_err)?;
        if let Some(st) = status {
            if matches!(st.as_str(), "queued" | "running" | "paused") {
                return Err(format!(
                    "backtest {} is still {}; cancel it before deleting",
                    id, st
                ));
            }
            tx.execute("DELETE FROM bt_trades WHERE job=?1", params![id])
                .map_err(map_err)?;
            tx.execute("DELETE FROM bt_curve WHERE job=?1", params![id])
                .map_err(map_err)?;
            tx.execute("DELETE FROM bt_jobs WHERE id=?1", params![id])
                .map_err(map_err)?;
            tx.execute(
                "DELETE FROM blobs WHERE tbl='backtests' AND id=?1",
                params![id],
            )
            .map_err(map_err)?;
            tx.commit().map_err(map_err)?;
            let _ = c.execute_batch("PRAGMA wal_checkpoint(PASSIVE)");
            return Ok(());
        }
        // Legacy backtest rows that have not been migrated yet can also be deleted directly.
        let legacy = tx
            .execute(
                "DELETE FROM blobs WHERE tbl='backtests' AND id=?1",
                params![id],
            )
            .map_err(map_err)?;
        if legacy == 0 {
            return Err(format!("backtest {} not found", id));
        }
        tx.commit().map_err(map_err)?;
        let _ = c.execute_batch("PRAGMA wal_checkpoint(PASSIVE)");
        Ok(())
    }

    /// Deletes all backtest jobs/results and legacy backtest blobs. Refuses while any job is
    /// active so a running worker cannot race the deletion. Returns
    /// (jobs_deleted, trades_deleted, curves_deleted, legacy_deleted).
    pub fn bt_clear(&self) -> SResult<(i64, i64, i64, i64)> {
        self.check_writes()?;
        let mut c = self.db.lock().unwrap();
        let tx = c.transaction().map_err(map_err)?;
        let active: i64 = tx
            .query_row(
                &format!("SELECT count(*) FROM bt_jobs WHERE {}", BT_ACTIVE_SQL),
                [],
                |r| r.get(0),
            )
            .map_err(map_err)?;
        if active > 0 {
            return Err(format!(
                "cannot clear backtests while {} job(s) are still queued, running, or paused; cancel them first: xemcore backtest cancel <id>",
                active
            ));
        }
        let trades = tx
            .execute("DELETE FROM bt_trades", [])
            .map_err(map_err)? as i64;
        let curves = tx
            .execute("DELETE FROM bt_curve", [])
            .map_err(map_err)? as i64;
        let jobs = tx.execute("DELETE FROM bt_jobs", []).map_err(map_err)? as i64;
        let legacy = tx
            .execute("DELETE FROM blobs WHERE tbl='backtests'", [])
            .map_err(map_err)? as i64;
        tx.commit().map_err(map_err)?;
        let _ = c.execute_batch("PRAGMA wal_checkpoint(PASSIVE)");
        Ok((jobs, trades, curves, legacy))
    }

    pub fn bt_list(&self, q: &BTQuery) -> SResult<(Vec<BTJob>, i64)> {
        let mut w: Vec<String> = Vec::new();
        let mut a: Vec<rusqlite::types::Value> = Vec::new();
        if q.active {
            w.push(BT_ACTIVE_SQL.to_string());
        }
        if !q.status.is_empty() {
            w.push("status=?".into());
            a.push(q.status.clone().into());
        }
        if !q.strategy.is_empty() {
            w.push("strategy=?".into());
            a.push(q.strategy.clone().into());
        }
        if !q.search.is_empty() {
            let p = format!("%{}%", esc_like(&q.search));
            w.push("(id LIKE ? ESCAPE '\\' OR strategy LIKE ? ESCAPE '\\')".into());
            a.push(p.clone().into());
            a.push(p.into());
        }
        let where_sql = if w.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", w.join(" AND "))
        };
        let mut col = "started";
        let mut desc = true;
        if !q.sort.is_empty() {
            match bt_sort_col(&q.sort) {
                Some(c) => {
                    col = c;
                    desc = q.desc;
                }
                None => {
                    return Err(format!(
                        "{}: unknown sort column {:?}",
                        ERR_BAD_QUERY, q.sort
                    ))
                }
            }
        }
        let (limit, offset) = clamp_page(q.limit, q.offset, 50, 500);
        let c = self.rdb();
        let total: i64 = c
            .query_row(
                &format!("SELECT count(*) FROM bt_jobs{}", where_sql),
                rusqlite::params_from_iter(a.iter()),
                |r| r.get(0),
            )
            .map_err(map_err)?;
        let mut qa = a.clone();
        qa.push(limit.into());
        qa.push(offset.into());
        let sql = format!(
            "SELECT {} FROM bt_jobs{} ORDER BY {} {}, id {} LIMIT ? OFFSET ?",
            BT_COLS,
            where_sql,
            col,
            dirstr(desc),
            dirstr(desc)
        );
        let mut st = c.prepare(&sql).map_err(map_err)?;
        let mut rows = st
            .query(rusqlite::params_from_iter(qa.iter()))
            .map_err(map_err)?;
        let mut out = Vec::new();
        while let Some(r) = rows.next().map_err(map_err)? {
            out.push(scan_row(r).map_err(map_err)?);
        }
        Ok((out, total))
    }

    pub fn bt_get(
        &self,
        id: &str,
        with_summary: bool,
    ) -> SResult<Option<(BTJob, Option<serde_json::Value>)>> {
        let c = self.db.lock().unwrap();
        let sql = format!("SELECT {} FROM bt_jobs WHERE id=?1", BT_COLS);
        let res = c
            .query_row(&sql, params![id], |r| scan_row(r))
            .optional()
            .map_err(map_err)?;
        Ok(res.map(|j| {
            let sum = if with_summary {
                j.summary.clone()
            } else {
                None
            };
            (j, sum)
        }))
    }

    pub fn bt_trades(&self, id: &str, q: &BTTradeQuery) -> SResult<(Vec<String>, i64)> {
        let mut w = vec!["job=?".to_string()];
        let mut a: Vec<rusqlite::types::Value> = vec![id.to_string().into()];
        if !q.symbol.is_empty() {
            w.push("symbol=?".into());
            a.push(q.symbol.to_uppercase().into());
        }
        if !q.side.is_empty() {
            w.push("side=?".into());
            a.push(q.side.to_uppercase().into());
        }
        let mut col = "seq";
        let mut desc = false;
        if !q.sort.is_empty() {
            match bt_trade_sort_col(&q.sort) {
                Some(c) => {
                    col = c;
                    desc = q.desc;
                }
                None => {
                    return Err(format!(
                        "{}: unknown sort column {:?}",
                        ERR_BAD_QUERY, q.sort
                    ))
                }
            }
        }
        let (limit, offset) = clamp_page(q.limit, q.offset, 100, 1000);
        let where_sql = format!(" WHERE {}", w.join(" AND "));
        let c = self.rdb();
        let total: i64 = c
            .query_row(
                &format!("SELECT count(*) FROM bt_trades{}", where_sql),
                rusqlite::params_from_iter(a.iter()),
                |r| r.get(0),
            )
            .map_err(map_err)?;
        let mut qa = a.clone();
        qa.push(limit.into());
        qa.push(offset.into());
        let sql = format!(
            "SELECT j FROM bt_trades{} ORDER BY {} {}, seq {} LIMIT ? OFFSET ?",
            where_sql,
            col,
            dirstr(desc),
            dirstr(desc)
        );
        let mut st = c.prepare(&sql).map_err(map_err)?;
        let mut rows = st
            .query(rusqlite::params_from_iter(qa.iter()))
            .map_err(map_err)?;
        let mut out = Vec::new();
        while let Some(r) = rows.next().map_err(map_err)? {
            out.push(r.get::<_, String>(0).map_err(map_err)?);
        }
        Ok((out, total))
    }

    pub fn bt_each_trade<F: FnMut(&str) -> SResult<()>>(&self, id: &str, mut f: F) -> SResult<()> {
        let c = self.rdb();
        let mut st = c
            .prepare("SELECT j FROM bt_trades WHERE job=?1 ORDER BY seq")
            .map_err(map_err)?;
        let mut rows = st.query(params![id]).map_err(map_err)?;
        while let Some(r) = rows.next().map_err(map_err)? {
            let j: String = r.get(0).map_err(map_err)?;
            f(&j)?;
        }
        Ok(())
    }

    pub fn bt_curve(&self, id: &str) -> SResult<Option<serde_json::Value>> {
        let c = self.rdb();
        let j: Option<String> = c
            .query_row("SELECT j FROM bt_curve WHERE job=?1", params![id], |r| {
                r.get(0)
            })
            .optional()
            .map_err(map_err)?;
        Ok(j.map(|s| raw_json(&s)))
    }
}

pub fn open_worker(path: &str) -> SResult<Store> {
    let s = open_raw(path)?;
    let v: usize = s
        .kv_get("meta", "schema_version")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if v != MIGRATIONS.len() {
        return Err(format!(
            "database schema v{} does not match this binary (v{})",
            v,
            MIGRATIONS.len()
        ));
    }
    Ok(s)
}

// ======== legacy backtests migration ========

#[derive(Default, serde::Deserialize)]
struct LegacyJob {
    #[serde(default)]
    id: String,
    #[serde(default)]
    cfg: serde_json::Value,
    #[serde(default)]
    status: String,
    #[serde(rename = "progress_pct", default)]
    progress: f64,
    #[serde(default)]
    error: String,
    #[serde(default)]
    started: i64,
    #[serde(default)]
    ended: i64,
    #[serde(default)]
    events: i64,
    #[serde(default)]
    clock: i64,
    #[serde(default)]
    warnings: Option<serde_json::Value>,
    #[serde(default)]
    report: Option<serde_json::Value>,
}

impl Store {
    pub fn migrate_legacy_backtests(
        &self,
        batch: usize,
        pause: Duration,
    ) -> (usize, usize, SResult<()>) {
        let batch = if batch < 1 { 10 } else { batch };
        let mut moved = 0;
        let mut skipped = 0;
        let mut last = String::new();
        loop {
            let ids: Vec<String> = {
                let c = self.db.lock().unwrap();
                let mut st = c
                    .prepare(
                        "SELECT id FROM blobs WHERE tbl='backtests' AND id>?1 ORDER BY id LIMIT ?2",
                    )
                    .map_err(map_err)
                    .unwrap();
                let rows = st
                    .query_map(params![last, batch as i64], |r| r.get::<_, String>(0))
                    .unwrap();
                rows.filter_map(|x| x.ok())
                    .filter(|id| id != &last)
                    .collect()
            };
            if ids.is_empty() {
                return (moved, skipped, Ok(()));
            }
            for id in ids {
                last = id.clone();
                match self.migrate_legacy_one(&id) {
                    Ok(()) => moved += 1,
                    Err(_) => skipped += 1,
                }
            }
            if !pause.is_zero() {
                std::thread::sleep(pause);
            }
        }
    }

    pub fn migrate_legacy_one(&self, id: &str) -> SResult<()> {
        let raw = {
            let c = self.db.lock().unwrap();
            c.query_row(
                "SELECT j FROM blobs WHERE tbl='backtests' AND id=?1",
                params![id],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map_err(map_err)?
            .ok_or_else(|| format!("unreadable legacy backtest {}", id))?
        };
        let lj: LegacyJob =
            serde_json::from_str(&raw).map_err(|_| format!("unreadable legacy backtest {}", id))?;
        if lj.id.is_empty() {
            return Err(format!("unreadable legacy backtest {}", id));
        }
        let gs = |k: &str| {
            lj.cfg
                .get(k)
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string()
        };
        let gi = |k: &str| lj.cfg.get(k).and_then(|v| v.as_i64()).unwrap_or(0);
        let strategy = gs("strategy");
        let tf = gs("timeframe");
        let from = gi("from");
        let to = gi("to");
        let (status, err_msg) = match lj.status.as_str() {
            "running" | "queued" | "paused" => (
                "failed".to_string(),
                "daemon restarted while running".to_string(),
            ),
            _ => (lj.status.clone(), lj.error.clone()),
        };
        let mut tl: Vec<serde_json::Value> = Vec::new();
        let mut curve: Option<serde_json::Value> = None;
        let mut summary: Option<serde_json::Value> = None;
        let mut met_net = 0.0;
        let mut met_roi = 0.0;
        let mut met_win = 0.0;
        let mut met_pf = 0.0;
        let mut met_dd = 0.0;
        let mut met_trades = 0i64;
        let has_report = match &lj.report {
            Some(v) if !v.is_null() => true,
            _ => false,
        };
        if has_report {
            let rep = lj.report.clone().unwrap();
            let mut m = rep.as_object().cloned().ok_or("report not an object")?;
            if let Some(v) = m.remove("trade_list") {
                tl = serde_json::from_value(v).map_err(map_err)?;
            }
            curve = m.remove("equity_curve");
            let s = serde_json::Value::Object(m);
            let gf = |k: &str| s.get(k).and_then(|v| v.as_f64()).unwrap_or(0.0);
            met_net = gf("net_pnl");
            met_roi = gf("roi_pct");
            met_win = gf("win_rate_pct");
            met_pf = gf("profit_factor");
            met_dd = gf("max_drawdown_pct");
            met_trades = s.get("trades").and_then(|v| v.as_i64()).unwrap_or(0);
            summary = Some(s);
        }
        let mut c = self.db.lock().unwrap();
        let tx = c.transaction().map_err(map_err)?;
        let cfg_s = if lj.cfg.is_null() {
            "{}".to_string()
        } else {
            lj.cfg.to_string()
        };
        let warn_s = match &lj.warnings {
            Some(v) if !v.is_null() => v.to_string(),
            _ => "[]".to_string(),
        };
        let (net, roi, win, pf, dd, sum_s) = if has_report {
            (
                Some(met_net),
                Some(met_roi),
                Some(met_win),
                Some(met_pf),
                Some(met_dd),
                summary.as_ref().map(|s| s.to_string()),
            )
        } else {
            (None, None, None, None, None, None)
        };
        tx.execute(
            "INSERT OR IGNORE INTO bt_jobs(id,strategy,tf,status,started,ended,from_ms,to_ms,progress,events,clock,err,trades,net_pnl,roi,win_rate,profit_factor,max_dd_pct,cfg,warnings,summary) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21)",
            params![
                lj.id, strategy, tf, status, lj.started, lj.ended, from, to, lj.progress, lj.events, lj.clock, err_msg,
                met_trades, net, roi, win, pf, dd, cfg_s, warn_s, sum_s
            ],
        )
        .map_err(map_err)?;
        if !tl.is_empty() {
            let mut st = tx.prepare("INSERT OR REPLACE INTO bt_trades(job,seq,symbol,side,closed,net,j) VALUES(?1,?2,?3,?4,?5,?6,?7)").map_err(map_err)?;
            for (i, t) in tl.iter().enumerate() {
                let symbol = t
                    .get("symbol")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let side = t
                    .get("side")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let closed = t.get("closed").and_then(|v| v.as_i64()).unwrap_or(0);
                let net = t.get("net").and_then(|v| v.as_f64()).unwrap_or(0.0);
                st.execute(params![
                    lj.id,
                    i as i64,
                    symbol,
                    side,
                    closed,
                    net,
                    t.to_string()
                ])
                .map_err(map_err)?;
            }
        }
        if let Some(cv) = &curve {
            if !cv.is_null() {
                tx.execute(
                    "INSERT OR REPLACE INTO bt_curve(job,j) VALUES(?1,?2)",
                    params![lj.id, cv.to_string()],
                )
                .map_err(map_err)?;
            }
        }
        let n: i64 = tx
            .query_row(
                "SELECT count(*) FROM bt_trades WHERE job=?1",
                params![lj.id],
                |r| r.get(0),
            )
            .map_err(map_err)?;
        if n != tl.len() as i64 {
            return Err(format!(
                "legacy {}: copied {} of {} trades",
                id,
                n,
                tl.len()
            ));
        }
        tx.execute(
            "DELETE FROM blobs WHERE tbl='backtests' AND id=?1",
            params![id],
        )
        .map_err(map_err)?;
        tx.commit().map_err(map_err)
    }
}

impl Store {
    pub fn legacy_backtest_count(&self) -> i64 {
        let c = self.db.lock().unwrap();
        c.query_row(
            "SELECT count(*) FROM blobs WHERE tbl='backtests'",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0)
    }
    pub fn bt_delete_trades(&self, id: &str) {
        let c = self.db.lock().unwrap();
        let _ = c.execute("DELETE FROM bt_trades WHERE job=?1", params![id]);
        let _ = c.execute("DELETE FROM bt_curve WHERE job=?1", params![id]);
    }
}

//! SQLite store (Go: internal/store). Uses rusqlite with the bundled SQLite.
use crate::xt;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub static MIGRATIONS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS kv(scope TEXT NOT NULL, k TEXT NOT NULL, v TEXT NOT NULL, PRIMARY KEY(scope,k))",
    "CREATE TABLE IF NOT EXISTS blobs(tbl TEXT NOT NULL, id TEXT NOT NULL, session TEXT NOT NULL DEFAULT '', j TEXT NOT NULL, updated INTEGER NOT NULL, PRIMARY KEY(tbl,id))",
    "CREATE INDEX IF NOT EXISTS blobs_sess ON blobs(tbl,session)",
    "CREATE TABLE IF NOT EXISTS trades(id TEXT PRIMARY KEY, acct TEXT NOT NULL, closed INTEGER NOT NULL, j TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS trades_acct ON trades(acct, closed)",
    "CREATE TABLE IF NOT EXISTS klines(sym TEXT NOT NULL, iv TEXT NOT NULL, t INTEGER NOT NULL, o REAL, h REAL, l REAL, c REAL, v REAL, PRIMARY KEY(sym,iv,t)) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS equity(acct TEXT NOT NULL, t INTEGER NOT NULL, eq REAL NOT NULL, PRIMARY KEY(acct,t)) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS bt_jobs(id TEXT PRIMARY KEY, strategy TEXT NOT NULL, tf TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, started INTEGER NOT NULL, ended INTEGER NOT NULL DEFAULT 0, from_ms INTEGER NOT NULL DEFAULT 0, to_ms INTEGER NOT NULL DEFAULT 0, progress REAL NOT NULL DEFAULT 0, events INTEGER NOT NULL DEFAULT 0, clock INTEGER NOT NULL DEFAULT 0, err TEXT NOT NULL DEFAULT '', ctl TEXT NOT NULL DEFAULT '', pid INTEGER NOT NULL DEFAULT 0, hb INTEGER NOT NULL DEFAULT 0, trades INTEGER NOT NULL DEFAULT 0, net_pnl REAL, roi REAL, win_rate REAL, profit_factor REAL, max_dd_pct REAL, cfg TEXT NOT NULL DEFAULT '{}', warnings TEXT NOT NULL DEFAULT '[]', summary TEXT)",
    "CREATE INDEX IF NOT EXISTS bt_jobs_started ON bt_jobs(started DESC, id DESC)",
    "CREATE INDEX IF NOT EXISTS bt_jobs_status ON bt_jobs(status, started DESC)",
    "CREATE INDEX IF NOT EXISTS bt_jobs_strategy ON bt_jobs(strategy, started DESC)",
    "CREATE INDEX IF NOT EXISTS bt_jobs_net ON bt_jobs(net_pnl)",
    "CREATE TABLE IF NOT EXISTS bt_trades(job TEXT NOT NULL, seq INTEGER NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL, closed INTEGER NOT NULL, net REAL NOT NULL, j TEXT NOT NULL, PRIMARY KEY(job,seq)) WITHOUT ROWID",
    "CREATE INDEX IF NOT EXISTS bt_trades_closed ON bt_trades(job, closed, seq)",
    "CREATE INDEX IF NOT EXISTS bt_trades_net ON bt_trades(job, net, seq)",
    "CREATE INDEX IF NOT EXISTS bt_trades_sym ON bt_trades(job, symbol, seq)",
    "CREATE TABLE IF NOT EXISTS bt_curve(job TEXT PRIMARY KEY, j TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS blobs_updated ON blobs(tbl, updated)",
    // ---- durable event journal (bounded replay, gap/duplicate detection) ----
    "CREATE TABLE IF NOT EXISTS journal(seq INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, id TEXT NOT NULL, acct TEXT NOT NULL DEFAULT '', j TEXT NOT NULL, ts INTEGER NOT NULL, acked INTEGER NOT NULL DEFAULT 0)",
    "CREATE UNIQUE INDEX IF NOT EXISTS journal_id ON journal(kind, id)",
    "CREATE INDEX IF NOT EXISTS journal_acked ON journal(acked, seq)",
    // journal lifecycle: persisted = row with acked=0, delivered = delivered=1 & acked=0,
    // processed = acked=1.  Existing rows start as persisted (not delivered/processed).
    "ALTER TABLE journal ADD COLUMN delivered INTEGER NOT NULL DEFAULT 0",
    "CREATE INDEX IF NOT EXISTS journal_delivered ON journal(delivered, seq)",
    // delivery/ACK retry state: failed_delivery marks a rejected delivery attempt (persisted event
    // not yet accepted); ack_pending marks a processed event whose durable ACK write failed and
    // must be retried. Both are additive columns for backward-compatible rollouts.
    "ALTER TABLE journal ADD COLUMN failed_delivery INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE journal ADD COLUMN ack_pending INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE journal ADD COLUMN ack_retries INTEGER NOT NULL DEFAULT 0",
    "CREATE INDEX IF NOT EXISTS journal_pending ON journal(acked, ack_pending, seq)",
    // Processed event identity ledger: retained across journal row pruning so a replayed/duplicate
    // critical event can never be processed twice after the original row was pruned.
    "CREATE TABLE IF NOT EXISTS journal_done(kind TEXT NOT NULL, id TEXT NOT NULL, seq INTEGER NOT NULL, ts INTEGER NOT NULL, PRIMARY KEY(kind,id))",
];

pub const ERR_SCHEMA_TOO_NEW: &str = "database schema is newer than this binary supports";
pub const ERR_RECOVERY_REQUIRED: &str = "database recovery required";
pub const ERR_INTEGRITY: &str = "integrity_check";
pub const ERR_BAD_QUERY: &str = "bad query";

pub struct Store {
    pub db: Mutex<Connection>,
    ro: Option<Mutex<Connection>>,
    path: String,
    /// Test-only fault injection: when set, every write transaction fails, simulating SQLite
    /// failures deterministically. Always false in production.
    pub fail_writes: std::sync::atomic::AtomicBool,
    /// Cumulative failed-write count (observability / tests).
    pub write_failures: std::sync::atomic::AtomicI64,
}

impl Store {
    /// Test hook: force every write transaction to fail (deterministic SQLite failure simulation).
    pub fn set_fail_writes(&self, on: bool) {
        self.fail_writes
            .store(on, std::sync::atomic::Ordering::SeqCst);
    }
    fn check_writes(&self) -> SResult<()> {
        if self.fail_writes.load(std::sync::atomic::Ordering::SeqCst) {
            self.write_failures
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Err("injected sqlite write failure".into());
        }
        Ok(())
    }
}

pub type SResult<T> = Result<T, String>;

fn map_err<E: std::fmt::Display>(e: E) -> String {
    e.to_string()
}

pub fn marker_path(path: &str) -> String {
    format!("{}.recovery-required", path)
}

pub fn sync_dir(dir: &str) -> std::io::Result<()> {
    let f = std::fs::File::open(dir)?;
    f.sync_all()
}

fn open_raw(path: &str) -> SResult<Store> {
    let conn = Connection::open(path).map_err(map_err)?;
    conn.busy_timeout(Duration::from_millis(5000))
        .map_err(map_err)?;
    conn.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA cache_size=-8192;",
    )
    .map_err(map_err)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(Store {
        db: Mutex::new(conn),
        ro: None,
        path: path.to_string(),
        fail_writes: std::sync::atomic::AtomicBool::new(false),
        write_failures: std::sync::atomic::AtomicI64::new(0),
    })
}

/// Lightweight database handle for short-lived backtest worker processes. The daemon has already
/// verified and migrated the database; workers must not re-run the full integrity scan per job.
pub fn open_store_worker(path: &str) -> SResult<Store> {
    let s = open_raw(path)?;
    {
        let c = s.db.lock().unwrap();
        // Keep worker cache/temp space small so backtests stay memory-bounded.
        let _ = c.execute_batch("PRAGMA cache_size=-4096; PRAGMA mmap_size=0; PRAGMA temp_store=FILE;");
    }
    Ok(s)
}

impl Store {
    pub fn ping(&self) -> SResult<()> {
        let c = self.db.lock().unwrap();
        c.query_row("SELECT 1", [], |_| Ok(())).map_err(map_err)
    }

    pub fn close(&self) {
        // connections drop with the Store; nothing extra needed for rusqlite
    }

    pub fn checkpoint(&self) -> SResult<()> {
        let c = self.db.lock().unwrap();
        c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .map_err(map_err)
    }

    pub fn kv_get(&self, scope: &str, k: &str) -> Option<String> {
        let c = self.db.lock().unwrap();
        c.query_row(
            "SELECT v FROM kv WHERE scope=?1 AND k=?2",
            params![scope, k],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .ok()
        .flatten()
    }
    pub fn kv_set(&self, scope: &str, k: &str, v: &str) -> SResult<()> {
        self.check_writes()?;
        let c = self.db.lock().unwrap();
        c.execute(
            "INSERT OR REPLACE INTO kv(scope,k,v) VALUES(?1,?2,?3)",
            params![scope, k, v],
        )
        .map(|_| ())
        .map_err(map_err)
    }
    pub fn kv_del(&self, scope: &str, k: &str) -> SResult<()> {
        self.check_writes()?;
        let c = self.db.lock().unwrap();
        c.execute("DELETE FROM kv WHERE scope=?1 AND k=?2", params![scope, k])
            .map(|_| ())
            .map_err(map_err)
    }

    pub fn put_json<T: serde::Serialize>(
        &self,
        tbl: &str,
        id: &str,
        session: &str,
        v: &T,
    ) -> SResult<()> {
        self.check_writes()?;
        let b = serde_json::to_string(v).map_err(map_err)?;
        let c = self.db.lock().unwrap();
        c.execute(
            "INSERT OR REPLACE INTO blobs(tbl,id,session,j,updated) VALUES(?1,?2,?3,?4,?5)",
            params![tbl, id, session, b, xt::now_ms()],
        )
        .map(|_| ())
        .map_err(map_err)
    }
    pub fn put_raw(&self, tbl: &str, id: &str, session: &str, j: &str) -> SResult<()> {
        self.check_writes()?;
        let c = self.db.lock().unwrap();
        c.execute(
            "INSERT OR REPLACE INTO blobs(tbl,id,session,j,updated) VALUES(?1,?2,?3,?4,?5)",
            params![tbl, id, session, j, xt::now_ms()],
        )
        .map(|_| ())
        .map_err(map_err)
    }
    pub fn del(&self, tbl: &str, id: &str) -> SResult<()> {
        let c = self.db.lock().unwrap();
        c.execute("DELETE FROM blobs WHERE tbl=?1 AND id=?2", params![tbl, id])
            .map(|_| ())
            .map_err(map_err)
    }
    pub fn del_session(&self, tbl: &str, session: &str) -> SResult<()> {
        let c = self.db.lock().unwrap();
        c.execute(
            "DELETE FROM blobs WHERE tbl=?1 AND session=?2",
            params![tbl, session],
        )
        .map(|_| ())
        .map_err(map_err)
    }
    pub fn all(&self, tbl: &str) -> SResult<Vec<(String, String, String)>> {
        let c = self.db.lock().unwrap();
        let mut st = c
            .prepare("SELECT id,session,j FROM blobs WHERE tbl=?1 ORDER BY updated")
            .map_err(map_err)?;
        let rows = st
            .query_map(params![tbl], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })
            .map_err(map_err)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(map_err)?);
        }
        Ok(out)
    }
    pub fn get(&self, tbl: &str, id: &str) -> Option<String> {
        let c = self.db.lock().unwrap();
        c.query_row(
            "SELECT j FROM blobs WHERE tbl=?1 AND id=?2",
            params![tbl, id],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .ok()
        .flatten()
    }

    /// Writes account + positions + orders + trades in ONE transaction (Go: SaveAccount).
    pub fn save_account(
        &self,
        id: &str,
        account: &serde_json::Value,
        positions: &[(String, serde_json::Value)],
        orders: &[(String, serde_json::Value)],
        trades: &[xt::Trade],
    ) -> SResult<()> {
        self.save_account_with_trade(id, account, positions, orders, trades, None)
    }

    /// Same atomic transaction as save_account, optionally updating an existing closed trade row
    /// (accounting correction backfill). The account state and the corrected trade commit or roll
    /// back together; a missing trade row fails the transaction instead of silently inserting.
    pub fn save_account_with_trade(
        &self,
        id: &str,
        account: &serde_json::Value,
        positions: &[(String, serde_json::Value)],
        orders: &[(String, serde_json::Value)],
        trades: &[xt::Trade],
        corrected: Option<&xt::Trade>,
    ) -> SResult<()> {
        self.check_writes()?;
        let mut c = self.db.lock().unwrap();
        let tx = c.transaction().map_err(map_err)?;
        let now = xt::now_ms();
        let enc = |v: &serde_json::Value| serde_json::to_string(v).map_err(map_err);
        tx.execute(
            "DELETE FROM blobs WHERE tbl IN ('positions','orders') AND session=?1",
            params![id],
        )
        .map_err(map_err)?;
        tx.execute(
            "INSERT OR REPLACE INTO blobs(tbl,id,session,j,updated) VALUES('accounts',?1,?1,?2,?3)",
            params![id, enc(account)?, now],
        )
        .map_err(map_err)?;
        for (pid, v) in positions {
            tx.execute(
                "INSERT OR REPLACE INTO blobs(tbl,id,session,j,updated) VALUES('positions',?1,?2,?3,?4)",
                params![pid, id, enc(v)?, now],
            )
            .map_err(map_err)?;
        }
        for (oid, v) in orders {
            tx.execute(
                "INSERT OR REPLACE INTO blobs(tbl,id,session,j,updated) VALUES('orders',?1,?2,?3,?4)",
                params![oid, id, enc(v)?, now],
            )
            .map_err(map_err)?;
        }
        for t in trades {
            tx.execute(
                "INSERT OR REPLACE INTO trades(id,acct,closed,j) VALUES(?1,?2,?3,?4)",
                params![
                    t.id,
                    id,
                    t.closed,
                    serde_json::to_string(t).map_err(map_err)?
                ],
            )
            .map_err(map_err)?;
        }
        if let Some(t) = corrected {
            let n = tx
                .execute(
                    "UPDATE trades SET acct=?2, closed=?3, j=?4 WHERE id=?1",
                    params![
                        t.id,
                        t.acct,
                        t.closed,
                        serde_json::to_string(t).map_err(map_err)?
                    ],
                )
                .map_err(map_err)?;
            if n == 0 {
                return Err(format!(
                    "trade {} not found for accounting correction",
                    t.id
                ));
            }
        }
        tx.commit().map_err(map_err)
    }

    // ======== durable event journal ========

    /// Appends a journal entry keyed by (kind, id). Idempotent: a duplicate (kind,id) returns the
    /// existing sequence number without inserting again. Returns the sequence number.
    pub fn journal_append(&self, kind: &str, id: &str, acct: &str, j: &str) -> SResult<i64> {
        self.check_writes()?;
        let c = self.db.lock().unwrap();
        if let Some(seq) = c
            .query_row(
                "SELECT seq FROM journal WHERE kind=?1 AND id=?2",
                params![kind, id],
                |r| r.get::<_, i64>(0),
            )
            .optional()
            .map_err(map_err)?
        {
            return Ok(seq);
        }
        // Already processed and pruned earlier: return the original sequence without inserting a
        // second identity row. journal_is_acked will report true so it is never redelivered.
        if let Some(seq) = c
            .query_row(
                "SELECT seq FROM journal_done WHERE kind=?1 AND id=?2",
                params![kind, id],
                |r| r.get::<_, i64>(0),
            )
            .optional()
            .map_err(map_err)?
        {
            return Ok(seq);
        }
        c.execute(
            "INSERT INTO journal(kind,id,acct,j,ts,acked) VALUES(?1,?2,?3,?4,?5,0)",
            params![kind, id, acct, j, xt::now_ms()],
        )
        .map_err(map_err)?;
        Ok(c.last_insert_rowid())
    }

    /// Marks a journal entry as delivered to the consumer (accepted by the strategy process) but not
    /// yet processed/acknowledged by it. Delivery failure never reaches this state.
    pub fn journal_delivered(&self, seq: i64) -> SResult<()> {
        self.check_writes()?;
        let c = self.db.lock().unwrap();
        c.execute(
            "UPDATE journal SET delivered=1, failed_delivery=0 WHERE seq=?1 AND acked=0",
            params![seq],
        )
        .map_err(map_err)?;
        Ok(())
    }

    /// Marks a journal entry as processed/acknowledged by the consumer. Acknowledging implies
    /// delivered. Only call after the consumer confirmed it processed the event.
    pub fn journal_ack(&self, seq: i64) -> SResult<()> {
        self.check_writes()?;
        let mut c = self.db.lock().unwrap();
        let tx = c.transaction().map_err(map_err)?;
        tx.execute(
            "UPDATE journal SET acked=1, delivered=1, ack_pending=0, failed_delivery=0 WHERE seq=?1",
            params![seq],
        )
        .map_err(map_err)?;
        tx.execute(
            "INSERT OR REPLACE INTO journal_done(kind,id,seq,ts) SELECT kind,id,seq,?2 FROM journal WHERE seq=?1",
            params![seq, xt::now_ms()],
        )
        .map_err(map_err)?;
        tx.commit().map_err(map_err)
    }

    /// Lifecycle state of one journal entry: `Some((delivered, acked))` or `None` if absent.
    pub fn journal_state(&self, seq: i64) -> SResult<Option<(bool, bool)>> {
        let c = self.db.lock().unwrap();
        c.query_row(
            "SELECT delivered, acked FROM journal WHERE seq=?1",
            params![seq],
            |r| Ok((r.get::<_, i64>(0)? != 0, r.get::<_, i64>(1)? != 0)),
        )
        .optional()
        .map_err(map_err)
    }

    /// True when the journal entry has been processed/acknowledged (or no longer retained).
    pub fn journal_is_acked(&self, seq: i64) -> SResult<bool> {
        let c = self.db.lock().unwrap();
        let acked: Option<i64> = c
            .query_row(
                "SELECT acked FROM journal WHERE seq=?1",
                params![seq],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_err)?;
        if let Some(v) = acked {
            return Ok(v != 0);
        }
        let done: Option<i64> = c
            .query_row(
                "SELECT 1 FROM journal_done WHERE seq=?1",
                params![seq],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_err)?;
        Ok(done.is_some())
    }

    /// Records a rejected/deferred delivery attempt without advancing to delivered/acked. Returns
    /// true when the row was still unacknowledged (so the event must remain pending/retried).
    pub fn journal_delivery_failed(&self, seq: i64) -> SResult<()> {
        self.check_writes()?;
        let c = self.db.lock().unwrap();
        c.execute(
            "UPDATE journal SET failed_delivery=1 WHERE seq=?1 AND acked=0",
            params![seq],
        )
        .map_err(map_err)?;
        Ok(())
    }

    /// Records that the consumer processed ("done") the event but the durable ACK write previously
    /// failed. The row stays acked=0 (so crash recovery replays are not silently lost) while
    /// `ack_pending=1` makes the retrier complete the ACK once storage recovers.
    pub fn journal_mark_ack_pending(&self, seq: i64) -> SResult<()> {
        self.check_writes()?;
        let c = self.db.lock().unwrap();
        c.execute(
            "UPDATE journal SET ack_pending=1 WHERE seq=?1 AND acked=0",
            params![seq],
        )
        .map_err(map_err)?;
        Ok(())
    }

    /// Journal entries whose processed-ACK could not be written yet (retry queue).
    pub fn journal_ack_pending(&self) -> SResult<Vec<i64>> {
        let c = self.db.lock().unwrap();
        let mut st = c
            .prepare("SELECT seq FROM journal WHERE acked=0 AND ack_pending=1 ORDER BY seq")
            .map_err(map_err)?;
        let rows = st.query_map([], |r| r.get::<_, i64>(0)).map_err(map_err)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(map_err)?);
        }
        Ok(out)
    }

    /// Increments the durable ACK retry counter and clears `ack_pending` together with acked=1.
    pub fn journal_ack_retry(&self, seq: i64) -> SResult<()> {
        self.check_writes()?;
        let mut c = self.db.lock().unwrap();
        let tx = c.transaction().map_err(map_err)?;
        tx.execute(
            "UPDATE journal SET acked=1, delivered=1, ack_pending=0, failed_delivery=0, ack_retries=ack_retries+1 WHERE seq=?1",
            params![seq],
        )
        .map_err(map_err)?;
        tx.execute(
            "INSERT OR REPLACE INTO journal_done(kind,id,seq,ts) SELECT kind,id,seq,?2 FROM journal WHERE seq=?1",
            params![seq, xt::now_ms()],
        )
        .map_err(map_err)?;
        tx.commit().map_err(map_err)
    }

    /// Pending (unacknowledged) journal entries in sequence order.
    pub fn journal_pending(&self) -> SResult<Vec<(i64, String, String, String, String)>> {
        let c = self.db.lock().unwrap();
        let mut st = c
            .prepare("SELECT seq,kind,id,acct,j FROM journal WHERE acked=0 ORDER BY seq")
            .map_err(map_err)?;
        let rows = st
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                ))
            })
            .map_err(map_err)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(map_err)?);
        }
        Ok(out)
    }

    /// Removes the contiguous acknowledged prefix (keeps the journal bounded WITHOUT creating
    /// sequence gaps before still-pending rows). Acknowledged rows that sit after a pending row stay
    /// retained until that earlier row is acknowledged too.
    pub fn journal_prune(&self) -> SResult<usize> {
        self.check_writes()?;
        let c = self.db.lock().unwrap();
        Ok(c.execute(
            "DELETE FROM journal WHERE acked=1 AND seq < COALESCE((SELECT MIN(seq) FROM journal WHERE acked=0), 9223372036854775807)",
            [],
        )
        .map_err(map_err)?)
    }

    /// Verifies journal sequence continuity between the first and last sequence present. Returns
    /// the missing sequence numbers (empty = continuous). A gap in the middle is corruption.
    pub fn journal_gaps(&self) -> SResult<Vec<i64>> {
        let c = self.db.lock().unwrap();
        let mut st = c
            .prepare("SELECT seq FROM journal ORDER BY seq")
            .map_err(map_err)?;
        let seqs: Vec<i64> = st
            .query_map([], |r| r.get::<_, i64>(0))
            .map_err(map_err)?
            .collect::<Result<_, _>>()
            .map_err(map_err)?;
        let mut gaps = Vec::new();
        for w in seqs.windows(2) {
            if w[1] != w[0] + 1 {
                let mut g = w[0] + 1;
                while g < w[1] {
                    gaps.push(g);
                    if gaps.len() > 256 {
                        return Ok(gaps);
                    }
                    g += 1;
                }
            }
        }
        Ok(gaps)
    }

    /// Rejects a journal that contains a corrupted/duplicated identity or a sequence gap (fail closed).
    pub fn journal_validate(&self) -> SResult<()> {
        if let Some(first) = self.journal_gaps()?.first() {
            return Err(format!("journal sequence gap at seq {}", first));
        }
        let c = self.db.lock().unwrap();
        let dup: i64 = c
            .query_row("SELECT count(*) FROM (SELECT kind,id,count(*) c FROM journal GROUP BY kind,id HAVING c>1)", [], |r| r.get(0))
            .map_err(map_err)?;
        if dup > 0 {
            return Err(format!(
                "journal contains {} duplicated event identity(ies)",
                dup
            ));
        }
        let bad: i64 = c
            .query_row(
                "SELECT count(*) FROM journal WHERE kind='' OR id='' OR j=''",
                [],
                |r| r.get(0),
            )
            .map_err(map_err)?;
        if bad > 0 {
            return Err(format!("journal contains {} corrupted record(s)", bad));
        }
        Ok(())
    }

    pub fn insert_trade(&self, t: &xt::Trade) -> SResult<()> {
        let b = serde_json::to_string(t).map_err(map_err)?;
        let c = self.db.lock().unwrap();
        c.execute(
            "INSERT OR REPLACE INTO trades(id,acct,closed,j) VALUES(?1,?2,?3,?4)",
            params![t.id, t.acct, t.closed, b],
        )
        .map(|_| ())
        .map_err(map_err)
    }

    /// Updates an existing closed trade record (accounting correction backfilled from authoritative
    /// exchange history). Never inserts a duplicate: a missing trade id returns an error so callers
    /// cannot silently fabricate a record.
    pub fn update_trade(&self, t: &xt::Trade) -> SResult<()> {
        self.check_writes()?;
        let b = serde_json::to_string(t).map_err(map_err)?;
        let c = self.db.lock().unwrap();
        let n = c
            .execute(
                "UPDATE trades SET acct=?2, closed=?3, j=?4 WHERE id=?1",
                params![t.id, t.acct, t.closed, b],
            )
            .map_err(map_err)?;
        if n == 0 {
            return Err(format!(
                "trade {} not found for accounting correction",
                t.id
            ));
        }
        Ok(())
    }

    /// Accounts with at least one persisted closed trade for a given mode (history backfill targets
    /// even when no position is currently open).
    pub fn trade_accounts(&self) -> SResult<Vec<(String, String)>> {
        let c = self.db.lock().unwrap();
        let mut st = c
            .prepare("SELECT DISTINCT acct, j FROM trades ORDER BY acct")
            .map_err(map_err)?;
        let rows = st
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(map_err)?;
        let mut out = Vec::new();
        for r in rows {
            let (acct, j) = r.map_err(map_err)?;
            if let Ok(t) = serde_json::from_str::<xt::Trade>(&j) {
                out.push((acct, t.mode.to_string()));
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    pub fn trades(&self, acct: &str, limit: i64) -> SResult<Vec<xt::Trade>> {
        let c = self.db.lock().unwrap();
        let mut q = String::from("SELECT j FROM trades");
        if !acct.is_empty() {
            q.push_str(" WHERE acct=?1");
        }
        q.push_str(" ORDER BY closed DESC");
        if limit > 0 {
            q.push_str(&format!(" LIMIT {}", limit));
        }
        let mut out: Vec<xt::Trade> = Vec::new();
        let mut st = c.prepare(&q).map_err(map_err)?;
        let mut rows = if acct.is_empty() {
            st.query([]).map_err(map_err)?
        } else {
            st.query(params![acct]).map_err(map_err)?
        };
        while let Some(r) = rows.next().map_err(map_err)? {
            let j: String = r.get(0).map_err(map_err)?;
            if let Ok(t) = serde_json::from_str::<xt::Trade>(&j) {
                out.push(t);
            }
        }
        out.reverse();
        Ok(out)
    }

    pub fn put_klines(&self, sym: &str, iv: &str, bars: &[xt::Event]) -> SResult<()> {
        if bars.is_empty() {
            return Ok(());
        }
        let mut c = self.db.lock().unwrap();
        let tx = c.transaction().map_err(map_err)?;
        {
            let mut st = tx
                .prepare("INSERT OR REPLACE INTO klines(sym,iv,t,o,h,l,c,v) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)")
                .map_err(map_err)?;
            for b in bars {
                st.execute(params![sym, iv, b.ts, b.o, b.h, b.l, b.c, b.v])
                    .map_err(map_err)?;
            }
        }
        tx.commit().map_err(map_err)
    }

    pub fn get_klines(&self, sym: &str, iv: &str, from: i64, to: i64) -> SResult<Vec<xt::Event>> {
        let c = self.db.lock().unwrap();
        let mut st = c
            .prepare("SELECT t,o,h,l,c,v FROM klines WHERE sym=?1 AND iv=?2 AND t>=?3 AND t<=?4 ORDER BY t")
            .map_err(map_err)?;
        let mut out = Vec::new();
        let mut rows = st.query(params![sym, iv, from, to]).map_err(map_err)?;
        while let Some(r) = rows.next().map_err(map_err)? {
            out.push(xt::Event {
                typ: "candle".into(),
                symbol: sym.into(),
                interval: iv.into(),
                closed: true,
                ts: r.get(0).map_err(map_err)?,
                o: r.get(1).map_err(map_err)?,
                h: r.get(2).map_err(map_err)?,
                l: r.get(3).map_err(map_err)?,
                c: r.get(4).map_err(map_err)?,
                v: r.get(5).map_err(map_err)?,
                ..Default::default()
            });
        }
        Ok(out)
    }

    pub fn insert_equity(&self, acct: &str, t: i64, eq: f64) {
        let c = self.db.lock().unwrap();
        let _ = c.execute(
            "INSERT OR REPLACE INTO equity(acct,t,eq) VALUES(?1,?2,?3)",
            params![acct, t, eq],
        );
    }
    /// Latest equity sample at or before `before_ms` for `acct` (used for 24h change).
    pub fn equity_at(&self, acct: &str, before_ms: i64) -> Option<[f64; 2]> {
        let c = self.db.lock().unwrap();
        c.query_row(
            "SELECT t,eq FROM equity WHERE acct=?1 AND t<=?2 ORDER BY t DESC LIMIT 1",
            params![acct, before_ms],
            |r| Ok([r.get::<_, i64>(0)? as f64, r.get::<_, f64>(1)?]),
        )
        .optional()
        .ok()
        .flatten()
    }
    pub fn equity(&self, acct: &str, limit: i64) -> Vec<[f64; 2]> {
        let c = self.db.lock().unwrap();
        let mut out = Vec::new();
        if let Ok(mut st) =
            c.prepare("SELECT t,eq FROM equity WHERE acct=?1 ORDER BY t DESC LIMIT ?2")
        {
            if let Ok(mut rows) = st.query(params![acct, limit]) {
                while let Ok(Some(r)) = rows.next() {
                    if let (Ok(t), Ok(e)) = (r.get::<_, i64>(0), r.get::<_, f64>(1)) {
                        out.push([t as f64, e]);
                    }
                }
            }
        }
        out.reverse();
        out
    }
    pub fn prune_equity(&self, older_than: i64) {
        let c = self.db.lock().unwrap();
        let _ = c.execute("DELETE FROM equity WHERE t<?1", params![older_than]);
    }

    /// Clears portfolio history (closed trades and equity curve) while leaving journal, blobs,
    /// accounts/positions, and cached klines intact. Returns (trades_deleted, equity_deleted).
    pub fn clear_history(&self) -> SResult<(i64, i64)> {
        self.check_writes()?;
        let mut c = self.db.lock().unwrap();
        let tx = c.transaction().map_err(map_err)?;
        let trades = tx
            .execute("DELETE FROM trades", [])
            .map_err(map_err)? as i64;
        let equity = tx
            .execute("DELETE FROM equity", [])
            .map_err(map_err)? as i64;
        tx.commit().map_err(map_err)?;
        let _ = c.execute_batch("PRAGMA wal_checkpoint(PASSIVE)");
        Ok((trades, equity))
    }

    pub fn enable_read_pool(&self, n: i64) -> SResult<()> {
        // rusqlite: open a second read-only connection pool (single connection kept simple)
        let _ = n;
        if self.ro.is_some() {
            return Ok(());
        }
        // Store is immutable here; can't set Option without interior mutability, so read pool is optional.
        Ok(())
    }

    fn rdb(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.db.lock().unwrap()
    }

    fn backup_before_migrate(&self, dir: &str) -> SResult<()> {
        let cur = self
            .kv_get("meta", "schema_version")
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(0);
        if dir.is_empty() || cur == 0 || cur >= MIGRATIONS.len() {
            return Ok(());
        }
        self.backup(dir, 1000).map(|_| ())
    }
}

// ======== migrations ========

impl Store {
    pub fn migrate(&self) -> SResult<()> {
        {
            let c = self.db.lock().unwrap();
            c.execute_batch(MIGRATIONS[0]).map_err(map_err)?;
        }
        let mut v: usize = 0;
        if let Some(raw) = self.kv_get("meta", "schema_version") {
            v = raw
                .trim()
                .parse::<usize>()
                .map_err(|_| format!("unreadable schema_version {:?}", raw))?;
        }
        if v > MIGRATIONS.len() {
            return Err(format!(
                "{} (db v{}, binary v{})",
                ERR_SCHEMA_TOO_NEW,
                v,
                MIGRATIONS.len()
            ));
        }
        for i in v..MIGRATIONS.len() {
            let mut c = self.db.lock().unwrap();
            let tx = c.transaction().map_err(map_err)?;
            tx.execute_batch(MIGRATIONS[i])
                .map_err(|e| format!("migration {}: {}", i + 1, e))?;
            tx.execute(
                "INSERT OR REPLACE INTO kv(scope,k,v) VALUES('meta','schema_version',?1)",
                params![(i + 1).to_string()],
            )
            .map_err(map_err)?;
            tx.commit().map_err(map_err)?;
        }
        Ok(())
    }
}

// ======== backup ========

fn now_utc_stamp() -> String {
    chrono::Utc::now().format("%Y%m%d-%H%M%S").to_string()
}

/// True only for automatic timestamped backups (`xemcore-YYYYMMDD-HHMMSS.db`). Manual/pre
/// snapshots (`xemcore-pre-*.db`, etc.) are never pruned by automatic retention.
fn is_auto_backup(path: &str) -> bool {
    let name = Path::new(path)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("");
    let Some(mid) = name
        .strip_prefix("xemcore-")
        .and_then(|s| s.strip_suffix(".db"))
    else {
        return false;
    };
    mid.len() == 15
        && mid.as_bytes()[8] == b'-'
        && mid
            .bytes()
            .enumerate()
            .all(|(i, b)| i == 8 || b.is_ascii_digit())
}

/// Backup paths ordered oldest -> newest by modification time (filename as tie-breaker).
/// Ordering by mtime is essential: manual/pre backups sort differently by name from
/// timestamped daily backups, so lexical sorting used to let old pre-* files evict every
/// recent automatic backup during retention.
pub fn list_backups(dir: &str) -> Vec<String> {
    let mut v: Vec<(u128, String)> = Vec::new();
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            if name.starts_with("xemcore-") && name.ends_with(".db") {
                let mtime = e
                    .metadata()
                    .and_then(|m| m.modified())
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|d| d.as_nanos())
                    .unwrap_or(0);
                v.push((mtime, format!("{}/{}", dir, name)));
            }
        }
    }
    v.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    v.into_iter().map(|(_, p)| p).collect()
}

impl Store {
    pub fn backup(&self, dir: &str, keep: usize) -> SResult<String> {
        std::fs::create_dir_all(dir).map_err(map_err)?;
        let dst = format!("{}/xemcore-{}.db", dir, now_utc_stamp());
        let tmp = format!("{}.partial", dst);
        let _ = std::fs::remove_file(&tmp);
        // clean old partial leftovers (>1h)
        if let Ok(rd) = std::fs::read_dir(dir) {
            for e in rd.flatten() {
                let name = e.file_name().to_string_lossy().to_string();
                if name.starts_with("xemcore-") && name.ends_with(".db.partial") {
                    if let Ok(md) = e.metadata() {
                        if md
                            .modified()
                            .ok()
                            .and_then(|m| SystemTime::now().duration_since(m).ok())
                            .map(|d| d.as_secs() > 3600)
                            .unwrap_or(false)
                        {
                            let _ = std::fs::remove_file(e.path());
                        }
                    }
                }
            }
        }
        {
            let c = self.db.lock().unwrap();
            c.execute("VACUUM INTO ?1", params![tmp]).map_err(|e| {
                let _ = std::fs::remove_file(&tmp);
                e.to_string()
            })?;
        }
        {
            let f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&tmp)
                .map_err(|e| {
                    let _ = std::fs::remove_file(&tmp);
                    e.to_string()
                })?;
            if let Err(e) = f.sync_all() {
                let _ = std::fs::remove_file(&tmp);
                return Err(e.to_string());
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
            }
        }
        std::fs::rename(&tmp, &dst).map_err(|e| {
            let _ = std::fs::remove_file(&tmp);
            e.to_string()
        })?;
        sync_dir(dir).map_err(map_err)?;
        let mut files: Vec<String> = list_backups(dir)
            .into_iter()
            .filter(|p| is_auto_backup(p))
            .collect();
        while files.len() > keep {
            let f = files.remove(0);
            let _ = std::fs::remove_file(&f);
        }
        Ok(dst)
    }
}

// ======== open / integrity / recovery ========

fn write_marker(path: &str, bad: &str, reason: &str) -> SResult<()> {
    let dir = Path::new(path)
        .parent()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|| ".".into());
    let base = Path::new(&marker_path(path))
        .file_name()
        .unwrap()
        .to_string_lossy()
        .to_string();
    let tmp = format!("{}/{}.tmp-{}", dir, base, std::process::id());
    let content = serde_json::json!({
        "time": chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        "corrupt_copy": bad,
        "reason": reason,
    });
    let mut f = std::fs::File::create(&tmp).map_err(map_err)?;
    use std::io::Write;
    f.write_all(content.to_string().as_bytes())
        .map_err(map_err)?;
    f.sync_all().map_err(map_err)?;
    drop(f);
    std::fs::rename(&tmp, marker_path(path)).map_err(map_err)?;
    sync_dir(&dir).map_err(map_err)
}

pub fn clear_recovery_marker(path: &str) -> SResult<()> {
    match std::fs::remove_file(marker_path(path)) {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.to_string()),
    }
    let dir = Path::new(path)
        .parent()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|| ".".into());
    sync_dir(&dir).map_err(map_err)
}

fn open_checked(path: &str) -> SResult<Store> {
    let s = open_raw(path)?;
    {
        let c = s.db.lock().unwrap();
        let res: String = c
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .map_err(|e| format!("integrity_check: {}", e))?;
        if res != "ok" {
            return Err(format!("{}: {}", ERR_INTEGRITY, res));
        }
    }
    Ok(s)
}

fn migrate_checked(s: Store) -> SResult<Store> {
    s.migrate()?;
    Ok(s)
}

fn is_corrupt_error(e: &str) -> bool {
    let l = e.to_lowercase();
    l.contains("malformed")
        || l.contains("not a database")
        || l.contains("file is encrypted")
        || l.contains(ERR_INTEGRITY)
}

fn restore_backup(path: &str, backup: &str) -> SResult<()> {
    let md = std::fs::metadata(backup).map_err(map_err)?;
    if !md.is_file() || md.len() < 100 {
        return Err("not a complete SQLite backup".into());
    }
    let dir = Path::new(path)
        .parent()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|| ".".into());
    let tmp = format!(
        "{}/{}.restore-{}",
        dir,
        Path::new(path).file_name().unwrap().to_string_lossy(),
        std::process::id()
    );
    std::fs::copy(backup, &tmp).map_err(map_err)?;
    let cleanup = |tmp: &str| {
        let _ = std::fs::remove_file(tmp);
        let _ = std::fs::remove_file(format!("{}-wal", tmp));
        let _ = std::fs::remove_file(format!("{}-shm", tmp));
    };
    {
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&tmp)
            .map_err(|e| {
                cleanup(&tmp);
                e.to_string()
            })?;
        f.sync_all().map_err(|e| {
            cleanup(&tmp);
            e.to_string()
        })?;
    }
    let s = match open_checked(&tmp) {
        Ok(s) => s,
        Err(e) => {
            cleanup(&tmp);
            return Err(e);
        }
    };
    let tables: i64 = {
        let c = s.db.lock().unwrap();
        c.query_row(
            "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('kv','blobs','trades')",
            [],
            |r| r.get(0),
        )
        .map_err(map_err)?
    };
    drop(s);
    if tables != 3 {
        cleanup(&tmp);
        return Err("backup does not contain the XEMCORE schema".into());
    }
    std::fs::rename(&tmp, path).map_err(|e| {
        cleanup(&tmp);
        e.to_string()
    })?;
    sync_dir(&dir).map_err(map_err)
}

fn restore_from_backups(path: &str, backup_dir: &str) -> SResult<Store> {
    let cands = if backup_dir.is_empty() {
        Vec::new()
    } else {
        list_backups(backup_dir)
    };
    if cands.is_empty() {
        return Err("no backup available".into());
    }
    let mut last = String::new();
    for i in (0..cands.len()).rev() {
        if let Err(e) = restore_backup(path, &cands[i]) {
            last = format!("restore {}: {}", cands[i], e);
            continue;
        }
        let r = open_checked(path).and_then(migrate_checked);
        match r {
            Ok(s) => return Ok(s),
            Err(e) => {
                last = format!("open restored {}: {}", cands[i], e);
                for sfx in ["", "-wal", "-shm"] {
                    let _ = std::fs::remove_file(format!("{}{}", path, sfx));
                }
                if let Some(p) = Path::new(path).parent() {
                    let _ = sync_dir(&p.to_string_lossy());
                }
                if e.contains(ERR_SCHEMA_TOO_NEW) {
                    break;
                }
            }
        }
    }
    Err(format!(
        "no usable backup ({} tried): {}",
        cands.len(),
        last
    ))
}

fn flock_exclusive(f: &std::fs::File) -> SResult<()> {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        loop {
            let r = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) };
            if r == 0 {
                return Ok(());
            }
            let e = std::io::Error::last_os_error();
            if e.kind() != std::io::ErrorKind::Interrupted {
                return Err(e.to_string());
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = f;
        Ok(())
    }
}

/// Open verifies integrity before migrations; quarantines a corrupt DB and restores from backups.
pub fn open_store(path: &str, backup_dir: &str) -> SResult<Store> {
    let dir = Path::new(path)
        .parent()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|| ".".into());
    std::fs::create_dir_all(&dir).map_err(map_err)?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(format!("{}.open.lock", path))
        .map_err(map_err)?;
    flock_exclusive(&lock)?;
    if Path::new(&marker_path(path)).exists() {
        return Err(format!(
            "{}: marker {} present or inaccessible; restore and verify {} before clearing the marker",
            ERR_RECOVERY_REQUIRED,
            marker_path(path),
            path
        ));
    }
    let md = std::fs::metadata(path);
    match &md {
        Err(_) => {
            // older versions moved corrupt databases aside without leaving a marker
            let base = Path::new(path)
                .file_name()
                .unwrap()
                .to_string_lossy()
                .to_string();
            if let Ok(rd) = std::fs::read_dir(&dir) {
                for e in rd.flatten() {
                    let name = e.file_name().to_string_lossy().to_string();
                    if name.starts_with(&format!("{}.corrupt-", base)) {
                        let bad = format!("{}/{}", dir, name);
                        write_marker(path, &bad, "database is missing after earlier corruption")
                            .map_err(|e| {
                                format!("{}: cannot write marker: {}", ERR_RECOVERY_REQUIRED, e)
                            })?;
                        return Err(format!(
                            "{}: {} missing; corrupt copy found at {}",
                            ERR_RECOVERY_REQUIRED, path, bad
                        ));
                    }
                }
            }
        }
        Ok(m) => {
            if m.is_file() && m.len() == 0 {
                let bad = format!(
                    "{}.corrupt-{}",
                    path,
                    std::time::SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_nanos()
                );
                write_marker(path, &bad, "existing database is empty").map_err(map_err)?;
                return quarantine(path, &dir, &backup_dir, &bad);
            }
        }
    }
    let res = open_checked(path).and_then(|s| {
        s.backup_before_migrate(backup_dir)?;
        migrate_checked(s)
    });
    match res {
        Ok(s) => Ok(s),
        Err(e) => {
            if !is_corrupt_error(&e) {
                return Err(e);
            }
            let bad = format!(
                "{}.corrupt-{}",
                path,
                std::time::SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            );
            write_marker(path, &bad, &e).map_err(|e| {
                format!(
                    "{}: cannot make marker durable; original not moved: {}",
                    ERR_RECOVERY_REQUIRED, e
                )
            })?;
            quarantine(path, &dir, backup_dir, &bad)
        }
    }
}

fn quarantine(path: &str, dir: &str, backup_dir: &str, bad: &str) -> SResult<Store> {
    for suffix in ["", "-wal", "-shm"] {
        let from = format!("{}{}", path, suffix);
        let to = format!("{}{}", bad, suffix);
        match std::fs::rename(&from, &to) {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && !suffix.is_empty() => {}
            Err(e) => {
                return Err(format!(
                    "{}: cannot quarantine {}: {}",
                    ERR_RECOVERY_REQUIRED, from, e
                ))
            }
        }
    }
    sync_dir(dir)
        .map_err(|e| format!("{}: cannot sync quarantine: {}", ERR_RECOVERY_REQUIRED, e))?;
    let s = restore_from_backups(path, backup_dir).map_err(|e| {
        format!(
            "{}: {} (corrupt copy kept at {})",
            ERR_RECOVERY_REQUIRED, e, bad
        )
    })?;
    clear_recovery_marker(path).map_err(|e| {
        format!(
            "{}: cannot clear recovery marker: {}",
            ERR_RECOVERY_REQUIRED, e
        )
    })?;
    Ok(s)
}
mod bt;
pub use bt::*;

#[cfg(test)]
mod backup_tests {
    use super::*;
    use std::time::{Duration, SystemTime};

    fn touch(p: &Path, secs: u64) {
        std::fs::write(p, b"x").unwrap();
        let f = std::fs::OpenOptions::new().write(true).open(p).unwrap();
        f.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
            .unwrap();
    }

    #[test]
    fn backups_are_ordered_by_mtime_not_lexical_name() {
        let dir = std::env::temp_dir().join(format!("xemcore-bk-order-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        touch(&dir.join("xemcore-pre-manual.db"), 300);
        touch(&dir.join("xemcore-20261227-000000.db"), 100);
        touch(&dir.join("xemcore-20261226-235959.db"), 200);
        touch(&dir.join("not-a-backup.db"), 999);
        let got: Vec<String> = list_backups(&dir.to_string_lossy())
            .into_iter()
            .map(|p| {
                Path::new(&p)
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .to_string()
            })
            .collect();
        assert_eq!(
            got,
            vec![
                "xemcore-20261227-000000.db",
                "xemcore-20261226-235959.db",
                "xemcore-pre-manual.db"
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retention_prunes_only_auto_backups_and_keeps_newest() {
        let root = std::env::temp_dir().join(format!("xemcore-bk-prune-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let bdir = root.join("bk");
        std::fs::create_dir_all(&bdir).unwrap();
        let db = open_store(
            &root.join("xemcore.db").to_string_lossy(),
            &bdir.to_string_lossy(),
        )
        .unwrap();
        let dir_s = bdir.to_string_lossy().to_string();
        touch(&bdir.join("xemcore-20260101-000001.db"), 10);
        touch(&bdir.join("xemcore-20260101-000002.db"), 20);
        // Manual snapshots deliberately sort last lexically, like legacy xemcore-pre-* files.
        touch(&bdir.join("xemcore-pre-manual-old.db"), 30);
        touch(&bdir.join("xemcore-zzzz-manual.db"), 40);
        let created = db.backup(&dir_s, 2).unwrap();
        assert!(Path::new(&created).exists(), "new automatic backup kept");
        assert!(
            !bdir.join("xemcore-20260101-000001.db").exists(),
            "oldest auto pruned"
        );
        assert!(
            bdir.join("xemcore-20260101-000002.db").exists(),
            "newer auto kept"
        );
        assert!(
            bdir.join("xemcore-pre-manual-old.db").exists(),
            "manual backup untouched"
        );
        assert!(
            bdir.join("xemcore-zzzz-manual.db").exists(),
            "manual backup untouched"
        );
        drop(db);
        let _ = std::fs::remove_dir_all(&root);
    }
}

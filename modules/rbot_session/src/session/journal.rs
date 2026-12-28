// Account-wide writer lease. SQLite transactions never span a network call.
//
// `states` holds what is still open and is rewritten at every event, so it must stay small.
// `finished` holds one row per finished order. It is only read to recognize a late notice.
use anyhow::{ensure, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::{
    fs::{self, File},
    path::Path,
    sync::Mutex,
};

#[derive(Debug)]
pub(super) struct Journal {
    db: Mutex<Connection>,
    scope: String,
    _lease: File,
}

// Version 2. An older rbot refuses the file instead of missing the finished orders in it.
const FINISHED: &str = "CREATE TABLE finished(scope TEXT NOT NULL, order_id TEXT NOT NULL,
    payload TEXT NOT NULL, PRIMARY KEY(scope, order_id)) WITHOUT ROWID;
    PRAGMA user_version=2;";

impl Journal {
    pub(super) fn open(
        root: &Path,
        venue: &str,
        production: bool,
        account: &str,
        scope: String,
    ) -> Result<Self> {
        let venue = venue.to_ascii_lowercase();
        for key in [venue.as_str(), account] {
            ensure!(
                !key.is_empty()
                    && key.len() <= 64
                    && key
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b)),
                "invalid venue or account alias"
            );
        }
        let env = if production { "live" } else { "test" };
        let owner = format!("{venue}/{env}/{account}");
        let dir = root.join(&owner);
        fs::create_dir_all(&dir)?;
        let lock = dir.join("writer.lock");
        let path = dir.join("orders.sqlite");
        let known = lock.try_exists()?;
        let lease = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock)?;
        lease
            .try_lock()
            .context("order journal locked by another Real session")?;
        let fresh = !path.try_exists()?;
        ensure!(
            !fresh || !known,
            "order journal missing; restore before trading"
        );
        let mut db = Connection::open(&path)?;
        db.execute_batch("PRAGMA synchronous=FULL; PRAGMA trusted_schema=OFF;")?;
        if fresh {
            let tx = db.transaction()?;
            tx.execute_batch("CREATE TABLE identity(owner TEXT PRIMARY KEY);
                 CREATE TABLE states(scope TEXT PRIMARY KEY, active INTEGER NOT NULL, payload TEXT NOT NULL);
                 CREATE TABLE history(seq INTEGER PRIMARY KEY, scope TEXT NOT NULL,
                    at_us INTEGER NOT NULL, event TEXT NOT NULL, reference TEXT NOT NULL);")?;
            tx.execute_batch(FINISHED)?;
            tx.execute("INSERT INTO identity VALUES (?)", [&owner])?;
            tx.commit()?;
        }
        let version: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        ensure!(matches!(version, 1 | 2), "unknown order journal version");
        let health: String = db.query_row("PRAGMA quick_check", [], |r| r.get(0))?;
        ensure!(health == "ok", "damaged order journal");
        let saved: String = db.query_row("SELECT owner FROM identity", [], |r| r.get(0))?;
        ensure!(saved == owner, "order journal account mismatch");
        let conflict: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM states WHERE scope != ? AND active != 0)",
            [&scope],
            |r| r.get(0),
        )?;
        ensure!(
            !conflict,
            "another market or session has outstanding orders; recover that session first"
        );
        // Version 1 keeps finished orders in the payload. The next `save` moves them.
        if version == 1 {
            let tx = db.transaction()?;
            tx.execute_batch(FINISHED)?;
            tx.commit()?;
        }
        Ok(Self {
            db: Mutex::new(db),
            scope,
            _lease: lease,
        })
    }

    pub(super) fn load(&self) -> Result<Option<String>> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("journal lock failed"))?;
        Ok(db
            .query_row(
                "SELECT payload FROM states WHERE scope=?",
                [&self.scope],
                |r| r.get(0),
            )
            .optional()?)
    }

    pub(super) fn finished(&self, order_id: &str) -> Result<Option<String>> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("journal lock failed"))?;
        let mut query =
            db.prepare_cached("SELECT payload FROM finished WHERE scope=? AND order_id=?")?;
        Ok(query
            .query_row([&self.scope, order_id], |r| r.get(0))
            .optional()?)
    }

    /// Saves the state and the orders that left it, or neither.
    pub(super) fn save(
        &self,
        payload: &str,
        finished: &[(String, String)],
        active: bool,
        event: &str,
        reference: &str,
    ) -> Result<()> {
        let mut db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("journal lock failed"))?;
        let tx = db.transaction()?;
        tx.execute(
            "INSERT INTO states VALUES (?1,?2,?3)
            ON CONFLICT(scope) DO UPDATE SET active=excluded.active,payload=excluded.payload",
            params![self.scope, active, payload],
        )?;
        for (order_id, order) in finished {
            tx.prepare_cached("INSERT OR REPLACE INTO finished VALUES (?,?,?)")?
                .execute([&self.scope, order_id, order])?;
        }
        tx.execute(
            "INSERT INTO history(scope,at_us,event,reference) VALUES (?,?,?,?)",
            params![self.scope, rbot_lib::common::NOW(), event, reference],
        )?;
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lease_identity_and_crash_barrier() -> Result<()> {
        let root = tempfile::tempdir()?;
        let open =
            |account, scope: &str| Journal::open(root.path(), "Bybit", true, account, scope.into());
        let j = open("desk", "spot")?;
        assert!(open("desk", "spot").is_err());
        assert!(open("../outside", "spot").is_err());
        j.save("pending", &[], true, "submit", "local-1")?;
        j.db.lock().unwrap().execute_batch("DROP TABLE history")?;
        let done = [("native-1".to_owned(), "done".to_owned())];
        assert!(j
            .save("closed", &done, false, "cancel", "native-1")
            .is_err());
        assert_eq!(j.load()?.as_deref(), Some("pending"));
        assert!(j.finished("native-1")?.is_none());
        drop(j);
        assert!(open("desk", "linear").is_err());
        assert!(open("other", "spot")?.load()?.is_none());
        let dir = root.path().join("bybit/live");
        fs::copy(
            dir.join("desk/orders.sqlite"),
            dir.join("other/orders.sqlite"),
        )?;
        assert!(open("other", "spot").is_err());
        fs::write(dir.join("desk/orders.sqlite"), b"damaged")?;
        assert!(open("desk", "spot").is_err());
        Ok(())
    }
}

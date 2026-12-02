use rusqlite::Connection;

use crate::error::StoreError;
use crate::Result;

/// The first schema version of the 4.x line. Versions below it (1 to 26) are
/// databases written by 3.x and earlier, which this version does not open.
pub const FIRST_VERSION: i64 = 100;

/// Migrations embedded at build time. Index 0 takes a fresh file to
/// `FIRST_VERSION`; each later entry adds one.
const MIGRATIONS: &[&str] = &[include_str!("../migrations/0100_schema.sql")];

pub fn latest_version() -> i64 {
    FIRST_VERSION + MIGRATIONS.len() as i64 - 1
}

/// Refuse a database written by an earlier major version, before anything is
/// opened for writing: the file is left exactly as it is.
pub fn refuse_earlier_major(db_path: &std::path::Path) -> Result<()> {
    if !db_path.exists() {
        return Ok(());
    }
    // A file that cannot be read as a database is the writer's to quarantine.
    let Ok(conn) = Connection::open_with_flags(db_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
    else {
        return Ok(());
    };
    let Ok(current) = conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0)) else {
        return Ok(());
    };
    if current > 0 && current < FIRST_VERSION {
        return Err(StoreError::EarlierMajor {
            path: db_path.display().to_string(),
            version: current,
        });
    }
    Ok(())
}

pub fn apply(conn: &Connection) -> Result<()> {
    let current: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    let latest = latest_version();
    if current > latest {
        return Err(StoreError::Downgrade {
            db: current,
            lib: latest,
        });
    }
    if current == latest {
        return Ok(());
    }
    if current > 0 && current < FIRST_VERSION {
        return Err(StoreError::Migration(format!(
            "schema version {current} was written by an earlier major version"
        )));
    }
    // A migration that rebuilds a table drops the old one, and dropping a table
    // while foreign keys are enforced deletes its rows first, cascading into
    // children such as task_run_state. The pragma is a no-op inside a
    // transaction, so it is set here; `foreign_key_check` before the commit
    // takes over the enforcement it turns off.
    conn.execute_batch("PRAGMA foreign_keys = OFF")?;
    let migrated = migrate(conn, current, latest);
    let restored = conn.execute_batch("PRAGMA foreign_keys = ON");
    migrated?;
    restored?;
    Ok(())
}

fn migrate(conn: &Connection, current: i64, latest: i64) -> Result<()> {
    let tx = conn.unchecked_transaction()?;
    for (i, sql) in MIGRATIONS.iter().enumerate() {
        let version = FIRST_VERSION + i as i64;
        if version > current {
            tx.execute_batch(sql)?;
        }
    }
    if let Some(violation) = first_foreign_key_violation(&tx)? {
        return Err(StoreError::Migration(violation));
    }
    tx.execute_batch(&format!("PRAGMA user_version = {latest}"))?;
    tx.commit()?;
    Ok(())
}

/// The first row of `PRAGMA foreign_key_check`, as "child references a missing
/// row in parent". Nothing should reference a row the migrations did not carry
/// over, and an upgrade that broke one is refused rather than committed.
fn first_foreign_key_violation(conn: &Connection) -> Result<Option<String>> {
    let mut stmt = conn.prepare("PRAGMA foreign_key_check")?;
    let mut rows = stmt.query([])?;
    match rows.next()? {
        Some(row) => {
            let child: String = row.get(0)?;
            let parent: String = row.get(2)?;
            Ok(Some(format!(
                "{child} references a missing row in {parent}"
            )))
        }
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fresh_file_gets_the_first_version() {
        let home = tempfile::tempdir().unwrap();
        let conn = Connection::open(home.path().join("db.sqlite")).unwrap();
        apply(&conn).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, latest_version());
        assert!(version >= FIRST_VERSION);
        // Applying again changes nothing.
        apply(&conn).unwrap();
    }

    #[test]
    fn an_earlier_major_is_refused_and_left_alone() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("db.sqlite");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE run (id INTEGER PRIMARY KEY); PRAGMA user_version = 26;")
            .unwrap();
        drop(conn);
        let before = std::fs::read(&path).unwrap();
        let err = refuse_earlier_major(&path).unwrap_err();
        let message = err.to_string();
        assert!(message.contains(&path.display().to_string()), "{message}");
        assert!(message.contains("move it aside"), "{message}");
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert!(!home.path().join("backups").exists());
    }

    #[test]
    fn a_missing_or_current_file_is_not_refused() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("db.sqlite");
        refuse_earlier_major(&path).unwrap();
        let conn = Connection::open(&path).unwrap();
        apply(&conn).unwrap();
        drop(conn);
        refuse_earlier_major(&path).unwrap();
    }
}

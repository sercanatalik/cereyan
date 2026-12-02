use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("the cereyan database at {home} is locked by another process (PID {holder}); a server owns the database")]
    Locked { home: String, holder: String },
    #[error(
        "database schema version {db} is newer than this library supports ({lib}); upgrade cereyan"
    )]
    Downgrade { db: i64, lib: i64 },
    #[error(
        "the database at {path} was written by an earlier version of cereyan (schema {version}) and this version does not open it; move it aside to start a new one (run history and what was set up in it stay in the old file), or keep using the version that wrote it"
    )]
    EarlierMajor { path: String, version: i64 },
    #[error("transition rejected: {0}")]
    Rejected(&'static str),
    #[error("transition rejected: {reason}")]
    RejectedWith {
        reason: &'static str,
        current: Option<cereyan_core::State>,
    },
    #[error("migration failed: {0}")]
    Migration(String),
    #[error("{0} not found")]
    NotFound(&'static str),
    #[error("run {existing} already holds the unique key")]
    UniqueConflict { existing: i64 },
    #[error("invalid {0}")]
    Invalid(String),
    #[error("commit failed: {0}")]
    CommitFailed(String),
    #[error("writer thread is gone")]
    WriterGone,
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

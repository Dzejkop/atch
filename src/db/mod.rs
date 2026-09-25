//! SQLite storage owned by the daemon.
//!
//! `rusqlite` is synchronous, so the [`Connection`] lives on a dedicated OS
//! thread and never reaches an async context. [`Db`] hands closures to that
//! thread over a bounded channel and awaits their results; the typed query
//! functions in the submodules take a `&Connection` and are exercised directly
//! by tests, while the daemon uses the async `Db` methods.
//!
//! The schema is created in full up front so that later phases add rows, not
//! rewrites; see [`SCHEMA`].

use std::{path::Path, str::FromStr, thread};

use rusqlite::Connection;
use rusqlite_migration::{M, Migrations};
use tokio::sync::{mpsc, oneshot};

pub mod identity;
pub mod invites;
pub mod messages;
pub mod outbox;
pub mod peers;
pub mod rooms;

/// The error type every storage operation returns.
pub type DbResult<T> = Result<T, DbError>;

/// Depth of the job queue handed to the worker thread.
const JOB_QUEUE: usize = 64;

/// Every table the schema creates, for the smoke test and for documentation.
pub const TABLES: [&str; 10] = [
    "identity",
    "peers",
    "rooms",
    "room_members",
    "room_watermarks",
    "messages",
    "outbox",
    "read_cursor",
    "events",
    "invites",
];

/// The initial migration: the complete §5.4 data model.
const SCHEMA: &str = r#"
CREATE TABLE identity (
    id          INTEGER PRIMARY KEY CHECK (id = 1),
    secret_key  BLOB    NOT NULL,
    name        TEXT,
    created_at  INTEGER NOT NULL
);

CREATE TABLE peers (
    peer_id      TEXT PRIMARY KEY,
    alias        TEXT UNIQUE,
    ticket       TEXT,
    trusted      INTEGER NOT NULL DEFAULT 0,
    accepted_at  INTEGER,
    last_seen_at INTEGER
);

CREATE TABLE rooms (
    room_id    TEXT PRIMARY KEY,
    name       TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL
);

CREATE TABLE room_members (
    room_id  TEXT NOT NULL REFERENCES rooms(room_id) ON DELETE CASCADE,
    peer_id  TEXT NOT NULL REFERENCES peers(peer_id) ON DELETE CASCADE,
    added_at INTEGER NOT NULL,
    left_at  INTEGER,
    PRIMARY KEY (room_id, peer_id)
);

CREATE TABLE messages (
    id           TEXT PRIMARY KEY,
    room_id      TEXT REFERENCES rooms(room_id) ON DELETE SET NULL,
    sender_id    TEXT NOT NULL,
    recipient_id TEXT,
    kind         TEXT NOT NULL,
    body         TEXT,
    blob_hash    TEXT,
    ts           INTEGER NOT NULL,
    lamport      INTEGER NOT NULL,
    seq          INTEGER NOT NULL,
    sig          TEXT NOT NULL,
    nonce        TEXT NOT NULL
);

CREATE INDEX messages_sender ON messages(sender_id, seq);
CREATE INDEX messages_recipient ON messages(recipient_id, seq);

CREATE TABLE outbox (
    message_id      TEXT NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    peer_id         TEXT NOT NULL REFERENCES peers(peer_id) ON DELETE CASCADE,
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    acked_at        INTEGER,
    PRIMARY KEY (message_id, peer_id)
);

CREATE INDEX outbox_due ON outbox(acked_at, next_attempt_at);

CREATE TABLE read_cursor (
    channel  TEXT PRIMARY KEY,
    last_seq INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE events (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    kind       TEXT NOT NULL,
    channel    TEXT,
    message_id TEXT,
    created_at INTEGER NOT NULL,
    payload    TEXT NOT NULL
);

CREATE TABLE invites (
    token      TEXT PRIMARY KEY,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
);

CREATE INDEX invites_expiry ON invites(expires_at);
"#;

/// The reverse of [`SCHEMA`], so migrations can be applied and rolled back in
/// tests and during development.
const SCHEMA_DOWN: &str = r#"
DROP INDEX invites_expiry;
DROP TABLE invites;
DROP TABLE events;
DROP TABLE read_cursor;
DROP INDEX outbox_due;
DROP TABLE outbox;
DROP INDEX messages_recipient;
DROP INDEX messages_sender;
DROP TABLE messages;
DROP TABLE room_members;
DROP TABLE rooms;
DROP TABLE peers;
DROP TABLE identity;
"#;

/// The P1 room log: per-author contiguous and observed Lamport watermarks.
///
/// A second migration so that a P0 database keeps working; the column set of
/// `messages` already holds everything an entry needs (the sealed body lives in
/// `body`, the per-send nonce in `nonce`).
const SCHEMA_ROOM_LOG: &str = r#"
CREATE TABLE room_watermarks (
    room_id      TEXT NOT NULL REFERENCES rooms(room_id) ON DELETE CASCADE,
    peer_id      TEXT NOT NULL,
    contiguous   INTEGER NOT NULL DEFAULT 0,
    observed_max INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (room_id, peer_id)
);
"#;

/// The reverse of [`SCHEMA_ROOM_LOG`].
const SCHEMA_ROOM_LOG_DOWN: &str = r#"
DROP TABLE room_watermarks;
"#;

/// The migration set, in order.
fn migrations() -> Migrations<'static> {
    Migrations::new(vec![
        M::up(SCHEMA).down(SCHEMA_DOWN),
        M::up(SCHEMA_ROOM_LOG).down(SCHEMA_ROOM_LOG_DOWN),
    ])
}

type Job = Box<dyn FnOnce(&mut Connection) + Send + 'static>;

/// A handle to the database worker thread.
///
/// Not `Clone`; the daemon shares a single instance via `Arc<Db>`. Every method
/// is `async` and serialises work onto the worker thread, so callers never see a
/// [`Connection`].
pub struct Db {
    tx: mpsc::Sender<Job>,
    worker: Option<thread::JoinHandle<()>>,
}

impl Db {
    /// Opens (creating if needed) the database at `path`, applies migrations and
    /// starts the worker thread.
    pub async fn open(path: impl AsRef<Path>) -> DbResult<Self> {
        let path = path.as_ref().to_path_buf();
        let (ready_tx, ready_rx) = oneshot::channel();
        let (tx, mut rx) = mpsc::channel::<Job>(JOB_QUEUE);

        let worker = thread::Builder::new()
            .name("atch-db".to_owned())
            .spawn(move || {
                let mut conn = match open_connection(&path) {
                    Ok(conn) => conn,
                    Err(error) => {
                        let _ = ready_tx.send(Err(error));
                        return;
                    }
                };
                if ready_tx.send(Ok(())).is_err() {
                    return;
                }
                while let Some(job) = rx.blocking_recv() {
                    job(&mut conn);
                }
            })
            .map_err(|source| DbError::Spawn { source })?;

        match ready_rx.await {
            Ok(Ok(())) => Ok(Self {
                tx,
                worker: Some(worker),
            }),
            Ok(Err(error)) => {
                let _ = worker.join();
                Err(error)
            }
            Err(_) => Err(DbError::WorkerStopped),
        }
    }

    /// Runs `f` on the database thread and awaits its result.
    async fn call<T, F>(&self, f: F) -> DbResult<T>
    where
        F: FnOnce(&mut Connection) -> DbResult<T> + Send + 'static,
        T: Send + 'static,
    {
        let (result_tx, result_rx) = oneshot::channel();
        let job: Job = Box::new(move |conn| {
            let _ = result_tx.send(f(conn));
        });
        self.tx
            .send(job)
            .await
            .map_err(|_| DbError::WorkerStopped)?;
        result_rx.await.map_err(|_| DbError::WorkerStopped)?
    }

    /// Runs `f` on the database thread inside one transaction, committing on
    /// success and rolling back on error.
    ///
    /// The free query functions in the submodules take a `&Connection` and can
    /// be composed here, so a group of writes (store + enqueue) either all land
    /// or none does.
    pub async fn transaction<T, F>(&self, f: F) -> DbResult<T>
    where
        F: FnOnce(&Connection) -> DbResult<T> + Send + 'static,
        T: Send + 'static,
    {
        self.call(move |conn| {
            let tx = conn.transaction()?;
            let value = f(&tx)?;
            tx.commit()?;
            Ok(value)
        })
        .await
    }

    /// Closes the database, letting queued work finish first.
    pub async fn shutdown(self) {
        let Self { tx, worker } = self;
        drop(tx);
        if let Some(worker) = worker {
            let _ = tokio::task::spawn_blocking(move || worker.join()).await;
        }
    }
}

fn open_connection(path: &Path) -> DbResult<Connection> {
    let mut conn = Connection::open(path)?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    migrations().to_latest(&mut conn)?;
    Ok(conn)
}

/// Error from a storage operation.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    /// SQLite reported an error.
    #[error("database error")]
    Sqlite(#[from] rusqlite::Error),
    /// Applying migrations failed.
    #[error("migration error")]
    Migration(#[from] rusqlite_migration::Error),
    /// The worker thread could not be started.
    #[error("failed to start the database worker thread")]
    Spawn {
        /// The underlying cause.
        #[source]
        source: std::io::Error,
    },
    /// The worker thread has stopped; the handle is unusable.
    #[error("the database worker thread is gone")]
    WorkerStopped,
    /// A stored value could not be decoded into its typed form.
    #[error("column `{column}` holds an invalid value")]
    Column {
        /// The offending column.
        column: &'static str,
        /// The underlying parse failure.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// No identity has been created yet.
    #[error("no identity has been initialised; run `atch init` first")]
    NoIdentity,
    /// An internal invariant was violated; this is a bug.
    #[error("internal storage invariant violated: {0}")]
    Internal(String),
}

impl DbError {
    /// Wraps a parse failure with the column it came from.
    pub(crate) fn column(
        column: &'static str,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Column {
            column,
            source: Box::new(source),
        }
    }
}

/// Parses a stored string column into its typed form.
pub(crate) fn decode<T>(column: &'static str, raw: &str) -> DbResult<T>
where
    T: FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    raw.parse()
        .map_err(|source| DbError::column(column, source))
}

/// Parses a stored integer column as a [`Timestamp`].
pub(crate) fn decode_timestamp(
    column: &'static str,
    seconds: i64,
) -> DbResult<crate::model::Timestamp> {
    crate::model::Timestamp::from_unix_seconds(seconds)
        .map_err(|source| DbError::column(column, source))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;

    #[tokio::test]
    async fn migrations_apply_from_empty_and_are_idempotent() {
        let tmp = TempDir::new("db-migrate").unwrap();
        let path = tmp.join("atch.db");

        let db = Db::open(&path).await.unwrap();
        db.shutdown().await;

        // Reopening runs the migration set again; it must be a no-op.
        let db = Db::open(&path).await.unwrap();
        db.shutdown().await;
    }

    #[tokio::test]
    async fn the_schema_contains_every_table() {
        let tmp = TempDir::new("db-tables").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();
        let names = db
            .call(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
                )?;
                let mut rows = stmt.query([])?;
                let mut names = Vec::new();
                while let Some(row) = rows.next()? {
                    names.push(row.get::<_, String>(0)?);
                }
                Ok(names)
            })
            .await
            .unwrap();
        db.shutdown().await;

        for table in TABLES {
            assert!(
                names.iter().any(|n| n == table),
                "missing table `{table}`; found {names:?}"
            );
        }
    }

    #[tokio::test]
    async fn migrations_can_be_rolled_back() {
        let tmp = TempDir::new("db-down").unwrap();
        let path = tmp.join("atch.db");
        let mut conn = Connection::open(&path).unwrap();
        let migrations = migrations();

        migrations.to_latest(&mut conn).unwrap();
        migrations.to_version(&mut conn, 0).unwrap();
        let remaining: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(remaining, 0);
    }

    #[tokio::test]
    async fn opening_a_missing_directory_fails() {
        let tmp = TempDir::new("db-missing").unwrap();
        let result = Db::open(tmp.join("no-such-dir/atch.db")).await;
        assert!(matches!(result, Err(DbError::Sqlite(_))));
    }

    #[tokio::test]
    async fn a_transaction_rolls_back_every_write() {
        use crate::model::{ChannelKey, Message, MessageId, MessageKind, Nonce, PeerId, Timestamp};
        use iroh::{SecretKey, Signature};

        let tmp = TempDir::new("db-tx").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();

        let me = PeerId::from_public_key(SecretKey::generate().public());
        let missing = PeerId::from_public_key(SecretKey::generate().public());
        let message = Message {
            id: MessageId::of(b"tx"),
            room_id: None,
            sender_id: me,
            recipient_id: Some(missing),
            kind: MessageKind::Text,
            body: "tx".into(),
            blob_hash: None,
            ts: Timestamp::now(),
            lamport: 1,
            seq: 0,
            sig: Signature::from_bytes(&[0u8; 64]),
            nonce: Nonce::generate().unwrap(),
        };
        let message_id = message.id;

        // The peer row does not exist, so the outbox insert violates a foreign
        // key; the message insert in the same transaction must roll back too.
        let result = db
            .transaction(move |conn| {
                messages::insert_if_absent(conn, &message, &ChannelKey::dm(me, missing))?;
                outbox::enqueue(conn, message_id, missing, Timestamp::now())
            })
            .await;
        assert!(result.is_err(), "a missing peer must fail the enqueue");
        assert!(
            db.message(message_id).await.unwrap().is_none(),
            "the message insert must have been rolled back"
        );

        db.shutdown().await;
    }
}

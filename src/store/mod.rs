//! atch's own SQLite database (`atch.db`): the materialised view of rooms, members and
//! messages that the CLI reads, plus local-only state (invites, read flags, partial files).
//!
//! p2panda keeps its operations and encryption state in a separate database; this one is
//! derived from the events the node delivers and can always be rebuilt from them. Writes are
//! idempotent (keyed by operation hash) because p2panda delivers at least once.
//!
//! The pool has a single connection: load is tiny, and it rules out SQLite lock-upgrade
//! failures between concurrent read-then-write transactions.

mod files;
mod invites;
mod members;
mod messages;
mod rooms;

use std::path::Path;
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use thiserror::Error;

use crate::ids::MemberId;

pub use files::{IncomingFile, NewChunk, Staged};
pub use invites::InviteRow;
pub use messages::NewMessage;
pub use rooms::RoomRow;

/// Database failures.
#[derive(Debug, Error)]
pub enum StoreError {
    #[error("database error: {0}")]
    Sql(#[from] sqlx::Error),
    #[error("corrupt database value in {column}: {value}")]
    Corrupt { column: &'static str, value: String },
}

/// Handle to `atch.db`.
#[derive(Clone)]
pub struct Store {
    pool: SqlitePool,
    me: MemberId,
}

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS rooms (
    id             TEXT PRIMARY KEY,
    name           TEXT NOT NULL UNIQUE,
    state          TEXT NOT NULL,
    announced_name TEXT,
    -- While joining: the invite we knock on.
    join_invite    TEXT,
    created_at     INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS members (
    room_id    TEXT NOT NULL,
    member_id  TEXT NOT NULL,
    state      TEXT NOT NULL,
    access     TEXT,
    name       TEXT,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (room_id, member_id)
);

CREATE TABLE IF NOT EXISTS messages (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    id          TEXT NOT NULL UNIQUE,
    room_id     TEXT NOT NULL,
    author      TEXT NOT NULL,
    sent_at     INTEGER NOT NULL,
    received_at INTEGER NOT NULL,
    text        TEXT,
    file_name   TEXT,
    file_size   INTEGER,
    file_hash   TEXT,
    read        INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS messages_unread ON messages (read, room_id, seq);
CREATE INDEX IF NOT EXISTS messages_room ON messages (room_id, seq);

CREATE TABLE IF NOT EXISTS incoming_files (
    id          TEXT PRIMARY KEY,
    room_id     TEXT NOT NULL,
    author      TEXT NOT NULL,
    sent_at     INTEGER NOT NULL,
    received_at INTEGER NOT NULL,
    name        TEXT NOT NULL,
    size        INTEGER NOT NULL,
    hash        TEXT NOT NULL,
    chunks      INTEGER NOT NULL,
    caption     TEXT
);
CREATE INDEX IF NOT EXISTS incoming_files_sender ON incoming_files (room_id, author);

-- Chunks are keyed by their author too: a chunk that arrives before its file's start cannot be
-- checked yet, and must not block the real author's chunk with the same index.
CREATE TABLE IF NOT EXISTS file_chunks (
    file_id     TEXT NOT NULL,
    author      TEXT NOT NULL,
    idx         INTEGER NOT NULL,
    room_id     TEXT NOT NULL,
    received_at INTEGER NOT NULL,
    data        BLOB NOT NULL,
    PRIMARY KEY (file_id, author, idx)
);
CREATE INDEX IF NOT EXISTS file_chunks_sender ON file_chunks (room_id, author);

-- Invites minted by this node; `id` is the knock topic derived from the invite's secret.
CREATE TABLE IF NOT EXISTS invites (
    id         TEXT PRIMARY KEY,
    room_id    TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    uses       INTEGER NOT NULL
);

-- Knocks received on our invites, one per (invite, member); `admitted_at` is set once the
-- knock's author was added to the room, which is what counts as a use of the invite.
CREATE TABLE IF NOT EXISTS knocks (
    invite_id   TEXT NOT NULL,
    member_id   TEXT NOT NULL,
    knocked_at  INTEGER NOT NULL,
    admitted_at INTEGER,
    PRIMARY KEY (invite_id, member_id)
);
"#;

impl Store {
    /// Opens (creating if needed) the database at `path` for identity `me`.
    pub async fn open(path: &Path, me: MemberId) -> Result<Self, StoreError> {
        let options = SqliteConnectOptions::from_str(&format!("sqlite://{}", path.display()))?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        sqlx::raw_sql(SCHEMA).execute(&pool).await?;
        Ok(Self { pool, me })
    }

    /// The identity this database belongs to.
    pub fn me(&self) -> MemberId {
        self.me
    }
}

/// Current wall-clock time in milliseconds since the UNIX epoch.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

fn parse<T: FromStr>(column: &'static str, value: String) -> Result<T, StoreError> {
    value
        .parse()
        .map_err(|_| StoreError::Corrupt { column, value })
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use crate::ids::RoomId;
    use crate::model::RoomState;

    pub async fn store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("atch.db"), MemberId::from_bytes([9; 32]))
            .await
            .unwrap();
        (dir, store)
    }

    pub async fn room(store: &Store, byte: u8, name: &str) -> RoomId {
        let id = RoomId::from_bytes([byte; 32]);
        store
            .insert_room(id, name, RoomState::Joined)
            .await
            .unwrap();
        id
    }
}

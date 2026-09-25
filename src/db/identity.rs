//! The single-row `identity` table: this node's secret key, name and creation
//! time. The database file is mode 0600, so the key is protected by the file
//! rather than encrypted at rest.

use iroh::SecretKey;
use rusqlite::{Connection, Row, params};

use super::{Db, DbError, DbResult, decode_timestamp};
use crate::model::{PeerId, Timestamp};

/// This node's identity.
#[derive(Debug, Clone)]
pub struct Identity {
    /// The public half, which identifies the endpoint.
    pub peer_id: PeerId,
    /// The private half, used to sign envelopes.
    pub secret_key: SecretKey,
    /// The configured name, if any.
    pub name: Option<String>,
    /// When the identity was created.
    pub created_at: Timestamp,
}

/// Reads the identity, if one exists.
pub fn get(conn: &Connection) -> DbResult<Option<Identity>> {
    let mut stmt =
        conn.prepare_cached("SELECT secret_key, name, created_at FROM identity WHERE id = 1")?;
    let mut rows = stmt.query([])?;
    match rows.next()? {
        Some(row) => Ok(Some(row_to_identity(row)?)),
        None => Ok(None),
    }
}

/// Reads the identity, or fails if `atch init` has not run.
pub fn require(conn: &Connection) -> DbResult<Identity> {
    get(conn)?.ok_or(DbError::NoIdentity)
}

/// Returns the existing identity, or creates one.
///
/// Idempotent: the second call returns the same key.
pub fn get_or_create(conn: &Connection, name: Option<&str>, now: Timestamp) -> DbResult<Identity> {
    if let Some(existing) = get(conn)? {
        return Ok(existing);
    }
    let secret_key = SecretKey::generate();
    let identity = Identity {
        peer_id: PeerId::from_public_key(secret_key.public()),
        secret_key,
        name: name.map(str::to_owned),
        created_at: now,
    };
    conn.execute(
        "INSERT INTO identity (id, secret_key, name, created_at) VALUES (1, ?1, ?2, ?3)",
        params![
            identity.secret_key.to_bytes().as_slice(),
            identity.name,
            identity.created_at.unix_seconds(),
        ],
    )?;
    Ok(identity)
}

/// Sets the display name of the existing identity.
pub fn set_name(conn: &Connection, name: Option<&str>) -> DbResult<()> {
    conn.execute("UPDATE identity SET name = ?1 WHERE id = 1", params![name])?;
    Ok(())
}

fn row_to_identity(row: &Row<'_>) -> DbResult<Identity> {
    let secret: Vec<u8> = row.get(0)?;
    let name: Option<String> = row.get(1)?;
    let created_at: i64 = row.get(2)?;

    let bytes: [u8; 32] = secret
        .as_slice()
        .try_into()
        .map_err(|_| DbError::column("secret_key", KeyLengthError(secret.len())))?;
    let secret_key = SecretKey::from_bytes(&bytes);
    Ok(Identity {
        peer_id: PeerId::from_public_key(secret_key.public()),
        secret_key,
        name,
        created_at: decode_timestamp("identity.created_at", created_at)?,
    })
}

/// Error from a stored key blob whose length is wrong.
#[derive(Debug, thiserror::Error)]
#[error("expected 32 secret key bytes, found {0}")]
struct KeyLengthError(usize);

impl Db {
    /// Reads this node's identity, if it exists.
    pub async fn identity(&self) -> DbResult<Option<Identity>> {
        self.call(|conn| get(conn)).await
    }

    /// Reads this node's identity, failing if `atch init` has not run.
    pub async fn require_identity(&self) -> DbResult<Identity> {
        self.call(|conn| require(conn)).await
    }

    /// Returns the existing identity, or creates one with `name`.
    pub async fn ensure_identity(&self, name: Option<String>) -> DbResult<Identity> {
        self.call(move |conn| get_or_create(conn, name.as_deref(), Timestamp::now()))
            .await
    }

    /// Updates the stored display name.
    pub async fn set_identity_name(&self, name: Option<String>) -> DbResult<()> {
        self.call(move |conn| set_name(conn, name.as_deref())).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;

    #[tokio::test]
    async fn identity_is_created_once_and_then_reused() {
        let tmp = TempDir::new("db-identity").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();

        assert!(db.identity().await.unwrap().is_none());
        assert!(matches!(
            db.require_identity().await,
            Err(DbError::NoIdentity)
        ));

        let first = db.ensure_identity(Some("alice".into())).await.unwrap();
        let second = db.ensure_identity(Some("ignored".into())).await.unwrap();
        assert_eq!(first.peer_id, second.peer_id);
        assert_eq!(second.name.as_deref(), Some("alice"));

        let reloaded = db.require_identity().await.unwrap();
        assert_eq!(reloaded.peer_id, first.peer_id);
        assert_eq!(reloaded.secret_key.to_bytes(), first.secret_key.to_bytes());

        db.set_identity_name(Some("ali".into())).await.unwrap();
        assert_eq!(
            db.identity().await.unwrap().unwrap().name.as_deref(),
            Some("ali")
        );

        db.shutdown().await;
    }
}

//! The `invites` table: tokens an inviter issues so a join is authorized.
//!
//! An invite is reusable until it expires: several peers may redeem the same
//! token, and an inviter accepts any join that presents a live one. Invites
//! carry no alias — peers are named later, with `peer rename`.

use rusqlite::{Connection, Row, params};

use super::{Db, DbResult, decode, decode_timestamp};
use crate::model::{InviteToken, Timestamp};

const COLUMNS: &str = "token, created_at, expires_at";

/// A stored invite.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Invite {
    /// The secret the invite ticket carries.
    pub token: InviteToken,
    /// When the invite was issued.
    pub created_at: Timestamp,
    /// When it stops authorizing joins.
    pub expires_at: Timestamp,
}

impl Invite {
    /// Whether the invite still authorizes a join at `now`.
    pub fn is_live(&self, now: Timestamp) -> bool {
        self.expires_at.unix_seconds() > now.unix_seconds()
    }
}

/// Records a new invite.
pub fn insert(
    conn: &Connection,
    token: InviteToken,
    created_at: Timestamp,
    expires_at: Timestamp,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO invites (token, created_at, expires_at)
         VALUES (:token, :created_at, :expires_at)",
        params![
            token.to_string(),
            created_at.unix_seconds(),
            expires_at.unix_seconds(),
        ],
    )?;
    Ok(())
}

/// Looks an invite up by token.
pub fn get(conn: &Connection, token: InviteToken) -> DbResult<Option<Invite>> {
    let sql = format!("SELECT {COLUMNS} FROM invites WHERE token = ?1");
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query(params![token.to_string()])?;
    match rows.next()? {
        Some(row) => Ok(Some(row_to_invite(row)?)),
        None => Ok(None),
    }
}

/// Removes an invite, reporting whether one was present.
pub fn remove(conn: &Connection, token: InviteToken) -> DbResult<bool> {
    let changed = conn.execute(
        "DELETE FROM invites WHERE token = ?1",
        params![token.to_string()],
    )?;
    Ok(changed == 1)
}

/// Deletes every expired invite, returning how many were removed.
pub fn purge_expired(conn: &Connection, now: Timestamp) -> DbResult<usize> {
    let removed = conn.execute(
        "DELETE FROM invites WHERE expires_at <= ?1",
        params![now.unix_seconds()],
    )?;
    Ok(removed)
}

fn row_to_invite(row: &Row<'_>) -> DbResult<Invite> {
    let token: String = row.get(0)?;
    let created_at: i64 = row.get(1)?;
    let expires_at: i64 = row.get(2)?;
    Ok(Invite {
        token: decode("invites.token", &token)?,
        created_at: decode_timestamp("invites.created_at", created_at)?,
        expires_at: decode_timestamp("invites.expires_at", expires_at)?,
    })
}

impl Db {
    /// Records an invite that authorizes joins until `expires_at`.
    pub async fn create_invite(&self, token: InviteToken, expires_at: Timestamp) -> DbResult<()> {
        self.call(move |conn| insert(conn, token, Timestamp::now(), expires_at))
            .await
    }

    /// Looks an invite up by token.
    pub async fn invite(&self, token: InviteToken) -> DbResult<Option<Invite>> {
        self.call(move |conn| get(conn, token)).await
    }

    /// Removes an invite.
    pub async fn remove_invite(&self, token: InviteToken) -> DbResult<bool> {
        self.call(move |conn| remove(conn, token)).await
    }

    /// Deletes every expired invite.
    pub async fn purge_expired_invites(&self) -> DbResult<usize> {
        self.call(|conn| purge_expired(conn, Timestamp::now()))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;

    fn token() -> InviteToken {
        InviteToken::from_bytes([1u8; 32])
    }

    fn at(seconds: i64) -> Timestamp {
        Timestamp::from_unix_seconds(seconds).unwrap()
    }

    #[tokio::test]
    async fn an_invite_round_trips_and_knows_when_it_expires() {
        let tmp = TempDir::new("db-invites").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();

        db.create_invite(token(), at(1_000)).await.unwrap();

        let stored = db.invite(token()).await.unwrap().unwrap();
        assert_eq!(stored.token, token());
        assert_eq!(stored.expires_at, at(1_000));
        assert!(stored.is_live(at(999)));
        assert!(!stored.is_live(at(1_000)), "expiry is exclusive");

        assert!(
            db.invite(InviteToken::from_bytes([2u8; 32]))
                .await
                .unwrap()
                .is_none()
        );
        assert!(db.remove_invite(token()).await.unwrap());
        assert!(db.invite(token()).await.unwrap().is_none());

        db.shutdown().await;
    }

    #[tokio::test]
    async fn purging_removes_only_expired_invites() {
        let tmp = TempDir::new("db-invites-purge").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();

        let past = InviteToken::from_bytes([1u8; 32]);
        let future = InviteToken::from_bytes([2u8; 32]);
        let now = Timestamp::now();
        let soon = Timestamp::from_unix_seconds(now.unix_seconds() + 3_600).unwrap();
        db.create_invite(past, at(1)).await.unwrap();
        db.create_invite(future, soon).await.unwrap();

        assert_eq!(db.purge_expired_invites().await.unwrap(), 1);
        assert!(db.invite(past).await.unwrap().is_none());
        assert!(db.invite(future).await.unwrap().is_some());

        db.shutdown().await;
    }
}

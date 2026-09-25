//! The `peers` table: known endpoints, their local alias and trust state.

use iroh_tickets::endpoint::EndpointTicket;
use rusqlite::{Connection, Row, named_params, params};

use super::{Db, DbResult, decode, decode_timestamp};
use crate::model::{Peer, PeerAlias, PeerId, Timestamp, TrustState};

const COLUMNS: &str = "peer_id, alias, ticket, trusted, accepted_at, last_seen_at";

/// Records a peer's ticket without touching its alias or trust state.
///
/// A new row is untrusted; an existing row keeps its trust and alias, so
/// sending to an ad-hoc ticket can never silently accept — or downgrade — a
/// peer, even when it races with `accept`.
pub fn record_ticket(conn: &Connection, id: PeerId, ticket: &EndpointTicket) -> DbResult<()> {
    conn.execute(
        "INSERT INTO peers (peer_id, alias, ticket, trusted, accepted_at, last_seen_at)
         VALUES (:peer_id, NULL, :ticket, 0, NULL, NULL)
         ON CONFLICT(peer_id) DO UPDATE SET ticket = excluded.ticket",
        named_params! {
            ":peer_id": id.to_string(),
            ":ticket": ticket.to_string(),
        },
    )?;
    Ok(())
}

/// Ensures an untrusted `peers` row exists for `id`, without a ticket.
///
/// A room member without a known ticket still needs a row before
/// `room_members` (which references `peers`) can name it.
pub fn ensure_row(conn: &Connection, id: PeerId) -> DbResult<()> {
    conn.execute(
        "INSERT INTO peers (peer_id, alias, ticket, trusted, accepted_at, last_seen_at)
         VALUES (:peer_id, NULL, NULL, 0, NULL, NULL)
         ON CONFLICT(peer_id) DO NOTHING",
        named_params! { ":peer_id": id.to_string() },
    )?;
    Ok(())
}

/// Whether `id` has been accepted into the trust set.
pub fn is_trusted(conn: &Connection, id: PeerId) -> DbResult<bool> {
    Ok(matches!(
        get_by_id(conn, id)?,
        Some(peer) if peer.trust == TrustState::Trusted
    ))
}

/// Trusts a peer by id, assigning an alias and ticket when supplied.
///
/// The alias and ticket are only overwritten when provided, and the original
/// `accepted_at` timestamp is preserved on repeat calls.
pub fn accept(
    conn: &Connection,
    id: PeerId,
    alias: Option<&PeerAlias>,
    ticket: Option<&EndpointTicket>,
    at: Timestamp,
) -> DbResult<Peer> {
    conn.execute(
        "INSERT INTO peers (peer_id, alias, ticket, trusted, accepted_at, last_seen_at)
         VALUES (:peer_id, :alias, :ticket, 1, :accepted_at, NULL)
         ON CONFLICT(peer_id) DO UPDATE SET
             alias = COALESCE(excluded.alias, peers.alias),
             ticket = COALESCE(excluded.ticket, peers.ticket),
             trusted = 1,
             accepted_at = COALESCE(peers.accepted_at, excluded.accepted_at)",
        named_params! {
            ":peer_id": id.to_string(),
            ":alias": alias.map(PeerAlias::as_str),
            ":ticket": ticket.map(ToString::to_string),
            ":accepted_at": at.unix_seconds(),
        },
    )?;
    get_by_id(conn, id)?.ok_or_else(|| {
        super::DbError::Internal("peer row missing immediately after upsert".to_owned())
    })
}

/// Looks a peer up by id.
pub fn get_by_id(conn: &Connection, id: PeerId) -> DbResult<Option<Peer>> {
    let sql = format!("SELECT {COLUMNS} FROM peers WHERE peer_id = ?1");
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query(params![id.to_string()])?;
    match rows.next()? {
        Some(row) => Ok(Some(row_to_peer(row)?)),
        None => Ok(None),
    }
}

/// Looks a peer up by alias.
pub fn get_by_alias(conn: &Connection, alias: &str) -> DbResult<Option<Peer>> {
    let sql = format!("SELECT {COLUMNS} FROM peers WHERE alias = ?1");
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query(params![alias])?;
    match rows.next()? {
        Some(row) => Ok(Some(row_to_peer(row)?)),
        None => Ok(None),
    }
}

/// Lists every peer, trusted first and then by alias.
pub fn list_all(conn: &Connection) -> DbResult<Vec<Peer>> {
    let sql = format!("SELECT {COLUMNS} FROM peers ORDER BY trusted DESC, alias ASC");
    let mut stmt = conn.prepare_cached(&sql)?;
    collect(&mut stmt.query([])?)
}

/// Lists only trusted peers, ordered by alias.
pub fn list_trusted(conn: &Connection) -> DbResult<Vec<Peer>> {
    let sql = format!("SELECT {COLUMNS} FROM peers WHERE trusted = 1 ORDER BY alias ASC");
    let mut stmt = conn.prepare_cached(&sql)?;
    collect(&mut stmt.query([])?)
}

/// Records that a peer was seen at `at`.
pub fn set_last_seen(conn: &Connection, id: PeerId, at: Timestamp) -> DbResult<()> {
    conn.execute(
        "UPDATE peers SET last_seen_at = ?2 WHERE peer_id = ?1",
        params![id.to_string(), at.unix_seconds()],
    )?;
    Ok(())
}

/// Replaces a peer's alias, reporting whether a row was updated.
///
/// The `alias` column is unique, so the caller must first check that no other
/// peer holds `alias`; a collision would otherwise surface as a SQLite error.
pub fn set_alias(conn: &Connection, id: PeerId, alias: &PeerAlias) -> DbResult<bool> {
    let changed = conn.execute(
        "UPDATE peers SET alias = ?2 WHERE peer_id = ?1",
        params![id.to_string(), alias.as_str()],
    )?;
    Ok(changed == 1)
}

/// Counts trusted peers.
pub fn count_trusted(conn: &Connection) -> DbResult<i64> {
    let count = conn.query_row("SELECT COUNT(*) FROM peers WHERE trusted = 1", [], |row| {
        row.get(0)
    })?;
    Ok(count)
}

/// Removes a peer entirely.
pub fn remove(conn: &Connection, id: PeerId) -> DbResult<bool> {
    let changed = conn.execute(
        "DELETE FROM peers WHERE peer_id = ?1",
        params![id.to_string()],
    )?;
    Ok(changed == 1)
}

fn collect(rows: &mut rusqlite::Rows<'_>) -> DbResult<Vec<Peer>> {
    let mut peers = Vec::new();
    while let Some(row) = rows.next()? {
        peers.push(row_to_peer(row)?);
    }
    Ok(peers)
}

fn row_to_peer(row: &Row<'_>) -> DbResult<Peer> {
    let peer_id: String = row.get(0)?;
    let alias: Option<String> = row.get(1)?;
    let ticket: Option<String> = row.get(2)?;
    let trusted: i64 = row.get(3)?;
    let accepted_at: Option<i64> = row.get(4)?;
    let last_seen_at: Option<i64> = row.get(5)?;

    Ok(Peer {
        id: decode("peers.peer_id", &peer_id)?,
        alias: alias
            .as_deref()
            .map(|a| decode("peers.alias", a))
            .transpose()?,
        ticket: ticket
            .as_deref()
            .map(|t| decode("peers.ticket", t))
            .transpose()?,
        trust: TrustState::from_bool(trusted != 0),
        accepted_at: accepted_at
            .map(|t| decode_timestamp("peers.accepted_at", t))
            .transpose()?,
        last_seen_at: last_seen_at
            .map(|t| decode_timestamp("peers.last_seen_at", t))
            .transpose()?,
    })
}

impl Db {
    /// Records a peer's ticket without changing its trust state.
    pub async fn record_ticket(&self, id: PeerId, ticket: EndpointTicket) -> DbResult<()> {
        self.call(move |conn| record_ticket(conn, id, &ticket))
            .await
    }

    /// Trusts a peer, assigning `alias`/`ticket` when given.
    pub async fn accept_peer(
        &self,
        id: PeerId,
        alias: Option<PeerAlias>,
        ticket: Option<EndpointTicket>,
    ) -> DbResult<Peer> {
        self.call(move |conn| accept(conn, id, alias.as_ref(), ticket.as_ref(), Timestamp::now()))
            .await
    }

    /// Looks a peer up by id.
    pub async fn peer(&self, id: PeerId) -> DbResult<Option<Peer>> {
        self.call(move |conn| get_by_id(conn, id)).await
    }

    /// Whether `id` has been accepted into the trust set.
    pub async fn is_trusted(&self, id: PeerId) -> DbResult<bool> {
        self.call(move |conn| is_trusted(conn, id)).await
    }

    /// Looks a peer up by alias.
    pub async fn peer_by_alias(&self, alias: String) -> DbResult<Option<Peer>> {
        self.call(move |conn| get_by_alias(conn, &alias)).await
    }

    /// Lists every peer.
    pub async fn peers(&self) -> DbResult<Vec<Peer>> {
        self.call(|conn| list_all(conn)).await
    }

    /// Lists trusted peers.
    pub async fn trusted_peers(&self) -> DbResult<Vec<Peer>> {
        self.call(|conn| list_trusted(conn)).await
    }

    /// Records that a peer was seen.
    pub async fn set_peer_last_seen(&self, id: PeerId, at: Timestamp) -> DbResult<()> {
        self.call(move |conn| set_last_seen(conn, id, at)).await
    }

    /// Replaces a peer's alias, reporting whether a row was updated.
    pub async fn set_peer_alias(&self, id: PeerId, alias: PeerAlias) -> DbResult<bool> {
        self.call(move |conn| set_alias(conn, id, &alias)).await
    }

    /// Counts trusted peers.
    pub async fn trusted_peer_count(&self) -> DbResult<i64> {
        self.call(|conn| count_trusted(conn)).await
    }

    /// Removes a peer.
    pub async fn remove_peer(&self, id: PeerId) -> DbResult<bool> {
        self.call(move |conn| remove(conn, id)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;
    use iroh::{EndpointAddr, SecretKey};

    fn ticket() -> EndpointTicket {
        EndpointTicket::new(EndpointAddr::new(SecretKey::generate().public()))
    }

    #[tokio::test]
    async fn accept_makes_a_peer_trusted_and_idempotent() {
        let tmp = TempDir::new("db-peers").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();

        let key = SecretKey::generate();
        let id = PeerId::from_public_key(key.public());
        let alias = PeerAlias::parse("bob").unwrap();
        let ticket = ticket();

        let peer = db
            .accept_peer(id, Some(alias.clone()), Some(ticket.clone()))
            .await
            .unwrap();
        assert_eq!(peer.trust, TrustState::Trusted);
        assert_eq!(peer.alias.as_ref(), Some(&alias));
        assert!(peer.accepted_at.is_some());
        assert_eq!(peer.ticket.as_ref(), Some(&ticket));

        // Re-accepting with no alias keeps the existing one.
        let again = db.accept_peer(id, None, None).await.unwrap();
        assert_eq!(again.alias.as_ref(), Some(&alias));
        assert_eq!(again.accepted_at, peer.accepted_at);

        assert_eq!(db.trusted_peer_count().await.unwrap(), 1);
        assert_eq!(
            db.peer_by_alias("bob".into()).await.unwrap().unwrap().id,
            id
        );
        assert_eq!(db.trusted_peers().await.unwrap().len(), 1);

        db.set_peer_last_seen(id, Timestamp::now()).await.unwrap();
        assert!(db.peer(id).await.unwrap().unwrap().last_seen_at.is_some());

        assert!(db.remove_peer(id).await.unwrap());
        assert_eq!(db.trusted_peer_count().await.unwrap(), 0);

        db.shutdown().await;
    }

    #[tokio::test]
    async fn recording_a_ticket_never_changes_trust_or_alias() {
        let tmp = TempDir::new("db-peers-ticket").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();

        let key = SecretKey::generate();
        let id = PeerId::from_public_key(key.public());
        let alias = PeerAlias::parse("bob").unwrap();
        db.accept_peer(id, Some(alias.clone()), Some(ticket()))
            .await
            .unwrap();

        // A later ticket for an accepted peer keeps its trust and alias.
        let newer = ticket();
        db.record_ticket(id, newer.clone()).await.unwrap();
        let peer = db.peer(id).await.unwrap().unwrap();
        assert_eq!(peer.trust, TrustState::Trusted);
        assert_eq!(peer.alias.as_ref(), Some(&alias));
        assert_eq!(peer.ticket.as_ref(), Some(&newer));

        // A fresh peer recorded from a ticket stays untrusted.
        let other = PeerId::from_public_key(SecretKey::generate().public());
        db.record_ticket(other, ticket()).await.unwrap();
        assert_eq!(
            db.peer(other).await.unwrap().unwrap().trust,
            TrustState::Untrusted
        );

        db.shutdown().await;
    }

    #[tokio::test]
    async fn unknown_aliases_resolve_to_none() {
        let tmp = TempDir::new("db-peers-miss").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();
        assert!(db.peer_by_alias("nobody".into()).await.unwrap().is_none());
        assert!(
            db.peer(PeerId::from_public_key(SecretKey::generate().public()))
                .await
                .unwrap()
                .is_none()
        );
        db.shutdown().await;
    }

    #[tokio::test]
    async fn set_alias_replaces_an_alias_and_reports_a_miss() {
        let tmp = TempDir::new("db-peers-rename").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();

        let id = PeerId::from_public_key(SecretKey::generate().public());
        let alias = PeerAlias::parse("bob").unwrap();
        db.accept_peer(id, Some(alias.clone()), None).await.unwrap();

        let renamed = PeerAlias::parse("robert").unwrap();
        assert!(db.set_peer_alias(id, renamed.clone()).await.unwrap());
        assert_eq!(
            db.peer(id).await.unwrap().unwrap().alias.as_ref(),
            Some(&renamed)
        );
        assert!(db.peer_by_alias("bob".into()).await.unwrap().is_none());
        assert_eq!(
            db.peer_by_alias("robert".into()).await.unwrap().unwrap().id,
            id
        );

        // A peer with no row cannot be renamed.
        let missing = PeerId::from_public_key(SecretKey::generate().public());
        assert!(!db.set_peer_alias(missing, renamed).await.unwrap());

        db.shutdown().await;
    }
}

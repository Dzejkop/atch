//! Sealing and publishing our own messages and membership operations.
//!
//! Sealing advances the Olm sessions with every recipient, so those sessions are stored before
//! anything is published: a crash must never lead to a message key being used twice. One
//! transaction stores the advanced sessions, the sealed message's plaintext in the outbox and
//! our own copy of the message; then the envelope is published and leaves the outbox. Whatever
//! a crash leaves in the outbox is sealed again (with fresh keys) and published on start under
//! the same envelope id, so receivers that got it the first time see a duplicate and drop it.
//!
//! Recipients are the room's members in our current view. The Olm lock is held from sealing
//! until publishing, so envelopes enter our log in the order their keys were used.

use std::time::Duration;

use tracing::warn;

use super::Daemon;
use super::events::EventError;
use crate::crypto::{Account, Recipient};
use crate::ids::RoomId;
use crate::model::{Message, RoomState};
use crate::store::{NewMessage, Tx};
use crate::wire::{Envelope, RoomOp};

/// How long a handler waits for the event loop to apply its own membership operation.
const OWN_OPERATION_TIMEOUT: Duration = Duration::from_secs(30);

impl Daemon {
    /// Seals each `(envelope id, CBOR body)` as one envelope for the room's current members,
    /// stores them in the outbox (with `record`, our own copy of the message, in the same
    /// transaction) and publishes them in order. Returns the stored `record`.
    pub(super) async fn send_bodies(
        &self,
        room: RoomId,
        bodies: Vec<([u8; 32], Vec<u8>)>,
        record: Option<NewMessage>,
    ) -> Result<Option<Message>, EventError> {
        let olm = self.olm.lock().await;
        let mut tx = self.store.begin().await?;
        let mut sealed = Vec::with_capacity(bodies.len());
        for (id, body) in &bodies {
            let envelope = self.seal(&olm, &mut tx, room, *id, body).await?;
            let seq = tx.queue_outgoing(room, *id, body).await?;
            sealed.push((seq, envelope));
        }
        let message = match &record {
            Some(new) => tx.insert_message(new).await?,
            None => None,
        };
        tx.commit().await?;
        for (seq, envelope) in sealed {
            self.node.publish(room, RoomOp::Message(envelope)).await?;
            self.store.sent(seq).await?;
        }
        Ok(message)
    }

    /// Sends one message of ours (`record`) as a single envelope. Our display name goes out
    /// first if the room's members have not seen it (the debounced announcer may not have run
    /// yet), so a member added a moment ago never gets a message from a nameless author.
    pub(super) async fn send_message(
        &self,
        room: RoomId,
        envelope_id: [u8; 32],
        body: Vec<u8>,
        record: NewMessage,
    ) -> Result<Option<Message>, EventError> {
        if let Some(row) = self.store.room(room).await? {
            self.announce_room(&row).await?;
        }
        self.send_bodies(room, vec![(envelope_id, body)], Some(record))
            .await
    }

    /// Publishes what a previous run sealed but perhaps never published, sealing it again.
    pub(super) async fn flush_outbox(&self) -> Result<(), EventError> {
        for outgoing in self.store.outgoing().await? {
            let joined = self
                .store
                .room(outgoing.room)
                .await?
                .is_some_and(|row| row.state == RoomState::Joined);
            let olm = self.olm.lock().await;
            let mut tx = self.store.begin().await?;
            let sealed = match joined {
                true => {
                    self.seal(
                        &olm,
                        &mut tx,
                        outgoing.room,
                        outgoing.envelope_id,
                        &outgoing.body,
                    )
                    .await
                }
                false => Err(EventError::NotPermitted("not in the room".into())),
            };
            let envelope = match sealed {
                Ok(envelope) => envelope,
                Err(EventError::NotPermitted(reason)) => {
                    drop(tx);
                    warn!(room = %outgoing.room.short(), "dropping a queued message: {reason}");
                    self.store.sent(outgoing.seq).await?;
                    continue;
                }
                Err(err) => return Err(err),
            };
            tx.commit().await?;
            self.node
                .publish(outgoing.room, RoomOp::Message(envelope))
                .await?;
            self.store.sent(outgoing.seq).await?;
        }
        Ok(())
    }

    /// Publishes a membership operation. If `wait`, returns only once the event loop applied
    /// it (never wait from the event loop itself).
    pub(super) async fn publish_membership(
        &self,
        room: RoomId,
        op: RoomOp,
        wait: bool,
    ) -> Result<(), EventError> {
        let mut progress = self.progress.subscribe();
        let published = self.node.publish(room, op).await?;
        if !wait {
            return Ok(());
        }
        let applied = async {
            loop {
                let done = self.store.processed(room, self.me()).await?;
                if done.is_some_and(|done| done >= published.seq) {
                    return Ok(());
                }
                if progress.changed().await.is_err() {
                    return Err(EventError::Stalled);
                }
            }
        };
        tokio::time::timeout(OWN_OPERATION_TIMEOUT, applied)
            .await
            .map_err(|_| EventError::Stalled)?
    }

    /// Seals one body for the room's current members (other than us), advancing and storing
    /// the sessions with each inside `tx`.
    async fn seal(
        &self,
        olm: &Account,
        tx: &mut Tx,
        room: RoomId,
        id: [u8; 32],
        body: &[u8],
    ) -> Result<Envelope, EventError> {
        let me = self.me();
        let roster = tx
            .roster(room)
            .await?
            .filter(|roster| roster.is_member(me))
            .ok_or_else(|| {
                EventError::NotPermitted(format!("not a member of room {}", room.short()))
            })?;
        let mut recipients = Vec::with_capacity(roster.members.len());
        for (member, keys) in roster.members {
            if member == me {
                continue;
            }
            let sessions = olm.load_sessions(&tx.sessions(room, member).await?)?;
            recipients.push(Recipient {
                member,
                keys,
                sessions,
            });
        }
        let (envelope, skipped) = olm.seal(room, me, id, Some(body), &mut recipients)?;
        for member in skipped {
            warn!(room = %room.short(), member = %member.short(),
                "not encrypting to a member whose keys are unusable");
        }
        for recipient in &recipients {
            tx.save_sessions(
                room,
                recipient.member,
                &olm.pickle_sessions(&recipient.sessions),
            )
            .await?;
        }
        Ok(envelope)
    }
}

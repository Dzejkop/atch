//! Sealing and publishing our own messages and membership operations.
//!
//! Sending a message queues it in the outbox, in one transaction with our own copy of it, for
//! the room's members in our view at that moment (each at its membership generation). The
//! room's queue is then published oldest first: each message is sealed (advancing the Olm
//! sessions, which are stored before anything is published, so a crash never leads to a message
//! key being used twice), published, and leaves the queue. A message that was sealed but perhaps
//! not published (the publish failed, or we crashed) is sealed again, with fresh keys, under the
//! same envelope id, so receivers that got it the first time see a duplicate and drop it. Each
//! seal is for the message's own recipients that are still members in the same generation: a
//! member added (or readmitted) after the message was sent never gets it, one that left or was
//! removed since does not either.
//!
//! A room's queue is published in order and stops at the first failure, so a newer message
//! never overtakes an older one; a failure is retried with backoff by [`Daemon::outbox_retrier`]
//! (and on start), each room on its own. The Olm lock is held from sealing until publishing, so
//! envelopes enter our log in the order their keys were used.

use std::sync::Arc;
use std::time::Duration;

use tracing::warn;

use super::Daemon;
use super::events::EventError;
use crate::crypto::{Account, Recipient};
use crate::ids::{MemberId, RoomId};
use crate::model::Message;
use crate::store::{NewMessage, Outgoing, Tx};
use crate::wire::{Envelope, RoomOp};

/// How long a handler waits for the event loop to apply its own membership operation.
const OWN_OPERATION_TIMEOUT: Duration = Duration::from_secs(30);

/// Waits before retrying to publish the outbox after a failure; the last one repeats until
/// it is empty.
const OUTBOX_RETRY_DELAYS: [Duration; 5] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(5),
    Duration::from_secs(10),
    Duration::from_secs(30),
];

impl Daemon {
    /// Queues each `(envelope id, CBOR body)` for the room's current members (with `record`,
    /// our own copy of the message, in the same transaction) and publishes the room's queue.
    /// Returns the stored `record`. A failure to publish is not an error: the message is
    /// queued and published by the retry loop.
    pub(super) async fn send_bodies(
        &self,
        room: RoomId,
        bodies: Vec<([u8; 32], Vec<u8>)>,
        record: Option<NewMessage>,
    ) -> Result<Option<Message>, EventError> {
        let me = self.me();
        let mut tx = self.store.begin().await?;
        let roster = tx
            .roster(room)
            .await?
            .filter(|roster| roster.is_member(me))
            .ok_or_else(|| {
                EventError::NotPermitted(format!("not a member of room {}", room.short()))
            })?;
        let recipients: Vec<_> = roster
            .members()
            .filter(|(member, _)| *member != me)
            .map(|(member, entry)| (member, entry.generation))
            .collect();
        for (id, body) in &bodies {
            tx.queue_outgoing(room, *id, body, &recipients).await?;
        }
        let message = match &record {
            Some(new) => tx.insert_message(new).await?,
            None => None,
        };
        tx.commit().await?;
        if let Err(err) = self.flush_room(room).await {
            warn!(room = %room.short(), "cannot publish yet, retrying later: {err}");
            self.outbox_retry.notify_one();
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

    /// Seals and publishes `room`'s queued messages, oldest first, stopping at the first that
    /// fails (later ones must not overtake it). One that can no longer be sent (we are not a
    /// member) is dropped.
    pub(super) async fn flush_room(&self, room: RoomId) -> Result<(), EventError> {
        let olm = self.olm.lock().await;
        loop {
            let mut tx = self.store.begin().await?;
            let Some(outgoing) = tx.next_outgoing(room).await? else {
                return Ok(());
            };
            let envelope = match self.seal(&olm, &mut tx, room, &outgoing).await {
                Ok(envelope) => envelope,
                Err(EventError::NotPermitted(reason)) => {
                    warn!(room = %room.short(), "dropping a queued message: {reason}");
                    tx.unqueue(outgoing.seq).await?;
                    tx.commit().await?;
                    continue;
                }
                Err(err) => return Err(err),
            };
            tx.commit().await?;
            self.node.publish(room, RoomOp::Message(envelope)).await?;
            self.store.sent(outgoing.seq).await?;
        }
    }

    /// Publishes every room's queue (see [`Self::flush_room`]); a room that fails does not
    /// hold up the others. Returns whether all of them are empty now.
    pub(super) async fn flush_outbox(&self) -> bool {
        let rooms = match self.store.outbox_rooms().await {
            Ok(rooms) => rooms,
            Err(err) => {
                warn!("cannot list queued messages: {err}");
                return false;
            }
        };
        let mut flushed = true;
        for room in rooms {
            if let Err(err) = self.flush_room(room).await {
                warn!(room = %room.short(), "cannot publish queued messages: {err}");
                flushed = false;
            }
        }
        flushed
    }

    /// Once woken (a publish failed), publishes the outbox again after
    /// [`OUTBOX_RETRY_DELAYS`] until it is empty.
    pub(super) async fn outbox_retrier(self: Arc<Self>) {
        loop {
            self.outbox_retry.notified().await;
            let last = OUTBOX_RETRY_DELAYS[OUTBOX_RETRY_DELAYS.len() - 1];
            for delay in OUTBOX_RETRY_DELAYS
                .into_iter()
                .chain(std::iter::repeat(last))
            {
                tokio::time::sleep(delay).await;
                if self.flush_outbox().await {
                    break;
                }
            }
        }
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
        if let RoomOp::Add { member, .. } = &op {
            // The new member syncs the room with us as soon as it sees its `Add`.
            let member = MemberId::from_bytes(member.into_array());
            self.node.allow(room, &[member]).await?;
        }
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

    /// Seals a queued message for those of its recipients that are still members in the same
    /// generation, advancing and storing the sessions with each inside `tx`.
    async fn seal(
        &self,
        olm: &Account,
        tx: &mut Tx,
        room: RoomId,
        outgoing: &Outgoing,
    ) -> Result<Envelope, EventError> {
        let me = self.me();
        let not_member =
            || EventError::NotPermitted(format!("not a member of room {}", room.short()));
        let roster = tx.roster(room).await?.ok_or_else(not_member)?;
        let generation = roster.current(me).ok_or_else(not_member)?.generation;
        let mut recipients = Vec::with_capacity(outgoing.recipients.len());
        for (member, sent_for) in &outgoing.recipients {
            let Some(entry) = roster.current(*member) else {
                continue;
            };
            if entry.generation != *sent_for {
                continue;
            }
            let sessions = olm.load_sessions(&tx.sessions(room, *member).await?)?;
            recipients.push(Recipient {
                member: *member,
                keys: entry.keys,
                sessions,
            });
        }
        let (envelope, skipped) = olm.seal(
            room,
            me,
            generation,
            outgoing.envelope_id,
            Some(&outgoing.body),
            &mut recipients,
        )?;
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

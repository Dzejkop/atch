//! Applying room operations: membership changes, and opening encrypted messages.
//!
//! Each author's operations arrive in log order, at least once. Decrypting consumes Olm keys,
//! so an operation's effect (a message, a name, a file part, a membership change, a parked
//! message), the sessions it advanced and the (room, author) high-water mark are stored in one
//! transaction before the operation is acknowledged; an operation at or below the mark is
//! skipped. Operations are applied whatever our own state in the room, so the member list stays
//! right while we are joining or after we rejoin.
//!
//! A message is accepted only from a member in our current view. One from a removed member or
//! one that left is dropped. One from an author we have not seen added yet (the owner's log
//! syncs independently of the author's) is parked and retried, in arrival order, once the
//! owner's `Add` of it arrives.
//!
//! A message from a member that our sessions cannot decrypt means the sessions are out of step:
//! it is dropped (so the log does not stall), and we start a fresh session with that member and
//! send it a body-less nudge on it, at most once per [`NUDGE_INTERVAL`] per (room, member).

use std::time::{Duration, Instant};

use tracing::{debug, info, warn};

use super::Daemon;
use super::events::EventError;
use super::files::Start;
use crate::crypto::{self, Account, Opened, Recipient};
use crate::ids::{MemberId, MessageId, RoomId};
use crate::membership::Change;
use crate::model::{Event, MemberState, Message, clean_name};
use crate::store::{NewMessage, RoomRow, StoreError, Tx};
use crate::wire::{self, Envelope, MemberKeys, RoomOp, Wire};

/// Least time between two nudges to the same member in the same room.
pub(super) const NUDGE_INTERVAL: Duration = Duration::from_secs(30);

/// What a received message changed, to act on once its transaction committed.
#[derive(Default)]
struct Received {
    /// Messages delivered (a text, or a file that is now complete).
    messages: Vec<Message>,
    /// The author announced its name.
    renamed: bool,
    /// Our sessions with the author could not decrypt it.
    wedged: bool,
}

impl Daemon {
    pub(super) async fn on_operation(
        &self,
        room: RoomId,
        author: MemberId,
        seq: u64,
        sent_at_ms: u64,
        op: &RoomOp,
    ) -> Result<(), EventError> {
        let Some(row) = self.store.room(room).await? else {
            return Ok(());
        };
        match op {
            RoomOp::Message(envelope) => {
                self.on_envelope(&row, author, seq, sent_at_ms, envelope)
                    .await
            }
            op => self.on_membership(&row, author, seq, sent_at_ms, op).await,
        }
    }

    async fn on_membership(
        &self,
        row: &RoomRow,
        author: MemberId,
        seq: u64,
        sent_at_ms: u64,
        op: &RoomOp,
    ) -> Result<(), EventError> {
        let room = row.id;
        let outcome = {
            let _olm = self.olm.lock().await;
            let mut tx = self.store.begin().await?;
            if already_processed(&mut tx, room, author, seq).await? {
                return Ok(());
            }
            let mut roster = tx.roster(room).await?.ok_or(StoreError::Corrupt {
                column: "rooms.id",
                value: format!("{room} vanished"),
            })?;
            let outcome = roster.apply(author, op);
            if let Ok(change) = &outcome {
                tx.apply_change(room, row.owner, change, sent_at_ms).await?;
                match change {
                    Change::Added { member, .. } if *member != self.me() => {
                        // Our name has to reach the new member.
                        tx.clear_announced_name(room).await?;
                    }
                    Change::Added { .. } => {}
                    Change::Removed { member } | Change::Left { member } => {
                        tx.drop_sessions(room, *member).await?;
                        tx.drop_parked(room, *member).await?;
                    }
                }
            }
            tx.mark_processed(room, author, seq).await?;
            tx.commit().await?;
            outcome
        };
        let change = match outcome {
            Ok(change) => change,
            Err(ignored) => {
                debug!(room = %room.short(), author = %author.short(),
                    "ignoring membership operation: {ignored:?}");
                return Ok(());
            }
        };
        info!(room = %room.short(), "membership: {change:?}");
        self.publish_event(Event::MembersChanged {
            room: self.room_ref(room).await?,
        });
        let me = self.me();
        match change {
            Change::Added { member, keys } if member == me => {
                if keys != self.olm.lock().await.keys() {
                    // Others would encrypt to keys we cannot use: the owner erred or lies.
                    warn!(room = %room.short(),
                        "the owner added us with keys that are not ours; we cannot read the room");
                }
                self.on_admitted(room).await
            }
            Change::Added { .. } => {
                self.announce.notify_one();
                self.drain_parked(room).await
            }
            Change::Removed { member } if member == me => self.on_gone(room, true).await,
            Change::Left { member } if member == me => self.on_gone(room, false).await,
            // Its knock to come back may have arrived before its leave.
            Change::Left { member } => self.admit_waiting(room, Some(member)).await.map(drop),
            Change::Removed { .. } => Ok(()),
        }
    }

    async fn on_envelope(
        &self,
        row: &RoomRow,
        author: MemberId,
        seq: u64,
        sent_at_ms: u64,
        envelope: &Envelope,
    ) -> Result<(), EventError> {
        let room = row.id;
        if author == self.me() {
            // Stored when we sent it; it is not sealed for us anyway.
            let mut tx = self.store.begin().await?;
            tx.mark_processed(room, author, seq).await?;
            return Ok(tx.commit().await?);
        }
        let received = {
            let mut olm = self.olm.lock().await;
            let mut tx = self.store.begin().await?;
            if already_processed(&mut tx, room, author, seq).await? {
                return Ok(());
            }
            let keys = tx
                .roster(room)
                .await?
                .and_then(|roster| roster.members.get(&author).copied());
            let received = match keys {
                Some(keys) => {
                    self.open(&mut olm, &mut tx, room, author, &keys, sent_at_ms, envelope)
                        .await?
                }
                None => {
                    self.hold(&mut tx, room, author, sent_at_ms, envelope)
                        .await?;
                    Received::default()
                }
            };
            tx.mark_processed(room, author, seq).await?;
            tx.commit().await?;
            received
        };
        self.after_receiving(room, author, received).await;
        Ok(())
    }

    /// A message from someone who is not a member in our view: parked if it may still become
    /// one, dropped if it was removed or left.
    async fn hold(
        &self,
        tx: &mut Tx,
        room: RoomId,
        author: MemberId,
        sent_at_ms: u64,
        envelope: &Envelope,
    ) -> Result<(), EventError> {
        match tx.member_state(room, author).await? {
            Some(MemberState::Removed | MemberState::Left) => {
                debug!(room = %room.short(), author = %author.short(),
                    "dropping a message from a former member");
            }
            _ => {
                let dropped = tx
                    .park(room, author, sent_at_ms, &wire::encode(envelope)?)
                    .await?;
                debug!(room = %room.short(), author = %author.short(),
                    "parked a message until its author is added");
                if dropped > 0 {
                    warn!(room = %room.short(), "dropped {dropped} parked messages (too many)");
                }
            }
        }
        Ok(())
    }

    /// Retries parked messages of authors that are members now, oldest first per author.
    pub(super) async fn drain_parked(&self, room: RoomId) -> Result<(), EventError> {
        for author in self.store.parked_authors(room).await? {
            while let Some(parked) = self.store.next_parked(room, author).await? {
                let received = {
                    let mut olm = self.olm.lock().await;
                    let mut tx = self.store.begin().await?;
                    let keys = tx
                        .roster(room)
                        .await?
                        .and_then(|roster| roster.members.get(&author).copied());
                    let Some(keys) = keys else {
                        break; // Not a member (yet): keep it parked.
                    };
                    let received = match wire::decode::<Envelope>(&parked.envelope) {
                        Ok(envelope) => {
                            self.open(
                                &mut olm,
                                &mut tx,
                                room,
                                author,
                                &keys,
                                parked.sent_at_ms,
                                &envelope,
                            )
                            .await?
                        }
                        Err(err) => {
                            warn!(room = %room.short(), "dropping corrupt parked message: {err}");
                            Received::default()
                        }
                    };
                    tx.unpark(parked.seq).await?;
                    tx.commit().await?;
                    received
                };
                self.after_receiving(room, author, received).await;
            }
        }
        Ok(())
    }

    /// Opens a member's envelope and applies its body, all inside `tx`.
    #[allow(clippy::too_many_arguments)]
    async fn open(
        &self,
        olm: &mut Account,
        tx: &mut Tx,
        room: RoomId,
        author: MemberId,
        keys: &MemberKeys,
        sent_at_ms: u64,
        envelope: &Envelope,
    ) -> Result<Received, EventError> {
        let mut sessions = olm.load_sessions(&tx.sessions(room, author).await?)?;
        let opened = olm.open(room, author, keys, self.me(), envelope, &mut sessions);
        if opened != Opened::NotForUs {
            tx.save_sessions(room, author, &olm.pickle_sessions(&sessions))
                .await?;
        }
        let mut received = Received::default();
        let id = MessageId::derive(room, author, &envelope.id.into_array());
        match opened {
            Opened::Body(bytes) => match wire::decode::<Wire>(&bytes) {
                Ok(wire) => {
                    self.apply_wire(tx, room, id, author, sent_at_ms, wire, &mut received)
                        .await?;
                }
                Err(err) => warn!(message = %id.short(), "undecodable message body: {err}"),
            },
            Opened::Nudge => debug!(room = %room.short(), author = %author.short(), "nudged"),
            Opened::NotForUs => {
                debug!(message = %id.short(), "not sealed for us (sent before we were added?)");
            }
            Opened::Tampered => {
                warn!(message = %id.short(), author = %author.short(),
                    "dropping a message whose body does not authenticate");
            }
            Opened::Undecryptable(reason) => {
                warn!(message = %id.short(), author = %author.short(),
                    "cannot decrypt a message: {reason}");
                received.wedged = true;
            }
        }
        Ok(received)
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_wire(
        &self,
        tx: &mut Tx,
        room: RoomId,
        id: MessageId,
        author: MemberId,
        sent_at_ms: u64,
        wire: Wire,
        received: &mut Received,
    ) -> Result<(), EventError> {
        let message = match wire {
            Wire::Profile { name } => {
                if let Some(name) = clean_name(&name) {
                    tx.set_member_name(room, author, &name).await?;
                    received.renamed = true;
                }
                None
            }
            Wire::Text { body } => {
                let new = NewMessage {
                    id,
                    room,
                    author,
                    sent_at_ms,
                    text: Some(body),
                    file: None,
                };
                tx.insert_message(&new).await?
            }
            Wire::FileStart {
                name,
                size,
                blake3,
                chunks,
                caption,
                data,
            } => {
                let start = Start {
                    id,
                    room,
                    author,
                    sent_at_ms,
                    name: &name,
                    size,
                    chunks,
                    blake3: blake3.into_array(),
                    caption: caption.as_deref(),
                    data: &data,
                };
                self.on_file_start(tx, &start).await?
            }
            Wire::FileChunk { file, index, data } => {
                let file = MessageId::derive(room, author, &file.into_array());
                self.on_file_chunk(tx, room, author, file, index, &data)
                    .await?
            }
        };
        received.messages.extend(message);
        Ok(())
    }

    async fn after_receiving(&self, room: RoomId, author: MemberId, received: Received) {
        for message in received.messages {
            self.publish_event(Event::Message { message });
        }
        if received.renamed {
            match self.room_ref(room).await {
                Ok(room) => self.publish_event(Event::MembersChanged { room }),
                Err(err) => warn!("cannot read room: {err}"),
            }
        }
        if received.wedged
            && let Err(err) = self.nudge(room, author).await
        {
            warn!(room = %room.short(), member = %author.short(), "cannot nudge: {err}");
        }
    }

    /// Starts a fresh session with `peer` and publishes a body-less envelope on it, so the
    /// peer switches to it (see the module docs).
    async fn nudge(&self, room: RoomId, peer: MemberId) -> Result<(), EventError> {
        {
            let mut nudged = self
                .nudged
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let now = Instant::now();
            if nudged
                .get(&(room, peer))
                .is_some_and(|last| now.duration_since(*last) < NUDGE_INTERVAL)
            {
                return Ok(());
            }
            nudged.insert((room, peer), now);
        }
        let olm = self.olm.lock().await;
        let mut tx = self.store.begin().await?;
        let Some(roster) = tx.roster(room).await? else {
            return Ok(());
        };
        let Some(keys) = roster.members.get(&peer).copied() else {
            return Ok(());
        };
        if !roster.is_member(self.me()) {
            return Ok(());
        }
        let mut sessions = olm.load_sessions(&tx.sessions(room, peer).await?)?;
        olm.restart(&keys, &mut sessions)?;
        let mut recipients = vec![Recipient {
            member: peer,
            keys,
            sessions,
        }];
        let (envelope, _) =
            olm.seal(room, self.me(), crypto::random_id()?, None, &mut recipients)?;
        tx.save_sessions(room, peer, &olm.pickle_sessions(&recipients[0].sessions))
            .await?;
        tx.commit().await?;
        info!(room = %room.short(), member = %peer.short(), "nudging with a fresh session");
        self.node.publish(room, RoomOp::Message(envelope)).await?;
        Ok(())
    }
}

/// Whether `author`'s operation at `seq` in `room` was processed already.
async fn already_processed(
    tx: &mut Tx,
    room: RoomId,
    author: MemberId,
    seq: u64,
) -> Result<bool, StoreError> {
    let done = tx.processed(room, author).await?;
    if done.is_some_and(|done| seq <= done) {
        return Ok(true);
    }
    let expected = done.map_or(0, |done| done + 1);
    if seq != expected {
        warn!(room = %room.short(), author = %author.short(),
            "log position {seq} follows {done:?}: operations were skipped");
    }
    Ok(false)
}

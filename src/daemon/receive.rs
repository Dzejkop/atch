//! Applying room operations: membership changes, and opening encrypted messages.
//!
//! Each author's operations arrive in log order, at least once. Decrypting consumes Olm keys,
//! so an operation's effect (a message, a name, a file offer, a membership change with the
//! change of our own room state it implies, a parked operation), the sessions it advanced and
//! the (room, author) high-water mark are stored in one transaction before the operation is
//! acknowledged; an operation at or below the mark is skipped. What is not durable (events,
//! opening and closing node subscriptions, knocking) happens after the commit; a crash in
//! between is made up for on start, which works from the committed state (see `events.rs`).
//! Operations are applied whatever our own state in the room, so the member list stays right
//! while we are joining or after we rejoin.
//!
//! A message, and a `Leave`, name the membership generation of their author they were sent in
//! (see [`crate::membership`]). A message of the author's current generation is opened; one of
//! a generation that is over (the author left, was removed or was readmitted since) is dropped.
//! One of a generation whose `Add` we have not seen yet (the owner's log syncs independently of
//! the author's) is parked, and so is everything after it from that author (also a `Leave`), so
//! an author's operations are always applied in log order. Once that `Add` arrives, the author's
//! parked operations are applied, oldest first, each selected and removed in the transaction
//! that applies it. The event processor is the only one to park and to drain, so nothing is
//! applied twice.
//!
//! A message from a member that our sessions cannot decrypt means the sessions are out of step:
//! it is dropped (so the log does not stall), and we start a fresh session with that member and
//! send it a body-less nudge on it, at most once per [`NUDGE_INTERVAL`] per (room, member).
//!
//! Sessions belong to one generation: when a member's membership starts again or ends, our
//! sessions with it are dropped (with everyone in the room, when it is our own), as the other
//! side does, so nobody encrypts on a session the other side no longer has.

use std::time::{Duration, Instant};

use tracing::{debug, info, warn};

use super::Daemon;
use super::events::EventError;
use crate::crypto::{self, Account, Opened, Recipient};
use crate::files;
use crate::ids::{BlobId, InviteId, MemberId, MessageId, RoomId};
use crate::membership::{Change, Ignored, Standing};
use crate::model::{Event, FileStatus, Message, RoomState, clean_name};
use crate::store::{NewMessage, RoomRow, StoreError, StoredFile, Tx};
use crate::wire::{self, Envelope, MemberKeys, RoomOp, Wire};

/// Least time between two nudges to the same member in the same room.
pub(super) const NUDGE_INTERVAL: Duration = Duration::from_secs(30);

/// What applying one operation did, to act on once its transaction committed.
enum Applied {
    /// A membership change, with the change of our own room state committed with it.
    Membership {
        change: Change,
        transition: Option<Transition>,
    },
    /// A message from a member was opened.
    Received(Received),
    /// The operation has to wait for an `Add` of its author (see the module docs).
    Parked,
    /// Nothing to act on (ignored, or dropped).
    Nothing,
}

/// A change of our own state in a room, committed with the membership change that caused it;
/// the node's subscriptions follow it after the commit.
pub(super) enum Transition {
    /// We were added. `invite`: the invite we knocked on; `joined`: we were joining.
    Admitted {
        invite: Option<InviteId>,
        joined: bool,
    },
    /// We were removed or left. `invite`: the invite we knocked on; `ejected`: removed while
    /// joined.
    Gone {
        invite: Option<InviteId>,
        ejected: bool,
    },
}

/// What a received message changed, to act on once its transaction committed.
#[derive(Default)]
struct Received {
    /// Messages delivered (a text, or a file offer).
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
        if self.store.room(room).await?.is_none() {
            return Ok(());
        }
        let parkable = matches!(op, RoomOp::Message(_) | RoomOp::Leave { .. });
        if parkable {
            // Whatever of the author's is parked and can be applied goes first (normally done
            // right after the `Add` that allows it; this catches up if that failed).
            self.drain_parked(room, author).await?;
        }
        // A membership change may change our room state and subscriptions.
        let lifecycle = match op {
            RoomOp::Message(_) => None,
            _ => Some(self.lifecycle.lock().await),
        };
        let applied = {
            let mut olm = self.olm.lock().await;
            let mut tx = self.store.begin().await?;
            if already_processed(&mut tx, room, author, seq).await? {
                return Ok(());
            }
            let applied = if author == self.me() && matches!(op, RoomOp::Message(_)) {
                // Stored when we sent it; it is not sealed for us anyway.
                Applied::Nothing
            } else if parkable && tx.has_parked(room, author).await? {
                Applied::Parked
            } else {
                self.apply_op(&mut olm, &mut tx, room, author, sent_at_ms, op)
                    .await?
            };
            if let Applied::Parked = applied {
                park(&mut tx, room, author, sent_at_ms, op).await?;
            }
            tx.mark_processed(room, author, seq).await?;
            tx.commit().await?;
            applied
        };
        let added = match &applied {
            Applied::Membership {
                change: Change::Added { member, .. },
                ..
            } if *member != self.me() => Some(*member),
            _ => None,
        };
        self.after(room, author, applied).await?;
        drop(lifecycle);
        if let Some(member) = added {
            self.drain_parked(room, member).await?;
        }
        Ok(())
    }

    /// Applies `author`'s parked operations in `room` that can be applied now, oldest first,
    /// each in the transaction that removes it from the queue.
    pub(super) async fn drain_parked(
        &self,
        room: RoomId,
        author: MemberId,
    ) -> Result<(), EventError> {
        loop {
            let applied = {
                let mut olm = self.olm.lock().await;
                let mut tx = self.store.begin().await?;
                let Some(parked) = tx.next_parked(room, author).await? else {
                    return Ok(());
                };
                let applied = match wire::decode::<RoomOp>(&parked.op) {
                    Ok(op) => {
                        self.apply_op(&mut olm, &mut tx, room, author, parked.sent_at_ms, &op)
                            .await?
                    }
                    Err(err) => {
                        warn!(room = %room.short(), "dropping a corrupt parked operation: {err}");
                        Applied::Nothing
                    }
                };
                if let Applied::Parked = applied {
                    // Still waiting (nothing was written).
                    return Ok(());
                }
                tx.unpark(parked.seq).await?;
                tx.commit().await?;
                applied
            };
            self.after(room, author, applied).await?;
        }
    }

    /// Applies what every room has parked that can be applied (on start: a previous run may
    /// have stopped before it did). Failures are logged; the operations stay parked.
    pub(super) async fn drain_all_parked(&self) {
        let rooms = match self.store.room_rows().await {
            Ok(rows) => rows,
            Err(err) => return warn!("cannot list rooms: {err}"),
        };
        for row in rooms {
            let authors = match self.store.parked_authors(row.id).await {
                Ok(authors) => authors,
                Err(err) => {
                    warn!(room = %row.id.short(), "cannot list parked operations: {err}");
                    continue;
                }
            };
            for author in authors {
                if let Err(err) = self.drain_parked(row.id, author).await {
                    warn!(room = %row.id.short(), "cannot apply parked operations: {err}");
                }
            }
        }
    }

    /// Applies one operation inside `tx`. Writes nothing if the outcome is [`Applied::Parked`].
    async fn apply_op(
        &self,
        olm: &mut Account,
        tx: &mut Tx,
        room: RoomId,
        author: MemberId,
        sent_at_ms: u64,
        op: &RoomOp,
    ) -> Result<Applied, EventError> {
        let mut roster = tx.roster(room).await?.ok_or(StoreError::Corrupt {
            column: "rooms.id",
            value: format!("{room} vanished"),
        })?;
        if let RoomOp::Message(envelope) = op {
            return Ok(match roster.standing(author, envelope.generation) {
                Standing::Member(keys) => {
                    let received = self
                        .open(olm, tx, room, author, &keys, sent_at_ms, envelope)
                        .await?;
                    Applied::Received(received)
                }
                Standing::Ahead => Applied::Parked,
                Standing::Gone => {
                    debug!(room = %room.short(), author = %author.short(),
                        "dropping a message from a membership that is over");
                    Applied::Nothing
                }
            });
        }
        match roster.apply(author, op) {
            Ok(change) => {
                let transition = self.record_change(tx, room, &change, sent_at_ms).await?;
                Ok(Applied::Membership { change, transition })
            }
            Err(Ignored::Ahead) => Ok(Applied::Parked),
            Err(ignored) => {
                debug!(room = %room.short(), author = %author.short(),
                    "ignoring membership operation: {ignored:?}");
                Ok(Applied::Nothing)
            }
        }
    }

    /// Stores a membership change and what goes with it: sessions, join requests and, if it
    /// is about us, our room state.
    pub(super) async fn record_change(
        &self,
        tx: &mut Tx,
        room: RoomId,
        change: &Change,
        sent_at_ms: u64,
    ) -> Result<Option<Transition>, EventError> {
        let me = self.me();
        let row = tx.room(room).await?.ok_or(StoreError::Corrupt {
            column: "rooms.id",
            value: format!("{room} vanished"),
        })?;
        tx.apply_change(room, row.owner, change, sent_at_ms).await?;
        match *change {
            Change::Added {
                member, generation, ..
            } => {
                // Its knocks (on our invites, if we own the room) are settled.
                tx.settle_knocks(room, member).await?;
                if member != me {
                    tx.drop_sessions(room, member).await?;
                    // Our name has to reach the new member.
                    tx.clear_announced_name(room).await?;
                    return Ok(None);
                }
                if generation > 0 {
                    tx.drop_room_sessions(room).await?;
                }
                let name = self.identity().name().to_owned();
                tx.set_member_name(room, me, &name).await?;
                if row.join_invite.is_some() {
                    tx.set_join_invite(room, None).await?;
                }
                let joined = row.state == RoomState::Joining;
                if joined {
                    tx.set_room_state(room, RoomState::Joined).await?;
                }
                Ok(Some(Transition::Admitted {
                    invite: row.join_invite,
                    joined,
                }))
            }
            Change::Removed { member } | Change::Left { member } if member == me => {
                tx.drop_room_sessions(room).await?;
                let removed = matches!(change, Change::Removed { .. });
                Ok(end_membership(tx, &row, removed).await?)
            }
            Change::Removed { member } | Change::Left { member } => {
                tx.drop_sessions(room, member).await?;
                Ok(None)
            }
        }
    }

    /// Acts on what an applied operation changed, once it is committed.
    async fn after(
        &self,
        room: RoomId,
        author: MemberId,
        applied: Applied,
    ) -> Result<(), EventError> {
        let (change, transition) = match applied {
            Applied::Membership { change, transition } => (change, transition),
            Applied::Received(received) => {
                self.after_receiving(room, author, received).await;
                return Ok(());
            }
            Applied::Parked | Applied::Nothing => return Ok(()),
        };
        info!(room = %room.short(), "membership: {change:?}");
        self.publish_event(Event::MembersChanged {
            room: self.room_ref(room).await?,
        });
        if let Some(transition) = transition {
            self.after_transition(room, transition).await?;
        }
        let me = self.me();
        match change {
            Change::Added { member, .. } => {
                self.announce.notify_one();
                if member == me {
                    // In a room we own: admit knockers that were waiting for the room to exist.
                    self.admit_waiting(room, None).await?;
                }
            }
            // Its knock to come back may have arrived before its leave.
            Change::Left { member } if member != me => {
                self.admit_waiting(room, Some(member)).await?;
            }
            Change::Left { .. } | Change::Removed { .. } => {}
        }
        Ok(())
    }

    /// Makes the node's subscriptions follow a committed [`Transition`], and tells subscribers.
    pub(super) async fn after_transition(
        &self,
        room: RoomId,
        transition: Transition,
    ) -> Result<(), EventError> {
        match transition {
            Transition::Admitted { invite, joined } => {
                if let Some(invite) = invite {
                    self.node.stop_knocking(invite).await;
                }
                if joined {
                    self.publish_event(Event::RoomJoined {
                        room: self.room_ref(room).await?,
                    });
                }
            }
            Transition::Gone { invite, ejected } => {
                if let Some(invite) = invite {
                    self.node.stop_knocking(invite).await;
                }
                self.node.close_room(room).await;
                if ejected {
                    info!(room = %room.short(), "we were removed from the room");
                    self.publish_event(Event::RoomEjected {
                        room: self.room_ref(room).await?,
                    });
                }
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
        // Only an envelope that opened as sealed for us may move our sessions on.
        if matches!(opened, Opened::Body(_) | Opened::Nudge) {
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
                    "dropping a message that was not sealed as it claims");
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
            Wire::File { size, .. } if files::ciphertext_len(size).is_err() => {
                warn!(message = %id.short(), size, "dropping a file offer beyond the size limit");
                None
            }
            Wire::File {
                name,
                size,
                blob,
                key,
                provider,
                caption,
            } => {
                // Delivered at once; its content is fetched separately (see `files.rs`).
                let new = NewMessage {
                    id,
                    room,
                    author,
                    sent_at_ms,
                    text: caption,
                    file: Some(StoredFile {
                        name: files::sanitize_name(&name),
                        size,
                        blob: BlobId::from_bytes(blob.into_array()),
                        key: key.into_array(),
                        provider,
                        status: FileStatus::Offered,
                    }),
                };
                tx.insert_message(&new).await?
            }
        };
        received.messages.extend(message);
        Ok(())
    }

    async fn after_receiving(&self, room: RoomId, author: MemberId, received: Received) {
        for message in received.messages {
            self.auto_fetch(&message);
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
        let (Some(peer_entry), Some(our_entry)) = (roster.current(peer), roster.current(self.me()))
        else {
            return Ok(());
        };
        let keys = peer_entry.keys;
        let mut sessions = olm.load_sessions(&tx.sessions(room, peer).await?)?;
        olm.restart(peer, &keys, &mut sessions)?;
        let mut recipients = vec![Recipient {
            member: peer,
            keys,
            sessions,
        }];
        let (envelope, _) = olm.seal(
            room,
            self.me(),
            our_entry.generation,
            crypto::random_id()?,
            None,
            &mut recipients,
        )?;
        tx.save_sessions(room, peer, &olm.pickle_sessions(&recipients[0].sessions))
            .await?;
        tx.commit().await?;
        info!(room = %room.short(), member = %peer.short(), "nudging with a fresh session");
        self.node.publish(room, RoomOp::Message(envelope)).await?;
        Ok(())
    }
}

/// Ends our membership of a room in `tx`, if we are in it or joining it: its state, our queued
/// messages and our join request go. `removed`: by the owner (else we left).
pub(super) async fn end_membership(
    tx: &mut Tx,
    row: &RoomRow,
    removed: bool,
) -> Result<Option<Transition>, StoreError> {
    if !row.state.is_active() {
        return Ok(None);
    }
    let state = if removed {
        RoomState::Ejected
    } else {
        RoomState::Left
    };
    tx.set_room_state(row.id, state).await?;
    tx.drop_outgoing(row.id).await?;
    if row.join_invite.is_some() {
        tx.set_join_invite(row.id, None).await?;
    }
    Ok(Some(Transition::Gone {
        invite: row.join_invite,
        ejected: removed && row.state == RoomState::Joined,
    }))
}

/// Parks `author`'s `op` (see the module docs).
async fn park(
    tx: &mut Tx,
    room: RoomId,
    author: MemberId,
    sent_at_ms: u64,
    op: &RoomOp,
) -> Result<(), EventError> {
    let leave = matches!(op, RoomOp::Leave { .. });
    let dropped = tx
        .park(room, author, sent_at_ms, &wire::encode(op)?, leave)
        .await?;
    debug!(room = %room.short(), author = %author.short(),
        "parked an operation until its author's membership is known");
    if dropped > 0 {
        warn!(room = %room.short(), "dropped {dropped} parked messages (too many)");
    }
    Ok(())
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

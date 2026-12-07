//! Room membership as a pure fold over membership operations.
//!
//! A room has exactly one owner (its creator, committed to by the room id), and only the owner
//! may add and remove members, so membership is a single-writer log: the owner's operations
//! arrive in the order the owner wrote them and need no conflict resolution. The one thing
//! anyone else may do is [`RoomOp::Leave`] for themselves.
//!
//! The keys in a `Create` or `Add` must be signed by the member they are for (see
//! [`MemberKeys::verify`]): the owner relays a member's keys but cannot substitute its own.
//!
//! **Generations.** A member can leave and be added again, and its own log (with its `Leave`)
//! syncs independently of the owner's (with its `Add`s), so a `Leave` can reach a member after
//! the `Add` that readmitted its author. Every membership therefore has a generation: the
//! owner's `Create` is the owner's generation 0, and every `Add` carries the member's next
//! generation (0 the first time, one more on each readmission). An `Add` of a higher generation
//! than the one known starts a new membership, even if the member is listed. A `Leave` and every
//! [`crate::wire::Envelope`] name the generation they were sent in:
//!
//! - an older generation than the one known: stale (the member was readmitted since), ignored;
//! - the known one: applies (a `Leave` ends it; a message is accepted while it is current);
//! - a newer one: the `Add` of it has not arrived yet ([`Ignored::Ahead`]). The caller must keep
//!   it, together with everything after it in that author's log, and apply it once that `Add`
//!   arrived (the daemon parks it, see `daemon/receive.rs`), so arrival order never matters.
//!
//! `Remove` needs no generation: the owner's log is applied in order, and only the owner adds,
//! so when anyone applies a `Remove` it has applied exactly the `Add`s that precede it in the
//! owner's log; it always ends the generation the owner last added.
//!
//! [`Roster::apply`] is the whole rule set; the daemon loads a roster from its database, applies
//! one operation and stores the [`Change`].

use std::collections::HashMap;

use crate::ids::MemberId;
use crate::wire::{MemberKeys, RoomOp};

/// The members of one room as seen so far: everyone ever added, at its latest generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Roster {
    pub owner: MemberId,
    pub entries: HashMap<MemberId, Entry>,
}

/// One member's latest membership.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    /// The generation of the owner's latest `Add` of it (the owner's `Create`: 0).
    pub generation: u64,
    pub keys: MemberKeys,
    /// Whether that membership is still on: false once removed, or once it left.
    pub current: bool,
}

/// The effect of one membership operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    /// `member` is now a member at `generation` with `keys` (the owner, by `Create`, or anyone
    /// by `Add`).
    Added {
        member: MemberId,
        generation: u64,
        keys: MemberKeys,
    },
    /// The owner removed `member`.
    Removed { member: MemberId },
    /// `member` left.
    Left { member: MemberId },
}

/// Why a membership operation had no effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ignored {
    /// Only the owner may create the room, add or remove members.
    NotOwner,
    /// The owner left (or has not created the room yet), so it can no longer change anything.
    OwnerAbsent,
    /// The room was already created.
    AlreadyCreated,
    /// Adding at a generation that is not newer than the known one (or adding the owner),
    /// removing a non-member, or leaving a membership that already ended.
    NoChange,
    /// A `Leave` of an older generation than the known one: the member was readmitted since.
    Stale,
    /// A `Leave` of a generation whose `Add` has not arrived yet: apply it again after that.
    Ahead,
    /// The owner cannot remove itself (it may leave).
    RemovesOwner,
    /// The keys in a `Create` or `Add` are not signed by the member they are for.
    BadKeySignature,
    /// Not a membership operation.
    NotMembership,
}

/// Where something a member sent in a given generation stands in our view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// That generation is the member's current membership, with these keys.
    Member(MemberKeys),
    /// That generation has not been added yet (as far as we know): keep it for later.
    Ahead,
    /// That generation is over (the member left, was removed, or was readmitted since).
    Gone,
}

impl Roster {
    /// An empty roster of a room owned by `owner`.
    pub fn new(owner: MemberId) -> Self {
        Self {
            owner,
            entries: HashMap::new(),
        }
    }

    /// Whether the owner's `Create` has been applied (it is the owner's first operation).
    pub fn created(&self) -> bool {
        self.entries.contains_key(&self.owner)
    }

    pub fn is_member(&self, member: MemberId) -> bool {
        self.current(member).is_some()
    }

    /// `member`'s membership, if it is a member now.
    pub fn current(&self, member: MemberId) -> Option<&Entry> {
        self.entries.get(&member).filter(|entry| entry.current)
    }

    /// The current members.
    pub fn members(&self) -> impl Iterator<Item = (MemberId, &Entry)> {
        self.entries
            .iter()
            .filter(|(_, entry)| entry.current)
            .map(|(member, entry)| (*member, entry))
    }

    /// The generation the owner gives `member` when it adds it next.
    pub fn next_generation(&self, member: MemberId) -> u64 {
        self.entries
            .get(&member)
            .map_or(0, |entry| entry.generation + 1)
    }

    /// Where something `member` sent in its membership `generation` stands.
    pub fn standing(&self, member: MemberId, generation: u64) -> Standing {
        match self.entries.get(&member) {
            Some(entry) if generation == entry.generation && entry.current => {
                Standing::Member(entry.keys)
            }
            Some(entry) if generation <= entry.generation => Standing::Gone,
            _ => Standing::Ahead,
        }
    }

    /// Applies `op` authored by `author`; on success the roster is updated and the change
    /// returned.
    pub fn apply(&mut self, author: MemberId, op: &RoomOp) -> Result<Change, Ignored> {
        let change = self.check(author, op)?;
        match &change {
            Change::Added {
                member,
                generation,
                keys,
            } => {
                let entry = Entry {
                    generation: *generation,
                    keys: *keys,
                    current: true,
                };
                self.entries.insert(*member, entry);
            }
            Change::Removed { member } | Change::Left { member } => {
                if let Some(entry) = self.entries.get_mut(member) {
                    entry.current = false;
                }
            }
        }
        Ok(change)
    }

    fn check(&self, author: MemberId, op: &RoomOp) -> Result<Change, Ignored> {
        let by_owner = || {
            if author != self.owner {
                Err(Ignored::NotOwner)
            } else if !self.is_member(self.owner) {
                Err(Ignored::OwnerAbsent)
            } else {
                Ok(())
            }
        };
        match op {
            RoomOp::Create { keys } => {
                if author != self.owner {
                    Err(Ignored::NotOwner)
                } else if self.created() {
                    Err(Ignored::AlreadyCreated)
                } else if keys.verify(author).is_err() {
                    Err(Ignored::BadKeySignature)
                } else {
                    Ok(Change::Added {
                        member: author,
                        generation: 0,
                        keys: *keys,
                    })
                }
            }
            RoomOp::Add {
                member,
                keys,
                generation,
            } => {
                by_owner()?;
                let member = MemberId::from_bytes(member.into_array());
                // The owner is a member only through its `Create`.
                let known = self.entries.get(&member).map(|entry| entry.generation);
                if member == self.owner || known.is_some_and(|known| *generation <= known) {
                    return Err(Ignored::NoChange);
                }
                if keys.verify(member).is_err() {
                    return Err(Ignored::BadKeySignature);
                }
                Ok(Change::Added {
                    member,
                    generation: *generation,
                    keys: *keys,
                })
            }
            RoomOp::Remove { member } => {
                by_owner()?;
                let member = MemberId::from_bytes(member.into_array());
                if member == self.owner {
                    Err(Ignored::RemovesOwner)
                } else if !self.is_member(member) {
                    Err(Ignored::NoChange)
                } else {
                    Ok(Change::Removed { member })
                }
            }
            RoomOp::Leave { generation } => match self.standing(author, *generation) {
                Standing::Member(_) => Ok(Change::Left { member: author }),
                Standing::Ahead => Err(Ignored::Ahead),
                Standing::Gone if self.entries[&author].generation > *generation => {
                    Err(Ignored::Stale)
                }
                Standing::Gone => Err(Ignored::NoChange),
            },
            RoomOp::Message(_) => Err(Ignored::NotMembership),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::LazyLock;

    use serde_bytes::ByteArray;

    use super::*;
    use crate::crypto::{Account, AccountSecret};
    use crate::node::NodeKey;

    /// Real identities, so their keys carry valid signatures; `id(n)`/`keys(n)` is person `n`.
    static PEOPLE: LazyLock<Vec<(MemberId, MemberKeys)>> = LazyLock::new(|| {
        (0..5)
            .map(|_| {
                let key = NodeKey::generate();
                let account = Account::load(&AccountSecret::generate().unwrap(), &key).unwrap();
                (key.id(), account.keys())
            })
            .collect()
    });

    fn id(n: usize) -> MemberId {
        PEOPLE[n].0
    }

    fn keys(n: usize) -> MemberKeys {
        PEOPLE[n].1
    }

    fn add(member: usize) -> RoomOp {
        add_at(member, 0)
    }

    fn add_at(member: usize, generation: u64) -> RoomOp {
        add_with(member, keys(member), generation)
    }

    fn add_with(member: usize, keys: MemberKeys, generation: u64) -> RoomOp {
        RoomOp::Add {
            member: ByteArray::new(*id(member).as_bytes()),
            keys,
            generation,
        }
    }

    fn remove(member: usize) -> RoomOp {
        RoomOp::Remove {
            member: ByteArray::new(*id(member).as_bytes()),
        }
    }

    fn leave(generation: u64) -> RoomOp {
        RoomOp::Leave { generation }
    }

    fn added(member: usize, generation: u64) -> Result<Change, Ignored> {
        Ok(Change::Added {
            member: id(member),
            generation,
            keys: keys(member),
        })
    }

    fn created() -> Roster {
        let mut roster = Roster::new(id(1));
        roster
            .apply(id(1), &RoomOp::Create { keys: keys(1) })
            .unwrap();
        roster
    }

    #[test]
    fn only_the_owner_creates_adds_and_removes() {
        let mut roster = Roster::new(id(1));
        assert_eq!(
            roster.apply(id(2), &RoomOp::Create { keys: keys(2) }),
            Err(Ignored::NotOwner)
        );
        assert_eq!(roster.apply(id(1), &add(2)), Err(Ignored::OwnerAbsent));
        roster
            .apply(id(1), &RoomOp::Create { keys: keys(1) })
            .unwrap();
        assert_eq!(
            roster.apply(id(1), &RoomOp::Create { keys: keys(1) }),
            Err(Ignored::AlreadyCreated)
        );

        assert_eq!(roster.apply(id(1), &add(2)), added(2, 0));
        // A member cannot add or remove anyone.
        assert_eq!(roster.apply(id(2), &add(3)), Err(Ignored::NotOwner));
        assert_eq!(roster.apply(id(2), &remove(1)), Err(Ignored::NotOwner));
        assert_eq!(roster.apply(id(3), &remove(2)), Err(Ignored::NotOwner));
        assert!(roster.is_member(id(2)) && !roster.is_member(id(3)));
        assert_eq!(roster.apply(id(1), &add(2)), Err(Ignored::NoChange));
        // Nor is the owner added again.
        assert_eq!(roster.apply(id(1), &add_at(1, 1)), Err(Ignored::NoChange));
    }

    #[test]
    fn keys_must_be_signed_by_their_member() {
        // The owner cannot create the room with keys someone else signed.
        let mut roster = Roster::new(id(1));
        assert_eq!(
            roster.apply(id(1), &RoomOp::Create { keys: keys(2) }),
            Err(Ignored::BadKeySignature)
        );
        let mut roster = created();
        // Nor add a member with keys of its own (or anyone else's) choosing.
        assert_eq!(
            roster.apply(id(1), &add_with(2, keys(1), 0)),
            Err(Ignored::BadKeySignature)
        );
        let mut tampered = keys(2);
        tampered.fallback = keys(1).fallback;
        assert_eq!(
            roster.apply(id(1), &add_with(2, tampered, 0)),
            Err(Ignored::BadKeySignature)
        );
        assert!(!roster.is_member(id(2)));
        assert!(roster.apply(id(1), &add(2)).is_ok());
    }

    #[test]
    fn remove_and_leave() {
        let mut roster = created();
        roster.apply(id(1), &add(2)).unwrap();
        roster.apply(id(1), &add(3)).unwrap();
        assert_eq!(
            roster.apply(id(1), &remove(2)),
            Ok(Change::Removed { member: id(2) })
        );
        assert_eq!(roster.apply(id(1), &remove(2)), Err(Ignored::NoChange));
        assert_eq!(roster.apply(id(2), &leave(0)), Err(Ignored::NoChange));
        assert_eq!(
            roster.apply(id(3), &leave(0)),
            Ok(Change::Left { member: id(3) })
        );
        assert_eq!(roster.apply(id(1), &remove(1)), Err(Ignored::RemovesOwner));
        assert_eq!(roster.members().count(), 1);

        // An owner that left can no longer change anything.
        assert_eq!(
            roster.apply(id(1), &leave(0)),
            Ok(Change::Left { member: id(1) })
        );
        assert_eq!(
            roster.apply(id(1), &add_at(2, 1)),
            Err(Ignored::OwnerAbsent)
        );
    }

    #[test]
    fn readmission_starts_a_new_generation() {
        let mut roster = created();
        roster.apply(id(1), &add(2)).unwrap();
        roster.apply(id(1), &remove(2)).unwrap();
        assert_eq!(roster.next_generation(id(2)), 1);
        assert_eq!(roster.apply(id(1), &add_at(2, 1)), added(2, 1));
        assert_eq!(roster.current(id(2)).unwrap().generation, 1);

        // A higher generation replaces a listed member's entry; an older one changes nothing.
        assert_eq!(roster.apply(id(1), &add_at(2, 3)), added(2, 3));
        assert_eq!(roster.apply(id(1), &add_at(2, 2)), Err(Ignored::NoChange));

        assert_eq!(roster.standing(id(2), 3), Standing::Member(keys(2)));
        assert_eq!(roster.standing(id(2), 1), Standing::Gone);
        assert_eq!(roster.standing(id(2), 4), Standing::Ahead);
        assert_eq!(roster.standing(id(3), 0), Standing::Ahead, "never added");
        assert_eq!(roster.apply(id(2), &leave(1)), Err(Ignored::Stale));
        assert_eq!(roster.apply(id(2), &leave(4)), Err(Ignored::Ahead));
        assert!(roster.is_member(id(2)));
    }

    #[test]
    fn messages_are_not_membership() {
        let mut roster = created();
        let message = RoomOp::Message(crate::wire::Envelope {
            id: ByteArray::new([0; 32]),
            generation: 0,
            body: None,
            recipients: Vec::new(),
        });
        assert_eq!(roster.apply(id(1), &message), Err(Ignored::NotMembership));
    }

    /// Folds two logs (the owner's, and member 2's) in the given arrival order the way the
    /// daemon does: an operation that is [`Ignored::Ahead`], and everything after it in its
    /// author's log, waits until an `Add` of that author was applied.
    fn fold(owner: &[RoomOp], member: &[RoomOp], order: &[bool]) -> Roster {
        let mut roster = Roster::new(id(1));
        let (mut owner, mut member) = (owner.iter(), member.iter());
        let mut waiting: VecDeque<&RoomOp> = VecDeque::new();
        for from_owner in order {
            if *from_owner {
                let op = owner.next().unwrap();
                if let Ok(Change::Added { member, .. }) = roster.apply(id(1), op)
                    && member == id(2)
                {
                    while let Some(op) = waiting.front() {
                        if roster.apply(id(2), op) == Err(Ignored::Ahead) {
                            break;
                        }
                        waiting.pop_front();
                    }
                }
            } else {
                let op = member.next().unwrap();
                if !waiting.is_empty() || roster.apply(id(2), op) == Err(Ignored::Ahead) {
                    waiting.push_back(op);
                }
            }
        }
        roster
    }

    /// Every interleaving of two logs of `a` and `b` operations (true: the first log's next).
    fn interleavings(a: usize, b: usize) -> Vec<Vec<bool>> {
        match (a, b) {
            (0, 0) => vec![Vec::new()],
            (a, b) => {
                let mut all = Vec::new();
                if a > 0 {
                    for mut rest in interleavings(a - 1, b) {
                        rest.insert(0, true);
                        all.push(rest);
                    }
                }
                if b > 0 {
                    for mut rest in interleavings(a, b - 1) {
                        rest.insert(0, false);
                        all.push(rest);
                    }
                }
                all
            }
        }
    }

    /// Member 2 leaves and is readmitted (and so on): whatever order the owner's log and the
    /// member's own log arrive in, everyone ends up with the same roster.
    #[test]
    fn leave_and_readmission_converge_in_every_arrival_order() {
        let create = RoomOp::Create { keys: keys(1) };
        let cases: [(Vec<RoomOp>, Vec<RoomOp>, Option<u64>); 5] = [
            // Left, readmitted: a member.
            (
                vec![create.clone(), add(2), add_at(2, 1)],
                vec![leave(0)],
                Some(1),
            ),
            // Left, readmitted, left again.
            (
                vec![create.clone(), add(2), add_at(2, 1)],
                vec![leave(0), leave(1)],
                None,
            ),
            // Left after being removed (it had not seen the removal), readmitted.
            (
                vec![create.clone(), add(2), remove(2), add_at(2, 1)],
                vec![leave(0)],
                Some(1),
            ),
            // Removed after readmission; its leave of the first membership changes nothing.
            (
                vec![create.clone(), add(2), add_at(2, 1), remove(2)],
                vec![leave(0)],
                None,
            ),
            // Left twice, readmitted in between and after.
            (
                vec![create.clone(), add(2), add_at(2, 1), add_at(2, 2)],
                vec![leave(0), leave(1)],
                Some(2),
            ),
        ];
        for (owner, member, expected) in cases {
            for order in interleavings(owner.len(), member.len()) {
                let roster = fold(&owner, &member, &order);
                assert_eq!(
                    roster.current(id(2)).map(|entry| entry.generation),
                    expected,
                    "owner {owner:?}, member {member:?}, order {order:?}"
                );
                assert!(roster.is_member(id(1)));
            }
        }
    }
}

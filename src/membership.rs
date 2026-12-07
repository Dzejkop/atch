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
//! [`Roster::apply`] is the whole rule set; the daemon loads a roster from its database, applies
//! one operation and stores the [`Change`].

use std::collections::HashMap;

use crate::ids::MemberId;
use crate::wire::{MemberKeys, RoomOp};

/// The members of one room as seen so far, with their keys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Roster {
    pub owner: MemberId,
    pub members: HashMap<MemberId, MemberKeys>,
    /// Whether the owner's `Create` has been applied (it is the owner's first operation).
    pub created: bool,
}

/// The effect of one membership operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    /// `member` is now a member with `keys` (the owner, by `Create`, or anyone by `Add`).
    Added { member: MemberId, keys: MemberKeys },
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
    /// Adding a current member, or removing / leaving as a non-member.
    NoChange,
    /// The owner cannot remove itself (it may leave).
    RemovesOwner,
    /// The keys in a `Create` or `Add` are not signed by the member they are for.
    BadKeySignature,
    /// Not a membership operation.
    NotMembership,
}

impl Roster {
    /// An empty roster of a room owned by `owner`.
    pub fn new(owner: MemberId) -> Self {
        Self {
            owner,
            members: HashMap::new(),
            created: false,
        }
    }

    pub fn is_member(&self, member: MemberId) -> bool {
        self.members.contains_key(&member)
    }

    /// Applies `op` authored by `author`; on success the roster is updated and the change
    /// returned.
    pub fn apply(&mut self, author: MemberId, op: &RoomOp) -> Result<Change, Ignored> {
        let change = self.check(author, op)?;
        match &change {
            Change::Added { member, keys } => {
                if *member == self.owner {
                    self.created = true;
                }
                self.members.insert(*member, *keys);
            }
            Change::Removed { member } | Change::Left { member } => {
                self.members.remove(member);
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
                } else if self.created {
                    Err(Ignored::AlreadyCreated)
                } else if keys.verify(author).is_err() {
                    Err(Ignored::BadKeySignature)
                } else {
                    Ok(Change::Added {
                        member: author,
                        keys: *keys,
                    })
                }
            }
            RoomOp::Add { member, keys } => {
                by_owner()?;
                let member = MemberId::from_bytes(member.into_array());
                if self.is_member(member) {
                    return Err(Ignored::NoChange);
                }
                if keys.verify(member).is_err() {
                    return Err(Ignored::BadKeySignature);
                }
                Ok(Change::Added {
                    member,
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
            RoomOp::Leave if self.is_member(author) => Ok(Change::Left { member: author }),
            RoomOp::Leave => Err(Ignored::NoChange),
            RoomOp::Message(_) => Err(Ignored::NotMembership),
        }
    }
}

#[cfg(test)]
mod tests {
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
        add_with(member, keys(member))
    }

    fn add_with(member: usize, keys: MemberKeys) -> RoomOp {
        RoomOp::Add {
            member: ByteArray::new(*id(member).as_bytes()),
            keys,
        }
    }

    fn remove(member: usize) -> RoomOp {
        RoomOp::Remove {
            member: ByteArray::new(*id(member).as_bytes()),
        }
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

        assert_eq!(
            roster.apply(id(1), &add(2)),
            Ok(Change::Added {
                member: id(2),
                keys: keys(2)
            })
        );
        // A member cannot add or remove anyone.
        assert_eq!(roster.apply(id(2), &add(3)), Err(Ignored::NotOwner));
        assert_eq!(roster.apply(id(2), &remove(1)), Err(Ignored::NotOwner));
        assert_eq!(roster.apply(id(3), &remove(2)), Err(Ignored::NotOwner));
        assert!(roster.is_member(id(2)) && !roster.is_member(id(3)));
        assert_eq!(roster.apply(id(1), &add(2)), Err(Ignored::NoChange));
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
            roster.apply(id(1), &add_with(2, keys(1))),
            Err(Ignored::BadKeySignature)
        );
        let mut tampered = keys(2);
        tampered.fallback = keys(1).fallback;
        assert_eq!(
            roster.apply(id(1), &add_with(2, tampered)),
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
        assert_eq!(roster.apply(id(2), &RoomOp::Leave), Err(Ignored::NoChange));
        assert_eq!(
            roster.apply(id(3), &RoomOp::Leave),
            Ok(Change::Left { member: id(3) })
        );
        assert_eq!(roster.apply(id(1), &remove(1)), Err(Ignored::RemovesOwner));
        assert_eq!(roster.members.len(), 1);

        // An owner that left can no longer change anything.
        assert_eq!(
            roster.apply(id(1), &RoomOp::Leave),
            Ok(Change::Left { member: id(1) })
        );
        assert_eq!(roster.apply(id(1), &add(2)), Err(Ignored::OwnerAbsent));
    }

    #[test]
    fn removed_members_can_be_added_again() {
        let mut roster = created();
        roster.apply(id(1), &add(2)).unwrap();
        roster.apply(id(1), &remove(2)).unwrap();
        assert_eq!(
            roster.apply(id(1), &add(2)),
            Ok(Change::Added {
                member: id(2),
                keys: keys(2)
            })
        );
        assert_eq!(roster.members[&id(2)], keys(2));
    }

    #[test]
    fn messages_are_not_membership() {
        let mut roster = created();
        let message = RoomOp::Message(crate::wire::Envelope {
            id: ByteArray::new([0; 32]),
            body: None,
            recipients: Vec::new(),
        });
        assert_eq!(roster.apply(id(1), &message), Err(Ignored::NotMembership));
    }
}

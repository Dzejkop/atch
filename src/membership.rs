//! Room membership as a pure fold over membership operations.
//!
//! A room has exactly one owner (its creator, committed to by the room id), and only the owner
//! may add and remove members, so membership is a single-writer log: the owner's operations
//! arrive in the order the owner wrote them and need no conflict resolution. The one thing
//! anyone else may do is [`RoomOp::Leave`] for themselves.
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
    use serde_bytes::ByteArray;

    use super::*;

    fn id(byte: u8) -> MemberId {
        MemberId::from_bytes([byte; 32])
    }

    fn keys(byte: u8) -> MemberKeys {
        MemberKeys {
            identity: ByteArray::new([byte; 32]),
            fallback: ByteArray::new([byte + 100; 32]),
        }
    }

    fn add(member: u8) -> RoomOp {
        RoomOp::Add {
            member: ByteArray::new([member; 32]),
            keys: keys(member),
        }
    }

    fn remove(member: u8) -> RoomOp {
        RoomOp::Remove {
            member: ByteArray::new([member; 32]),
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
        let readd = RoomOp::Add {
            member: ByteArray::new([2; 32]),
            keys: keys(9),
        };
        assert_eq!(
            roster.apply(id(1), &readd),
            Ok(Change::Added {
                member: id(2),
                keys: keys(9)
            })
        );
        assert_eq!(roster.members[&id(2)], keys(9));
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

//! The room log sync protocol: a per-room version vector, the frames exchanged
//! over `atch/log/0`, and the pure watermark arithmetic.
//!
//! # Anti-entropy
//!
//! Each peer tracks, per room and per author, the highest Lamport counter it
//! holds **contiguously** (`1..=watermark`) plus the highest it has ever seen
//! (`observed_max`). A sync exchange is:
//!
//! 1. the dialer opens one bidirectional stream and writes
//!    [`SyncFrame::Hello`] with its [`VersionVector`];
//! 2. the responder answers with [`SyncFrame::Vector`] carrying its own;
//! 3. both sides then stream [`SyncFrame::Entries`] for the entries the peer is
//!    missing — everything in `(contiguous, observed_max)` plus everything above
//!    `observed_max` — in Lamport order, and finish with [`SyncFrame::Done`];
//! 4. the receiver inserts idempotently and advances its watermark.
//!
//! Because the watermark only advances over a contiguous run, an interior gap
//! (an author's entries `1, 2, 4` are held but `3` is not) stalls the watermark
//! at `2` while `observed_max` records `4`; the next exchange sends the hole
//! again but not the already-held `4`, so the hole fills without the whole
//! suffix being re-transferred on every exchange forever.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::model::{Message, PeerId, RoomId};

/// The ALPN the log sync speaks.
pub const ALPN: &[u8] = b"atch/log/0";

/// The sync frame version.
pub const VERSION: u8 = 1;

/// A per-room version vector: author -> Lamport watermark.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct VersionVector(BTreeMap<PeerId, Watermark>);

impl VersionVector {
    /// An empty vector.
    pub fn new() -> Self {
        Self::default()
    }

    /// The watermark recorded for `peer`, or the empty watermark when unknown.
    pub fn get(&self, peer: PeerId) -> Watermark {
        self.0.get(&peer).copied().unwrap_or_default()
    }

    /// Records the watermark for `peer`.
    pub fn set(&mut self, peer: PeerId, watermark: Watermark) {
        self.0.insert(peer, watermark);
    }

    /// The authors the vector knows about.
    pub fn senders(&self) -> impl Iterator<Item = PeerId> + '_ {
        self.0.keys().copied()
    }

    /// Whether the vector names no authors.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// One frame of the `atch/log/0` exchange, one length-delimited JSON object per
/// bi-stream write, matching the DM framing style.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SyncFrame {
    /// The dialer's opening frame: the room and its vector.
    Hello {
        /// The frame version.
        v: u8,
        /// The room being synced.
        room_id: RoomId,
        /// The dialer's watermarks.
        vector: VersionVector,
    },
    /// The responder's reply: its own vector for the same room.
    Vector {
        /// The frame version.
        v: u8,
        /// The room being synced.
        room_id: RoomId,
        /// The responder's watermarks.
        vector: VersionVector,
    },
    /// A run of one author's entries in ascending Lamport order.
    Entries {
        /// The author the entries belong to.
        sender: PeerId,
        /// The entries themselves.
        entries: Vec<Message>,
    },
    /// No more entries from this side.
    Done,
}

/// What we know about one author's entries in a room.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watermark {
    /// The highest Lamport counter with every value below it held.
    pub contiguous: u64,
    /// The highest Lamport counter ever observed, gaps included.
    ///
    /// This is always a counter we hold: it is either the last counter stored
    /// or a previously observed maximum, so a peer can safely treat it as
    /// present and never re-send it.
    pub observed_max: u64,
}

impl Watermark {
    /// Recomputes the watermark after a store, from every Lamport counter we
    /// hold for that author (in any order).
    ///
    /// `present` must list distinct counters; duplicate values are harmless.
    pub fn after(present: &[u64], observed_max: u64) -> Self {
        let mut sorted: Vec<u64> = present.iter().copied().filter(|v| *v > 0).collect();
        sorted.sort_unstable();
        sorted.dedup();

        let mut contiguous = 0;
        for &lamport in &sorted {
            if lamport == contiguous + 1 {
                contiguous = lamport;
            } else if lamport > contiguous + 1 {
                // An interior gap: stop advancing but remember the high-water mark.
                break;
            }
        }
        let observed = observed_max.max(sorted.last().copied().unwrap_or(0));
        Self {
            contiguous,
            observed_max: observed,
        }
    }

    /// Whether `lamport` is already covered by the contiguous run.
    pub const fn covers(&self, lamport: u64) -> bool {
        lamport <= self.contiguous
    }

    /// Whether a gap is outstanding below an entry we already hold.
    pub const fn has_interior_gap(&self) -> bool {
        self.observed_max > self.contiguous
    }

    /// Whether an entry at `lamport` should be sent to a peer reporting this
    /// watermark.
    ///
    /// A peer's `observed_max` is always an entry it holds, so re-sending it is
    /// pointless. We therefore send the possible hole `(contiguous, observed_max)`
    /// (which can fill an interior gap) plus everything above `observed_max`
    /// (new entries) — and nothing else. Without this a peer with an unfillable
    /// gap would have its whole suffix re-transferred on every exchange forever.
    pub const fn wants(&self, lamport: u64) -> bool {
        lamport > self.contiguous && lamport != self.observed_max
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peers() -> [PeerId; 2] {
        [
            PeerId::from_public_key(iroh::SecretKey::generate().public()),
            PeerId::from_public_key(iroh::SecretKey::generate().public()),
        ]
    }

    #[test]
    fn a_version_vector_defaults_to_zero_and_is_transparent_json() {
        let [a, b] = peers();
        let mut vector = VersionVector::new();
        assert_eq!(vector.get(a), Watermark::default());
        vector.set(
            a,
            Watermark {
                contiguous: 3,
                observed_max: 5,
            },
        );
        vector.set(
            b,
            Watermark {
                contiguous: 7,
                observed_max: 7,
            },
        );
        assert_eq!(
            vector.get(a),
            Watermark {
                contiguous: 3,
                observed_max: 5
            }
        );

        let json = serde_json::to_string(&vector).unwrap();
        let back: VersionVector = serde_json::from_str(&json).unwrap();
        assert_eq!(back, vector);
    }

    #[test]
    fn sync_frames_round_trip_through_json() {
        let [a, _] = peers();
        let room_id = RoomId::from_bytes([1u8; 32]);
        let mut vector = VersionVector::new();
        vector.set(
            a,
            Watermark {
                contiguous: 4,
                observed_max: 4,
            },
        );

        let hello = SyncFrame::Hello {
            v: VERSION,
            room_id,
            vector: vector.clone(),
        };
        let json = serde_json::to_string(&hello).unwrap();
        assert!(json.contains("\"type\":\"hello\""));
        assert_eq!(serde_json::from_str::<SyncFrame>(&json).unwrap(), hello);

        assert_eq!(
            serde_json::from_str::<SyncFrame>("{\"type\":\"done\"}").unwrap(),
            SyncFrame::Done
        );
    }

    #[test]
    fn a_contiguous_run_advances_the_watermark() {
        assert_eq!(
            Watermark::after(&[1], 0),
            Watermark {
                contiguous: 1,
                observed_max: 1
            }
        );
        assert_eq!(
            Watermark::after(&[1, 2, 3], 0),
            Watermark {
                contiguous: 3,
                observed_max: 3
            }
        );
        // Out-of-order arrival still resolves once the gap is filled.
        assert_eq!(
            Watermark::after(&[3, 1, 2], 0),
            Watermark {
                contiguous: 3,
                observed_max: 3
            }
        );
    }

    #[test]
    fn an_interior_gap_stalls_the_watermark_but_is_visible() {
        let gap = Watermark::after(&[1, 3], 0);
        assert_eq!(gap.contiguous, 1, "3 must not advance past the missing 2");
        assert_eq!(gap.observed_max, 3);
        assert!(gap.has_interior_gap());
        assert!(!gap.covers(2));
        assert!(gap.covers(1));

        // Once 2 arrives, the watermark jumps over it.
        let filled = Watermark::after(&[1, 2, 3], gap.observed_max);
        assert_eq!(filled.contiguous, 3);
        assert!(!filled.has_interior_gap());
    }

    #[test]
    fn a_gap_is_sent_but_the_entry_already_held_is_not() {
        // A peer holding 1 and 3 (gap at 2): 2 is the hole, 3 is already held
        // and 4 is new. Re-sending 3 would re-transfer the suffix forever.
        let gap = Watermark {
            contiguous: 1,
            observed_max: 3,
        };
        assert!(!gap.wants(1), "1 is below the contiguous run");
        assert!(gap.wants(2), "2 may fill the hole");
        assert!(!gap.wants(3), "3 is the observed maximum and already held");
        assert!(gap.wants(4), "4 is above the observed maximum");

        // A complete watermark wants only strictly newer entries.
        let complete = Watermark {
            contiguous: 3,
            observed_max: 3,
        };
        assert!(!complete.wants(3));
        assert!(complete.wants(4));
    }

    #[test]
    fn an_empty_log_has_a_zero_watermark() {
        assert_eq!(Watermark::after(&[], 0), Watermark::default());
        assert!(!Watermark::default().has_interior_gap());
    }
}

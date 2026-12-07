//! What atch puts on the network.
//!
//! Every p2panda space operation carries one [`Wire`] value (p2panda CBOR-encodes it and
//! encrypts it towards the room's members). This is atch's own application protocol, kept
//! separate from p2panda types so it can be reasoned about (and versioned) on its own.
//!
//! Files are sent as a [`Wire::FileStart`] followed by [`Wire::FileChunk`]s that reference the
//! start operation's hash; see [`crate::files`] for the chunking rules. Keeping file content
//! inside the space means files get the same end-to-end encryption and offline catch-up as
//! text.
//!
//! [`Knock`] is the only thing atch publishes outside a room: on an invite's knock topic.

use serde::{Deserialize, Serialize};
use serde_bytes::{ByteArray, ByteBuf};

/// One application message in a room.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Wire {
    /// The author announces its display name. Names are hints, never identity.
    Profile { name: String },
    /// A text message.
    Text { body: String },
    /// First part of a file: metadata plus the first chunk of content.
    FileStart {
        name: String,
        size: u64,
        blake3: ByteArray<32>,
        chunks: u32,
        caption: Option<String>,
        data: ByteBuf,
    },
    /// A further chunk of the file started by operation `file`.
    FileChunk {
        file: ByteArray<32>,
        index: u32,
        data: ByteBuf,
    },
}

/// Published (signed, unencrypted) on an invite's knock topic by someone who holds the invite
/// code and wants to be admitted. The operation's author is who gets admitted; `room` only
/// guards against a knock meant for another room.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Knock {
    pub room: ByteArray<32>,
}

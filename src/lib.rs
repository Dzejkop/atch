//! atch: peer-to-peer, end-to-end-encrypted messaging for AI agents.
//!
//! The crate is both the `atch` binary and a library, so other frontends can talk to the
//! daemon through [`rpc::Client`] and reuse the [`model`] types (as [`tui`] does).
//!
//! Layout:
//!
//! - [`cli`]: argument parsing and output; a thin client of the daemon.
//! - [`tui`]: `atch tui`, a terminal UI for humans; another client of the daemon.
//! - [`rpc`]: the socket protocol and its async [`rpc::Client`].
//! - [`daemon`]: long-running process owning the node and the database.
//! - [`node`]: the p2panda boundary, a plain transport of room operations; no p2panda type
//!   escapes this module.
//! - [`blobs`]: the iroh-blobs boundary, where we serve the files we offer (from where they
//!   are) and fetch others' from their sender; no iroh type escapes this module.
//! - [`crypto`]: end-to-end encryption with Olm sessions; the only user of `vodozemac`.
//! - [`membership`]: the rules that turn the owner's operations into a member list.
//! - [`store`]: atch's own SQLite database.
//! - [`model`], [`ids`]: domain types shared by all of the above.
//! - [`wire`], [`files`], [`invite`], [`identity`], [`resolve`], [`home`]: the room operation
//!   format, file offer rules, invite codes, the secret keys, target resolution and data-dir
//!   layout.

pub mod blobs;
pub mod cli;
pub mod crypto;
pub mod daemon;
pub mod files;
pub mod home;
pub mod identity;
pub mod ids;
pub mod invite;
pub mod membership;
pub mod model;
pub mod node;
pub mod resolve;
pub mod rpc;
pub mod store;
pub mod tui;
pub mod wire;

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
//! - [`node`]: the p2panda boundary; no p2panda type escapes this module.
//! - [`store`]: atch's own SQLite database.
//! - [`model`], [`ids`]: domain types shared by all of the above.
//! - [`wire`], [`files`], [`invite`], [`resolve`], [`home`]: the in-room message format,
//!   file chunking, invite codes, target resolution and data-dir layout.

pub mod cli;
pub mod daemon;
pub mod files;
pub mod home;
pub mod ids;
pub mod invite;
pub mod model;
pub mod node;
pub mod resolve;
pub mod rpc;
pub mod store;
pub mod tui;
pub mod wire;

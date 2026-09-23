//! Foundation for the `ach` agent messaging daemon.
//!
//! This crate holds the pieces shared by the daemon, the CLI and the tests: the
//! domain model ([`model`]), the resolved on-disk locations ([`paths`]), the
//! daemon RPC types ([`ipc`]), the wire envelope ([`daemon::protocol`]), the
//! SQLite store ([`db`]), the in-process event bus ([`bus`]) and the room layer
//! ([`crypto`], [`room`], [`sync`], [`daemon::rooms`]).
//!
//! Everything here is synchronous or runtime-agnostic except the [`db`] handle,
//! which drives a dedicated worker thread so that callers on an async runtime
//! never touch a `rusqlite::Connection`.

pub mod attachment;
pub mod bus;
pub mod cli;
pub mod crypto;
pub mod daemon;
pub mod db;
pub mod ipc;
pub mod model;
pub mod paths;
pub mod room;
pub mod sync;

#[cfg(test)]
pub(crate) mod testutil;

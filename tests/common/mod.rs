//! Test harness: real `atch` daemons in temporary data dirs, talking over localhost.
//!
//! Hermetic: relays are disabled (`ATCH_RELAY=none`) and peers find each other with mDNS,
//! the same way p2panda's own test suite connects nodes. Each test uses a random network
//! name so concurrently running tests never see each other's nodes.

#![allow(dead_code)] // Each test binary uses a different subset of helpers.

use std::path::Path;
use std::process::Output;
use std::time::{Duration, Instant};

use atch::home::Home;
use atch::model::Event;
use atch::rpc::{Client, ClientError};
use futures::{Stream, StreamExt};
use serde_json::Value;
use tempfile::TempDir;
use tokio::process::Command;

/// Upper bound for anything network-related; generous because tests run in parallel.
pub const NET_TIMEOUT: Duration = Duration::from_secs(60);

/// A unique network name for one test.
pub fn network() -> String {
    format!("atch-test-{:016x}", rand_u64())
}

fn rand_u64() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let hash = blake3::hash(format!("{nanos}-{}", std::process::id()).as_bytes());
    u64::from_le_bytes(hash.as_bytes()[..8].try_into().unwrap())
}

/// One identity with its own data dir and daemon.
pub struct Peer {
    pub name: String,
    dir: TempDir,
    network: String,
    /// Extra environment for every `atch` run (and so for the daemon it starts).
    env: Vec<(String, String)>,
}

impl Peer {
    /// Creates and initialises a peer (the daemon starts on first use).
    pub async fn new(network: &str, name: &str) -> Peer {
        Peer::with_env(network, name, &[]).await
    }

    /// Like [`Self::new`], with extra environment variables (e.g. `ATCH_AUTO_FETCH_MAX`).
    pub async fn with_env(network: &str, name: &str, env: &[(&str, &str)]) -> Peer {
        let peer = Peer {
            name: name.to_owned(),
            dir: tempfile::Builder::new().prefix("atch").tempdir().unwrap(),
            network: network.to_owned(),
            env: env
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        };
        peer.ok(&["init", "--name", name]).await;
        peer
    }

    pub fn home(&self) -> &Path {
        self.dir.path()
    }

    pub fn client(&self) -> Client {
        Client::new(&Home::resolve(Some(self.home().to_owned())).unwrap())
    }

    /// Runs `atch --json <args>` and returns the raw process output.
    pub async fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().await.unwrap()
    }

    /// Like [`Self::run`] but feeds `stdin` to the process.
    pub async fn run_with_stdin(&self, args: &[&str], stdin: &[u8]) -> Output {
        use tokio::io::AsyncWriteExt;
        let mut child = self
            .command(args)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut pipe = child.stdin.take().unwrap();
        pipe.write_all(stdin).await.unwrap();
        drop(pipe);
        child.wait_with_output().await.unwrap()
    }

    /// Runs a command that must succeed and parses its JSON stdout.
    pub async fn ok(&self, args: &[&str]) -> Value {
        let output = self.run(args).await;
        assert!(
            output.status.success(),
            "`atch {}` failed for {} with {:?}: {}",
            args.join(" "),
            self.name,
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap_or_else(|err| {
            panic!(
                "bad JSON from `atch {}`: {err}: {}",
                args.join(" "),
                String::from_utf8_lossy(&output.stdout)
            )
        })
    }

    /// Runs a command that must fail with `code`; returns the JSON error.
    pub async fn fails(&self, args: &[&str], code: i32) -> Value {
        let output = self.run(args).await;
        assert_eq!(
            output.status.code(),
            Some(code),
            "`atch {}` for {}: stdout={} stderr={}",
            args.join(" "),
            self.name,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stderr).unwrap()
    }

    pub async fn start(&self) {
        self.ok(&["daemon", "start"]).await;
    }

    pub async fn stop(&self) {
        self.ok(&["daemon", "stop"]).await;
    }

    pub async fn id(&self) -> String {
        self.ok(&["status"]).await["id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    /// Sends text, returning the message id.
    pub async fn send(&self, room: &str, text: &str) -> String {
        self.ok(&["send", room, text]).await["id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    /// Blocks (event-driven, in the daemon) until unread messages arrive; returns their texts.
    pub async fn recv_texts(&self) -> Vec<String> {
        let timeout = format!("{}s", NET_TIMEOUT.as_secs());
        let messages = self.ok(&["recv", "--timeout", &timeout]).await;
        texts(&messages)
    }

    /// Receives until all of `expected` arrived (in any batch split), returning all texts.
    pub async fn recv_until(&self, expected: &[&str]) -> Vec<String> {
        let mut got = Vec::new();
        while !expected.iter().all(|e| got.iter().any(|g| g == e)) {
            got.extend(self.recv_texts().await);
        }
        got
    }

    /// Runs a command whose stdout is a pipe that nobody reads (already closed).
    pub async fn run_with_closed_stdout(&self, args: &[&str]) -> Output {
        let mut child = self
            .command(args)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        drop(child.stdout.take());
        child.wait_with_output().await.unwrap()
    }

    /// Mints an invite for `room` (extra flags like `--uses 2`) and returns its code.
    pub async fn invite(&self, room: &str, flags: &[&str]) -> String {
        let mut args = vec!["room", "invite", room];
        args.extend_from_slice(flags);
        self.ok(&args).await["code"].as_str().unwrap().to_owned()
    }

    /// Ids of `room`'s members in the given listing (`members` or `pending`).
    pub async fn member_ids(&self, listing: &str, room: &str) -> Vec<String> {
        self.ok(&["room", listing, room])
            .await
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["id"].as_str().unwrap().to_owned())
            .collect()
    }

    /// Waits until `member` shows up in `room`'s `listing` (`members` or `pending`).
    pub async fn wait_listed(&self, listing: &str, room: &str, member: &str) {
        let deadline = Instant::now() + NET_TIMEOUT;
        while !self
            .member_ids(listing, room)
            .await
            .iter()
            .any(|id| id == member)
        {
            assert!(
                Instant::now() < deadline,
                "{member} never listed in `room {listing}`"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Creates a room and returns its invite code.
    pub async fn create_room(&self, name: &str) -> String {
        let created = self.ok(&["room", "create", name]).await;
        created["invite"]["code"].as_str().unwrap().to_owned()
    }

    pub async fn join(&self, code: &str) -> Value {
        let timeout = format!("{}s", NET_TIMEOUT.as_secs());
        self.ok(&["room", "join", code, "--timeout", &timeout])
            .await
    }

    pub async fn room_state(&self, room: &str) -> String {
        let rooms = self.ok(&["room", "list"]).await;
        rooms
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == room)
            .map(|r| r["state"].as_str().unwrap().to_owned())
            .unwrap_or_default()
    }

    /// Waits until `room` is in `state` (`joined`, `ejected`, …).
    pub async fn wait_room_state(&self, room: &str, state: &str) {
        let deadline = Instant::now() + NET_TIMEOUT;
        loop {
            let current = self.room_state(room).await;
            if current == state {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "room {room} stayed {current}, never {state}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_atch"));
        command
            .arg("--home")
            .arg(self.home())
            .arg("--json")
            .args(args)
            .env("ATCH_RELAY", "none")
            .env("ATCH_NETWORK", &self.network)
            .env_remove("ATCH_HOME")
            .env_remove("ATCH_NO_MDNS")
            .env_remove("ATCH_AUTO_FETCH_MAX")
            .envs(self.env.iter().map(|(k, v)| (k, v)))
            .kill_on_drop(true);
        command
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        // Best effort: never leave daemons behind, even when a test panics.
        let _ = std::process::Command::new(env!("CARGO_BIN_EXE_atch"))
            .arg("--home")
            .arg(self.home())
            .args(["daemon", "stop"])
            .output();
    }
}

/// Texts of a JSON message array.
pub fn texts(messages: &Value) -> Vec<String> {
    messages
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["text"].as_str().map(str::to_owned))
        .collect()
}

/// Waits for the first event matching `pred`.
pub async fn wait_event(
    events: &mut (impl Stream<Item = Result<Event, ClientError>> + Unpin),
    pred: impl Fn(&Event) -> bool,
) -> Event {
    tokio::time::timeout(NET_TIMEOUT, async {
        loop {
            let event = events.next().await.expect("event stream ended").unwrap();
            if pred(&event) {
                return event;
            }
        }
    })
    .await
    .expect("timed out waiting for event")
}

/// Logs a timing measurement (visible with `--nocapture`).
pub fn timed(label: &str, started: Instant) {
    eprintln!("TIMING {label}: {:.2?}", started.elapsed());
}

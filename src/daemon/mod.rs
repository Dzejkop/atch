//! The long-running daemon: owns the p2panda node and atch's database for one data dir and
//! serves the RPC protocol ([`crate::rpc`]) on a Unix socket.
//!
//! Exactly one daemon runs per data dir, enforced with an exclusive lock on `daemon.lock`
//! (released by the OS even if the process dies). Work is split into:
//!
//! - `events`: dispatches [`NodeEvent`]s (then acks them) and handles room lifecycle changes;
//! - `receive`: applies room operations: membership, and decrypting messages;
//! - `send`: encrypting and publishing our own messages (and retrying that);
//! - `admission`: invites and knocks: who gets added to rooms we own;
//! - `files`: offering our files, fetching others' in the background, saving them;
//! - `handlers`: answers RPC requests;
//! - this module: startup, the socket server, connection handling and the event loop.
//!
//! The Olm account (`olm`) doubles as the lock that serializes every change to Olm sessions:
//! receiving a message, sealing ours (until it is published) and membership changes (which
//! drop sessions) all hold it, so sessions are loaded, advanced and stored one at a time.
//!
//! Node events are applied strictly one at a time. If applying one keeps failing (the database
//! is unwritable, the disk is full), the daemon stops instead of skipping it: p2panda's
//! acknowledgement is a per-author high-water mark, so acknowledging a later operation of the
//! same author would make the failed one unrecoverable. Unacknowledged operations are replayed
//! on the next start.

mod admission;
mod errors;
mod events;
mod files;
mod handlers;
mod receive;
mod send;

#[cfg(test)]
mod receive_tests;

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::unix::OwnedWriteHalf;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Notify, broadcast, mpsc, oneshot, watch};
use tracing::{error, info, warn};

use crate::blobs::{Blobs, BlobsError};
use crate::crypto::{self, CryptoError};
use crate::home::{Home, HomeError};
use crate::identity::{Identity, IdentityError};
use crate::ids::{MemberId, MessageId, RoomId};
use crate::model::Event;
use crate::node::{NetworkConfig, Node, NodeError, NodeEvent};
use crate::rpc::{self, ErrorKind, Request, Response, RpcError};
use crate::store::{Store, StoreError};

/// Delays between attempts to apply a node event; after the last one the daemon stops.
const RETRY_DELAYS: [Duration; 4] = [
    Duration::from_millis(100),
    Duration::from_millis(500),
    Duration::from_secs(2),
    Duration::from_secs(5),
];

/// How often expired invites stop being listened on.
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(2);

/// Files up to this size are fetched as soon as they are offered, unless configured otherwise.
pub const DEFAULT_AUTO_FETCH_MAX: u64 = 1 << 30;

/// How the daemon runs.
#[derive(Clone, Debug)]
pub struct Config {
    pub network: NetworkConfig,
    /// Largest file fetched as soon as it is offered; larger ones are fetched by `file save`.
    pub auto_fetch_max: u64,
}

/// Reasons the daemon could not start, or had to stop.
#[derive(Debug, Error)]
pub enum DaemonError {
    #[error("no identity in {0}; run `atch init` first")]
    NotInitialized(PathBuf),
    #[error("a daemon is already running for {0}")]
    AlreadyRunning(PathBuf),
    #[error(transparent)]
    Home(#[from] HomeError),
    #[error(transparent)]
    Identity(#[from] IdentityError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Node(#[from] NodeError),
    #[error(transparent)]
    Blobs(#[from] BlobsError),
    #[error(transparent)]
    Crypto(#[from] CryptoError),
    #[error("{context}: {source}")]
    Io {
        context: &'static str,
        source: io::Error,
    },
    #[error("stopped: {0} (the operation is replayed on the next start)")]
    Fatal(String),
}

/// Shared daemon state.
struct Daemon {
    home: Home,
    store: Store,
    node: Node,
    blobs: Blobs,
    network: NetworkConfig,
    /// See [`Config::auto_fetch_max`].
    auto_fetch_max: u64,
    /// Files to fetch now (see `files.rs`).
    fetch_queue: mpsc::UnboundedSender<MessageId>,
    /// Outcomes of fetch attempts, for `file save` waiting on one.
    fetched: broadcast::Sender<files::Fetched>,
    identity: Mutex<Identity>,
    /// Our Olm account; holding it serializes all session changes (see the module docs).
    olm: tokio::sync::Mutex<crypto::Account>,
    /// When we last nudged a peer whose messages we could not decrypt, per room.
    nudged: Mutex<HashMap<(RoomId, MemberId), Instant>>,
    /// Bumped after every processed room operation (handlers wait for their own).
    progress: watch::Sender<()>,
    /// Wakes the task that announces our name where it has not been announced yet.
    announce: Notify,
    /// Wakes the task that retries publishing the outbox (see `send.rs`).
    outbox_retry: Notify,
    /// Bounds how many files are fetched at once (see `files.rs`).
    fetch_slots: tokio::sync::Semaphore,
    /// Fan-out of [`Event`]s to subscribers and internal waiters (`recv`, `room join`).
    events: broadcast::Sender<Event>,
    shutdown: watch::Sender<bool>,
    /// Why the daemon stopped on its own, if it did.
    fatal: Mutex<Option<String>>,
    /// Serializes room lifecycle transitions (join, leave, admission, ejection), so the
    /// database state and the node's subscriptions change together.
    lifecycle: tokio::sync::Mutex<()>,
    sync: Mutex<SyncStats>,
}

#[derive(Default)]
struct SyncStats {
    peers: HashSet<MemberId>,
    last_ms: Option<u64>,
}

/// Runs the daemon in the foreground until it is asked to stop (RPC, SIGTERM or Ctrl-C) or
/// cannot continue safely.
pub async fn run(home: Home, config: Config) -> Result<(), DaemonError> {
    home.ensure()?;
    let _lock = lock(&home)?;
    let identity = Identity::load(&home.identity_file())?
        .ok_or_else(|| DaemonError::NotInitialized(home.root().to_owned()))?;
    let store = Store::open(&home.atch_db(), identity.id()).await?;
    let olm = crypto::Account::load(identity.olm(), identity.node_key())?;
    let (node, node_events) =
        Node::spawn(identity.node_key(), &home.p2panda_db(), &config.network).await?;
    let blobs = Blobs::spawn(&home.blobs_dir(), &home.blobs_key(), &config.network.relays).await?;
    let listener = bind(&home)?;
    info!(id = %identity.id(), home = %home.root().display(), "daemon started");

    let (daemon, fetch_queue) =
        Daemon::new(home.clone(), store, node, blobs, config, identity, olm);
    let daemon = Arc::new(daemon);

    let processor = tokio::spawn(daemon.clone().process_node_events(node_events));
    let fetcher = tokio::spawn(daemon.clone().fetcher(fetch_queue));
    daemon.open_rooms().await?;
    daemon.listen_for_unexpired_invites().await?;
    daemon.resume().await;
    let maintenance = tokio::spawn(daemon.clone().maintenance());
    let announcer = tokio::spawn(daemon.clone().announcer());
    let retrier = tokio::spawn(daemon.clone().outbox_retrier());
    daemon.serve(listener).await;

    processor.abort();
    fetcher.abort();
    maintenance.abort();
    announcer.abort();
    retrier.abort();
    daemon.blobs.shutdown().await;
    let _ = fs::remove_file(home.socket());
    let fatal = daemon
        .fatal
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    match fatal {
        Some(reason) => Err(DaemonError::Fatal(reason)),
        None => {
            info!("daemon stopped");
            Ok(())
        }
    }
}

/// Takes the per-data-dir lock; held for the daemon's lifetime.
fn lock(home: &Home) -> Result<File, DaemonError> {
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(home.lock_file())
        .map_err(|source| DaemonError::Io {
            context: "cannot open lock file",
            source,
        })?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(fs::TryLockError::WouldBlock) => {
            Err(DaemonError::AlreadyRunning(home.root().to_owned()))
        }
        Err(fs::TryLockError::Error(source)) => Err(DaemonError::Io {
            context: "cannot lock data dir",
            source,
        }),
    }
}

/// Binds the socket with owner-only permissions (in a verified private directory if it lives
/// outside the data dir). A leftover socket file is stale (we hold the lock), so it is
/// replaced.
fn bind(home: &Home) -> Result<UnixListener, DaemonError> {
    home.prepare_socket_dir()?;
    let path = home.socket();
    let _ = fs::remove_file(&path);
    let io_err = |context| move |source| DaemonError::Io { context, source };
    let listener = UnixListener::bind(&path).map_err(io_err("cannot bind socket"))?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
        .map_err(io_err("cannot restrict socket permissions"))?;
    Ok(listener)
}

impl Daemon {
    /// The daemon, and the queue its fetcher (see `files.rs`) has to drain.
    fn new(
        home: Home,
        store: Store,
        node: Node,
        blobs: Blobs,
        config: Config,
        identity: Identity,
        olm: crypto::Account,
    ) -> (Self, mpsc::UnboundedReceiver<MessageId>) {
        let (fetch_queue, fetch_requests) = mpsc::unbounded_channel();
        let daemon = Daemon {
            home,
            store,
            node,
            blobs,
            network: config.network,
            auto_fetch_max: config.auto_fetch_max,
            fetch_queue,
            fetched: broadcast::channel(256).0,
            identity: Mutex::new(identity),
            olm: tokio::sync::Mutex::new(olm),
            nudged: Mutex::new(HashMap::new()),
            progress: watch::channel(()).0,
            announce: Notify::new(),
            outbox_retry: Notify::new(),
            fetch_slots: tokio::sync::Semaphore::new(files::MAX_CONCURRENT_FETCHES),
            events: broadcast::channel(1024).0,
            shutdown: watch::channel(false).0,
            fatal: Mutex::new(None),
            lifecycle: tokio::sync::Mutex::new(()),
            sync: Mutex::new(SyncStats::default()),
        };
        (daemon, fetch_requests)
    }

    fn me(&self) -> MemberId {
        self.store.me()
    }

    fn identity(&self) -> std::sync::MutexGuard<'_, Identity> {
        self.identity.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn serve(self: &Arc<Self>, listener: UnixListener) {
        let mut stop = self.shutdown.subscribe();
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        loop {
            tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => match rpc::check_peer(&stream) {
                        Ok(()) => {
                            tokio::spawn(self.clone().connection(stream));
                        }
                        Err(err) => warn!("refusing connection: {err}"),
                    },
                    Err(err) => warn!("accept failed: {err}"),
                },
                _ = stop.changed() => break,
                _ = tokio::signal::ctrl_c() => break,
                Some(()) = async { match sigterm.as_mut() {
                    Some(signal) => signal.recv().await,
                    None => std::future::pending().await,
                } } => break,
            }
        }
    }

    /// Handles one request (or one subscription) on a fresh connection.
    async fn connection(self: Arc<Self>, stream: UnixStream) {
        let (read, mut write) = stream.into_split();
        let mut lines = BufReader::new(read).lines();
        let Ok(Some(line)) = lines.next_line().await else {
            return;
        };
        // The next line from the client: nothing is expected before our answer (so anything,
        // normally EOF, means the client hung up), and after a `recv` answer it confirms
        // receipt.
        let (next_tx, mut next) = oneshot::channel();
        tokio::spawn(async move {
            let _ = next_tx.send(lines.next_line().await.ok().flatten());
        });

        let request: Request = match serde_json::from_str(&line) {
            Ok(request) => request,
            Err(err) => {
                let error =
                    RpcError::new(ErrorKind::InvalidArgument, format!("bad request: {err}"));
                let _ = write_line(&mut write, &Response::Error(error)).await;
                return;
            }
        };

        match request {
            Request::Subscribe => self.stream_events(write, next).await,
            Request::Shutdown => {
                // Answer first: the process exits soon after the signal.
                let _ = write_line(&mut write, &Response::Ok(serde_json::Value::Null)).await;
                let _ = self.shutdown.send(true);
            }
            Request::Recv {
                room,
                wait,
                timeout_ms,
                peek,
                limit,
            } => {
                let result = self
                    .recv(room.as_deref(), wait, timeout_ms, peek, limit, &mut next)
                    .await;
                let claimed: Vec<_> = match (&result, peek) {
                    (Ok(messages), false) => messages.iter().map(|m| m.id).collect(),
                    _ => Vec::new(),
                };
                let delivered = write_line(&mut write, &to_response(result)).await.is_ok()
                    && (claimed.is_empty()
                        || matches!(next.await, Ok(Some(ack)) if ack == rpc::RECV_ACK));
                if !delivered && !claimed.is_empty() {
                    // The client did not confirm receipt (write failed, it hung up or died):
                    // the messages stay unread.
                    if let Err(err) = self.store.mark_unread(&claimed).await {
                        warn!("could not restore unread messages: {err}");
                    }
                }
            }
            request => {
                let response = to_response(self.handle(request).await);
                let _ = write_line(&mut write, &response).await;
            }
        }
    }

    async fn stream_events(
        &self,
        mut write: OwnedWriteHalf,
        mut gone: oneshot::Receiver<Option<String>>,
    ) {
        let mut events = self.events.subscribe();
        if write_line(&mut write, &Response::Ok(serde_json::Value::Null))
            .await
            .is_err()
        {
            return;
        }
        loop {
            let event = tokio::select! {
                event = events.recv() => event,
                _ = &mut gone => return,
            };
            match event {
                Ok(event) => {
                    if write_line(&mut write, &event).await.is_err() {
                        return;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(missed)) => {
                    warn!("subscriber lagged, {missed} events dropped");
                }
                Err(broadcast::error::RecvError::Closed) => return,
            }
        }
    }

    /// Feeds node events into the database, one at a time, in arrival order. Stops the daemon
    /// if one cannot be applied (see the module docs). It is the only task that parks and
    /// drains parked operations (see `receive.rs`), starting with what a previous run left.
    async fn process_node_events(
        self: Arc<Self>,
        mut node_events: tokio::sync::mpsc::UnboundedReceiver<NodeEvent>,
    ) {
        self.drain_all_parked().await;
        while let Some(event) = node_events.recv().await {
            if let Err(err) = retry(&RETRY_DELAYS, || self.apply(&event)).await {
                self.fail(format!("cannot apply a node event: {err}"));
                return;
            }
            if let Some(ack) = events::into_ack(event)
                && let Err(err) = ack.ack().await
            {
                // Not fatal: an unacknowledged operation is merely replayed.
                warn!("ack failed: {err}");
            }
        }
    }

    /// Periodic housekeeping: stop listening on invites that expired.
    async fn maintenance(self: Arc<Self>) {
        let mut tick = tokio::time::interval(MAINTENANCE_INTERVAL);
        loop {
            tick.tick().await;
            if let Err(err) = self.stop_listening_on_expired_invites().await {
                warn!("invite maintenance failed: {err}");
            }
        }
    }

    /// Records why the daemon has to stop and stops it.
    fn fail(&self, reason: String) {
        error!("{reason}; stopping the daemon");
        *self.fatal.lock().unwrap_or_else(PoisonError::into_inner) = Some(reason);
        let _ = self.shutdown.send(true);
    }

    fn publish_event(&self, event: Event) {
        // No receivers is fine: nobody is subscribed or waiting.
        let _ = self.events.send(event);
    }
}

/// Runs `op` until it succeeds, waiting `delays[i]` after the i-th failure; returns the last
/// error once the delays are used up.
async fn retry<T, E, F>(delays: &[Duration], mut op: impl FnMut() -> F) -> Result<T, E>
where
    E: std::fmt::Display,
    F: Future<Output = Result<T, E>>,
{
    let mut delays = delays.iter();
    loop {
        match op().await {
            Ok(value) => return Ok(value),
            Err(err) => match delays.next() {
                Some(delay) => {
                    warn!("attempt failed, retrying in {delay:?}: {err}");
                    tokio::time::sleep(*delay).await;
                }
                None => return Err(err),
            },
        }
    }
}

fn to_response<T: serde::Serialize>(result: Result<T, RpcError>) -> Response {
    match result.and_then(|value| {
        serde_json::to_value(value)
            .map_err(|err| RpcError::new(ErrorKind::Internal, err.to_string()))
    }) {
        Ok(value) => Response::Ok(value),
        Err(err) => Response::Error(err),
    }
}

async fn write_line<T: serde::Serialize>(write: &mut OwnedWriteHalf, value: &T) -> io::Result<()> {
    let mut line = serde_json::to_vec(value).map_err(io::Error::other)?;
    line.push(b'\n');
    write.write_all(&line).await
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    #[tokio::test]
    async fn retry_gives_up_after_the_last_delay() {
        let attempts = AtomicU32::new(0);
        let delays = [Duration::from_millis(1); 3];
        let result: Result<(), String> = retry(&delays, || async {
            attempts.fetch_add(1, Ordering::SeqCst);
            Err("disk full".to_owned())
        })
        .await;
        assert_eq!(result, Err("disk full".to_owned()));
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            4,
            "first try plus one per delay"
        );
    }

    #[tokio::test]
    async fn retry_stops_at_the_first_success() {
        let attempts = AtomicU32::new(0);
        let delays = [Duration::from_millis(1); 3];
        let result: Result<u32, String> = retry(&delays, || async {
            match attempts.fetch_add(1, Ordering::SeqCst) {
                0 => Err("busy".to_owned()),
                n => Ok(n),
            }
        })
        .await;
        assert_eq!(result, Ok(1));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }
}

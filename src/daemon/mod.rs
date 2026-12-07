//! The long-running daemon: owns the p2panda node and atch's database for one data dir and
//! serves the RPC protocol ([`crate::rpc`]) on a Unix socket.
//!
//! Exactly one daemon runs per data dir, enforced with an exclusive lock on `daemon.lock`
//! (released by the OS even if the process dies). Work is split into:
//!
//! - `events`: turns [`NodeEvent`]s into database state (then acks them), auto-admits
//!   invited joiners, reassembles files, and fans out [`Event`]s to subscribers;
//! - `handlers`: answers RPC requests;
//! - this module: startup, the socket server and connection handling.

mod errors;
mod events;
mod handlers;

use std::collections::HashSet;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::unix::OwnedWriteHalf;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, oneshot, watch};
use tracing::{info, warn};

use crate::home::{Home, HomeError};
use crate::ids::MemberId;
use crate::model::Event;
use crate::node::{Identity, IdentityError, NetworkConfig, Node, NodeError, NodeEvent};
use crate::rpc::{ErrorKind, Request, Response, RpcError};
use crate::store::{Store, StoreError};

/// Reasons the daemon could not start.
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
    #[error("{context}: {source}")]
    Io {
        context: &'static str,
        source: io::Error,
    },
}

/// Shared daemon state.
struct Daemon {
    home: Home,
    store: Store,
    node: Node,
    network: NetworkConfig,
    identity: Mutex<Identity>,
    /// Fan-out of [`Event`]s to subscribers and internal waiters (`recv`, `room join`).
    events: broadcast::Sender<Event>,
    shutdown: watch::Sender<bool>,
    sync: Mutex<SyncStats>,
}

#[derive(Default)]
struct SyncStats {
    peers: HashSet<MemberId>,
    last_ms: Option<u64>,
}

/// Runs the daemon in the foreground until it is asked to stop (RPC, SIGTERM or Ctrl-C).
pub async fn run(home: Home, network: NetworkConfig) -> Result<(), DaemonError> {
    home.ensure()?;
    let _lock = lock(&home)?;
    let identity = Identity::load(&home.identity_file())?
        .ok_or_else(|| DaemonError::NotInitialized(home.root().to_owned()))?;
    let store = Store::open(&home.atch_db(), identity.id()).await?;
    let (node, node_events) = Node::spawn(&identity, &home.p2panda_db(), &network).await?;
    let listener = bind(&home)?;
    info!(id = %identity.id(), home = %home.root().display(), "daemon started");

    let (events, _) = broadcast::channel(1024);
    let (shutdown, _) = watch::channel(false);
    let daemon = Arc::new(Daemon {
        home: home.clone(),
        store,
        node,
        network,
        identity: Mutex::new(identity),
        events,
        shutdown,
        sync: Mutex::new(SyncStats::default()),
    });

    let processor = tokio::spawn(daemon.clone().process_node_events(node_events));
    daemon.open_rooms().await?;
    daemon.serve(listener).await;

    processor.abort();
    let _ = fs::remove_file(home.socket());
    info!("daemon stopped");
    Ok(())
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

/// Binds the socket with owner-only permissions. A leftover socket file is stale (we hold
/// the lock), so it is replaced.
fn bind(home: &Home) -> Result<UnixListener, DaemonError> {
    let path = home.socket();
    let _ = fs::remove_file(&path);
    let io_err = |context| move |source| DaemonError::Io { context, source };
    let listener = UnixListener::bind(&path).map_err(io_err("cannot bind socket"))?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
        .map_err(io_err("cannot restrict socket permissions"))?;
    Ok(listener)
}

impl Daemon {
    fn me(&self) -> MemberId {
        self.store.me()
    }

    fn identity(&self) -> std::sync::MutexGuard<'_, Identity> {
        self.identity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    async fn serve(self: &Arc<Self>, listener: UnixListener) {
        let mut stop = self.shutdown.subscribe();
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        loop {
            tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => {
                        tokio::spawn(self.clone().connection(stream));
                    }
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
        // Anything after the request line (normally EOF) means the client hung up.
        let (gone_tx, mut gone) = oneshot::channel();
        tokio::spawn(async move {
            let _ = lines.next_line().await;
            let _ = gone_tx.send(());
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
            Request::Subscribe => self.stream_events(write, gone).await,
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
            } => {
                let result = self
                    .recv(room.as_deref(), wait, timeout_ms, peek, &mut gone)
                    .await;
                let claimed: Vec<_> = match (&result, peek) {
                    (Ok(messages), false) => messages.iter().map(|m| m.id).collect(),
                    _ => Vec::new(),
                };
                let response = to_response(result);
                if write_line(&mut write, &response).await.is_err() && !claimed.is_empty() {
                    // The client vanished after we marked messages read: keep them unread.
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

    async fn stream_events(&self, mut write: OwnedWriteHalf, mut gone: oneshot::Receiver<()>) {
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

    /// Feeds node events into the database, one at a time, in arrival order.
    async fn process_node_events(
        self: Arc<Self>,
        mut node_events: tokio::sync::mpsc::UnboundedReceiver<NodeEvent>,
    ) {
        while let Some(event) = node_events.recv().await {
            self.handle_node_event(event).await;
        }
    }

    fn publish_event(&self, event: Event) {
        // No receivers is fine: nobody is subscribed or waiting.
        let _ = self.events.send(event);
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

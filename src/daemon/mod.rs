//! Daemon bootstrap: paths, database, endpoint, RPC socket, pidfile, readiness.
//!
//! [`Daemon::start`] wires the pieces together and returns a running handle;
//! [`Daemon::shutdown`] drains them and removes the socket and pidfile. Signal
//! handling is deliberately *not* part of `start`, so tests can run several
//! daemons in one process; the foreground runner in [`crate::cli`] installs the
//! handlers and awaits [`Daemon::wait_for_shutdown`].

use std::{fmt, fs, io, net::SocketAddr, path::Path, sync::Arc, time::Instant};

use anyhow::{Context, Result, bail};
use iroh::{Endpoint, protocol::Router};
use iroh_gossip::net::Gossip;
use pidlock::Pidlock;
use tokio::{sync::watch, task::JoinHandle};
use tracing::{info, warn};

use crate::{
    bus::EventBus,
    db::{Db, identity::Identity},
    ipc::{Client, Method},
    paths::Paths,
};

pub mod net;
pub mod protocol;
pub mod rooms;
pub mod rpc;

use net::RelaySetting;

/// How a daemon is started.
pub struct DaemonConfig {
    /// The resolved on-disk locations.
    pub paths: Paths,
    /// Which iroh preset to bind with.
    pub relay: RelaySetting,
    /// Restrict the endpoint to one socket address; tests use loopback.
    pub bind_addr: Option<SocketAddr>,
}

/// A cooperative shutdown signal.
#[derive(Clone)]
pub struct Shutdown {
    tx: watch::Sender<bool>,
}

impl Shutdown {
    fn new() -> Self {
        let (tx, _rx) = watch::channel(false);
        Self { tx }
    }

    /// Fires the signal; every waiter wakes.
    pub fn trigger(&self) {
        self.tx.send_replace(true);
    }

    /// Whether the signal has fired.
    pub fn is_triggered(&self) -> bool {
        *self.tx.borrow()
    }

    /// Waits until the signal fires (or the sender is dropped).
    pub async fn wait(&self) {
        let mut rx = self.tx.subscribe();
        if *rx.borrow() {
            return;
        }
        while rx.changed().await.is_ok() {
            if *rx.borrow() {
                return;
            }
        }
    }
}

impl fmt::Debug for Shutdown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shutdown")
            .field("triggered", &self.is_triggered())
            .finish()
    }
}

/// A running daemon.
pub struct Daemon {
    paths: Paths,
    db: Arc<Db>,
    identity: Identity,
    endpoint: Endpoint,
    router: Router,
    rooms: Arc<rooms::Rooms>,
    shutdown: Shutdown,
    rpc: JoinHandle<()>,
    outbox: JoinHandle<()>,
    pidfile: Pidlock,
}

impl Daemon {
    /// Opens the store, binds the endpoint and the RPC socket, and starts the
    /// router and outbox worker.
    ///
    /// Fails if `atch init` has not run or another daemon holds the pidfile.
    pub async fn start(config: DaemonConfig) -> Result<Self> {
        config
            .paths
            .ensure_data_dir()
            .context("creating the data directory")?;
        config
            .paths
            .ensure_db_file()
            .context("creating the database file")?;
        let pidfile = acquire_pidfile(config.paths.pid_file())?;

        let db = Arc::new(
            Db::open(config.paths.db_file())
                .await
                .context("opening the database")?,
        );
        let identity = db
            .require_identity()
            .await
            .context("loading the identity; run `atch init` first")?;

        let endpoint = net::bind_endpoint(
            &identity.secret_key,
            config.relay,
            config.bind_addr,
            config.paths.port_file(),
        )
        .await?;
        net::wait_online(&endpoint, config.relay).await;

        let bus = Arc::new(EventBus::default());
        let shutdown = Shutdown::new();
        let local = identity.peer_id;
        let gossip = Gossip::builder()
            .max_message_size(rooms::MAX_MESSAGE_SIZE)
            .spawn(endpoint.clone());
        let rooms = rooms::Rooms::new(
            db.clone(),
            bus.clone(),
            endpoint.clone(),
            gossip.clone(),
            identity.secret_key.clone(),
        );
        let router = net::spawn_router(
            endpoint.clone(),
            db.clone(),
            bus.clone(),
            local,
            shutdown.clone(),
            rooms.clone(),
            gossip,
        );
        rooms.start_all().await.context("starting room services")?;
        let outbox = net::spawn_outbox(db.clone(), endpoint.clone(), shutdown.clone());

        let listener = rpc::bind_socket(config.paths.socket_file())
            .await
            .context("binding the RPC socket")?;
        let started = Instant::now();
        let state = Arc::new(rpc::RpcState {
            db: db.clone(),
            bus,
            identity: identity.clone(),
            endpoint: endpoint.clone(),
            rooms: rooms.clone(),
            started,
            shutdown: shutdown.clone(),
        });
        let rpc = rpc::spawn(listener, state);

        info!(peer = %local, socket = %config.paths.socket_file().display(), "daemon started");
        Ok(Self {
            paths: config.paths,
            db,
            identity,
            endpoint,
            router,
            rooms,
            shutdown,
            rpc,
            outbox,
            pidfile,
        })
    }

    /// The Unix socket the daemon serves RPC on.
    pub fn socket_path(&self) -> &Path {
        self.paths.socket_file()
    }

    /// This node's peer id.
    pub fn local_peer(&self) -> crate::model::PeerId {
        self.identity.peer_id
    }

    /// This node's identity.
    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    /// The bound iroh endpoint.
    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// A clone of the shutdown signal, for callers that need to observe it.
    pub fn shutdown_signal(&self) -> Shutdown {
        self.shutdown.clone()
    }

    /// Waits until something asks the daemon to stop.
    pub async fn wait_for_shutdown(&self) {
        self.shutdown.wait().await;
    }

    /// Stops every task, closes the endpoint and removes the socket and pidfile.
    pub async fn shutdown(self) {
        let Self {
            paths,
            db,
            identity: _,
            endpoint,
            router,
            rooms,
            shutdown,
            rpc,
            outbox,
            pidfile,
        } = self;

        shutdown.trigger();
        rpc.abort();
        outbox.abort();
        let _ = rpc.await;
        let _ = outbox.await;
        rooms.shutdown().await;
        if let Err(error) = router.shutdown().await {
            warn!(error = %error, "the router did not shut down cleanly");
        }
        drop(endpoint);
        drop(db);

        match fs::remove_file(paths.socket_file()) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => warn!(error = %error, "could not remove the RPC socket"),
        }
        drop(pidfile);
    }
}

/// Takes the pidfile, refusing to start a second daemon.
fn acquire_pidfile(path: &Path) -> Result<Pidlock> {
    let mut lock = Pidlock::new_validated(path)
        .map_err(|error| anyhow::anyhow!("preparing the pidfile {}: {error}", path.display()))?;
    match lock.acquire() {
        Ok(()) => Ok(lock),
        Err(pidlock::PidlockError::LockExists) => bail!(
            "another daemon is already running (pidfile {})",
            path.display()
        ),
        Err(error) => Err(anyhow::anyhow!(
            "acquiring the pidfile {}: {error}",
            path.display()
        )),
    }
}

/// Whether a daemon is answering on `paths`' socket.
pub async fn is_running(paths: &Paths) -> bool {
    ping(paths).await.is_ok()
}

/// A one-shot `ping` against the daemon socket.
pub async fn ping(paths: &Paths) -> Result<()> {
    let mut client = Client::connect(paths.socket_file()).await?;
    let _: serde_json::Value = client.call(Method::Ping, ()).await?;
    Ok(())
}

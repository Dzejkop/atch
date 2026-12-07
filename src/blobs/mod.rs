//! The iroh-blobs boundary: how file content moves between peers, without atch keeping a copy.
//!
//! Every iroh, iroh-blobs and bao-tree type stays inside this module tree, as p2panda's stay
//! inside [`crate::node`]. A file is identified by the BLAKE3 hash of its content (iroh-blobs'
//! verified streaming: every 16 KiB chunk group is checked against the hash as it arrives).
//!
//! **Offering** a file imports it into an iroh-blobs file system store *by reference*
//! ([`ImportMode::TryReference`], data inlining off): the store records the file's path, size
//! and hash tree (outboard), never its content, and serves the content by reading the file at
//! that path whenever someone asks for its hash. If the file is moved, changed or deleted after
//! it was offered, fetching it fails (unreadable, or content that no longer matches the hash).
//! The store lives under `blobs/` and is only created by the first offer, so a node that never
//! offers a file has none; garbage collection is off, so references stay until the data dir is
//! deleted.
//!
//! **Fetching** streams a blob straight from its provider into a writer the caller chooses,
//! without any store: only content that verified against the hash is written, and nothing
//! beyond the offered size is ever requested.
//!
//! p2panda's node does not expose its iroh endpoint, so blobs get their own: a second iroh
//! endpoint with its own persisted key (`key.rs`), the same relays as the node and no address
//! lookup service; it rebinds the UDP ports it had before a restart (`port.rs`) so that the
//! direct addresses in earlier offers stay valid. Connections are encrypted and authenticate the
//! provider's endpoint id named in the offer (`addr.rs`). It serves every offered file to anyone
//! who asks by hash: there is no access control (the hash only travels in end-to-end encrypted
//! offers).

mod addr;
mod key;
mod port;

use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bao_tree::io::BaoContentItem;
use iroh::endpoint::{BindOpts, presets};
use iroh::protocol::Router;
use iroh::{Endpoint, RelayMode, RelayUrl, SecretKey};
use iroh_blobs::api::blobs::{AddPathOptions, BlobStatus, ImportMode};
use iroh_blobs::get::fsm::{self, BlobContentNext, ConnectedNext, EndBlobNext};
use iroh_blobs::protocol::GetRequest;
use iroh_blobs::store::fs::FsStore;
use iroh_blobs::store::fs::options::{InlineOptions, Options};
use iroh_blobs::{BlobFormat, BlobsProtocol, Hash};
use thiserror::Error;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::OnceCell;
use tokio::time::Instant;

use crate::ids::BlobId;
use crate::wire::BlobProvider;

/// Longest wait for a connection to a provider before it counts as unreachable.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Failures at the blobs boundary; library errors are flattened to strings.
#[derive(Debug, Error)]
pub enum BlobsError {
    #[error("cannot open the blob store: {0}")]
    Store(String),
    #[error("cannot start the blobs endpoint: {0}")]
    Spawn(String),
    #[error("cannot read or write {path}: {source}")]
    Key { path: PathBuf, source: io::Error },
    #[error("invalid relay URL `{0}`")]
    InvalidRelay(String),
    #[error("cannot offer {path}: {reason}")]
    Offer { path: PathBuf, reason: String },
    #[error("the offer's provider address is unusable: {0}")]
    InvalidProvider(String),
    /// The provider could not be reached at all (offline, or no common network path).
    #[error("cannot connect to the provider: {0}")]
    Unreachable(String),
    /// Connected, but the provider did not deliver the offered content (it no longer has the
    /// file, the file changed since it was offered, or the transfer broke off).
    #[error("transfer failed: {0}")]
    Transfer(String),
    #[error("the provider's file is not the offered {expected} bytes (changed since?)")]
    WrongSize { expected: u64 },
    #[error("the transfer did not finish in time")]
    TimedOut,
    /// Writing the fetched content failed locally.
    #[error("cannot write the file: {0}")]
    Write(io::Error),
}

/// The blobs endpoint, and the store of the files we offered once there is one.
pub struct Blobs {
    endpoint: Endpoint,
    relays: Vec<RelayUrl>,
    store_dir: PathBuf,
    server: OnceCell<Server>,
}

/// The store of our offered files and the router that serves them.
struct Server {
    store: FsStore,
    router: Router,
}

impl Blobs {
    /// Starts the endpoint (key in `key_path`, its ports next to it with the extension `port`),
    /// using `relays` (none: direct connections only). Files offered before are served again
    /// from the store in `store_dir`, if there is one.
    pub async fn spawn(
        store_dir: &Path,
        key_path: &Path,
        relays: &[String],
    ) -> Result<Self, BlobsError> {
        let relays = relays
            .iter()
            .map(|url| {
                url.parse::<RelayUrl>()
                    .map_err(|_| BlobsError::InvalidRelay(url.clone()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let relay_mode = match relays.is_empty() {
            true => RelayMode::Disabled,
            false => RelayMode::custom(relays.clone()),
        };
        let key = key::load_or_create(key_path)?;
        let ports_path = key_path.with_extension("port");
        let remembered = port::Ports::load(&ports_path);
        // IPv4 is required and IPv6 optional, so a failure is IPv4's port: keep IPv6's.
        let endpoint = match bind(&key, &relay_mode, remembered).await {
            Ok(endpoint) => endpoint,
            Err(err) if remembered.v4 != 0 => {
                tracing::warn!(%err, port = remembered.v4, "cannot rebind the blobs IPv4 port");
                let fallback = port::Ports {
                    v4: 0,
                    ..remembered
                };
                bind(&key, &relay_mode, fallback).await?
            }
            Err(err) => return Err(err),
        };
        let bound = port::Ports::of(&endpoint.bound_sockets());
        bound.warn_if_moved(remembered);
        bound.save(&ports_path);
        let blobs = Self {
            endpoint,
            relays,
            store_dir: store_dir.to_owned(),
            server: OnceCell::new(),
        };
        if store_dir.exists() {
            blobs.server().await?;
        }
        Ok(blobs)
    }

    /// Where others fetch our files from, for an offer.
    pub fn provider(&self) -> BlobProvider {
        addr::to_provider(&self.endpoint.addr(), &self.relays)
    }

    /// Makes the regular file at the absolute `path` fetchable by its hash, without copying
    /// it (see the module docs). Returns its id and size once the reference is durably stored.
    pub async fn offer(&self, path: &Path) -> Result<(BlobId, u64), BlobsError> {
        let offer_err = |reason: String| BlobsError::Offer {
            path: path.to_owned(),
            reason,
        };
        let store = &self.server().await?.store;
        let tag = store
            .add_path_with_opts(AddPathOptions {
                path: path.to_owned(),
                format: BlobFormat::Raw,
                mode: ImportMode::TryReference,
            })
            .temp_tag()
            .await
            .map_err(|err| offer_err(err.to_string()))?;
        let hash = tag.hash();
        let size = match store.blobs().status(hash).await {
            Ok(BlobStatus::Complete { size }) => size,
            Ok(_) => return Err(offer_err("incomplete after import".into())),
            Err(err) => return Err(offer_err(err.to_string())),
        };
        store
            .sync_db()
            .await
            .map_err(|err| offer_err(err.to_string()))?;
        Ok((BlobId::from_bytes(*hash.as_bytes()), size))
    }

    /// Streams `blob`, which must be `size` bytes, from `provider` into `out`, giving up at
    /// `deadline`. Everything written verified against the blob's hash; on an error, what was
    /// written so far is a verified prefix the caller must discard.
    pub async fn fetch(
        &self,
        blob: BlobId,
        size: u64,
        provider: &BlobProvider,
        out: &mut (impl AsyncWrite + Unpin),
        deadline: Instant,
    ) -> Result<(), BlobsError> {
        let addr = addr::to_endpoint_addr(provider)?;
        let connecting = self.endpoint.connect(addr, iroh_blobs::ALPN);
        let connect_by = deadline.min(Instant::now() + CONNECT_TIMEOUT);
        let connection = tokio::time::timeout_at(connect_by, connecting)
            .await
            .map_err(|_| BlobsError::Unreachable("timed out".into()))?
            .map_err(|err| BlobsError::Unreachable(err.to_string()))?;
        tokio::time::timeout_at(deadline, receive(connection, hash(blob), size, out))
            .await
            .map_err(|_| BlobsError::TimedOut)?
    }

    /// Stops serving and flushes the store.
    pub async fn shutdown(&self) {
        match self.server.get() {
            // Shutting the router down also closes the endpoint and the store (via the
            // protocol handler).
            Some(server) => {
                let _ = server.router.shutdown().await;
            }
            None => self.endpoint.close().await,
        }
    }

    /// The store and the router serving it, opened (and created) on first use.
    async fn server(&self) -> Result<&Server, BlobsError> {
        self.server
            .get_or_try_init(|| async {
                let store_err = |err: &dyn std::fmt::Display| BlobsError::Store(err.to_string());
                std::fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(&self.store_dir)
                    .map_err(|err| store_err(&err))?;
                let options = Options {
                    // Not even small files' content goes into the store's database.
                    inline: InlineOptions {
                        max_data_inlined: 0,
                        ..InlineOptions::default()
                    },
                    ..Options::new(&self.store_dir)
                };
                let store = FsStore::load_with_opts(self.store_dir.join("blobs.db"), options)
                    .await
                    .map_err(|err| store_err(&err))?;
                let router = Router::builder(self.endpoint.clone())
                    .accept(iroh_blobs::ALPN, BlobsProtocol::new(&store, None))
                    .spawn();
                Ok(Server { store, router })
            })
            .await
    }
}

/// Receives one whole blob of `size` bytes on `connection`, writing its verified content to
/// `out` in order.
async fn receive(
    connection: iroh::endpoint::Connection,
    hash: Hash,
    size: u64,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<(), BlobsError> {
    let connected = fsm::start(connection, GetRequest::blob(hash), Default::default())
        .next()
        .await
        .map_err(transfer)?;
    let ConnectedNext::StartRoot(root) = connected.next().await.map_err(transfer)? else {
        return Err(BlobsError::Transfer("unexpected response".into()));
    };
    let (mut content, claimed) = root.next().next().await.map_err(transfer)?;
    // The claim is verified with the last chunk; checking it first means that no more than
    // `size` bytes are ever read or written.
    if claimed != size {
        return Err(BlobsError::WrongSize { expected: size });
    }
    let mut written = 0;
    let end = loop {
        match content.next().await {
            BlobContentNext::More((next, item)) => {
                if let BaoContentItem::Leaf(leaf) = item.map_err(transfer)? {
                    if leaf.offset != written {
                        return Err(BlobsError::Transfer("content out of order".into()));
                    }
                    out.write_all(&leaf.data).await.map_err(BlobsError::Write)?;
                    written += leaf.data.len() as u64;
                }
                content = next;
            }
            BlobContentNext::Done(end) => break end,
        }
    };
    if written != size {
        return Err(BlobsError::Transfer("the content ended early".into()));
    }
    out.flush().await.map_err(BlobsError::Write)?;
    if let EndBlobNext::Closing(closing) = end.next() {
        // Everything arrived and verified; this only ends the request politely.
        let _ = closing.next().await;
    }
    Ok(())
}

/// Binds the endpoint on all interfaces at `ports` (0: any).
async fn bind(
    key: &SecretKey,
    relay_mode: &RelayMode,
    ports: port::Ports,
) -> Result<Endpoint, BlobsError> {
    let spawn = |err: &dyn std::fmt::Display| BlobsError::Spawn(err.to_string());
    Endpoint::builder(presets::Minimal)
        .secret_key(key.clone())
        .relay_mode(relay_mode.clone())
        .clear_ip_transports()
        .bind_addr(SocketAddr::from((Ipv4Addr::UNSPECIFIED, ports.v4)))
        .map_err(|err| spawn(&err))?
        // IPv6 is optional, as in iroh's default setup.
        .bind_addr_with_opts(
            SocketAddr::from((Ipv6Addr::UNSPECIFIED, ports.v6)),
            BindOpts::default().set_is_required(false),
        )
        .map_err(|err| spawn(&err))?
        .bind()
        .await
        .map_err(|err| spawn(&err))
}

fn hash(blob: BlobId) -> Hash {
    Hash::from_bytes(*blob.as_bytes())
}

fn transfer(err: impl std::fmt::Display) -> BlobsError {
    BlobsError::Transfer(err.to_string())
}

#[cfg(test)]
mod tests;

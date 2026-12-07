//! The iroh-blobs boundary: where file content is stored and how it moves between peers.
//!
//! Every iroh and iroh-blobs type stays inside this module tree, as p2panda's stay inside
//! [`crate::node`]. Blobs are opaque, content-addressed byte strings (BLAKE3, verified while
//! streaming); atch only ever stores file *ciphertext* here (see [`crate::files`]), so serving
//! a blob reveals nothing to someone who lacks the key from the encrypted room message that
//! offered it.
//!
//! p2panda's node does not expose its iroh endpoint, so blobs get their own: a second iroh
//! endpoint with its own persisted key (`key.rs`), the same relays as the node and no address
//! lookup service; it rebinds the UDP ports it had before a restart (`port.rs`) so that the
//! direct addresses in earlier offers stay valid. It serves every blob in the store, ours and
//! those we fetched, to anyone who asks by hash (no access control: the hash is only known to
//! room members, and the content is ciphertext) and fetches blobs directly from the endpoint a
//! file offer names (`addr.rs`).
//!
//! The store is iroh-blobs' file system store under `blobs/`, with garbage collection off:
//! blobs stay until the data dir is deleted.

mod addr;
mod key;
mod port;

use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use futures::{Stream, StreamExt};
use iroh::endpoint::{BindOpts, presets};
use iroh::protocol::Router;
use iroh::{Endpoint, RelayMode, RelayUrl, SecretKey};
use iroh_blobs::api::blobs::BlobStatus;
use iroh_blobs::api::remote::GetProgressItem;
use iroh_blobs::protocol::{ChunkRanges, ChunkRangesExt, GetRequest};
use iroh_blobs::store::fs::FsStore;
use iroh_blobs::{BlobsProtocol, Hash};
use thiserror::Error;
use tokio::io::AsyncRead;

use crate::ids::BlobId;
use crate::wire::BlobProvider;

/// How long connecting to a provider may take before it counts as unreachable.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Failures at the blobs boundary; library errors are flattened to strings.
#[derive(Debug, Error)]
pub enum BlobsError {
    #[error("cannot open the blob store: {0}")]
    Store(String),
    #[error("cannot start the blobs endpoint: {0}")]
    Spawn(String),
    #[error("cannot read or write {path}: {source}")]
    Key {
        path: std::path::PathBuf,
        source: io::Error,
    },
    #[error("invalid relay URL `{0}`")]
    InvalidRelay(String),
    #[error("the offer's provider address is unusable: {0}")]
    InvalidProvider(String),
    /// The provider could not be reached at all (offline, or no common network path).
    #[error("cannot connect to the provider: {0}")]
    Unreachable(String),
    /// Connected, but the transfer did not finish.
    #[error("transfer failed: {0}")]
    Transfer(String),
    #[error("the provider's blob is not the offered {expected} bytes")]
    WrongSize { expected: u64 },
    #[error("blob store error: {0}")]
    Local(String),
}

/// The blob store and the endpoint serving it.
pub struct Blobs {
    store: FsStore,
    router: Router,
    relays: Vec<RelayUrl>,
}

impl Blobs {
    /// Opens the store in `dir` and starts the endpoint (key in `key_path`, its ports next to
    /// it with the extension `port`), using `relays` (none: direct connections only).
    pub async fn spawn(dir: &Path, key_path: &Path, relays: &[String]) -> Result<Self, BlobsError> {
        let relays = relays
            .iter()
            .map(|url| {
                url.parse::<RelayUrl>()
                    .map_err(|_| BlobsError::InvalidRelay(url.clone()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let store = FsStore::load(dir)
            .await
            .map_err(|err| BlobsError::Store(err.to_string()))?;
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
        let router = Router::builder(endpoint)
            .accept(iroh_blobs::ALPN, BlobsProtocol::new(&store, None))
            .spawn();
        Ok(Self {
            store,
            router,
            relays,
        })
    }

    /// Where others fetch our blobs from, for an offer.
    pub fn provider(&self) -> BlobProvider {
        addr::to_provider(&self.router.endpoint().addr(), &self.relays)
    }

    /// Stores a blob read from `data`; returns its id once it is durably stored.
    pub async fn add(
        &self,
        data: impl Stream<Item = io::Result<Bytes>> + Send + 'static,
    ) -> Result<BlobId, BlobsError> {
        let tag = self
            .store
            .add_stream(data)
            .await
            .temp_tag()
            .await
            .map_err(local)?;
        self.store.sync_db().await.map_err(local)?;
        Ok(BlobId::from_bytes(*tag.hash().as_bytes()))
    }

    /// Whether the whole blob is in the store.
    pub async fn has(&self, blob: BlobId) -> Result<bool, BlobsError> {
        let status = self.store.blobs().status(hash(blob)).await.map_err(local)?;
        Ok(matches!(status, BlobStatus::Complete { .. }))
    }

    /// Fetches `blob`, which must be `size` bytes, from `provider` (resuming what an earlier
    /// attempt stored). Returns once it is complete and durably stored. Only the first `size`
    /// bytes are ever requested, so however often it is retried, no more than that (rounded up
    /// to a 1 KiB chunk) is stored for a blob that turns out to be larger.
    pub async fn fetch(
        &self,
        blob: BlobId,
        size: u64,
        provider: &BlobProvider,
    ) -> Result<(), BlobsError> {
        match self.store.blobs().status(hash(blob)).await.map_err(local)? {
            BlobStatus::Complete { size: stored } if stored == size => return Ok(()),
            BlobStatus::Complete { .. } => return Err(BlobsError::WrongSize { expected: size }),
            _ => {}
        }
        let request = GetRequest::blob_ranges(hash(blob), ChunkRanges::bytes(..size));
        let missing = self
            .store
            .remote()
            .local_for_request(request)
            .await
            .map_err(local)?
            .missing();
        let addr = addr::to_endpoint_addr(provider)?;
        let connecting = self.router.endpoint().connect(addr, iroh_blobs::ALPN);
        let connection = tokio::time::timeout(CONNECT_TIMEOUT, connecting)
            .await
            .map_err(|_| BlobsError::Unreachable("timed out".into()))?
            .map_err(|err| BlobsError::Unreachable(err.to_string()))?;
        let mut progress = self
            .store
            .remote()
            .execute_get(connection, missing)
            .stream();
        while let Some(item) = progress.next().await {
            match item {
                // Payload bytes of this request; more than the whole blob means it is not ours.
                GetProgressItem::Progress(bytes) if bytes > size => {
                    return Err(BlobsError::WrongSize { expected: size });
                }
                GetProgressItem::Progress(_) => {}
                GetProgressItem::Done(_) => break,
                GetProgressItem::Error(err) => return Err(BlobsError::Transfer(err.to_string())),
            }
        }
        match self.store.blobs().status(hash(blob)).await.map_err(local)? {
            BlobStatus::Complete { size: stored } if stored == size => {}
            BlobStatus::Complete { .. } => return Err(BlobsError::WrongSize { expected: size }),
            _ => {
                return Err(BlobsError::Transfer(
                    "the provider stopped early, or its blob is larger than offered".into(),
                ));
            }
        }
        self.store.sync_db().await.map_err(local)
    }

    /// Reads a complete blob.
    pub fn reader(&self, blob: BlobId) -> impl AsyncRead + Send + Unpin + use<> {
        self.store.blobs().reader(hash(blob))
    }

    /// Stops serving and flushes the store.
    pub async fn shutdown(&self) {
        // Shutting the router down also shuts the store down (via the protocol handler).
        let _ = self.router.shutdown().await;
    }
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

fn local(err: impl std::fmt::Display) -> BlobsError {
    BlobsError::Local(err.to_string())
}

#[cfg(test)]
mod tests;

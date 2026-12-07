//! Mapping internal errors onto RPC error kinds (and thus CLI exit codes).

use crate::blobs::BlobsError;
use crate::crypto::CryptoError;
use crate::files::FileError;
use crate::invite::InviteError;
use crate::node::NodeError;
use crate::resolve::ResolveError;
use crate::rpc::{ErrorKind, RpcError};
use crate::store::StoreError;
use crate::wire::WireError;

impl From<StoreError> for RpcError {
    fn from(err: StoreError) -> Self {
        RpcError::new(ErrorKind::Internal, err.to_string())
    }
}

impl From<CryptoError> for RpcError {
    fn from(err: CryptoError) -> Self {
        RpcError::new(ErrorKind::Internal, err.to_string())
    }
}

impl From<WireError> for RpcError {
    fn from(err: WireError) -> Self {
        RpcError::new(ErrorKind::Internal, err.to_string())
    }
}

impl From<NodeError> for RpcError {
    fn from(err: NodeError) -> Self {
        let kind = match err {
            NodeError::NotOpen(_) => ErrorKind::NotPermitted,
            NodeError::InvalidMember(_) | NodeError::InvalidRelay(_) => ErrorKind::InvalidArgument,
            NodeError::Spawn(_) | NodeError::P2panda(_) => ErrorKind::Internal,
        };
        RpcError::new(kind, err.to_string())
    }
}

impl From<ResolveError> for RpcError {
    fn from(err: ResolveError) -> Self {
        let kind = match err {
            ResolveError::NotFound { .. } => ErrorKind::NotFound,
            ResolveError::Ambiguous { .. } => ErrorKind::Ambiguous,
        };
        RpcError::new(kind, err.to_string())
    }
}

impl From<InviteError> for RpcError {
    fn from(err: InviteError) -> Self {
        let kind = match err {
            InviteError::Random(_) => ErrorKind::Internal,
            _ => ErrorKind::InvalidArgument,
        };
        RpcError::new(kind, err.to_string())
    }
}

impl From<FileError> for RpcError {
    fn from(err: FileError) -> Self {
        let kind = match err {
            FileError::TooLarge | FileError::Changed => ErrorKind::InvalidArgument,
            FileError::Truncated | FileError::Corrupt | FileError::Io(_) => ErrorKind::Internal,
        };
        RpcError::new(kind, err.to_string())
    }
}

impl From<BlobsError> for RpcError {
    fn from(err: BlobsError) -> Self {
        RpcError::new(ErrorKind::Internal, err.to_string())
    }
}

/// Shorthand for errors raised directly by handlers.
pub fn invalid(message: impl Into<String>) -> RpcError {
    RpcError::new(ErrorKind::InvalidArgument, message)
}

pub fn not_permitted(message: impl Into<String>) -> RpcError {
    RpcError::new(ErrorKind::NotPermitted, message)
}

pub fn internal(message: impl Into<String>) -> RpcError {
    RpcError::new(ErrorKind::Internal, message)
}

//! How a file offer says where to fetch the file from: our blobs endpoint's id with the relay
//! URLs and direct socket addresses it can be reached on ([`BlobProvider`]), and back.
//!
//! There is no address lookup service (no DNS, no pkarr): the offer itself must carry enough to
//! connect. With relays disabled (`ATCH_RELAY=none`, as in the tests) that is the direct
//! addresses only, which is what makes localhost and LAN transfers work.

use std::net::SocketAddr;

use iroh::{EndpointAddr, EndpointId, RelayUrl, TransportAddr};
use serde_bytes::ByteArray;

use super::BlobsError;
use crate::wire::BlobProvider;

/// Most relay URLs and direct addresses taken from a (sender-chosen) offer.
const MAX_ADDRS: usize = 16;

/// Our address for an offer. `relays` are the configured relays, offered while the endpoint has
/// not picked a home relay yet.
pub(super) fn to_provider(addr: &EndpointAddr, relays: &[RelayUrl]) -> BlobProvider {
    let mut home: Vec<String> = addr.relay_urls().map(ToString::to_string).collect();
    if home.is_empty() {
        home = relays.iter().map(ToString::to_string).collect();
    }
    BlobProvider {
        endpoint: ByteArray::new(*addr.id.as_bytes()),
        relays: home,
        addrs: addr.ip_addrs().map(ToString::to_string).collect(),
    }
}

/// The endpoint address an offer names. Unparseable relay URLs and socket addresses are skipped;
/// an offer with no usable address at all is invalid.
pub(super) fn to_endpoint_addr(provider: &BlobProvider) -> Result<EndpointAddr, BlobsError> {
    let id = EndpointId::from_bytes(&provider.endpoint.into_array())
        .map_err(|err| BlobsError::InvalidProvider(err.to_string()))?;
    let relays = provider
        .relays
        .iter()
        .take(MAX_ADDRS)
        .filter_map(|url| url.parse::<RelayUrl>().ok())
        .map(TransportAddr::Relay);
    let ips = provider
        .addrs
        .iter()
        .take(MAX_ADDRS)
        .filter_map(|addr| addr.parse::<SocketAddr>().ok())
        .map(TransportAddr::Ip);
    let addr = EndpointAddr::from_parts(id, relays.chain(ips));
    if addr.is_empty() {
        return Err(BlobsError::InvalidProvider(
            "no usable relay URL or address".into(),
        ));
    }
    Ok(addr)
}

#[cfg(test)]
mod tests {
    use iroh::SecretKey;

    use super::*;

    #[test]
    fn providers_round_trip_and_bad_entries_are_skipped() {
        let id = SecretKey::generate().public();
        let relay: RelayUrl = "https://relay.example./".parse().unwrap();
        let ip: SocketAddr = "127.0.0.1:4433".parse().unwrap();
        let addr = EndpointAddr::new(id).with_ip_addr(ip);
        let provider = to_provider(&addr, std::slice::from_ref(&relay));
        assert_eq!(provider.relays, [relay.to_string()]);
        assert_eq!(provider.addrs, ["127.0.0.1:4433"]);

        let mut noisy = provider.clone();
        noisy.addrs.push("not an address".into());
        noisy.relays.push("::".into());
        let back = to_endpoint_addr(&noisy).unwrap();
        assert_eq!(back, addr.with_relay_url(relay));

        let empty = BlobProvider {
            addrs: vec!["nope".into()],
            relays: Vec::new(),
            ..provider
        };
        assert!(to_endpoint_addr(&empty).is_err());
    }
}

//! The blobs endpoint's remembered UDP ports.
//!
//! An offer carries the direct addresses the endpoint had when it was made, and there is no
//! address lookup service to find a provider that moved (relays aside). Rebinding the same
//! ports after a restart keeps those addresses valid, so files offered earlier stay fetchable
//! without a relay. If a remembered port is taken, the endpoint takes a fresh one, and offers
//! made before are only reachable through a relay (if any).

use std::fs;
use std::net::SocketAddr;
use std::path::Path;

/// IPv4 and IPv6 ports; 0 means "any".
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Ports {
    pub v4: u16,
    pub v6: u16,
}

impl Ports {
    /// The ports in `path`, or [`Ports::default`] if there are none (or they are unreadable:
    /// they are only a hint).
    pub fn load(path: &Path) -> Ports {
        let Ok(text) = fs::read_to_string(path) else {
            return Ports::default();
        };
        let mut ports = text.split_whitespace().map(|p| p.parse().unwrap_or(0));
        Ports {
            v4: ports.next().unwrap_or(0),
            v6: ports.next().unwrap_or(0),
        }
    }

    /// The ports of the sockets an endpoint bound.
    pub fn of(bound: &[SocketAddr]) -> Ports {
        let port = |v4| {
            bound
                .iter()
                .find(|addr| addr.is_ipv4() == v4)
                .map_or(0, SocketAddr::port)
        };
        Ports {
            v4: port(true),
            v6: port(false),
        }
    }

    /// Logs each address family whose port is not the remembered one: the direct addresses
    /// in offers made before changed.
    pub fn warn_if_moved(self, remembered: Ports) {
        for (family, was, now) in [
            ("IPv4", remembered.v4, self.v4),
            ("IPv6", remembered.v6, self.v6),
        ] {
            if was != 0 && was != now {
                tracing::warn!(
                    "blobs {family} port moved from {was} to {now}; offers made before this \
                     restart are reachable on it only through a relay"
                );
            }
        }
    }

    /// Remembers the ports (best effort: losing them only costs stale offers).
    pub fn save(self, path: &Path) {
        let tmp = path.with_extension("tmp");
        let written = fs::write(&tmp, format!("{} {}\n", self.v4, self.v6))
            .and_then(|()| fs::rename(&tmp, path));
        if let Err(err) = written {
            tracing::warn!(path = %path.display(), %err, "cannot remember the blobs ports");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ports_round_trip_and_default_to_any() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blobs.port");
        assert_eq!(Ports::load(&path), Ports::default());
        let bound: Vec<SocketAddr> = vec![
            "0.0.0.0:4000".parse().unwrap(),
            "[::]:4001".parse().unwrap(),
        ];
        let ports = Ports::of(&bound);
        assert_eq!(ports, Ports { v4: 4000, v6: 4001 });
        ports.save(&path);
        assert_eq!(Ports::load(&path), ports);
        fs::write(&path, "garbage").unwrap();
        assert_eq!(Ports::load(&path), Ports::default());
    }
}

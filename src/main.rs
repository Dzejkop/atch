use iroh::{
    Endpoint, EndpointId,
    endpoint::{Connection, presets},
    protocol::{AcceptError, ProtocolHandler, Router},
};

const ALPN: &[u8] = b"ach/agent/0";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    match std::env::args().nth(1) {
        Some(peer_id) => connect(peer_id.parse()?).await,
        None => listen().await,
    }
}

/// Binds an endpoint, prints its id, and stays reachable until interrupted.
async fn listen() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = Endpoint::bind(presets::N0).await?;
    let router = Router::builder(endpoint.clone())
        .accept(ALPN, Agent)
        .spawn();

    endpoint.online().await;
    println!("endpoint id: {}", endpoint.id());

    tokio::signal::ctrl_c().await?;
    router.shutdown().await?;
    Ok(())
}

/// Dials the endpoint with the given id and holds the connection open.
async fn connect(peer: EndpointId) -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = Endpoint::bind(presets::N0).await?;
    endpoint.online().await;

    let connection = endpoint.connect(peer, ALPN).await?;
    println!("connected to {}", connection.remote_id());

    connection.closed().await;
    endpoint.close().await;
    Ok(())
}

#[derive(Debug)]
struct Agent;

impl ProtocolHandler for Agent {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        println!("accepted connection from {}", connection.remote_id());
        connection.closed().await;
        Ok(())
    }
}

//! `ach peers` — list trusted peers.

use crate::{
    cli::{CliError, connect, output},
    ipc::{Method, PeersResult},
};

/// Lists the trusted peers.
pub async fn run(json: bool) -> Result<(), CliError> {
    let mut client = connect().await?;
    let result: PeersResult = client.call(Method::Peers, ()).await?;

    if json {
        return output::print_json(&result);
    }
    if result.peers.is_empty() {
        println!("no trusted peers");
        return Ok(());
    }
    for peer in &result.peers {
        println!("{}", output::peer_line(peer));
    }
    Ok(())
}

//! `ach peer` — trust a peer by ticket, and list the trusted ones.

use clap::Subcommand;

use crate::{
    cli::{CliError, accept, connect_to, output},
    ipc::{Method, PeersResult},
    paths::Paths,
};

/// The `ach peer` subcommands.
#[derive(Subcommand, Debug)]
pub enum PeerCommand {
    /// Trust a peer by ticket, optionally assigning an alias.
    #[command(visible_alias = "a")]
    Accept {
        /// The peer's endpoint ticket.
        ticket: String,
        /// A local alias for the peer.
        alias: Option<String>,
    },
    /// List trusted peers.
    #[command(visible_alias = "ls", alias = "l")]
    List,
}

/// Runs one `ach peer` subcommand.
pub async fn run(paths: &Paths, command: PeerCommand, json: bool) -> Result<(), CliError> {
    match command {
        PeerCommand::Accept { ticket, alias } => accept::run(paths, ticket, alias, json).await,
        PeerCommand::List => list(paths, json).await,
    }
}

/// Lists the trusted peers.
async fn list(paths: &Paths, json: bool) -> Result<(), CliError> {
    let mut client = connect_to(paths).await?;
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

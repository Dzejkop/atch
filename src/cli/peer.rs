//! `atch peer` — trust a peer by ticket, rename it, and list the trusted ones.

use clap::Subcommand;

use crate::{
    cli::{CliError, accept, connect_to, output, parse_duration},
    ipc::{
        Method, PeerInviteParams, PeerInviteResult, PeerRenameParams, PeerRenameResult, PeersResult,
    },
    model::{PeerAlias, PeerFormat, PeerRef},
    paths::Paths,
};

/// How long a minted invite stays valid when `--ttl` is not given.
const DEFAULT_INVITE_TTL: &str = "1h";

/// The `atch peer` subcommands.
#[derive(Subcommand, Debug)]
pub enum PeerCommand {
    /// Mint an invite ticket to hand to a peer; they redeem it with `accept`.
    #[command(visible_alias = "i")]
    Invite {
        /// How long the ticket stays valid (e.g. `30m`, `1h`, `1d`).
        #[arg(long, default_value = DEFAULT_INVITE_TTL)]
        ttl: String,
    },
    /// Redeem a peer's invite ticket.
    #[command(visible_alias = "a")]
    Accept {
        /// The invite ticket the peer sent you.
        ticket: String,
    },
    /// Name a peer: `@alias` or a unique endpoint-id prefix, then the new alias.
    #[command(visible_alias = "mv")]
    Rename {
        /// The peer to rename (`@alias` or a unique id prefix).
        peer: String,
        /// The new alias.
        alias: String,
    },
    /// List trusted peers.
    #[command(visible_alias = "ls", alias = "l")]
    List,
}

/// Runs one `atch peer` subcommand.
pub async fn run(
    paths: &Paths,
    command: PeerCommand,
    json: bool,
    format: PeerFormat,
) -> Result<(), CliError> {
    match command {
        PeerCommand::Invite { ttl } => invite(paths, ttl, json).await,
        PeerCommand::Accept { ticket } => accept::run(paths, ticket, json).await,
        PeerCommand::Rename { peer, alias } => rename(paths, peer, alias, json).await,
        PeerCommand::List => list(paths, json, format).await,
    }
}

/// Renames a peer, resolving it by alias or id.
async fn rename(paths: &Paths, peer: String, alias: String, json: bool) -> Result<(), CliError> {
    let peer = PeerRef::parse(&peer)
        .map_err(|error| CliError::Usage(format!("invalid peer reference: {error}")))?;
    let alias = PeerAlias::parse(&alias)
        .map_err(|error| CliError::Usage(format!("invalid alias: {error}")))?;

    let mut client = connect_to(paths).await?;
    let bar = output::spinner("renaming the peer");
    let result: Result<PeerRenameResult, _> = client
        .call(Method::PeerRename, PeerRenameParams { peer, alias })
        .await;
    bar.finish_and_clear();
    let result = result?;

    if json {
        return output::print_json(&result);
    }
    match &result.peer.alias {
        Some(alias) => println!("renamed {} to {alias}", result.peer.id),
        None => println!("renamed {}", result.peer.id),
    }
    Ok(())
}

/// Mints an invite ticket for a peer to redeem.
async fn invite(paths: &Paths, ttl: String, json: bool) -> Result<(), CliError> {
    let ttl = parse_duration(&ttl).map_err(CliError::Usage)?;
    let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);

    let mut client = connect_to(paths).await?;
    let bar = output::spinner("minting an invite");
    let result: Result<PeerInviteResult, _> = client
        .call(Method::PeerInvite, PeerInviteParams { ttl_ms })
        .await;
    bar.finish_and_clear();
    let result = result?;

    if json {
        return output::print_json(&result);
    }
    println!("send this ticket to the peer you want to invite:");
    println!("{}", result.ticket);
    println!("it expires at {}", result.expires_at.to_rfc3339());
    Ok(())
}

/// Lists the trusted peers.
async fn list(paths: &Paths, json: bool, format: PeerFormat) -> Result<(), CliError> {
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
        println!("{}", output::peer_line(peer, &result.peers, format));
    }
    Ok(())
}

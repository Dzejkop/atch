//! `ach init` — create the identity and database, print the ticket.

use iroh::SecretKey;
use iroh_tickets::endpoint::EndpointTicket;

use crate::{
    cli::{CliError, output},
    daemon::net::{self, RelaySetting},
    db::Db,
    ipc::{Client, IdentityResult, Method},
    paths::Paths,
};

/// Creates (or reports) this node's identity and prints its ticket.
///
/// Idempotent: an existing identity is never overwritten. The ticket is the
/// live one when the daemon is running; otherwise it is derived by binding the
/// endpoint with the stored key just long enough to read its addresses, and the
/// chosen UDP port is recorded so `ach start` reuses it.
pub async fn run(name: Option<String>, json: bool) -> Result<(), CliError> {
    let paths = Paths::resolve()?;
    paths.ensure_data_dir()?;
    paths.ensure_db_file()?;

    let db = Db::open(paths.db_file()).await?;
    let existed = db.identity().await?.is_some();
    let identity = db.ensure_identity(name).await?;

    let relay = RelaySetting::from_env()?;
    let bar = output::spinner("deriving the endpoint ticket");
    let ticket = derive_ticket(&paths, &identity.secret_key, relay).await;
    bar.finish_and_clear();
    let ticket = ticket?;
    db.shutdown().await;

    if json {
        output::print_json(&IdentityResult {
            peer_id: identity.peer_id,
            name: identity.name.clone(),
            ticket,
        })?;
        return Ok(());
    }

    if existed {
        println!("identity already exists; leaving it untouched");
    } else {
        println!("identity created");
    }
    println!("peer id: {}", identity.peer_id);
    println!("name:    {}", identity.name.as_deref().unwrap_or("(none)"));
    println!("ticket:  {ticket}");
    Ok(())
}

/// Prefers the running daemon's ticket; otherwise binds the recorded port.
async fn derive_ticket(
    paths: &Paths,
    secret: &SecretKey,
    relay: RelaySetting,
) -> Result<EndpointTicket, CliError> {
    if let Ok(mut client) = Client::connect(paths.socket_file()).await
        && let Ok(result) = client.call::<_, IdentityResult>(Method::Identity, ()).await
    {
        return Ok(result.ticket);
    }

    let endpoint = net::bind_endpoint(secret, relay, None, paths.port_file()).await?;
    net::wait_online(&endpoint, relay).await;
    let ticket = EndpointTicket::new(endpoint.addr());
    endpoint.close().await;
    Ok(ticket)
}

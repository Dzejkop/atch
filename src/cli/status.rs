//! `ach status` — identity, ticket, peer count and daemon state.

use crate::{
    cli::{CliError, connect_to, output},
    db::Db,
    ipc::{DaemonState, Method, StatusResult},
    paths::Paths,
};

/// Prints the daemon's status, or what can be read from disk when it is stopped.
pub async fn run(json: bool) -> Result<(), CliError> {
    let paths = Paths::resolve()?;
    match connect_to(&paths).await {
        Ok(mut client) => {
            let status: StatusResult = client.call(Method::Status, ()).await?;
            render(&status, json)
        }
        Err(_) => render(&offline_status(&paths).await?, json),
    }
}

/// Reads identity and counters directly from the database.
async fn offline_status(paths: &Paths) -> Result<StatusResult, CliError> {
    if !paths.db_file().exists() {
        return Err(CliError::message("no identity yet; run `ach init` first"));
    }
    let db = Db::open(paths.db_file()).await?;
    let identity = db.require_identity().await?;
    let trusted = db.trusted_peer_count().await?;
    let pending = db.pending_outbox_count().await?;
    db.shutdown().await;
    Ok(StatusResult {
        peer_id: identity.peer_id,
        name: identity.name,
        ticket: None,
        trusted_peers: trusted.max(0) as u64,
        pending_outbox: pending.max(0) as u64,
        uptime_seconds: 0,
        daemon: DaemonState::Stopped,
    })
}

fn render(status: &StatusResult, json: bool) -> Result<(), CliError> {
    if json {
        return output::print_json(status);
    }
    let daemon = match status.daemon {
        DaemonState::Running => "running",
        DaemonState::Stopped => "stopped",
    };
    println!("peer id:       {}", status.peer_id);
    println!(
        "name:          {}",
        status.name.as_deref().unwrap_or("(none)")
    );
    println!("daemon:        {daemon}");
    println!("trusted peers: {}", status.trusted_peers);
    println!("pending msgs:  {}", status.pending_outbox);
    if status.daemon == DaemonState::Running {
        println!("uptime:        {}s", status.uptime_seconds);
    }
    if let Some(ticket) = &status.ticket {
        println!("ticket:        {ticket}");
    }
    Ok(())
}

//! `ach accept` — trust a peer by ticket and assign an alias.

use iroh_tickets::endpoint::EndpointTicket;

use crate::{
    cli::{CliError, connect, output},
    ipc::{AcceptParams, AcceptResult, Method},
    model::PeerAlias,
};

/// Accepts the peer named by `ticket`, optionally under `alias`.
pub async fn run(ticket: String, alias: Option<String>, json: bool) -> Result<(), CliError> {
    let ticket: EndpointTicket = ticket
        .parse()
        .map_err(|error| CliError::Usage(format!("invalid endpoint ticket: {error}")))?;
    let alias = match alias {
        Some(alias) => Some(
            PeerAlias::parse(&alias)
                .map_err(|error| CliError::Usage(format!("invalid alias: {error}")))?,
        ),
        None => None,
    };

    let mut client = connect().await?;
    let bar = output::spinner("accepting the peer");
    let result: Result<AcceptResult, _> = client
        .call(Method::Accept, AcceptParams { ticket, alias })
        .await;
    bar.finish_and_clear();
    let result = result?;

    if json {
        return output::print_json(&result);
    }
    println!("accepted {}", result.peer.id);
    if let Some(alias) = &result.peer.alias {
        println!("alias: {alias}");
    }
    Ok(())
}

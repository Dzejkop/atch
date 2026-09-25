//! `atch peer accept` — redeem an invite ticket.

use crate::{
    cli::{CliError, connect_to, output},
    invite::InviteTicket,
    ipc::{AcceptParams, AcceptResult, Method},
    paths::Paths,
};

/// Redeems the invite named by `ticket`, trusting the inviter.
pub async fn run(paths: &Paths, ticket: String, json: bool) -> Result<(), CliError> {
    let ticket: InviteTicket = ticket
        .parse()
        .map_err(|error| CliError::Usage(format!("invalid invite ticket: {error}")))?;

    let mut client = connect_to(paths).await?;
    let bar = output::spinner("accepting the invite");
    let result: Result<AcceptResult, _> =
        client.call(Method::Accept, AcceptParams { ticket }).await;
    bar.finish_and_clear();
    let result = result?;

    if json {
        return output::print_json(&result);
    }
    println!("accepted {}", result.peer.id);
    Ok(())
}

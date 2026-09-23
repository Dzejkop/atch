//! `ach room` — create, list, invite, join, show and leave rooms.

use std::io::{IsTerminal, Read};

use clap::Subcommand;

use crate::{
    cli::{CliError, connect, output},
    ipc::{
        Method, RoomCreateParams, RoomInviteParams, RoomInviteResult, RoomJoinParams,
        RoomLeaveResult, RoomListResult, RoomNameParams, RoomResult, RoomSummary,
    },
    model::{PeerAlias, RoomName},
    room::RoomTicket,
};

/// The `ach room` subcommands.
#[derive(Subcommand, Debug)]
pub enum RoomCommand {
    /// Create a room and print it.
    Create {
        /// The room's name.
        name: String,
    },
    /// List held rooms.
    #[command(alias = "list")]
    Ls,
    /// Send the room key to a trusted peer over a DM.
    ///
    /// The room ticket embeds the room secret: anyone who sees it can read the
    /// room. It travels in a signed DM to an already-accepted peer.
    Invite {
        /// The room to share.
        room: String,
        /// The alias of the trusted peer to invite.
        alias: String,
    },
    /// Join a room from a ticket.
    Join {
        /// The room ticket; omit it to read the secret from stdin.
        ticket: Option<String>,
    },
    /// Show a room's members and message count.
    Show {
        /// The room to show.
        room: String,
    },
    /// Leave a room.
    ///
    /// The key is not rotated, so this gives no forward secrecy until MLS lands.
    Leave {
        /// The room to leave.
        room: String,
    },
}

/// Runs one `ach room` subcommand.
pub async fn run(command: RoomCommand, json: bool) -> Result<(), CliError> {
    let mut client = connect().await?;
    match command {
        RoomCommand::Create { name } => {
            let name = room_name(&name)?;
            let result: RoomResult = client
                .call(Method::RoomCreate, RoomCreateParams { name })
                .await?;
            print_room(&result, json)
        }
        RoomCommand::Ls => {
            let result: RoomListResult = client.call(Method::RoomList, ()).await?;
            if json {
                return output::print_json(&result);
            }
            if result.rooms.is_empty() {
                println!("no rooms");
                return Ok(());
            }
            for room in &result.rooms {
                println!("{}", summary_line(room));
            }
            Ok(())
        }
        RoomCommand::Invite { room, alias } => {
            let room = room_name(&room)?;
            let alias = PeerAlias::parse(&alias)
                .map_err(|error| CliError::Usage(format!("invalid alias: {error}")))?;
            let result: RoomInviteResult = client
                .call(Method::RoomInvite, RoomInviteParams { room, alias })
                .await?;
            if json {
                return output::print_json(&result);
            }
            println!("invited {} to {}", result.peer, summary_line(&result.room));
            Ok(())
        }
        RoomCommand::Join { ticket } => {
            let ticket = match ticket {
                Some(ticket) => ticket,
                None if !std::io::stdin().is_terminal() => {
                    let mut ticket = String::new();
                    std::io::stdin().read_to_string(&mut ticket)?;
                    ticket.trim().to_owned()
                }
                None => {
                    return Err(CliError::Usage(
                        "provide a room ticket or pipe one on stdin".into(),
                    ));
                }
            };
            let ticket = ticket
                .parse::<RoomTicket>()
                .map_err(|error| CliError::Usage(format!("invalid room ticket: {error}")))?;
            let result: RoomResult = client
                .call(Method::RoomJoin, RoomJoinParams { ticket })
                .await?;
            print_room(&result, json)
        }
        RoomCommand::Show { room } => {
            let room = room_name(&room)?;
            let result: RoomResult = client
                .call(Method::RoomShow, RoomNameParams { room })
                .await?;
            print_room(&result, json)
        }
        RoomCommand::Leave { room } => {
            let room = room_name(&room)?;
            let result: RoomLeaveResult = client
                .call(Method::RoomLeave, RoomNameParams { room: room.clone() })
                .await?;
            if json {
                return output::print_json(&result);
            }
            if result.left {
                println!("left #{room}");
            } else {
                println!("#{} was already left", room);
            }
            Ok(())
        }
    }
}

/// Prints a room result: the full RPC object as JSON, or one human line.
fn print_room(result: &RoomResult, json: bool) -> Result<(), CliError> {
    if json {
        return output::print_json(result);
    }
    println!("{}", summary_line(&result.room));
    Ok(())
}

/// One human line for a room. Never includes the secret.
fn summary_line(room: &RoomSummary) -> String {
    let key = if room.has_key { "" } else { ", no key" };
    format!(
        "#{}  {} member(s), {} message(s){key}",
        room.name, room.members, room.messages
    )
}

fn room_name(raw: &str) -> Result<RoomName, CliError> {
    RoomName::parse(raw).map_err(|error| CliError::Usage(format!("invalid room name: {error}")))
}

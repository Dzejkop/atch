//! `ach msg recv` — drain unread messages, wait for one, or follow the stream.

use std::time::Duration;

use crate::{
    cli::{CliError, connect_to, output},
    ipc::{
        Client, Event, EventKind, Frame, Method, RecvParams, RecvResult, RequestId, Response,
        SubscribeParams,
    },
    model::{Message, PeerAlias, RoomName},
    paths::Paths,
};

/// The `recv` flags.
#[derive(Debug, Clone)]
pub struct RecvOptions {
    /// Wait for a message when the backlog is empty (the default).
    pub wait: bool,
    /// Return immediately instead of waiting.
    pub no_wait: bool,
    /// Stream every message as NDJSON until interrupted.
    pub follow: bool,
    /// Bound the wait.
    pub timeout: Option<Duration>,
    /// Restrict to a room.
    pub room: Option<String>,
    /// Restrict to a DM with the peer behind this alias.
    pub dm: Option<String>,
    /// Emit JSON.
    pub json: bool,
}

/// Drains the backlog, waits for a message, or follows the stream.
pub async fn run(paths: &Paths, options: RecvOptions) -> Result<(), CliError> {
    let mut client = connect_to(paths).await?;
    let room = parse_room(options.room)?;
    let dm = parse_alias(options.dm)?;

    if options.follow {
        let id = client
            .send(Method::Subscribe, SubscribeParams { room, dm })
            .await?;
        return stream_events(&mut client, options.json, id).await;
    }

    let params = RecvParams {
        wait: options.wait || !options.no_wait,
        timeout_ms: options
            .timeout
            .map(|duration| duration.as_millis().min(u128::from(u64::MAX)) as u64),
        room,
        dm,
    };
    let result: RecvResult = client
        .call_streaming(Method::Recv, params, |event| {
            print_event(event, options.json);
        })
        .await?;
    print_messages(&result.messages, options.json)
}

async fn stream_events(client: &mut Client, json: bool, id: RequestId) -> Result<(), CliError> {
    loop {
        match client.next_frame().await? {
            None => return Ok(()),
            Some(Frame::Event(event)) => print_event(&event, json),
            Some(Frame::Response(response)) => {
                if response.id() != Some(id) {
                    continue;
                }
                // `subscribe` normally only streams events; an error response is
                // how a rejected filter is reported, and must not be swallowed.
                return match response {
                    Response::Ok { .. } => Ok(()),
                    Response::Error { error, .. } => Err(CliError::from_rpc(error)),
                };
            }
        }
    }
}

fn print_event(event: &Event, json: bool) {
    if json {
        let _ = output::print_json(&event.data);
        return;
    }
    match event.event {
        EventKind::Gap => match event.data.get("missed").and_then(serde_json::Value::as_u64) {
            Some(missed) => eprintln!("warning: missed {missed} events"),
            None => eprintln!("warning: missed some events"),
        },
        EventKind::Message => {
            if let Ok(message) = serde_json::from_value::<Message>(event.data.clone()) {
                println!("{}", output::message_line(&message));
            }
        }
        EventKind::Other(_) => {}
    }
}

pub(crate) fn print_messages(messages: &[Message], json: bool) -> Result<(), CliError> {
    for message in messages {
        if json {
            output::print_json(message)?;
        } else {
            println!("{}", output::message_line(message));
        }
    }
    Ok(())
}

pub(crate) fn parse_room(raw: Option<String>) -> Result<Option<RoomName>, CliError> {
    raw.map(|raw| {
        RoomName::parse(&raw)
            .map_err(|error| CliError::Usage(format!("invalid room name: {error}")))
    })
    .transpose()
}

pub(crate) fn parse_alias(raw: Option<String>) -> Result<Option<PeerAlias>, CliError> {
    raw.map(|raw| {
        PeerAlias::parse(&raw).map_err(|error| CliError::Usage(format!("invalid alias: {error}")))
    })
    .transpose()
}

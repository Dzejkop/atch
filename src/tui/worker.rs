//! The TUI's I/O: runs [`Effect`]s as RPC calls and feeds the daemon's event stream, both
//! turning results into [`Action`]s on a channel.

use std::time::Duration;

use futures::StreamExt;
use tokio::sync::mpsc::UnboundedSender;

use crate::rpc::{Client, ClientError};

use super::app::{Action, Effect, Outcome, PAGE_SIZE};

/// Lifetime and uses of invites minted with `/invite` (the CLI's defaults).
const INVITE_TTL: Duration = Duration::from_secs(3600);
const INVITE_USES: u32 = 1;
/// How long `/join` waits for admission before reporting that it is still pending.
const JOIN_TIMEOUT: Duration = Duration::from_secs(120);
/// Delay between attempts to reconnect the event stream.
const RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// Channel for actions produced by the worker.
pub type Actions = UnboundedSender<Action>;

/// Runs one effect in the background; its result arrives as an action.
pub fn spawn(client: &Client, effect: Effect, actions: &Actions) {
    let client = client.clone();
    let actions = actions.clone();
    tokio::spawn(async move {
        let action = run(&client, effect).await;
        // The receiver is gone only when the TUI is exiting.
        let _ = actions.send(action);
    });
}

async fn run(client: &Client, effect: Effect) -> Action {
    let done = |result: Result<Outcome, ClientError>| match result {
        Ok(outcome) => Action::Done(outcome),
        Err(err) => Action::Failed(err.to_string()),
    };
    match effect {
        Effect::Refresh => match client.status().await {
            Ok(status) => Action::Status(status),
            Err(err) => Action::Failed(format!("status: {err}")),
        },
        Effect::LoadHistory { room, before } => {
            let before = before.map(|id| id.to_hex());
            let result = client
                .msg_list(&room.to_hex(), PAGE_SIZE, before.as_deref())
                .await
                .map_err(|err| err.to_string());
            Action::History {
                room,
                before: before.and_then(|hex| hex.parse().ok()),
                result,
            }
        }
        Effect::Send { room, text } => done(
            client
                .send(&room.to_hex(), Some(text), None)
                .await
                .map(Outcome::Sent),
        ),
        Effect::SendFile { room, path } => match std::path::absolute(&path) {
            Ok(path) => done(
                client
                    .send(&room.to_hex(), None, Some(path))
                    .await
                    .map(Outcome::Sent),
            ),
            Err(err) => Action::Failed(format!("{}: {err}", path.display())),
        },
        Effect::Join(code) => match client.room_join(&code, Some(JOIN_TIMEOUT)).await {
            Ok(room) => Action::Done(Outcome::Joined(room)),
            Err(ClientError::Rpc(err)) if err.kind == crate::rpc::ErrorKind::Timeout => {
                Action::Failed("not admitted yet; the join keeps waiting in the background".into())
            }
            Err(err) => Action::Failed(err.to_string()),
        },
        Effect::Create(name) => done(client.room_create(&name).await.map(Outcome::Created)),
        Effect::Invite(room) => done(
            client
                .room_invite(&room.to_hex(), INVITE_TTL, INVITE_USES)
                .await
                .map(Outcome::Invite),
        ),
        Effect::Members(room) => done(member_list(client, room, false).await),
        Effect::Pending(room) => done(member_list(client, room, true).await),
        Effect::Admit { room, member } => done(
            client
                .room_admit(&room.to_hex(), &member)
                .await
                .map(Outcome::Admitted),
        ),
        Effect::Remove { room, member } => done(
            client
                .room_remove(&room.to_hex(), &member)
                .await
                .map(Outcome::Removed),
        ),
        // Terminal output belongs to the UI loop, which handles this itself.
        Effect::Copy(_) => Action::Failed("clipboard copy is not an RPC".into()),
        Effect::Save { message, path } => {
            let target = path.map_or_else(std::env::current_dir, Ok);
            match target.and_then(|p| std::path::absolute(&p)) {
                Ok(target) => done(
                    client
                        .file_save(&message, target, None)
                        .await
                        .map(Outcome::Saved),
                ),
                Err(err) => Action::Failed(format!("save: {err}")),
            }
        }
    }
}

async fn member_list(
    client: &Client,
    room: crate::ids::RoomId,
    pending: bool,
) -> Result<Outcome, ClientError> {
    let target = room.to_hex();
    let name = client
        .room_list()
        .await?
        .into_iter()
        .find(|r| r.id == room)
        .map_or_else(|| room.short(), |r| r.name);
    Ok(if pending {
        Outcome::Pending(name, client.room_pending(&target).await?)
    } else {
        Outcome::Members(name, client.room_members(&target).await?)
    })
}

/// Keeps a `subscribe` stream open for as long as the TUI runs, reconnecting after the
/// daemon goes away. Each (re)connection is announced with a fresh `status` snapshot taken
/// after subscribing, so no event falls between snapshot and stream.
pub async fn events(client: Client, actions: Actions) {
    loop {
        let reason = match client.subscribe().await {
            Ok(mut stream) => match client.status().await {
                Ok(status) => {
                    if actions.send(Action::Connected(status)).is_err() {
                        return;
                    }
                    loop {
                        match stream.next().await {
                            Some(Ok(event)) => {
                                if actions.send(Action::Event(event)).is_err() {
                                    return;
                                }
                            }
                            // An event this build does not understand: skip it.
                            Some(Err(ClientError::Protocol(_))) => {}
                            Some(Err(err)) => break err.to_string(),
                            None => break "event stream closed".to_owned(),
                        }
                    }
                }
                Err(err) => err.to_string(),
            },
            Err(ClientError::NotRunning(_)) => "not running".to_owned(),
            Err(err) => err.to_string(),
        };
        if actions.send(Action::Disconnected(reason)).is_err() {
            return;
        }
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

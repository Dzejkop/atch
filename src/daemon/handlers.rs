//! RPC request handlers.

use std::path::Path;
use std::time::Duration;

use serde::Serialize;
use serde_bytes::{ByteArray, ByteBuf};
use serde_json::Value;
use tokio::sync::{broadcast, oneshot};
use tokio::time::Instant;

use super::Daemon;
use super::errors::{internal, invalid, not_permitted};
use super::files::file_info;
use crate::ids::{MessageId, RoomId};
use crate::invite::InviteCode;
use crate::model::{
    DaemonStatus, Event, Member, MemberRef, MemberState, Message, NetworkStatus, Room, RoomState,
    Status, clean_name,
};
use crate::resolve::{Candidate, resolve};
use crate::rpc::{ErrorKind, FileSaved, Request, RoomCreated, RpcError};
use crate::store::{NewMessage, RoomRow, now_ms};
use crate::wire::{RoomOp, Wire};
use crate::{crypto, files, wire};

/// Lifetime and uses of the invite minted together with a new room.
const CREATE_INVITE_TTL: Duration = Duration::from_secs(3600);
const CREATE_INVITE_USES: u32 = 1;

/// Longest text message; longer content should be sent with `--file`.
const MAX_TEXT_BYTES: usize = files::CHUNK_SIZE;

impl Daemon {
    /// Dispatches every request except `recv`, `subscribe` and `shutdown`, which need the
    /// connection.
    pub(super) async fn handle(&self, request: Request) -> Result<Value, RpcError> {
        match request {
            Request::Status => json(self.status().await?),
            Request::SetName { name } => json(self.set_name(&name).await?),
            Request::RoomCreate { name } => json(self.room_create(&name).await?),
            Request::RoomInvite {
                room,
                ttl_secs,
                uses,
            } => {
                let row = self.resolve_room(&room).await?;
                json(
                    self.mint_invite(&row, Duration::from_secs(ttl_secs), uses)
                        .await?,
                )
            }
            Request::RoomJoin { code, timeout_ms } => {
                json(self.room_join(&code, timeout_ms).await?)
            }
            Request::RoomList => json(self.store.rooms().await?),
            Request::RoomMembers { room } => {
                json(self.room_members(&room, MemberState::Member).await?)
            }
            Request::RoomPending { room } => {
                json(self.room_members(&room, MemberState::Pending).await?)
            }
            Request::RoomAdmit { room, member } => json(self.room_admit(&room, &member).await?),
            Request::RoomRemove { room, member } => json(self.room_remove(&room, &member).await?),
            Request::RoomLeave { room } => json(self.room_leave(&room).await?),
            Request::Send { room, text, file } => {
                json(self.send(&room, text, file.as_deref()).await?)
            }
            Request::MsgList {
                room,
                limit,
                before,
            } => json(self.msg_list(&room, limit, before.as_deref()).await?),
            Request::FileSave { message, out } => json(self.file_save(&message, &out).await?),
            Request::MarkUnread { messages } => {
                self.store.mark_unread(&messages).await?;
                json(())
            }
            Request::Recv { .. } | Request::Subscribe | Request::Shutdown => {
                Err(internal("request must be handled by the connection"))
            }
        }
    }

    async fn status(&self) -> Result<Status, RpcError> {
        let (id, name) = {
            let identity = self.identity();
            (identity.id(), identity.name().to_owned())
        };
        let (peers_synced, last_sync_ms) = {
            let sync = self
                .sync
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (sync.peers.len() as u32, sync.last_ms)
        };
        Ok(Status {
            id,
            name,
            home: self.home.root().display().to_string(),
            daemon: DaemonStatus {
                running: true,
                pid: Some(std::process::id()),
                version: Some(env!("CARGO_PKG_VERSION").to_owned()),
                network: Some(NetworkStatus {
                    relays: self.network.relays.clone(),
                    mdns: self.network.mdns,
                    peers_synced,
                    last_sync_ms,
                }),
            },
            rooms: self.store.rooms().await?,
        })
    }

    async fn set_name(&self, name: &str) -> Result<(), RpcError> {
        let name = clean_name(name)
            .ok_or_else(|| invalid("invalid display name (empty, or looks like a hex id)"))?;
        {
            let mut identity = self.identity();
            identity.set_name(name);
            identity
                .save(&self.home.identity_file())
                .map_err(|err| internal(err.to_string()))?;
        }
        Ok(self.announce_rooms().await?)
    }

    /// Creates a room we own: publishes its `Create` (making us its first member), then mints
    /// an invite.
    async fn room_create(&self, name: &str) -> Result<RoomCreated, RpcError> {
        let name = clean_name(name)
            .ok_or_else(|| invalid("invalid room name (empty, or looks like a hex id)"))?;
        if self
            .store
            .room_rows()
            .await?
            .iter()
            .any(|row| row.name == name)
        {
            return Err(invalid(format!("a room named `{name}` already exists")));
        }
        let nonce = crypto::random_id()?;
        let id = RoomId::derive(self.me(), &nonce);
        self.store
            .insert_room(id, &name, self.me(), nonce, RoomState::Joined)
            .await?;
        self.node.open_room(id).await?;
        let keys = self.olm.lock().await.keys();
        self.publish_membership(id, RoomOp::Create { keys }, true)
            .await?;
        let row = self
            .store
            .room(id)
            .await?
            .ok_or_else(|| internal("created room vanished"))?;
        let invite = self
            .mint_invite(&row, CREATE_INVITE_TTL, CREATE_INVITE_USES)
            .await?;
        Ok(RoomCreated {
            room: self.room(id).await?,
            invite,
        })
    }

    /// Subscribes to the room, knocks on the invite and waits until admitted. Works for a room
    /// we left or were removed from, too (a removed member needs a manual `room admit`).
    async fn room_join(&self, code: &str, timeout_ms: Option<u64>) -> Result<Room, RpcError> {
        let invite = InviteCode::decode(code)?;
        let id = invite.room();
        // Subscribe before opening so the admission event cannot slip past us.
        let mut events = self.events.subscribe();
        let name = {
            let _lifecycle = self.lifecycle.lock().await;
            let row = match self.store.room(id).await? {
                Some(row) if row.state == RoomState::Joined => return self.room(id).await,
                Some(row) => row,
                None => {
                    let name = clean_name(&invite.name).unwrap_or_else(|| id.short());
                    self.store
                        .insert_room(id, &name, invite.owner, invite.nonce, RoomState::Joining)
                        .await?
                }
            };
            self.store.set_room_state(id, RoomState::Joining).await?;
            if let Some(previous) = row.join_invite.filter(|i| *i != invite.secret.id()) {
                self.node.stop_knocking(previous).await;
            }
            self.store
                .set_join_invite(id, Some(invite.secret.id()))
                .await?;
            if let Some(relay) = invite.relays.first() {
                self.node.add_bootstraps(&invite.peers, relay).await?;
            }
            self.node.open_room(id).await?;
            let keys = self.olm.lock().await.keys();
            self.node.knock(invite.secret.id(), id, keys).await?;
            row.name
        };

        let deadline = deadline(timeout_ms);
        loop {
            if let Some(row) = self.store.room(id).await?
                && row.state == RoomState::Joined
            {
                return self.room(id).await;
            }
            tokio::select! {
                event = events.recv() => if let Err(broadcast::error::RecvError::Closed) = event {
                    return Err(internal("daemon is shutting down"));
                },
                () = sleep_until(deadline) => {
                    return Err(RpcError::new(
                        ErrorKind::Timeout,
                        format!(
                            "not admitted to `{name}` yet; the join request stays active in the \
                             background (check `atch room list`)"
                        ),
                    ));
                }
            }
        }
    }

    async fn room_members(&self, room: &str, state: MemberState) -> Result<Vec<Member>, RpcError> {
        let row = self.resolve_room(room).await?;
        Ok(self.store.members(row.id, &[state]).await?)
    }

    /// Adds someone who knocked (on any invite, even a used-up or expired one), was removed, or
    /// left. Owner only.
    async fn room_admit(&self, room: &str, member: &str) -> Result<MemberRef, RpcError> {
        let row = self.resolve_owned_room(room).await?;
        let candidates = self
            .store
            .members(
                row.id,
                &[
                    MemberState::Pending,
                    MemberState::Removed,
                    MemberState::Left,
                ],
            )
            .await?;
        let member = resolve_member(member, candidates)?;
        let keys = self
            .store
            .member_keys(row.id, member.id)
            .await?
            .ok_or_else(|| invalid("no keys known for this member; it has to knock first"))?;
        let add = RoomOp::Add {
            member: ByteArray::new(*member.id.as_bytes()),
            keys,
        };
        self.publish_membership(row.id, add, true).await?;
        Ok(MemberRef {
            id: member.id,
            name: member.name,
        })
    }

    /// Removes a member. Owner only.
    async fn room_remove(&self, room: &str, member: &str) -> Result<MemberRef, RpcError> {
        let row = self.resolve_owned_room(room).await?;
        let candidates = self
            .store
            .members(row.id, &[MemberState::Member])
            .await?
            .into_iter()
            .filter(|m| !m.me)
            .collect();
        let member = resolve_member(member, candidates)?;
        let remove = RoomOp::Remove {
            member: ByteArray::new(*member.id.as_bytes()),
        };
        self.publish_membership(row.id, remove, true).await?;
        Ok(MemberRef {
            id: member.id,
            name: member.name,
        })
    }

    /// Leaves the room: publishes a `Leave` if we are a member (so the others stop encrypting
    /// to us), and stops syncing it either way.
    async fn room_leave(&self, room: &str) -> Result<Room, RpcError> {
        let id = self.resolve_room(room).await?.id;
        if self.store.member_state(id, self.me()).await? == Some(MemberState::Member) {
            self.publish_membership(id, RoomOp::Leave, true).await?;
        }
        // Applying our `Leave` did this already; a room we were only joining ends here.
        self.on_gone(id, false).await?;
        self.room(id).await
    }

    async fn send(
        &self,
        room: &str,
        text: Option<String>,
        file: Option<&Path>,
    ) -> Result<Message, RpcError> {
        let row = self.resolve_room(room).await?;
        if row.state != RoomState::Joined {
            return Err(not_permitted(format!(
                "room `{}` is {}",
                row.name,
                row.state.as_str()
            )));
        }
        let text = text.filter(|text| !text.is_empty());
        if text.as_ref().is_some_and(|t| t.len() > MAX_TEXT_BYTES) {
            return Err(invalid(format!(
                "text is longer than {MAX_TEXT_BYTES} bytes; send it with --file"
            )));
        }
        let message = match (file, text) {
            (Some(path), caption) => self.send_file(row.id, path, caption).await?,
            (None, Some(body)) => {
                let envelope = crypto::random_id()?;
                let new = NewMessage {
                    id: MessageId::derive(row.id, self.me(), &envelope),
                    room: row.id,
                    author: self.me(),
                    sent_at_ms: now_ms(),
                    text: Some(body.clone()),
                    file: None,
                };
                let body = wire::encode(&Wire::Text { body })?;
                self.send_bodies(row.id, vec![(envelope, body)], Some(new))
                    .await?
                    .ok_or_else(|| internal("sent message vanished"))?
            }
            (None, None) => return Err(invalid("nothing to send: give text or --file")),
        };
        // Subscribers (e.g. the TUI) should see what any client of this daemon sends.
        self.publish_event(Event::Message {
            message: message.clone(),
        });
        Ok(message)
    }

    /// Sends a file as a start envelope plus one envelope per further chunk, all sealed and
    /// queued together with our own copy of the message.
    async fn send_file(
        &self,
        room: RoomId,
        path: &Path,
        caption: Option<String>,
    ) -> Result<Message, RpcError> {
        if !path.is_absolute() {
            return Err(invalid("file path must be absolute"));
        }
        let data = tokio::fs::read(path)
            .await
            .map_err(|err| invalid(format!("cannot read {}: {err}", path.display())))?;
        let chunks = files::split(&data)?;
        let hash = *blake3::hash(&data).as_bytes();
        let name = files::sanitize_name(&path.file_name().unwrap_or_default().to_string_lossy());

        let start = crypto::random_id()?;
        let mut bodies = Vec::with_capacity(chunks.len());
        for (index, chunk) in chunks.iter().enumerate() {
            let part = ByteBuf::from(chunk.to_vec());
            let (id, wire) = match index {
                0 => (
                    start,
                    Wire::FileStart {
                        name: name.clone(),
                        size: data.len() as u64,
                        blake3: ByteArray::new(hash),
                        chunks: chunks.len() as u32,
                        caption: caption.clone(),
                        data: part,
                    },
                ),
                _ => (
                    crypto::random_id()?,
                    Wire::FileChunk {
                        file: ByteArray::new(start),
                        index: index as u32,
                        data: part,
                    },
                ),
            };
            bodies.push((id, wire::encode(&wire)?));
        }
        let id = MessageId::derive(room, self.me(), &start);
        self.store_file(id, &data)
            .await
            .map_err(|err| internal(format!("cannot store file: {err}")))?;
        let new = NewMessage {
            id,
            room,
            author: self.me(),
            sent_at_ms: now_ms(),
            text: caption,
            file: Some(file_info(name, &data)),
        };
        self.send_bodies(room, bodies, Some(new))
            .await?
            .ok_or_else(|| internal("sent message vanished"))
    }

    /// See [`Request::Recv`]. Gives up quietly (claiming nothing) if the client hangs up.
    pub(super) async fn recv(
        &self,
        room: Option<&str>,
        wait: bool,
        timeout_ms: Option<u64>,
        peek: bool,
        limit: Option<u32>,
        gone: &mut oneshot::Receiver<Option<String>>,
    ) -> Result<Vec<Message>, RpcError> {
        let room = match room {
            Some(query) => Some(self.resolve_room(query).await?.id),
            None => None,
        };
        let deadline = deadline(timeout_ms);
        loop {
            // Subscribe before querying so a message arriving in between still wakes us.
            let mut events = self.events.subscribe();
            let messages = self.store.take_unread(room, peek, limit).await?;
            if !messages.is_empty() || !wait {
                return Ok(messages);
            }
            loop {
                tokio::select! {
                    event = events.recv() => match event {
                        Ok(Event::Message { message })
                            if !message.mine && room.is_none_or(|r| r == message.room.id) => break,
                        Ok(_) => {}
                        Err(broadcast::error::RecvError::Lagged(_)) => break,
                        Err(broadcast::error::RecvError::Closed) => {
                            return Err(internal("daemon is shutting down"));
                        }
                    },
                    () = sleep_until(deadline) => {
                        return Err(RpcError::new(ErrorKind::Timeout, "no message arrived in time"));
                    }
                    _ = &mut *gone => return Ok(Vec::new()),
                }
            }
        }
    }

    async fn msg_list(
        &self,
        room: &str,
        limit: u32,
        before: Option<&str>,
    ) -> Result<Vec<Message>, RpcError> {
        let row = self.resolve_room(room).await?;
        let before = match before {
            Some(query) => Some(self.resolve_message(query).await?),
            None => None,
        };
        Ok(self
            .store
            .list_messages(row.id, limit.clamp(1, 1000), before)
            .await?)
    }

    async fn file_save(&self, message: &str, out: &Path) -> Result<FileSaved, RpcError> {
        let id = self.resolve_message(message).await?;
        let message = self
            .store
            .message(id)
            .await?
            .ok_or_else(|| RpcError::new(ErrorKind::NotFound, "message not found"))?;
        let file = message
            .file
            .ok_or_else(|| invalid(format!("message {} has no file", id.short())))?;
        if !out.is_absolute() {
            return Err(invalid("output path must be absolute"));
        }
        let target = if out.is_dir() {
            out.join(&file.name)
        } else {
            out.to_owned()
        };
        save_copy(&self.home.files_dir().join(id.to_hex()), &target).await?;
        Ok(FileSaved { path: target, file })
    }

    async fn resolve_room(&self, query: &str) -> Result<RoomRow, RpcError> {
        let candidates: Vec<_> = self
            .store
            .room_rows()
            .await?
            .into_iter()
            .map(|row| Candidate {
                id_hex: row.id.to_hex(),
                name: Some(row.name.clone()),
                value: row,
            })
            .collect();
        Ok(resolve("room", query, &candidates)?)
    }

    /// Resolves a room that we own and are in; anything else is [`ErrorKind::NotPermitted`].
    async fn resolve_owned_room(&self, query: &str) -> Result<RoomRow, RpcError> {
        let row = self.resolve_room(query).await?;
        if row.state != RoomState::Joined || !self.is_owner(row.id).await? {
            return Err(not_permitted(format!(
                "only the owner of `{}` (its creator) can change its members",
                row.name
            )));
        }
        Ok(row)
    }

    async fn resolve_message(&self, query: &str) -> Result<MessageId, RpcError> {
        let candidates: Vec<_> = self
            .store
            .message_ids()
            .await?
            .into_iter()
            .map(|id| Candidate {
                id_hex: id.to_hex(),
                name: None,
                value: id,
            })
            .collect();
        Ok(resolve("message", query, &candidates)?)
    }

    async fn room(&self, id: RoomId) -> Result<Room, RpcError> {
        self.store
            .rooms()
            .await?
            .into_iter()
            .find(|room| room.id == id)
            .ok_or_else(|| RpcError::new(ErrorKind::NotFound, "room not found"))
    }
}

fn resolve_member(query: &str, members: Vec<Member>) -> Result<Member, RpcError> {
    let candidates: Vec<_> = members
        .into_iter()
        .map(|m| Candidate {
            id_hex: m.id.to_hex(),
            name: m.name.clone(),
            value: m,
        })
        .collect();
    Ok(resolve("member", query, &candidates)?)
}

/// Copies `source` to a new file at `target`. Refuses to overwrite anything, including a
/// symlink placed at `target` (`O_CREAT | O_EXCL` never follows one), and removes a partial copy
/// if writing fails.
async fn save_copy(source: &Path, target: &Path) -> Result<(), RpcError> {
    let mut input = tokio::fs::File::open(source)
        .await
        .map_err(|err| internal(format!("cannot read stored file: {err}")))?;
    let mut output = match tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target)
        .await
    {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(invalid(format!(
                "{} already exists; refusing to overwrite",
                target.display()
            )));
        }
        Err(err) => {
            return Err(internal(format!(
                "cannot write {}: {err}",
                target.display()
            )));
        }
    };
    let copied = async {
        tokio::io::copy(&mut input, &mut output).await?;
        output.sync_all().await
    }
    .await;
    if let Err(err) = copied {
        drop(output);
        let _ = tokio::fs::remove_file(target).await;
        return Err(internal(format!(
            "cannot write {}: {err}",
            target.display()
        )));
    }
    Ok(())
}

fn json<T: Serialize>(value: T) -> Result<Value, RpcError> {
    serde_json::to_value(value).map_err(|err| internal(err.to_string()))
}

fn deadline(timeout_ms: Option<u64>) -> Option<Instant> {
    timeout_ms.map(|ms| Instant::now() + Duration::from_millis(ms))
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

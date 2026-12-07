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
use super::events::write_file;
use crate::files;
use crate::ids::{MessageId, RoomId};
use crate::invite::{self, InviteCode};
use crate::model::{
    DaemonStatus, Event, FileInfo, Invite, Member, MemberRef, MemberState, Message, NetworkStatus,
    Room, RoomState, Status, clean_name,
};
use crate::resolve::{Candidate, resolve};
use crate::rpc::{ErrorKind, FileSaved, Request, RoomCreated, RpcError};
use crate::store::{NewMessage, RoomRow, now_ms};
use crate::wire::Wire;

/// Lifetime and uses of the invite minted together with a new room.
const CREATE_INVITE_TTL_SECS: u64 = 3600;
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
                json(self.mint_invite(&row, ttl_secs, uses).await?)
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
        let name = clean_name(name).ok_or_else(|| invalid("display name is empty"))?;
        {
            let mut identity = self.identity();
            identity.set_name(name);
            identity
                .save(&self.home.identity_file())
                .map_err(|err| internal(err.to_string()))?;
        }
        for row in self.store.room_rows().await? {
            if row.state == RoomState::Joined {
                self.announce(row.id).await?;
            }
        }
        Ok(())
    }

    async fn room_create(&self, name: &str) -> Result<RoomCreated, RpcError> {
        let name = clean_name(name).ok_or_else(|| invalid("room name is empty"))?;
        if self
            .store
            .room_rows()
            .await?
            .iter()
            .any(|row| row.name == name)
        {
            return Err(invalid(format!("a room named `{name}` already exists")));
        }
        let id = self.node.create_room().await?;
        let row = self.store.insert_room(id, &name, RoomState::Joined).await?;
        self.store
            .apply_members(id, &[(self.me(), crate::model::Access::Manage)])
            .await?;
        self.announce(id).await?;
        let invite = self
            .mint_invite(&row, CREATE_INVITE_TTL_SECS, CREATE_INVITE_USES)
            .await?;
        Ok(RoomCreated {
            room: self.room(id).await?,
            invite,
        })
    }

    async fn mint_invite(
        &self,
        row: &RoomRow,
        ttl_secs: u64,
        uses: u32,
    ) -> Result<Invite, RpcError> {
        if uses == 0 || ttl_secs == 0 {
            return Err(invalid(
                "an invite needs a positive ttl and at least one use",
            ));
        }
        if row.state != RoomState::Joined || !self.can_manage(row.id).await? {
            return Err(not_permitted(
                "only room managers can invite (the room creator is a manager)",
            ));
        }
        let expires_at_ms = now_ms().saturating_add(ttl_secs.saturating_mul(1000));
        self.store
            .insert_invite(row.id, expires_at_ms, uses)
            .await?;

        let others = self
            .store
            .members(row.id, &[MemberState::Member])
            .await?
            .into_iter()
            .filter(|m| !m.me)
            .map(|m| m.id);
        let peers = std::iter::once(self.me())
            .chain(others)
            .take(invite::MAX_PEERS)
            .collect();
        let code = InviteCode {
            room: row.id,
            name: row.name.clone(),
            peers,
            relays: self.network.relays.iter().take(4).cloned().collect(),
        }
        .encode()?;
        Ok(Invite {
            code,
            room: crate::model::RoomRef {
                id: row.id,
                name: row.name.clone(),
            },
            expires_at_ms,
            uses,
        })
    }

    async fn room_join(&self, code: &str, timeout_ms: Option<u64>) -> Result<Room, RpcError> {
        let invite = InviteCode::decode(code)?;
        let id = invite.room;
        if let Some(row) = self.store.room(id).await? {
            match row.state {
                RoomState::Joined => return self.room(id).await,
                RoomState::Ejected => {
                    return Err(not_permitted(format!(
                        "you were removed from room `{}`",
                        row.name
                    )));
                }
                RoomState::Joining | RoomState::Left => {}
            }
        }
        let name = clean_name(&invite.name).unwrap_or_else(|| id.short());
        self.store
            .insert_room(id, &name, RoomState::Joining)
            .await?;
        self.store.set_room_state(id, RoomState::Joining).await?;
        if let Some(relay) = invite.relays.first() {
            self.node.add_bootstraps(&invite.peers, relay).await?;
        }

        // Subscribe before opening so the admission event cannot slip past us.
        let mut events = self.events.subscribe();
        self.node.open_room(id).await?;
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

    async fn room_admit(&self, room: &str, member: &str) -> Result<MemberRef, RpcError> {
        let row = self.resolve_room(room).await?;
        let candidates = self
            .store
            .members(row.id, &[MemberState::Pending, MemberState::Removed])
            .await?;
        let member = resolve_member(member, candidates)?;
        self.node.add_member(row.id, member.id).await?;
        Ok(MemberRef {
            id: member.id,
            name: member.name,
        })
    }

    async fn room_remove(&self, room: &str, member: &str) -> Result<MemberRef, RpcError> {
        let row = self.resolve_room(room).await?;
        let candidates = self
            .store
            .members(row.id, &[MemberState::Member])
            .await?
            .into_iter()
            .filter(|m| !m.me)
            .collect();
        let member = resolve_member(member, candidates)?;
        self.node.remove_member(row.id, member.id).await?;
        Ok(MemberRef {
            id: member.id,
            name: member.name,
        })
    }

    async fn room_leave(&self, room: &str) -> Result<Room, RpcError> {
        let row = self.resolve_room(room).await?;
        self.node.close_room(row.id);
        if row.state.is_active() {
            self.store.set_room_state(row.id, RoomState::Left).await?;
        }
        self.room(row.id).await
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
        let (id, file) = match (file, &text) {
            (Some(path), _) => {
                let (id, info) = self.send_file(row.id, path, text.clone()).await?;
                (id, Some(info))
            }
            (None, Some(body)) => {
                let wire = Wire::Text { body: body.clone() };
                (self.node.publish(row.id, wire).await?, None)
            }
            (None, None) => return Err(invalid("nothing to send: give text or --file")),
        };
        let new = NewMessage {
            id,
            room: row.id,
            author: self.me(),
            sent_at_ms: now_ms(),
            text,
            file,
        };
        // Subscribers (e.g. the TUI) should see what any client of this daemon sends. If our
        // own operation's echo got here first, it was stored and published there already.
        if let Some(message) = self.store.insert_message(&new).await? {
            self.publish_event(Event::Message {
                message: message.clone(),
            });
            return Ok(message);
        }
        self.store
            .message(id)
            .await?
            .ok_or_else(|| internal("sent message vanished"))
    }

    /// Publishes a file as a start operation plus chunks and keeps a local copy.
    async fn send_file(
        &self,
        room: RoomId,
        path: &Path,
        caption: Option<String>,
    ) -> Result<(MessageId, FileInfo), RpcError> {
        if !path.is_absolute() {
            return Err(invalid("file path must be absolute"));
        }
        let data = tokio::fs::read(path)
            .await
            .map_err(|err| invalid(format!("cannot read {}: {err}", path.display())))?;
        let chunks = files::split(&data)?;
        let hash = *blake3::hash(&data).as_bytes();
        let name = files::sanitize_name(&path.file_name().unwrap_or_default().to_string_lossy());

        let mut first: Option<MessageId> = None;
        for (index, chunk) in chunks.iter().enumerate() {
            let chunk = ByteBuf::from(chunk.to_vec());
            let wire = match first {
                None => Wire::FileStart {
                    name: name.clone(),
                    size: data.len() as u64,
                    blake3: ByteArray::new(hash),
                    chunks: chunks.len() as u32,
                    caption: caption.clone(),
                    data: chunk,
                },
                Some(start) => Wire::FileChunk {
                    file: ByteArray::new(*start.as_bytes()),
                    index: index as u32,
                    data: chunk,
                },
            };
            let id = self.node.publish(room, wire).await?;
            first.get_or_insert(id);
        }
        let id = first.ok_or_else(|| internal("file produced no chunks"))?;
        write_file(&self.home.files_dir().join(id.to_hex()), &data)
            .await
            .map_err(|err| internal(format!("cannot store file copy: {err}")))?;
        Ok((
            id,
            FileInfo {
                name,
                size: data.len() as u64,
                blake3: data_encoding::HEXLOWER.encode(&hash),
            },
        ))
    }

    /// See [`Request::Recv`]. Gives up quietly (claiming nothing) if the client hangs up.
    pub(super) async fn recv(
        &self,
        room: Option<&str>,
        wait: bool,
        timeout_ms: Option<u64>,
        peek: bool,
        gone: &mut oneshot::Receiver<()>,
    ) -> Result<Vec<Message>, RpcError> {
        let room = match room {
            Some(query) => Some(self.resolve_room(query).await?.id),
            None => None,
        };
        let deadline = deadline(timeout_ms);
        loop {
            // Subscribe before querying so a message arriving in between still wakes us.
            let mut events = self.events.subscribe();
            let messages = self.store.take_unread(room, peek).await?;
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
        if target.exists() {
            return Err(invalid(format!(
                "{} already exists; refusing to overwrite",
                target.display()
            )));
        }
        tokio::fs::copy(self.home.files_dir().join(id.to_hex()), &target)
            .await
            .map_err(|err| internal(format!("cannot write {}: {err}", target.display())))?;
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

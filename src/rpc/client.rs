//! Async client for the daemon socket — the API the CLI (and a TUI) builds on.
//!
//! Each call opens its own connection, so a `Client` is cheap, `Clone`, and can be used
//! from many tasks at once. [`Client::subscribe`] returns a stream of live events.
//!
//! ```no_run
//! # async fn demo() -> Result<(), atch::rpc::ClientError> {
//! use futures::StreamExt;
//! let home = atch::home::Home::resolve(None).expect("home");
//! let client = atch::rpc::Client::new(&home);
//! client.send("ops", Some("hello".into()), None).await?;
//! let mut events = client.subscribe().await?;
//! while let Some(event) = events.next().await {
//!     println!("{:?}", event?);
//! }
//! # Ok(()) }
//! ```

use std::io;
use std::path::PathBuf;
use std::time::Duration;

use futures::Stream;
use serde::de::DeserializeOwned;
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};

use crate::home::{Home, HomeError};
use crate::ids::MessageId;
use crate::model::{Event, Invite, Member, MemberRef, Message, Room, Status};
use crate::rpc::{FileSaved, RECV_ACK, Request, Response, RoomCreated, RpcError, check_peer};

/// Failures talking to the daemon.
#[derive(Debug, Error)]
pub enum ClientError {
    /// No daemon is listening (not started, or it exited).
    #[error("daemon is not running ({0})")]
    NotRunning(io::Error),
    #[error("daemon connection failed: {0}")]
    Io(#[from] io::Error),
    #[error("unexpected daemon response: {0}")]
    Protocol(String),
    /// The socket is not where only we could have put it, or another user answered on it.
    #[error("refusing to talk to the daemon socket: {0}")]
    Untrusted(String),
    /// The daemon handled the request and reported an error.
    #[error(transparent)]
    Rpc(#[from] RpcError),
}

impl From<HomeError> for ClientError {
    fn from(err: HomeError) -> Self {
        ClientError::Untrusted(err.to_string())
    }
}

/// Handle to one data dir's daemon.
#[derive(Clone, Debug)]
pub struct Client {
    home: Home,
}

impl Client {
    pub fn new(home: &Home) -> Self {
        Self { home: home.clone() }
    }

    /// Whether a daemon currently accepts connections (from us).
    pub async fn is_running(&self) -> bool {
        self.connect().await.is_ok()
    }

    pub async fn status(&self) -> Result<Status, ClientError> {
        self.call(&Request::Status).await
    }

    /// Asks the daemon to exit. Returns once the request was accepted.
    pub async fn shutdown(&self) -> Result<(), ClientError> {
        self.call(&Request::Shutdown).await
    }

    pub async fn set_name(&self, name: &str) -> Result<(), ClientError> {
        self.call(&Request::SetName {
            name: name.to_owned(),
        })
        .await
    }

    pub async fn room_create(&self, name: &str) -> Result<RoomCreated, ClientError> {
        self.call(&Request::RoomCreate {
            name: name.to_owned(),
        })
        .await
    }

    pub async fn room_invite(
        &self,
        room: &str,
        ttl: Duration,
        uses: u32,
    ) -> Result<Invite, ClientError> {
        self.call(&Request::RoomInvite {
            room: room.to_owned(),
            ttl_secs: ttl.as_secs(),
            uses,
        })
        .await
    }

    /// Joins and waits for admission; `None` waits indefinitely.
    pub async fn room_join(
        &self,
        code: &str,
        timeout: Option<Duration>,
    ) -> Result<Room, ClientError> {
        self.call(&Request::RoomJoin {
            code: code.to_owned(),
            timeout_ms: timeout.map(duration_ms),
        })
        .await
    }

    pub async fn room_list(&self) -> Result<Vec<Room>, ClientError> {
        self.call(&Request::RoomList).await
    }

    pub async fn room_members(&self, room: &str) -> Result<Vec<Member>, ClientError> {
        self.call(&Request::RoomMembers {
            room: room.to_owned(),
        })
        .await
    }

    pub async fn room_pending(&self, room: &str) -> Result<Vec<Member>, ClientError> {
        self.call(&Request::RoomPending {
            room: room.to_owned(),
        })
        .await
    }

    pub async fn room_admit(&self, room: &str, member: &str) -> Result<MemberRef, ClientError> {
        self.call(&Request::RoomAdmit {
            room: room.to_owned(),
            member: member.to_owned(),
        })
        .await
    }

    pub async fn room_remove(&self, room: &str, member: &str) -> Result<MemberRef, ClientError> {
        self.call(&Request::RoomRemove {
            room: room.to_owned(),
            member: member.to_owned(),
        })
        .await
    }

    pub async fn room_leave(&self, room: &str) -> Result<Room, ClientError> {
        self.call(&Request::RoomLeave {
            room: room.to_owned(),
        })
        .await
    }

    /// Sends text and/or a file (absolute path, read by the daemon).
    pub async fn send(
        &self,
        room: &str,
        text: Option<String>,
        file: Option<PathBuf>,
    ) -> Result<Message, ClientError> {
        self.call(&Request::Send {
            room: room.to_owned(),
            text,
            file,
        })
        .await
    }

    /// Unread messages from others (at most `limit`); see [`Request::Recv`]. Unless `peek`,
    /// they are marked read once this returns `Ok`: if anything fails before, they stay unread.
    pub async fn recv(
        &self,
        room: Option<&str>,
        wait: bool,
        timeout: Option<Duration>,
        peek: bool,
        limit: Option<u32>,
    ) -> Result<Vec<Message>, ClientError> {
        let request = Request::Recv {
            room: room.map(str::to_owned),
            wait,
            timeout_ms: timeout.map(duration_ms),
            peek,
            limit,
        };
        let ((_, mut write), value) = self.request(&request).await?;
        let messages: Vec<Message> =
            serde_json::from_value(value).map_err(|err| ClientError::Protocol(err.to_string()))?;
        if !peek && !messages.is_empty() {
            write.write_all(format!("{RECV_ACK}\n").as_bytes()).await?;
            write.flush().await?;
        }
        Ok(messages)
    }

    /// Marks messages unread again, e.g. ones that could not be shown.
    pub async fn mark_unread(&self, messages: &[MessageId]) -> Result<(), ClientError> {
        self.call(&Request::MarkUnread {
            messages: messages.to_vec(),
        })
        .await
    }

    pub async fn msg_list(
        &self,
        room: &str,
        limit: u32,
        before: Option<&str>,
    ) -> Result<Vec<Message>, ClientError> {
        self.call(&Request::MsgList {
            room: room.to_owned(),
            limit,
            before: before.map(str::to_owned),
        })
        .await
    }

    /// Decrypts a file to `out`, fetching its content first (up to `timeout`) if needed.
    pub async fn file_save(
        &self,
        message: &str,
        out: PathBuf,
        timeout: Option<Duration>,
    ) -> Result<FileSaved, ClientError> {
        self.call(&Request::FileSave {
            message: message.to_owned(),
            out,
            timeout_ms: timeout.map(duration_ms),
        })
        .await
    }

    /// Live events until the daemon goes away. Events that happen before this returns are
    /// not replayed; combine with `recv`/`room_list` for state.
    pub async fn subscribe(
        &self,
    ) -> Result<impl Stream<Item = Result<Event, ClientError>> + Send + Unpin + 'static, ClientError>
    {
        let (connection, _) = self.request(&Request::Subscribe).await?;
        Ok(Box::pin(futures::stream::unfold(
            connection,
            |(mut lines, write)| async {
                match lines.next_line().await {
                    Ok(Some(line)) => {
                        let event = serde_json::from_str(&line)
                            .map_err(|err| ClientError::Protocol(err.to_string()));
                        Some((event, (lines, write)))
                    }
                    Ok(None) => None,
                    Err(err) => Some((Err(err.into()), (lines, write))),
                }
            },
        )))
    }

    async fn call<T: DeserializeOwned>(&self, request: &Request) -> Result<T, ClientError> {
        let (_, value) = self.request(request).await?;
        serde_json::from_value(value).map_err(|err| ClientError::Protocol(err.to_string()))
    }

    /// Sends `request` and reads the first response line. Returns the open connection too:
    /// the daemon treats our hang-up (EOF) as "client gone" and abandons waits, so the write
    /// half must stay open until we no longer want the answer.
    async fn request(
        &self,
        request: &Request,
    ) -> Result<(Connection, serde_json::Value), ClientError> {
        let stream = self.connect().await?;
        let (read, mut write) = stream.into_split();
        let mut line =
            serde_json::to_vec(request).map_err(|err| ClientError::Protocol(err.to_string()))?;
        line.push(b'\n');
        write.write_all(&line).await?;

        let mut lines = BufReader::new(read).lines();
        let response = lines
            .next_line()
            .await?
            .ok_or_else(|| ClientError::Protocol("daemon closed the connection".into()))?;
        match serde_json::from_str(&response)
            .map_err(|err| ClientError::Protocol(err.to_string()))?
        {
            Response::Ok(value) => Ok(((lines, write), value)),
            Response::Error(err) => Err(err.into()),
        }
    }

    /// Connects after checking the socket's directory, and that the daemon runs as our user.
    async fn connect(&self) -> Result<UnixStream, ClientError> {
        self.home.check_socket_dir()?;
        let stream = UnixStream::connect(self.home.socket())
            .await
            .map_err(ClientError::NotRunning)?;
        check_peer(&stream).map_err(|err| ClientError::Untrusted(err.to_string()))?;
        Ok(stream)
    }
}

type Connection = (Lines<BufReader<OwnedReadHalf>>, OwnedWriteHalf);

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

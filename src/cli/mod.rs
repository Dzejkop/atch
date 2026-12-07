//! The `atch` command line: a thin client over the daemon's RPC socket.
//!
//! Commands that need the daemon start it in the background if it is not running. Results go
//! to stdout (one JSON document with `--json`); diagnostics go to stderr.
//!
//! Exit codes (stable):
//!
//! | code | meaning |
//! |------|---------|
//! | 0 | success |
//! | 1 | other error |
//! | 2 | usage error / invalid argument / ambiguous target |
//! | 3 | timeout (`recv`, `room join`, `file save` with `--timeout`) |
//! | 4 | not found (room, member, message) |
//! | 5 | not permitted (not the owner, not admitted yet, removed) |
//! | 6 | daemon unavailable (could not start or reach it) |
//! | 7 | not initialised (run `atch init`) |
//! | 8 | unavailable: a peer this needs is offline (e.g. `file save` while the sender is) |

mod duration;
mod output;
mod process;

use std::io::{IsTerminal, Read};
use std::path::PathBuf;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use serde::Serialize;

use crate::daemon::{self, DEFAULT_AUTO_FETCH_MAX};
use crate::home::Home;
use crate::identity::Identity;
use crate::ids::MemberId;
use crate::model::{DaemonStatus, Message, Status, clean_name};
use crate::node::NetworkConfig;
use crate::rpc::{Client, ClientError, ErrorKind};
use duration::parse_duration;
use output::Output;

/// Relay used unless `--relay`/`ATCH_RELAY` says otherwise (n0's public iroh relay).
pub const DEFAULT_RELAY: &str = "https://euc1-1.relay.n0.iroh.link./";

/// Most messages `recv --follow` claims at once: if stdout fails, at most this many have to be
/// handed back.
const FOLLOW_BATCH: u32 = 16;

/// Peer-to-peer, end-to-end-encrypted messaging for agents.
#[derive(Debug, Parser)]
#[command(name = "atch", version)]
pub struct Cli {
    /// Data directory (one identity + daemon per directory).
    #[arg(long, env = "ATCH_HOME", global = true)]
    home: Option<PathBuf>,

    /// Print results as JSON on stdout (errors as JSON on stderr).
    #[arg(long, global = true)]
    json: bool,

    #[command(flatten)]
    daemon: DaemonArgs,

    #[command(subcommand)]
    command: Command,
}

impl Cli {
    /// Whether errors should be printed as JSON.
    pub fn json_output(&self) -> bool {
        self.json
    }
}

/// Daemon settings, applied when this invocation starts a daemon.
#[derive(Debug, Clone, Args)]
pub struct DaemonArgs {
    /// Relay URL(s), comma-separated, or `none` for LAN-only (mDNS).
    #[arg(long, env = "ATCH_RELAY", global = true, default_value = DEFAULT_RELAY)]
    relay: String,

    /// Disable mDNS discovery on the local network.
    #[arg(long, env = "ATCH_NO_MDNS", global = true)]
    no_mdns: bool,

    /// Network name; only nodes with the same name talk to each other.
    #[arg(long, env = "ATCH_NETWORK", global = true, default_value = "atch/0")]
    network: String,

    /// Largest received file (bytes) fetched as soon as it is offered; larger ones are fetched
    /// by `file save`.
    #[arg(long, env = "ATCH_AUTO_FETCH_MAX", global = true, default_value_t = DEFAULT_AUTO_FETCH_MAX)]
    auto_fetch_max: u64,
}

impl DaemonArgs {
    fn config(&self) -> daemon::Config {
        daemon::Config {
            network: self.network_config(),
            auto_fetch_max: self.auto_fetch_max,
        }
    }

    fn network_config(&self) -> NetworkConfig {
        let relays = if self.relay.trim().eq_ignore_ascii_case("none") {
            Vec::new()
        } else {
            self.relay
                .split(',')
                .map(str::trim)
                .filter(|r| !r.is_empty())
                .map(str::to_owned)
                .collect()
        };
        NetworkConfig {
            network: self.network.clone(),
            relays,
            mdns: !self.no_mdns,
        }
    }

    /// The same settings as command-line flags, for spawning the daemon.
    fn to_args(&self) -> Vec<String> {
        let mut args = vec![
            format!("--relay={}", self.relay),
            format!("--network={}", self.network),
            format!("--auto-fetch-max={}", self.auto_fetch_max),
        ];
        if self.no_mdns {
            args.push("--no-mdns".into());
        }
        args
    }
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Create this data dir's identity (idempotent; `--name` updates the display name).
    Init {
        #[arg(long)]
        name: Option<String>,
    },
    /// Identity, daemon state, rooms and connectivity.
    Status,
    /// Manage the background daemon.
    #[command(subcommand)]
    Daemon(DaemonCommand),
    /// Create, join and manage rooms.
    #[command(subcommand)]
    Room(RoomCommand),
    /// Send a message (text from arguments, or stdin when it is not a terminal) and/or a file.
    Send {
        room: String,
        text: Vec<String>,
        #[arg(long)]
        file: Option<PathBuf>,
    },
    /// Return unread messages from others and mark them read; waits if there are none.
    Recv {
        /// Only this room.
        #[arg(long)]
        room: Option<String>,
        /// Give up waiting after this long (exit code 3).
        #[arg(long, value_parser = parse_duration)]
        timeout: Option<Duration>,
        /// Return immediately, even with nothing unread.
        #[arg(long, conflicts_with_all = ["timeout", "follow"])]
        no_wait: bool,
        /// Keep streaming messages (NDJSON with --json) until interrupted.
        #[arg(long, conflicts_with = "timeout")]
        follow: bool,
        /// Do not mark returned messages as read.
        #[arg(long, conflicts_with = "follow")]
        peek: bool,
    },
    /// Read message history.
    #[command(subcommand)]
    Msg(MsgCommand),
    /// Work with files.
    #[command(subcommand)]
    File(FileCommand),
    /// Terminal UI for humans: watch rooms and chat. Never marks messages read.
    Tui,
}

#[derive(Debug, Subcommand)]
enum DaemonCommand {
    /// Start in the background (no-op if running).
    Start,
    /// Stop and wait until it exited.
    Stop,
    /// Run in the foreground (logs to stderr).
    Run,
}

#[derive(Debug, Subcommand)]
enum RoomCommand {
    /// Create a room; prints it and a single-use, 1h invite code.
    Create { name: String },
    /// Mint an invite code; joiners are auto-admitted while it is valid.
    Invite {
        room: String,
        #[arg(long, default_value = "1h", value_parser = parse_duration)]
        ttl: Duration,
        #[arg(long, default_value_t = 1)]
        uses: u32,
    },
    /// Join with an invite code and wait until admitted.
    Join {
        code: String,
        #[arg(long, default_value = "60s", value_parser = parse_duration)]
        timeout: Duration,
    },
    /// List rooms.
    List,
    /// List current members.
    Members { room: String },
    /// List join requests that were not auto-admitted.
    Pending { room: String },
    /// Admit a pending (or previously removed) member.
    Admit { room: String, member: String },
    /// Remove a member; they cannot read messages sent afterwards.
    Remove { room: String, member: String },
    /// Stop syncing a room locally (others still list you as a member).
    Leave { room: String },
}

#[derive(Debug, Subcommand)]
enum MsgCommand {
    /// Show history (ours and others'), oldest first; does not mark anything read.
    List {
        room: String,
        #[arg(long, default_value_t = 50)]
        limit: u32,
        /// Only messages that arrived before this message id (prefix).
        #[arg(long)]
        before: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum FileCommand {
    /// Decrypt a received (or sent) file to disk, fetching it from its sender first if needed.
    Save {
        message: String,
        /// Target file or directory (default: current directory).
        #[arg(long)]
        out: Option<PathBuf>,
        /// Give up waiting for the file's content after this long (exit code 3).
        #[arg(long, default_value = "60s", value_parser = parse_duration)]
        timeout: Duration,
    },
}

/// Process exit codes; see the module docs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Exit {
    Error = 1,
    Usage = 2,
    Timeout = 3,
    NotFound = 4,
    NotPermitted = 5,
    Daemon = 6,
    NotInitialized = 7,
    Unavailable = 8,
}

/// A failed command: what to print and which exit code to use.
#[derive(Debug)]
pub struct CliError {
    pub exit: Exit,
    pub message: String,
}

impl CliError {
    fn new(exit: Exit, message: String) -> Self {
        Self { exit, message }
    }

    /// Stable machine-readable kind, printed with `--json`.
    pub fn kind(&self) -> &'static str {
        match self.exit {
            Exit::Error => "error",
            Exit::Usage => "invalid_argument",
            Exit::Timeout => "timeout",
            Exit::NotFound => "not_found",
            Exit::NotPermitted => "not_permitted",
            Exit::Daemon => "daemon_unavailable",
            Exit::NotInitialized => "not_initialized",
            Exit::Unavailable => "unavailable",
        }
    }
}

impl From<ClientError> for CliError {
    fn from(err: ClientError) -> Self {
        let exit = match &err {
            ClientError::Rpc(rpc) => match rpc.kind {
                ErrorKind::InvalidArgument | ErrorKind::Ambiguous => Exit::Usage,
                ErrorKind::NotFound => Exit::NotFound,
                ErrorKind::NotPermitted => Exit::NotPermitted,
                ErrorKind::Timeout => Exit::Timeout,
                ErrorKind::Unavailable => Exit::Unavailable,
                ErrorKind::Internal => Exit::Error,
            },
            ClientError::NotRunning(_)
            | ClientError::Io(_)
            | ClientError::Protocol(_)
            | ClientError::Untrusted(_) => Exit::Daemon,
        };
        CliError::new(exit, err.to_string())
    }
}

fn error(err: impl std::fmt::Display) -> CliError {
    CliError::new(Exit::Error, err.to_string())
}

#[derive(Serialize)]
struct InitResult {
    id: MemberId,
    name: String,
    home: String,
    created: bool,
}

#[derive(Serialize)]
struct DaemonResult {
    running: bool,
    pid: Option<u32>,
}

/// Runs one CLI invocation.
pub async fn run(cli: Cli) -> Result<(), CliError> {
    let out = Output { json: cli.json };
    let home = Home::resolve(cli.home).map_err(error)?;
    let settings = cli.daemon;

    match cli.command {
        Command::Init { name } => init(&home, name, out).await,
        Command::Status => status(&home, out).await,
        Command::Daemon(DaemonCommand::Run) => {
            init_daemon_logging();
            daemon::run(home, settings.config()).await.map_err(|err| {
                let exit = match err {
                    daemon::DaemonError::NotInitialized(_) => Exit::NotInitialized,
                    _ => Exit::Daemon,
                };
                CliError::new(exit, err.to_string())
            })
        }
        Command::Daemon(DaemonCommand::Start) => {
            let client = process::ensure_running(&home, &settings).await?;
            let status = client.status().await?;
            let result = DaemonResult {
                running: true,
                pid: status.daemon.pid,
            };
            out.show(&result, |r| {
                format!("daemon running (pid {})", r.pid.unwrap_or_default())
            })?;
            Ok(())
        }
        Command::Daemon(DaemonCommand::Stop) => {
            let was_running = process::stop(&home).await?;
            let result = DaemonResult {
                running: false,
                pid: None,
            };
            out.show(&result, |_| {
                if was_running {
                    "daemon stopped".into()
                } else {
                    "daemon was not running".into()
                }
            })?;
            Ok(())
        }
        Command::Tui => {
            let client = process::ensure_running(&home, &settings).await?;
            let summary = crate::tui::run(client).await.map_err(error)?;
            for code in summary.invites {
                println!("invite code shown in this session: {code}");
            }
            Ok(())
        }
        command => {
            let client = process::ensure_running(&home, &settings).await?;
            daemon_command(&client, command, out).await
        }
    }
}

async fn init(home: &Home, name: Option<String>, out: Output) -> Result<(), CliError> {
    home.ensure().map_err(error)?;
    let path = home.identity_file();
    let name = match name {
        Some(raw) => Some(clean_name(&raw).ok_or_else(|| {
            CliError::new(
                Exit::Usage,
                "invalid display name (empty, or looks like a hex id)".to_owned(),
            )
        })?),
        None => None,
    };
    let (identity, created) = match Identity::load(&path).map_err(error)? {
        Some(mut identity) => {
            if let Some(name) = name.filter(|n| n != identity.name()) {
                let client = Client::new(home);
                if client.is_running().await {
                    // The daemon owns the identity while running; it saves and re-announces.
                    client.set_name(&name).await?;
                } else {
                    identity.set_name(name.clone());
                    identity.save(&path).map_err(error)?;
                }
                identity.set_name(name);
            }
            (identity, false)
        }
        None => {
            let name = name.unwrap_or_else(default_name);
            let identity = Identity::generate(name).map_err(error)?;
            identity.save(&path).map_err(error)?;
            (identity, true)
        }
    };
    let result = InitResult {
        id: identity.id(),
        name: identity.name().to_owned(),
        home: home.root().display().to_string(),
        created,
    };
    out.show(&result, |r| {
        let verb = if r.created { "created" } else { "existing" };
        format!("{verb} identity {} ({}) in {}", r.name, r.id, r.home)
    })?;
    Ok(())
}

fn default_name() -> String {
    std::env::var("USER")
        .ok()
        .and_then(|user| clean_name(&user))
        .unwrap_or_else(|| "agent".to_owned())
}

async fn status(home: &Home, out: Output) -> Result<(), CliError> {
    let client = Client::new(home);
    let status = if client.is_running().await {
        client.status().await?
    } else {
        let identity = Identity::load(&home.identity_file())
            .map_err(error)?
            .ok_or_else(|| {
                CliError::new(
                    Exit::NotInitialized,
                    format!(
                        "no identity in {}; run `atch init` first",
                        home.root().display()
                    ),
                )
            })?;
        Status {
            id: identity.id(),
            name: identity.name().to_owned(),
            home: home.root().display().to_string(),
            daemon: DaemonStatus {
                running: false,
                pid: None,
                version: None,
                network: None,
            },
            rooms: Vec::new(),
        }
    };
    out.show(&status, output::status)?;
    Ok(())
}

async fn daemon_command(client: &Client, command: Command, out: Output) -> Result<(), CliError> {
    match command {
        Command::Room(command) => room_command(client, command, out).await,
        Command::Send { room, text, file } => {
            let file = file
                .map(|path| std::path::absolute(&path).map_err(error))
                .transpose()?;
            let text = message_text(text, file.is_some())?;
            let message = client.send(&room, text, file).await?;
            out.show(&message, |m| m.id.to_hex())?;
            Ok(())
        }
        Command::Recv {
            room,
            timeout,
            no_wait,
            follow,
            peek,
        } => {
            if follow {
                loop {
                    let batch = client
                        .recv(room.as_deref(), true, None, false, Some(FOLLOW_BATCH))
                        .await?;
                    for (printed, message) in batch.iter().enumerate() {
                        if let Err(err) = out.emit(message, output::message_line) {
                            return Err(hand_back(client, &batch[printed..], err).await);
                        }
                    }
                }
            }
            let messages = client
                .recv(room.as_deref(), !no_wait, timeout, peek, None)
                .await?;
            if let Err(err) = out.emit(&messages, |m| output::messages(m)) {
                let unprinted: &[Message] = if peek { &[] } else { &messages };
                return Err(hand_back(client, unprinted, err).await);
            }
            Ok(())
        }
        Command::Msg(MsgCommand::List {
            room,
            limit,
            before,
        }) => {
            let messages = client.msg_list(&room, limit, before.as_deref()).await?;
            out.show(&messages, |m| output::messages(m))?;
            Ok(())
        }
        Command::File(FileCommand::Save {
            message,
            out: target,
            timeout,
        }) => {
            let target = match target {
                Some(path) => path,
                None => std::env::current_dir().map_err(error)?,
            };
            let target = std::path::absolute(&target).map_err(error)?;
            let saved = client.file_save(&message, target, Some(timeout)).await?;
            out.show(&saved, |s| s.path.display().to_string())?;
            Ok(())
        }
        Command::Init { .. } | Command::Status | Command::Daemon(_) | Command::Tui => {
            Err(error("command does not need the daemon"))
        }
    }
}

async fn room_command(client: &Client, command: RoomCommand, out: Output) -> Result<(), CliError> {
    match command {
        RoomCommand::Create { name } => {
            let created = client.room_create(&name).await?;
            out.show(&created, |c| {
                format!("{}\n{}", output::room_line(&c.room), c.invite.code)
            })?;
        }
        RoomCommand::Invite { room, ttl, uses } => {
            let invite = client.room_invite(&room, ttl, uses).await?;
            out.show(&invite, |i| i.code.clone())?;
        }
        RoomCommand::Join { code, timeout } => {
            let room = client.room_join(&code, Some(timeout)).await?;
            out.show(&room, output::room_line)?;
        }
        RoomCommand::List => {
            let rooms = client.room_list().await?;
            out.show(&rooms, |r| output::rooms(r))?;
        }
        RoomCommand::Members { room } => {
            let members = client.room_members(&room).await?;
            out.show(&members, |m| output::members(m))?;
        }
        RoomCommand::Pending { room } => {
            let members = client.room_pending(&room).await?;
            out.show(&members, |m| output::members(m))?;
        }
        RoomCommand::Admit { room, member } => {
            let member = client.room_admit(&room, &member).await?;
            out.show(&member, |m| format!("admitted {}", m.id))?;
        }
        RoomCommand::Remove { room, member } => {
            let member = client.room_remove(&room, &member).await?;
            out.show(&member, |m| format!("removed {}", m.id))?;
        }
        RoomCommand::Leave { room } => {
            let room = client.room_leave(&room).await?;
            out.show(&room, output::room_line)?;
        }
    }
    Ok(())
}

/// After stdout failed: marks the messages that were not printed unread again, so the next
/// `recv` returns them, and describes the failure.
async fn hand_back(client: &Client, unprinted: &[Message], err: std::io::Error) -> CliError {
    let ids: Vec<_> = unprinted.iter().map(|m| m.id).collect();
    let mut message = format!("cannot write to stdout: {err}");
    if !ids.is_empty() {
        match client.mark_unread(&ids).await {
            Ok(()) => message.push_str(&format!("; {} message(s) left unread", ids.len())),
            Err(err) => message.push_str(&format!(
                "; {} message(s) could not be marked unread again ({err}); see `atch msg list`",
                ids.len()
            )),
        }
    }
    CliError::new(Exit::Error, message)
}

/// Text from arguments, else from stdin when it is piped (and no file is being sent alone).
fn message_text(args: Vec<String>, has_file: bool) -> Result<Option<String>, CliError> {
    if !args.is_empty() {
        return Ok(Some(args.join(" ")));
    }
    let stdin = std::io::stdin();
    if has_file || stdin.is_terminal() {
        return Ok(None);
    }
    let mut text = String::new();
    stdin
        .lock()
        .read_to_string(&mut text)
        .map_err(|err| CliError::new(Exit::Usage, format!("cannot read stdin: {err}")))?;
    if text.ends_with('\n') {
        text.pop();
    }
    Ok(Some(text))
}

fn init_daemon_logging() {
    let filter = tracing_subscriber::EnvFilter::try_from_env("ATCH_LOG")
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("atch=info,warn"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use clap::error::ErrorKind;

    use super::Cli;

    #[test]
    fn recv_follow_rejects_a_timeout() {
        let err = Cli::try_parse_from(["atch", "recv", "--follow", "--timeout", "5s"]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ArgumentConflict);
        assert!(Cli::try_parse_from(["atch", "recv", "--follow"]).is_ok());
        assert!(Cli::try_parse_from(["atch", "recv", "--timeout", "5s"]).is_ok());
    }
}

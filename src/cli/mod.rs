//! The `ach` command line: one module per command, plus shared output helpers.
//!
//! Commands are thin: they resolve [`Paths`], talk to the daemon over the Unix
//! socket ([`crate::ipc::Client`]) and render the result. Human text and
//! spinners go to stderr or stdout as documented; `--json` keeps stdout to the
//! result payload only.
//!
//! Exit codes: `0` success, `1` error, `2` usage, `3` a bounded wait expired.

pub mod accept;
pub mod broadcast;
pub mod init;
pub mod output;
pub mod peers;
pub mod recv;
pub mod room;
pub mod run;
pub mod send;
pub mod start;
pub mod status;
pub mod stop;
pub mod tui;
pub mod web;

use std::{fmt, io, time::Duration};

use crate::{
    db::DbError,
    ipc::{Client, ClientError, ErrorKind, RpcError},
    paths::{PathError, Paths},
};

/// A failure that carries the process exit code the CLI should use.
#[derive(Debug)]
pub enum CliError {
    /// The arguments were wrong (exit 2).
    Usage(String),
    /// A bounded wait expired with no message (exit 3).
    Timeout,
    /// The daemon answered with an error (exit 1).
    Rpc(RpcError),
    /// Anything else (exit 1).
    Message(String),
    /// A filesystem or socket error (exit 1).
    Io(io::Error),
}

impl CliError {
    /// Builds a plain error.
    pub fn message(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }

    /// The process exit code for this error.
    pub fn exit_code(&self) -> i32 {
        match self {
            CliError::Usage(_) => 2,
            CliError::Timeout => 3,
            CliError::Rpc(_) | CliError::Message(_) | CliError::Io(_) => 1,
        }
    }

    /// Maps an RPC error, turning a `timeout` kind into [`CliError::Timeout`].
    pub fn from_rpc(error: RpcError) -> Self {
        if error.kind == ErrorKind::Timeout {
            CliError::Timeout
        } else {
            CliError::Rpc(error)
        }
    }

    /// The JSON form used when `--json` is set (printed to stderr).
    pub fn to_json(&self) -> serde_json::Value {
        let (kind, message) = match self {
            CliError::Usage(message) => ("usage", message.clone()),
            CliError::Timeout => ("timeout", self.to_string()),
            CliError::Rpc(error) => (error.kind.as_str(), error.message.clone()),
            CliError::Message(message) => ("error", message.clone()),
            CliError::Io(error) => ("io", error.to_string()),
        };
        serde_json::json!({ "error": { "kind": kind, "message": message } })
    }
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CliError::Usage(message) | CliError::Message(message) => f.write_str(message),
            CliError::Timeout => f.write_str("timed out waiting for a message"),
            CliError::Rpc(error) => write!(f, "{}", error.message),
            CliError::Io(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for CliError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CliError::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for CliError {
    fn from(error: io::Error) -> Self {
        CliError::Io(error)
    }
}

impl From<PathError> for CliError {
    fn from(error: PathError) -> Self {
        CliError::message(describe(&error))
    }
}

impl From<DbError> for CliError {
    fn from(error: DbError) -> Self {
        CliError::message(describe(&error))
    }
}

impl From<anyhow::Error> for CliError {
    fn from(error: anyhow::Error) -> Self {
        CliError::message(format!("{error:#}"))
    }
}

/// Renders an error with its cause chain, so a CLI message keeps the underlying
/// reason (for example the SQLite error) rather than only the outer label.
fn describe(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

impl From<ClientError> for CliError {
    fn from(error: ClientError) -> Self {
        match error {
            ClientError::Rpc(error) => CliError::from_rpc(error),
            other => CliError::message(other.to_string()),
        }
    }
}

/// Connects to the daemon at the resolved socket path.
pub async fn connect() -> Result<Client, CliError> {
    let paths = Paths::resolve()?;
    connect_to(&paths).await
}

/// Connects to the daemon at `paths`' socket.
pub async fn connect_to(paths: &Paths) -> Result<Client, CliError> {
    Client::connect(paths.socket_file()).await.map_err(|error| {
        CliError::message(format!(
            "cannot reach the daemon at {}: {error}",
            paths.socket_file().display()
        ))
    })
}

/// Parses a duration like `500ms`, `5s`, `2m` or a bare number of seconds.
pub fn parse_duration(raw: &str) -> Result<Duration, String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err("the duration is empty".to_owned());
    }
    let split = raw
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(raw.len());
    let (number, unit) = raw.split_at(split);
    let value: f64 = number
        .parse()
        .map_err(|_| format!("`{raw}` is not a valid duration"))?;
    if !value.is_finite() || value < 0.0 {
        return Err(format!("`{raw}` is not a valid duration"));
    }
    let seconds = match unit {
        "" | "s" => value,
        "ms" => value / 1000.0,
        "m" => value * 60.0,
        "h" => value * 3600.0,
        other => return Err(format!("unknown duration unit `{other}`")),
    };
    Duration::try_from_secs_f64(seconds).map_err(|_| format!("`{raw}` is out of range"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_codes_follow_the_command_surface() {
        assert_eq!(CliError::Timeout.exit_code(), 3);
        assert_eq!(CliError::Usage("x".into()).exit_code(), 2);
        assert_eq!(CliError::message("x").exit_code(), 1);
        assert_eq!(
            CliError::from_rpc(RpcError::new(ErrorKind::NotImplemented, "x")).exit_code(),
            1
        );
        assert_eq!(
            CliError::from_rpc(RpcError::new(ErrorKind::Timeout, "x")).exit_code(),
            3
        );
    }

    #[test]
    fn a_timeout_rpc_error_becomes_the_timeout_exit() {
        let error = CliError::from_rpc(RpcError::new(ErrorKind::Timeout, "late"));
        assert!(matches!(error, CliError::Timeout));
        assert!(matches!(
            CliError::from_rpc(RpcError::new(ErrorKind::NotTrusted, "no")),
            CliError::Rpc(_)
        ));
    }

    #[test]
    fn durations_parse_with_units() {
        assert_eq!(parse_duration("5").unwrap(), Duration::from_secs(5));
        assert_eq!(parse_duration("5s").unwrap(), Duration::from_secs(5));
        assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(parse_duration("2m").unwrap(), Duration::from_secs(120));
        assert_eq!(parse_duration("1h").unwrap(), Duration::from_secs(3600));
        assert_eq!(
            parse_duration(" 250ms ").unwrap(),
            Duration::from_millis(250)
        );
        assert_eq!(parse_duration("1.5s").unwrap(), Duration::from_millis(1500));
        assert!(parse_duration("").is_err());
        assert!(parse_duration("abc").is_err());
        assert!(parse_duration("5x").is_err());
        assert!(parse_duration("-5s").is_err());
        // Finitely huge values must be a usage error, not a panic.
        assert!(parse_duration("99999999999999999999999").is_err());
        assert!(parse_duration("1e400s").is_err());
    }

    #[test]
    fn database_errors_keep_their_cause_in_the_rendered_message() {
        let error = DbError::Column {
            column: "messages.body",
            source: Box::new(io::Error::other("disk on fire")),
        };
        let rendered = CliError::from(error).to_string();
        assert!(
            rendered.contains("disk on fire"),
            "the cause must survive rendering: {rendered}"
        );
    }

    #[test]
    fn path_errors_keep_their_cause_in_the_rendered_message() {
        let error = PathError::Io {
            path: std::path::PathBuf::from("/nowhere"),
            source: io::Error::new(io::ErrorKind::NotFound, "no such directory"),
        };
        let rendered = CliError::from(error).to_string();
        assert!(
            rendered.contains("no such directory"),
            "the cause must survive rendering: {rendered}"
        );
    }
}

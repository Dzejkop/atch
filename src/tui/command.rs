//! Parsing the input line: plain text to send, or a `/command`.

use std::path::PathBuf;

use thiserror::Error;

/// What the user typed into the input line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Input {
    /// Nothing but whitespace.
    Empty,
    /// A message for the current room. `//text` sends the literal `/text`.
    Text(String),
    /// A slash command.
    Command(Command),
}

/// A slash command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// `/join <code>`: join a room with an invite code.
    Join(String),
    /// `/create <name>`: create a room.
    Create(String),
    /// `/invite`: mint an invite code for the current room.
    Invite,
    /// `/members`: list the current room's members.
    Members,
    /// `/pending`: list join requests for the current room.
    Pending,
    /// `/admit <member>`: admit a pending member.
    Admit(String),
    /// `/remove <member>`: remove a member.
    Remove(String),
    /// `/file <path>`: send a file to the current room.
    File(PathBuf),
    /// `/save <message-id> [path]`: copy a received file out of the store.
    Save {
        /// Message id (or unique prefix).
        message: String,
        /// Target file or directory; the working directory if absent.
        path: Option<PathBuf>,
    },
    /// `/help`: show the key and command reference.
    Help,
    /// `/quit`: leave the TUI (the daemon keeps running).
    Quit,
}

/// Why a line could not be parsed.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum CommandError {
    /// The command name is not known.
    #[error("unknown command /{0}; try /help")]
    Unknown(String),
    /// A required argument is missing.
    #[error("usage: {0}")]
    Usage(&'static str),
}

/// One line of help per command, shown by `/help`.
pub const HELP: &[&str] = &[
    "/join <code>              join a room with an atch1… invite code",
    "/create <name>            create a room (shows an invite code)",
    "/invite                   new invite code for this room (1h, 1 use)",
    "/members                  members of this room",
    "/pending                  join requests waiting for /admit",
    "/admit <member>           admit a pending member (name or id)",
    "/remove <member>          remove a member from this room",
    "/file <path>              send a file (max 4 MiB)",
    "/save <message-id> [path] save a received file (default: cwd)",
    "/help  /quit              this help; leave (daemon keeps running)",
    "//text                    send text starting with a slash",
];

/// Parses one input line.
pub fn parse(line: &str) -> Result<Input, CommandError> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Ok(Input::Empty);
    }
    if let Some(literal) = trimmed.strip_prefix("//") {
        return Ok(Input::Text(format!("/{literal}")));
    }
    let Some(command) = trimmed.strip_prefix('/') else {
        return Ok(Input::Text(trimmed.to_owned()));
    };
    let (name, rest) = match command.split_once(char::is_whitespace) {
        Some((name, rest)) => (name, rest.trim()),
        None => (command, ""),
    };
    let required = |usage: &'static str| {
        if rest.is_empty() {
            Err(CommandError::Usage(usage))
        } else {
            Ok(rest.to_owned())
        }
    };
    let command = match name {
        "join" => Command::Join(required("/join <code>")?),
        "create" => Command::Create(required("/create <name>")?),
        "invite" => Command::Invite,
        "members" => Command::Members,
        "pending" => Command::Pending,
        "admit" => Command::Admit(required("/admit <member>")?),
        "remove" => Command::Remove(required("/remove <member>")?),
        "file" => Command::File(expand_home(&required("/file <path>")?)),
        "save" => {
            let usage = "/save <message-id> [path]";
            let args = required(usage)?;
            let (message, path) = match args.split_once(char::is_whitespace) {
                Some((message, path)) => (message.to_owned(), Some(expand_home(path.trim()))),
                None => (args, None),
            };
            Command::Save { message, path }
        }
        "help" | "h" | "?" => Command::Help,
        "quit" | "q" | "exit" => Command::Quit,
        other => return Err(CommandError::Unknown(other.to_owned())),
    };
    Ok(Input::Command(command))
}

/// Expands a leading `~/` to `$HOME`, as a shell would.
fn expand_home(path: &str) -> PathBuf {
    match (path.strip_prefix("~/"), std::env::var_os("HOME")) {
        (Some(rest), Some(home)) => PathBuf::from(home).join(rest),
        _ => PathBuf::from(path),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(line: &str) -> Command {
        match parse(line) {
            Ok(Input::Command(command)) => command,
            other => panic!("{line:?} parsed as {other:?}"),
        }
    }

    #[test]
    fn plain_text_and_empty_lines() {
        assert_eq!(parse("   "), Ok(Input::Empty));
        assert_eq!(
            parse(" hello there "),
            Ok(Input::Text("hello there".into()))
        );
        assert_eq!(parse("//etc/passwd"), Ok(Input::Text("/etc/passwd".into())));
    }

    #[test]
    fn commands_with_arguments() {
        assert_eq!(command("/join atch1abc"), Command::Join("atch1abc".into()));
        assert_eq!(
            command("/create  my room "),
            Command::Create("my room".into())
        );
        assert_eq!(command("/admit bob"), Command::Admit("bob".into()));
        assert_eq!(command("/remove 7d21"), Command::Remove("7d21".into()));
        assert_eq!(
            command("/file ./out dir/report.pdf"),
            Command::File("./out dir/report.pdf".into())
        );
        assert_eq!(
            command("/save 8739e5cf"),
            Command::Save {
                message: "8739e5cf".into(),
                path: None
            }
        );
        assert_eq!(
            command("/save 8739e5cf /tmp/x"),
            Command::Save {
                message: "8739e5cf".into(),
                path: Some("/tmp/x".into())
            }
        );
    }

    #[test]
    fn commands_without_arguments() {
        assert_eq!(command("/invite"), Command::Invite);
        assert_eq!(command("/members"), Command::Members);
        assert_eq!(command("/pending"), Command::Pending);
        assert_eq!(command("/help"), Command::Help);
        assert_eq!(command("/quit"), Command::Quit);
        assert_eq!(command("/q"), Command::Quit);
    }

    #[test]
    fn errors() {
        assert_eq!(parse("/join"), Err(CommandError::Usage("/join <code>")));
        assert_eq!(
            parse("/save  "),
            Err(CommandError::Usage("/save <message-id> [path]"))
        );
        assert_eq!(
            parse("/frobnicate x"),
            Err(CommandError::Unknown("frobnicate".into()))
        );
    }

    #[test]
    fn tilde_expands_to_home() {
        let Some(home) = std::env::var_os("HOME") else {
            return;
        };
        assert_eq!(
            command("/file ~/a.txt"),
            Command::File(PathBuf::from(home).join("a.txt"))
        );
    }
}

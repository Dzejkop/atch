//! `atch msg send` — send to a room, alias or ad-hoc ticket.

use std::io::{IsTerminal, Read};

use crate::{
    attachment::Attachment,
    cli::{CliError, connect_to, output},
    ipc::{Method, SendFileParams, SendParams, SendResult},
    model::Target,
    paths::Paths,
};

/// Sends `body` to `target`.
///
/// The body is the positional words joined by spaces; when there are none and
/// stdin is not a terminal, the body is read from stdin instead.
pub async fn run(
    paths: &Paths,
    target: String,
    words: Vec<String>,
    file: Option<std::path::PathBuf>,
    json: bool,
) -> Result<(), CliError> {
    let target = Target::parse(&target).map_err(|error| CliError::Usage(error.to_string()))?;
    let file = match file {
        Some(path) => {
            if !words.is_empty() {
                return Err(CliError::Usage(
                    "message text and --file cannot be used together".into(),
                ));
            }
            Some(Attachment::from_path(&path)?)
        }
        None => None,
    };
    let body = if file.is_none() {
        Some(resolve_body(words)?)
    } else {
        None
    };
    let mut client = connect_to(paths).await?;

    let bar = output::spinner("sending");
    let result: Result<SendResult, _> = match file {
        Some((attachment, blob_hash)) => {
            client
                .call(
                    Method::SendFile,
                    SendFileParams {
                        target,
                        attachment,
                        blob_hash,
                    },
                )
                .await
        }
        None => {
            client
                .call(
                    Method::Send,
                    SendParams {
                        target,
                        body: body.expect("text body is present"),
                    },
                )
                .await
        }
    };
    bar.finish_and_clear();
    let result = result?;

    if json {
        return output::print_json(&result);
    }
    println!(
        "sent {} to {} peer(s)",
        result.message_id,
        result.delivered_to.len()
    );
    Ok(())
}

/// Resolves the message body from positional words or, failing that, stdin.
pub fn resolve_body(words: Vec<String>) -> Result<String, CliError> {
    if !words.is_empty() {
        return Ok(words.join(" "));
    }
    if std::io::stdin().is_terminal() {
        return Err(CliError::Usage(
            "no message body: pass words as arguments or pipe stdin".to_owned(),
        ));
    }
    let mut body = String::new();
    std::io::stdin()
        .read_to_string(&mut body)
        .map_err(|error| CliError::message(format!("could not read stdin: {error}")))?;
    let body = body.trim_end_matches(['\n', '\r']).to_owned();
    if body.is_empty() {
        return Err(CliError::Usage("the message body is empty".to_owned()));
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn words_are_joined_by_spaces() {
        assert_eq!(
            resolve_body(vec!["hello".into(), "world".into()]).unwrap(),
            "hello world"
        );
        assert_eq!(resolve_body(vec!["solo".into()]).unwrap(), "solo");
    }
}

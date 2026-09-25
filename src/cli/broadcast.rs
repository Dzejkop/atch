//! `atch msg broadcast` — DM every trusted peer.

use crate::{
    attachment::Attachment,
    cli::{CliError, connect_to, output, send},
    ipc::{BroadcastFileParams, BroadcastParams, BroadcastResult, Method},
    paths::Paths,
};

/// Queues `body` for every trusted peer.
pub async fn run(
    paths: &Paths,
    words: Vec<String>,
    file: Option<std::path::PathBuf>,
    json: bool,
) -> Result<(), CliError> {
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
        Some(send::resolve_body(words)?)
    } else {
        None
    };

    let mut client = connect_to(paths).await?;
    let bar = output::spinner("broadcasting");
    let result: Result<BroadcastResult, _> = match file {
        Some((attachment, blob_hash)) => {
            client
                .call(
                    Method::BroadcastFile,
                    BroadcastFileParams {
                        attachment,
                        blob_hash,
                    },
                )
                .await
        }
        None => {
            client
                .call(
                    Method::Broadcast,
                    BroadcastParams {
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
    println!("queued for {} peer(s)", result.delivered_to.len());
    Ok(())
}

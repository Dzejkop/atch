//! `ach stop` — ask the daemon to shut down and wait for the socket to go away.

use std::time::{Duration, Instant};

use serde_json::Value;

use crate::{
    cli::{CliError, connect_to, output},
    daemon,
    ipc::Method,
    paths::Paths,
};

/// How long to wait for the daemon to release its socket.
const STOP_TIMEOUT: Duration = Duration::from_secs(5);

/// Sends `stop` and waits until the daemon is gone.
pub async fn run(json: bool) -> Result<(), CliError> {
    let paths = Paths::resolve()?;
    let mut client = connect_to(&paths).await.map_err(|_| {
        CliError::message(format!(
            "the daemon is not running (no socket at {})",
            paths.socket_file().display()
        ))
    })?;
    let _: Value = client.call(Method::Stop, ()).await?;

    let deadline = Instant::now() + STOP_TIMEOUT;
    while daemon::is_running(&paths).await {
        if Instant::now() >= deadline {
            return Err(CliError::message("the daemon did not stop in time"));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    if json {
        output::print_json(&serde_json::json!({ "stopped": true }))?;
    } else {
        println!("daemon stopped");
    }
    Ok(())
}

//! `ach start` — daemonize (default) or run in the foreground, then report status.

use std::{
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use crate::{
    cli::{CliError, init, output, run, status},
    daemon,
    paths::Paths,
};

/// How long to wait for the detached daemon to answer on its socket.
const READY_TIMEOUT: Duration = Duration::from_secs(15);

/// Starts the daemon. Detached by default; `foreground` runs it in place.
pub async fn run(foreground: bool, json: bool) -> Result<(), CliError> {
    let paths = Paths::resolve()?;
    if !paths.db_file().exists() {
        init::run(None, json).await?;
    }
    if foreground {
        return run::run_foreground(json).await;
    }
    if daemon::is_running(&paths).await {
        return Err(CliError::message("the daemon is already running"));
    }

    let exe = std::env::current_exe()?;
    let mut child = Command::new(exe)
        .arg("__daemon")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|error| CliError::message(format!("could not spawn the daemon: {error}")))?;

    let bar = output::spinner("starting the daemon");
    let outcome = wait_for_ready(&paths, &mut child).await;
    bar.finish_and_clear();
    outcome?;

    status::run(json).await
}

/// Polls the socket until the child answers, or the child dies, or time runs out.
async fn wait_for_ready(paths: &Paths, child: &mut std::process::Child) -> Result<(), CliError> {
    let deadline = Instant::now() + READY_TIMEOUT;
    loop {
        if daemon::is_running(paths).await {
            return Ok(());
        }
        match child.try_wait() {
            Ok(Some(status)) => {
                return Err(CliError::message(format!(
                    "the daemon exited during startup ({status}); run `ach run` to see why"
                )));
            }
            Ok(None) => {}
            Err(error) => return Err(CliError::from(error)),
        }
        if Instant::now() >= deadline {
            return Err(CliError::message("the daemon did not become ready in time"));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

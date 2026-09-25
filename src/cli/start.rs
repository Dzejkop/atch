//! `atch daemon start` — daemonize (default) or run in the foreground, then report status.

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
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(1);
const CLEANUP_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Starts the daemon. Detached by default; `foreground` runs it in place.
pub async fn run(paths: &Paths, foreground: bool, json: bool) -> Result<(), CliError> {
    if !paths.db_file().exists() {
        init::run(paths, None, json).await?;
    }
    if foreground {
        return run::run_foreground(paths, json).await;
    }
    if daemon::is_running(paths).await {
        return Err(CliError::message("the daemon is already running"));
    }

    let exe = std::env::current_exe()?;
    let mut child = Command::new(exe)
        .arg("__daemon")
        .arg("--data-dir")
        .arg(paths.data_dir())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|error| CliError::message(format!("could not spawn the daemon: {error}")))?;

    let bar = output::spinner("starting the daemon");
    let outcome = wait_for_ready(paths, &mut child).await;
    bar.finish_and_clear();
    cleanup_on_error(&mut child, outcome).await?;

    status::run(paths, json).await
}

async fn cleanup_on_error<T>(
    child: &mut std::process::Child,
    outcome: Result<T, CliError>,
) -> Result<T, CliError> {
    match outcome {
        Ok(value) => Ok(value),
        Err(error) => {
            terminate_and_reap(child).await;
            Err(error)
        }
    }
}

async fn terminate_and_reap(child: &mut std::process::Child) {
    if matches!(child.try_wait(), Ok(Some(_))) {
        return;
    }

    let _ = child.kill();
    let deadline = Instant::now() + CLEANUP_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(_)) | Err(_) => return,
            Ok(None) if Instant::now() >= deadline => return,
            Ok(None) => tokio::time::sleep(CLEANUP_POLL_INTERVAL).await,
        }
    }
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
                    "the daemon exited during startup ({status}); run `atch daemon run` to see why"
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cleanup_terminates_and_reaps_a_running_child() {
        let mut child = Command::new("sleep")
            .arg("60")
            .spawn()
            .expect("the child starts");
        let outcome = cleanup_on_error(
            &mut child,
            Err::<(), _>(CliError::message("startup failed")),
        )
        .await;

        assert_eq!(outcome.unwrap_err().to_string(), "startup failed");
        assert!(
            child
                .try_wait()
                .expect("the child can be checked")
                .is_some()
        );
    }

    #[tokio::test]
    async fn cleanup_handles_an_already_exited_child() {
        let mut child = Command::new("true").spawn().expect("the child starts");
        child.wait().expect("the child exits");
        let outcome = cleanup_on_error(
            &mut child,
            Err::<(), _>(CliError::message("startup failed")),
        )
        .await;

        assert_eq!(outcome.unwrap_err().to_string(), "startup failed");
        assert!(
            child
                .try_wait()
                .expect("the child can be checked")
                .is_some()
        );
    }
}

//! Starting and stopping the background daemon from the CLI.

use std::fs::{File, TryLockError};
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::time::Duration;

use tokio::time::{Instant, sleep};

use super::{CliError, DaemonArgs, Exit};
use crate::home::Home;
use crate::identity::Identity;
use crate::rpc::Client;

/// How long to wait for a daemon to come up (including waiting for another CLI starting it).
const START_TIMEOUT: Duration = Duration::from_secs(30);
/// How long to wait for a stopping daemon to release its lock.
const STOP_TIMEOUT: Duration = Duration::from_secs(15);
const POLL: Duration = Duration::from_millis(50);

/// Returns a client for a running daemon, starting one (detached) if needed.
///
/// Several CLI processes may need the daemon at once. They take turns on `daemon.start.lock`:
/// the first one spawns the daemon and waits until it answers `status`; the others wait for
/// the lock (within the same deadline) and then find it running.
pub async fn ensure_running(home: &Home, settings: &DaemonArgs) -> Result<Client, CliError> {
    let client = Client::new(home);
    if client.status().await.is_ok() {
        return Ok(client);
    }
    let initialized = Identity::load(&home.identity_file())
        .map_err(|err| CliError::new(Exit::Error, err.to_string()))?
        .is_some();
    if !initialized {
        return Err(CliError::new(
            Exit::NotInitialized,
            format!(
                "no identity in {}; run `atch init` first",
                home.root().display()
            ),
        ));
    }
    home.ensure()
        .map_err(|err| CliError::new(Exit::Error, err.to_string()))?;

    let deadline = Instant::now() + START_TIMEOUT;
    let _turn = start_lock(home, deadline).await?;
    if client.status().await.is_ok() {
        // Someone else started it while we waited for our turn.
        return Ok(client);
    }

    let spawn_err =
        |err: std::io::Error| CliError::new(Exit::Daemon, format!("cannot start daemon: {err}"));
    let log = File::options()
        .create(true)
        .append(true)
        .open(home.log_file())
        .map_err(spawn_err)?;
    let exe = std::env::current_exe().map_err(spawn_err)?;
    let mut child = Command::new(exe)
        .arg("--home")
        .arg(home.root())
        .args(settings.to_args())
        .args(["daemon", "run"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(log)
        // Own process group: the daemon must survive the CLI's terminal going away.
        .process_group(0)
        .spawn()
        .map_err(spawn_err)?;

    loop {
        if client.status().await.is_ok() {
            return Ok(client);
        }
        // Our daemon exited. That is only fine if another daemon (e.g. a foreground
        // `daemon run`) holds the data dir and is still coming up.
        if child.try_wait().map_err(spawn_err)?.is_some() && lock_is_free(home) {
            return Err(CliError::new(
                Exit::Daemon,
                format!(
                    "daemon exited during startup; see {}",
                    home.log_file().display()
                ),
            ));
        }
        if Instant::now() > deadline {
            return Err(start_timeout(home));
        }
        sleep(POLL).await;
    }
}

/// Waits (until `deadline`) for our turn to start the daemon; the turn ends when the returned
/// file is dropped.
async fn start_lock(home: &Home, deadline: Instant) -> Result<File, CliError> {
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(home.start_lock_file())
        .map_err(|err| CliError::new(Exit::Daemon, format!("cannot open start lock: {err}")))?;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(TryLockError::WouldBlock) if Instant::now() <= deadline => sleep(POLL).await,
            Err(TryLockError::WouldBlock) => return Err(start_timeout(home)),
            Err(TryLockError::Error(err)) => {
                return Err(CliError::new(
                    Exit::Daemon,
                    format!("cannot take start lock: {err}"),
                ));
            }
        }
    }
}

fn start_timeout(home: &Home) -> CliError {
    CliError::new(
        Exit::Daemon,
        format!(
            "daemon did not come up within {}s; see {}",
            START_TIMEOUT.as_secs(),
            home.log_file().display()
        ),
    )
}

/// Asks the daemon to exit and waits until it released the data dir. Returns whether one
/// was running.
pub async fn stop(home: &Home) -> Result<bool, CliError> {
    let client = Client::new(home);
    if !client.is_running().await {
        return Ok(false);
    }
    client.shutdown().await?;
    let deadline = Instant::now() + STOP_TIMEOUT;
    while !lock_is_free(home) {
        if Instant::now() > deadline {
            return Err(CliError::new(
                Exit::Daemon,
                "daemon did not exit in time".to_owned(),
            ));
        }
        sleep(POLL).await;
    }
    Ok(true)
}

/// The lock is released only when the daemon process is gone, which makes it the reliable
/// "stopped" signal (the socket disappears slightly earlier).
fn lock_is_free(home: &Home) -> bool {
    match File::open(home.lock_file()) {
        Ok(file) => file.try_lock().is_ok(),
        Err(_) => true,
    }
}

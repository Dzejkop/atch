//! Starting and stopping the background daemon from the CLI.

use std::fs::File;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::time::Duration;

use tokio::time::{Instant, sleep};

use super::{CliError, Exit, NetArgs};
use crate::home::Home;
use crate::node::Identity;
use crate::rpc::Client;

/// How long to wait for a freshly spawned daemon to accept connections.
const START_TIMEOUT: Duration = Duration::from_secs(30);
/// How long to wait for a stopping daemon to release its lock.
const STOP_TIMEOUT: Duration = Duration::from_secs(15);
const POLL: Duration = Duration::from_millis(50);

/// Returns a client for a running daemon, starting one (detached) if needed.
pub async fn ensure_running(home: &Home, net: &NetArgs) -> Result<Client, CliError> {
    let client = Client::new(home);
    if client.is_running().await {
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
        .args(net.to_args())
        .args(["daemon", "run"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(log)
        // Own process group: the daemon must survive the CLI's terminal going away.
        .process_group(0)
        .spawn()
        .map_err(spawn_err)?;

    let deadline = Instant::now() + START_TIMEOUT;
    loop {
        if client.is_running().await {
            return Ok(client);
        }
        if child.try_wait().map_err(spawn_err)?.is_some() {
            // Another CLI may have won the race to start it.
            if client.is_running().await {
                return Ok(client);
            }
            return Err(CliError::new(
                Exit::Daemon,
                format!(
                    "daemon exited during startup; see {}",
                    home.log_file().display()
                ),
            ));
        }
        if Instant::now() > deadline {
            return Err(CliError::new(
                Exit::Daemon,
                format!(
                    "daemon did not come up within {}s; see {}",
                    START_TIMEOUT.as_secs(),
                    home.log_file().display()
                ),
            ));
        }
        sleep(POLL).await;
    }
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

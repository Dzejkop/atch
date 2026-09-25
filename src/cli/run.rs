//! `atch daemon run` and the hidden `__daemon` — the daemon in the foreground.

use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

use crate::{
    cli::CliError,
    daemon::net::RelaySetting,
    daemon::{Daemon, DaemonConfig},
    paths::Paths,
};

/// Runs the daemon in the foreground until interrupted.
pub async fn run(paths: &Paths, json: bool) -> Result<(), CliError> {
    run_foreground(paths, json).await
}

/// The detached child `atch daemon start` re-execs: same as [`run`], after a
/// `setsid`.
pub async fn run_daemon(paths: &Paths, json: bool) -> Result<(), CliError> {
    // Best effort: the child is not a process-group leader, so this normally
    // succeeds and detaches it from the parent's session.
    if let Err(error) = nix::unistd::setsid() {
        eprintln!("warning: could not detach the daemon session: {error}");
    }
    run_foreground(paths, json).await
}

/// Starts a daemon and blocks until a signal or a `stop` request ends it.
pub async fn run_foreground(paths: &Paths, json: bool) -> Result<(), CliError> {
    init_tracing();
    let relay = RelaySetting::from_env()?;
    let daemon = Daemon::start(DaemonConfig {
        paths: paths.clone(),
        relay,
        bind_addr: None,
    })
    .await?;

    if !json {
        // stdout is reserved for payloads, so the startup line goes to stderr.
        eprintln!("atch daemon running; peer id {}", daemon.local_peer());
    }

    wait_for_stop(&daemon).await;
    daemon.shutdown().await;
    Ok(())
}

async fn wait_for_stop(daemon: &Daemon) {
    let shutdown = daemon.shutdown_signal();
    let mut terminate = signal(SignalKind::terminate()).ok();
    tokio::select! {
        _ = shutdown.wait() => {}
        _ = tokio::signal::ctrl_c() => {}
        _ = async {
            match terminate.as_mut() {
                Some(stream) => {
                    stream.recv().await;
                }
                None => std::future::pending().await,
            }
        } => {}
    }
}

fn init_tracing() {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("atch=info,warn"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

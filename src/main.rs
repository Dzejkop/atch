//! `atch` binary: parses arguments, runs the command, maps failures to exit codes.

use std::process::ExitCode;

use clap::Parser;

fn main() -> ExitCode {
    let cli = atch::cli::Cli::parse();
    let json = cli.json_output();
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("atch: cannot start async runtime: {err}");
            return ExitCode::from(1);
        }
    };
    let result = runtime.block_on(atch::cli::run(cli));
    // Do not wait for lingering background tasks (e.g. p2panda's after `daemon run`).
    runtime.shutdown_background();
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            if json {
                let value = serde_json::json!({
                    "error": { "kind": err.kind(), "message": err.message }
                });
                eprintln!("{value}");
            } else {
                eprintln!("atch: {}", err.message);
            }
            ExitCode::from(err.exit as u8)
        }
    }
}

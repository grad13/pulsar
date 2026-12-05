//! Binary entrypoint for `pulsar` CLI.

mod cli;
mod client;
mod commands;
mod daemon;
mod hooks;
mod seats;
mod watcher;

use clap::Parser;

#[tokio::main]
async fn main() {
    // Restore OS default SIGPIPE behavior so piping to `head` / `grep -q` exits cleanly.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
    let cli = cli::Cli::parse();
    if let Err(err) = cli::run(cli).await {
        eprintln!("pulsar: {err}");
        std::process::exit(1);
    }
}

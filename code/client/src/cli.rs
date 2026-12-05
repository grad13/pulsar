//! Command-line interface: argument definitions and command dispatch.

mod args;
mod dispatch;
mod subcommands;

pub(crate) use args::Cli;
pub(crate) use dispatch::run;

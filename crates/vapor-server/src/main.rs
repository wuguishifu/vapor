use std::process::ExitCode;

use clap::Parser;

/// An in-memory key-value store that speaks the Redis protocol and stores values of any size.
#[derive(Debug, Parser)]
#[command(name = "vapor", version = vapor_server::VERSION)]
struct Args {}

fn main() -> ExitCode {
    Args::parse();
    eprintln!(
        "vapor {} has no server yet: see docs/design.md",
        vapor_server::VERSION
    );
    ExitCode::FAILURE
}

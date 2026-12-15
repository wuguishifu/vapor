use std::process::ExitCode;

use clap::Parser;
use vapor_bench::cli::Cli;

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("vapor-bench: {error}");
            ExitCode::FAILURE
        }
    }
}

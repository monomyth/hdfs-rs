#![forbid(unsafe_code)]

use std::process::ExitCode;

fn main() -> ExitCode {
    match hdfs_cli::run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(hdfs_cli::CliError::TestFailed) => ExitCode::from(1),
        Err(err) => {
            eprintln!("hdfs: {err}");
            ExitCode::from(2)
        }
    }
}

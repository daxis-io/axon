use std::path::Path;
use std::process::ExitCode;

fn main() -> ExitCode {
    match axon_ballista_scan::run_guest(Path::new("/scratch")) {
        Ok(()) => ExitCode::SUCCESS,
        Err(code) => {
            eprintln!("{code}");
            ExitCode::FAILURE
        }
    }
}

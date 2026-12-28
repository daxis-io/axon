//! Single bounded local request. The host controls stdin lifetime and release of the result.
use std::io::{Read, Write};

use axon_publication_scan::{execute, Refusal, MAX_WIRE};

fn input() -> Result<Vec<u8>, Refusal> {
    let mut raw = Vec::new();
    std::io::stdin()
        .take(MAX_WIRE as u64 + 1)
        .read_to_end(&mut raw)
        .map_err(|_| Refusal::Invalid)?;
    Ok(raw)
}

fn run() -> Result<(), Refusal> {
    let args: Vec<_> = std::env::args_os().skip(1).take(5).collect();
    let text = |i: usize| args[i].to_str().ok_or(Refusal::Invalid);
    let receipt = match args.as_slice() {
        [_] => futures::executor::block_on(execute(&input()?, text(0)?))?,
        #[cfg(unix)]
        [op, root, _] if op == "--store" => {
            axon_publication_scan::store::submit(root.as_ref(), &input()?, text(2)?)?
        }
        #[cfg(unix)]
        [op, root, _, _] if op == "--lookup" => {
            axon_publication_scan::store::lookup(root.as_ref(), text(2)?, text(3)?)?
        }
        #[cfg(unix)]
        [op, root] if op == "--prune" => axon_publication_scan::store::prune(root.as_ref())?,
        _ => return Err(Refusal::Invalid),
    };
    std::io::stdout()
        .write_all(&receipt)
        .map_err(|_| Refusal::Execution)
}

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

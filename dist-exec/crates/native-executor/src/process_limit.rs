//! Optional Linux address-space ceiling for the entire worker process. The per-task
//! byte estimates do not see every decoder allocation, native codec or retained arena.
use std::io;

#[cfg(target_os = "linux")]
fn limits() -> io::Result<libc::rlimit> {
    let mut value = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes a single rlimit through this exclusive reference.
    if unsafe { libc::getrlimit(libc::RLIMIT_AS, &mut value) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(value)
}

#[cfg(target_os = "linux")]
fn mapped_bytes() -> io::Result<u64> {
    std::fs::read_to_string("/proc/self/status")?
        .lines()
        .find_map(|line| line.strip_prefix("VmSize:"))
        .and_then(|size| size.trim().strip_suffix(" kB"))
        .and_then(|kib| kib.parse::<u64>().ok())
        .and_then(|kib| kib.checked_mul(1024))
        .ok_or_else(|| io::Error::other("missing or invalid VmSize"))
}

/// Reject configurations which cannot fit even the executor mappings, total task
/// shares and one encoded body per admitted request. This preflight is separate
/// from kernel enforcement. It cannot predict later allocator or codec overhead.
pub(super) fn verify(
    limit: u64,
    buffered: u64,
    slots: usize,
    body_bytes: usize,
) -> Result<u64, String> {
    let mapped = mapped_bytes().map_err(|e| format!("MAX_PROCESS_BYTES requires VmSize: {e}"))?;
    let needed = (slots as u64)
        .checked_mul(body_bytes as u64)
        .and_then(|bytes| bytes.checked_add(buffered))
        .and_then(|bytes| bytes.checked_add(mapped));
    if needed.is_none_or(|n| n >= limit) {
        return Err(format!(
            "MAX_PROCESS_BYTES effective {limit} must exceed mapped {mapped} + \
             MAX_BUFFERED_BYTES {buffered} + {slots} request bodies of {body_bytes} bytes"
        ));
    }
    Ok(mapped)
}

#[cfg(target_os = "linux")]
pub(super) fn install(requested: u64, buffered: u64) -> Result<u64, String> {
    let invalid = "MAX_PROCESS_BYTES must be a finite positive Linux address-space limit";
    let requested = libc::rlim_t::try_from(requested).map_err(|_| invalid)?;
    if requested == 0 || requested == libc::RLIM_INFINITY {
        return Err(invalid.into());
    }
    let read = || limits().map_err(|e| format!("MAX_PROCESS_BYTES cannot read RLIMIT_AS: {e}"));
    let inherited = read()?;
    // Never raise even an inherited *soft* bound. Lower both limits, so subsequent
    // code in this unprivileged worker cannot silently raise the soft limit.
    let effective = requested.min(inherited.rlim_cur).min(inherited.rlim_max);
    let bytes = super::rlim_to_u64(effective).ok_or(invalid)?;
    verify(bytes, buffered, 0, 0)?;
    let value = libc::rlimit {
        rlim_cur: effective,
        rlim_max: effective,
    };
    // SAFETY: setrlimit reads this initialized rlimit and retains no pointer.
    if unsafe { libc::setrlimit(libc::RLIMIT_AS, &value) } != 0 {
        return Err(format!(
            "MAX_PROCESS_BYTES cannot set RLIMIT_AS: {}",
            io::Error::last_os_error()
        ));
    }
    let actual = read()?;
    if actual.rlim_cur != effective || actual.rlim_max != effective {
        return Err("MAX_PROCESS_BYTES failed to verify RLIMIT_AS".into());
    }
    Ok(bytes)
}

#[cfg(not(target_os = "linux"))]
fn mapped_bytes() -> io::Result<u64> {
    Err(io::Error::other("not supported"))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn install(_: u64, _: u64) -> Result<u64, String> {
    Err("MAX_PROCESS_BYTES requires Linux RLIMIT_AS".into())
}

#[cfg(all(test, target_os = "linux", target_pointer_width = "64"))]
mod tests {
    use super::*;

    #[test]
    fn refuses_overflow_and_no_room_for_request_bodies() {
        assert!(verify(u64::MAX, 1, usize::MAX, 2).is_err());
        assert!(verify(u64::MAX, u64::MAX, 1, 1).is_err());
        assert!(verify(1 << 30, 1 << 29, 2, 1 << 28).is_err());
        assert!(install(0, 1).is_err());
        assert!(install(u64::MAX, 1).is_err());
    }

    #[test]
    fn all_threads_and_unmetered_allocations_share_the_hard_limit() {
        // Never lower limits in the shared test process. Exercise an actual allocation
        // failure outside operator accounting. Reserving capacity does not touch pages.
        const CHILD: &str = "AXON_PROCESS_LIMIT_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "process_limit::tests::all_threads_and_unmetered_allocations_share_the_hard_limit",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            let evidence = String::from_utf8_lossy(&output.stderr);
            eprint!("{evidence}");
            assert!(
                output.status.success() && evidence.contains("denied simultaneous reservation")
            );
            return;
        }

        // The two 256 MiB requests fit separately. Only one fits under the extra
        // 384 MiB of address space. 128 MiB is left for thread arenas and stacks.
        const EACH: usize = 256 << 20;
        let cap = mapped_bytes().unwrap() + (384 << 20);
        assert_eq!(install(cap, 1 << 20).unwrap(), cap);
        // A second configuration cannot relax a stricter inherited hard limit.
        assert_eq!(install(cap * 2, 1 << 20).unwrap(), cap);
        let mut held = Vec::<u8>::new();
        held.try_reserve_exact(EACH).unwrap();
        let other = std::thread::spawn(|| Vec::<u8>::new().try_reserve_exact(EACH));
        assert!(other.join().unwrap().is_err());
        drop(held);
        Vec::<u8>::new().try_reserve_exact(EACH).unwrap();
        eprintln!("RLIMIT_AS={cap} bytes denied simultaneous reservation of {EACH} bytes and recovered after release");
    }
}

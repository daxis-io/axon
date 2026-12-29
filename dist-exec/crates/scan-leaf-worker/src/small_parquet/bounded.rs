//! Small-file limits for one immutable scan task. Only the first touch of
//! a distinct object spends capacity. Failed reservations consume nothing.
use std::cell::Cell;

const MAX_FILE: u64 = 64 << 10;
const MAX_RETAINED: u64 = 128 << 10;

#[derive(Default)]
pub(super) struct Budget {
    committed: Cell<u64>,
}

impl Budget {
    /// Reserve the maximum possible retained data and one serialized transfer
    /// (two temporary copies). Do not charge oversized range-only objects.
    pub(super) fn headroom(sizes: impl Iterator<Item = u64>) -> Option<u64> {
        let mut largest = 0;
        let mut retained = 0;
        for size in sizes.filter(|&n| n <= MAX_FILE) {
            largest = largest.max(size);
            retained = (retained + size).min(MAX_RETAINED);
        }
        (largest > 0).then_some(retained + 2 * largest)
    }

    /// Called under the entry lock before starting any I/O. The committed
    /// amount only increases, so a range-only decision stays range-only.
    pub(super) fn reserve(&self, size: u64) -> bool {
        let used = self.committed.get();
        if !(1..=MAX_FILE).contains(&size) || size > MAX_RETAINED - used {
            return false;
        }
        self.committed.set(used + size);
        true
    }
}

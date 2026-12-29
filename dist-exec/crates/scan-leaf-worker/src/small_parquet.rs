//! Private, one-task read coalescing for bounded immutable Parquet scans.
//! The reader and all staged bytes are dropped with the V3 invocation.
mod bounded;

use crate::pure::Prefix;
use axon_scan_task::{location::TableRoot, FileTaskV1};
use futures::lock::Mutex;
use std::{cell::Cell, collections::BTreeMap, future::Future, ops::Range};

const MAX_FILES: usize = 8;
const MAX_FILE: u64 = 768 << 10;
const MAX_TOTAL: u64 = 5 << 20;

#[derive(Clone, Copy)]
pub(crate) enum Profile {
    Original,
    Bounded,
}

impl Profile {
    pub(crate) fn parse(setting: Option<&str>) -> Option<Self> {
        match setting {
            None => Some(Self::Original),
            Some("bounded") => Some(Self::Bounded),
            _ => None,
        }
    }
}

struct Entry {
    size: u64,
    bytes: Mutex<Option<Result<Vec<u8>, String>>>,
}

#[derive(Default)]
pub(crate) struct Staging {
    files: BTreeMap<String, Entry>,
    transfer: Mutex<()>,
    budget: Option<bounded::Budget>,
    pub(crate) gets: Cell<u64>,
    pub(crate) hits: Cell<u64>,
    pub(crate) loaded: Cell<u64>,
    pub(crate) reserved: u64,
}

impl Staging {
    // Refuse the entire optimization before any I/O if the plan or its memory
    // budget is ineligible. No synthetic, DV or count reads are redirected.
    pub(crate) fn plan(
        prefix: &Prefix,
        table: &str,
        files: &[FileTaskV1],
        headroom: u64,
        profile: Profile,
    ) -> Option<Self> {
        if files.is_empty() || files.len() > MAX_FILES {
            return None;
        }
        let root = TableRoot::parse(table).ok()?;
        let mut plan = Self::default();
        let mut total = 0;
        for file in files {
            if file.deletion_vector.is_some() || !(1..=MAX_FILE).contains(&file.size) {
                return None;
            }
            let location = root.resolve_file(&file.path).ok()?;
            let key = prefix.key(&location.url).ok()?;
            if !key.ends_with(".parquet")
                || key.starts_with(axon_object_commit::synthetic::NAMESPACE)
                || plan.files.contains_key(&key)
            {
                return None;
            }
            total += file.size;
            if total > MAX_TOTAL {
                return None;
            }
            plan.files.insert(
                key,
                Entry {
                    size: file.size,
                    bytes: Mutex::new(None),
                },
            );
        }
        // Reserve the full retained payload plus one streaming transfer's
        // temporary copies. The scan engine accounts for returned range copies.
        // Keep the coordinator's all-files admission bounds above for both
        // profiles, even though the bounded reader may stage only a subset.
        plan.reserved = match profile {
            Profile::Original => total + 2 * MAX_FILE,
            Profile::Bounded => {
                plan.budget = Some(bounded::Budget::default());
                bounded::Budget::headroom(files.iter().map(|file| file.size))?
            }
        };
        (headroom >= plan.reserved).then_some(plan)
    }

    pub(crate) fn enabled(&self) -> bool {
        !self.files.is_empty()
    }

    /// Only Ok(None) permits a normal range GET. Never retry an interrupted
    /// full transfer through the range path.
    pub(crate) async fn read<F: Future<Output = Result<Vec<u8>, String>>>(
        &self,
        key: &str,
        range: Range<u64>,
        fetch: impl FnOnce(usize) -> F,
    ) -> Result<Option<Vec<u8>>, String> {
        let entry = self.files.get(key).ok_or("unknown staged file")?;
        if range.start >= range.end || range.end > entry.size {
            return Err("invalid staged range".into());
        }
        let mut state = entry.bytes.lock().await;
        if state.is_none() {
            if self.budget.as_ref().is_some_and(|b| !b.reserve(entry.size)) {
                return Ok(None);
            }
            // Mark the physical read spent before polling. A cancelled,
            // short or failed read cannot trigger a second fetch.
            *state = Some(Err("staged read interrupted".into()));
            let _transfer = self.transfer.lock().await;
            self.gets.set(self.gets.get() + 1);
            let data = fetch(entry.size as usize).await?;
            if data.len() as u64 != entry.size {
                return Err("short staged read".into());
            }
            self.loaded.set(self.loaded.get() + entry.size);
            *state = Some(Ok(data));
        } else if matches!(*state, Some(Ok(_))) {
            self.hits.set(self.hits.get() + 1);
        }
        match state.as_ref() {
            Some(Ok(data)) => Ok(Some(
                data[range.start as usize..range.end as usize].to_vec(),
            )),
            _ => Err("staged read unavailable".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{executor::block_on, future, join, poll};

    fn file(i: usize, size: u64) -> FileTaskV1 {
        FileTaskV1 {
            path: format!("orders-{i}.parquet"),
            size,
            modification_time: 0,
            num_records: None,
            partition_values: Default::default(),
            deletion_vector: None,
            transform: None,
            row_groups: vec![],
            non_finite_partitions: vec![],
        }
    }

    fn plan(files: &[FileTaskV1], headroom: u64) -> Option<Staging> {
        let prefix = Prefix::parse("s3://tables/snapshot/").unwrap();
        Staging::plan(
            &prefix,
            "s3://tables/snapshot/",
            files,
            headroom,
            Profile::Original,
        )
    }

    fn bounded(files: &[FileTaskV1], headroom: u64) -> Option<Staging> {
        let root = "r2://tables/snapshot/";
        Staging::plan(
            &Prefix::parse(root).unwrap(),
            root,
            files,
            headroom,
            Profile::Bounded,
        )
    }

    #[test]
    fn bounded_profile_is_explicit_and_preserves_admission_limits() {
        assert!(matches!(Profile::parse(None), Some(Profile::Original)));
        assert!(matches!(
            Profile::parse(Some("bounded")),
            Some(Profile::Bounded)
        ));
        assert!(Profile::parse(Some("yes")).is_none());
        let small = file(0, 1024);
        assert_eq!(
            bounded(std::slice::from_ref(&small), 3072)
                .unwrap()
                .reserved,
            3072
        );
        assert!(bounded(std::slice::from_ref(&small), 3071).is_none());
        assert!(bounded(&[file(1, 65537)], u64::MAX).is_none());
        assert!(bounded(&[small.clone(), file(1, MAX_FILE + 1)], u64::MAX).is_none());
        assert!(bounded(&[small.clone(), small.clone()], u64::MAX).is_none());
        let mut files = (0..8).map(|i| file(i, MAX_FILE)).collect::<Vec<_>>();
        files[0] = small;
        assert!(bounded(&files, u64::MAX).is_none());
    }

    #[test]
    fn bounded_first_touch_skips_large_and_over_budget_files() {
        block_on(async {
            let files = [file(0, 1), file(1, 65536), file(2, 65537), file(3, 65536)];
            let limit = 256 << 10;
            assert!(bounded(&files, limit - 1).is_none());
            let s = bounded(&files, limit).unwrap();
            assert_eq!(s.reserved, limit);
            let one = "snapshot/orders-1.parquet";
            let two = "snapshot/orders-2.parquet";
            let three = "snapshot/orders-3.parquet";
            assert!(s
                .read(two, 0..1, |_| async { panic!() })
                .await
                .unwrap()
                .is_none());
            assert!(s.read(KEY, 0..2, |_| async { panic!() }).await.is_err());
            for path in [one, three] {
                let got = s
                    .read(path, 65534..65536, |size| async move {
                        assert_eq!(size, 65536);
                        Ok(vec![7; size])
                    })
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(got, [7, 7]);
            }
            // The first file in the manifest was touched last. A full cache
            // still serves hits but can only read that new file by range.
            assert!(s
                .read(KEY, 0..1, |_| async { panic!() })
                .await
                .unwrap()
                .is_none());
            assert_eq!(
                s.read(one, 0..1, |_| async { panic!() })
                    .await
                    .unwrap()
                    .unwrap(),
                [7]
            );
            assert_eq!(
                (s.gets.get(), s.hits.get(), s.loaded.get()),
                (2, 1, 128 << 10)
            );
        });
    }

    #[test]
    fn inflight_reservations_count_and_cancelled_reads_stay_failed() {
        block_on(async {
            let files = (0..3).map(|i| file(i, 65536)).collect::<Vec<_>>();
            let s = bounded(&files, u64::MAX).unwrap();
            {
                let first = s.read(KEY, 0..1, |_| future::pending());
                let second = s.read("snapshot/orders-1.parquet", 0..1, |_| future::pending());
                futures::pin_mut!(first, second);
                assert!(poll!(first).is_pending());
                assert!(poll!(second).is_pending());
                assert!(s
                    .read("snapshot/orders-2.parquet", 0..1, |_| async { panic!() })
                    .await
                    .unwrap()
                    .is_none());
            }
            assert!(s.read(KEY, 0..1, |_| async { panic!() }).await.is_err());
            assert_eq!((s.gets.get(), s.loaded.get()), (1, 0));
            let fresh = bounded(&files, u64::MAX).unwrap();
            assert_eq!(
                fresh
                    .read(KEY, 0..1, |n| async move { Ok(vec![9; n]) })
                    .await
                    .unwrap()
                    .unwrap(),
                [9]
            );
        });
    }

    const KEY: &str = "snapshot/orders-0.parquet";

    #[test]
    fn refuses_entire_plan_if_any_bound_fails() {
        let files = (0..8).map(|n| file(n, 640 << 10)).collect::<Vec<_>>();
        let needed = MAX_TOTAL + 2 * MAX_FILE;
        assert_eq!(plan(&files, needed).unwrap().reserved, needed);
        assert!(plan(&files, needed - 1).is_none());
        assert!(plan(&files, 0).is_none());
        assert!(plan(&[file(0, MAX_FILE + 1)], needed).is_none());
        assert!(plan(&[file(0, 0)], needed).is_none());
        assert!(plan(&[file(0, 3), file(0, 3)], needed).is_none());
        let mut over = files;
        over[4].size += 1;
        assert!(plan(&over, u64::MAX).is_none());
        over[4].size = 1;
        over.push(file(8, 1));
        assert!(plan(&over, u64::MAX).is_none());
    }

    #[test]
    fn paths_stay_inside_the_ordinary_table() {
        for path in ["s3://other/orders.parquet", "../orders.parquet", "a.bin"] {
            let mut f = file(0, 30);
            f.path = path.into();
            assert!(plan(&[f], 8 << 20).is_none());
        }
        let root = "s3://tables/synthetic-orders-v1/snapshot/";
        assert!(Staging::plan(
            &Prefix::parse(root).unwrap(),
            root,
            &[file(0, 4)],
            8 << 20,
            Profile::Original
        )
        .is_none());
    }

    #[test]
    fn overlapping_ranges_share_only_within_this_invocation() {
        block_on(async {
            let s = plan(&[file(0, 6)], 8 << 20).unwrap();
            let (a, b) = join!(
                s.read(KEY, 3..6, |n| async move {
                    assert_eq!(n, 6);
                    Ok(b"abcdef".to_vec())
                }),
                s.read(KEY, 0..5, |_| async { panic!("duplicate GET") }),
            );
            assert_eq!(a.unwrap().unwrap(), b"def");
            assert_eq!(b.unwrap().unwrap(), b"abcde");
            assert_eq!((s.gets.get(), s.hits.get(), s.loaded.get()), (1, 1, 6));
            let other = plan(&[file(0, 6)], 8 << 20).unwrap();
            assert_eq!(
                other
                    .read(KEY, 3..6, |_| async { Ok(b"uvwxyz".to_vec()) })
                    .await
                    .unwrap()
                    .unwrap(),
                b"xyz"
            );
        });
    }

    #[test]
    fn bounds_and_failed_or_cancelled_gets_never_trigger_retries() {
        block_on(async {
            for attempt in 0..3 {
                let s = plan(&[file(0, 6)], 8 << 20).unwrap();
                for r in [0..0, 5..7, 0..u64::MAX] {
                    assert!(s.read(KEY, r, |_| async { panic!() }).await.is_err());
                }
                assert!(s.read("other", 0..1, |_| async { panic!() }).await.is_err());
                assert_eq!(s.gets.get(), 0);
                match attempt {
                    0 => assert!(s
                        .read(KEY, 1..4, |_| async { Ok(vec![0; 5]) })
                        .await
                        .is_err()),
                    1 => assert!(s
                        .read(KEY, 1..4, |_| async { Err("failed".into()) })
                        .await
                        .is_err()),
                    _ => {
                        let task = s.read(KEY, 1..4, |_| future::pending());
                        futures::pin_mut!(task);
                        assert!(poll!(task).is_pending());
                    }
                }
                assert!(s.read(KEY, 1..4, |_| async { panic!() }).await.is_err());
                assert_eq!(s.gets.get(), 1);
            }
        });
    }
}

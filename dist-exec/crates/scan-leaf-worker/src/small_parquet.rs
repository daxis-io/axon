//! Private, one-task read coalescing for bounded immutable Parquet scans.
//! The reader and all staged bytes are dropped with the V3 invocation.
use crate::pure::Prefix;
use axon_scan_task::{location::TableRoot, FileTaskV1};
use futures::lock::Mutex;
use std::{cell::Cell, collections::BTreeMap, future::Future, ops::Range};

const MAX_FILES: usize = 8;
const MAX_FILE: u64 = 768 << 10;
const MAX_TOTAL: u64 = 5 << 20;

struct Entry {
    size: u64,
    bytes: Mutex<Option<Result<Vec<u8>, String>>>,
}

#[derive(Default)]
pub(crate) struct Staging {
    files: BTreeMap<String, Entry>,
    transfer: Mutex<()>,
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
        plan.reserved = total + 2 * MAX_FILE;
        (headroom >= plan.reserved).then_some(plan)
    }

    pub(crate) fn enabled(&self) -> bool {
        !self.files.is_empty()
    }

    pub(crate) async fn read<F: Future<Output = Result<Vec<u8>, String>>>(
        &self,
        key: &str,
        range: Range<u64>,
        fetch: impl FnOnce(usize) -> F,
    ) -> Result<Vec<u8>, String> {
        let entry = self.files.get(key).ok_or("unknown staged file")?;
        if range.start >= range.end || range.end > entry.size {
            return Err("invalid staged range".into());
        }
        let mut state = entry.bytes.lock().await;
        if state.is_none() {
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
            Some(Ok(data)) => Ok(data[range.start as usize..range.end as usize].to_vec()),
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
        Staging::plan(&prefix, "s3://tables/snapshot/", files, headroom)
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
        assert!(
            Staging::plan(&Prefix::parse(root).unwrap(), root, &[file(0, 4)], 8 << 20).is_none()
        );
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
            assert_eq!(a.unwrap(), b"def");
            assert_eq!(b.unwrap(), b"abcde");
            assert_eq!((s.gets.get(), s.hits.get(), s.loaded.get()), (1, 1, 6));
            let other = plan(&[file(0, 6)], 8 << 20).unwrap();
            assert_eq!(
                other
                    .read(KEY, 3..6, |_| async { Ok(b"uvwxyz".to_vec()) })
                    .await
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

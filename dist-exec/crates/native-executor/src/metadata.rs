//! Small per-tenant read-through cache for verified reducer input documents.
//! Each scope covers all partitions of one sealed input. It cannot answer
//! arbitrary store GETs or replace admission, reservation or verification.
use crate::OutputConfig;
use axon_object_commit::CommitStore;
use axon_scan_task::v3::{
    ObjectRefV3, OperatorSpecV3, PartitionSchemeV3, TaskEnvelopeV3, TaskKindV3,
};
use bytes::Bytes;
use std::{
    mem::size_of,
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};

const LIMIT: u64 = 32 << 10;
const ENTRIES: usize = 16;
const TTL: Duration = Duration::from_secs(10);
// Include all fixed slots, the Arc and space for allocator bookkeeping on
// the cache, scope and three compact allocations per entry.
const BASE: usize = size_of::<Cache>() + 128;
const PER_ENTRY: usize = 96;

pub(super) struct Cache {
    budget: usize,
    current: Mutex<Option<Documents>>,
}

struct Documents {
    store: Weak<dyn CommitStore>,
    key: Box<[u8]>,
    started: Instant,
    entries: [Option<(ObjectRefV3, Box<[u8]>)>; ENTRIES],
    remaining: usize,
}

pub(super) struct Input<'a> {
    cache: &'a Cache,
    store: Weak<dyn CommitStore>,
    key: Box<[u8]>,
    started: Instant,
}

impl Cache {
    /// The allowance comes only from worker bytes left over after reserving
    /// every tenant's entire maximum, independent of current occupancy.
    pub(super) fn new(allowance: u64) -> Option<Arc<Self>> {
        let budget = (allowance.min(LIMIT) as usize).checked_sub(BASE)?;
        (budget > PER_ENTRY).then(|| {
            Arc::new(Self {
                budget,
                current: Mutex::new(None),
            })
        })
    }

    pub(super) fn bind<'a>(
        &'a self,
        output: &OutputConfig,
        task: &TaskEnvelopeV3,
    ) -> Option<Input<'a>> {
        let TaskKindV3::RunPartition {
            operator: OperatorSpecV3::FinalAggregate { .. },
            inputs,
            sink,
            ..
        } = &task.task
        else {
            return None;
        };
        let [input] = inputs.as_slice() else {
            return None;
        };
        if !matches!(&sink.partitioning.scheme, PartitionSchemeV3::Hash {num_partitions, ..} if *num_partitions > 1)
        {
            return None;
        }
        // Bound even a malformed task's temporary key before serializing.
        // The partition and invocation differ between readers of the same seal.
        let auth = output.root.url();
        let fields = [
            task.identity.execution_id.as_str(),
            &task.identity.plan_digest,
            &auth,
            &input.input_root,
            &input.stage_id,
            &input.schema_fingerprint,
            &input.seal.key,
            &input.seal.checksum.value,
        ];
        if fields.iter().map(|s| s.len()).sum::<usize>() > 4096 {
            return None;
        }
        let key =
            serde_json::to_vec(&(fields, input.seal.bytes, input.seal.checksum.algorithm)).ok()?;
        if key.len() >= self.budget {
            return None;
        }
        Some(Input {
            cache: self,
            store: Arc::downgrade(&output.store),
            key: key.into_boxed_slice(),
            started: Instant::now(),
        })
    }
}

impl Input<'_> {
    fn matches(&self, docs: &Documents) -> bool {
        self.store.ptr_eq(&docs.store) && self.key == docs.key
    }

    pub(super) fn get(&self, object: &ObjectRefV3) -> Option<Bytes> {
        let mut guard = self.cache.current.lock().ok()?;
        let docs = guard.as_ref()?;
        if docs.started.elapsed() >= TTL {
            *guard = None;
            return None;
        }
        if !self.matches(docs) {
            return None;
        }
        // A caller's existing read reservation covers its own compact copy.
        // Eviction can release every retained buffer immediately.
        docs.entries
            .iter()
            .flatten()
            .find(|(key, _)| key == object)
            .map(|(_, bytes)| Bytes::copy_from_slice(bytes))
    }

    pub(super) fn remember(&self, object: &ObjectRefV3, bytes: &Bytes) {
        // fetch_doc has already verified the hash, length and typed document.
        let charge = PER_ENTRY
            .saturating_add(object.key.len())
            .saturating_add(object.checksum.value.len())
            .saturating_add(bytes.len());
        if bytes.len() as u64 != object.bytes || charge > self.cache.budget - self.key.len() {
            return;
        }
        let Ok(mut guard) = self.cache.current.lock() else {
            return;
        };
        if self.started.elapsed() >= TTL {
            return;
        }
        if let Some(docs) = guard.as_ref() {
            if !self.matches(docs) || docs.started.elapsed() >= TTL {
                // A late reader cannot evict the next execution's working set.
                if docs.started >= self.started {
                    return;
                }
                *guard = None;
            }
        }
        let docs = guard.get_or_insert_with(|| Documents {
            started: self.started,
            store: self.store.clone(),
            key: self.key.clone(),
            remaining: self.cache.budget - self.key.len(),
            entries: std::array::from_fn(|_| None),
        });
        if charge > docs.remaining || docs.entries.iter().flatten().any(|(key, _)| key == object) {
            return;
        }
        if let Some(slot) = docs.entries.iter_mut().find(|slot| slot.is_none()) {
            *slot = Some((object.clone(), Box::from(bytes.as_ref())));
            docs.remaining -= charge;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_object_commit::{checksum::object_ref, ManualClock, MemoryCommitStore};
    use axon_scan_task::v3::OutputRootV3;

    fn fixture() -> (OutputConfig, TaskEnvelopeV3) {
        let output = OutputConfig {
            root: OutputRootV3::parse("r2://exchange/axon/").unwrap(),
            store: Arc::new(MemoryCommitStore::new(Arc::new(ManualClock::new(1)))),
        };
        let task = TaskEnvelopeV3::from_json(include_str!(
            "../../scan-task/tests/fixtures/v3/task-run-partition-final-aggregate.json"
        ))
        .unwrap();
        (output, task)
    }

    #[test]
    fn scope_follows_the_input_not_the_invocation_or_partition() {
        let (out, task) = fixture();
        let cache = Cache::new(LIMIT).unwrap();
        let bytes = Bytes::from_static(b"body");
        let object = object_ref("key", &bytes);
        cache.bind(&out, &task).unwrap().remember(&object, &bytes);
        let mut peer = task.clone();
        peer.identity.task_id = "reduce-00001".into();
        peer.identity.invocation_id = "inv-b".into();
        let TaskKindV3::RunPartition {
            inputs,
            output_partition,
            operator: OperatorSpecV3::FinalAggregate { partition, .. },
            ..
        } = &mut peer.task
        else {
            unreachable!()
        };
        *partition = 1;
        *output_partition = Some(1);
        inputs[0].partition = 1;
        let reader = cache.bind(&out, &peer).unwrap();
        assert_eq!(reader.get(&object), Some(bytes));
        assert_eq!(reader.get(&object_ref("key", b"xxxx")), None);
        assert_eq!(reader.get(&object_ref("other", b"body")), None);
        let mut wrong_size = object.clone();
        wrong_size.bytes += 1;
        assert_eq!(reader.get(&wrong_size), None);
        assert_eq!(cache.bind(&fixture().0, &peer).unwrap().get(&object), None);
        let other_root = OutputConfig {
            root: OutputRootV3::parse("r2://exchange/").unwrap(),
            store: out.store.clone(),
        };
        assert_eq!(cache.bind(&other_root, &peer).unwrap().get(&object), None);
        for field in ["plan", "execution", "input_root", "seal"] {
            let mut changed = task.clone();
            let TaskKindV3::RunPartition { inputs, .. } = &mut changed.task else {
                unreachable!()
            };
            match field {
                "plan" => changed.identity.plan_digest = "b".repeat(64),
                "execution" => changed.identity.execution_id.push('2'),
                "input_root" => inputs[0].input_root = "r2://other/axon/".into(),
                _ => inputs[0].seal.checksum.value = "e".repeat(64),
            }
            assert!(cache.bind(&out, &changed).unwrap().get(&object).is_none());
        }
    }

    #[test]
    fn eviction_and_expiry_cannot_be_undone_by_a_late_write() {
        let (out, mut task) = fixture();
        let cache = Cache::new(LIMIT).unwrap();
        let mut old = cache.bind(&out, &task).unwrap();
        old.started -= Duration::from_secs(1);
        let bytes = Bytes::from_static(b"body");
        let object = object_ref("key", &bytes);
        old.remember(&object, &bytes);
        assert!(old.get(&object).is_some());
        task.identity.execution_id.push('2');
        let mut next = cache.bind(&out, &task).unwrap();
        next.remember(&object, &bytes);
        old.remember(&object, &bytes);
        assert!(old.get(&object).is_none());
        assert!(next.get(&object).is_some());
        next.started -= TTL;
        cache.current.lock().unwrap().as_mut().unwrap().started = next.started;
        assert!(next.get(&object).is_none());
        next.remember(&object, &bytes);
        assert!(cache.current.lock().unwrap().is_none());
    }

    #[test]
    fn compact_entries_have_fixed_slot_and_byte_limits() {
        assert!(Cache::new(0).is_none());
        assert!(Cache::new(BASE as u64).is_none());
        let (out, task) = fixture();
        let cache = Cache::new(u64::MAX).unwrap();
        assert_eq!(cache.budget + BASE, LIMIT as usize);
        let scope = cache.bind(&out, &task).unwrap();
        let large = Bytes::from(vec![7; LIMIT as usize]);
        scope.remember(&object_ref("too-large", &large), &large);
        assert!(cache.current.lock().unwrap().is_none());
        let bytes = large.slice(0..4);
        for i in 0..=ENTRIES {
            let object = object_ref(i.to_string(), &bytes);
            scope.remember(&object, &bytes);
            scope.remember(&object, &bytes);
            assert_eq!(scope.get(&object).is_some(), i < ENTRIES);
        }
        assert!(!large.is_unique());
        drop(bytes);
        assert!(large.is_unique());
        let tight = Cache::new((BASE + scope.key.len() + PER_ENTRY + 64 + 3 + 4) as u64).unwrap();
        let scope = tight.bind(&out, &task).unwrap();
        let body = Bytes::from_static(b"body");
        let object = object_ref("key", &body);
        scope.remember(&object, &body);
        assert!(scope.get(&object).is_some());
        scope.remember(&object_ref("two", &body), &body);
        assert_eq!(tight.current.lock().unwrap().as_ref().unwrap().remaining, 0);
        assert!(scope.get(&object_ref("two", &body)).is_none());
    }

    #[test]
    fn single_reducer_and_multiple_inputs_bypass_reuse() {
        let (out, mut task) = fixture();
        let cache = Cache::new(LIMIT).unwrap();
        let TaskKindV3::RunPartition { inputs, .. } = &mut task.task else {
            unreachable!()
        };
        inputs.push(inputs[0].clone());
        assert!(cache.bind(&out, &task).is_none());
        let TaskKindV3::RunPartition { inputs, sink, .. } = &mut task.task else {
            unreachable!()
        };
        inputs.pop();
        let PartitionSchemeV3::Hash { num_partitions, .. } = &mut sink.partitioning.scheme else {
            unreachable!()
        };
        *num_partitions = 1;
        assert!(cache.bind(&out, &task).is_none());
    }
}

//! Groups indexed by their canonical key tuple, looked up by reference.
//!
//! A lookup hashes the borrowed key with a randomly keyed SipHash (`RandomState`) fed the
//! canonical encoding as a stream (`hash_key_into`), then compares candidate keys with the
//! allocation-free canonical comparator. Finding, or failing to find, an incoming key therefore
//! allocates nothing, and a group's key is stored once, as it arrived, only after the group is
//! admitted. Bucket hashes are secret-keyed, so chosen keys cannot be made to collide.
use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};

use axon_scan_task::key_hash::{cmp_canonical_keys, hash_key_into};
use axon_scan_task::{GroupStateV1, GroupStateV2, ScalarV1};

pub(crate) trait Keyed {
    fn keys(&self) -> &[ScalarV1];
}

impl Keyed for GroupStateV1 {
    fn keys(&self) -> &[ScalarV1] {
        &self.keys
    }
}

impl Keyed for GroupStateV2 {
    fn keys(&self) -> &[ScalarV1] {
        &self.keys
    }
}

pub(crate) struct KeyIndex<G> {
    state: RandomState,
    /// Bucket hash -> groups whose canonical keys are pairwise distinct.
    buckets: HashMap<u64, Vec<G>>,
    len: usize,
}

impl<G: Keyed> KeyIndex<G> {
    pub(crate) fn new() -> Self {
        Self {
            state: RandomState::new(),
            buckets: HashMap::new(),
            len: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// The bucket hash of a borrowed key; allocation-free.
    pub(crate) fn hash(&self, keys: &[ScalarV1]) -> u64 {
        let mut hasher = self.state.build_hasher();
        hash_key_into(keys, &mut hasher);
        hasher.finish()
    }

    /// The group whose canonical key equals `keys`, and its position in bucket `hash`;
    /// allocation-free.
    pub(crate) fn find(&self, hash: u64, keys: &[ScalarV1]) -> Option<(usize, &G)> {
        self.buckets
            .get(&hash)?
            .iter()
            .enumerate()
            .find(|(_, g)| cmp_canonical_keys(g.keys(), keys).is_eq())
    }

    /// Replaces the group at `pos` of bucket `hash` (a position `find` returned).
    pub(crate) fn replace(&mut self, hash: u64, pos: usize, group: G) {
        if let Some(slot) = self.buckets.get_mut(&hash).and_then(|b| b.get_mut(pos)) {
            *slot = group;
        }
    }

    /// Adds a group whose key `find` did not hold. Positions of existing groups are unchanged.
    pub(crate) fn push(&mut self, hash: u64, group: G) {
        self.buckets.entry(hash).or_default().push(group);
        self.len += 1;
    }

    pub(crate) fn into_values(self) -> impl Iterator<Item = G> {
        self.buckets.into_values().flatten()
    }
}

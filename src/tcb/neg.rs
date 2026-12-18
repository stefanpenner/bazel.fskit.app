//! Bounded O(1)-amortized FIFO negative-lookup tracker for macOS XNU `lifs` coherency.
//! Kept outside `core.rs` so core filesystem invariants stay clean and auditable.

use std::collections::{HashSet, VecDeque};

use crate::tcb::core::InodeId;

pub const NEG_ENTRIES_CAP: usize = 524_288; // > kern.maxvnodes across multi-worktree fleets; FIFO-evicting so fresh ENOENTs are never dropped.

pub(crate) struct NegTracker {
    set: HashSet<(InodeId, Vec<u8>)>,
    order: VecDeque<(InodeId, Vec<u8>)>,
    pub(crate) cap: usize,
    pub(crate) evicted: u64,
}

impl NegTracker {
    pub(crate) fn new(cap: usize) -> Self {
        Self { set: HashSet::new(), order: VecDeque::new(), cap: cap.max(1), evicted: 0 }
    }

    pub(crate) fn len(&self) -> usize { self.set.len() }

    pub(crate) fn insert(&mut self, key: (InodeId, Vec<u8>)) {
        if self.set.contains(&key) { return; }
        while self.set.len() >= self.cap {
            if let Some(old) = self.order.pop_front() {
                if self.set.remove(&old) { self.evicted += 1; }
            } else {
                break;
            }
        }
        self.set.insert(key.clone());
        self.order.push_back(key);
        if self.order.len() > self.cap.saturating_mul(2) {
            let set = &self.set;
            self.order.retain(|k| set.contains(k));
        }
    }

    pub(crate) fn remove(&mut self, key: &(InodeId, Vec<u8>)) -> bool { self.set.remove(key) }

    pub(crate) fn remove_dir(&mut self, dir_ino: InodeId) {
        self.set.retain(|(d, _)| *d != dir_ino);
        self.order.retain(|(d, _)| *d != dir_ino);
    }

    pub(crate) fn retain_not_in(&mut self, dropped: &HashSet<InodeId>) {
        self.set.retain(|(d, _)| !dropped.contains(d));
        self.order.retain(|(d, _)| !dropped.contains(d));
    }
}

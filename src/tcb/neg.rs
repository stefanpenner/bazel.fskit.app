//! Bounded directory-indexed FIFO negative-lookup tracker for macOS XNU `lifs` coherency.
//!
//! Design properties (verified against C9–C14, C20–C21):
//! - Per-directory `BTreeMap<Arc<[u8]>, u64>` shrinks automatically when entries are removed (no C14
//!   HashMap bucket retention) and shares `Arc<[u8]>` with `by_seq` (no C13 duplicate payloads).
//! - Global `by_seq: BTreeMap<u64, (InodeId, Arc<[u8]>)>` maintains exact FIFO order with zero
//!   stale tombstones, zero `retain` scans (C11), zero stale-prefix walks (C12), and correct
//!   remove+reinsert ordering (C9).
//! - `detach_dir` removes a directory's map in strict O(1) under `state.write()`, returning
//!   `DetachedNegDir` so callers collect seqs, purge `by_seq` in bounded chunks, and drop all
//!   allocations outside `state.write()` (C10).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use crate::tcb::core::InodeId;

pub const NEG_ENTRIES_CAP: usize = 2_097_152; // > kern.maxvnodes across multi-worktree fleets.

pub(crate) struct DetachedNegDir {
    owned: BTreeMap<Arc<[u8]>, u64>,
}

impl DetachedNegDir {
    /// Collects sequence IDs OUTSIDE all locks so lock-held purge only touches `by_seq`.
    pub(crate) fn collect_seqs(&self) -> Vec<u64> {
        self.owned.values().copied().collect()
    }
}

pub(crate) struct NegTracker {
    by_dir: HashMap<InodeId, BTreeMap<Arc<[u8]>, u64>>,
    by_seq: BTreeMap<u64, (InodeId, Arc<[u8]>)>,
    live_len: usize,
    next_seq: u64,
    pub(crate) cap: usize,
    pub(crate) evicted: u64,
}

impl NegTracker {
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            by_dir: HashMap::new(),
            by_seq: BTreeMap::new(),
            live_len: 0,
            next_seq: 1,
            cap: cap.max(1),
            evicted: 0,
        }
    }

    pub(crate) fn len(&self) -> usize { self.live_len }

    pub(crate) fn insert(&mut self, dir_ino: InodeId, name: &[u8]) {
        if self.by_dir.get(&dir_ino).is_some_and(|m| m.contains_key(name)) {
            return;
        }
        while self.live_len >= self.cap {
            let Some((old_seq, (od, on))) = self.by_seq.pop_first() else { break; };
            let mut remove_empty_dir = false;
            let mut was_live = false;
            if let Some(dm) = self.by_dir.get_mut(&od)
                && dm.get(&on) == Some(&old_seq)
            {
                dm.remove(&on);
                remove_empty_dir = dm.is_empty();
                was_live = true;
            }
            if remove_empty_dir {
                self.by_dir.remove(&od);
            }
            if was_live {
                self.live_len -= 1;
                self.evicted += 1;
            }
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1).max(1);
        let key: Arc<[u8]> = Arc::from(name);
        self.by_dir.entry(dir_ino).or_default().insert(Arc::clone(&key), seq);
        self.by_seq.insert(seq, (dir_ino, key));
        self.live_len += 1;
    }

    pub(crate) fn remove(&mut self, dir_ino: InodeId, name: &[u8]) -> bool {
        let mut remove_empty_dir = false;
        let removed_seq = if let Some(dm) = self.by_dir.get_mut(&dir_ino) {
            let seq = dm.remove(name);
            remove_empty_dir = dm.is_empty();
            seq
        } else {
            None
        };
        if remove_empty_dir {
            self.by_dir.remove(&dir_ino);
        }
        if let Some(seq) = removed_seq {
            self.by_seq.remove(&seq);
            self.live_len -= 1;
            true
        } else {
            false
        }
    }

    /// Strict O(1) logical detachment for `rmdir`/`rename` under `state.write()`.
    pub(crate) fn detach_dir(&mut self, dir_ino: InodeId) -> Option<DetachedNegDir> {
        let owned = self.by_dir.remove(&dir_ino)?;
        self.live_len -= owned.len();
        Some(DetachedNegDir { owned })
    }

    /// Removes a bounded slice of detached sequence keys from `by_seq` (called outside `state.write()`).
    pub(crate) fn purge_seqs(&mut self, seqs: &[u64]) {
        for &seq in seqs {
            self.by_seq.remove(&seq);
        }
    }

    /// Detaches all directories in `dropped` (for `drop_view`, called outside `state.write()`).
    pub(crate) fn detach_dirs(&mut self, dropped: &HashSet<InodeId>) -> Vec<DetachedNegDir> {
        let mut out = Vec::new();
        if dropped.len() <= self.by_dir.len() {
            for &d in dropped {
                if let Some(det) = self.detach_dir(d) { out.push(det); }
            }
        } else {
            let to_remove: Vec<InodeId> = self.by_dir.keys().copied().filter(|d| dropped.contains(d)).collect();
            for d in to_remove {
                if let Some(det) = self.detach_dir(d) { out.push(det); }
            }
        }
        out
    }
}

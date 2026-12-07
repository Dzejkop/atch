//! Per-key slots whose open/close transitions are serialized.
//!
//! Each key (a room, an invite) gets its own async lock around an optional value. Opening and
//! closing take the write lock, so two concurrent opens cannot both reach p2panda, and a close
//! waits for in-flight users (which hold the read lock) and finishes tearing the old value down
//! before the next open of the same key can start.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

pub(super) struct Slots<K, V> {
    entries: Mutex<HashMap<K, Arc<RwLock<Option<V>>>>>,
}

impl<K: Copy + Eq + Hash, V> Slots<K, V> {
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
        }
    }

    /// Exclusive access to `key`'s slot, for opening or closing it.
    pub async fn write(&self, key: K) -> OwnedRwLockWriteGuard<Option<V>> {
        self.entry(key).write_owned().await
    }

    /// Shared access to `key`'s slot, for using an open value.
    pub async fn read(&self, key: K) -> OwnedRwLockReadGuard<Option<V>> {
        self.entry(key).read_owned().await
    }

    /// Keys whose slot holds a value matching `filter` (waits for in-progress transitions).
    pub async fn open_keys(&self, filter: impl Fn(&V) -> bool) -> Vec<K> {
        let entries: Vec<_> = self
            .lock()
            .iter()
            .map(|(key, slot)| (*key, slot.clone()))
            .collect();
        let mut open = Vec::new();
        for (key, slot) in entries {
            if slot.read().await.as_ref().is_some_and(&filter) {
                open.push(key);
            }
        }
        open
    }

    fn entry(&self, key: K) -> Arc<RwLock<Option<V>>> {
        self.lock().entry(key).or_default().clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<K, Arc<RwLock<Option<V>>>>> {
        // A poisoned lock only means another thread panicked mid-insert; the map is still valid.
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

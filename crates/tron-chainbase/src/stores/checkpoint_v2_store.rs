//! CheckPointV2Store — directory name is **caller-supplied per checkpoint**.
//!
//! java-tron creates a new CheckPointV2Store for each checkpoint, passing
//! the directory path at construction. There is no single fixed DB_NAME.
//!
//! In java-tron `put` is empty: rows are written with `updateByBatch`.

use std::sync::Arc;

use crate::backend::KvBackend;
use crate::stores::StoreError;

pub struct CheckPointV2Store {
    backend: Arc<dyn KvBackend>,
}

impl CheckPointV2Store {
    pub fn new(backend: Arc<dyn KvBackend>) -> Self {
        Self { backend }
    }

    /// **No-op**. Matches `CheckPointV2Store.put(byte[], byte[])` in
    /// java-tron, whose body is empty (`{}`).
    pub fn put(&self, _key: &[u8], _value: &[u8]) {
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(self.backend.get(key)?)
    }

    pub fn delete(&self, key: &[u8]) -> Result<(), StoreError> {
        self.backend.delete(key)?;
        Ok(())
    }
}

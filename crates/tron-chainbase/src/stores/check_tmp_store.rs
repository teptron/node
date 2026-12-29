//! CheckTmpStore — directory name `tmp`.
//!
//! In java-tron every method of `CheckTmpStore` is empty: only the directory
//! exists. The node doesn't open this store.

use std::sync::Arc;

use crate::backend::KvBackend;
use crate::stores::StoreError;

pub const DB_NAME: &str = "tmp";

pub struct CheckTmpStore {
    backend: Arc<dyn KvBackend>,
}

impl CheckTmpStore {
    pub const DB_NAME: &'static str = DB_NAME;

    pub fn new(backend: Arc<dyn KvBackend>) -> Self {
        Self { backend }
    }

    /// **No-op**, matching `CheckTmpStore.put` in java-tron (empty body).
    pub fn put(&self, _key: &[u8], _value: &[u8]) {}

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(self.backend.get(key)?)
    }
}

//! RecentTransactionStore — directory name `recent-transaction`.
//!
//! java-tron keeps the transaction ids of each recent block here, and fills
//! `TxCacheDB` from them at start. Same low-16-bits wrapping rule as
//! [`super::RecentBlockStore`]. The node doesn't fill this store.
//!
//! Key: 2-byte BE `(block_num & 0xFFFF)`.
//! Value: java-tron's bytes, raw.

use std::sync::Arc;

use crate::backend::KvBackend;
use crate::stores::StoreError;

pub const DB_NAME: &str = "recent-transaction";

pub struct RecentTransactionStore {
    backend: Arc<dyn KvBackend>,
}

impl RecentTransactionStore {
    pub const DB_NAME: &'static str = DB_NAME;

    pub fn new(backend: Arc<dyn KvBackend>) -> Self {
        Self { backend }
    }

    pub fn key_for(block_num: i64) -> [u8; 2] {
        ((block_num & 0xFFFF) as u16).to_be_bytes()
    }

    pub fn put(&self, block_num: i64, value: &[u8]) -> Result<(), StoreError> {
        self.backend.put(&Self::key_for(block_num), value)?;
        Ok(())
    }

    pub fn get(&self, block_num: i64) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(self.backend.get(&Self::key_for(block_num))?)
    }
}

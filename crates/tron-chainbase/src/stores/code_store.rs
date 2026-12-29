//! CodeStore — directory name `code`.
//!
//! Key:   21-byte contract address (java-tron CodeStore keying — the
//!        TVM writes runtime code at `stores.code.put(address, ...)`).
//! Value: raw bytecode bytes (NOT protobuf-wrapped).
//!
//! Source: `CodeStore` — `CodeCapsule.getData()` returns the bytecode
//! bytes directly.

use std::sync::Arc;

use tron_crypto::address::Address;
use tron_proto::Account;

use crate::backend::KvBackend;
use crate::stores::StoreError;

pub const DB_NAME: &str = "code";

pub struct CodeStore {
    backend: Arc<dyn KvBackend>,
}

impl CodeStore {
    pub const DB_NAME: &'static str = DB_NAME;

    pub fn new(backend: Arc<dyn KvBackend>) -> Self {
        Self { backend }
    }

    pub fn put(&self, code_hash: &[u8], bytecode: &[u8]) -> Result<(), StoreError> {
        self.backend.put(code_hash, bytecode)?;
        Ok(())
    }

    /// Remove a code row -- SELFDESTRUCT cleanup. Idempotent. (The
    /// store is address-keyed on TRON; callers pass the 21-byte
    /// address like `get`.)
    pub fn delete(&self, key: &[u8]) -> Result<(), StoreError> {
        self.backend.delete(key)?;
        Ok(())
    }

    pub fn get(&self, code_hash: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(self.backend.get(code_hash)?)
    }

    pub fn contains(&self, code_hash: &[u8]) -> Result<bool, StoreError> {
        Ok(self.backend.contains(code_hash)?)
    }

    /// The code that runs when `account`, which lies at `address`, is called. A
    /// database this node wrote before it kept code under the address, as
    /// java-tron does, has it under the hash the account names. `None`: it has
    /// no code.
    pub fn of_account(&self, address: &Address, account: &Account) -> Result<Option<Vec<u8>>, StoreError> {
        let under = |key: &[u8]| Ok(self.get(key)?.filter(|code| !code.is_empty()));
        match under(address.as_bytes())? {
            None if account.code_hash.len() == 32 => under(&account.code_hash),
            code => Ok(code),
        }
    }
}

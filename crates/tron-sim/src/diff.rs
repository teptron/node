//! Decode a [`RawStateDiff`] into typed account/storage/code diffs on top of
//! the always-present raw entries, so tooling gets structured output without
//! losing anything.

use tron_crypto::address::Address;
use tron_proto::Account;

use crate::overlay::{DiffEntry, RawStateDiff};

/// A changed account row, decoded from the `Account` proto where possible.
#[derive(Debug, Clone)]
pub struct AccountDiff {
    pub address: Option<Address>,
    pub raw_key: Vec<u8>,
    pub before: Option<Account>,
    pub after: Option<Account>,
}

/// A changed value in a contract's storage. What is not there reads as zero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageDiff {
    pub contract: Option<Address>,
    pub place: StoragePlace,
    pub before: [u8; 32],
    pub after: [u8; 32],
}

/// Where in the storage the value lies.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum StoragePlace {
    Slot([u8; 32]),
    /// The key of a row that a `state` override removed. The key is a hash:
    /// the slot cannot be read back from it.
    Row(Vec<u8>),
}

/// A changed code row (keyed by 21-byte address).
#[derive(Debug, Clone)]
pub struct CodeDiff {
    pub address: Option<Address>,
    pub raw_key: Vec<u8>,
    pub before: Option<Vec<u8>>,
    pub after: Option<Vec<u8>>,
}

/// Typed decode of a raw diff, with the raw entries retained.
#[derive(Debug, Clone)]
pub struct DecodedStateDiff {
    pub accounts: Vec<AccountDiff>,
    pub storage: Vec<StorageDiff>,
    pub code: Vec<CodeDiff>,
    pub raw: RawStateDiff,
}

fn as_addr(key: &[u8]) -> Option<Address> {
    if key.len() == 21 {
        let mut a = [0u8; 21];
        a.copy_from_slice(key);
        Some(Address::from_raw(a))
    } else {
        None
    }
}

/// The word a storage row holds, right-aligned; zero where there is no row.
pub(crate) fn word_of(row: &Option<Vec<u8>>) -> [u8; 32] {
    let mut word = [0u8; 32];
    if let Some(row) = row {
        let n = row.len().min(32);
        word[32 - n..].copy_from_slice(&row[row.len() - n..]);
    }
    word
}

fn decode_account(v: &Option<Vec<u8>>) -> Option<Account> {
    v.as_ref().and_then(|b| tron_proto::decode_lenient::<Account>(&b[..]).ok())
}

impl DecodedStateDiff {
    pub fn from_raw(mut raw: RawStateDiff) -> Self {
        let accounts = raw
            .accounts
            .iter()
            .map(|(k, before, after)| AccountDiff {
                address: as_addr(k),
                raw_key: k.clone(),
                before: decode_account(before),
                after: decode_account(after),
            })
            .collect();

        let storage = std::mem::take(&mut raw.slots);

        let code = raw
            .code
            .iter()
            .map(|(k, before, after): &DiffEntry| CodeDiff {
                address: as_addr(k),
                raw_key: k.clone(),
                before: before.clone(),
                after: after.clone(),
            })
            .collect();

        DecodedStateDiff { accounts, storage, code, raw }
    }

    /// Total changed keys across all stores.
    pub fn len(&self) -> usize {
        self.raw.len()
    }

    pub fn is_empty(&self) -> bool {
        self.raw.is_empty()
    }
}

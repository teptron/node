//! TransactionRetStore — directory name `transactionRetStore` *(camelCase!)*.
//!
//! Holds the per-block list of transaction execution results.
//!
//! Key:   8-byte BE `i64` block number.
//! Value: protobuf-encoded `TransactionRet` message (a list of
//!        per-transaction `TransactionInfo` entries).
//!
//! **Directory-name trap**: this is one of *two* stores java-tron names
//! in camelCase rather than the kebab-case used everywhere else. Easy
//! to mis-spell as `transaction-ret-store` or similar. See
//! [`super::TransactionHistoryStore`] for the other.

use std::sync::Arc;

use tron_proto::{TransactionInfo, TransactionRet};

use crate::backend::KvBackend;
use crate::stores::StoreError;

pub const DB_NAME: &str = "transactionRetStore";

/// Whether `info` says itself that it is what the transaction `tx_id` did in the block of this height
/// and time. Results are kept by height alone, and the same transaction can be in a block of another
/// branch.
pub fn is_result_of(info: &TransactionInfo, height: i64, time: i64, tx_id: &[u8]) -> bool {
    info.id == tx_id && info.block_number == height && info.block_time_stamp == time
}

/// What each transaction of a block did, by its place, as `ret` has it, which was kept for the height of
/// the block. `None` for a place without a result, or with one without an id: neither java nor this node
/// writes such a one. Of a block without transactions nothing is asked: java leaves there what it had of
/// another block of the height. No answer if anything in `ret` is of another block.
pub fn results_of_block<'a>(
    height: i64,
    time: i64,
    tx_ids: &[[u8; 32]],
    ret: &'a TransactionRet,
) -> Option<Vec<Option<&'a TransactionInfo>>> {
    let mut results = vec![None; tx_ids.len()];
    if tx_ids.is_empty() {
        return Some(results);
    }
    let infos = &ret.transactioninfo;
    let mut fits = ret.block_number == height && ret.block_time_stamp == time && infos.len() <= tx_ids.len();
    for ((info, id), result) in infos.iter().zip(tx_ids).zip(&mut results) {
        let has_id = !info.id.is_empty();
        fits &= is_result_of(info, height, time, if has_id { &id[..] } else { &[] });
        *result = has_id.then_some(info);
    }
    fits.then_some(results)
}

pub struct TransactionRetStore {
    backend: Arc<dyn KvBackend>,
}

impl TransactionRetStore {
    pub const DB_NAME: &'static str = DB_NAME;

    pub fn new(backend: Arc<dyn KvBackend>) -> Self {
        Self { backend }
    }

    pub fn key_for(block_num: i64) -> [u8; 8] {
        block_num.to_be_bytes()
    }

    pub fn put(&self, block_num: i64, ret: &TransactionRet) -> Result<(), StoreError> {
        self.backend.put(&Self::key_for(block_num), &tron_types::wire::encode_results(ret))?;
        Ok(())
    }

    pub fn get(&self, block_num: i64) -> Result<Option<TransactionRet>, StoreError> {
        let Some(bytes) = self.backend.get(&Self::key_for(block_num))? else {
            return Ok(None);
        };
        Ok(Some(tron_proto::decode_lenient::<TransactionRet>(bytes.as_slice())?))
    }
}

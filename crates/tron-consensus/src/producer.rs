//! Block-producer foundation: assemble + sign a block from a witness
//! keypair and a set of transactions.
//!
//! ## What's here
//!
//! * [`assemble_block`] — pure function that builds a `Block` proto
//!   given the parent's `BlockId`, the witness's address, the slot
//!   timestamp, and the list of transactions to include. Computes the
//!   `tx_trie_root` via [`tron_types::calc_tx_trie_root`].
//! * [`produce_block`] — combines `assemble_block` with
//!   [`tron_types::sign_block`] so callers get a fully-signed block in
//!   one call.
//!
//! Which transactions go in, when to produce and the broadcast are the
//! caller's (`tron-node`'s SR runtime).
//!
//! ## Cross-cutting invariants
//!
//! * `parent_hash` is taken directly from the parent's `BlockId`
//!   (full 32 bytes). Note that `BlockId::num()` and the new block's
//!   number must satisfy `new.num() == parent.num() + 1` — the helper
//!   enforces this so producers can't accidentally skip block numbers.
//! * `timestamp` is the slot's wall-clock millisecond; consensus
//!   validates this against the schedule (see
//!   [`crate::slot::scheduled_witness`]).

use prost::Message;
use tron_crypto::address::Address;
use tron_proto::{block_header::Raw as BlockHeaderRaw, Block, BlockHeader, Transaction};
use tron_types::{block_id_from_block, sign_block, BlockId, BlockValidateError};

/// Errors that can occur during block assembly / production.
#[derive(Debug, thiserror::Error)]
pub enum ProducerError {
    #[error("block number must be strictly greater than parent: got {got}, parent {parent}")]
    NonMonotonicNumber { parent: i64, got: i64 },
    #[error("signing failed: {0}")]
    Sign(#[from] BlockValidateError),
}

/// Pure assembly: build an unsigned `Block` from its parts. Does not
/// touch the witness key; callers wanting a signed block use
/// [`produce_block`] which composes this with `sign_block`.
pub fn assemble_block(
    parent: &BlockId,
    new_number: i64,
    timestamp_ms: i64,
    witness_address: &Address,
    transactions: Vec<Transaction>,
    version: i32,
) -> Result<Block, ProducerError> {
    let root = tron_types::calc_tx_trie_root(&transactions);
    assemble(parent, new_number, timestamp_ms, witness_address, transactions, root, version)
}

fn assemble(
    parent: &BlockId,
    new_number: i64,
    timestamp_ms: i64,
    witness_address: &Address,
    transactions: Vec<Transaction>,
    tx_trie_root: Option<[u8; 32]>,
    version: i32,
) -> Result<Block, ProducerError> {
    let parent_num = parent.num() as i64;
    if new_number <= parent_num {
        return Err(ProducerError::NonMonotonicNumber {
            parent: parent_num,
            got: new_number,
        });
    }

    // java `BlockCapsule.calcMerkleRoot` returns `Sha256Hash.ZERO_HASH`
    // (32 zero bytes), NOT an empty value, for a txless block — and
    // `setMerkleRoot` writes that into `txTrieRoot` before the header is
    // hashed/signed. Substituting an empty `Vec` would change the header's
    // serialized bytes, so a block WE produce would carry a different
    // hash / signed digest than java's for the same contents. Use the
    // all-zero 32-byte hash when there are no transactions.
    let tx_trie_root = tx_trie_root.map(|h| h.to_vec()).unwrap_or_else(|| vec![0u8; 32]);

    let raw = BlockHeaderRaw {
        timestamp: timestamp_ms,
        tx_trie_root,
        parent_hash: parent.as_bytes().to_vec(),
        number: new_number,
        witness_address: witness_address.as_bytes().to_vec(),
        version,
        ..Default::default()
    };

    Ok(Block {
        block_header: Some(BlockHeader {
            raw_data: Some(raw),
            witness_signature: Vec::new(), // populated by sign_block
            pq_auth_sig: None,
        }),
        transactions,
    })
}

/// Assemble + sign in one call. Returns the fully-formed `Block` ready
/// for broadcast and its computed `BlockId`.
///
/// `account_state_root`: when `ALLOW_ACCOUNT_STATE_ROOT == 1` is
/// active on the chain, producers must embed the post-apply state
/// root in the header so verifiers can check it. The SR runtime
/// computes the root via [`tron_executor::dry_run_for_state_root`]
/// and passes it in here. Pass `None` when the flag is off (mainnet
/// default).
pub fn produce_block(
    parent: &BlockId,
    new_number: i64,
    timestamp_ms: i64,
    witness_address: &Address,
    witness_priv_key: &[u8; 32],
    transactions: Vec<Transaction>,
    version: i32,
) -> Result<(Block, BlockId), ProducerError> {
    let bytes: Vec<Vec<u8>> = transactions.iter().map(Message::encode_to_vec).collect();
    let (block, block_id, _) = produce_block_of_bytes(
        parent,
        new_number,
        timestamp_ms,
        witness_address,
        witness_priv_key,
        transactions,
        &bytes,
        version,
        None,
    )?;
    Ok((block, block_id))
}

/// Same as [`produce_block`] for transactions given with their bytes: a
/// transaction may carry fields that are lost once it is decoded, and other
/// nodes take the root and the size of the block from its bytes. Returns the
/// bytes of the block as well.
///
/// Allows embedding the
/// `account_state_root` field in the header before signing. Required
/// path for chains with `ALLOW_ACCOUNT_STATE_ROOT == 1`. The root
/// must be the post-apply state root for the just-assembled block —
/// callers typically compute it via
/// `tron_executor::dry_run_for_state_root`.
#[allow(clippy::too_many_arguments)]
pub fn produce_block_of_bytes(
    parent: &BlockId,
    new_number: i64,
    timestamp_ms: i64,
    witness_address: &Address,
    witness_priv_key: &[u8; 32],
    transactions: Vec<Transaction>,
    bytes: &[Vec<u8>],
    version: i32,
    account_state_root: Option<[u8; 32]>,
) -> Result<(Block, BlockId, Vec<u8>), ProducerError> {
    let root = tron_types::wire::tx_trie_root_of_bytes(bytes);
    let mut block =
        assemble(parent, new_number, timestamp_ms, witness_address, transactions, root, version)?;
    if let Some(root) = account_state_root {
        if let Some(raw) = block
            .block_header
            .as_mut()
            .and_then(|h| h.raw_data.as_mut())
        {
            raw.account_state_root = root.to_vec();
        }
    }
    sign_block(&mut block, witness_priv_key)?;
    let block_id = block_id_from_block(&block)
        .expect("BlockId derivable from a signed block");
    let block_bytes = tron_types::wire::block_bytes(&block, bytes);
    Ok((block, block_id, block_bytes))
}

/// Serialise the signed block for network transmission. Thin wrapper
/// around `prost`; lives here so callers don't have to import `prost`
/// themselves.
pub fn encode_for_broadcast(block: &Block) -> Vec<u8> {
    block.encode_to_vec()
}

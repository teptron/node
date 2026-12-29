//! BlockStore — directory name `block`.
//!
//! Key:   32-byte block hash (the full `BlockId`, with num in first 8 bytes).
//! Value: protobuf-encoded `Block` message.
//!
//! Source: `org.tron.core.db.BlockStore` + `BlockCapsule.getData()`.

use std::sync::Arc;

use tron_proto::Block;
use tron_types::{tx_ids, BlockId};

use crate::backend::KvBackend;
use crate::stores::StoreError;

/// Mirrors java-tron's `chainbase` store-name constant.
pub const DB_NAME: &str = "block";

/// A row of the store, read once.
pub struct BlockRow {
    pub block: Block,
    /// What [`BlockStore::tx_ids_for`] gives for it.
    pub tx_ids: Vec<[u8; 32]>,
    /// The length of the row, which has what decoding loses.
    pub size: usize,
}

pub struct BlockStore {
    backend: Arc<dyn KvBackend>,
}

impl BlockStore {
    /// On-disk directory name. Must match java-tron exactly.
    pub const DB_NAME: &'static str = DB_NAME;

    pub fn new(backend: Arc<dyn KvBackend>) -> Self {
        Self { backend }
    }

    /// Store a block, keyed by its `BlockId`.
    ///
    /// NOTE: this persists a prost re-encode, which silently normalizes any
    /// non-canonical wire bytes (unknown fields, non-sorted map entries) the
    /// original network encoding carried — java stores the verbatim bytes.
    /// Callers holding the original wire bytes should use [`Self::put_raw`].
    pub fn put(&self, id: &BlockId, block: &Block) -> Result<(), StoreError> {
        self.backend.put(id.as_bytes(), &tron_types::wire::encode_block(block))?;
        Ok(())
    }

    /// Store a block's ORIGINAL wire bytes verbatim (java `BlockCapsule.getData()`
    /// semantics — the exact network encoding, unknown fields included). Decodes
    /// identically to a [`Self::put`] row; additionally preserves the bytes a
    /// prost round-trip would drop, so later raw reads ([`Self::get_raw`]) can
    /// recover per-tx wire ids and sizes byte-exactly.
    pub fn put_raw(&self, id: &BlockId, block_bytes: &[u8]) -> Result<(), StoreError> {
        self.backend.put(id.as_bytes(), block_bytes)?;
        Ok(())
    }

    pub fn get(&self, id: &BlockId) -> Result<Block, StoreError> {
        let bytes = self.backend.get(id.as_bytes())?.ok_or(StoreError::NotFound)?;
        Ok(tron_types::wire::read_block(bytes.as_slice())?)
    }

    /// The block, the ids of its transactions and its length, from one read of the row.
    pub fn get_row(&self, id: &BlockId) -> Result<BlockRow, StoreError> {
        let bytes = self.get_raw(id)?;
        let block = tron_types::wire::read_block(bytes.as_slice())?;
        let tx_ids = tx_ids(&block, Some(&bytes));
        Ok(BlockRow { block, tx_ids, size: bytes.len() })
    }

    /// The header of the block, `None` if its row has none.
    pub fn get_header(&self, id: &BlockId) -> Result<Option<tron_proto::BlockHeader>, StoreError> {
        Ok(tron_types::wire::read_header(&self.get_raw(id)?)?)
    }

    /// [`Self::get_row`] without the length.
    pub fn get_with_tx_ids(&self, id: &BlockId) -> Result<(Block, Vec<[u8; 32]>), StoreError> {
        self.get_row(id).map(|row| (row.block, row.tx_ids))
    }

    /// The time of the block and what [`Self::tx_ids_for`] gives for it. The block is
    /// decoded only if its row is not plain enough to be read without.
    pub fn get_time_and_tx_ids(&self, id: &BlockId) -> Result<(i64, Vec<[u8; 32]>), StoreError> {
        let bytes = self.get_raw(id)?;
        if let Some(found) = tron_types::wire::time_and_tx_ids(&bytes) {
            return Ok(found);
        }
        let block = tron_types::wire::read_block(&bytes)?;
        let ids = tx_ids(&block, Some(&bytes));
        Ok((tron_types::wire::block_time(&block), ids))
    }

    /// The stored row bytes, undecoded. For rows written via [`Self::put_raw`]
    /// these are the block's original wire bytes; for legacy [`Self::put`] rows
    /// they are the prost re-encode (still a valid `Block` encoding).
    pub fn get_raw(&self, id: &BlockId) -> Result<Vec<u8>, StoreError> {
        self.backend.get(id.as_bytes())?.ok_or(StoreError::NotFound)
    }

    /// Per-transaction ids for a stored block, in block order — sha256 of each
    /// tx's ORIGINAL `raw_data` span read from the stored row bytes (java
    /// `TransactionCapsule.getRawHash`). Falls back per-tx to the prost
    /// re-encode hash when the row is missing or a span can't be derived; the
    /// two are identical for canonical txs, so the fallback only matters for
    /// legacy re-encoded rows of txs that carried unknown `raw_data` fields
    /// (whose original bytes are unrecoverable). A tx with no `raw_data`
    /// yields the all-zero id.
    ///
    /// `block` must be the decoded form of the stored row (the caller usually
    /// just fetched it via [`Self::get`]).
    pub fn tx_ids_for(&self, id: &BlockId, block: &Block) -> Vec<[u8; 32]> {
        tx_ids(block, self.get_raw(id).ok().as_deref())
    }

    pub fn contains(&self, id: &BlockId) -> Result<bool, StoreError> {
        Ok(self.backend.contains(id.as_bytes())?)
    }

    pub fn delete(&self, id: &BlockId) -> Result<(), StoreError> {
        self.backend.delete(id.as_bytes())?;
        Ok(())
    }

    /// Return up to `limit` consecutive blocks starting at block
    /// number `start_num` (inclusive), in ascending order. Mirrors
    /// java-tron's `BlockStore.getLimitNumber(startNum, limit)`,
    /// which constructs a `BlockId(ZERO_HASH, startNum)` and seeks
    /// forward through the key space.
    ///
    /// Implementation: our `BlockId` byte layout is `[num_be: 8][hash:
    /// 24]`, so byte-lexicographic ordering coincides with numeric
    /// ordering. A forward seek from `[start_num_be || 0u8; 24]`
    /// returns blocks in num order.
    ///
    /// Skips entries that fail to decode as `Block` (matches java-tron
    /// which logs and continues).
    pub fn get_limit_number(&self, start_num: i64, limit: usize) -> Result<Vec<Block>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut start_key = [0u8; 32];
        start_key[..8].copy_from_slice(&start_num.to_be_bytes());
        Ok(self
            .backend
            .scan_from(&start_key, limit)?
            .into_iter()
            .filter_map(|(k, v)| match tron_types::wire::read_block(v.as_slice()) {
                Ok(block) => Some(block),
                Err(e) => {
                    // Log-and-continue (java-tron parity). A row that
                    // won't decode as `Block` is corruption, not "end of
                    // range" — surface it instead of silently dropping it.
                    tracing::error!(
                        store = "block",
                        key = %hex::encode(&k),
                        error = %e,
                        "skipping undecodable Block row in get_limit_number"
                    );
                    None
                }
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as _;
    use crate::backend::MemBackend;

    fn synth_block(num: i64) -> (BlockId, Block) {
        let mut id = [0u8; 32];
        id[..8].copy_from_slice(&num.to_be_bytes());
        // Distinct tail per num so distinct keys.
        id[31] = (num & 0xff) as u8;
        let blk = Block {
            block_header: Some(tron_proto::BlockHeader {
                raw_data: Some(tron_proto::block_header::Raw {
                    number: num,
                    ..Default::default()
                }),
                witness_signature: Vec::new(),
                pq_auth_sig: None,
            }),
            transactions: Vec::new(),
        };
        (BlockId::from_raw(id), blk)
    }

    #[test]
    fn tx_ids_for_uses_stored_wire_bytes_and_falls_back_to_reencode() {
        let backend: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let store = BlockStore::new(backend);

        // A tx whose raw_data carries a trailing unknown varint field
        // (field 20, `a0 01 03`) — dropped by a prost round-trip.
        let raw = tron_proto::transaction::Raw {
            ref_block_bytes: vec![0xab, 0xcd],
            expiration: 1_700_000_000_000,
            ..Default::default()
        };
        let mut raw_bytes = raw.encode_to_vec();
        raw_bytes.extend_from_slice(&[0xa0, 0x01, 0x03]);
        // tx wire: raw_data = field 1, signature = field 2.
        let mut tx_wire = vec![0x0a, raw_bytes.len() as u8];
        tx_wire.extend_from_slice(&raw_bytes);
        tx_wire.extend_from_slice(&[0x12, 65]);
        tx_wire.extend_from_slice(&[0xaa; 65]);
        // block wire: transactions = field 1.
        let mut block_wire = vec![0x0a, tx_wire.len() as u8];
        block_wire.extend_from_slice(&tx_wire);

        let block = Block::decode(block_wire.as_slice()).unwrap();
        let mut idb = [0u8; 32];
        idb[..8].copy_from_slice(&7i64.to_be_bytes());
        let id = BlockId::from_raw(idb);

        // Verbatim row → the wire id (full raw_data span incl. unknown bytes).
        store.put_raw(&id, &block_wire).unwrap();
        let wire_id = tron_crypto::hash::sha256(&raw_bytes);
        assert_eq!(store.tx_ids_for(&id, &block), vec![wire_id]);

        // Re-encoded row (legacy put) → falls back to the re-encode hash.
        store.put(&id, &block).unwrap();
        let reencode_id = tron_crypto::hash::sha256(
            &block.transactions[0].raw_data.as_ref().unwrap().encode_to_vec(),
        );
        assert_ne!(wire_id, reencode_id);
        assert_eq!(store.tx_ids_for(&id, &block), vec![reencode_id]);
    }

    /// The time and the ids read from the row alone are those of the decoded block, and
    /// so is the error, whatever the row looks like.
    #[test]
    fn the_time_and_the_ids_are_those_of_the_decoded_block() {
        use tron_proto::wire::{put_bytes, put_varint};
        use tron_types::wire::{block_time, read_block, time_and_tx_ids};

        let bytes = |number: u32, content: &[u8]| {
            let mut out = Vec::new();
            put_bytes(&mut out, number, content);
            out
        };
        let number = |number: u32, value: u64| {
            let mut out = Vec::new();
            put_varint(&mut out, number, value);
            out
        };
        let contract = |url: &[u8]| {
            let parameter = [bytes(1, url), bytes(2, b"\x0a\x01a")].concat();
            bytes(11, &[number(1, 1), bytes(2, &parameter), number(5, 2)].concat())
        };
        let url = b"type.googleapis.com/protocol.TransferContract";
        let signed = [
            bytes(1, &[0xab, 0xcd]),
            number(8, 1_700_000_060_000),
            bytes(9, &[bytes(1, &bytes(1, b"name")), bytes(2, b"owner")].concat()),
            contract(url),
            number(14, 1_700_000_000_000),
        ]
        .concat();
        let result = [
            number(1, 5),
            number(3, 1),
            bytes(14, "1000001".as_bytes()),
            bytes(26, &[bytes(1, b"maker"), number(3, 7)].concat()),
            bytes(28, &[bytes(1, b"ENERGY"), number(2, 9)].concat()),
        ]
        .concat();
        let tx = |raw: &[u8]| bytes(1, &[bytes(1, raw), bytes(2, &[0xaa; 65]), bytes(5, &result)].concat());
        let header_raw = [number(1, 1_700_000_003_000), bytes(2, &[1; 32]), bytes(3, &[2; 32]), number(7, 7), number(10, 34)].concat();
        let header = bytes(2, &[bytes(1, &header_raw), bytes(2, &[0xbb; 65])].concat());
        let row = |transactions: &[u8]| [transactions, &header[..]].concat();
        let with_time = |time: &[u8]| bytes(2, &bytes(1, time));
        let usual = row(&[tx(&signed), tx(&number(14, 6))].concat());
        let odd_raw = row(&tx(&[&signed[..], &number(20, 3)].concat()));
        let odd_header = [tx(&signed), with_time(&[&header_raw[..], &number(20, 3)].concat())].concat();
        let written_again = |row: &[u8]| read_block(row).unwrap().encode_to_vec();

        // Whether the row is read without decoding the block, and whether it can be read.
        let rows: Vec<(&str, Vec<u8>, bool, bool)> = vec![
            ("as it came", usual.clone(), true, true),
            ("encoded again", written_again(&usual), true, true),
            ("nothing at all", Vec::new(), true, true),
            ("no transactions", header.clone(), true, true),
            ("a transaction without raw_data", row(&[bytes(1, &bytes(2, &[0xaa; 65])), tx(&signed)].concat()), true, true),
            ("an empty transaction", row(&bytes(1, b"")), true, true),
            ("an empty raw_data", row(&tx(b"")), true, true),
            ("no header", tx(&signed), true, true),
            ("a header without raw_data", [tx(&signed), bytes(2, &bytes(2, &[0xbb; 65]))].concat(), true, true),
            ("a header without a time", with_time(&number(7, 7)), true, true),
            ("the header first", [&header[..], &tx(&signed)].concat(), true, true),
            ("a default written out", row(&tx(&number(14, 0))), true, true),
            ("a time given twice", with_time(&[number(1, 5), number(1, 6)].concat()), true, true),
            ("a time below zero", with_time(&number(1, u64::MAX)), true, true),
            ("a time prost refuses and java takes", with_time(b"\x08\x85\x80\x80\x80\x80\x80\x80\x80\x80\x7e"), true, true),
            ("a time of eleven bytes", with_time(b"\x08\x85\x80\x80\x80\x80\x80\x80\x80\x80\x80\x01"), false, false),
            ("an unknown field in raw_data", odd_raw.clone(), false, true),
            ("the same encoded again", written_again(&odd_raw), true, true),
            ("field 10 of a transaction", row(&bytes(1, &[bytes(1, &signed), bytes(10, b"")].concat())), false, true),
            ("an unknown field in the header", odd_header.clone(), false, true),
            ("the same encoded again, kept in a field of ours", written_again(&odd_header), false, true),
            ("an unknown field in the block", [&usual[..], &number(9, 1)].concat(), false, true),
            ("a group", [&usual[..], b"\x4b\x08\x01\x4c"].concat(), false, true),
            ("a number where bytes should be", row(&tx(&number(1, 5))), false, true),
            ("bytes where the time should be", with_time(&bytes(1, b"abc")), false, true),
            ("raw_data given twice", row(&bytes(1, &[bytes(1, &signed), bytes(1, &number(18, 5))].concat())), false, true),
            ("two headers", [&usual[..], &with_time(&number(7, 8))].concat(), false, true),
            ("a header with raw_data twice", bytes(2, &[bytes(1, &header_raw), bytes(1, &number(1, 5))].concat()), false, true),
            ("a string that is no UTF-8", row(&tx(&contract(b"\xff\xfe"))), false, false),
            ("a contract cut short", row(&tx(&bytes(11, b"\x12\x05\x0a"))), false, false),
            ("the field number zero", [&usual[..], b"\x00\x00"].concat(), false, false),
            ("a row cut short", usual[..usual.len() - 1].to_vec(), false, false),
        ];

        let store = BlockStore::new(Arc::new(MemBackend::new()));
        let (id, _) = synth_block(7);
        let both = |row: &[u8]| {
            store.put_raw(&id, row).unwrap();
            let header = store.get(&id).map(|block| block.block_header).map_err(|e| e.to_string());
            assert_eq!(store.get_header(&id).map_err(|e| e.to_string()), header, "{}", hex::encode(row));
            let decoded = store.get_with_tx_ids(&id).map(|(block, ids)| (block_time(&block), ids));
            (store.get_time_and_tx_ids(&id).map_err(|e| e.to_string()), decoded.map_err(|e| e.to_string()))
        };
        for (what, row, without_decoding, readable) in &rows {
            let (found, decoded) = both(row);
            assert_eq!(found, decoded, "{what}");
            assert_eq!(decoded.is_ok(), *readable, "{what}: {decoded:?}");
            assert_eq!(time_and_tx_ids(row).is_some(), *without_decoding, "{what}: without decoding");
        }

        // Every bit turned round, and every length.
        let mut refused = 0;
        let mut compare = |what: &str, at: usize, row: &[u8]| {
            let (found, decoded) = both(row);
            assert_eq!(found, decoded, "{what} {at}");
            refused += usize::from(decoded.is_err());
        };
        for row in [&usual, &odd_raw] {
            for bit in 0..row.len() * 8 {
                let mut turned = row.clone();
                turned[bit / 8] ^= 1 << (bit % 8);
                compare("bit", bit, &turned);
            }
            for len in 0..row.len() {
                compare("length", len, &row[..len]);
            }
        }
        assert!(refused > 0);
    }

    #[test]
    fn get_limit_number_returns_consecutive_blocks() {
        let backend: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let store = BlockStore::new(backend);
        for n in 5..15 {
            let (id, blk) = synth_block(n);
            store.put(&id, &blk).unwrap();
        }
        let got = store.get_limit_number(7, 4).unwrap();
        let nums: Vec<i64> = got
            .iter()
            .map(|b| b.block_header.as_ref().unwrap().raw_data.as_ref().unwrap().number)
            .collect();
        assert_eq!(nums, vec![7, 8, 9, 10]);
    }

    #[test]
    fn get_limit_number_zero_limit_returns_empty() {
        let backend: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let store = BlockStore::new(backend);
        let (id, blk) = synth_block(1);
        store.put(&id, &blk).unwrap();
        assert!(store.get_limit_number(1, 0).unwrap().is_empty());
    }

    #[test]
    fn get_limit_number_past_end_returns_partial() {
        let backend: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let store = BlockStore::new(backend);
        for n in [3, 4, 5] {
            let (id, blk) = synth_block(n);
            store.put(&id, &blk).unwrap();
        }
        // Ask for 10 starting at 4 — only 2 exist.
        let got = store.get_limit_number(4, 10).unwrap();
        assert_eq!(got.len(), 2);
    }
}

//! JSON-RPC method implementations.
//!
//! Each method is a free function taking `(params: &Value, state:
//! &RpcState) -> Result<Value, RpcError>`. They're registered into a
//! single dispatch table in [`crate::server`].

use std::sync::Arc;

use prost::Message as _;
use serde_json::{json, Value};
use tron_chainbase::BlockRow;
use tron_crypto::address::{Address, ADDRESS_LENGTH};
use tron_crypto::hash::keccak256;
use tron_types::wire::block_time;

use crate::java_json::{
    int64, print, print_account, print_block, print_transaction, print_transaction_info, print_transaction_of,
};
use crate::state::RpcState;

/// JSON-RPC 2.0 error per the spec. `data` carries the optional member the spec
/// allows; for EVM reverts it is the `0x`-prefixed return data, which is where
/// ethers/web3 look to decode the revert reason (NOT the message).
#[derive(Debug, Clone)]
pub struct RpcError {
    pub code: i32,
    pub message: String,
    pub data: Option<String>,
}

/// The code of a server's error, which may be another one in a moment.
const ASK_AGAIN: i32 = -32000;

/// What was asked for cannot be read.
pub(crate) const INVALID_PARAMS: i32 = -32602;

impl RpcError {
    pub fn parse_error(msg: impl Into<String>) -> Self {
        Self { code: -32700, message: msg.into(), data: None }
    }
    pub fn invalid_params(msg: impl Into<String>) -> Self {
        Self { code: INVALID_PARAMS, message: msg.into(), data: None }
    }
    /// A method that is known and not to be had here.
    pub fn method_not_found(name: &str) -> Self {
        let message = format!("the method {name} does not exist/is not available");
        Self { code: -32601, message, data: None }
    }
    pub fn unknown_method() -> Self {
        Self { code: -32601, message: "method not found".to_owned(), data: None }
    }
    pub fn internal(msg: impl Into<String>) -> Self {
        Self { code: -32603, message: msg.into(), data: None }
    }
    /// JSON-RPC "invalid request" (`-32600`). Used by gated methods
    /// when the surrounding config disables the operation, and for a contract
    /// the chain would refuse, as java does over JSON-RPC.
    pub fn invalid_request(msg: impl Into<String>) -> Self {
        Self { code: -32600, message: msg.into(), data: None }
    }
    /// JSON-RPC server-defined error (`-32000`): an execution-level failure that
    /// is not a revert — out-of-energy, a VM halt, a timeout. Distinct from
    /// `-32603` "internal error", which the spec reserves for a node-side bug,
    /// and from `3` (revert). Matches geth's use of `-32000` for these.
    pub fn server_error(msg: impl Into<String>) -> Self {
        Self { code: ASK_AGAIN, message: msg.into(), data: None }
    }
    /// EVM execution revert (`eth_call`/`eth_estimateGas` convention): code `3`,
    /// the raw revert return data in `data` as `0x…`, and — when the data is a
    /// Solidity `Error(string)` — the decoded reason appended to the message, so
    /// both reason-aware and raw-data-decoding clients work.
    pub fn revert(return_data: &[u8]) -> Self {
        let reason = decode_revert_reason(return_data).filter(|reason| !reason.is_empty());
        let message = match reason {
            Some(reason) => format!("REVERT opcode executed: {reason}"),
            None => "REVERT opcode executed".to_string(),
        };
        Self { code: 3, message, data: Some(format!("0x{}", hex::encode(return_data))) }
    }

    /// Render the JSON-RPC `error` member: `{code, message}` plus the optional
    /// `data` when present. Shared by the HTTP and WebSocket response paths so
    /// both surface revert data identically.
    pub fn to_error_object(&self) -> Value {
        let mut o = json!({ "code": self.code, "message": self.message });
        if let Some(data) = &self.data {
            o["data"] = json!(data);
        }
        o
    }
}

/// Decode a Solidity `Error(string)` revert payload: selector `0x08c379a0`,
/// then ABI head (offset) + length + UTF-8 bytes. Returns `None` for empty
/// reverts, custom errors, `Panic(uint256)`, or malformed data.
fn decode_revert_reason(data: &[u8]) -> Option<String> {
    const ERROR_SELECTOR: [u8; 4] = [0x08, 0xc3, 0x79, 0xa0];
    if data.len() < 4 + 32 + 32 || data[..4] != ERROR_SELECTOR {
        return None;
    }
    // String length lives in the second 32-byte word (after the offset word).
    // Lengths beyond a few KB are implausible for a revert string; bound it.
    let len_word = &data[36..68];
    if len_word[..28].iter().any(|&b| b != 0) {
        return None;
    }
    let len = u32::from_be_bytes(len_word[28..32].try_into().ok()?) as usize;
    let start: usize = 4 + 32 + 32;
    let bytes = data.get(start..start.checked_add(len)?)?;
    String::from_utf8(bytes.to_vec()).ok()
}

impl From<tron_chainbase::StoreError> for RpcError {
    fn from(e: tron_chainbase::StoreError) -> Self {
        Self::internal(format!("store error: {e}"))
    }
}

impl From<tron_index::IndexError> for RpcError {
    fn from(e: tron_index::IndexError) -> Self {
        use tron_index::IndexError as E;
        match e {
            E::OutOfCoverage { .. } | E::NoCoverage => Self::invalid_params(e.to_string()),
            E::Overtaken | E::NotOfTheChain => Self::server_error(e.to_string()),
            e => Self::internal(format!("archive read: {e}")),
        }
    }
}

impl From<tron_chainbase::KvError> for RpcError {
    fn from(e: tron_chainbase::KvError) -> Self {
        Self::internal(format!("kv backend error: {e}"))
    }
}

// =============================================================================
// Helpers — hex encoding the Ethereum way (lowercase, `0x`-prefixed, minimal).
// =============================================================================

/// `0x...` with no leading zeros (`0x` for zero). Eth wallets are strict
/// about this — `0x00` is invalid where `0x0` is valid.
pub fn hex_u64(n: u64) -> String {
    format!("0x{n:x}")
}

pub fn hex_i64(n: i64) -> String {
    if n < 0 {
        format!("-0x{:x}", -(n + 1) as u64 + 1)
    } else {
        hex_u64(n as u64)
    }
}

/// `0x` + bytes. Always fixed-width (no leading-zero trim) — for
/// addresses, block hashes, transaction hashes.
pub fn hex_bytes(b: &[u8]) -> String {
    format!("0x{}", hex::encode(b))
}

/// Parse a quantity (`"0x1a"` etc.). Reject if it doesn't start with `0x`.
pub fn parse_hex_quantity(s: &str) -> Result<u64, RpcError> {
    let stripped = s
        .strip_prefix("0x")
        .ok_or_else(|| RpcError::invalid_params("quantity must start with 0x"))?;
    u64::from_str_radix(stripped, 16)
        .map_err(|e| RpcError::invalid_params(format!("invalid hex quantity: {e}")))
}

/// A parameter that is a string.
fn text(p: &Value, idx: usize) -> Option<&str> {
    p.get(idx).and_then(Value::as_str)
}

/// The hash a parameter gives.
fn hash_param(p: &Value, idx: usize) -> Result<[u8; 32], RpcError> {
    parse_hash(text(p, idx).unwrap_or_default())
}

/// Whether a block is asked for with its transactions.
fn full_transactions(p: &Value) -> Result<bool, RpcError> {
    let full = p.get(1).and_then(Value::as_bool);
    full.ok_or_else(|| RpcError::invalid_params("invalid params"))
}

/// The place of a transaction in its block: `0x` and up to 32 bits (java
/// `JsonRpcApiUtil.parseTxIndex`).
fn transaction_index(p: &Value) -> Result<usize, RpcError> {
    text(p, 1)
        .filter(|text| text.len() <= 10)
        .and_then(|text| i32::from_str_radix(text.strip_prefix("0x")?, 16).ok())
        // A negative one is no error in java-tron. It is the place of nothing.
        .map(|index| usize::try_from(index).unwrap_or(usize::MAX))
        .ok_or_else(|| RpcError::invalid_params("invalid index value"))
}

/// A block's number: hexadecimal with `0x` or decimal (java
/// `JsonRpcApiUtil.parseBlockNumber`).
fn parse_block_number(s: &str) -> Result<i64, RpcError> {
    let (digits, radix) = match s.strip_prefix("0x") {
        Some(hex) => (hex, 16),
        None => (s, 10),
    };
    // Twenty characters hold any number of 64 bits.
    Some(digits)
        .filter(|_| s.len() <= 20)
        .and_then(|digits| i128::from_str_radix(digits, radix).ok())
        .and_then(|n| i64::try_from(n).ok())
        .filter(|n| *n >= 0)
        .ok_or_else(|| RpcError::invalid_params("invalid block number"))
}

/// The block a tag names; `None` if the text is no tag (java
/// `JsonRpcApiUtil.parseBlockTag`). java knows neither `pending` nor `safe`.
fn block_of_tag(s: &str, state: &RpcState) -> Option<Result<i64, RpcError>> {
    Some(match s.to_ascii_lowercase().as_str() {
        "latest" => head_number(state),
        "earliest" => earliest_block(state),
        "finalized" => final_head(state),
        "pending" => Err(RpcError::invalid_params("TAG pending not supported")),
        "safe" => Err(RpcError::invalid_params("TAG safe not supported")),
        _ => return None,
    })
}

/// The block a parameter names by its number or by a tag.
fn block_param(p: &Value, idx: usize, s: &RpcState) -> Result<i64, RpcError> {
    let text = text(p, idx).unwrap_or_default();
    block_of_tag(text, s).unwrap_or_else(|| parse_block_number(text))
}

/// What a store has, `None` for what is not there. A row that cannot be read is an
/// error and is never taken for one that has been deleted.
fn there<T>(found: Result<T, tron_chainbase::StoreError>) -> Result<Option<T>, RpcError> {
    match found {
        Ok(found) => Ok(Some(found)),
        Err(tron_chainbase::StoreError::NotFound) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// The block of a number, if the node has it.
pub(crate) fn block_at(num: i64, s: &RpcState) -> Result<Option<(tron_types::BlockId, BlockRow)>, RpcError> {
    let Some(id) = there(s.block_index.get(num))? else { return Ok(None) };
    Ok(there(s.blocks.get_row(&id))?.map(|row| (id, row)))
}

/// The error of java-tron for a block that is not kept any more.
fn pruned() -> RpcError {
    let message = "Pruned history unavailable".to_owned();
    RpcError { code: 4444, message, data: None }
}

/// [`block_at`] for the methods that take a number. Below the last block all have
/// been there, so one that is missing has been deleted. The genesis block is no
/// part of the history (java `TronJsonRpcImpl.getBlockBySelector`).
fn kept_block(
    num: i64,
    s: &RpcState,
) -> Result<Option<(tron_types::BlockId, tron_proto::Block)>, RpcError> {
    let found = block_at(num, s)?;
    let head = head_number(s)?;
    if found.is_none() && (1..head).contains(&num) {
        return Err(pruned());
    }
    Ok(found.map(|(id, row)| (id, row.block)))
}

/// The height of the last block, 0 of a chain without any.
fn head_number(s: &RpcState) -> Result<i64, RpcError> {
    Ok(s.dyn_props.try_latest_block_header_number()?.unwrap_or(0))
}

/// The height of the last final block, 0 without any.
fn final_number(s: &RpcState) -> Result<i64, RpcError> {
    Ok(s.dyn_props.try_latest_solidified_block_num()?.unwrap_or(0))
}

/// Whether the chain has this block, and not another one of its height.
fn in_chain(id: &tron_types::BlockId, s: &RpcState) -> Result<bool, RpcError> {
    Ok(there(s.block_index.get(id.num() as i64))? == Some(*id))
}

/// The results kept for a height. Old databases have them by transaction: these are
/// those of the block with the transactions `tx_ids` only if none is missing, for
/// the place of a result is that of its transaction. And only of a final block: they
/// do not say which block they are of, and the block of another height may still
/// change. What was read for the transaction that was `asked` for is not read again.
fn kept_results(
    num: i64,
    tx_ids: &[[u8; 32]],
    asked: Option<&Asked<'_>>,
    s: &RpcState,
) -> Result<Option<Vec<tron_proto::TransactionInfo>>, RpcError> {
    if let Some(store) = &s.transaction_ret {
        if let Some(ret) = store.get(num)? {
            if let Some(asked) = asked {
                asked.by_block.set(true);
            }
            return Ok(Some(ret.transactioninfo));
        }
    }
    let Some(history) = &s.tx_history else { return Ok(None) };
    let last = asked.and_then(|asked| asked.last);
    if num > last.map_or_else(|| final_number(s), Ok)? {
        return Ok(None);
    }
    let mut infos = Vec::with_capacity(tx_ids.len());
    for tx_id in tx_ids {
        let info = match asked.filter(|asked| asked.id == tx_id) {
            Some(asked) => asked.receipt(s)?.cloned(),
            None => history.get(tx_id)?,
        };
        let Some(info) = info else { return Ok(None) };
        infos.push(info);
    }
    Ok(Some(infos))
}

/// What the transactions of one block did, or why that cannot be told.
pub(crate) enum Results {
    /// One for every transaction, in their order.
    Kept(Vec<tron_proto::TransactionInfo>),
    /// So many for a block that has another number of transactions. None for the last
    /// block: its results are written a moment after it.
    Mismatch(usize),
    /// The block has left the chain or never was in it. Results are kept of the
    /// blocks of the chain alone.
    OtherBranch,
    /// Deleted, or never kept.
    Gone,
}

impl Results {
    /// Nothing for a block of which they are not known.
    fn known(self) -> Vec<tron_proto::TransactionInfo> {
        match self {
            Self::Kept(infos) => infos,
            _ => Vec::new(),
        }
    }

    /// Those of a block with so many transactions.
    fn required(self, transactions: usize) -> Result<Vec<tron_proto::TransactionInfo>, RpcError> {
        match self {
            Self::Kept(infos) => Ok(infos),
            Self::Mismatch(found) => Err(RpcError::server_error(format!(
                "TransactionList size mismatch: block has {transactions} transactions, \
                 but transactionInfoList has {found}"
            ))),
            Self::OtherBranch | Self::Gone => Err(pruned()),
        }
    }
}

/// The results of this very block. They are kept by height, and whoever applies
/// blocks takes those of another block away before the index names a new one: what
/// is read between two looks at the index that both find the block is of that block, if
/// no height has changed its block meanwhile ([`crate::FilterRegistry::branch`]).
/// Results a node that was stopped has left behind are known by the transactions and
/// the time of their block.
fn results_of(id: &tron_types::BlockId, row: &BlockRow, s: &RpcState) -> Result<Results, RpcError> {
    results_by(id, block_time(&row.block), &row.tx_ids, s)
}

/// [`results_of`] a block with this time and these transactions.
fn results_by(id: &tron_types::BlockId, time: i64, tx_ids: &[[u8; 32]], s: &RpcState) -> Result<Results, RpcError> {
    on_one_branch(s, || results_now(id, time, tx_ids, s))
}

/// What `read` finds while no height changes its block. It has to ask itself whatever it
/// relies on: of what was asked before, nothing may be so any more when it is called again.
fn on_one_branch<T>(s: &RpcState, read: impl Fn() -> Result<T, RpcError>) -> Result<T, RpcError> {
    for _ in 0..BRANCH_READS {
        let branch = s.filters.branch();
        let found = read()?;
        if s.filters.branch() == branch {
            return Ok(found);
        }
    }
    Err(branch_changing())
}

/// [`results_of`] a block that is known by its id alone.
pub(crate) fn results_of_id(id: &tron_types::BlockId, s: &RpcState) -> Result<Results, RpcError> {
    if let Some((time, tx_ids)) = there(s.blocks.get_time_and_tx_ids(id))? {
        return results_by(id, time, &tx_ids, s);
    }
    on_one_branch(s, || {
        if !in_chain(id, s)? {
            return Ok(Results::OtherBranch);
        }
        Ok(infos_alone(id.num() as i64, s)?.map_or(Results::Gone, Results::Kept))
    })
}

/// The block of an id, also of one that was replaced, and the ids of its transactions.
pub(crate) fn block_of_id(id: &tron_types::BlockId, s: &RpcState) -> Result<Option<BlockRow>, RpcError> {
    there(s.blocks.get_row(id))
}

fn results_now(id: &tron_types::BlockId, time: i64, tx_ids: &[[u8; 32]], s: &RpcState) -> Result<Results, RpcError> {
    let num = id.num() as i64;
    // Read before the results: those of all blocks below it have been written.
    let head = head_number(s)?;
    if !in_chain(id, s)? {
        return Ok(Results::OtherBranch);
    }
    Ok(match proven_results(id, time, tx_ids, None, s)? {
        // A node that keeps results has those of the block before.
        Results::Gone if num >= head && has_results(num - 1, s)? => Results::Mismatch(0),
        results => results,
    })
}

/// [`results_now`] of a block that the index has just named, for whoever does not ask why there
/// are none: [`Results::Gone`] also where they are still to be written. `asked`: see
/// [`kept_results`].
fn proven_results(
    id: &tron_types::BlockId,
    time: i64,
    tx_ids: &[[u8; 32]],
    asked: Option<&Asked<'_>>,
    s: &RpcState,
) -> Result<Results, RpcError> {
    let num = id.num() as i64;
    let infos = kept_results(num, tx_ids, asked, s)?;
    if !in_chain(id, s)? {
        return Ok(Results::OtherBranch);
    }
    let of_block = |infos: &[tron_proto::TransactionInfo]| {
        infos.len() == tx_ids.len()
            && infos.iter().zip(tx_ids).all(|(info, tx_id)| tron_chainbase::is_result_of(info, num, time, tx_id))
    };
    Ok(match infos {
        _ if tx_ids.is_empty() => Results::Kept(Vec::new()),
        Some(infos) if of_block(&infos) => Results::Kept(infos),
        Some(infos) if infos.len() != tx_ids.len() => Results::Mismatch(infos.len()),
        _ => Results::Gone,
    })
}

/// Whether anything is kept of what the transactions of a height did.
fn has_results(num: i64, s: &RpcState) -> Result<bool, RpcError> {
    if let Some(store) = &s.transaction_ret {
        if store.get(num)?.is_some() {
            return Ok(true);
        }
    }
    let Some(history) = &s.tx_history else { return Ok(false) };
    let Some((_, row)) = block_at(num, s)? else { return Ok(false) };
    for tx_id in &row.tx_ids {
        if history.get(tx_id)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// How often an answer is begun anew when the chain changes its branch meanwhile.
pub(crate) const BRANCH_READS: usize = 4;

fn branch_changing() -> RpcError {
    RpcError::server_error("the chain is changing its branch, ask again")
}

type BlockAndResults = (tron_types::BlockId, BlockRow, Results);

/// The block the chain has at a height, with the results of that very block.
fn chain_block(num: i64, s: &RpcState) -> Result<Option<BlockAndResults>, RpcError> {
    chain_row(num, s, |id| s.blocks.get_row(id), |row| (block_time(&row.block), &row.tx_ids[..]))
}

/// The block the chain has at a height, as `read` gives it.
fn row_at<R>(
    num: i64,
    s: &RpcState,
    read: impl Fn(&tron_types::BlockId) -> Result<R, tron_chainbase::StoreError>,
) -> Result<Option<(tron_types::BlockId, R)>, RpcError> {
    let Some(id) = there(s.block_index.get(num))? else { return Ok(None) };
    Ok(there(read(&id))?.map(|row| (id, row)))
}

/// The block the chain has at a height, as `read` gives it, and its results. `marks`: the
/// time and the transactions they are known by.
fn chain_row<R>(
    num: i64,
    s: &RpcState,
    read: impl Fn(&tron_types::BlockId) -> Result<R, tron_chainbase::StoreError>,
    marks: impl Fn(&R) -> (i64, &[[u8; 32]]),
) -> Result<Option<(tron_types::BlockId, R, Results)>, RpcError> {
    for _ in 0..BRANCH_READS {
        let Some((id, row)) = row_at(num, s, &read)? else { return Ok(None) };
        let (time, tx_ids) = marks(&row);
        match results_by(&id, time, tx_ids, s)? {
            Results::OtherBranch => {}
            results => return Ok(Some((id, row, results))),
        }
    }
    Err(branch_changing())
}

/// [`chain_block`] for the methods that take a number, as [`kept_block`].
fn kept_chain_block(num: i64, s: &RpcState) -> Result<Option<BlockAndResults>, RpcError> {
    kept_or_pruned(num, chain_block(num, s)?, s)
}

/// What was found of a height, an error if it has been deleted.
fn kept_or_pruned<T>(num: i64, found: Option<T>, s: &RpcState) -> Result<Option<T>, RpcError> {
    if found.is_none() && (1..head_number(s)?).contains(&num) {
        return Err(pruned());
    }
    Ok(found)
}

/// The lowest block the node can tell all about; the genesis block if nothing
/// has been deleted (java `JsonRpcApiUtil.resolveEarliestBlockNum`).
fn earliest_block(s: &RpcState) -> Result<i64, RpcError> {
    let head = head_number(s)?;
    let has_block = |num: i64| -> Result<bool, RpcError> { Ok(block_at(num, s)?.is_some()) };
    if head < 1 || has_block(1)? {
        return Ok(0);
    }
    // What is kept is one piece up to the last block. To look for the first row of
    // the store would mean to walk over all that have been deleted.
    let lowest = |kept: &dyn Fn(i64) -> Result<bool, RpcError>| -> Result<i64, RpcError> {
        let (mut low, mut high) = (1, head);
        while low < high {
            let middle = low + (high - low) / 2;
            if kept(middle)? {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        Ok(low)
    };
    if has_results(head, s)? {
        lowest(&|num| has_results(num, s))
    } else {
        lowest(&has_block)
    }
}

/// State is there for the last block only. A read that names another one is
/// refused, for its answer would be of a block that was not asked for (java
/// `TronJsonRpcImpl.requireLatestBlockTag`).
fn require_latest_block(p: &Value, idx: usize) -> Result<(), RpcError> {
    let text = text(p, idx).unwrap_or_default();
    Err(RpcError::invalid_params(match text.to_ascii_lowercase().as_str() {
        "latest" => return Ok(()),
        "earliest" | "pending" | "finalized" | "safe" => {
            "TAG [earliest | pending | finalized | safe] not supported"
        }
        _ => {
            parse_block_number(text)?;
            "QUANTITY not supported, just support TAG as latest"
        }
    }))
}

/// The block of a call, which may be an object as well. As in java-tron the
/// block an object names has only to exist: the call runs on the last one.
fn require_call_block(p: &Value, idx: usize, s: &RpcState) -> Result<(), RpcError> {
    const NO_BLOCK: &str = "invalid json request";
    let block = match p.get(idx) {
        Some(Value::String(_)) => return require_latest_block(p, idx),
        Some(Value::Object(block)) => block,
        _ => return Err(RpcError::invalid_request(NO_BLOCK)),
    };
    let text = |v: &Value| match v {
        Value::String(text) => Ok(text.clone()),
        Value::Null => Ok(String::new()),
        _ => Err(RpcError::invalid_params(NO_BLOCK)),
    };
    if let Some(num) = block.get("blockNumber") {
        if block_at(parse_block_number(&text(num)?)?, s)?.is_none() {
            return Err(RpcError::server_error("header not found"));
        }
    } else if let Some(hash) = block.get("blockHash") {
        let id = tron_types::BlockId::from_raw(parse_hash(&text(hash)?)?);
        if there(s.blocks.get(&id))?.is_none() {
            return Err(RpcError::server_error("header for hash not found"));
        }
    } else {
        return Err(RpcError::invalid_request(NO_BLOCK));
    }
    Ok(())
}

/// A hash of 32 bytes, with `0x` or without (java `JsonRpcApiUtil.hashToByteArray`).
fn parse_hash(s: &str) -> Result<[u8; 32], RpcError> {
    let mut hash = [0u8; 32];
    hex::decode_to_slice(s.strip_prefix("0x").unwrap_or(s), &mut hash)
        .map_err(|_| RpcError::invalid_params("invalid hash value"))?;
    Ok(hash)
}

/// java's words for text that is not hexadecimal.
const NOT_HEX: &str = "exception decoding Hex string: invalid characters encountered in Hex string";

/// An address (java `JsonRpcApiUtil.addressCompatibleToByteArray`). The form
/// `T…` is taken as well, which java-tron refuses here.
fn address_of(text: Option<&str>) -> Result<Address, RpcError> {
    let invalid = || RpcError::invalid_params("invalid address");
    let text = text.filter(|text| text.len() <= 44).ok_or_else(invalid)?;
    if !text.starts_with('T') && loose_hex(text).is_none() {
        return Err(RpcError::invalid_params(NOT_HEX));
    }
    parse_eth_address(text).map_err(|_| invalid())
}

/// Bytes in hex, with `0x` or without, also an odd number of digits (java
/// `ByteArray.fromHexString`).
fn loose_hex(text: &str) -> Option<Vec<u8>> {
    let digits = text.strip_prefix("0x").unwrap_or(text);
    if digits.len() % 2 == 0 {
        hex::decode(digits).ok()
    } else {
        hex::decode(format!("0{digits}")).ok()
    }
}

/// Parse hex bytes. Accepts `"0xabcd"` and produces `[0xab, 0xcd]`.
pub fn parse_hex_bytes(s: &str) -> Result<Vec<u8>, RpcError> {
    let stripped = s
        .strip_prefix("0x")
        .ok_or_else(|| RpcError::invalid_params("hex string must start with 0x"))?;
    hex::decode(stripped).map_err(|e| RpcError::invalid_params(format!("bad hex: {e}")))
}

/// Parse an Ethereum-style 0x-prefixed 20-byte address. **TRON address
/// note**: TRON addresses are 21 bytes (0x41 prefix + 20-byte hash).
/// The Ethereum-compat layer accepts the 20-byte form (post-prefix
/// bytes) and prepends `0x41` automatically.
pub fn parse_eth_address(s: &str) -> Result<Address, RpcError> {
    // Accept every form a caller might send: base58check (`T…`, the TRON wallet
    // form), bare TRON hex (`41…` or a 20-byte body), and eth-style `0x…` hex.
    // The eth JSON-RPC layer only ever sends `0x…`; TRON REST clients send
    // `T…`/`41…`. All normalise to the same 21-byte `0x41`-prefixed address.
    if s.starts_with('T') {
        return tron_crypto::base58check::decode_address(s)
            .map_err(|e| RpcError::invalid_params(format!("bad base58 address: {e:?}")));
    }
    let bytes = hex::decode(s.strip_prefix("0x").unwrap_or(s))
        .map_err(|e| RpcError::invalid_params(format!("bad address hex: {e}")))?;
    let mut buf = [0u8; ADDRESS_LENGTH];
    buf[0] = 0x41;
    match bytes.len() {
        20 => buf[1..].copy_from_slice(&bytes),
        21 if bytes[0] == 0x41 => buf.copy_from_slice(&bytes),
        n => {
            return Err(RpcError::invalid_params(format!(
                "expected 20- or 21-byte address (got {n} bytes)"
            )))
        }
    }
    Ok(Address::from_raw(buf))
}

/// Render an address byte string in the eth-namespace `0x…`-hex form,
/// dropping the leading `0x41` TRON prefix when present. Mirrors java's
/// `ByteArray.toJsonHexAddress` (`ByteArray.java:121`): an empty input
/// yields JSON `null` (the field is then omitted / null), and a 21-byte
/// `41…` address is emitted as its bare 20-byte body.
fn json_hex_address(bytes: &[u8]) -> Value {
    if bytes.is_empty() {
        return Value::Null;
    }
    if bytes.len() == ADDRESS_LENGTH && bytes[0] == 0x41 {
        Value::String(hex_bytes(&bytes[1..]))
    } else {
        Value::String(hex_bytes(bytes))
    }
}

/// Resolve the ENERGY_FEE (sun per energy unit) in effect at `timestamp_ms`,
/// mirroring java's `Wallet.getEnergyFee(timestamp)` (`Wallet.java:4433`)
/// which walks `ENERGY_PRICE_HISTORY` ("t0:p0,t1:p1,…", strictly increasing
/// `t`) from the newest entry and returns the first price whose checkpoint
/// time is `< timestamp`. Falls back to the live `ENERGY_FEE` when no entry
/// applies (`parseEnergyFee` returned -1). Matches
/// `JsonRpcApiUtil.parseEnergyFee` (`JsonRpcApiUtil.java:503`).
fn energy_fee_at(s: &RpcState, timestamp_ms: i64) -> i64 {
    let history = s.dyn_props.energy_price_history();
    for entry in history.split(',').rev() {
        let mut parts = entry.split(':');
        let (Some(time_str), Some(price_str)) = (parts.next(), parts.next()) else {
            continue;
        };
        let (Ok(time), Ok(price)) = (time_str.parse::<i64>(), price_str.parse::<i64>()) else {
            continue;
        };
        if timestamp_ms > time {
            return price;
        }
    }
    s.dyn_props.get_long(b"ENERGY_FEE").unwrap_or(210)
}

// =============================================================================
// web3_*
// =============================================================================

pub fn web3_client_version(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Ok(json!(tron_types::CODE_VERSION))
}

pub fn web3_sha3(p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    let bytes = loose_hex(text(p, 0).unwrap_or_default())
        .ok_or_else(|| RpcError::invalid_params("invalid input value"))?;
    Ok(json!(hex_bytes(&keccak256(&bytes))))
}

// =============================================================================
// net_*
// =============================================================================

/// `net_version` — the same as `eth_chainId`, in hex as well. Ethereum gives a
/// decimal number here, java-tron does not.
pub fn net_version(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    eth_chain_id(p, s)
}

/// Connections this node opened, and those opened to it.
fn connections(s: &RpcState) -> (i64, i64) {
    s.metrics.as_ref().map_or((0, 0), |m| (m.active_peers(), m.p2p_inbound_peers()))
}

/// `net_listening` — java-tron says yes when it has opened a connection itself.
pub fn net_listening(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(json!(connections(s).0 >= 1))
}

/// `net_peerCount`
pub fn net_peer_count(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let (opened, taken) = connections(s);
    Ok(json!(hex_i64(opened + taken)))
}

// =============================================================================
// eth_*
// =============================================================================

pub fn eth_chain_id(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(json!(hex_u64(s.chain_id)))
}

/// `eth_protocolVersion` — the version of the last block.
pub fn eth_protocol_version(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let head = head_number(s)?;
    let header = block_at(head, s)?.and_then(|(_, row)| row.block.block_header?.raw_data);
    Ok(json!(hex_i64(header.map_or(0, |raw| raw.version.into()))))
}

pub fn eth_block_number(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(json!(hex_i64(head_number(s)?)))
}

pub fn eth_gas_price(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    // ENERGY_FEE — sun per energy unit. Defaults to mainnet's current
    // ~210 sun if unset.
    let fee = s.dyn_props.get_long(b"ENERGY_FEE").unwrap_or(210);
    Ok(json!(hex_i64(fee)))
}

pub fn eth_get_balance(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    require_latest_block(p, 1)?;
    let addr = address_of(text(p, 0))?;
    let balance = s
        .accounts
        .get(&addr)
        .map_err(|e| RpcError::internal(format!("account read: {e}")))?
        .map(|a| a.balance)
        .unwrap_or(0);
    Ok(json!(hex_i64(balance)))
}

pub fn eth_get_block_by_number(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let num = block_param(p, 0, s)?;
    let full_txs = full_transactions(p)?;
    Ok(match kept_chain_block(num, s)? {
        Some((id, row, results)) => encode_eth_block(s, &id, &row, &results.known(), full_txs),
        None => Value::Null,
    })
}

pub fn eth_get_block_by_hash(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let id = tron_types::BlockId::from_raw(hash_param(p, 0)?);
    let full_txs = full_transactions(p)?;
    match there(s.blocks.get_row(&id))? {
        Some(row) => {
            let results = results_of(&id, &row, s)?;
            Ok(encode_eth_block(s, &id, &row, &results.known(), full_txs))
        }
        None => Ok(Value::Null),
    }
}

/// `eth_getTransactionCount(addr, [block])` — TRON has no transaction
/// nonce, so always return 0. Matches the behaviour of every
/// Ethereum-compatibility shim on TRON-derived chains.
pub fn eth_get_transaction_count(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Ok(Value::String("0x0".to_string()))
}

/// `eth_getCode(addr, block)` — returns the deployed bytecode for a
/// contract address. Code is keyed by the 21-byte TRON ADDRESS in
/// `CodeStore` (java-tron `saveCode(address, ...)`); the account row does
/// not carry the code or its hash. Rows this node wrote under the legacy
/// hash key are still found through `Account.code_hash`. Returns `"0x"`
/// for EOAs and missing contracts.
pub fn eth_get_code(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    require_latest_block(p, 1)?;
    let addr = address_of(text(p, 0))?;
    let Some(code_store) = &s.code else {
        return Ok(Value::String("0x".to_string()));
    };
    if let Some(bytecode) = code_store.get(addr.as_bytes())? {
        return Ok(Value::String(hex_bytes(&bytecode)));
    }
    let Ok(Some(account)) = s.accounts.get(&addr) else {
        return Ok(Value::String("0x".to_string()));
    };
    if account.code_hash.is_empty() {
        return Ok(Value::String("0x".to_string()));
    }
    match code_store.get(&account.code_hash)? {
        Some(bytecode) => Ok(Value::String(hex_bytes(&bytecode))),
        None => Ok(Value::String("0x".to_string())),
    }
}

/// `eth_getStorageAt(addr, slot, block)` — read a single 32-byte
/// storage slot for a contract. Falls back to zero on missing entries.
pub fn eth_get_storage_at(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    require_latest_block(p, 2)?;
    storage_at(p, s)
}

/// The slot in whatever state `s` names: the last one, or the archive's.
pub(crate) fn storage_at(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let addr = address_of(text(p, 0));
    let slot = text(p, 1)
        .filter(|slot| slot.len() <= 66)
        .map(|slot| slot.strip_prefix("0x").unwrap_or(slot))
        .and_then(|digits| word_of(digits, "slot").ok())
        .ok_or_else(|| RpcError::invalid_params("invalid storage key value"));
    let (addr, slot) = (addr?, slot?);
    Ok(Value::String(hex_bytes(&read_slot(&addr, &slot, s)?)))
}

/// 32 bytes from hex digits: all 64 of them, or a number of any fewer.
pub(crate) fn word_of(digits: &str, what: &str) -> Result<[u8; 32], RpcError> {
    if digits.len() > 64 {
        return Err(RpcError::invalid_params(format!("{what} exceeds 32 bytes")));
    }
    let mut word = [0u8; 32];
    hex::decode_to_slice(format!("{digits:0>64}"), &mut word)
        .map_err(|e| RpcError::invalid_params(format!("bad {what} hex: {e}")))?;
    Ok(word)
}

/// What the keys of a contract's storage are made with, as its own row says
/// (java `TronJsonRpcImpl.getStorageAt`): the hash of its address, which takes
/// in the id of the transaction for one made by CREATE2, and whether the slot
/// is hashed as well, as in contracts of version 1.
pub(crate) fn storage_layout(addr: &Address, contract: &tron_proto::SmartContract) -> ([u8; 32], bool) {
    let addr_hash = tron_chainbase::StorageRowStore::addr_hash(addr, &contract.trx_hash);
    (addr_hash, contract.version == 1)
}

/// The value of a contract's slot; zero if nothing is there.
fn read_slot(addr: &Address, slot: &[u8; 32], s: &RpcState) -> Result<[u8; 32], RpcError> {
    let mut word = [0u8; 32];
    let Some(storage) = &s.storage else { return Ok(word) };
    let contract = match &s.contracts {
        Some(contracts) => contracts.get(addr)?.unwrap_or_default(),
        None => Default::default(),
    };
    let (addr_hash, v1) = storage_layout(addr, &contract);
    let optimized = s.dyn_props.allow_tvm_storage_optimization();
    if let Some(value) = storage.read_slot(&addr_hash, slot, v1, optimized)? {
        let n = value.len().min(32);
        word[32 - n..].copy_from_slice(&value[value.len() - n..]);
    }
    Ok(word)
}

/// `eth_getBlockTransactionCountByNumber(num)` — number of transactions
/// in a given block by block number.
pub fn eth_get_block_transaction_count_by_number(
    p: &Value,
    s: &RpcState,
) -> Result<Value, RpcError> {
    let Some((_, block)) = kept_block(block_param(p, 0, s)?, s)? else {
        return Ok(Value::Null);
    };
    Ok(Value::String(hex_u64(block.transactions.len() as u64)))
}

/// `eth_getBlockTransactionCountByHash(hash)` — number of transactions
/// in a given block by hash.
pub fn eth_get_block_transaction_count_by_hash(
    p: &Value,
    s: &RpcState,
) -> Result<Value, RpcError> {
    let id = tron_types::BlockId::from_raw(hash_param(p, 0)?);
    let Some(block) = there(s.blocks.get(&id))? else {
        return Ok(Value::Null);
    };
    Ok(Value::String(hex_u64(block.transactions.len() as u64)))
}

/// `eth_syncing` — `false` without peers. With them java-tron always gives the
/// blocks, also when it has caught up: `currentBlock` is `highestBlock` then.
pub fn eth_syncing(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let (opened, taken) = connections(s);
    if opened + taken == 0 {
        return Ok(json!(false));
    }
    let head = head_number(s)?;
    let head_time = s.dyn_props.try_get_long(b"latest_block_header_timestamp")?.unwrap_or(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| time.as_millis() as i64);
    Ok(json!({
        "startingBlock": hex_i64(s.filters.sync_begin()?.min(head)),
        "currentBlock": hex_i64(head),
        "highestBlock": hex_i64(highest_block(head, head_time, now)),
    }))
}

/// The number the last block of the network should have by now, one for every
/// three seconds.
fn highest_block(head: i64, head_time: i64, now: i64) -> i64 {
    head + ((now - head_time) / 3000).max(0)
}

#[cfg(test)]
#[test]
fn the_highest_block_is_told_by_the_time_since_the_last() {
    assert_eq!(highest_block(100, 9_000, 9_000), 100);
    assert_eq!(highest_block(100, 9_000, 14_999), 101);
    assert_eq!(highest_block(100, 9_000, 15_000), 102);
    assert_eq!(highest_block(100, 9_000, 0), 100);
}

/// `eth_mining` — whether the node's own witness is one of those that make
/// blocks now.
pub fn eth_mining(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(json!(own_witness(s)?.is_some_and(|(_, witness)| witness.is_jobs)))
}

/// The witness this node has the key of, if the chain knows it as one.
fn own_witness(s: &RpcState) -> Result<Option<(Address, tron_proto::Witness)>, RpcError> {
    let (Some(address), Some(witnesses)) = (s.own_witness, &s.witnesses) else {
        return Ok(None);
    };
    Ok(witnesses.get(&address)?.map(|witness| (address, witness)))
}

/// `eth_hashrate` — likewise zero (DPoS).
pub fn eth_hashrate(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Ok(Value::String("0x0".to_string()))
}

/// `eth_accounts` — the JSON-RPC node doesn't manage private keys.
pub fn eth_accounts(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Ok(Value::Array(vec![]))
}

/// `eth_coinbase` — the node's own witness, with the 0x41 of a TRON address.
pub fn eth_coinbase(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    match own_witness(s)? {
        Some((address, _)) => Ok(json!(hex_bytes(address.as_bytes()))),
        None => Err(RpcError::server_error("etherbase must be explicitly specified")),
    }
}

/// `eth_maxPriorityFeePerGas` — TRON energy isn't EIP-1559; return 0.
pub fn eth_max_priority_fee_per_gas(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Ok(Value::String("0x0".to_string()))
}

/// `eth_feeHistory(blockCount, newestBlock, rewardPercentiles)` —
/// answers wallets that ask for the fee history with zeroed entries for the
/// requested range.
pub fn eth_fee_history(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let count = p
        .get(0)
        .and_then(|v| v.as_str())
        .map(parse_hex_quantity)
        .transpose()?
        .unwrap_or(1)
        .min(1024); // EIP-1559 caps at 1024
    let head = head_number(s)?;
    let oldest = head.saturating_sub(count as i64);
    let base_fee: Vec<Value> = (0..=count)
        .map(|_| Value::String("0x0".to_string()))
        .collect();
    let gas_used: Vec<Value> = (0..count).map(|_| Value::String("0x0".to_string())).collect();
    Ok(json!({
        "oldestBlock": hex_i64(oldest),
        "baseFeePerGas": base_fee,
        "gasUsedRatio": gas_used,
        "reward": Value::Null,
    }))
}

/// A transaction by its id, looked up once for an answer. Whoever wants its results looks it
/// up inside of [`on_one_branch`]: what is known of it here holds for one branch.
struct Asked<'a> {
    id: &'a [u8; 32],
    stored: Option<tron_chainbase::StoredTransaction>,
    /// Its results in an old database, once they were asked for.
    receipt: std::cell::OnceCell<Option<tron_proto::TransactionInfo>>,
    /// The last final block, where it has been read already.
    last: Option<i64>,
    /// Whether the results found are kept by block.
    by_block: std::cell::Cell<bool>,
}

impl<'a> Asked<'a> {
    fn new(id: &'a [u8; 32], s: &RpcState) -> Result<Self, RpcError> {
        let stored = there(s.transactions.get(id))?.flatten();
        Ok(Self { id, stored, receipt: Default::default(), last: None, by_block: Default::default() })
    }

    fn receipt(&self, s: &RpcState) -> Result<Option<&tron_proto::TransactionInfo>, RpcError> {
        if self.receipt.get().is_none() {
            let read = s.tx_history.as_ref().map(|history| history.get(self.id)).transpose()?.flatten();
            let _ = self.receipt.set(read);
        }
        Ok(self.receipt.get().and_then(Option::as_ref))
    }

    /// The heights at which the chain may have it, each once. The one it was included at last
    /// comes first; old databases have one more with its results. Either outlives its block when
    /// the chain changes its branch, so whoever asks looks whether the block of that height
    /// has the transaction.
    fn heights<'b>(&'b self, s: &'b RpcState) -> impl Iterator<Item = Result<i64, RpcError>> + 'b {
        let included = match &self.stored {
            Some(tron_chainbase::StoredTransaction::BlockRef(num)) => Some(*num),
            _ => None,
        };
        let with_results = move || -> Result<Option<i64>, RpcError> {
            let height = self.receipt(s)?.map(|info| info.block_number);
            Ok(height.filter(|height| included != Some(*height)))
        };
        included.map(Ok).into_iter().chain(std::iter::once_with(with_results).filter_map(Result::transpose))
    }
}

/// Where the chain has a transaction.
enum Located<R> {
    /// In this block, with its results, and the place of the transaction there.
    In(tron_types::BlockId, R, Results, usize),
    /// Said to be at this height, whose block is gone or its name is.
    Gone(i64),
    /// In no block: those that were said to have it do not.
    Nowhere,
}

/// The block the chain has a transaction in.
fn block_with(asked: &Asked<'_>, s: &RpcState) -> Result<Located<BlockRow>, RpcError> {
    row_with(asked, s, |id| s.blocks.get_row(id), |row| (block_time(&row.block), &row.tx_ids[..]))
}

/// [`block_with`] of a block as `read` gives it, see [`chain_row`]. Only the block that has
/// the transaction is asked for its results, and why there are none is not told.
fn row_with<R>(
    asked: &Asked<'_>,
    s: &RpcState,
    read: impl Fn(&tron_types::BlockId) -> Result<R, tron_chainbase::StoreError>,
    marks: impl Fn(&R) -> (i64, &[[u8; 32]]),
) -> Result<Located<R>, RpcError> {
    let mut heights = asked.heights(s).peekable();
    if heights.peek().is_none() {
        return Ok(Located::Nowhere);
    }
    // Read once and before any block: above the head none is gone, it has not come yet.
    let head = s.dyn_props.try_latest_block_header_number()?;
    let mut gone = None;
    'heights: for height in heights {
        let height = height?;
        for _ in 0..BRANCH_READS {
            let Some((id, row)) = row_at(height, s, &read)? else {
                if height <= head.ok_or_else(|| RpcError::internal("head height unknown"))? {
                    gone.get_or_insert(height);
                }
                continue 'heights;
            };
            let (time, tx_ids) = marks(&row);
            let Some(place) = tx_ids.iter().position(|id| id == asked.id) else { continue 'heights };
            match proven_results(&id, time, tx_ids, Some(asked), s)? {
                Results::OtherBranch => {}
                results => return Ok(Located::In(id, row, results, place)),
            }
        }
        return Err(branch_changing());
    }
    Ok(gone.map_or(Located::Nowhere, Located::Gone))
}

pub fn eth_get_transaction_by_hash(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tx_id = hash_param(p, 0)?;

    // Resolve the containing block to recover the tx index, energy usage and
    // block-context fields java's `getTransactionByHash`
    // (`TronJsonRpcImpl.java:708`) sets on the `TransactionResult`.
    on_one_branch(s, || {
        let asked = Asked::new(&tx_id, s)?;
        let gone = match block_with(&asked, s)? {
            Located::In(id, row, results, place) => {
                return Ok(encode_block_tx(s, &id, &row, &results.known(), place));
            }
            Located::Gone(num) => Some(num),
            Located::Nowhere => None,
        };

        // No block found — surface the bare tx (java's standalone
        // `TransactionResult(tx, wallet)` form: empty block fields).
        match &asked.stored {
            Some(tron_chainbase::StoredTransaction::Full(tx, _)) => {
                let info = gone.map(|num| info_without_block(&asked, num, s)).transpose()?.flatten();
                Ok(encode_eth_tx(&tx_id, tx, None, info.as_ref(), s))
            }
            _ => Ok(Value::Null),
        }
    })
}

// =============================================================================
// Encoding helpers
// =============================================================================

fn encode_block_for_rpc(id: &tron_types::BlockId, row: &BlockRow, full_txs: bool) -> Value {
    let block = &row.block;
    let header = block
        .block_header
        .as_ref()
        .and_then(|h| h.raw_data.as_ref());
    let (number, timestamp, parent_hash, tx_trie_root, witness_address) = match header {
        Some(r) => (
            r.number,
            r.timestamp,
            r.parent_hash.clone(),
            r.tx_trie_root.clone(),
            r.witness_address.clone(),
        ),
        None => (0, 0, Vec::new(), Vec::new(), Vec::new()),
    };
    let transactions: Vec<Value> = block
        .transactions
        .iter()
        .zip(&row.tx_ids)
        .map(|(tx, tx_id)| if full_txs { encode_tx_for_rpc(tx_id, tx) } else { json!(hex_bytes(tx_id)) })
        .collect();
    json!({
        "number": hex_i64(number),
        "hash": hex_bytes(id.as_bytes()),
        "parentHash": hex_bytes(&parent_hash),
        "timestamp": hex_i64(timestamp),
        "transactionsRoot": hex_bytes(&tx_trie_root),
        "miner": hex_bytes(&witness_address),
        "transactions": transactions,
        "size": hex_u64(row.size as u64),
    })
}

fn encode_tx_for_rpc(tx_id: &[u8; 32], tx: &tron_proto::Transaction) -> Value {
    let raw = tx.raw_data.as_ref();
    let (sender, receiver, value) = if let Some(raw) = raw {
        // Pull the owner_address / to_address / amount from the first contract,
        // if it's a TransferContract. Otherwise leave defaults.
        let first = raw.contract.first();
        if let Some(c) = first {
            if c.r#type == tron_proto::transaction::contract::ContractType::TransferContract as i32
            {
                if let Some(any) = &c.parameter {
                    if let Ok(tc) = tron_proto::decode_lenient::<tron_proto::TransferContract>(any.value.as_slice()) {
                        let mut s = vec![0u8; 21];
                        if tc.owner_address.len() == 21 {
                            s.copy_from_slice(&tc.owner_address);
                        }
                        let mut r = vec![0u8; 21];
                        if tc.to_address.len() == 21 {
                            r.copy_from_slice(&tc.to_address);
                        }
                        (s, r, tc.amount)
                    } else {
                        (Vec::new(), Vec::new(), 0)
                    }
                } else {
                    (Vec::new(), Vec::new(), 0)
                }
            } else {
                (Vec::new(), Vec::new(), 0)
            }
        } else {
            (Vec::new(), Vec::new(), 0)
        }
    } else {
        (Vec::new(), Vec::new(), 0)
    };
    json!({
        "hash": hex_bytes(tx_id),
        "from": hex_bytes(&sender),
        "to": hex_bytes(&receiver),
        "value": hex_i64(value),
        "input": "0x",
    })
}

/// Block-context fields java's `TransactionResult` block constructor
/// (`TransactionResult.java:96`) stamps onto a tx: the containing block
/// hash + number, the tx index within the block, the tx's energy usage
/// total (`gas`) and the energy fee at the block timestamp (`gasPrice`).
struct EthTxContext {
    block_hash: String,
    block_number: i64,
    tx_index: u64,
    energy_used: i64,
    energy_fee: i64,
}

/// A transaction of a block. `infos` are the results of the block, or none.
fn encode_block_tx(
    s: &RpcState,
    block_id: &tron_types::BlockId,
    row: &BlockRow,
    infos: &[tron_proto::TransactionInfo],
    tx_index: usize,
) -> Value {
    let info = infos.get(tx_index);
    let header = row.block.block_header.as_ref().and_then(|h| h.raw_data.as_ref());
    let ctx = EthTxContext {
        block_hash: hex_bytes(block_id.as_bytes()),
        block_number: block_id.num() as i64,
        tx_index: tx_index as u64,
        energy_used: info.map_or(0, energy_usage_total),
        energy_fee: energy_fee_at(s, header.map_or(0, |r| r.timestamp)),
    };
    encode_eth_tx(&row.tx_ids[tx_index], &row.block.transactions[tx_index], Some(ctx), info, s)
}

/// Render the `input` (call data) of a tx, mirroring
/// `TransactionResult.parseInput` (`TransactionResult.java:74`): only a
/// `TriggerSmartContract`'s `data` is surfaced; every other type yields
/// `"0x"`.
fn eth_tx_input(tx: &tron_proto::Transaction) -> String {
    let Some(raw) = tx.raw_data.as_ref() else {
        return "0x".into();
    };
    let Some(contract) = raw.contract.first() else {
        return "0x".into();
    };
    if contract.r#type
        != tron_proto::transaction::contract::ContractType::TriggerSmartContract as i32
    {
        return "0x".into();
    }
    let Some(param) = &contract.parameter else {
        return "0x".into();
    };
    match tron_proto::decode_lenient::<tron_proto::TriggerSmartContract>(param.value.as_slice()) {
        Ok(c) if !c.data.is_empty() => format!("0x{}", hex::encode(&c.data)),
        _ => "0x".into(),
    }
}

/// `v`, `r` and `s` of the first signature, zeros if there is none (java
/// `TransactionResult.parseSignature`, `Rsv.fromSignature`).
fn eth_tx_signature(tx: &tron_proto::Transaction) -> (Value, Value, Value) {
    let hex = |bytes: &[u8]| Value::String(hex_bytes(bytes));
    match tx.signature.first() {
        Some(sig) if sig.len() >= 65 => {
            // A signed byte in java, so that one above 127 counts as below 27.
            let v = if (sig[64] as i8) < 27 { sig[64].wrapping_add(27) } else { sig[64] };
            (hex(&[v]), hex(&sig[..32]), hex(&sig[32..64]))
        }
        _ => (hex(&[0; 1]), hex(&[0; 32]), hex(&[0; 32])),
    }
}

/// Render a transaction in java's eth-namespace `TransactionResult` shape.
/// `ctx` carries the block-context fields; when `None` (tx not yet in a
/// block) the block fields collapse to java's standalone-constructor
/// defaults (`blockHash`/`blockNumber`/`transactionIndex` = `"0x"`,
/// `gas` = `"0x0"`, `gasPrice` = `"0x"`).
fn encode_eth_tx(
    tx_id: &[u8; 32],
    tx: &tron_proto::Transaction,
    ctx: Option<EthTxContext>,
    info: Option<&tron_proto::TransactionInfo>,
    s: &RpcState,
) -> Value {
    let contract = tx
        .raw_data
        .as_ref()
        .and_then(|r| r.contract.first());

    // from/to/value derive from the first contract. java zeroes `from` for
    // genesis-block txs (block 0); everything else uses the contract owner.
    let (from, to, value) = match contract {
        Some(c) => {
            let block_num = ctx.as_ref().map(|c| c.block_number).unwrap_or(-1);
            let from = if block_num == 0 {
                Value::String(hex_bytes(&[0u8; 20]))
            } else {
                json_hex_address(&contract_owner_address(c))
            };
            let to = json_hex_address(&contract_to_address(c));
            (from, to, contract_value(c, info, s))
        }
        None => (
            Value::String(hex_bytes(&[0u8; 20])),
            Value::String(hex_bytes(&[0u8; 20])),
            0,
        ),
    };

    let (v, r, sig_s) = eth_tx_signature(tx);

    let (block_hash, block_number, tx_index, gas, gas_price) = match &ctx {
        Some(c) => (
            Value::String(c.block_hash.clone()),
            Value::String(hex_i64(c.block_number)),
            Value::String(hex_u64(c.tx_index)),
            Value::String(hex_i64(c.energy_used)),
            Value::String(hex_i64(c.energy_fee)),
        ),
        None => (
            Value::String("0x".into()),
            Value::String("0x".into()),
            Value::String("0x".into()),
            Value::String("0x0".into()),
            Value::String("0x".into()),
        ),
    };

    let mut encoded = json!({
        "hash": hex_bytes(tx_id),
        "nonce": "0x0",
        "blockHash": block_hash,
        "blockNumber": block_number,
        "transactionIndex": tx_index,
        "from": from,
        "to": to,
        "gas": gas,
        "gasPrice": gas_price,
        "value": hex_i64(value),
        "input": eth_tx_input(tx),
        "type": "0x0",
        "v": v,
        "r": r,
        "s": sig_s,
    });
    if !tx.pq_auth_sig.is_empty() {
        let signatures = tx.pq_auth_sig.iter().map(|sig| {
            let scheme = tron_proto::PqScheme::try_from(sig.scheme);
            json!({
                "scheme": scheme.map_or("UNRECOGNIZED", |scheme| scheme.as_str_name()),
                "publicKey": hex_bytes(&sig.public_key),
                "signature": hex_bytes(&sig.signature),
            })
        });
        encoded["pqAuthSigList"] = signatures.collect();
    }
    encoded
}

/// What a contract moves (java `JsonRpcApiUtil.getTransactionAmount`): TRX, tokens
/// or votes, the price of what is created, and for what is only known afterwards
/// the amount from the results.
fn contract_value(
    contract: &tron_proto::transaction::Contract,
    info: Option<&tron_proto::TransactionInfo>,
    s: &RpcState,
) -> i64 {
    use tron_proto::transaction::contract::ContractType;
    let Ok(kind) = ContractType::try_from(contract.r#type) else { return 0 };
    let bytes = contract.parameter.as_ref().map_or(&[][..], |any| any.value.as_slice());
    macro_rules! of {
        ($name:ident, $amount:expr) => {
            tron_proto::decode_lenient::<tron_proto::$name>(bytes).map_or(0, $amount)
        };
    }
    match kind {
        ContractType::TransferContract => of!(TransferContract, |c| c.amount),
        ContractType::TransferAssetContract => of!(TransferAssetContract, |c| c.amount),
        ContractType::VoteWitnessContract => {
            of!(VoteWitnessContract, |c| c.votes.iter().map(|vote| vote.vote_count).sum())
        }
        ContractType::WitnessCreateContract => 9_999_000_000,
        ContractType::AssetIssueContract | ContractType::ExchangeCreateContract => 1_024_000_000,
        ContractType::AccountPermissionUpdateContract => 100_000_000,
        ContractType::FreezeBalanceContract => of!(FreezeBalanceContract, |c| c.frozen_balance),
        ContractType::TriggerSmartContract => of!(TriggerSmartContract, |c| c.call_value),
        ContractType::ExchangeInjectContract => of!(ExchangeInjectContract, |c| c.quant),
        ContractType::ExchangeWithdrawContract => of!(ExchangeWithdrawContract, |c| c.quant),
        ContractType::ExchangeTransactionContract => of!(ExchangeTransactionContract, |c| c.quant),
        ContractType::ShieldedTransferContract => {
            of!(ShieldedTransferContract, |c| if c.from_amount > 0 {
                c.from_amount
            } else {
                c.to_amount.max(0)
            })
        }
        ContractType::UnfreezeBalanceContract | ContractType::UnfreezeBalanceV2Contract => {
            info.map_or(0, |info| info.unfreeze_amount)
        }
        ContractType::WithdrawBalanceContract => info.map_or(0, |info| info.withdraw_amount),
        ContractType::WithdrawExpireUnfreezeContract => {
            info.map_or(0, |info| info.withdraw_expire_amount)
        }
        ContractType::CancelAllUnfreezeV2Contract => {
            info.map_or(0, |info| info.cancel_unfreeze_v2_amount.values().sum())
        }
        ContractType::UnfreezeAssetContract => issued_frozen_supply(contract, s).unwrap_or(0),
        _ => 0,
    }
}

/// All that the token of a contract's owner had frozen at its issue. An account
/// issues one token at most.
fn issued_frozen_supply(
    contract: &tron_proto::transaction::Contract,
    s: &RpcState,
) -> Option<i64> {
    let owner = <[u8; ADDRESS_LENGTH]>::try_from(contract_owner_address(contract)).ok()?;
    let account = s.accounts.get(&Address::from_raw(owner)).ok()??;
    let id = std::str::from_utf8(&account.asset_issued_id).ok()?.parse().ok()?;
    let asset = s.assets_v2.as_ref()?.get(id).ok()??;
    Some(asset.frozen_supply.iter().map(|frozen| frozen.frozen_amount).sum())
}

/// Render a block in java's eth-namespace `BlockResult` shape
/// (`BlockResult.java:91`). Distinct from [`encode_block_for_rpc`], which
/// serves the TRON-native wallet endpoints; this one carries the full eth
/// field set (zeroed `sha3Uncles` / `logsBloom` / `stateRoot` placeholders,
/// `gasLimit` = Σ feeLimit, `gasUsed` = Σ energyUsageTotal, etc.). `infos` are the
/// results of this block; without them its transactions have used nothing, as in
/// java-tron.
fn encode_eth_block(
    s: &RpcState,
    id: &tron_types::BlockId,
    row: &BlockRow,
    infos: &[tron_proto::TransactionInfo],
    full_txs: bool,
) -> Value {
    let block = &row.block;
    let header = block
        .block_header
        .as_ref()
        .and_then(|h| h.raw_data.as_ref());
    let (number, timestamp, parent_hash, tx_trie_root, account_state_root, witness_address) =
        match header {
            Some(r) => (
                r.number,
                r.timestamp,
                r.parent_hash.clone(),
                r.tx_trie_root.clone(),
                r.account_state_root.clone(),
                r.witness_address.clone(),
            ),
            None => (0, 0, Vec::new(), Vec::new(), Vec::new(), Vec::new()),
        };

    let energy_fee = energy_fee_at(s, timestamp);
    let mut gas_limit_in_block: i64 = 0;
    let mut gas_used_in_block: i64 = 0;

    let transactions: Vec<Value> = block
        .transactions
        .iter()
        .enumerate()
        .map(|(idx, tx)| {
            let tx_id = row.tx_ids[idx];
            // gasLimit = Σ feeLimit; gasUsed = Σ energyUsageTotal (java
            // `BlockResult` loop, lines 129-142).
            if let Some(raw) = tx.raw_data.as_ref() {
                gas_limit_in_block += raw.fee_limit;
            }
            let energy_used = infos.get(idx).map_or(0, energy_usage_total);
            gas_used_in_block += energy_used;
            if full_txs {
                let ctx = EthTxContext {
                    block_hash: hex_bytes(id.as_bytes()),
                    block_number: number,
                    tx_index: idx as u64,
                    energy_used,
                    energy_fee,
                };
                encode_eth_tx(&tx_id, tx, Some(ctx), infos.get(idx), s)
            } else {
                json!(hex_bytes(&tx_id))
            }
        })
        .collect();

    // java zeroes the miner for the genesis block (`BlockResult.java:107`).
    let miner = if number == 0 {
        Value::String(hex_bytes(&[0u8; 20]))
    } else {
        json_hex_address(&witness_address)
    };

    json!({
        "number": hex_i64(number),
        "hash": hex_bytes(id.as_bytes()),
        "parentHash": hex_bytes(&parent_hash),
        "nonce": hex_bytes(&[0u8; 8]),
        "sha3Uncles": hex_bytes(&[0u8; 32]),
        "logsBloom": format!("0x{}", "00".repeat(256)),
        "transactionsRoot": hex_bytes(&tx_trie_root),
        "stateRoot": hex_bytes(&account_state_root),
        "receiptsRoot": hex_bytes(&[0u8; 32]),
        "miner": miner,
        "difficulty": "0x0",
        "totalDifficulty": "0x0",
        "extraData": "0x",
        "size": hex_u64(row.size as u64),
        "gasLimit": hex_i64(gas_limit_in_block),
        "gasUsed": hex_i64(gas_used_in_block),
        // java emits `timestamp` in seconds (block ms / 1000).
        "timestamp": hex_i64(timestamp / 1000),
        "transactions": Value::Array(transactions),
        "uncles": Value::Array(vec![]),
        "baseFeePerGas": "0x0",
        "mixHash": hex_bytes(&[0u8; 32]),
    })
}

// =============================================================================
// Additional eth_* read methods
// =============================================================================

/// `eth_blobBaseFee` — pre-cancun blob fee (EIP-4844); TRON has no
/// concept. Return 0.
pub fn eth_blob_base_fee(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Ok(Value::String("0x0".to_string()))
}

/// `eth_getTransactionByBlockNumberAndIndex` — index-based tx lookup.
pub fn eth_get_transaction_by_block_number_and_index(
    p: &Value,
    s: &RpcState,
) -> Result<Value, RpcError> {
    let idx = transaction_index(p)?;
    let Some((id, row, results)) = kept_chain_block(block_param(p, 0, s)?, s)? else {
        return Ok(Value::Null);
    };
    if idx >= row.block.transactions.len() {
        return Ok(Value::Null);
    }
    Ok(encode_block_tx(s, &id, &row, &results.known(), idx))
}

/// `eth_getTransactionByBlockHashAndIndex` — same as above, but
/// addressed by block hash.
pub fn eth_get_transaction_by_block_hash_and_index(
    p: &Value,
    s: &RpcState,
) -> Result<Value, RpcError> {
    let idx = transaction_index(p)?;
    let id = tron_types::BlockId::from_raw(hash_param(p, 0)?);
    let Some(row) = there(s.blocks.get_row(&id))? else {
        return Ok(Value::Null);
    };
    if idx >= row.block.transactions.len() {
        return Ok(Value::Null);
    }
    let results = results_of(&id, &row, s)?;
    Ok(encode_block_tx(s, &id, &row, &results.known(), idx))
}

// =============================================================================
// TRON wallet/walletsolidity-style methods
// =============================================================================

/// `getAccount(address)`, as java's `Wallet.getAccount`.
pub fn get_account(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let account = account(&named_address(p)?, s)?;
    Ok(account.map_or(Value::Null, |account| print_account(&account, s.visible)))
}

/// The account as java's `Wallet.getAccount` tells it.
pub fn account(address: &Address, s: &RpcState) -> Result<Option<tron_proto::Account>, RpcError> {
    let account = stored_account(address, s)?;
    Ok(account.map(|mut account| {
        let genesis_ms = s.dyn_props.genesis_block_timestamp().unwrap_or(0);
        apply_get_account_transforms(&mut account, &s.dyn_props, s.account_assets.as_deref(), genesis_ms);
        account
    }))
}

/// The address in `params[0]`.
fn named_address(p: &Value) -> Result<Address, RpcError> {
    p.get(0)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing address"))
        .and_then(parse_eth_address)
}

/// The account of the address in `params[0]`.
fn named_account(p: &Value, s: &RpcState) -> Result<Option<tron_proto::Account>, RpcError> {
    stored_account(&named_address(p)?, s)
}

pub fn stored_account(address: &Address, s: &RpcState) -> Result<Option<tron_proto::Account>, RpcError> {
    s.accounts.get(address).map_err(|e| RpcError::internal(format!("account read: {e}")))
}

/// The number in `params[0]`, which may come as text.
fn named_number(p: &Value, missing: &str) -> Result<i64, RpcError> {
    p.get(0)
        .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse().ok()))
        .ok_or_else(|| RpcError::invalid_params(missing))
}

/// The bytes in `params[at]`: text with `visible`, otherwise hexadecimal. What
/// is not hexadecimal is taken for text then too.
fn named_bytes(p: &Value, at: usize, missing: &str, s: &RpcState) -> Result<Vec<u8>, RpcError> {
    let text = p.get(at).and_then(|v| v.as_str()).ok_or_else(|| RpcError::invalid_params(missing))?;
    let bytes = (!s.visible).then(|| hex::decode(text.strip_prefix("0x").unwrap_or(text)).ok());
    Ok(bytes.flatten().unwrap_or_else(|| text.as_bytes().to_vec()))
}

/// `getNowBlock` — most recent block, full transactions inlined.
pub fn get_now_block(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let head = s.dyn_props.latest_block_header_number().unwrap_or(0);
    let Ok(id) = s.block_index.get(head) else {
        return Ok(Value::Null);
    };
    let Ok(row) = s.blocks.get_row(&id) else {
        return Ok(Value::Null);
    };
    Ok(encode_block_for_rpc(&id, &row, true))
}

/// `getBlockByNum(num)` — TRON-style block fetch (always full txs).
pub fn get_block_by_num(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let num = p
        .get(0)
        .and_then(|v| v.as_i64())
        .or_else(|| {
            p.get(0)
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<i64>().ok())
        })
        .ok_or_else(|| RpcError::invalid_params("missing block number"))?;
    let Ok(id) = s.block_index.get(num) else {
        return Ok(Value::Null);
    };
    let Ok(row) = s.blocks.get_row(&id) else {
        return Ok(Value::Null);
    };
    Ok(encode_block_for_rpc(&id, &row, true))
}

/// The chain's parameters under java's `get…` names, in the order of its
/// `Wallet.getChainParameters`: the name, the key in `DynamicPropertiesStore`
/// and the default of java's getter for a key the database lacks (one imported
/// from java has virtually all of them).
pub const CHAIN_PARAMETERS: &[(&str, &[u8], i64)] = &[
    ("getMaintenanceTimeInterval", b"MAINTENANCE_TIME_INTERVAL", 0),
    ("getAccountUpgradeCost", b"ACCOUNT_UPGRADE_COST", 0),
    ("getCreateAccountFee", b"CREATE_ACCOUNT_FEE", 0),
    ("getTransactionFee", b"TRANSACTION_FEE", 0),
    ("getAssetIssueFee", b"ASSET_ISSUE_FEE", 0),
    ("getWitnessPayPerBlock", b"WITNESS_PAY_PER_BLOCK", 0),
    ("getWitnessStandbyAllowance", b"WITNESS_STANDBY_ALLOWANCE", 0),
    (
        "getCreateNewAccountFeeInSystemContract",
        b"CREATE_NEW_ACCOUNT_FEE_IN_SYSTEM_CONTRACT",
        0,
    ),
    ("getCreateNewAccountBandwidthRate", b"CREATE_NEW_ACCOUNT_BANDWIDTH_RATE", 0),
    ("getAllowCreationOfContracts", b"ALLOW_CREATION_OF_CONTRACTS", 0),
    ("getRemoveThePowerOfTheGr", b"REMOVE_THE_POWER_OF_THE_GR", 0),
    ("getEnergyFee", b"ENERGY_FEE", 0),
    ("getExchangeCreateFee", b"EXCHANGE_CREATE_FEE", 0),
    ("getMaxCpuTimeOfOneTx", b"MAX_CPU_TIME_OF_ONE_TX", 0),
    ("getAllowUpdateAccountName", b"ALLOW_UPDATE_ACCOUNT_NAME", 0),
    // Leading space: java's canonical key typo.
    ("getAllowSameTokenName", b" ALLOW_SAME_TOKEN_NAME", 0),
    ("getAllowDelegateResource", b"ALLOW_DELEGATE_RESOURCE", 0),
    ("getTotalEnergyLimit", b"TOTAL_ENERGY_LIMIT", 0),
    ("getAllowTvmTransferTrc10", b"ALLOW_TVM_TRANSFER_TRC10", 0),
    ("getTotalEnergyCurrentLimit", b"TOTAL_ENERGY_CURRENT_LIMIT", 0),
    ("getAllowMultiSign", b"ALLOW_MULTI_SIGN", 0),
    ("getAllowAdaptiveEnergy", b"ALLOW_ADAPTIVE_ENERGY", 0),
    ("getTotalEnergyTargetLimit", b"TOTAL_ENERGY_TARGET_LIMIT", 0),
    ("getTotalEnergyAverageUsage", b"TOTAL_ENERGY_AVERAGE_USAGE", 0),
    ("getUpdateAccountPermissionFee", b"UPDATE_ACCOUNT_PERMISSION_FEE", 0),
    ("getMultiSignFee", b"MULTI_SIGN_FEE", 0),
    ("getAllowAccountStateRoot", b"ALLOW_ACCOUNT_STATE_ROOT", 0),
    ("getAllowProtoFilterNum", b"ALLOW_PROTO_FILTER_NUM", 0),
    ("getAllowTvmConstantinople", b"ALLOW_TVM_CONSTANTINOPLE", 0),
    ("getAllowTvmSolidity059", b"ALLOW_TVM_SOLIDITY_059", 0),
    ("getAllowTvmIstanbul", b"ALLOW_TVM_ISTANBUL", 0),
    ("getAllowShieldedTRC20Transaction", b"ALLOW_SHIELDED_TRC20_TRANSACTION", 0),
    ("getForbidTransferToContract", b"FORBID_TRANSFER_TO_CONTRACT", 0),
    // Kept scaled: `SCALED_PARAMETER`.
    (
        "getAdaptiveResourceLimitTargetRatio",
        b"ADAPTIVE_RESOURCE_LIMIT_TARGET_RATIO",
        14_400,
    ),
    (
        "getAdaptiveResourceLimitMultiplier",
        b"ADAPTIVE_RESOURCE_LIMIT_MULTIPLIER",
        1000,
    ),
    ("getChangeDelegation", b"CHANGE_DELEGATION", 0),
    ("getWitness127PayPerBlock", b"WITNESS_127_PAY_PER_BLOCK", 16_000_000),
    ("getAllowMarketTransaction", b"ALLOW_MARKET_TRANSACTION", 0),
    ("getMarketSellFee", b"MARKET_SELL_FEE", 0),
    ("getMarketCancelFee", b"MARKET_CANCEL_FEE", 0),
    ("getAllowPBFT", b"ALLOW_PBFT", 0),
    ("getAllowTransactionFeePool", b"ALLOW_TRANSACTION_FEE_POOL", 0),
    ("getMaxFeeLimit", b"MAX_FEE_LIMIT", 0),
    ("getAllowOptimizeBlackHole", b"ALLOW_BLACKHOLE_OPTIMIZATION", 0),
    ("getAllowNewResourceModel", b"ALLOW_NEW_RESOURCE_MODEL", 0),
    ("getAllowTvmFreeze", b"ALLOW_TVM_FREEZE", 0),
    ("getAllowTvmVote", b"ALLOW_TVM_VOTE", 0),
    ("getAllowTvmLondon", b"ALLOW_TVM_LONDON", 0),
    ("getAllowTvmCompatibleEvm", b"ALLOW_TVM_COMPATIBLE_EVM", 0),
    ("getAllowAccountAssetOptimization", b"ALLOW_ACCOUNT_ASSET_OPTIMIZATION", 0),
    ("getFreeNetLimit", b"FREE_NET_LIMIT", 0),
    ("getTotalNetLimit", b"TOTAL_NET_LIMIT", 0),
    (
        "getAllowHigherLimitForMaxCpuTimeOfOneTx",
        b"ALLOW_HIGHER_LIMIT_FOR_MAX_CPU_TIME_OF_ONE_TX",
        0,
    ),
    ("getAllowAssetOptimization", b"ALLOW_ASSET_OPTIMIZATION", 0),
    ("getAllowNewReward", b"ALLOW_NEW_REWARD", 0),
    ("getMemoFee", b"MEMO_FEE", 0),
    ("getAllowDelegateOptimization", b"ALLOW_DELEGATE_OPTIMIZATION", 0),
    ("getUnfreezeDelayDays", b"UNFREEZE_DELAY_DAYS", 0),
    (
        "getAllowOptimizedReturnValueOfChainId",
        b"ALLOW_OPTIMIZED_RETURN_VALUE_OF_CHAIN_ID",
        0,
    ),
    ("getAllowDynamicEnergy", b"ALLOW_DYNAMIC_ENERGY", 0),
    ("getDynamicEnergyThreshold", b"DYNAMIC_ENERGY_THRESHOLD", 0),
    ("getDynamicEnergyIncreaseFactor", b"DYNAMIC_ENERGY_INCREASE_FACTOR", 0),
    ("getDynamicEnergyMaxFactor", b"DYNAMIC_ENERGY_MAX_FACTOR", 0),
    ("getAllowTvmShangHai", b"ALLOW_TVM_SHANGHAI", 0),
    ("getAllowCancelAllUnfreezeV2", b"ALLOW_CANCEL_ALL_UNFREEZE_V2", 0),
    ("getMaxDelegateLockPeriod", b"MAX_DELEGATE_LOCK_PERIOD", 86_400),
    ("getAllowOldRewardOpt", b"ALLOW_OLD_REWARD_OPT", 0),
    ("getAllowEnergyAdjustment", b"ALLOW_ENERGY_ADJUSTMENT", 0),
    // java getter default (`CommonParameter.maxCreateAccountTxSize`).
    ("getMaxCreateAccountTxSize", b"MAX_CREATE_ACCOUNT_TX_SIZE", 1000),
    ("getAllowStrictMath", b"ALLOW_STRICT_MATH", 0),
    ("getConsensusLogicOptimization", b"CONSENSUS_LOGIC_OPTIMIZATION", 0),
    ("getAllowTvmCancun", b"ALLOW_TVM_CANCUN", 0),
    ("getAllowTvmBlob", b"ALLOW_TVM_BLOB", 0),
    (
        "getAllowTvmSelfdestructRestriction",
        b"ALLOW_TVM_SELFDESTRUCT_RESTRICTION",
        0,
    ),
    ("getProposalExpireTime", b"PROPOSAL_EXPIRE_TIME", 259_200_000),
    ("getAllowTvmOsaka", b"ALLOW_TVM_OSAKA", 0),
    ("getAllowTvmPrague", b"ALLOW_TVM_PRAGUE", 0),
    ("getAllowHardenResourceCalculation", b"ALLOW_HARDEN_RESOURCE_CALCULATION", 0),
    ("getAllowHardenExchangeCalculation", b"ALLOW_HARDEN_EXCHANGE_CALCULATION", 0),
    ("getAllowFnDsa512", b"ALLOW_FN_DSA_512", 0),
    ("getAllowMlDsa44", b"ALLOW_ML_DSA_44", 0),
    ("getAllowOptimizeTvmStorage", b"ALLOW_OPTIMIZE_TVM_STORAGE", 0),
    ("getAllowStrictEcdsaValidation", b"ALLOW_STRICT_ECDSA_VALIDATION", 0),
    ("getCloseExchange", b"CLOSE_EXCHANGE", 0),
    ("getAllowOptimizeTvmStorageKey", b"ALLOW_OPTIMIZE_TVM_STORAGE_KEY", 0),
    ("getAllowTvmVotePowerOptimization", b"ALLOW_TVM_VOTE_POWER_OPTIMIZATION", 0),
    ("getAllowTvmResourceOptimization", b"ALLOW_TVM_RESOURCE_OPTIMIZATION", 0),
];
/// The one parameter that is kept multiplied, and by how much: the periods of
/// a day, `24 * 60` (java ProposalService).
pub const SCALED_PARAMETER: (&str, i64) = ("getAdaptiveResourceLimitTargetRatio", 24 * 60);

/// `getChainParameters` — the names and the order TronWeb and TronGrid clients
/// know. A parameter is told also when it is 0, without `value` then, as
/// java's proto3 JSON leaves it out.
pub fn get_chain_parameters(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(print(&chain_parameters(s), s.visible))
}

pub fn chain_parameters(s: &RpcState) -> tron_proto::ChainParameters {
    use tron_proto::chain_parameters::ChainParameter;
    let told = |(name, key, default): &(&str, &[u8], i64)| {
        let stored = s.dyn_props.get_long(key).unwrap_or(*default);
        let value = if *name == SCALED_PARAMETER.0 { stored / SCALED_PARAMETER.1 } else { stored };
        ChainParameter { key: name.to_string(), value }
    };
    let mut chain_parameter: Vec<_> = CHAIN_PARAMETERS.iter().map(told).collect();
    // A private chain may keep unstaked TRX for a time of its own, which
    // `getUnfreezeDelayDays` does not say. Named only where this build goes by
    // it, so a public network's answer stays java's.
    let own = s.dyn_props.get_long(b"PRIVATE_UNFREEZE_DELAY_MS");
    chain_parameter.extend(
        own.filter(|own| cfg!(feature = "private-network") && tron_tvm::unfreeze_delay_ms(&s.dyn_props) == *own)
            .map(|value| ChainParameter { key: "getPrivateUnfreezeDelayMs".to_string(), value }),
    );
    tron_proto::ChainParameters { chain_parameter }
}

/// `listWitnesses` — every entry in `WitnessStore`.
pub fn list_witnesses(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(print(&tron_proto::WitnessList { witnesses: witnesses(s)? }, s.visible))
}

pub fn witnesses(s: &RpcState) -> Result<Vec<tron_proto::Witness>, RpcError> {
    let all = s.witnesses.as_ref().map_or_else(|| Ok(Vec::new()), |ws| ws.all());
    let all = all.map_err(|e| RpcError::internal(format!("witness scan: {e}")))?;
    Ok(all.into_iter().map(|(_, witness)| witness).collect())
}

/// `getDelegatedResource(from, to)` — v1 delegation snapshot.
pub fn get_delegated_resource(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let (from, to) = delegation_pair(p)?;
    Ok(print(&delegations(&from, &to, s)?, s.visible))
}

/// What `from` has delegated to `to` in the first model of staking.
pub fn delegations(
    from: &Address,
    to: &Address,
    s: &RpcState,
) -> Result<tron_proto::DelegatedResourceList, RpcError> {
    let key = tron_chainbase::DelegatedResourceStore::v1_key(from, to);
    delegated_resources(s, &[&key], |_| true)
}

/// `params[0]` and `params[1]`: who delegates and to whom.
fn delegation_pair(p: &Value) -> Result<(Address, Address), RpcError> {
    let address = |at: usize, missing: &str| {
        p.get(at)
            .and_then(|v| v.as_str())
            .ok_or_else(|| RpcError::invalid_params(missing))
            .and_then(parse_eth_address)
    };
    Ok((address(0, "missing from address")?, address(1, "missing to address")?))
}

/// The rows under `keys` that are there, as java's `DelegatedResourceList`.
fn delegated_resources(
    s: &RpcState,
    keys: &[&[u8]],
    told: fn(&tron_proto::DelegatedResource) -> bool,
) -> Result<tron_proto::DelegatedResourceList, RpcError> {
    let mut list = tron_proto::DelegatedResourceList::default();
    if let Some(store) = &s.delegated_resources {
        for key in keys {
            let row = store
                .get_raw(key)
                .map_err(|e| RpcError::internal(format!("delegation read: {e}")))?;
            list.delegated_resource.extend(row.filter(told));
        }
    }
    Ok(list)
}

/// `getPaginatedNowWitnessList(offset, limit)`: the witnesses with the votes as
/// they are now, the most first. The stored count is that of the last
/// maintenance.
pub fn get_paginated_now_witness_list(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    not_in_maintenance(s)?;
    now_witnesses(p, s)
}

/// Refuses while the votes are being counted: some are gone and not yet with
/// the witness.
pub fn not_in_maintenance(s: &RpcState) -> Result<(), RpcError> {
    if s.dyn_props.state_flag() == 1 {
        return Err(RpcError::invalid_params(
            "Service temporarily unavailable during maintenance period. Please try again later.",
        ));
    }
    Ok(())
}

fn now_witnesses(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let (offset, limit) = page_params(p);
    Ok(print(&tron_proto::WitnessList { witnesses: witness_page(offset, limit, s)? }, s.visible))
}

/// The witnesses with their votes of now, the most first.
pub fn witness_page(offset: i64, limit: i64, s: &RpcState) -> Result<Vec<tron_proto::Witness>, RpcError> {
    let mut witnesses = witnesses(s)?;
    let votes = s.eth_call_backends.as_ref().map(|b| tron_chainbase::VotesStore::new(b.votes.clone()));
    let votes = votes.map_or_else(|| Ok(Vec::new()), |votes| votes.all());
    let mut cast = std::collections::HashMap::<Vec<u8>, i64>::new();
    for (_, row) in votes.map_err(|e| RpcError::internal(format!("votes scan: {e}")))? {
        for vote in row.old_votes {
            *cast.entry(vote.vote_address).or_default() -= vote.vote_count;
        }
        for vote in row.new_votes {
            *cast.entry(vote.vote_address).or_default() += vote.vote_count;
        }
    }
    for witness in &mut witnesses {
        witness.vote_count += cast.get(&witness.address).unwrap_or(&0);
    }
    // As at a maintenance (java `WitnessStore.sortWitnesses`).
    let by_address = s.dyn_props.allow_consensus_logic_optimization();
    witnesses.sort_by(|a, b| {
        let hash = |w: &tron_proto::Witness| tron_executor::bytestring_hash_code(&w.address);
        let tie = if by_address { b.address.cmp(&a.address) } else { hash(b).cmp(&hash(a)) };
        b.vote_count.cmp(&a.vote_count).then(tie)
    });
    let page = page(offset, limit, witnesses.len() as i64);
    Ok(witnesses.drain(page.start as usize..page.end as usize).collect())
}

/// `getBrokerage(witness_address)`: the part an SR keeps in the current cycle, in
/// percent; 20 where none was set. What it declares holds from the next cycle on.
pub fn get_brokerage(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(json!({ "brokerage": brokerage(&named_address(p)?, s) }))
}

pub fn brokerage(witness: &Address, s: &RpcState) -> i64 {
    let cycle = s.dyn_props.current_cycle_number();
    s.delegation.as_ref().map_or(20, |d| i64::from(d.get_brokerage(cycle, witness)))
}

/// `getReward(address)`.
pub fn get_reward(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(json!({ "reward": int64(reward(&named_address(p)?, s)?) }))
}

/// The allowance of an account and what its votes earned since the last claim
/// (java `MortgageService.queryReward`).
pub fn reward(owner: &Address, s: &RpcState) -> Result<i64, RpcError> {
    let Some(d) = &s.delegation else { return Ok(0) };
    tron_tvm::reward::query_reward_actuator(owner, &s.accounts, d, &s.dyn_props, s.reward_vi.as_deref())
        .map_err(|e| RpcError::internal(format!("reward read: {e}")))
}

/// `getBurnTrx` — total amount of TRX burned by the chain, as tracked
/// in `DynamicPropertiesStore` under `BURN_TRX_AMOUNT`. java wraps the
/// value in `{"burnTrxAmount": n}` (`NumberMessage` JSON), not a bare
/// number.
pub fn get_burn_trx(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(json!({
        "burnTrxAmount": int64(s.dyn_props.get_long(b"BURN_TRX_AMOUNT").unwrap_or(0))
    }))
}

/// `listProposals`.
pub fn list_proposals(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(print(&tron_proto::ProposalList { proposals: proposals(s)? }, s.visible))
}

/// All proposals, the newest first, as java.
pub fn proposals(s: &RpcState) -> Result<Vec<tron_proto::Proposal>, RpcError> {
    let all = s.proposals.as_ref().map_or_else(|| Ok(Vec::new()), |ps| ps.all());
    let all = all.map_err(|e| RpcError::internal(format!("proposal scan: {e}")))?;
    let mut proposals: Vec<_> = all.into_iter().map(|(_, proposal)| proposal).collect();
    proposals.sort_by_key(|proposal| std::cmp::Reverse(proposal.create_time));
    Ok(proposals)
}

/// `getAssetIssueById(id)` — fetch a TRC-10 asset by its 64-bit id.
pub fn get_asset_issue_by_id(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let id = named_number(p, "missing asset id")?;
    Ok(asset(s, id)?.map_or_else(|| json!({}), |asset| print(&asset, s.visible)))
}

/// A token as every answer has it: the free Bandwidth its holders used, as it
/// is now.
fn settled(mut asset: tron_proto::AssetIssueContract, s: &RpcState) -> tron_proto::AssetIssueContract {
    asset.public_free_asset_net_usage = tron_executor::resource::increase_default(
        asset.public_free_asset_net_usage,
        0,
        asset.public_latest_free_net_time,
        s.dyn_props.head_slot(),
    );
    asset
}

pub fn asset(s: &RpcState, id: i64) -> Result<Option<tron_proto::AssetIssueContract>, RpcError> {
    let Some(assets) = &s.assets_v2 else { return Ok(None) };
    let found = assets.get(id).map_err(|e| RpcError::internal(format!("asset read: {e}")))?;
    Ok(found.map(|asset| settled(asset, s)))
}

/// The tokens for which `told` holds.
pub fn assets(
    s: &RpcState,
    told: impl Fn(&tron_proto::AssetIssueContract) -> bool,
) -> Result<Vec<tron_proto::AssetIssueContract>, RpcError> {
    let all = s.assets_v2.as_ref().map_or_else(|| Ok(Vec::new()), |assets| assets.all());
    let all = all.map_err(|e| RpcError::internal(format!("asset scan: {e}")))?;
    let told = all.into_iter().map(|(_, asset)| asset).filter(|asset| told(asset));
    Ok(told.map(|asset| settled(asset, s)).collect())
}

fn print_assets(asset_issue: Vec<tron_proto::AssetIssueContract>, s: &RpcState) -> Value {
    print(&tron_proto::AssetIssueList { asset_issue }, s.visible)
}

/// `getExchangeById(id)` — DEX exchange snapshot.
pub fn get_exchange_by_id(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let exchange = exchange(named_number(p, "missing exchange id")?, s)?;
    Ok(exchange.map_or_else(|| json!({}), |exchange| print(&exchange, s.visible)))
}

pub fn exchange(id: i64, s: &RpcState) -> Result<Option<tron_proto::Exchange>, RpcError> {
    let exchange = s.exchanges_v2.as_ref().map_or(Ok(None), |exchanges| exchanges.get(id));
    exchange.map_err(|e| RpcError::internal(format!("exchange read: {e}")))
}

/// `getNodeInfo`: of java's fields the ones this node knows.
///
/// The connection counts follow java's meaning: active = connections we
/// dialed, passive = connections that dialed us, current = both.
pub fn node_info(s: &RpcState) -> Result<tron_proto::protocol::NodeInfo, RpcError> {
    let (active, passive) = s
        .metrics
        .as_ref()
        .map(|m| (m.active_peers(), m.p2p_inbound_peers()))
        .unwrap_or((0, 0));
    let block = |number: i64| {
        let id = s.block_index.get(number).map(|id| hex::encode(id.as_bytes())).unwrap_or_default();
        format!("Num:{number},ID:{id}")
    };
    Ok(tron_proto::protocol::NodeInfo {
        block: block(applied_head(s)?),
        solidity_block: block(final_head(s)?),
        current_connect_count: (active + passive) as i32,
        active_connect_count: active as i32,
        passive_connect_count: passive as i32,
        peer_info_list: s.network.peers(),
        config_node_info: Some(tron_proto::protocol::node_info::ConfigNodeInfo {
            code_version: tron_types::CODE_VERSION.into(),
            support_constant: s.support_constant,
            ..Default::default()
        }),
        ..Default::default()
    })
}

/// Under the names of java's `NodeInfo` class, which are not all those of the
/// message; what is not known is left out.
pub fn get_node_info(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let info = node_info(s)?;
    let peer = |peer: &crate::network::PeerInfo| {
        let mut told = json!({
            "host": peer.host,
            "port": peer.port,
            "active": peer.is_active,
            "needSyncFromPeer": peer.need_sync_from_peer,
            "needSyncFromUs": peer.need_sync_from_us,
            "lastBlockUpdateTime": peer.last_block_update_time,
        });
        if !peer.head_block_we_both_have.is_empty() {
            told["headBlockWeBothHave"] = json!(peer.head_block_we_both_have);
        }
        told
    };
    Ok(json!({
        "block": info.block,
        "solidityBlock": info.solidity_block,
        "currentConnectCount": info.current_connect_count,
        "activeConnectCount": info.active_connect_count,
        "passiveConnectCount": info.passive_connect_count,
        "peerList": info.peer_info_list.iter().map(peer).collect::<Vec<_>>(),
        "configNodeInfo": {
            "codeVersion": tron_types::CODE_VERSION,
            "supportConstant": s.support_constant,
        },
    }))
}

/// `/monitor/getstatsinfo` — operational snapshot for dashboards.
/// Mirrors java-tron's `MetricsInfo` top-level shape (interval, node,
/// blockchain, net). Returns whatever we can populate from
/// `RpcState.metrics` + `dyn_props`; absent fields default to zero
/// rather than being omitted so the schema is stable.
pub fn get_stats_info(_p: &Value, s: &RpcState) -> Value {
    let interval = s
        .metrics
        .as_ref()
        .map(|m| m.uptime_secs() as i64)
        .unwrap_or(0);
    let head_num = s.dyn_props.latest_block_header_number().unwrap_or(0);
    let head_ts = s.dyn_props.latest_block_header_timestamp().unwrap_or(0);
    let solid = s
        .dyn_props
        .latest_solidified_block_num()
        .unwrap_or(0);
    let (blocks_applied, blocks_rejected_validation, blocks_rejected_execution, peer_failures, rpc_total, rate_limited) =
        match s.metrics.as_ref() {
            Some(m) => (
                m.sync_blocks_applied(),
                m.sync_blocks_rejected_validation(),
                m.sync_blocks_rejected_execution(),
                m.sync_peer_failures(),
                m.rpc_requests_total(),
                m.p2p_rate_limited(),
            ),
            None => (0, 0, 0, 0, 0, 0),
        };
    json!({
        "interval": interval,
        "node": {
            "ip": "",
            "nodeType": 0,
            "version": tron_types::CODE_VERSION,
            "hostname": "",
        },
        "blockchain": {
            "headBlockNum": head_num,
            "headBlockTimestamp": head_ts,
            "solidifiedBlockNum": solid,
            "blocksApplied": blocks_applied,
            "blocksRejectedValidation": blocks_rejected_validation,
            "blocksRejectedExecution": blocks_rejected_execution,
        },
        "net": {
            "peerFailures": peer_failures,
            "rpcRequestsTotal": rpc_total,
            "p2pRateLimited": rate_limited,
        },
    })
}

/// `getBandwidthPrices` / `getEnergyPrices` — TRON's historic price
/// schedule, served verbatim from the persisted `*_PRICE_HISTORY`
/// strings (`unix_ms:price` pairs, comma-joined; appended by every
/// price-change proposal since genesis). Clients compute
/// historic fees from it.
pub fn get_bandwidth_prices(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(json!({ "prices": s.dyn_props.bandwidth_price_history() }))
}

pub fn get_energy_prices(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(json!({ "prices": s.dyn_props.energy_price_history() }))
}

// =============================================================================
// What is computed when an account is read
// =============================================================================

/// Convert a stored resource-consume *slot* to the wall-clock millisecond
/// timestamp java-tron's `Wallet.getAccount` emits: `genesis + 3000 * slot`
/// (java-tron `Wallet.java`). We store `latest_consume_time(_for_energy)` /
/// `latest_consume_free_time` as slots (`(blockTs - genesis)/3000`, matching
/// java's internal `getHeadSlot()`), but java rewrites them to ms on RPC
/// output — so we must too, or the field reads ~3000x too small.
fn consume_slot_to_ms(slot: i64, genesis_ms: i64) -> i64 {
    const BLOCK_PRODUCED_INTERVAL_MS: i64 = 3_000;
    genesis_ms + BLOCK_PRODUCED_INTERVAL_MS * slot
}

/// java's `updateUsage`, which it runs on an account before every answer: the
/// usage as it is now, and the windows it is counted over, which are written
/// also to an account that never used anything.
fn apply_read_usage_recovery(
    account: &mut tron_proto::Account,
    dp: &tron_chainbase::DynamicPropertiesStore,
) {
    use tron_executor::resource::{increase_default, update_usage, ResourceGates, ResourceKind};
    let now_slot = dp.head_slot();
    let gates = ResourceGates {
        support_unfreeze_delay: dp.support_unfreeze_delay(),
        support_allow_cancel_all_unfreeze_v2: dp.support_allow_cancel_all_unfreeze_v2(),
    };
    for kind in [ResourceKind::Bandwidth, ResourceKind::Energy] {
        update_usage(account, kind, now_slot, gates, dp.allow_harden_resource_calculation());
    }
    account.free_net_usage =
        increase_default(account.free_net_usage, 0, account.latest_consume_free_time, now_slot);
    // Run after the merge of the assets, whose balances give the keys.
    account.free_asset_net_usage_v2 = materialized_asset_net_usage(account, now_slot);
}

/// Materialize the per-asset `free_asset_net_usageV2` map java's `updateUsage`
/// produces: one decayed entry for every asset the account holds (its merged
/// `asset_v2` keys) ∪ any existing usage key, recovered (default window) via
/// that asset's `latest_asset_operation_timeV2`. Assets never used for free
/// bandwidth still get a (zero) entry, matching java.
fn materialized_asset_net_usage(
    account: &tron_proto::Account,
    now_slot: i64,
) -> std::collections::BTreeMap<String, i64> {
    use tron_executor::resource::increase_default;
    let mut keys: std::collections::BTreeSet<String> = account.asset_v2.keys().cloned().collect();
    keys.extend(account.free_asset_net_usage_v2.keys().cloned());
    let mut out = std::collections::BTreeMap::new();
    for k in keys {
        let old = account.free_asset_net_usage_v2.get(&k).copied().unwrap_or(0);
        let last = account.latest_asset_operation_time_v2.get(&k).copied().unwrap_or(0);
        out.insert(k, increase_default(old, 0, last, now_slot));
    }
    out
}


/// java-tron's `Wallet.sortFrozenV2List`: one `FreezeV2` per ResourceCode in
/// canonical order (BANDWIDTH=0, ENERGY=1, TRON_POWER=2; UNRECOGNIZED skipped),
/// carrying the stored amount for that resource or 0 if absent. Always three
/// entries, regardless of what's actually frozen.
fn padded_frozen_v2(a: &tron_proto::Account) -> Vec<tron_proto::account::FreezeV2> {
    [0_i32, 1, 2]
        .iter()
        .map(|&code| {
            let amount = a
                .frozen_v2
                .iter()
                .find(|f| f.r#type == code)
                .map(|f| f.amount)
                .unwrap_or(0);
            tron_proto::account::FreezeV2 { r#type: code, amount }
        })
        .collect()
}


/// What java's `Wallet.getAccountById` makes of a stored account: the balances
/// of its tokens merged in, the usage as it is now, the times of use as
/// milliseconds.
pub fn apply_account_transforms(
    account: &mut tron_proto::Account,
    dyn_props: &tron_chainbase::DynamicPropertiesStore,
    account_assets: Option<&tron_chainbase::AccountAssetStore>,
    genesis_ms: i64,
) {
    if let Some(store) = account_assets {
        store.import_all_asset(account);
    }
    apply_read_usage_recovery(account, dyn_props);
    account.latest_consume_time = consume_slot_to_ms(account.latest_consume_time, genesis_ms);
    account.latest_consume_free_time =
        consume_slot_to_ms(account.latest_consume_free_time, genesis_ms);
    let resource = account.account_resource.get_or_insert_with(Default::default);
    resource.latest_consume_time_for_energy =
        consume_slot_to_ms(resource.latest_consume_time_for_energy, genesis_ms);
}

/// java's `Wallet.getAccount`: the same, with a row of `frozenV2` for every
/// resource.
pub fn apply_get_account_transforms(
    account: &mut tron_proto::Account,
    dyn_props: &tron_chainbase::DynamicPropertiesStore,
    account_assets: Option<&tron_chainbase::AccountAssetStore>,
    genesis_ms: i64,
) {
    apply_account_transforms(account, dyn_props, account_assets, genesis_ms);
    account.frozen_v2 = padded_frozen_v2(account);
}

// =============================================================================
// eth_call + eth_estimateGas — read-only TVM execution
// =============================================================================

/// Build a fresh `VmStores` whose every backend is a `SessionBackend`
/// wrapping the live backends. The caller runs the EVM against it and
/// then drops the session — all writes are discarded. Public so other
/// crates (e.g. `tron-grpc`) can stand up the same read-only EVM
/// environment used by `eth_call`.
pub fn build_call_vm_stores(b: &crate::state::EthCallBackends) -> tron_tvm::execute::VmStores {
    use std::sync::Arc;
    use tron_chainbase::{
        AccountStore, CodeStore, ContractStateStore, ContractStore, DelegatedResourceStore,
        DelegationStore, DynamicPropertiesStore, SessionBackend, StorageRowStore, VotesStore, WitnessStore,
    };
    let session = |be: &Arc<dyn tron_chainbase::KvBackend>| {
        Arc::new(SessionBackend::new(be.clone())) as Arc<dyn tron_chainbase::KvBackend>
    };
    tron_tvm::execute::VmStores {
        accounts: Arc::new(AccountStore::new(session(&b.accounts))),
        code: Arc::new(CodeStore::new(session(&b.code))),
        storage: Arc::new(StorageRowStore::new(session(&b.storage))),
        witnesses: Arc::new(WitnessStore::new(session(&b.witnesses))),
        contract_state: Arc::new(ContractStateStore::new(session(&b.contract_state))),
        dynamic_properties: Arc::new(DynamicPropertiesStore::new(session(&b.dyn_props))),
        delegated_resources: Arc::new(DelegatedResourceStore::new(session(&b.delegated_resources))),
        // Read-only call path: the RPC-only DelegatedResourceAccountIndex is
        // never consulted and the session is discarded, so leave it unset and
        // the DELEGATE/UNDELEGATE bridges skip the index write.
        delegated_resource_account_index: None,
        delegation: Arc::new(DelegationStore::new(session(&b.delegation))),
        block_index: b
            .block_index
            .as_ref()
            .map(|bi| Arc::new(tron_chainbase::BlockIndexStore::new(session(bi)))),
        contracts: Some(Arc::new(ContractStore::new(session(&b.contracts)))),
        // Simulate native voting against this request's overlay too. The VM may
        // update votes/accounts/reward markers, but dropping these sessions must
        // never persist those changes to the selected latest/solid/archive view.
        votes: Some(Arc::new(VotesStore::new(session(&b.votes)))),
        // Constant calls CAN hit the RewardBalance precompile; the
        // eth-call backends don't carry reward-vi (no consensus impact).
        reward_vi: None,
        // Read-only path: deletions never persist (session discarded).
        abi: None,
    }
}

/// Dispatch a read-only `TriggerSmartContract` through `tron-tvm`. When
/// `state.constant_call_timeout_ms > 0`, routes through
/// `execute_trigger_with_deadline` so the inspector preempts the VM
/// mid-execution if the wall-clock budget elapses. Otherwise routes
/// through `execute_trigger_with_gas_cap` (no deadline overhead).
/// java-tron's `vm.constantCallTimeoutMs` plumbing terminates here.
pub fn dispatch_constant_trigger(
    s: &RpcState,
    vm_stores: &tron_tvm::execute::VmStores,
    block_env: tron_tvm::execute::VmBlockEnv,
    trigger: &tron_proto::TriggerSmartContract,
    energy_limit: u64,
) -> (tron_tvm::execute::VmOutcome, u64) {
    // The gas-cap override becomes revm's `CfgEnv::tx_gas_limit_cap`. A
    // constant call's `energy_limit` can be `maxEnergyLimitForConstant`
    // (100M), which exceeds the operator's `eth_call_gas_cap` default
    // (50M) — revm would then reject the tx with
    // `TxGasLimitGreaterThanCap`. Lift the cap to at least the budget we
    // chose so the explicit constant-call ceiling is honoured.
    let gas_cap = energy_limit.max(s.eth_call_gas_cap);
    if s.constant_call_timeout_ms > 0 {
        let timeout_ms = s.constant_call_timeout_ms as u64;
        let deadline = std::time::Instant::now()
            + std::time::Duration::from_millis(timeout_ms);
        let (outcome, _traces, energy_penalty) = tron_tvm::execute::execute_trigger_with_deadline(
            vm_stores,
            block_env,
            trigger,
            energy_limit,
            gas_cap,
            deadline,
            timeout_ms,
        );
        return (outcome, energy_penalty);
    }
    let (outcome, _traces, energy_penalty) = tron_tvm::execute::execute_trigger_with_gas_cap(
        vm_stores,
        block_env,
        trigger,
        energy_limit,
        gas_cap,
    );
    (outcome, energy_penalty)
}

/// Decode an `eth_call` "TransactionRequest" JSON-RPC object.
#[derive(Debug)]
struct EthCallRequest {
    from: [u8; 21],
    to: [u8; 21],
    data: Vec<u8>,
    value: i64,
    gas: u64,
}

fn parse_eth_call_request(p: &Value, gas_cap: u64) -> Result<EthCallRequest, RpcError> {
    let obj = p
        .get(0)
        .and_then(|v| v.as_object())
        .ok_or_else(|| RpcError::invalid_params("missing call object"))?;
    let to_str = obj
        .get("to")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing `to`"))?;
    let to = parse_eth_address(to_str)?.as_bytes().to_owned();
    let mut to_arr = [0u8; 21];
    to_arr.copy_from_slice(&to);

    // `from` is optional; default to a zero-prefix TRON address.
    let from_arr = match obj.get("from").and_then(|v| v.as_str()) {
        Some(s) => {
            let a = parse_eth_address(s)?.as_bytes().to_owned();
            let mut buf = [0u8; 21];
            buf.copy_from_slice(&a);
            buf
        }
        None => {
            let mut buf = [0u8; 21];
            buf[0] = 0x41;
            buf
        }
    };
    let data = match obj.get("data").or_else(|| obj.get("input")).and_then(|v| v.as_str()) {
        Some(s) => parse_hex_bytes(s)?,
        None => Vec::new(),
    };
    let value = obj
        .get("value")
        .and_then(|v| v.as_str())
        .map(parse_hex_quantity)
        .transpose()?
        .unwrap_or(0) as i64;
    // Clamp the caller-supplied gas to the operator-configured
    // `eth_call_gas_cap`. revm's default cap is
    // `eip7825::TX_GAS_LIMIT_CAP` (16_777_216); we override to
    // `gas_cap` per-call so heavy DEX-simulation reads can succeed
    // (java-tron's HTTP `triggerConstantContract` accepts arbitrary
    // fee_limit). Producers / write-path executors keep the default
    // — only this read-only path lifts the cap.
    let default_gas = (gas_cap.saturating_sub(1_000_000)).min(15_000_000);
    let gas = obj
        .get("gas")
        .and_then(|v| v.as_str())
        .map(parse_hex_quantity)
        .transpose()?
        .map(|g| g as u64)
        .unwrap_or(default_gas)
        .min(gas_cap);
    Ok(EthCallRequest {
        from: from_arr,
        to: to_arr,
        data,
        value,
        gas,
    })
}

/// What `eth_call` and `eth_estimateGas` are to run (java `CallArguments`). As
/// in java-tron `gas`, `gasPrice` and `nonce` mean nothing here.
struct CallArguments<'a>(&'a serde_json::Map<String, Value>);

impl<'a> CallArguments<'a> {
    fn of(p: &'a Value) -> Result<Self, RpcError> {
        let object = p.get(0).and_then(Value::as_object);
        object.map(Self).ok_or_else(|| RpcError::invalid_params("invalid params"))
    }

    fn text(&self, name: &str) -> Option<&'a str> {
        self.0.get(name).and_then(Value::as_str)
    }

    fn from(&self) -> Result<Address, RpcError> {
        const NOBODY: &str = "0x0000000000000000000000000000000000000000";
        address_of(self.text("from").or(Some(NOBODY)))
    }

    fn value(&self) -> Result<i64, RpcError> {
        self.quantity("value")
    }

    /// Zero if it is not there (java `JsonRpcApiUtil.parseQuantityValue`).
    fn quantity(&self, name: &str) -> Result<i64, RpcError> {
        let Some(text) = self.text(name).filter(|text| !text.is_empty()) else { return Ok(0) };
        let value = text.strip_prefix("0x").and_then(|digits| i64::from_str_radix(digits, 16).ok());
        match value {
            None => Err(RpcError::invalid_params("invalid param value: invalid hex number")),
            Some(value) if value < 0 => Err(RpcError::invalid_params("invalid param value: negative")),
            Some(value) => Ok(value),
        }
    }

    /// `input`, or `data` if there is none. Both have to be right.
    fn data(&self) -> Result<Vec<u8>, RpcError> {
        let bytes = |name: &str, strict: bool| {
            let Some(text) = self.text(name) else { return Ok(None) };
            let ok = !strict || text.is_empty() || (text.starts_with("0x") && text.len() % 2 == 0);
            let bytes = loose_hex(text).filter(|_| ok);
            bytes.map(Some).ok_or_else(|| {
                RpcError::invalid_params(format!("invalid hex string for \"{name}\""))
            })
        };
        let input = bytes("input", true)?;
        let data = bytes("data", false)?;
        Ok(input.or(data).unwrap_or_default())
    }
}

/// Runs a call, or without `to` the creation of a contract, on the last block
/// and leaves no trace of it (java `Wallet.triggerConstantContract`).
fn run_call(
    s: &RpcState,
    b: &crate::state::EthCallBackends,
    from: &Address,
    to: Option<&Address>,
    value: i64,
    data: &[u8],
    energy: u64,
) -> tron_tvm::execute::VmOutcome {
    let vm_stores = build_call_vm_stores(b);
    let block_env = tron_tvm::execute::VmBlockEnv {
        block_number: s.dyn_props.latest_block_header_number().unwrap_or(0),
        block_timestamp_ms: s.dyn_props.latest_block_header_timestamp().unwrap_or(0),
        ..Default::default()
    };
    let owner_address = from.as_bytes().to_vec();
    if let Some(to) = to {
        let trigger = tron_proto::TriggerSmartContract {
            owner_address,
            contract_address: to.as_bytes().to_vec(),
            call_value: value,
            data: data.to_vec(),
            ..Default::default()
        };
        return dispatch_constant_trigger(s, &vm_stores, block_env, &trigger, energy).0;
    }
    let create = tron_proto::CreateSmartContract {
        new_contract: Some(tron_proto::SmartContract {
            origin_address: owner_address.clone(),
            bytecode: data.to_vec(),
            call_value: value,
            consume_user_resource_percent: 100,
            origin_energy_limit: 1,
            ..Default::default()
        }),
        owner_address,
        ..Default::default()
    };
    tron_tvm::execute::execute_create(&vm_stores, block_env, &create, &[0; 32], energy)
}

/// What a call returned and the Energy it used, or why it failed (java
/// `TronJsonRpcImpl.requireExecutionSuccess`).
fn call_result(outcome: tron_tvm::execute::VmOutcome) -> Result<(Vec<u8>, u64), RpcError> {
    use tron_tvm::execute::VmOutcome;
    match outcome {
        VmOutcome::Success { return_data, energy_used, .. } => Ok((return_data.to_vec(), energy_used)),
        VmOutcome::Revert { return_data, .. } => Err(RpcError::revert(&return_data)),
        VmOutcome::TransferFailed { reason, .. } | VmOutcome::Halt { reason, .. } => {
            Err(RpcError::server_error(reason.to_string()))
        }
        VmOutcome::CallTokenIgnored { .. } => {
            Err(RpcError::server_error("CALLTOKEN at top-level is not supported"))
        }
        VmOutcome::PreflightError(msg) => Err(RpcError::invalid_request(msg)),
        VmOutcome::StoreFailed(e) => Err(RpcError::internal(e)),
        VmOutcome::Timeout { deadline_ms, .. } => {
            Err(RpcError::server_error(format!("constant call timed out after {deadline_ms}ms")))
        }
    }
}

/// `eth_call(callObject, block)` — what a contract returns to a call (java
/// `TronJsonRpcImpl.getCall`).
pub fn eth_call(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let Some(b) = &s.eth_call_backends else {
        return Err(RpcError::internal(
            "eth_call not available: server built without EVM call backends",
        ));
    };
    let call = CallArguments::of(p)?;
    require_call_block(p, 1, s)?;
    let from = call.from()?;
    let to = address_of(call.text("to"))?;
    let (value, data) = (call.value()?, call.data()?);
    if !is_contract(b, to.as_bytes())? {
        return Err(RpcError::invalid_request("Smart contract is not exist."));
    }
    let outcome = run_call(s, b, &from, Some(&to), value, &data, s.eth_call_gas_cap);
    Ok(Value::String(hex_bytes(&call_result(outcome)?.0)))
}

/// `eth_estimateGas(callObject)` — the Energy a call or the creation of a
/// contract uses; with `[vm] estimate_energy` what it needs, as
/// `/wallet/estimateenergy` finds it. A transfer of TRX uses none (java
/// `TronJsonRpcImpl.estimateGas`).
pub fn eth_estimate_gas(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let Some(b) = &s.eth_call_backends else {
        return Err(RpcError::internal(
            "eth_estimateGas not available: server built without EVM call backends",
        ));
    };
    let call = CallArguments::of(p)?;
    // java-tron takes no block here. Libraries send one, and it can only be the last.
    if p.get(1).is_some() {
        require_call_block(p, 1, s)?;
    }
    let from = call.from()?;
    let data = call.data()?;
    let to = match call.text("to") {
        None | Some("" | "0x") if data.is_empty() => {
            return Err(RpcError::invalid_request("invalid json request"));
        }
        None | Some("" | "0x") => None,
        to => Some(address_of(to)?),
    };
    if let Some(to) = to.as_ref() {
        if !is_contract(b, to.as_bytes())? {
            if call.text("value").unwrap_or_default().is_empty() {
                return Err(RpcError::invalid_request("invalid json request: invalid value"));
            }
            let transfer = tron_proto::TransferContract {
                owner_address: from.as_bytes().to_vec(),
                to_address: to.as_bytes().to_vec(),
                amount: call.value()?,
            };
            return match tron_actuator::validate_transfer(&s.accounts, s.contracts.as_deref(), &s.dyn_props, &transfer) {
                Ok(()) => Ok(json!("0x0")),
                Err(e) => Err(RpcError::invalid_request(e.to_string())),
            };
        }
    }
    // For a call java-tron gives a wrong value the code of a failed one.
    let value = call.value().map_err(|e| RpcError::server_error(e.message))?;
    let run = |energy: u64| run_call(s, b, &from, to.as_ref(), value, &data, energy);

    if !s.estimate_energy {
        return Ok(json!(hex_u64(call_result(run(s.eth_call_gas_cap))?.1)));
    }
    let energy_fee = constant_call_energy_fee(s);
    let mut last = None;
    let needed = estimate_energy_search(
        energy_fee,
        s.max_fee_limit,
        s.estimate_energy_max_retry,
        |fee_limit| {
            let outcome = run(((fee_limit / energy_fee) as u64).min(s.eth_call_gas_cap));
            let probe = outcome_to_estimate_probe(&outcome);
            last = Some(outcome);
            probe
        },
    )
    .map_err(|e| RpcError::server_error(e.message))?;
    match (needed, last) {
        (Some(energy), _) => Ok(json!(hex_i64(energy))),
        (None, Some(failed)) => call_result(failed).map(|(_, energy)| json!(hex_u64(energy))),
        (None, None) => Err(RpcError::server_error("estimate failed")),
    }
}

// =============================================================================
// debug_* / trace_* — EVM-level trace surface
// =============================================================================
//
// Geth's `debug_trace*` family + parity's `trace_*` family. Both
// re-execute a tx/call against the *current* state and surface either
// per-opcode struct logs (default) or a call tree (`callTracer`).
//
// **State-at-block semantics**: a strict implementation traces
// against the chain state *just before* the tx was originally applied.
// We don't have per-tx state snapshots, so we run against current
// state. For pure read-only contracts and contracts that don't
// depend on historical state (the common case for explorers), the
// result is identical. For contracts whose behaviour depends on
// state that changed between the original apply and now, the trace
// will diverge — documented as a known limitation, matches the
// behaviour of every other "lite" EVM tracer.

fn parse_trace_options(p: &Value, idx: usize) -> tron_tvm::tracer::TracerOptions {
    let mut opts = tron_tvm::tracer::TracerOptions::default();
    let Some(Value::Object(obj)) = p.get(idx) else {
        return opts;
    };
    if let Some(Value::String(name)) = obj.get("tracer") {
        if name == "callTracer" {
            opts.call_tracer_only = true;
        }
    }
    if let Some(Value::Bool(b)) = obj.get("disableStack") {
        opts.disable_stack = *b;
    }
    if let Some(Value::Bool(b)) = obj.get("disableMemory") {
        opts.disable_memory = *b;
    }
    if let Some(Value::Bool(b)) = obj.get("disableStorage") {
        opts.disable_storage = *b;
    }
    opts
}

fn render_struct_logs(logs: &[tron_tvm::tracer::StructLog]) -> Value {
    Value::Array(
        logs.iter()
            .map(|l| {
                let stack: Vec<Value> = l
                    .stack
                    .iter()
                    .map(|w| Value::String(format!("0x{:064x}", w)))
                    .collect();
                json!({
                    "pc": l.pc,
                    "op": l.op_name,
                    "gas": l.gas,
                    "gasCost": l.gas_cost,
                    "depth": l.depth,
                    "stack": stack,
                    "error": l.error,
                })
            })
            .collect(),
    )
}

fn render_call_frame(frame: &tron_tvm::tracer::CallFrame) -> Value {
    json!({
        "type": frame.call_type,
        "from": format!("0x{}", hex::encode(frame.from)),
        "to": frame.to.map(|a| format!("0x{}", hex::encode(a))),
        "value": format!("0x{:x}", frame.value),
        "gas": format!("0x{:x}", frame.gas),
        "gasUsed": format!("0x{:x}", frame.gas_used),
        "input": format!("0x{}", hex::encode(&frame.input)),
        "output": format!("0x{}", hex::encode(&frame.output)),
        "error": frame.error,
        "calls": Value::Array(frame.calls.iter().map(render_call_frame).collect()),
    })
}

fn build_trace_for_call(
    s: &RpcState,
    req: &EthCallRequest,
    options: tron_tvm::tracer::TracerOptions,
) -> Result<Value, RpcError> {
    let Some(b) = &s.eth_call_backends else {
        return Err(RpcError::internal(
            "tracer not available: server built without EVM call backends",
        ));
    };
    let vm_stores = build_call_vm_stores(b);
    let block_env = tron_tvm::execute::VmBlockEnv {
        block_number: s.dyn_props.latest_block_header_number().unwrap_or(0),
        block_timestamp_ms: s.dyn_props.latest_block_header_timestamp().unwrap_or(0), ..Default::default()
    };
    let trigger = tron_proto::TriggerSmartContract {
        owner_address: req.from.to_vec(),
        contract_address: req.to.to_vec(),
        call_value: req.value,
        data: req.data.clone(),
        call_token_value: 0,
        token_id: 0,
    };
    let call_tracer_only = options.call_tracer_only;
    let tracer = tron_tvm::tracer::StructLogTracer::new(options);
    let (outcome, _internal, tracer) = tron_tvm::execute::execute_trigger_with_tracer(
        &vm_stores,
        block_env,
        &trigger,
        req.gas,
        s.eth_call_gas_cap,
        tracer,
    );
    let (struct_logs, call_frames) = tracer.into_outputs();
    let gas_used = match &outcome {
        tron_tvm::execute::VmOutcome::Success { energy_used, .. }
        | tron_tvm::execute::VmOutcome::Revert { energy_used, .. }
        | tron_tvm::execute::VmOutcome::Halt { energy_used, .. } => *energy_used,
        _ => 0,
    };
    let (failed, return_value) = match &outcome {
        tron_tvm::execute::VmOutcome::Success { return_data, .. } => {
            (false, hex::encode(return_data))
        }
        tron_tvm::execute::VmOutcome::Revert { return_data, .. } => (true, hex::encode(return_data)),
        _ => (true, String::new()),
    };
    if call_tracer_only {
        // Top-level frame: the tx is itself a CALL. The tracer's
        // call hook DIDN'T fire for the top-level (revm only calls
        // it on nested), so synthesise the outer frame here.
        let outer = json!({
            "type": "CALL",
            "from": format!("0x{}", hex::encode(req.from)),
            "to": format!("0x{}", hex::encode(req.to)),
            "value": format!("0x{:x}", req.value.max(0) as u64),
            "gas": format!("0x{:x}", req.gas),
            "gasUsed": format!("0x{:x}", gas_used),
            "input": format!("0x{}", hex::encode(&req.data)),
            "output": format!("0x{}", return_value),
            "error": if failed { Some("execution failed") } else { None },
            "calls": Value::Array(call_frames.iter().map(render_call_frame).collect()),
        });
        return Ok(outer);
    }
    Ok(json!({
        "gas": gas_used,
        "failed": failed,
        "returnValue": return_value,
        "structLogs": render_struct_logs(&struct_logs),
    }))
}

/// `debug_traceCall(callObj, blockTag, options)` — geth's tracer
/// applied to an arbitrary call. Default tracer = structLogger;
/// pass `{"tracer": "callTracer"}` for the call tree.
pub fn debug_trace_call(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let req = parse_eth_call_request(p, s.eth_call_gas_cap)?;
    // blockTag at index 1 is ignored — we always trace against
    // current state. options at index 2 (or 1 if only 2 args).
    let options_idx = if p.get(2).is_some() { 2 } else { 1 };
    let options = parse_trace_options(p, options_idx);
    build_trace_for_call(s, &req, options)
}

/// `debug_traceTransaction(hash, options)` — fetch the tx by hash,
/// re-execute its first contract through the tracer.
pub fn debug_trace_transaction(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let hash_str = p
        .get(0)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing tx hash"))?;
    let bytes = parse_hex_bytes(hash_str)?;
    if bytes.len() != 32 {
        return Err(RpcError::invalid_params("tx hash must be 32 bytes"));
    }
    let mut tx_id = [0u8; 32];
    tx_id.copy_from_slice(&bytes);
    // With the block it runs upon, by which an earlier state is found; without for a
    // transaction the store has by itself.
    let (transaction, upon) = match included(&tx_id, .., s)? {
        Included::In(number, transaction, _) => {
            // By now there may be another block at this height.
            let row = block_at(number, s)?.filter(|(_, row)| row.tx_ids.contains(&tx_id));
            let (id, row) = row.ok_or_else(branch_changing)?;
            (transaction, Some(block_before(&id, &row.block)))
        }
        Included::ByItself(transaction, _) => (transaction, None),
        Included::Pruned(..) => return Err(pruned()),
        Included::Nowhere => {
            let message = format!("transaction not found in store: 0x{}", hex::encode(tx_id));
            return Err(RpcError::internal(message));
        }
    };
    let call = call_of(&transaction, s.eth_call_gas_cap).map_err(|none| RpcError::internal(none.why()))?;
    let mut traces = traces_upon(upon, &[call], parse_trace_options(p, 1), s)?;
    Ok(traces.remove(0))
}

/// The height and the id of the block before this one, which has the state it ran on.
type BlockBefore = (i64, Vec<u8>);

fn block_before(id: &tron_types::BlockId, block: &tron_proto::Block) -> BlockBefore {
    let header = block.block_header.as_ref().and_then(|header| header.raw_data.as_ref());
    (id.num() as i64 - 1, header.map_or_else(Vec::new, |raw| raw.parent_hash.clone()))
}

/// Why there is no call of a transaction to trace.
enum NoCall {
    /// Its kind is known, and has no trace.
    NotTraced(String),
    /// What is stored of it does not tell what it called.
    Unreadable(String),
}

impl NoCall {
    fn why(self) -> String {
        match self {
            NoCall::NotTraced(why) | NoCall::Unreadable(why) => why,
        }
    }
}

/// The contract call of a transaction.
fn call_of(transaction: &tron_proto::Transaction, gas: u64) -> Result<EthCallRequest, NoCall> {
    let missing = |what: &str| NoCall::Unreadable(format!("stored tx has {what}; cannot trace"));
    let raw = transaction.raw_data.as_ref().ok_or_else(|| missing("no raw_data"))?;
    let contract = raw.contract.first().ok_or_else(|| missing("no contracts"))?;
    use tron_proto::transaction::contract::ContractType;
    let ty = ContractType::try_from(contract.r#type)
        .map_err(|_| NoCall::Unreadable(format!("unknown contract type {}", contract.r#type)))?;
    // Only `TriggerSmartContract` is traced.
    if ty != ContractType::TriggerSmartContract {
        return Err(NoCall::NotTraced(format!("cannot trace non-VM contract type {ty:?}")));
    }
    let parameter = contract.parameter.as_ref().ok_or_else(|| missing("no parameter"))?;
    // Lenient decode (java's generated-parser skip-unknown semantics) so a tx
    // java commits — even with a malformed-but-skippable parameter — can be
    // traced instead of erroring here.
    let trigger = tron_proto::decode_lenient::<tron_proto::TriggerSmartContract>(parameter.value.as_slice())
        .map_err(|e| NoCall::Unreadable(format!("decode TriggerSmartContract: {e}")))?;
    let address = |bytes: &[u8]| bytes.try_into().map_err(|_| missing("an address that is not 21 bytes long"));
    Ok(EthCallRequest {
        from: address(&trigger.owner_address)?,
        to: address(&trigger.contract_address)?,
        data: trigger.data,
        value: trigger.call_value,
        gas,
    })
}

/// Runs the calls of one block again, each on the state after the block before, as far as the
/// archive has it — "what did this tx do when it ran", not "re-run it against latest state".
/// Block-boundary granularity (ignores intra-block preceding-tx effects) is exact for the common
/// single-VM-tx-per-target case and is the granularity the archive captures. Where the archive
/// is absent, closed or does not go there, they run on the state of now. `tracedAtHeight` in
/// each says which it was: the height, or null for now.
///
/// That is chosen once and for all of them. What has begun on the earlier state is told of that
/// one, as one reading of the archive, or not at all.
fn traces_upon(
    upon: Option<BlockBefore>,
    calls: &[EthCallRequest],
    options: tron_tvm::tracer::TracerOptions,
    s: &RpcState,
) -> Result<Vec<Value>, RpcError> {
    if calls.is_empty() {
        return Ok(Vec::new());
    }
    let on = |state: &RpcState, height: Option<i64>| {
        let traced = |call| {
            let mut trace = build_trace_for_call(state, call, options)?;
            trace["tracedAtHeight"] = json!(height);
            Ok(trace)
        };
        calls.iter().map(traced).collect::<Result<Vec<_>, RpcError>>()
    };
    let Some(((height, id), archive)) = upon.zip(s.archive.as_ref()) else { return on(s, None) };
    if !archive.coverage()?.is_some_and(|(base, head)| (base..=head).contains(&height)) {
        return on(s, None);
    }
    let read = archive.read_at(s, height, |at_state, ticket| {
        if ticket.block_id()?.is_none_or(|of| of != id) {
            return Err(branch_changing());
        }
        on(at_state, Some(height))
    });
    use tron_index::IndexError as E;
    read.map_err(|e| match e {
        // It went there a moment ago.
        E::OutOfCoverage { .. } | E::NoCoverage => E::Overtaken,
        e => e,
    })?
}

/// `params[0]`, the number or the hash of a block of the chain: its transactions, and the trace
/// of each or why there is none. All of this very block, whatever is at its height
/// meanwhile.
fn traces_of_block(
    p: &Value,
    options: tron_tvm::tracer::TracerOptions,
    s: &RpcState,
) -> Result<Vec<([u8; 32], Result<Value, NoCall>)>, RpcError> {
    let arg = p
        .get(0)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing block number or hash"))?;
    let id = if arg.len() == "0x".len() + 64 {
        let id = tron_types::BlockId::from_raw(parse_hash(arg)?);
        if !in_chain(&id, s)? {
            return Err(RpcError::internal("the block is not in the chain"));
        }
        id
    } else {
        let num = parse_hex_quantity(arg)? as i64;
        s.block_index
            .get(num)
            .map_err(|e| RpcError::internal(format!("block_index lookup failed: {e:?}")))?
    };
    let (block, tx_ids) = s
        .blocks
        .get_with_tx_ids(&id)
        .map_err(|e| RpcError::internal(format!("block lookup failed: {e:?}")))?;
    let mut calls = Vec::new();
    let mut nothing = Vec::new();
    for transaction in &block.transactions {
        match call_of(transaction, s.eth_call_gas_cap) {
            Ok(call) => {
                calls.push(call);
                nothing.push(None);
            }
            Err(none) => nothing.push(Some(none)),
        }
    }
    let mut traces = traces_upon(Some(block_before(&id, &block)), &calls, options, s)?.into_iter();
    let traced = nothing.into_iter().map(|none| none.map_or_else(|| Ok(traces.next().expect("one of each call")), Err));
    Ok(tx_ids.into_iter().zip(traced).collect())
}

/// `debug_traceBlockByNumber(num, options)` — trace every VM tx in
/// the block. Returns an array of `{txHash, result}` entries; the
/// `result` field has the same shape as `debug_traceTransaction`, or is
/// the text why there is no trace.
pub fn debug_trace_block_by_number(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let traces = traces_of_block(p, parse_trace_options(p, 1), s)?;
    let entry = |(tx_id, trace): ([u8; 32], Result<Value, NoCall>)| {
        let result = trace.unwrap_or_else(|none| Value::String(none.why()));
        json!({ "txHash": format!("0x{}", hex::encode(tx_id)), "result": result })
    };
    Ok(traces.into_iter().map(entry).collect())
}

/// `debug_traceBlockByHash(hash, options)` — same as
/// `debug_traceBlockByNumber` but resolves by block hash.
pub fn debug_trace_block_by_hash(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    debug_trace_block_by_number(p, s)
}

// =============================================================================
// trace_* (parity namespace)
// =============================================================================
//
// Parity's `trace_*` family is a more compact view: each frame is a
// flat object with `action`, `result`, and `traceAddress` (path
// from root to this frame). We derive it from the same call tree
// the `callTracer` builds.

fn flatten_call_frames<'a>(
    out: &mut Vec<Value>,
    frame: &'a tron_tvm::tracer::CallFrame,
    trace_address: Vec<usize>,
) {
    out.push(json!({
        "action": {
            "callType": frame.call_type.to_lowercase(),
            "from": format!("0x{}", hex::encode(frame.from)),
            "to": frame.to.map(|a| format!("0x{}", hex::encode(a))),
            "gas": format!("0x{:x}", frame.gas),
            "input": format!("0x{}", hex::encode(&frame.input)),
            "value": format!("0x{:x}", frame.value),
        },
        "result": {
            "gasUsed": format!("0x{:x}", frame.gas_used),
            "output": format!("0x{}", hex::encode(&frame.output)),
        },
        "error": frame.error,
        "traceAddress": trace_address,
        "subtraces": frame.calls.len(),
        "type": "call",
    }));
    for (idx, child) in frame.calls.iter().enumerate() {
        let mut next = trace_address.clone();
        next.push(idx);
        flatten_call_frames(out, child, next);
    }
}

/// `trace_call(callObj, traceTypes, blockTag)` — parity-style.
/// `traceTypes` is an array like `["trace"]` (we only support
/// `trace`; `vmTrace` would need full memory capture, `stateDiff`
/// would need a state-diff tracer — both out of scope).
pub fn trace_call(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let req = parse_eth_call_request(p, s.eth_call_gas_cap)?;
    let mut options = tron_tvm::tracer::TracerOptions::default();
    options.call_tracer_only = true;
    let tracer = tron_tvm::tracer::StructLogTracer::new(options);
    let Some(b) = &s.eth_call_backends else {
        return Err(RpcError::internal("trace_call not available"));
    };
    let vm_stores = build_call_vm_stores(b);
    let block_env = tron_tvm::execute::VmBlockEnv {
        block_number: s.dyn_props.latest_block_header_number().unwrap_or(0),
        block_timestamp_ms: s.dyn_props.latest_block_header_timestamp().unwrap_or(0), ..Default::default()
    };
    let trigger = tron_proto::TriggerSmartContract {
        owner_address: req.from.to_vec(),
        contract_address: req.to.to_vec(),
        call_value: req.value,
        data: req.data.clone(),
        call_token_value: 0,
        token_id: 0,
    };
    let (outcome, _internal, tracer) = tron_tvm::execute::execute_trigger_with_tracer(
        &vm_stores, block_env, &trigger, req.gas, s.eth_call_gas_cap, tracer,
    );
    let (_logs, frames) = tracer.into_outputs();
    let gas_used = match &outcome {
        tron_tvm::execute::VmOutcome::Success { energy_used, .. }
        | tron_tvm::execute::VmOutcome::Revert { energy_used, .. }
        | tron_tvm::execute::VmOutcome::Halt { energy_used, .. } => *energy_used,
        _ => 0,
    };
    let failed = !matches!(outcome, tron_tvm::execute::VmOutcome::Success { .. });
    let output = match &outcome {
        tron_tvm::execute::VmOutcome::Success { return_data, .. }
        | tron_tvm::execute::VmOutcome::Revert { return_data, .. } => hex::encode(return_data),
        _ => String::new(),
    };
    // Synthesize the root frame, then walk the children.
    let mut traces: Vec<Value> = Vec::new();
    let root = tron_tvm::tracer::CallFrame {
        call_type: "CALL",
        from: req.from[1..].try_into().unwrap_or([0; 20]),
        to: Some(req.to[1..].try_into().unwrap_or([0; 20])),
        value: alloy_primitives::U256::from(req.value.max(0) as u64),
        input: req.data.clone(),
        output: hex::decode(&output).unwrap_or_default(),
        gas: req.gas,
        gas_used,
        error: if failed { Some("execution failed".into()) } else { None },
        calls: frames,
    };
    flatten_call_frames(&mut traces, &root, Vec::new());
    Ok(json!({
        "output": format!("0x{output}"),
        "stateDiff": Value::Null,
        "trace": Value::Array(traces),
        "vmTrace": Value::Null,
    }))
}

/// `trace_transaction(txHash)` — parity-style trace of a single tx.
pub fn trace_transaction(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    // Reuse debug_trace_transaction with call-tracer option and
    // flatten the result.
    let hash_str = p
        .get(0)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing tx hash"))?;
    let opts = json!({"tracer": "callTracer"});
    let inner_params = json!([hash_str, opts]);
    let frame_json = debug_trace_transaction(&inner_params, s)?;
    Ok(Value::Array(flat_frames(&frame_json)))
}

/// The frames of a trace. The JSON shape from debug_trace_transaction in
/// callTracer mode IS a `CallFrame`-shaped object; we re-walk it here. Each frame
/// says on which state the call ran, as the trace does.
fn flat_frames(trace: &Value) -> Vec<Value> {
    let mut frames = Vec::new();
    walk_json_frame(&mut frames, trace, Vec::new());
    for frame in &mut frames {
        frame["tracedAtHeight"] = trace["tracedAtHeight"].clone();
    }
    frames
}

fn walk_json_frame(out: &mut Vec<Value>, frame: &Value, trace_address: Vec<usize>) {
    let call_type = frame["type"].as_str().unwrap_or("CALL").to_lowercase();
    let subtraces = frame["calls"].as_array().map(|a| a.len()).unwrap_or(0);
    out.push(json!({
        "action": {
            "callType": call_type,
            "from": frame["from"].clone(),
            "to": frame["to"].clone(),
            "gas": frame["gas"].clone(),
            "input": frame["input"].clone(),
            "value": frame["value"].clone(),
        },
        "result": {
            "gasUsed": frame["gasUsed"].clone(),
            "output": frame["output"].clone(),
        },
        "error": frame["error"].clone(),
        "traceAddress": trace_address,
        "subtraces": subtraces,
        "type": "call",
    }));
    if let Some(calls) = frame["calls"].as_array() {
        for (idx, child) in calls.iter().enumerate() {
            let mut next = trace_address.clone();
            next.push(idx);
            walk_json_frame(out, child, next);
        }
    }
}

/// `trace_block(blockTagOrHash)` — parity-style trace of every tx in
/// a block.
pub fn trace_block(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let options = parse_trace_options(&json!([{"tracer": "callTracer"}]), 0);
    let mut out: Vec<Value> = Vec::new();
    for (tx_id, trace) in traces_of_block(p, options, s)? {
        let tx_id = format!("0x{}", hex::encode(tx_id));
        let trace = match trace {
            Ok(trace) => trace,
            // It has no frames here. Nothing else is left out.
            Err(NoCall::NotTraced(_)) => continue,
            Err(NoCall::Unreadable(why)) => return Err(RpcError::internal(format!("transaction {tx_id}: {why}"))),
        };
        for mut frame in flat_frames(&trace) {
            frame["transactionHash"] = json!(tx_id);
            out.push(frame);
        }
    }
    Ok(Value::Array(out))
}

// =============================================================================
// eth_getTransactionReceipt + eth_getLogs
// =============================================================================

/// `eth_getTransactionReceipt(hash)` — fetch the TransactionInfo for a
/// tx and shape it as an Ethereum receipt.
pub fn eth_get_transaction_receipt(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tx_id = hash_param(p, 0)?;
    let found = on_one_branch(s, || block_with(&Asked::new(&tx_id, s)?, s))?;
    let Located::In(id, row, Results::Kept(infos), _) = found else {
        return Ok(Value::Null);
    };
    Ok(encode_receipts(&id, &row.block, &infos, Some(&tx_id), s).pop().unwrap_or(Value::Null))
}

/// What the transactions of the block the chain has at a height did, in their order.
/// `None` if the node has it not.
pub fn block_infos(num: i64, s: &RpcState) -> Result<Option<Vec<tron_proto::TransactionInfo>>, RpcError> {
    let read = |id: &tron_types::BlockId| s.blocks.get_time_and_tx_ids(id);
    match chain_row(num, s, read, |(time, tx_ids)| (*time, &tx_ids[..]))? {
        Some((_, _, Results::Kept(infos))) => Ok(Some(infos)),
        Some(_) => Ok(None),
        None => on_one_branch(s, || infos_alone(num, s)),
    }
}

/// The results of a height whose block has been deleted. By transaction they are not told
/// then: which block of the height they are of cannot be seen any more.
fn infos_alone(num: i64, s: &RpcState) -> Result<Option<Vec<tron_proto::TransactionInfo>>, RpcError> {
    let Some(store) = &s.transaction_ret else { return Ok(None) };
    Ok(store.get(num)?.map(|ret| ret.transactioninfo))
}

fn energy_usage_total(info: &tron_proto::TransactionInfo) -> i64 {
    info.receipt.as_ref().map_or(0, |r| r.energy_usage_total)
}

/// The receipts of a block, or the one of transaction `only`. Each carries the
/// Energy and the number of logs of all before it (java
/// `TronJsonRpcImpl.getTransactionReceiptsFromBlock`).
fn encode_receipts(
    id: &tron_types::BlockId,
    block: &tron_proto::Block,
    infos: &[tron_proto::TransactionInfo],
    only: Option<&[u8; 32]>,
    s: &RpcState,
) -> Vec<Value> {
    let timestamp = block.block_header.as_ref().and_then(|h| h.raw_data.as_ref()).map_or(0, |r| r.timestamp);
    let energy_fee = energy_fee_at(s, timestamp);
    let mut receipts = Vec::new();
    let mut cumulative_gas = 0;
    let mut cumulative_log_count = 0;
    for (index, (tx, info)) in block.transactions.iter().zip(infos).enumerate() {
        if only.is_none_or(|tx_id| info.id == tx_id) {
            let (from, to) = receipt_from_to(tx);
            receipts.push(encode_receipt_for_rpc(ReceiptContext {
                tx_id: &info.id,
                info,
                creates_contract: creates_contract(tx),
                block_id: Some(*id),
                tx_index: index as u64,
                cumulative_gas,
                cumulative_log_count,
                from,
                to,
                energy_fee,
            }));
        }
        cumulative_gas += energy_usage_total(info);
        cumulative_log_count += info.log.len() as u64;
    }
    receipts
}

/// Pre-resolved per-tx context for assembling an eth `TransactionReceipt`,
/// mirroring java's `TransactionReceipt.TransactionContext`.
struct ReceiptContext<'a> {
    tx_id: &'a [u8],
    info: &'a tron_proto::TransactionInfo,
    creates_contract: bool,
    block_id: Option<tron_types::BlockId>,
    tx_index: u64,
    cumulative_gas: i64,
    cumulative_log_count: u64,
    from: Value,
    to: Value,
    energy_fee: i64,
}

/// Extract the eth `from` / `to` of a tx from its first contract,
/// mirroring `TransactionReceipt` (`TransactionReceipt.java:96`):
/// `from` is the contract owner, `to` the contract's destination address
/// per `JsonRpcApiUtil.getToAddress`. Both are rendered prefix-stripped
/// (20-byte eth form); absent values become JSON null.
fn receipt_from_to(tx: &tron_proto::Transaction) -> (Value, Value) {
    let Some(raw) = tx.raw_data.as_ref() else {
        return (Value::Null, Value::Null);
    };
    let Some(contract) = raw.contract.first() else {
        return (Value::Null, Value::Null);
    };
    let from = json_hex_address(&contract_owner_address(contract));
    let to = json_hex_address(&contract_to_address(contract));
    (from, to)
}

fn creates_contract(tx: &tron_proto::Transaction) -> bool {
    use tron_proto::transaction::contract::ContractType::CreateSmartContract;
    let contract = tx.raw_data.as_ref().and_then(|raw| raw.contract.first());
    contract.is_some_and(|contract| contract.r#type == CreateSmartContract as i32)
}

/// A log, the same in a receipt and in an answer of `eth_getLogs`. It is
/// `removed` when its block has left the chain.
fn encode_log(
    log: &tron_proto::transaction_info::Log,
    log_index: u64,
    tx_index: u64,
    info: &tron_proto::TransactionInfo,
    block_hash: &Value,
    removed: bool,
) -> Value {
    json!({
        "logIndex": hex_u64(log_index),
        "transactionHash": hex_bytes(&info.id),
        "transactionIndex": hex_u64(tx_index),
        "blockNumber": hex_i64(info.block_number),
        "blockHash": block_hash,
        "blockTimestamp": hex_i64(info.block_time_stamp / 1000),
        "address": hex_bytes(&log.address),
        "data": hex_bytes(&log.data),
        "topics": log.topics.iter().map(|t| hex_bytes(t)).collect::<Vec<_>>(),
        "removed": removed,
    })
}

fn encode_receipt_for_rpc(ctx: ReceiptContext<'_>) -> Value {
    let ReceiptContext {
        tx_id,
        info,
        creates_contract,
        block_id,
        tx_index,
        cumulative_gas,
        cumulative_log_count,
        from,
        to,
        energy_fee,
    } = ctx;

    let block_hash = block_id
        .as_ref()
        .map(|id| Value::String(hex_bytes(id.as_bytes())))
        .unwrap_or(Value::Null);
    let tx_index_hex = hex_u64(tx_index);
    let block_number_hex = hex_i64(info.block_number);

    let logs: Vec<Value> = info
        .log
        .iter()
        .enumerate()
        .map(|(i, l)| {
            // The index counts through the block (java `logIndex +
            // context.cumulativeLogCount`).
            encode_log(l, cumulative_log_count + i as u64, tx_index, info, &block_hash, false)
        })
        .collect();

    // Status is derived from the `ResourceReceipt.result` `contractResult`
    // enum, not `TransactionInfo.result`: java does `getReceipt()
    // .getResultValue() <= 1 ? "0x1" : "0x0"` (`TransactionReceipt.java:86`).
    // `contractResult` DEFAULT(0)/SUCCESS(1) are success; everything else
    // (REVERT(2), OUT_OF_ENERGY(10), …) is failure.
    let energy_usage_total = info
        .receipt
        .as_ref()
        .map(|r| r.energy_usage_total)
        .unwrap_or(0);
    let receipt_result = info.receipt.as_ref().map(|r| r.result).unwrap_or(0);
    let status = if receipt_result <= 1 { "0x1" } else { "0x0" };

    json!({
        "transactionHash": hex_bytes(tx_id),
        "transactionIndex": tx_index_hex,
        "blockHash": block_hash,
        "blockNumber": block_number_hex,
        "from": from,
        "to": to,
        // Cumulative gas includes this tx's own usage (java:
        // `context.cumulativeGas + txInfo.getReceipt().getEnergyUsageTotal()`).
        "cumulativeGasUsed": hex_i64(cumulative_gas + energy_usage_total),
        "gasUsed": hex_i64(energy_usage_total),
        // Results name the contract of a call as well.
        "contractAddress": json_hex_address(
            if creates_contract { &info.contract_address } else { &[] },
        ),
        "logs": logs,
        "logsBloom": format!("0x{}", "00".repeat(256)),
        "status": status,
        "effectiveGasPrice": hex_i64(energy_fee),
        "type": "0x0",
    })
}

/// `eth_getLogs(filter)` — the logs of a range of blocks that match.
pub fn eth_get_logs(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let filter = parse_log_filter(p, s)?;
    logs_in_range(&filter, s)
}

// =============================================================================
// Remaining TRON wallet methods
// =============================================================================

/// `getTransactionInfoById(hash)` — TRON-style receipt fetch.
pub fn get_transaction_info_by_id(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let hash_str = p
        .get(0)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing tx hash"))?;
    let bytes = parse_hex_bytes(hash_str)?;
    if bytes.len() != 32 {
        return Err(RpcError::invalid_params("tx hash must be 32 bytes"));
    }
    let mut tx_id = [0u8; 32];
    tx_id.copy_from_slice(&bytes);
    Ok(transaction_info(&tx_id, s)?
        .map(|info| print_transaction_info(&info, s.visible))
        .unwrap_or(Value::Null))
}

/// What a transaction did in the block the chain has it in.
pub fn transaction_info(tx_id: &[u8; 32], s: &RpcState) -> Result<Option<tron_proto::TransactionInfo>, RpcError> {
    info_up_to(tx_id, None, s)
}

/// [`transaction_info`]. `last`: the last final block, for whoever has read it and takes nothing
/// above it.
fn info_up_to(
    tx_id: &[u8; 32],
    last: Option<i64>,
    s: &RpcState,
) -> Result<Option<tron_proto::TransactionInfo>, RpcError> {
    on_one_branch(s, || {
        let asked = Asked { last, ..Asked::new(tx_id, s)? };
        let read = |id: &tron_types::BlockId| s.blocks.get_time_and_tx_ids(id);
        match row_with(&asked, s, read, |(time, tx_ids)| (*time, &tx_ids[..]))? {
            Located::In(_, _, Results::Kept(mut infos), place) => {
                Ok(Some(told_info(infos.swap_remove(place), asked.by_block.get())))
            }
            Located::Gone(num) => info_without_block(&asked, num, s),
            Located::In(..) | Located::Nowhere => Ok(None),
        }
    })
}

/// [`transaction_info`] of a transaction whose block, of the height `num`, is gone.
fn info_without_block(
    asked: &Asked<'_>,
    num: i64,
    s: &RpcState,
) -> Result<Option<tron_proto::TransactionInfo>, RpcError> {
    let found = infos_alone(num, s)?.and_then(|infos| infos.into_iter().find(|info| info.id == asked.id));
    Ok(found.map(|info| told_info(info, true)))
}

/// Old rows of a block have the part of a contract's owner in nothing (java
/// `TransactionRetStore.getTransactionInfo`). `by_block`: it is of such a row.
fn told_info(mut info: tron_proto::TransactionInfo, by_block: bool) -> tron_proto::TransactionInfo {
    let old = |r: &&mut tron_proto::ResourceReceipt| r.energy_usage_total == 0 && r.origin_energy_usage > 0;
    if let Some(receipt) = info.receipt.as_mut().filter(old).filter(|_| by_block) {
        receipt.origin_energy_usage = 0;
    }
    info
}

/// `getTransactionInfoByBlockNum(num)` — all receipts in the block.
pub fn get_transaction_info_by_block_num(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let num = p
        .get(0)
        .and_then(|v| v.as_i64())
        .or_else(|| {
            p.get(0)
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<i64>().ok())
        })
        .ok_or_else(|| RpcError::invalid_params("missing block number"))?;
    // As java answers it.
    if num <= 0 {
        return Ok(json!({}));
    }
    let infos = block_infos(num, s)?.unwrap_or_default();
    Ok(infos.iter().map(|info| print_transaction_info(info, s.visible)).collect())
}

/// `listAssets` / `getAssetIssueList` — every TRC-10 asset.
pub fn list_assets(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(print_assets(assets(s, |_| true)?, s))
}

/// `listExchanges`.
pub fn list_exchanges(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(print(&tron_proto::ExchangeList { exchanges: exchanges(s)? }, s.visible))
}

/// All exchanges, the newest first, as java.
pub fn exchanges(s: &RpcState) -> Result<Vec<tron_proto::Exchange>, RpcError> {
    let all = s.exchanges_v2.as_ref().map_or_else(|| Ok(Vec::new()), |exchanges| exchanges.all());
    let all = all.map_err(|e| RpcError::internal(format!("exchange scan: {e}")))?;
    let mut exchanges: Vec<_> = all.into_iter().map(|(_, exchange)| exchange).collect();
    exchanges.sort_by_key(|exchange| std::cmp::Reverse(exchange.create_time));
    Ok(exchanges)
}

/// `getNextMaintenanceTime` — next epoch boundary timestamp.
pub fn get_next_maintenance_time(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let num = s.dyn_props.get_long(b"NEXT_MAINTENANCE_TIME").unwrap_or(0);
    Ok(print(&tron_proto::NumberMessage { num }, s.visible))
}

/// `getNodes` / `listNodes`: the nodes discovery knows, the host as text.
pub fn get_nodes(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(print(&nodes(s), s.visible))
}

pub fn nodes(s: &RpcState) -> tron_proto::NodeList {
    use tron_proto::protocol::{Address, Node};
    let node = |at: std::net::SocketAddr| {
        let address = Address { host: at.ip().to_string().into_bytes(), port: at.port().into() };
        Node { address: Some(address) }
    };
    tron_proto::NodeList { nodes: s.network.nodes().into_iter().map(node).collect() }
}

/// `getAccountById(account_id)`: the id is text with `visible`, otherwise
/// hexadecimal.
pub fn get_account_by_id(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let account = account_by_id(&named_bytes(p, 0, "missing account id", s)?, s)?;
    Ok(account.map_or_else(|| json!({}), |account| print_account(&account, s.visible)))
}

/// The account that has given itself this id.
pub fn account_by_id(id: &[u8], s: &RpcState) -> Result<Option<tron_proto::Account>, RpcError> {
    let address = s.account_id_index.as_ref().map_or(Ok(None), |index| index.get(id));
    let address = address.map_err(|e| RpcError::internal(format!("account id read: {e}")))?;
    let account = address.map(|address| stored_account(&address, s)).transpose()?.flatten();
    Ok(account.map(|mut account| {
        let genesis_ms = s.dyn_props.genesis_block_timestamp().unwrap_or(0);
        apply_account_transforms(&mut account, &s.dyn_props, s.account_assets.as_deref(), genesis_ms);
        account
    }))
}

/// A constant call as it was asked for, with the most energy it may take.
#[derive(Debug)]
struct ConstantRequest {
    trigger: tron_proto::TriggerSmartContract,
    gas: u64,
}

/// What a constant call runs: a contract, or, where none is named, the
/// constructor of a new one.
enum ConstantCall<'a> {
    Trigger(&'a tron_proto::TriggerSmartContract),
    Deploy(tron_proto::CreateSmartContract),
}

impl<'a> ConstantCall<'a> {
    /// java's `Wallet.triggerConstantContract`.
    fn of(asked: &'a tron_proto::TriggerSmartContract) -> Self {
        if !asked.contract_address.is_empty() {
            return Self::Trigger(asked);
        }
        Self::Deploy(tron_proto::CreateSmartContract {
            owner_address: asked.owner_address.clone(),
            new_contract: Some(tron_proto::SmartContract {
                origin_address: asked.owner_address.clone(),
                bytecode: asked.data.clone(),
                call_value: asked.call_value,
                consume_user_resource_percent: 100,
                origin_energy_limit: 1,
                ..Default::default()
            }),
            call_token_value: asked.call_token_value,
            token_id: asked.token_id,
        })
    }

    /// The transaction it would be, and its ID.
    fn transaction(&self, s: &RpcState) -> Result<(tron_proto::Transaction, [u8; 32]), RpcError> {
        let contract = match self {
            Self::Trigger(call) => wrap_contract(ContractType::TriggerSmartContract, *call, 0),
            Self::Deploy(new) => wrap_contract(ContractType::CreateSmartContract, new, 0),
        };
        let transaction = build_unsigned_tx(s, contract, 0)?;
        let id = tron_types::tx_id(&transaction)
            .map_err(|e| RpcError::internal(format!("transaction id: {e}")))?;
        Ok((transaction, id))
    }
}

fn named_contract(asked: &serde_json::Map<String, Value>) -> Option<&str> {
    ["to", "contract_address", "contractAddress"]
        .iter()
        .find_map(|name| asked.get(*name)?.as_str())
        .filter(|address| !address.is_empty())
}

/// java's `Util.validateParameter`: what a deployment needs of its request.
fn missing_for_deployment(p: &Value, visible: bool) -> Option<Value> {
    let asked = p.get(0)?.as_object()?;
    if named_contract(asked).is_some() {
        return None;
    }
    let given = |names: &[&str]| {
        names.iter().any(|name| asked.get(*name).and_then(Value::as_str).is_some_and(|text| !text.is_empty()))
    };
    let missing = if !given(&["from", "owner_address", "ownerAddress"]) {
        "owner_address isn't set."
    } else if !given(&["data", "input"]) {
        "At least one of contract_address and data must be set."
    } else if given(&["function_selector"]) {
        "While trying to deploy, function_selector and data can not be both set."
    } else {
        return None;
    };
    let text = format!("class java.security.InvalidParameterException : {missing}");
    Some(refusal(tron_proto::r#return::ResponseCode::OtherError, &text, visible))
}

/// `triggerConstantContract(addr, owner_addr, data)` — TRON's name
/// for `eth_call`. Accepts a flat-positional-args form for
/// compatibility with tronweb-style clients.
/// Parse a `triggerConstantContract` request. Accepts BOTH java-tron's
/// native body shape (`contract_address` / `owner_address` /
/// `function_selector` + `parameter`, or raw `data`) AND the eth_call
/// object shape (`to` / `from` / `data`) so existing eth-style callers
/// keep working. Addresses arrive here already translated to hex by the
/// REST layer (or supplied as hex by JSON-RPC callers). `function_selector`
/// is keccak256-hashed (first 4 bytes) and prepended to `parameter`,
/// exactly as java-tron's `Util.getSelector` + parameter concat does.
/// Parse a TRON-shape constant-call request (`triggerConstantContract`
/// / `estimateEnergy` HTTP+JSON-RPC). The energy budget defaults to
/// `max_energy_for_constant` (java `CommonParameter.maxEnergyLimitForConstant`,
/// 100M) and, when an explicit `fee_limit` is supplied, is clamped to
/// `min(max_energy_for_constant, fee_limit / energy_fee)` — java
/// `VMActuator.validate` (`maxEnergyLimit = min(maxEnergyLimitForConstant,
/// feeLimit / energyFee)`). An explicit `gas`/`energy_limit` (eth-style)
/// is honoured but still capped to the constant-call ceiling.
fn tron_calldata(obj: &serde_json::Map<String, Value>) -> Result<Vec<u8>, RpcError> {
    fn decode(s: &str) -> Result<Vec<u8>, RpcError> {
        hex::decode(s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s))
            .map_err(|e|RpcError::invalid_params(format!("invalid calldata hex: {e}")))
    }
    if let Some(sig)=obj.get("function_selector").and_then(Value::as_str) {
        let mut data=keccak256(sig.trim().as_bytes())[..4].to_vec();
        if let Some(p)=obj.get("parameter").and_then(Value::as_str) {data.extend(decode(p)?);}
        Ok(data)
    } else {decode(obj.get("data").or_else(||obj.get("input")).and_then(Value::as_str).unwrap_or(""))}
}

fn parse_constant_call_request(
    p: &Value,
    max_energy_for_constant: u64,
    energy_fee: i64,
) -> Result<ConstantRequest, RpcError> {
    let obj = p
        .get(0)
        .and_then(|v| v.as_object())
        .ok_or_else(|| RpcError::invalid_params("missing call object"))?;

    let contract = named_contract(obj).map(parse_eth_address).transpose()?;

    // `owner_address`/`from` is optional for a read-only call; default to
    // a bare `0x41`-prefixed zero address (msg.sender unused by view fns).
    let from_arr = match obj
        .get("from")
        .or_else(|| obj.get("owner_address"))
        .or_else(|| obj.get("ownerAddress"))
        .and_then(|v| v.as_str())
    {
        Some(s) => {
            let a = parse_eth_address(s)?.as_bytes().to_owned();
            let mut buf = [0u8; 21];
            buf.copy_from_slice(&a);
            buf
        }
        None => {
            let mut buf = [0u8; 21];
            buf[0] = 0x41;
            buf
        }
    };

    let data = tron_calldata(obj)?;

    let value = if let Some(s) = obj.get("value").and_then(|v| v.as_str()) {
        parse_hex_quantity(s)? as i64
    } else if let Some(n) = obj.get("call_value").and_then(|v| v.as_i64()) {
        n
    } else {
        0
    };
    // java `VMActuator.validate`: when `getEnergyLimitHardFork()` is
    // active (current mainnet), a constant call with `callValue < 0` is
    // rejected with `ContractValidateException("callValue must be >=
    // 0")`. The on-chain actuator clamps to 0 elsewhere; reject here so
    // the constant-call/validate surface matches java rather than
    // silently running with value 0.
    if value < 0 {
        return Err(RpcError::invalid_params("callValue must be >= 0"));
    }

    // Energy budget. java `VMActuator`: a constant call gets
    // `maxEnergyLimitForConstant` by default, lowered to
    // `min(maxEnergyLimitForConstant, feeLimit / energyFee)` when a
    // positive `fee_limit` is supplied. An explicit eth-style
    // `gas`/`energy_limit` overrides but is still capped to the ceiling.
    let from_fee_limit = obj
        .get("fee_limit")
        .or_else(|| obj.get("feeLimit"))
        .and_then(|v| v.as_i64())
        .filter(|&f| f > 0 && energy_fee > 0)
        .map(|f| ((f / energy_fee) as u64).min(max_energy_for_constant));
    let explicit_gas = obj
        .get("gas")
        .or_else(|| obj.get("energy_limit"))
        .and_then(|v| v.as_str())
        .map(parse_hex_quantity)
        .transpose()?;
    let gas = match (explicit_gas, from_fee_limit) {
        (Some(g), _) => g.min(max_energy_for_constant),
        (None, Some(g)) => g,
        (None, None) => max_energy_for_constant,
    };

    let trigger = tron_proto::TriggerSmartContract {
        owner_address: from_arr.to_vec(),
        contract_address: contract.map_or_else(Vec::new, |contract| contract.as_bytes().to_vec()),
        call_value: value,
        data,
        call_token_value: parse_i64_field(p, "call_token_value", 0)?,
        token_id: parse_i64_field(p, "token_id", 0)?,
    };
    Ok(ConstantRequest { trigger, gas })
}

/// java's `response_code` and its text where a call was not carried out.
pub(crate) fn refusal(code: tron_proto::r#return::ResponseCode, message: &str, visible: bool) -> Value {
    let refused = tron_proto::Return {
        result: false,
        code: code as i32,
        message: message.as_bytes().to_vec(),
    };
    json!({ "result": print(&refused, visible) })
}

/// Why a call was not carried out: java's code and the text.
pub type Refusal = (tron_proto::r#return::ResponseCode, String);

/// How a constant call ended, as java tells it: its exit, or a refusal.
fn constant_end(outcome: tron_tvm::execute::VmOutcome) -> Result<ConstantEnd, Refusal> {
    use tron_proto::r#return::ResponseCode;
    use tron_tvm::execute::{TronFailure, VmOutcome};
    // Programs tell the end of a call by the class of java's exception.
    let thrown =
        |class: &str, text: String| Err((ResponseCode::OtherError, format!("{class} : {text}")));
    match outcome {
        VmOutcome::Success { return_data, energy_used, logs } => {
            Ok(ConstantEnd { return_data, energy_used, logs, reverted: false })
        }
        VmOutcome::Revert { return_data, energy_used } => {
            Ok(ConstantEnd { return_data, energy_used, logs: Vec::new(), reverted: true })
        }
        VmOutcome::TransferFailed { reason, .. } | VmOutcome::Halt { reason, .. } => {
            thrown(reason.class(), reason.to_string())
        }
        VmOutcome::Timeout { deadline_ms, .. } => thrown(
            TronFailure::Timeout("").class(),
            format!("the call took more than {deadline_ms} ms"),
        ),
        VmOutcome::PreflightError(reason) => Err((ResponseCode::ContractValidateError, reason)),
        VmOutcome::StoreFailed(reason) => Err((ResponseCode::OtherError, reason)),
        VmOutcome::CallTokenIgnored { .. } => Err((
            ResponseCode::ContractValidateError,
            "CALLTOKEN at top level is not supported in a constant call".into(),
        )),
    }
}

struct ConstantEnd {
    return_data: Vec<u8>,
    energy_used: u64,
    logs: Vec<tron_tvm::execute::VmLog>,
    reverted: bool,
}

const REVERTED: &str = "REVERT opcode executed";

/// `triggerConstantContract` on the latest state (HTTP
/// `/wallet/triggerconstantcontract` and JSON-RPC `triggerConstantContract`).
///
/// The blocks are published store by store (each store its own batch), and a
/// branch change rolls stores back one by one, so a call that reads the live
/// stores while a block is applied can see one store before the block and
/// another after it. Where the runtime attaches a committed-read gate (the
/// fleet apply lock on a node without a witness), the whole execution — from
/// the energy fee and the head header to the end of the VM — runs inside it:
/// the answer is that of one applied state. Without a gate it reads as before.
pub fn trigger_constant_contract(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let params = constant_call_params(p, s)?;
    with_committed_state(s, || trigger_constant_contract_on(&params, s))
}

/// The same call over whatever state `s` names, taking no gate of its own:
/// the latest call runs it inside its gate, the archive call over the
/// at-height stores of its block.
pub fn trigger_constant_contract_at(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let params = constant_call_params(p, s)?;
    trigger_constant_contract_on(&params, s)
}

/// The checks that need no state, and the positional `[owner, contract,
/// data]` form repacked as an object so one parser handles every shape.
fn constant_call_params(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    // `vm.supportConstant` gate. java-tron rejects the RPC with
    // `CONTRACT_VALIDATE_ERROR` when this is off; the closest analog
    // here is our `invalid_request` error so clients see "unsupported".
    if !s.support_constant {
        return Err(RpcError::invalid_request(
            "triggerConstantContract is disabled on this node \
             (set vm.supportConstant = true to enable)",
        ));
    }
    if s.eth_call_backends.is_none() {
        return Err(no_constant_backends());
    }
    if p.get(0).and_then(|v| v.as_object()).is_some() {
        return Ok(p.clone());
    }
    let owner = p.get(0).and_then(|v| v.as_str()).unwrap_or("");
    let contract_addr = p
        .get(1)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing contract address"))?;
    let data = p.get(2).and_then(|v| v.as_str()).unwrap_or("0x");
    Ok(json!([{ "from": owner, "to": contract_addr, "data": data }]))
}

fn no_constant_backends() -> RpcError {
    RpcError::internal(
        "triggerConstantContract not available: server built without EVM call backends",
    )
}

/// Every read of state of one constant call: the energy fee, the head
/// header, the VM.
fn trigger_constant_contract_on(params: &Value, s: &RpcState) -> Result<Value, RpcError> {
    if let Some(refused) = missing_for_deployment(params, s.visible) {
        return Ok(refused);
    }
    let req = parse_constant_call_request(
        params,
        s.constant_call_energy_limit,
        constant_call_energy_fee(s),
    )?;
    let mut answer = match constant_answer(&req.trigger, req.gas, s)? {
        Ok(answer) => answer,
        Err((code, message)) => return Ok(refusal(code, &message, s.visible)),
    };
    let mut transaction = answer.transaction.take().unwrap_or_default();
    set_permission_id(params, &mut transaction)?;
    set_extra_data(params, s, &mut transaction)?;
    let mut printed = print(&answer, s.visible);
    printed["transaction"] = print_transaction(&transaction, s.visible);
    printed["transaction"]["visible"] = json!(s.visible);
    Ok(printed)
}

/// Runs a call without keeping what it writes, with at most this much Energy: its
/// transaction and what came of it.
pub fn constant_answer(
    trigger: &tron_proto::TriggerSmartContract,
    energy_limit: u64,
    s: &RpcState,
) -> Result<Result<tron_proto::TransactionExtention, Refusal>, RpcError> {
    let Some(b) = &s.eth_call_backends else {
        return Err(no_constant_backends());
    };
    if let Some(refused) = refused_call(b, trigger)? {
        return Ok(Err(refused));
    }
    let vm_stores = build_call_vm_stores(b);
    let block_env = tron_tvm::execute::VmBlockEnv {
        block_number: s.dyn_props.latest_block_header_number().unwrap_or(0),
        block_timestamp_ms: s.dyn_props.latest_block_header_timestamp().unwrap_or(0),
        ..Default::default()
    };
    let call = ConstantCall::of(trigger);
    let (mut transaction, tx_id) = call.transaction(s)?;
    let (outcome, rows, energy_penalty) =
        constant_call(s, &vm_stores, block_env, &call, energy_limit, tx_id);
    let end = match constant_end(outcome) {
        Ok(end) => end,
        Err(refused) => return Ok(Err(refused)),
    };
    let mut ret = tron_proto::transaction::Result::default();
    let mut result = tron_proto::Return { result: true, ..Default::default() };
    if end.reverted {
        ret.ret = tron_proto::transaction::result::Code::Failed as i32;
        ret.contract_ret = tron_proto::transaction::result::ContractResult::Revert as i32;
        result.message = REVERTED.into();
    }
    transaction.ret = vec![ret];
    Ok(Ok(tron_proto::TransactionExtention {
        transaction: Some(transaction),
        result: Some(result),
        constant_result: vec![end.return_data],
        energy_used: end.energy_used as i64,
        energy_penalty: energy_penalty as i64,
        logs: end
            .logs
            .into_iter()
            .map(|log| tron_proto::transaction_info::Log {
                address: log.address.to_vec(),
                topics: log.topics.iter().map(|topic| topic.to_vec()).collect(),
                data: log.data,
            })
            .collect(),
        internal_transactions: rows.iter().map(|row| row.to_proto()).collect(),
        ..Default::default()
    }))
}

fn is_contract(b: &crate::state::EthCallBackends, address: &[u8; 21]) -> Result<bool, RpcError> {
    tron_chainbase::ContractStore::new(b.contracts.clone())
        .get(&Address::from_raw(*address))
        .map(|found| found.is_some())
        .map_err(|e| RpcError::internal(format!("contract read: {e}")))
}

/// What is told of a call that is not even tried. A deployment names no contract.
fn refused_call(
    b: &crate::state::EthCallBackends,
    trigger: &tron_proto::TriggerSmartContract,
) -> Result<Option<Refusal>, RpcError> {
    let named = &trigger.contract_address[..];
    let known = match named.try_into() {
        Ok(address) => is_contract(b, address)?,
        Err(_) => named.is_empty(),
    };
    let why = match () {
        _ if !known => "Smart contract is not exist.",
        _ if trigger.call_value < 0 => "callValue must be >= 0",
        _ => return Ok(None),
    };
    Ok(Some((tron_proto::r#return::ResponseCode::ContractValidateError, why.into())))
}

/// A constant call or a trial deployment as the transaction of this id, with the
/// rows of its inner calls.
fn constant_call(
    s: &RpcState,
    vm_stores: &tron_tvm::execute::VmStores,
    block_env: tron_tvm::execute::VmBlockEnv,
    call: &ConstantCall,
    energy_limit: u64,
    tx_id: [u8; 32],
) -> (tron_tvm::execute::VmOutcome, Vec<tron_tvm::internal_tx::InternalTxTrace>, u64) {
    let deadline = (s.constant_call_timeout_ms > 0).then(|| {
        let ms = s.constant_call_timeout_ms as u64;
        (std::time::Instant::now() + std::time::Duration::from_millis(ms), ms)
    });
    match call {
        ConstantCall::Trigger(trigger) => tron_tvm::execute::execute_trigger_with_gas_cap_tx_id(
            vm_stores,
            block_env,
            trigger,
            energy_limit,
            energy_limit.max(s.eth_call_gas_cap),
            deadline,
            tx_id,
        ),
        ConstantCall::Deploy(new) => tron_tvm::execute::execute_create_constant(
            vm_stores,
            block_env,
            new,
            &tx_id,
            energy_limit,
            deadline,
        ),
    }
}

/// The live `getEnergyFee()` (sun per energy) for the constant-call and
/// `estimateEnergy` feeLimit↔energy conversions. java reads it from
/// `DynamicPropertiesStore` at call time; fall back to the cached
/// config/genesis default when the key is absent.
pub fn constant_call_energy_fee(s: &RpcState) -> i64 {
    let live = s.dyn_props.get_long(b"ENERGY_FEE").unwrap_or(s.energy_fee);
    if live > 0 {
        live
    } else {
        s.energy_fee.max(1)
    }
}

/// `broadcastTransaction(tx)` — accepts a transaction but doesn't
/// broadcast (we have no P2P layer here). Returns `{"result": false,
/// "code": "OTHER_ERROR", "message": "no broadcast layer"}` so clients
/// know to retry against a node that has one.
pub fn broadcast_transaction(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Ok(json!({
        "result": false,
        "code": "OTHER_ERROR",
        "message": "broadcastTransaction not supported on this node (no P2P broadcast layer)",
    }))
}

/// `eth_sendRawTransaction(hex)` — refused in the same way.
pub fn eth_send_raw_transaction(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Err(RpcError::method_not_found(
        "eth_sendRawTransaction (no P2P broadcast layer)",
    ))
}

// =============================================================================
// eth_newFilter family
// =============================================================================

use crate::filters::{decode_filter_id, encode_filter_id, FilterKind, LogFilter};

/// java-tron's defaults of `node.jsonrpc`: `maxBlockRange`, `maxAddressSize`,
/// `maxSubTopics`; and `LogBlockQuery.MAX_RESULT`.
const MAX_LOG_BLOCKS: i64 = 5000;
const MAX_LOG_ADDRESSES: usize = 1000;
const MAX_TOPIC_CHOICES: usize = 1000;
const MAX_LOGS: usize = 10_000;

/// The filter of `eth_getLogs` and `eth_newFilter` (java `LogFilter` and
/// `LogFilterWrapper`).
fn parse_log_filter(p: &Value, s: &RpcState) -> Result<LogFilter, RpcError> {
    let filter = p
        .get(0)
        .and_then(Value::as_object)
        .ok_or_else(|| RpcError::invalid_params("invalid filter request"))?;
    // Logs are stored under the 20 bytes the VM knows an address by.
    let address = |text: &str| parse_eth_address(text).ok().map(|a| a.as_bytes()[1..].to_vec());
    let addresses = match filter.get("address") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::String(text)) => vec![address(text)
            .ok_or_else(|| RpcError::invalid_params(format!("invalid address: {text}")))?],
        Some(Value::Array(list)) if list.len() > MAX_LOG_ADDRESSES => {
            return Err(RpcError::invalid_params(format!("exceed max addresses: {MAX_LOG_ADDRESSES}")))
        }
        Some(Value::Array(list)) => list
            .iter()
            .enumerate()
            .map(|(i, item)| {
                item.as_str().and_then(address).ok_or_else(|| {
                    let item = bare(item);
                    RpcError::invalid_params(format!("invalid address at index {i}: {item}"))
                })
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err(RpcError::invalid_params("invalid addresses in query")),
    };

    let topic = |item: &Value| {
        item.as_str()
            .map(|text| text.strip_prefix("0x").unwrap_or(text))
            .filter(|digits| matches!(digits.len(), 63 | 64))
            .and_then(|digits| word_of(digits, "topic").ok())
            .map(|word| word.to_vec())
            .ok_or_else(|| RpcError::invalid_params(format!("invalid topic(s): {}", bare(item))))
    };
    let topics = filter.get("topics").and_then(Value::as_array).map_or(&[][..], Vec::as_slice);
    if topics.len() > 4 {
        return Err(RpcError::invalid_params("topics size should be <= 4"));
    }
    let topics = topics
        .iter()
        .map(|position| match position {
            Value::Null => Ok(Vec::new()),
            Value::String(_) => Ok(vec![topic(position)?]),
            Value::Array(choices) if choices.len() > MAX_TOPIC_CHOICES => {
                Err(RpcError::invalid_params(format!("exceed max topics: {MAX_TOPIC_CHOICES}")))
            }
            Value::Array(choices) => choices.iter().map(topic).collect(),
            _ => Err(RpcError::invalid_params("invalid topic(s)")),
        })
        .collect::<Result<_, _>>()?;

    let (block, from_block, to_block) = log_blocks(filter, s)?;
    Ok(LogFilter { block, from_block, to_block, addresses, topics })
}

/// A value as java writes it into a message, a string without quotes.
fn bare(v: &Value) -> String {
    v.as_str().map_or_else(|| v.to_string(), str::to_owned)
}

/// The block a filter names by its hash, and the first and the last block of its
/// range, `i64::MAX` for one without an end. `latest` as the end is no end: a filter
/// that is kept goes on with the chain.
fn log_blocks(
    filter: &serde_json::Map<String, Value>,
    s: &RpcState,
) -> Result<(Option<tron_types::BlockId>, i64, i64), RpcError> {
    let text = |name: &str| filter.get(name).and_then(Value::as_str);
    if let Some(hash) = text("blockHash") {
        if text("fromBlock").or(text("toBlock")).is_some() {
            return Err(RpcError::invalid_params(
                "cannot specify both BlockHash and FromBlock/ToBlock, choose one or the other",
            ));
        }
        let id = tron_types::BlockId::from_raw(parse_hash(hash)?);
        let Some(row) = there(s.blocks.get_row(&id))? else {
            return Err(RpcError::invalid_params("invalid blockHash"));
        };
        // A block of another branch may still become one of the chain.
        let num = id.num() as i64;
        if num > 0 && matches!(results_of(&id, &row, s)?, Results::Gone) {
            return Err(pruned());
        }
        return Ok((Some(id), num, num));
    }
    let number = |name: &str| {
        let Some(text) = text(name).filter(|text| !text.is_empty()) else { return Ok(None) };
        let num = match block_of_tag(text, s) {
            Some(num) => num?,
            None if text.starts_with("0x") => parse_block_number(text)?,
            None => return Err(RpcError::invalid_params("Incorrect hex syntax")),
        };
        Ok(Some(num))
    };
    let from = number("fromBlock")?;
    let to = match text("toBlock") {
        Some(tag) if tag.eq_ignore_ascii_case("latest") => i64::MAX,
        _ => number("toBlock")?.unwrap_or(i64::MAX),
    };
    let head = head_number(s)?;
    let from = from.unwrap_or(to.min(head));
    if from > to {
        return Err(RpcError::invalid_params("please verify: fromBlock <= toBlock"));
    }
    // The genesis block has no results and is no reason to refuse.
    let first = from.max(1);
    if first <= to.min(head) && matches!(kept_chain_block(first, s)?, Some((_, _, Results::Gone))) {
        return Err(pruned());
    }
    Ok((None, from, to))
}

/// `eth_newFilter(filterObject)` — register a log filter.
pub fn eth_new_filter(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    // Final blocks are long behind the new ones a filter waits for.
    let finalized = |name: &str| {
        p[0][name].as_str().is_some_and(|text| text.eq_ignore_ascii_case("finalized"))
    };
    if finalized("fromBlock") || finalized("toBlock") {
        return Err(RpcError::invalid_params("invalid block range params"));
    }
    let filter = parse_log_filter(p, s)?;
    new_filter(FilterKind::Log(filter), s)
}

fn new_filter(kind: FilterKind, s: &RpcState) -> Result<Value, RpcError> {
    let id = s.filters.create(kind);
    id.map(encode_filter_id).map_err(|message| RpcError { code: -32005, message, data: None })
}

/// `eth_newBlockFilter()` — register a filter that tracks new blocks.
pub fn eth_new_block_filter(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    new_filter(FilterKind::BlockHeader, s)
}

/// `eth_newPendingTransactionFilter()` — an addition, java-tron has no such
/// method. The filter never reports anything: it is there for libraries that ask
/// for it and stop at an error.
pub fn eth_new_pending_transaction_filter(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    new_filter(FilterKind::PendingTransaction, s)
}

/// The filter a parameter names. `None` for what is no id at all: there is no
/// such filter.
fn filter_param(p: &Value) -> Result<Option<u128>, RpcError> {
    let id = text(p, 0).ok_or_else(|| RpcError::invalid_params("invalid params"))?;
    Ok(decode_filter_id(id))
}

/// `eth_uninstallFilter(filter_id)` — drop a filter from the
/// registry. Returns `true` if it existed.
pub fn eth_uninstall_filter(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let id = filter_param(p)?;
    Ok(Value::Bool(id.is_some_and(|id| s.filters.uninstall(id))))
}

/// `eth_getFilterChanges(filter_id)` — what has happened since the last question.
/// After a change of branch a log filter gives the logs of the old blocks with
/// `"removed": true`, the newest block first, and then those of the new blocks. A
/// block filter gives the hashes of the new ones and says nothing of the old
/// (java `TronJsonRpcImpl.handleLogsFilter`, `handleBLockFilter`). What cannot be
/// told for want of the results is told the next time, and so is all of it until
/// [`Told::confirm`] is called: the answer may yet be too large.
pub fn eth_get_filter_changes(p: &Value, s: &RpcState) -> Result<(Value, Told), RpcError> {
    let id = filter_param(p)?;
    let Some((id, (kind, events, upto))) = id.and_then(|id| Some((id, s.filters.news(id)?))) else {
        return Err(RpcError::server_error("filter not found"));
    };
    let mut out = Vec::new();
    match kind {
        FilterKind::Log(f) => {
            for event in events {
                if !f.takes(&event.id) {
                    continue;
                }
                let found = match &event.logs {
                    Some(logs) => logs_of_block(&f, &event.id, logs.iter().map(|(place, info)| (*place, info)), event.removed),
                    None => {
                        let row = there(s.blocks.get_row(&event.id))?.ok_or_else(pruned)?;
                        let infos = results_of(&event.id, &row, s)?.required(row.tx_ids.len())?;
                        logs_of_block(&f, &event.id, infos.iter().enumerate(), event.removed)
                    }
                };
                out.extend(found);
            }
        }
        FilterKind::BlockHeader => {
            let new = events.iter().filter(|event| !event.removed);
            out.extend(new.map(|event| json!(hex_bytes(event.id.as_bytes()))));
        }
        FilterKind::PendingTransaction => {}
    }
    Ok((Value::Array(out), Told { filters: s.filters.clone(), id, upto }))
}

/// How far a filter has been told in an answer that has not been given yet.
pub struct Told {
    filters: std::sync::Arc<crate::FilterRegistry>,
    id: u128,
    upto: u64,
}

impl Told {
    /// The answer has been given.
    pub fn confirm(self) {
        self.filters.told(self.id, self.upto);
    }
}

/// `eth_getFilterLogs(filter_id)` — return ALL logs matching the
/// filter (not a delta). Only valid for log filters.
pub fn eth_get_filter_logs(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let id = filter_param(p)?;
    match id.and_then(|id| s.filters.peek(id)) {
        Some(FilterKind::Log(f)) => logs_in_range(&f, s),
        _ => Err(RpcError::server_error("filter not found")),
    }
}

/// All logs of a filter, if its range is not too long (java
/// `LogFilterWrapper.validateBlockRange`).
fn logs_in_range(f: &LogFilter, s: &RpcState) -> Result<Value, RpcError> {
    if let Some(id) = f.block.filter(|id| id.num() > 0) {
        let row = there(s.blocks.get_row(&id))?.ok_or_else(pruned)?;
        let infos = results_of(&id, &row, s)?.required(row.tx_ids.len())?;
        let mut out = Vec::new();
        add_logs(&mut out, logs_of_block(f, &id, infos.iter().enumerate(), false))?;
        return Ok(Value::Array(out));
    }
    for _ in 0..BRANCH_READS {
        let branch = s.filters.branch();
        let to = f.to_block.min(head_number(s)?);
        if to - f.from_block > MAX_LOG_BLOCKS {
            return Err(RpcError::invalid_params(format!("exceed max block range: {MAX_LOG_BLOCKS}")));
        }
        let logs = collect_logs(s, f.from_block, to, f)?;
        if let (Some(logs), true) = (logs, s.filters.branch() == branch) {
            return Ok(Value::Array(logs));
        }
    }
    Err(branch_changing())
}

fn add_logs(out: &mut Vec<Value>, logs: Vec<Value>) -> Result<(), RpcError> {
    out.extend(logs);
    if out.len() > MAX_LOGS {
        return Err(RpcError {
            code: -32005,
            message: format!("query returned more than {MAX_LOGS} results"),
            data: None,
        });
    }
    Ok(())
}

/// The logs of the blocks `from..=to` that match (java `LogMatch`), of every one of
/// them or an error. `None` if the chain has changed its branch meanwhile, so that
/// they may be of both.
fn collect_logs(s: &RpcState, from: i64, to: i64, f: &LogFilter) -> Result<Option<Vec<Value>>, RpcError> {
    let last_final = final_number(s)?;
    let mut out: Vec<Value> = Vec::new();
    let mut may_go = Vec::new();
    // The genesis block has no results.
    for num in from.max(1)..=to {
        // The last block has just been there.
        let read = |id: &tron_types::BlockId| s.blocks.get_time_and_tx_ids(id);
        let found = chain_row(num, s, read, |(time, tx_ids)| (*time, &tx_ids[..]))?;
        let Some((id, (_, tx_ids), results)) = kept_or_pruned(num, found, s)? else { return Ok(None) };
        let infos = results.required(tx_ids.len())?;
        add_logs(&mut out, logs_of_block(f, &id, infos.iter().enumerate(), false))?;
        if num > last_final {
            may_go.push(id);
        }
    }
    // While the branch changes the last block goes back and comes up again, and
    // above it the index has the old one still.
    let mut same = head_number(s)? >= to;
    for id in &may_go {
        same = same && in_chain(id, s)?;
    }
    Ok(same.then_some(out))
}

/// The logs of one block that match (java `LogMatch.matchBlock`). `infos`: the results that have
/// any, with the places of their transactions.
fn logs_of_block<'a>(
    f: &LogFilter,
    id: &tron_types::BlockId,
    infos: impl Iterator<Item = (usize, &'a tron_proto::TransactionInfo)>,
    removed: bool,
) -> Vec<Value> {
    let block_hash = json!(hex_bytes(id.as_bytes()));
    // The index of a log counts through the whole block.
    let logs = infos.flat_map(|(i, info)| info.log.iter().map(move |log| (i, info, log)));
    logs.enumerate()
        .filter(|(_, (_, _, log))| log_matches(f, log))
        .map(|(n, (i, info, log))| encode_log(log, n as u64, i as u64, info, &block_hash, removed))
        .collect()
}

/// java `LogFilter.matchesExactly`. A position of the filter the log has no
/// topic for fails it, also one that would take any topic.
fn log_matches(f: &LogFilter, log: &tron_proto::transaction_info::Log) -> bool {
    (f.addresses.is_empty() || f.addresses.contains(&log.address))
        && f.topics.len() <= log.topics.len()
        && f.topics.iter().zip(&log.topics).all(|(any_of, topic)| any_of.is_empty() || any_of.contains(topic))
}

// =============================================================================
// eth_sendRawTransaction (mempool-backed)
// =============================================================================

/// `eth_sendRawTransaction(hex)` — accepts a raw transaction. Per
/// the TRON protocol the payload is a protobuf-encoded `Transaction`
/// (NOT Ethereum-RLP); wallets that need Ethereum-compat must
/// re-encode before calling.
pub fn eth_send_raw_transaction_v2(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let Some(mempool) = &s.mempool else {
        return Err(RpcError {
            code: -32004,
            message: "eth_sendRawTransaction: no mempool attached on this node".into(),
            data: None,
        });
    };
    let hex_str = p
        .get(0)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing raw tx"))?;
    let raw = parse_hex_bytes(hex_str)?;
    match mempool.submit_tron(&raw) {
        crate::mempool::SubmitOutcome::Accepted(tx_id) => Ok(Value::String(hex_bytes(&tx_id))),
        crate::mempool::SubmitOutcome::Rejected { reason, .. } => {
            Err(RpcError::invalid_params(format!("rejected: {reason}")))
        }
        crate::mempool::SubmitOutcome::Unsupported => Err(RpcError {
            code: -32004,
            message: "mempool rejected: unsupported tx type".into(),
            data: None,
        }),
    }
}

/// `broadcastTransaction(txObject)` — TRON-form transaction submission.
/// Returns the TRON-style result envelope `{result, txid, code}`.
/// Convert a signed TronWeb envelope to the FULL Transaction wire message.
/// raw_data_hex is only Transaction.raw; treating it as Transaction drops signatures.
/// A body that is no transaction is an error of the request. Whether one may come
/// without signatures (`signature` absent, null or empty) is not asked here: a
/// transfer from a shielded address does, and the pool tells it from the others. Nor
/// is the length of a signature: the pool judges it, as in the bytes.
/// A string is the wire itself.
fn broadcast_wire(value: &Value) -> Result<Vec<u8>, RpcError> {
    if let Some(s) = value.as_str() {
        return parse_hex_bytes(s);
    }
    let obj = value.as_object().ok_or_else(|| RpcError::invalid_params("missing transaction"))?;
    let decode = |s: &str| hex::decode(s.strip_prefix("0x").unwrap_or(s))
        .map_err(|e| RpcError::invalid_params(format!("bad transaction hex: {e}")));
    let encoded = decode(obj.get("raw_data_hex").and_then(Value::as_str)
        .ok_or_else(|| RpcError::invalid_params("missing raw_data_hex on transaction object"))?)?;
    // An empty raw decodes as a default one and encodes back to nothing:
    // canonical, and no transaction.
    if encoded.is_empty() {
        return Err(RpcError::invalid_params("empty raw_data_hex on transaction object"));
    }
    let raw = tron_proto::decode_lenient::<tron_proto::transaction::Raw>(encoded.as_slice())
        .map_err(|e| RpcError::invalid_params(format!("bad transaction raw_data: {e}")))?;
    if raw.encode_to_vec() != encoded {
        return Err(RpcError::invalid_params("non-canonical raw_data wire encoding"));
    }
    // A `txID` given is checked by its type and its value: one that is no
    // string (a number, a bool, null) is no id of this transaction.
    match obj.get("txID") {
        None => {}
        Some(Value::String(id)) => {
            if decode(id)? != tron_crypto::hash::sha256(&encoded) {
                return Err(RpcError::invalid_params("txID does not match raw_data_hex"));
            }
        }
        Some(_) => return Err(RpcError::invalid_params("txID must be a hex string")),
    }
    let signatures = match obj.get("signature") {
        None | Some(Value::Null) => &[][..],
        Some(Value::Array(signatures)) => signatures,
        Some(_) => return Err(RpcError::invalid_params("invalid transaction signatures")),
    };
    let signature = signatures.iter().map(|s| {
        decode(s.as_str().ok_or_else(|| RpcError::invalid_params("invalid signature"))?)
    }).collect::<Result<Vec<_>, RpcError>>()?;
    let mut wire = tron_proto::Transaction { raw_data: Some(raw), signature, ..Default::default() }.encode_to_vec();
    // The last field of a transaction, so its bytes come after the others.
    let post_quantum = json!({"pq_auth_sig": obj.get("pq_auth_sig")});
    let post_quantum = crate::java_json::read("protocol.Transaction", &post_quantum, false)
        .map_err(|e| RpcError::invalid_params(format!("invalid transaction signatures: {e}")))?;
    wire.extend(post_quantum);
    Ok(wire)
}

/// The id of a transaction by its bytes as they were sent: the one the pool
/// gives it, whatever the order of the fields. None where nothing is signed.
fn sent_id(wire: &[u8]) -> Option<[u8; 32]> {
    let kept = tron_types::wire::transaction_as_java_keeps_it(wire, tron_chainbase::fork::chain_knows_pq())?;
    tron_types::raw_data_from_tx_bytes(&kept).filter(|raw| !raw.is_empty()).map(tron_crypto::hash::sha256)
}

/// Hands a transaction to the pool: `Accepted` with its id, or `Rejected`; and
/// the id its sender may look for, where one can be told. An error is a body
/// that is no transaction.
pub(crate) fn broadcast(
    transaction: &Value,
    s: &RpcState,
) -> Result<(crate::mempool::SubmitOutcome, Option<[u8; 32]>), RpcError> {
    use crate::mempool::{RefusalCode, SubmitOutcome};
    let refused = |code, reason: &str| SubmitOutcome::Rejected { code, reason: reason.into() };
    let wire = broadcast_wire(transaction);
    let Some(mempool) = &s.mempool else {
        let id = wire.ok().and_then(|wire| sent_id(&wire));
        let why = "broadcastTransaction not supported on this node (no mempool attached)";
        return Ok((refused(RefusalCode::Other, why), id));
    };
    let wire = wire?;
    Ok(match mempool.submit_tron(&wire) {
        SubmitOutcome::Accepted(id) => (SubmitOutcome::Accepted(id), Some(id)),
        SubmitOutcome::Unsupported => {
            (refused(RefusalCode::Other, "mempool does not support this transaction"), sent_id(&wire))
        }
        rejected => (rejected, sent_id(&wire)),
    })
}

pub fn broadcast_transaction_v2(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let transaction = p.get(0).ok_or_else(|| RpcError::invalid_params("missing transaction"))?;
    Ok(match broadcast(transaction, s)?.0 {
        crate::mempool::SubmitOutcome::Accepted(tx_id) => json!({
            "result": true,
            "txid": hex_bytes(&tx_id),
            "code": "SUCCESS",
        }),
        crate::mempool::SubmitOutcome::Rejected { code, reason } => json!({
            "result": false,
            "code": code.java_name(),
            "message": reason,
        }),
        crate::mempool::SubmitOutcome::Unsupported => unreachable!("answered as a refusal"),
    })
}

// =============================================================================
// eth_getProof
// =============================================================================

/// `eth_getProof(address, storageKeys, blockTag)` — Merkle Patricia
/// state proof.
///
/// **TRON has no global state trie.** Accounts live in individual
/// rows in `AccountStore`; storage slots in `StorageRowStore`;
/// there's no concept of an "account state root" you can produce a
/// proof from. The Ethereum-style proof shape isn't constructible
/// from our storage model.
///
/// We return an EIP-1186-shaped response with **empty** `accountProof`
/// / `storageProof.proof` arrays and the current values inline. This
/// is enough for wallets that want to *display* the account state but
/// callers that depend on the cryptographic proof must not trust it.
pub fn eth_get_proof(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let addr_str = p
        .get(0)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing address"))?;
    let addr = parse_eth_address(addr_str)?;
    let keys: Vec<Value> = match p.get(1) {
        Some(Value::Array(arr)) => arr.clone(),
        _ => Vec::new(),
    };

    let account = s
        .accounts
        .get(&addr)
        .map_err(|e| RpcError::internal(format!("account read: {e}")))?;
    let balance = account.as_ref().map(|a| a.balance).unwrap_or(0);
    let code_hash = account
        .as_ref()
        .map(|a| a.code_hash.clone())
        .unwrap_or_default();

    let storage_proof = keys
        .iter()
        .filter_map(|k| k.as_str())
        .map(|slot_str| {
            let slot = word_of(slot_str.strip_prefix("0x").unwrap_or(slot_str), "slot")?;
            Ok(json!({
                "key": slot_str,
                "value": hex_bytes(&read_slot(&addr, &slot, s)?),
                // Empty proof — TRON has no MPT. Documented in the
                // method's rustdoc.
                "proof": Vec::<Value>::new(),
            }))
        })
        .collect::<Result<Vec<Value>, RpcError>>()?;

    Ok(json!({
        "address": addr_str,
        "balance": hex_i64(balance),
        "codeHash": hex_bytes(&code_hash),
        "nonce": "0x0",
        "storageHash": format!("0x{}", "00".repeat(32)),
        // Empty proof — TRON has no MPT. Documented in the method's rustdoc.
        "accountProof": Vec::<Value>::new(),
        "storageProof": storage_proof,
    }))
}

// =============================================================================
// Account resource view  —  getAccountResource / getAccountNet
// =============================================================================
//
// These mirror java-tron's HTTP `/wallet/getaccountresource` and
// `/wallet/getaccountnet`. Together they're the single most-called pair
// of read methods from wallets — every transaction-build flow consults
// them to decide whether the sender can afford the bytes / energy.

/// java's `Wallet.getAccountNet` of a stored account.
pub fn account_net_message(
    account: &mut tron_proto::Account,
    s: &RpcState,
) -> tron_proto::AccountNetMessage {
    let dp = &s.dyn_props;
    if let Some(store) = &s.account_assets {
        store.import_all_asset(account);
    }
    apply_read_usage_recovery(account, dp);
    let asset_net_used = account.free_asset_net_usage_v2.clone();
    let free_limit = |id: &String| {
        let issue = s.assets_v2.as_ref()?.get(id.parse().ok()?).ok()??;
        Some(issue.free_asset_net_limit)
    };
    let asset_net_limit =
        asset_net_used.keys().map(|id| (id.clone(), free_limit(id).unwrap_or(0))).collect();
    tron_proto::AccountNetMessage {
        free_net_used: account.free_net_usage,
        free_net_limit: dp.free_net_limit(),
        net_used: account.net_usage,
        net_limit: tron_executor::bandwidth::calculate_global_net_limit(account, dp),
        asset_net_used,
        asset_net_limit,
        total_net_limit: dp.total_net_limit(),
        total_net_weight: dp.total_net_weight(),
    }
}

/// java's `Wallet.getAccountResource` of a stored account.
pub fn account_resource_message(
    account: &mut tron_proto::Account,
    s: &RpcState,
) -> tron_proto::AccountResourceMessage {
    let net = account_net_message(account, s);
    let dp = &s.dyn_props;
    let resource = account.account_resource.clone().unwrap_or_default();
    tron_proto::AccountResourceMessage {
        free_net_used: net.free_net_used,
        free_net_limit: net.free_net_limit,
        net_used: net.net_used,
        net_limit: net.net_limit,
        asset_net_used: net.asset_net_used,
        asset_net_limit: net.asset_net_limit,
        total_net_limit: net.total_net_limit,
        total_net_weight: net.total_net_weight,
        total_tron_power_weight: dp.total_tron_power_weight(),
        tron_power_used: tron_power_usage(account),
        tron_power_limit: tron_tvm::votes::all_tron_power(account) / 1_000_000,
        energy_used: resource.energy_usage,
        energy_limit: tron_executor::energy::calculate_global_energy_limit(account, dp),
        total_energy_limit: dp.total_energy_current_limit(),
        total_energy_weight: dp.total_energy_weight(),
        storage_used: resource.storage_usage,
        storage_limit: resource.storage_limit,
    }
}

/// `getAccountResource(address)`: `{}` where there is no such account.
pub fn get_account_resource(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let account = named_account(p, s)?;
    Ok(account.map_or_else(|| json!({}), |mut a| print(&account_resource_message(&mut a, s), s.visible)))
}

/// `getAccountNet(address)`: `{}` where there is no such account.
pub fn get_account_net(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let account = named_account(p, s)?;
    Ok(account.map_or_else(|| json!({}), |mut a| print(&account_net_message(&mut a, s), s.visible)))
}

/// java-tron `AccountCapsule.getTronPowerUsage` — voting power already cast,
/// i.e. the sum of the account's vote counts.
fn tron_power_usage(account: &tron_proto::Account) -> i64 {
    account.votes.iter().map(|v| v.vote_count).sum()
}

// =============================================================================
// Delegate / unfreeze read methods (v2)
// =============================================================================

/// `getDelegatedResourceV2(from, to)`.
pub fn get_delegated_resource_v2(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let (from, to) = delegation_pair(p)?;
    Ok(print(&delegations_v2(&from, &to, s)?, s.visible))
}

/// What `from` has delegated to `to`: what it may take back, and what is locked.
pub fn delegations_v2(
    from: &Address,
    to: &Address,
    s: &RpcState,
) -> Result<tron_proto::DelegatedResourceList, RpcError> {
    let unlocked = tron_chainbase::DelegatedResourceStore::v2_unlocked_key(from, to);
    let locked = tron_chainbase::DelegatedResourceStore::v2_locked_key(from, to);
    delegated_resources(s, &[&unlocked, &locked], delegated_resource_non_empty)
}

/// java-tron `Wallet.nonEmptyResource` — a delegated-resource row counts
/// only if at least one of its expire/frozen fields is non-zero.
pub fn delegated_resource_non_empty(r: &tron_proto::DelegatedResource) -> bool {
    r.expire_time_for_bandwidth != 0
        || r.expire_time_for_energy != 0
        || r.frozen_balance_for_bandwidth != 0
        || r.frozen_balance_for_energy != 0
}

/// `getDelegatedResourceAccountIndex(address)` — for V1 delegations:
/// the `(fromAccounts, toAccounts)` summary for `address`. Reads the
/// V1 prefix-0x01/0x02 index entries.
pub fn get_delegated_resource_account_index(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    if s.delegated_resource_account_index.is_none() {
        return Ok(Value::Null);
    }
    Ok(print(&delegation_index(&named_address(p)?, s)?, s.visible))
}

/// With whom an account shares by the first model of staking. A row that has all
/// of them, as they were kept at first, goes before the single ones (java
/// `getIndex`).
pub fn delegation_index(
    address: &Address,
    s: &RpcState,
) -> Result<tron_proto::DelegatedResourceAccountIndex, RpcError> {
    let key = tron_chainbase::DelegatedResourceAccountIndexStore::legacy_key(address);
    let whole = s.delegated_resource_account_index.as_ref().map(|index| index.get_raw(&key)).transpose()?;
    match whole.flatten() {
        Some(whole) => Ok(whole),
        None => scan_delegate_account_index(s, address, tron_chainbase::V1_FROM_PREFIX, tron_chainbase::V1_TO_PREFIX),
    }
}

/// `getDelegatedResourceAccountIndexV2(address)`.
pub fn get_delegated_resource_account_index_v2(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    if s.delegated_resource_account_index.is_none() {
        return Ok(Value::Null);
    }
    Ok(print(&delegation_index_v2(&named_address(p)?, s)?, s.visible))
}

/// With whom an account shares its resources (java `getV2Index`).
pub fn delegation_index_v2(
    address: &Address,
    s: &RpcState,
) -> Result<tron_proto::DelegatedResourceAccountIndex, RpcError> {
    scan_delegate_account_index(s, address, tron_chainbase::V2_FROM_PREFIX, tron_chainbase::V2_TO_PREFIX)
}

/// Port of java-tron `DelegatedResourceAccountIndexStore.getWithPrefix`.
/// Prefix-scans the FROM slice (`from_prefix ‖ address` → `toAccounts`)
/// and the TO slice (`to_prefix ‖ address` → `fromAccounts`), each sorted
/// by the row's `timestamp`, and assembles a single
/// `DelegatedResourceAccountIndex` keyed on `address`. Returns an empty
/// (but `account`-populated) index when no rows match — matching java,
/// which always returns a non-null capsule.
pub fn scan_delegate_account_index(
    s: &RpcState,
    address: &Address,
    from_prefix: u8,
    to_prefix: u8,
) -> Result<tron_proto::DelegatedResourceAccountIndex, RpcError> {
    let collect_sorted = |prefix: u8| -> Result<Vec<Vec<u8>>, RpcError> {
        let Some(backend) = &s.delegated_resource_account_index_backend else {
            return Ok(Vec::new());
        };
        let mut key = Vec::with_capacity(1 + ADDRESS_LENGTH);
        key.push(prefix);
        key.extend_from_slice(address.as_bytes());
        let rows = backend
            .scan_prefix(&key)
            .map_err(|e| RpcError::internal(format!("delegate index scan: {e}")))?;
        // Decode each row, keep (timestamp, account), sort by timestamp.
        let mut decoded: Vec<(i64, Vec<u8>)> = rows
            .into_iter()
            .filter_map(|(_, v)| {
                tron_proto::decode_lenient::<tron_proto::DelegatedResourceAccountIndex>(v.as_slice())
                    .ok()
                    .map(|idx| (idx.timestamp, idx.account))
            })
            .collect();
        decoded.sort_by_key(|(ts, _)| *ts);
        Ok(decoded.into_iter().map(|(_, acc)| acc).collect())
    };
    Ok(tron_proto::DelegatedResourceAccountIndex {
        account: address.as_bytes().to_vec(),
        to_accounts: collect_sorted(from_prefix)?,
        from_accounts: collect_sorted(to_prefix)?,
        timestamp: 0,
    })
}

/// `getCanWithdrawUnfreezeAmount(address, timestamp_ms)` — sum of
/// expired `unfrozen_v2[]` entries that would be released by a
/// `WithdrawExpireUnfreeze` at `timestamp`. Used by staking UIs to
/// surface a "claim" CTA.
pub fn get_can_withdraw_unfreeze_amount(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let at = p.get(1).and_then(|v| v.as_i64()).unwrap_or(0);
    let amount = withdrawable(&named_address(p)?, at, s)?;
    Ok(print(&tron_proto::CanWithdrawUnfreezeAmountResponseMessage { amount }, s.visible))
}

/// What an account has unstaked and may withdraw at a time. Zero is the time of
/// the latest block; at a negative one nothing has expired.
pub fn withdrawable(owner: &Address, at_ms: i64, s: &RpcState) -> Result<i64, RpcError> {
    let now_ms = match at_ms {
        0 => s.dyn_props.latest_block_header_timestamp().unwrap_or(0),
        named => named,
    };
    let account = stored_account(owner, s)?.filter(|_| now_ms >= 0).unwrap_or_default();
    let expired = account.unfrozen_v2.iter().filter(|u| u.unfreeze_expire_time <= now_ms);
    Ok(expired.map(|u| u.unfreeze_amount).sum())
}

/// `getAvailableUnfreezeCount(address)`.
pub fn get_available_unfreeze_count(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let count = unstakes_left(&named_address(p)?, s)?;
    Ok(print(&tron_proto::GetAvailableUnfreezeCountResponseMessage { count }, s.visible))
}

/// How many times more an account may unstake. What has expired and was not
/// withdrawn does not count; an unknown account has none.
pub fn unstakes_left(owner: &Address, s: &RpcState) -> Result<i64, RpcError> {
    let now_ms = s.dyn_props.latest_block_header_timestamp().unwrap_or(0);
    Ok(stored_account(owner, s)?.map_or(0, |account| {
        let active = account.unfrozen_v2.iter().filter(|u| u.unfreeze_expire_time > now_ms).count();
        tron_actuator_unfreeze_max_times().saturating_sub(active) as i64
    }))
}

/// Local mirror of `tron_actuator::freeze_v2::UNFREEZE_MAX_TIMES`.
/// Inlined here to avoid an extra crate-edge dependency.
const fn tron_actuator_unfreeze_max_times() -> usize {
    32
}

// =============================================================================
// Block pagination
// =============================================================================

/// `getBlock(id_or_num, detail)` — unified block fetch. java-tron's
/// HTTP `/wallet/getblock` takes a single value that's either:
///
/// * a hex block hash → fetched via `block_index`'s reverse lookup
///   (we look up via `BlockStore::get_by_hash`), OR
/// * an integer / numeric string → block number → `block_index.get(n)`
///
/// `detail` (default true) controls whether transactions are inlined.
pub fn get_block(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let first = p.get(0);
    let detail = p.get(1).and_then(|v| v.as_bool()).unwrap_or(true);
    let id_opt = if let Some(num) = first.and_then(|v| v.as_i64()) {
        s.block_index.get(num).ok()
    } else if let Some(s_str) = first.and_then(|v| v.as_str()) {
        // Numeric string → block number.
        if let Ok(num) = s_str.parse::<i64>() {
            s.block_index.get(num).ok()
        } else {
            // Treat as a 32-byte hash.
            match parse_hex_bytes(s_str) {
                Ok(b) if b.len() == 32 => {
                    let mut h = [0u8; 32];
                    h.copy_from_slice(&b);
                    Some(tron_types::BlockId::from_raw(h))
                }
                _ => None,
            }
        }
    } else {
        // No argument → head block.
        let head = s.dyn_props.latest_block_header_number().unwrap_or(0);
        s.block_index.get(head).ok()
    };
    let Some(id) = id_opt else {
        return Ok(Value::Null);
    };
    let Ok(row) = s.blocks.get_row(&id) else {
        return Ok(Value::Null);
    };
    Ok(encode_block_for_rpc(&id, &row, detail))
}

/// `getBlockById(hash)` — block lookup by 32-byte hash.
pub fn get_block_by_id(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let hash_str = p
        .get(0)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing block hash"))?;
    let bytes = parse_hex_bytes(hash_str)?;
    if bytes.len() != 32 {
        return Err(RpcError::invalid_params("block hash must be 32 bytes"));
    }
    let mut h = [0u8; 32];
    h.copy_from_slice(&bytes);
    let id = tron_types::BlockId::from_raw(h);
    let Ok(row) = s.blocks.get_row(&id) else {
        return Ok(Value::Null);
    };
    Ok(encode_block_for_rpc(&id, &row, true))
}

/// `getBlockByLimitNext(start_num, end_num)` — half-open range
/// `[start_num, end_num)`. java-tron caps the request at 100 blocks
/// per call to bound the response size; we mirror that cap.
pub fn get_block_by_limit_next(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let start = p
        .get(0)
        .and_then(|v| v.as_i64())
        .ok_or_else(|| RpcError::invalid_params("missing start_num"))?;
    let end = p
        .get(1)
        .and_then(|v| v.as_i64())
        .ok_or_else(|| RpcError::invalid_params("missing end_num"))?;
    if end <= start {
        return Ok(json!({ "block": Vec::<Value>::new() }));
    }
    const MAX_PAGE: i64 = 100;
    let effective_end = (start + MAX_PAGE).min(end);
    let mut out = Vec::with_capacity((effective_end - start) as usize);
    for num in start..effective_end {
        let Ok(id) = s.block_index.get(num) else { continue };
        let Ok(row) = s.blocks.get_row(&id) else { continue };
        out.push(encode_block_for_rpc(&id, &row, true));
    }
    Ok(json!({ "block": out }))
}

/// `getBlockByLatestNum(num)` — the last `num` blocks, oldest first.
/// Caps at 100 blocks per call to match java-tron's
/// `WalletApi.getBlockByLatestNum2` bound.
pub fn get_block_by_latest_num(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let n = p
        .get(0)
        .and_then(|v| v.as_i64())
        .ok_or_else(|| RpcError::invalid_params("missing num"))?;
    if n <= 0 {
        return Ok(json!({ "block": Vec::<Value>::new() }));
    }
    let head = s.dyn_props.latest_block_header_number().unwrap_or(0);
    let take = n.min(100).min(head + 1);
    let start = (head + 1 - take).max(0);
    let mut out = Vec::with_capacity(take as usize);
    for num in start..=head {
        let Ok(id) = s.block_index.get(num) else { continue };
        let Ok(row) = s.blocks.get_row(&id) else { continue };
        out.push(encode_block_for_rpc(&id, &row, true));
    }
    Ok(json!({ "block": out }))
}

/// The stored blocks at these heights as java's `BlockList` is written.
pub(crate) fn wallet_blocks(heights: std::ops::Range<i64>, s: &RpcState) -> Value {
    let blocks: Vec<Value> = heights
        .filter_map(|num| {
            let id = s.block_index.get(num).ok()?;
            let block = s.blocks.get_raw(&id).ok()?;
            Some(print_block(&id, &block, s.visible))
        })
        .collect();
    json!({ "block": blocks })
}

// =============================================================================
// Contract / asset / proposal lookups
// =============================================================================

/// Resolve a contract row the way java-tron's `Wallet.getContract` /
/// `getContractInfo` do: the account must exist, the `contract` store
/// must have a row, and the ABI (split into the `abi` column family on
/// post-split chains) is stitched back onto the proto when present.
pub fn load_contract_with_abi(
    s: &RpcState,
    addr: &tron_crypto::address::Address,
) -> Result<Option<tron_proto::SmartContract>, RpcError> {
    let Some(contracts) = &s.contracts else {
        return Ok(None);
    };
    // java: `accountStore.get(address) == null` → null response.
    let account_exists = s
        .accounts
        .get(addr)
        .map_err(|e| RpcError::internal(format!("account read: {e}")))?
        .is_some();
    if !account_exists {
        return Ok(None);
    }
    let Some(mut contract) = contracts
        .get(addr)
        .map_err(|e| RpcError::internal(format!("contract read: {e}")))?
    else {
        return Ok(None);
    };
    if let Some(abis) = &s.abis {
        if let Some(abi) = abis.get(addr)? {
            contract.abi = Some(abi);
        }
    }
    Ok(Some(contract))
}

/// `getContract(address)` — the static `SmartContract` metadata
/// (origin, ABI, contract_address, name, settings). Does NOT include
/// runtime code; use `getContractInfo` or `eth_getCode` for that.
pub fn get_contract(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let addr_str = p
        .get(0)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing contract address"))?;
    let addr = parse_eth_address(addr_str)?;
    // java-tron returns an empty object (not null) for a non-contract.
    Ok(load_contract_with_abi(s, &addr)?.map_or_else(|| json!({}), |contract| print(&contract, s.visible)))
}

/// `getContractInfo(address)`.
pub fn get_contract_info(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let info = contract_info(&named_address(p)?, s)?;
    Ok(info.map_or_else(|| json!({}), |info| print(&info, s.visible)))
}

/// A contract with the code that runs, kept under its address, and with the state
/// of its dynamic Energy as it is in this cycle; what is stored may be older.
pub fn contract_info(
    addr: &Address,
    s: &RpcState,
) -> Result<Option<tron_proto::SmartContractDataWrapper>, RpcError> {
    let Some(contract) = load_contract_with_abi(s, addr)? else { return Ok(None) };
    // java: a contract row without code yields runtimecode = "".
    let runtime_code = match &s.code {
        Some(code) => code.get(addr.as_bytes())?.unwrap_or_default(),
        None => Vec::new(),
    };

    let current_cycle = s.dyn_props.current_cycle_number();
    let contract_state = match &s.eth_call_backends {
        Some(b) => {
            let cs = tron_chainbase::ContractStateStore::new(b.contract_state.clone());
            let threshold = s.dyn_props.get_long(b"DYNAMIC_ENERGY_THRESHOLD").unwrap_or(0);
            let increase = s
                .dyn_props
                .get_long(b"DYNAMIC_ENERGY_INCREASE_FACTOR")
                .unwrap_or(0);
            let max_factor = s.dyn_props.get_long(b"DYNAMIC_ENERGY_MAX_FACTOR").unwrap_or(0);
            cs.caught_up_view(
                addr,
                current_cycle,
                threshold,
                increase,
                max_factor,
                s.dyn_props.allow_strict_math(),
            )
            .map_err(|e| RpcError::internal(format!("contract state read: {e}")))?
        }
        None => tron_proto::ContractState {
            update_cycle: current_cycle,
            ..Default::default()
        },
    };
    Ok(Some(tron_proto::SmartContractDataWrapper {
        smart_contract: Some(contract),
        runtimecode: runtime_code,
        contract_state: Some(contract_state),
    }))
}

/// `getProposalById(id)`.
pub fn get_proposal_by_id(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let proposal = proposal(named_number(p, "missing proposal id")?, s)?;
    Ok(proposal.map_or_else(|| json!({}), |proposal| print(&proposal, s.visible)))
}

pub fn proposal(id: i64, s: &RpcState) -> Result<Option<tron_proto::Proposal>, RpcError> {
    let proposal = s.proposals.as_ref().map_or(Ok(None), |proposals| proposals.get(id));
    proposal.map_err(|e| RpcError::internal(format!("proposal read: {e}")))
}

/// `getAssetIssueByAccount(owner_address)` — every asset issued by the
/// given account. Most accounts have 0 or 1.
pub fn get_asset_issue_by_account(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let owner = named_address(p)?;
    Ok(print_assets(assets(s, |asset| asset.owner_address == owner.as_bytes())?, s))
}

/// `getTransactionFromPending(id)`: one that waits for a block.
pub fn get_transaction_from_pending(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let id = parse_hex_bytes(p.get(0).and_then(|v| v.as_str()).unwrap_or(""))?;
    let found = pending_transaction(&id, s);
    Ok(found.map_or(Value::Null, |(transaction, wire)| print_transaction_of(&transaction, &wire, s.visible)))
}

/// The transaction of this id, if it waits for a block, and as it is kept.
pub fn pending_transaction(id: &[u8], s: &RpcState) -> Option<(tron_proto::Transaction, Vec<u8>)> {
    let found = pending(s).into_iter().find(|entry| entry.tx_id[..] == id[..])?;
    Some((tron_proto::decode_lenient::<tron_proto::Transaction>(&found.raw_bytes[..]).ok()?, found.raw_bytes))
}

/// `getTransactionListFromPending`: the ids of all that wait for a block.
pub fn get_transaction_list_from_pending(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(print(&pending_ids(s), s.visible))
}

/// The ids of all transactions that wait for a block.
pub fn pending_ids(s: &RpcState) -> tron_proto::TransactionIdList {
    let tx_id = pending(s).into_iter().map(|entry| hex::encode(entry.tx_id)).collect();
    tron_proto::TransactionIdList { tx_id }
}

fn pending(s: &RpcState) -> Vec<crate::mempool::MempoolEntry> {
    s.mempool.as_ref().map(|mempool| mempool.pending_snapshot()).unwrap_or_default()
}

/// `getTransactionReceiptById(id)`: of the transaction's result only what it cost.
pub fn get_transaction_receipt_by_id(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let mut info = get_transaction_info_by_id(p, s)?;
    Ok(match info.get_mut("receipt") {
        Some(receipt) => json!({ "Receipt": receipt.take() }),
        None => Value::Null,
    })
}

/// `validateAddress(address)`: hexadecimal without `0x`, Base58 or base64, told
/// apart by the length as in java.
pub fn validate_address(p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    let address = p
        .get(0)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing address"))?;
    let (bytes, form) = match address.len() {
        42 => (hex::decode(address).ok(), "Hex string format"),
        34 => (
            tron_crypto::base58check::decode_address(address).ok().map(|a| a.as_bytes().to_vec()),
            "Base58check format",
        ),
        28 => (base64_bytes(address), "Base64 format"),
        _ => return Ok(json!({ "result": false, "message": "Length error" })),
    };
    let valid = bytes.is_some_and(|b| b.len() == ADDRESS_LENGTH && b[0] == 0x41);
    Ok(json!({ "result": valid, "message": if valid { form } else { "Invalid address" } }))
}

/// Base64 without padding: an address takes whole groups.
fn base64_bytes(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    for group in text.as_bytes().chunks(4) {
        let mut bits = 0u32;
        for c in group {
            let six = match c {
                b'A'..=b'Z' => c - b'A',
                b'a'..=b'z' => c - b'a' + 26,
                b'0'..=b'9' => c - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                _ => return None,
            };
            bits = bits << 6 | u32::from(six);
        }
        out.extend(&bits.to_be_bytes()[1..]);
    }
    Some(out)
}

/// `getPendingSize` — number of transactions in our local mempool.
/// Returns 0 when no mempool is attached (the same shape a quiescent
/// java-tron full node returns).
pub fn get_pending_size(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let n = s.mempool.as_ref().map(|m| m.pending_count() as i64).unwrap_or(0);
    Ok(json!({ "pendingSize": int64(n) }))
}

// =============================================================================
// txpool_* (geth-compatible mempool inspection)
// =============================================================================
//
// Ethereum tooling expects three methods to enumerate the local mempool:
//   * `txpool_status`  — counts only.
//   * `txpool_content` — full txs grouped by sender → nonce → tx object.
//   * `txpool_inspect` — like content but with summary strings.
//
// java-tron doesn't ship these (TRON's HTTP API exposes
// `wallet/getpendingsize` instead), but the ecosystem clients
// (Hardhat, ethers, foundry) probe for them. java-tron's lack is one
// of the recurring sources of "this node looks dead" reports from
// people coming over from Ethereum.
//
// TRON-specific shape choices, since TRON txs have no per-account
// nonce:
//   * Group by signer address (the recovered owner from the first
//     contract). For multi-contract txs we use the first contract's
//     owner — matches what every TRON wallet displays as "from".
//   * Use the tx_id hex as the inner "nonce" key. Stable, unique, and
//     clients that just iterate the map don't care about ordering.
//   * `queued` is always empty — TRON has no concept of nonce-gapped
//     pending txs.

/// Format a 21-byte TRON address as the lowercase `0x41` + 20-byte
/// hex string clients expect.
fn fmt_tron_address(addr: &[u8]) -> String {
    if addr.len() == 21 {
        format!("0x{}", hex::encode(addr))
    } else {
        format!("0x{}", hex::encode(addr))
    }
}

fn contract_owner_address(contract: &tron_proto::transaction::Contract) -> Vec<u8> {
    use tron_proto::transaction::contract::ContractType;
    let Ok(kind) = ContractType::try_from(contract.r#type) else { return Vec::new() };
    let bytes = contract.parameter.as_ref().map_or(&[][..], |any| any.value.as_slice());
    macro_rules! owner {
        ($($name:ident),* $(,)?) => {
            match kind {
                $(ContractType::$name => tron_proto::decode_lenient::<tron_proto::$name>(bytes)
                    .map(|c| c.owner_address),)*
                ContractType::ShieldedTransferContract => {
                    tron_proto::decode_lenient::<tron_proto::ShieldedTransferContract>(bytes)
                        .map(|c| c.transparent_from_address)
                }
                _ => Ok(Vec::new()),
            }
        };
    }
    owner!(
        AccountCreateContract,
        TransferContract,
        TransferAssetContract,
        VoteAssetContract,
        VoteWitnessContract,
        WitnessCreateContract,
        AssetIssueContract,
        WitnessUpdateContract,
        ParticipateAssetIssueContract,
        AccountUpdateContract,
        FreezeBalanceContract,
        UnfreezeBalanceContract,
        WithdrawBalanceContract,
        UnfreezeAssetContract,
        UpdateAssetContract,
        ProposalCreateContract,
        ProposalApproveContract,
        ProposalDeleteContract,
        SetAccountIdContract,
        CreateSmartContract,
        TriggerSmartContract,
        UpdateSettingContract,
        ExchangeCreateContract,
        ExchangeInjectContract,
        ExchangeWithdrawContract,
        ExchangeTransactionContract,
        UpdateEnergyLimitContract,
        AccountPermissionUpdateContract,
        ClearAbiContract,
        UpdateBrokerageContract,
        MarketSellAssetContract,
        MarketCancelOrderContract,
        FreezeBalanceV2Contract,
        UnfreezeBalanceV2Contract,
        WithdrawExpireUnfreezeContract,
        DelegateResourceContract,
        UnDelegateResourceContract,
        CancelAllUnfreezeV2Contract,
    )
    .unwrap_or_default()
}

/// The first address a contract is directed to; empty if there is none (java
/// `JsonRpcApiUtil.getTo`).
fn contract_to_address(contract: &tron_proto::transaction::Contract) -> Vec<u8> {
    use tron_proto::transaction::contract::ContractType;
    let Ok(kind) = ContractType::try_from(contract.r#type) else { return Vec::new() };
    let bytes = contract.parameter.as_ref().map_or(&[][..], |any| any.value.as_slice());
    macro_rules! to {
        ($($name:ident: $field:ident),* $(,)?) => {
            match kind {
                $(ContractType::$name => tron_proto::decode_lenient::<tron_proto::$name>(bytes)
                    .map(|c| c.$field),)*
                ContractType::VoteAssetContract => {
                    tron_proto::decode_lenient::<tron_proto::VoteAssetContract>(bytes)
                        .map(|c| c.vote_address.into_iter().next().unwrap_or_default())
                }
                ContractType::VoteWitnessContract => {
                    tron_proto::decode_lenient::<tron_proto::VoteWitnessContract>(bytes)
                        .map(|c| c.votes.into_iter().next().unwrap_or_default().vote_address)
                }
                _ => Ok(Vec::new()),
            }
        };
    }
    to!(
        AccountCreateContract: account_address,
        TransferContract: to_address,
        TransferAssetContract: to_address,
        ParticipateAssetIssueContract: to_address,
        FreezeBalanceContract: receiver_address,
        UnfreezeBalanceContract: receiver_address,
        DelegateResourceContract: receiver_address,
        UnDelegateResourceContract: receiver_address,
        TriggerSmartContract: contract_address,
        UpdateSettingContract: contract_address,
        UpdateEnergyLimitContract: contract_address,
        ClearAbiContract: contract_address,
        ShieldedTransferContract: transparent_to_address,
    )
    .unwrap_or_default()
}

/// Recover the signer address from a pending tx. Empty signature ⇒
/// returns `0x` + zero-padded 21 bytes (anonymous bucket). Multiple
/// signatures (multi-sig perm) ⇒ first signer wins.
fn pending_tx_signer(tx: &tron_proto::Transaction) -> String {
    match tron_types::recover_all_signers(tx) {
        Ok(signers) if !signers.is_empty() => fmt_tron_address(signers[0].as_bytes()),
        _ => "0x000000000000000000000000000000000000000000".to_string(),
    }
}

/// Pull a `(to, value)` summary out of the first contract in a tx.
/// Used by `txpool_inspect`. Returns `("0x", 0)` for contracts that
/// don't have an obvious destination.
fn pending_tx_to_and_value(tx: &tron_proto::Transaction) -> (String, i64) {
    let Some(raw) = &tx.raw_data else {
        return ("0x".into(), 0);
    };
    let Some(contract) = raw.contract.first() else {
        return ("0x".into(), 0);
    };
    let Some(param) = &contract.parameter else {
        return ("0x".into(), 0);
    };
    use tron_proto::transaction::contract::ContractType;
    let ty = match ContractType::try_from(contract.r#type) {
        Ok(t) => t,
        Err(_) => return ("0x".into(), 0),
    };
    match ty {
        ContractType::TransferContract => {
            if let Ok(c) = tron_proto::decode_lenient::<tron_proto::TransferContract>(param.value.as_slice()) {
                return (fmt_tron_address(&c.to_address), c.amount);
            }
        }
        ContractType::TriggerSmartContract => {
            if let Ok(c) =
                tron_proto::decode_lenient::<tron_proto::TriggerSmartContract>(param.value.as_slice())
            {
                return (fmt_tron_address(&c.contract_address), c.call_value);
            }
        }
        ContractType::TransferAssetContract => {
            if let Ok(c) = tron_proto::decode_lenient::<tron_proto::TransferAssetContract>(param.value.as_slice()) {
                return (fmt_tron_address(&c.to_address), c.amount);
            }
        }
        _ => {}
    }
    ("0x".into(), 0)
}

/// Render a pending tx as the full JSON object Ethereum clients
/// expect from `txpool_content`. We embed the contract type and the
/// raw protobuf hex so tooling that understands TRON can pick the
/// useful fields out; the eth-shape fields (`to`, `value`, `input`,
/// `gas`, `gasPrice`, `nonce`, `hash`, `from`) are populated with
/// best-effort TRON equivalents so generic dashboards render
/// something coherent.
fn render_pending_tx_object(entry: &crate::mempool::MempoolEntry) -> Value {
    let Ok(tx) = tron_proto::decode_lenient::<tron_proto::Transaction>(entry.raw_bytes.as_slice()) else {
        return json!({
            "hash": format!("0x{}", hex::encode(entry.tx_id)),
            "from": "0x0000000000000000000000000000000000000000",
            "to": "0x",
            "value": "0x0",
            "input": "0x",
            "nonce": "0x0",
            "gas": "0x0",
            "gasPrice": "0x0",
            "decodeError": "malformed protobuf",
        });
    };
    let from = pending_tx_signer(&tx);
    let (to, value) = pending_tx_to_and_value(&tx);
    let contract_type = tx
        .raw_data
        .as_ref()
        .and_then(|r| r.contract.first())
        .map(|c| c.r#type)
        .unwrap_or(0);
    json!({
        "hash": format!("0x{}", hex::encode(entry.tx_id)),
        "from": from,
        "to": to,
        "value": format!("0x{:x}", value.max(0) as u64),
        "input": format!("0x{}", hex::encode(&entry.raw_bytes)),
        // TRON has no nonces; we expose the tx_id hex prefix so
        // clients that key by nonce see something stable. eth tooling
        // that requires a hex quantity will accept any 0x string.
        "nonce": "0x0",
        "gas": "0x0",
        "gasPrice": "0x0",
        "contractType": contract_type,
        "receivedAtMs": entry.received_at_ms,
    })
}

/// `txpool_status` — `{pending: hex, queued: hex}`. Queued is always
/// 0 in TRON (no nonce-gapped pending semantics).
pub fn txpool_status(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let pending = s.mempool.as_ref().map(|m| m.pending_count()).unwrap_or(0);
    Ok(json!({
        "pending": format!("0x{:x}", pending),
        "queued": "0x0",
    }))
}

/// `txpool_content` — full pool grouped by sender → `tx_id` → tx
/// object. Queued bucket is always empty. Mirrors geth's shape.
pub fn txpool_content(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let Some(mempool) = s.mempool.as_ref() else {
        return Ok(json!({"pending": {}, "queued": {}}));
    };
    let entries = mempool.pending_snapshot();
    let mut pending: serde_json::Map<String, Value> = serde_json::Map::new();
    for entry in &entries {
        // Decode once to get the signer; reuse for the object render.
        let from = tron_proto::decode_lenient::<tron_proto::Transaction>(entry.raw_bytes.as_slice())
            .map(|tx| pending_tx_signer(&tx))
            .unwrap_or_else(|_| "0x0000000000000000000000000000000000000000000000".into());
        let bucket = pending
            .entry(from)
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        if let Value::Object(map) = bucket {
            map.insert(format!("0x{}", hex::encode(entry.tx_id)), render_pending_tx_object(entry));
        }
    }
    Ok(json!({
        "pending": Value::Object(pending),
        "queued": Value::Object(serde_json::Map::new()),
    }))
}

/// `txpool_inspect` — geth-shape summary: `from → tx_id → "to: VALUE wei + GAS gas × GASPRICE"`.
/// The geth-format summary string keeps existing clients happy; we
/// substitute TRON-natural values for the eth-only fields.
pub fn txpool_inspect(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let Some(mempool) = s.mempool.as_ref() else {
        return Ok(json!({"pending": {}, "queued": {}}));
    };
    let entries = mempool.pending_snapshot();
    let mut pending: serde_json::Map<String, Value> = serde_json::Map::new();
    for entry in &entries {
        let Ok(tx) = tron_proto::decode_lenient::<tron_proto::Transaction>(entry.raw_bytes.as_slice()) else {
            continue;
        };
        let from = pending_tx_signer(&tx);
        let (to, value) = pending_tx_to_and_value(&tx);
        let summary = format!("{to}: {value} sun + 0 gas × 0 wei");
        let bucket = pending
            .entry(from)
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        if let Value::Object(map) = bucket {
            map.insert(
                format!("0x{}", hex::encode(entry.tx_id)),
                Value::String(summary),
            );
        }
    }
    Ok(json!({
        "pending": Value::Object(pending),
        "queued": Value::Object(serde_json::Map::new()),
    }))
}

// =============================================================================
// Market (DEX) read methods
// =============================================================================
//
// java-tron's market lets users post limit orders against a TRC-10/TRX
// pair. The on-disk layout is in four stores; this RPC module is read-only
// (order mutation is handled by the `MarketSellAsset` / `MarketCancelOrder`
// actuators in `tron-actuator`). Read coverage is enough for explorers and
// dashboards that show open orders.

/// Token-id length in the on-disk pair key. Matches java-tron's
/// `MarketUtils.TOKEN_ID_LENGTH` = `Long.toString(Long.MAX_VALUE).length` = 19.
const MARKET_TOKEN_ID_LENGTH: usize = 19;

/// Most prices or orders of one answer (java `MARKET_COUNT_LIMIT_MAX`).
const MAX_MARKET_ROWS: usize = 1000;

/// `getMarketOrderById(order_id)`: the id is hexadecimal.
pub fn get_market_order_by_id(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let id = p.get(0).and_then(|v| v.as_str()).ok_or_else(|| RpcError::invalid_params("missing order id"))?;
    let id = hex::decode(id.strip_prefix("0x").unwrap_or(id))
        .map_err(|e| RpcError::invalid_params(format!("order id: {e}")))?;
    Ok(print(&market_order(&id, s)?, s.visible))
}

pub fn market_order(id: &[u8], s: &RpcState) -> Result<tron_proto::MarketOrder, RpcError> {
    stored_order(s, id)?.ok_or_else(|| RpcError::invalid_params("order not found in store"))
}

/// An order as it is stored. The lists give it without its neighbours in the
/// book.
fn stored_order(s: &RpcState, id: &[u8]) -> Result<Option<tron_proto::MarketOrder>, RpcError> {
    let order = s.market_orders.as_ref().map_or(Ok(None), |orders| orders.get(id));
    order.map_err(|e| RpcError::internal(format!("order read: {e}")))
}

/// `getMarketOrderByAccount(owner)` — the open orders of an account.
pub fn get_market_order_by_account(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(print(&account_orders(&named_address(p)?, s)?, s.visible))
}

/// The open orders of an account.
pub fn account_orders(owner: &Address, s: &RpcState) -> Result<tron_proto::MarketOrderList, RpcError> {
    let account = s.market_accounts.as_ref().map_or(Ok(None), |accounts| accounts.get(owner));
    let account = account.map_err(|e| RpcError::internal(format!("market account read: {e}")))?;
    let mut list = tron_proto::MarketOrderList::default();
    for id in account.unwrap_or_default().orders {
        let order = stored_order(s, &id)?.ok_or_else(|| RpcError::internal("order not found in store"))?;
        list.orders.push(tron_proto::MarketOrder { prev: Vec::new(), next: Vec::new(), ..order });
    }
    Ok(list)
}

/// The steps of a pair's book, the best price first: the price and the first
/// order at it.
fn market_steps(
    s: &RpcState,
    sell: &[u8],
    buy: &[u8],
) -> Result<Vec<(tron_proto::MarketPrice, Vec<u8>)>, RpcError> {
    for (id, name) in [(sell, "sellTokenId"), (buy, "buyTokenId")] {
        if !is_token_id(id) {
            return Err(RpcError::invalid_params(format!("{name} is not a valid number")));
        }
    }
    let Some(book) = &s.market_pair_price_to_order else { return Ok(Vec::new()) };
    let mut pair = vec![0u8; 2 * MARKET_TOKEN_ID_LENGTH];
    for (place, id) in pair.chunks_mut(MARKET_TOKEN_ID_LENGTH).zip([sell, buy]) {
        place.get_mut(..id.len()).ok_or_else(|| RpcError::invalid_params("a token id is too long"))?.copy_from_slice(id);
    }
    let rows = book.scan_prefix(&pair).map_err(|e| RpcError::internal(format!("market scan: {e}")))?;
    let quantity = |key: &[u8], at: usize| {
        let at = 2 * MARKET_TOKEN_ID_LENGTH + at;
        key.get(at..at + 8).map_or(0, |bytes| i64::from_be_bytes(bytes.try_into().unwrap_or_default()))
    };
    let steps = rows.into_iter().map(|(key, list)| {
        let price = tron_proto::MarketPrice {
            sell_token_quantity: quantity(&key, 0),
            buy_token_quantity: quantity(&key, 8),
        };
        (price, list.head)
    });
    // The row before the first price is the head of the book, without one.
    Ok(steps.filter(|(price, _)| price.sell_token_quantity != 0).take(MAX_MARKET_ROWS).collect())
}

/// `getMarketPriceByPair(sell_token_id, buy_token_id)`.
pub fn get_market_price_by_pair(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let (sell, buy) = parse_pair_params(p, s)?;
    Ok(print(&market_price_list(s, sell, buy)?, s.visible))
}

/// The prices of a pair at which there are orders.
pub fn market_price_list(
    s: &RpcState,
    sell_token_id: Vec<u8>,
    buy_token_id: Vec<u8>,
) -> Result<tron_proto::MarketPriceList, RpcError> {
    let prices = market_steps(s, &sell_token_id, &buy_token_id)?.into_iter().map(|(price, _)| price).collect();
    Ok(tron_proto::MarketPriceList { sell_token_id, buy_token_id, prices })
}

/// `getMarketPairList`.
pub fn get_market_pair_list(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(print(&market_pairs(s)?, s.visible))
}

/// The pairs that have orders. The key of a pair has both ids, each filled up
/// with zeros.
pub fn market_pairs(s: &RpcState) -> Result<tron_proto::MarketOrderPairList, RpcError> {
    let pairs = s.market_pair_to_price.as_ref().map_or_else(|| Ok(Vec::new()), |pairs| pairs.all())?;
    let id = |bytes: &[u8]| bytes.iter().copied().take_while(|b| *b != 0).collect::<Vec<u8>>();
    let pairs = pairs.iter().filter(|(key, _)| key.len() == 2 * MARKET_TOKEN_ID_LENGTH);
    let order_pair = pairs.map(|(key, _)| tron_proto::MarketOrderPair {
        sell_token_id: id(&key[..MARKET_TOKEN_ID_LENGTH]),
        buy_token_id: id(&key[MARKET_TOKEN_ID_LENGTH..]),
    });
    // One more than java's limit: it counts after it has added.
    Ok(tron_proto::MarketOrderPairList { order_pair: order_pair.take(MAX_MARKET_ROWS + 1).collect() })
}

/// `getMarketOrderListByPair(sell_token_id, buy_token_id)`.
pub fn get_market_order_list_by_pair(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let (sell, buy) = parse_pair_params(p, s)?;
    Ok(print(&market_order_list(s, &sell, &buy)?, s.visible))
}

/// The orders of a pair's book, price by price, the older first.
pub fn market_order_list(
    s: &RpcState,
    sell_token_id: &[u8],
    buy_token_id: &[u8],
) -> Result<tron_proto::MarketOrderList, RpcError> {
    let mut list = tron_proto::MarketOrderList::default();
    for (_, mut id) in market_steps(s, sell_token_id, buy_token_id)? {
        while !id.is_empty() && list.orders.len() < MAX_MARKET_ROWS {
            let Some(mut order) = stored_order(s, &id)? else { break };
            id = std::mem::take(&mut order.next);
            order.prev.clear();
            list.orders.push(order);
        }
    }
    Ok(list)
}

/// `_` is TRX, a token has its number.
fn is_token_id(id: &[u8]) -> bool {
    id == b"_" || (id.first().is_some_and(|c| *c != b'0') && id.iter().all(u8::is_ascii_digit))
}

fn parse_pair_params(p: &Value, s: &RpcState) -> Result<(Vec<u8>, Vec<u8>), RpcError> {
    let id = |at: usize, name: &str| {
        let id = named_bytes(p, at, &format!("missing {name}"), s)?;
        // A number written as text reads as hexadecimal as well.
        let text = p.get(at).and_then(|v| v.as_str()).unwrap_or("").as_bytes();
        Ok::<_, RpcError>(if is_token_id(&id) { id } else { text.to_vec() })
    };
    Ok((id(0, "sellTokenId")?, id(1, "buyTokenId")?))
}

// =============================================================================
// Asset-by-name + pagination
// =============================================================================

/// `getAssetIssueByName(name)`.
pub fn get_asset_issue_by_name(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let found = asset_by_name(&named_bytes(p, 0, "missing asset name", s)?, s)?;
    Ok(found.map_or_else(|| json!({}), |asset| print(&asset, s.visible)))
}

/// The token of that name, or of that number. Names may repeat: of several none
/// is given.
pub fn asset_by_name(name: &[u8], s: &RpcState) -> Result<Option<tron_proto::AssetIssueContract>, RpcError> {
    let mut found = assets(s, |asset| asset.name == name)?;
    let numbered = std::str::from_utf8(name).ok().and_then(|text| text.parse().ok());
    if let Some(asset) = numbered.map(|id| asset(s, id)).transpose()?.flatten() {
        found.retain(|one| one.id != asset.id);
        found.push(asset);
    }
    if found.len() > 1 {
        return Err(RpcError::invalid_params(
            "To get more than one asset, please use getAssetIssueById syntax",
        ));
    }
    Ok(found.pop())
}

/// `getAssetIssueListByName(name)` — every asset of that name.
pub fn get_asset_issue_list_by_name(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let name = named_bytes(p, 0, "missing asset name", s)?;
    Ok(print_assets(assets(s, |asset| asset.name == name)?, s))
}

/// Most rows of a page (java's `…_COUNT_LIMIT_MAX`).
const MAX_PAGE_ROWS: i64 = 1000;

/// `params[0]` and `params[1]`: the offset and the number of rows.
fn page_params(p: &Value) -> (i64, i64) {
    let number = |at: usize| p.get(at).and_then(|v| v.as_i64()).unwrap_or(0);
    (number(0), number(1))
}

/// The rows after the offset out of `count`; none where there are none.
fn page(offset: i64, limit: i64, count: i64) -> std::ops::Range<i64> {
    if offset < 0 || limit < 0 || offset >= count {
        return 0..0;
    }
    offset..offset.saturating_add(limit.min(MAX_PAGE_ROWS)).min(count)
}

/// `getPaginatedAssetIssueList(offset, limit)`.
pub fn get_paginated_asset_issue_list(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let (offset, limit) = page_params(p);
    Ok(print_assets(asset_page(offset, limit, s)?, s))
}

/// The tokens by name.
pub fn asset_page(offset: i64, limit: i64, s: &RpcState) -> Result<Vec<tron_proto::AssetIssueContract>, RpcError> {
    let mut all = assets(s, |_| true)?;
    // As java compares text.
    all.sort_by_cached_key(|asset| String::from_utf8_lossy(&asset.name).encode_utf16().collect::<Vec<_>>());
    let page = page(offset, limit, all.len() as i64);
    Ok(all.drain(page.start as usize..page.end as usize).collect())
}

/// `getPaginatedProposalList(offset, limit)`.
pub fn get_paginated_proposal_list(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let (offset, limit) = page_params(p);
    Ok(print(&tron_proto::ProposalList { proposals: proposal_page(offset, limit, s) }, s.visible))
}

/// The proposals by number.
pub fn proposal_page(offset: i64, limit: i64, s: &RpcState) -> Vec<tron_proto::Proposal> {
    let Some(store) = &s.proposals else { return Vec::new() };
    let latest = s.dyn_props.get_long(b"LATEST_PROPOSAL_NUM").unwrap_or(0);
    page(offset, limit, latest).filter_map(|before| store.get(before + 1).ok().flatten()).collect()
}

/// `getPaginatedExchangeList(offset, limit)`.
pub fn get_paginated_exchange_list(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let (offset, limit) = page_params(p);
    Ok(print(&tron_proto::ExchangeList { exchanges: exchange_page(offset, limit, s) }, s.visible))
}

/// The exchanges by number.
pub fn exchange_page(offset: i64, limit: i64, s: &RpcState) -> Vec<tron_proto::Exchange> {
    let Some(store) = &s.exchanges_v2 else { return Vec::new() };
    let latest = s.dyn_props.get_long(b"LATEST_EXCHANGE_NUM").unwrap_or(0);
    page(offset, limit, latest).filter_map(|before| store.get(before + 1).ok().flatten()).collect()
}

// =============================================================================
// Transaction lookup + misc
// =============================================================================

/// The applied head's number, read so that a failure of the store is the
/// answer's error; no value stored proves no height, and is one too.
fn applied_head(s: &RpcState) -> Result<i64, RpcError> {
    head_of(&s.dyn_props)
}
fn head_of(props: &tron_chainbase::DynamicPropertiesStore) -> Result<i64, RpcError> {
    props
        .try_latest_block_header_number()
        .map_err(|e| RpcError::internal(format!("head read: {e}")))?
        .ok_or_else(|| RpcError::internal("head height unknown"))
}
/// The final block's number, the same way. The confirmed namespace never falls back
/// to an unconfirmed latest head.
pub fn final_head(s: &RpcState) -> Result<i64, RpcError> {
    s.dyn_props
        .try_latest_solidified_block_num()
        .map_err(|e| RpcError::internal(format!("final block read: {e}")))?
        .ok_or_else(|| RpcError::internal("final height unknown"))
}
/// What the canonical block at a referenced height says of a transaction.
enum InBlock {
    /// The transaction, and as it is stored.
    Found(tron_proto::Transaction, Vec<u8>),
    /// The block was read and holds no transaction of that id.
    Absent,
    /// No body to read at that height: the block was pruned.
    Pruned,
}
/// The transaction `id` in the canonical block at `num`: the block's stored
/// bytes read once, decoded, and its transactions matched by the ids of
/// their original wire bytes (java `getRawHash`) from those same bytes — a
/// re-encode hash misses transactions whose raw_data carries unknown fields
/// — or, where a span cannot be derived, by the re-encode hash. A failure to
/// read or decode is the source's error, never taken for an absence.
fn in_canonical_block(s: &RpcState, num: i64, id: &[u8; 32]) -> Result<InBlock, RpcError> {
    use prost::Message as _;
    // Above the applied head nothing is included, whatever the index or the
    // block store hold there: a branch since replaced by a shorter one, or an
    // index entry written before its block was executed (sync.rs).
    if num > applied_head(s)? {
        return Ok(InBlock::Absent);
    }
    let block_id = match s.block_index.get(num) {
        Ok(block_id) => block_id,
        // At or below the head with no index entry: the index was pruned.
        Err(tron_chainbase::StoreError::NotFound) => return Ok(InBlock::Pruned),
        Err(e) => return Err(RpcError::internal(format!("block index read at {num}: {e}"))),
    };
    let bytes = match s.blocks.get_raw(&block_id) {
        Ok(bytes) => bytes,
        Err(tron_chainbase::StoreError::NotFound) => return Ok(InBlock::Pruned),
        Err(e) => return Err(RpcError::internal(format!("block read at {num}: {e}"))),
    };
    let block = tron_types::wire::read_block(bytes.as_slice())
        .map_err(|e| RpcError::internal(format!("block decode at {num}: {e}")))?;
    let wires = tron_types::tx_spans_from_block_bytes(&bytes).unwrap_or_default();
    for (i, tx) in block.transactions.into_iter().enumerate() {
        let wire = wires.get(i).copied().unwrap_or_default();
        let tx_id = tron_types::tx_id_from_tx_bytes(wire)
            .or_else(|| tx.raw_data.as_ref().map(|r| tron_crypto::hash::sha256(&r.encode_to_vec())));
        if tx_id.as_ref() == Some(id) {
            return Ok(InBlock::Found(tx, wire.to_vec()));
        }
    }
    Ok(InBlock::Absent)
}

/// `getTransactionById(tx_id)` — raw `Transaction` proto by sha256
/// transaction id. java-tron's HTTP API returns the protobuf encoded
/// as JSON; we emit a flat object with the key fields wallets need
/// (raw_data hash, contract list, signatures, ret status).
///
/// Distinct from `getTransactionInfoById` which returns the receipt
/// (logs / fee / energy_used). Use this for the *input* shape; use
/// the info variant for the *output* shape.
pub fn get_transaction_by_id(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let id = transaction_id(p)?;
    Ok(transaction_json(&id, find_transaction(&id, s)?, s))
}

fn transaction_json(id: &[u8; 32], found: FoundTransaction, _: &RpcState) -> Value {
    let tx = match found {
        FoundTransaction::Whole(tx, _) => tx,
        FoundTransaction::Pruned(num) => {
            return json!({
                "txID": hex_bytes(id),
                "status": "block_ref_only",
                "block_num": num,
            })
        }
        FoundTransaction::Unknown => return Value::Null,
    };
    json!({
        "txID": hex_bytes(id),
        "raw_data": print_transaction(&tx, false)["raw_data"].take(),
        "signature": tx.signature.iter().map(|s| hex_bytes(s)).collect::<Vec<_>>(),
        "ret": tx.ret.iter().map(|r| json!({
            "fee": r.fee,
            "contractRet": tron_proto::transaction::result::ContractResult::try_from(r.contract_ret)
                .map(|c| c.as_str_name().to_string())
                .unwrap_or_else(|_| r.contract_ret.to_string()),
        })).collect::<Vec<_>>(),
    })
}

/// `/wallet/gettransactionbyid`: the transaction as java writes it.
pub(crate) fn wallet_transaction_by_id(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let id = transaction_id(p)?;
    Ok(wallet_transaction_json(&id, find_transaction(&id, s)?, s))
}

fn wallet_transaction_json(id: &[u8; 32], found: FoundTransaction, s: &RpcState) -> Value {
    match found {
        FoundTransaction::Whole(tx, wire) => {
            let mut printed = print_transaction_of(&tx, &wire, s.visible);
            printed["txID"] = json!(hex::encode(id));
            printed
        }
        FoundTransaction::Pruned(num) => {
            json!({"txID": hex::encode(id), "status": "block_ref_only", "block_num": num})
        }
        FoundTransaction::Unknown => json!({}),
    }
}

pub enum FoundTransaction {
    /// The transaction, and as it is stored.
    Whole(tron_proto::Transaction, Vec<u8>),
    /// Of the block at this height, whose body is gone: its number is told, so
    /// that clients know the transaction exists.
    Pruned(i64),
    Unknown,
}

/// The id in `params[0]`.
fn transaction_id(p: &Value) -> Result<[u8; 32], RpcError> {
    let id_str = p
        .get(0)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing tx id"))?;
    parse_hex_bytes(id_str)?.try_into().map_err(|_| RpcError::invalid_params("tx id must be 32 bytes"))
}

/// Where the chain has a transaction.
enum Included {
    /// In the block of this height: the transaction, and as it is stored.
    In(i64, tron_proto::Transaction, Vec<u8>),
    /// Said to be in the block of this height, whose body is gone. An old database may
    /// have the transaction all the same, here also as it is stored.
    Pruned(i64, Option<(tron_proto::Transaction, Vec<u8>)>),
    /// An old database has the transaction, here also as it is stored, and does not say
    /// of which block it is.
    ByItself(tron_proto::Transaction, Vec<u8>),
    /// In no block of the chain: unknown, or its block was replaced.
    Nowhere,
}

/// What the blocks say of a transaction.
enum Place {
    In(i64, tron_proto::Transaction, Vec<u8>),
    /// Said to be in the block of this height, whose body is gone.
    Pruned(i64),
    Nowhere,
}

/// `within`: the heights that are looked at. Where the chain names one outside of them, an
/// older row that names a block without a body proves nothing: only the body would.
fn place_of(asked: &Asked<'_>, within: impl std::ops::RangeBounds<i64>, s: &RpcState) -> Result<Place, RpcError> {
    let mut gone = Place::Nowhere;
    let mut outside = false;
    for height in asked.heights(s) {
        let height = height?;
        if !within.contains(&height) {
            outside = true;
            continue;
        }
        match in_canonical_block(s, height, asked.id)? {
            InBlock::Found(tx, wire) => return Ok(Place::In(height, tx, wire)),
            InBlock::Absent => {}
            InBlock::Pruned if !outside && matches!(gone, Place::Nowhere) => gone = Place::Pruned(height),
            InBlock::Pruned => {}
        }
    }
    Ok(gone)
}

/// [`place_of`] the transaction of this id, and what an old database has of it by itself.
fn included(id: &[u8; 32], within: impl std::ops::RangeBounds<i64>, s: &RpcState) -> Result<Included, RpcError> {
    let asked = Asked::new(id, s)?;
    let place = place_of(&asked, within, s)?;
    let whole = match asked.stored {
        Some(tron_chainbase::StoredTransaction::Full(tx, wire)) => Some((tx, wire)),
        _ => None,
    };
    Ok(match (place, whole) {
        (Place::In(height, tx, wire), _) => Included::In(height, tx, wire),
        (Place::Pruned(height), whole) => Included::Pruned(height, whole),
        (Place::Nowhere, Some((tx, wire))) => Included::ByItself(tx, wire),
        (Place::Nowhere, None) => Included::Nowhere,
    })
}

/// The transaction of this id.
pub fn find_transaction(id: &[u8; 32], s: &RpcState) -> Result<FoundTransaction, RpcError> {
    Ok(match included(id, .., s)? {
        Included::In(_, tx, wire) | Included::ByItself(tx, wire) | Included::Pruned(_, Some((tx, wire))) => {
            FoundTransaction::Whole(tx, wire)
        }
        Included::Pruned(num, None) => FoundTransaction::Pruned(num),
        Included::Nowhere => FoundTransaction::Unknown,
    })
}

/// The transaction of this id, if it is in a final block. `last`: the last final block, read
/// before this is asked. No block up to it is replaced any more; one found first and final
/// afterwards may have been.
pub fn final_transaction(id: &[u8; 32], last: i64, s: &RpcState) -> Result<Option<FoundTransaction>, RpcError> {
    Ok(match included(id, 0..=last, s)? {
        Included::In(_, tx, wire) | Included::Pruned(_, Some((tx, wire))) => Some(FoundTransaction::Whole(tx, wire)),
        Included::Pruned(num, None) => Some(FoundTransaction::Pruned(num)),
        Included::ByItself(..) | Included::Nowhere => None,
    })
}

/// `getTotalTransaction` / `totalTransaction` — chain-wide tx counter.
/// java-tron's implementation has been deprecated and returns 0
/// (see `TransactionStore.getTotalTransactions`). We mirror that.
/// `getTransactionCountByBlockNum(num)` — number of transactions in the
/// block at `num`. java-tron `Wallet.getTransactionCountByBlockNum`
/// initialises `count = 0` and returns it unchanged when the block is
/// unknown (a `StoreException` is caught and logged), so a missing block
/// reports `{count: 0}`, NOT `-1`.
pub fn get_transaction_count_by_block_num(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let num = p
        .get(0)
        .and_then(|v| v.as_i64())
        .or_else(|| p.get(0).and_then(|v| v.as_str()).and_then(|x| x.parse().ok()))
        .ok_or_else(|| RpcError::invalid_params("missing block num"))?;
    let block = there(s.block_index.get(num))?.map(|id| there(s.blocks.get(&id))).transpose()?.flatten();
    let count = block.map_or(0, |block| block.transactions.len() as i64);
    Ok(json!({ "count": int64(count) }))
}

/// `getCanDelegatedMaxSize(owner_address, type)` — how much of its stake an
/// account can still delegate.
pub fn get_can_delegated_max_size(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let kind = p.get(1).and_then(|v| v.as_i64().or_else(|| parse_resource_name(v.as_str()?))).unwrap_or(0);
    let account = named_account(p, s)?.unwrap_or_default();
    let max_size = can_delegated_max_size(&account, kind as i32, &s.dyn_props);
    Ok(print(&tron_proto::CanDelegatedMaxSizeResponseMessage { max_size }, s.visible))
}

fn parse_resource_name(name: &str) -> Option<i64> {
    tron_proto::ResourceCode::from_str_name(name).map(|code| code as i64)
}

/// java's `Wallet.getCanDelegatedMaxSize`: the stake without what is needed for
/// the resource used up to now, for Bandwidth with the transaction of the
/// delegation itself.
pub fn can_delegated_max_size(
    account: &tron_proto::Account,
    kind: i32,
    dp: &tron_chainbase::DynamicPropertiesStore,
) -> i64 {
    use tron_executor::resource::{delegatable_frozen_v2, update_usage, ResourceGates, ResourceKind};
    const TRX: i64 = 1_000_000;
    /// Bytes of a delegation of 1 TRX (java `DELEGATE_COST_BASE_SIZE`).
    const DELEGATION_BYTES: i64 = 275;
    let gates = ResourceGates {
        support_unfreeze_delay: dp.support_unfreeze_delay(),
        support_allow_cancel_all_unfreeze_v2: dp.support_allow_cancel_all_unfreeze_v2(),
    };
    let (now, harden) = (dp.head_slot(), dp.allow_harden_resource_calculation());
    let size = match kind {
        0 => {
            let mut account = account.clone();
            update_usage(&mut account, ResourceKind::Bandwidth, now, gates, harden);
            let staked = account.frozen_v2.iter().filter(|f| f.r#type == 0).map(|f| f.amount).sum();
            // A lock is counted in blocks: three days of them, longer ones are a
            // vote of their own.
            const THREE_DAYS: i64 = 3 * 86_400 / 3;
            let longest = dp.get_long(b"MAX_DELEGATE_LOCK_PERIOD").unwrap_or(THREE_DAYS);
            let delegation = tron_proto::DelegateResourceContract {
                balance: staked,
                lock: true,
                lock_period: if longest > THREE_DAYS && gates.support_unfreeze_delay { longest } else { 0 },
                ..Default::default()
            };
            let least = tron_proto::DelegateResourceContract { balance: TRX, ..Default::default() };
            let longer = delegation.encoded_len().saturating_sub(least.encoded_len()) as i64;
            account.net_usage += DELEGATION_BYTES + longer;
            // Settled already: no time has passed since.
            account.latest_consume_time = now;
            let (weight, limit) = (dp.total_net_weight(), dp.total_net_limit());
            delegatable_frozen_v2(&account, ResourceKind::Bandwidth, now, weight, limit, gates, harden)
        }
        1 => {
            let (weight, limit) = (dp.total_energy_weight(), dp.total_energy_current_limit());
            delegatable_frozen_v2(account, ResourceKind::Energy, now, weight, limit, gates, harden)
        }
        _ => 0,
    };
    if size < TRX { 0 } else { size }
}

pub fn get_total_transaction(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    // java `Wallet.totalTransaction()` builds NumberMessage{num:0} — the count is
    // deprecated (TransactionStore.getTotalTransactions returns 0). Serialized to
    // JSON, protobuf omits the default-0 `num`, so a stock FullNode and TronGrid
    // return `{}` for the REST endpoint (not `{"num":0}`). The gRPC path returns
    // the NumberMessage, whose `num` decodes to 0.
    Ok(json!({}))
}

/// `getMemoFee`: what a transaction with a memo costs, and since when.
pub fn get_memo_fee(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    Ok(json!({ "prices": s.dyn_props.memo_fee_history() }))
}

/// `estimateEnergy` — wallet-side energy budget estimator. Same
/// pre-flight semantics as [`eth_estimate_gas`]: simulate the call in
/// a session, observe the gas (= energy) the VM would consume.
///
/// Returns `{ result: { result: bool, code, message }, energy_required }`
/// matching java-tron's `wallet.estimateEnergy`. Internally we just
/// delegate to `eth_estimate_gas` and reshape.
/// Run a constant call through the structured tracer and return the raw
/// outputs (outcome + per-opcode logs + call-frame tree). Mirrors
/// [`build_trace_for_call`]'s execution setup; shared by the energy breakdown.
fn traced_call_outputs(
    s: &RpcState,
    req: &ConstantRequest,
    options: tron_tvm::tracer::TracerOptions,
) -> Result<
    (
        tron_tvm::execute::VmOutcome,
        Vec<tron_tvm::tracer::StructLog>,
        Vec<tron_tvm::tracer::CallFrame>,
    ),
    RpcError,
> {
    let Some(b) = &s.eth_call_backends else {
        return Err(RpcError::internal(
            "tracer not available: server built without EVM call backends",
        ));
    };
    let vm_stores = build_call_vm_stores(b);
    let block_env = tron_tvm::execute::VmBlockEnv {
        block_number: s.dyn_props.latest_block_header_number().unwrap_or(0),
        block_timestamp_ms: s.dyn_props.latest_block_header_timestamp().unwrap_or(0), ..Default::default()
    };
    let call = ConstantCall::of(&req.trigger);
    let (_, tx_id) = call.transaction(s)?;
    let tracer = tron_tvm::tracer::StructLogTracer::new(options);
    let (outcome, _internal, _penalty, tracer) = match &call {
        ConstantCall::Trigger(trigger) => tron_tvm::execute::execute_trigger_with_tracer_tx_id(
            &vm_stores,
            block_env,
            trigger,
            req.gas,
            req.gas.max(s.eth_call_gas_cap),
            None,
            tracer,
            tx_id,
        ),
        ConstantCall::Deploy(new) => {
            tron_tvm::execute::execute_create_with_tracer(&vm_stores, block_env, new, &tx_id, req.gas, tracer)
        }
    };
    let (struct_logs, call_frames) = tracer.into_outputs();
    Ok((outcome, struct_logs, call_frames))
}

/// Aggregate a structured trace into an energy breakdown: per-opcode energy
/// (where the energy went, top 15), the call-frame tree with per-frame energy,
/// and the halting op + reason if it failed. This "why it costs X / why it
/// would OOG" surface is what java-tron's bare estimate omits.
fn energy_breakdown_json(
    struct_logs: &[tron_tvm::tracer::StructLog],
    call_frames: &[tron_tvm::tracer::CallFrame],
) -> Value {
    use std::collections::HashMap;
    let mut by_op: HashMap<&str, (u64, u64)> = HashMap::new(); // (count, energy)
    let mut halt: Option<(&str, String)> = None;
    for log in struct_logs {
        let e = by_op.entry(log.op_name.as_str()).or_insert((0, 0));
        e.0 += 1;
        e.1 = e.1.saturating_add(log.gas_cost);
        if let Some(err) = &log.error {
            halt = Some((log.op_name.as_str(), err.clone()));
        }
    }
    let mut ops: Vec<(&str, u64, u64)> = by_op.into_iter().map(|(op, (c, e))| (op, c, e)).collect();
    // Highest energy first; ties broken by name for determinism.
    ops.sort_by(|a, b| b.2.cmp(&a.2).then(a.0.cmp(b.0)));
    let by_opcode: Vec<Value> = ops
        .iter()
        .take(15)
        .map(|(op, count, energy)| json!({ "op": op, "count": count, "energy": energy }))
        .collect();

    fn flatten(frames: &[tron_tvm::tracer::CallFrame], depth: u32, out: &mut Vec<Value>) {
        for f in frames {
            out.push(json!({
                "type": f.call_type,
                "depth": depth,
                "to": f.to.map(|a| format!("0x{}", hex::encode(a))),
                "energy_used": f.gas_used,
                "error": f.error,
            }));
            flatten(&f.calls, depth + 1, out);
        }
    }
    let mut frames_out = Vec::new();
    flatten(call_frames, 1, &mut frames_out);

    json!({
        "ops_executed": struct_logs.len(),
        // `by_opcode` is capped at the 15 highest-energy opcodes; this reports
        // how many distinct opcodes existed so callers can detect truncation.
        "total_unique_opcodes": ops.len(),
        "by_opcode": by_opcode,
        "call_frames": frames_out,
        "halt": halt.map(|(op, reason)| json!({ "op": op, "reason": reason })),
    })
}

/// java-tron `Wallet.TRX_PRECISION` — the binary search's convergence
/// resolution on the feeLimit axis (1 TRX = 1_000_000 sun).
const TRX_PRECISION: i64 = 1_000_000;

/// Result of one constant-call probe inside the `estimateEnergy` search.
pub enum EstimateProbe {
    /// The call succeeded at the given budget; carries the single-run
    /// `energy_used` (java `ProgramResult.getEnergyUsed()`).
    Success { energy_used: u64 },
    /// The call FAILED (revert / halt / transfer-failed) at the budget.
    Failed,
    /// The call timed out (java `Program.OutOfTimeException`). The
    /// search retries up to `estimate_energy_max_retry` times.
    Timeout,
    /// A non-VM failure (preflight/validate error) — abort the search.
    Abort { message: String },
}

/// Run java-tron's `Wallet.estimateEnergy` feeLimit binary search.
///
/// `probe(fee_limit)` runs one constant call whose energy budget is
/// `min(maxEnergyLimitForConstant, fee_limit / energy_fee)` (the caller
/// wires that conversion). The search mirrors java exactly:
///   1. Probe at `high = maxFeeLimit`; bail if it FAILS.
///   2. `low = energyFee * energyUsed`; optional `2*low` bisection seed.
///   3. Bisect while `low + TRX_PRECISION < high`.
///   4. Final probe at `high`; on SUCCESS return `ceil(high / energyFee)`.
///
/// Returns `Ok(Some(energy_required))` on success, `Ok(None)` when the
/// final probe still fails, and `Err` on a preflight/abort or when the
/// retry budget is exhausted on a timeout.
pub fn estimate_energy_search(
    energy_fee: i64,
    max_fee_limit: i64,
    max_retry: u32,
    mut probe: impl FnMut(i64) -> EstimateProbe,
) -> Result<Option<i64>, RpcError> {
    let energy_fee = energy_fee.max(1);
    let mut retry = max_retry as i64;

    // `probe` with the java retry-on-timeout loop wrapped around it.
    let mut probe_retry = |fee_limit: i64, retry: &mut i64| -> Result<EstimateProbe, RpcError> {
        loop {
            match probe(fee_limit) {
                EstimateProbe::Timeout => {
                    *retry -= 1;
                    if *retry < 0 {
                        return Err(RpcError::internal(
                            "estimate energy: constant call timed out (retry budget exhausted)",
                        ));
                    }
                }
                other => return Ok(other),
            }
        }
    };

    let mut high = max_fee_limit;

    // Initial probe at the max fee limit; if even that fails, return.
    let first = probe_retry(high, &mut retry)?;
    let energy_used = match first {
        EstimateProbe::Success { energy_used } => energy_used,
        EstimateProbe::Failed => return Ok(None),
        EstimateProbe::Abort { message } => return Err(RpcError::invalid_params(message)),
        EstimateProbe::Timeout => unreachable!("probe_retry resolves Timeout"),
    };

    let mut low = energy_fee.saturating_mul(energy_used as i64);

    // java seeds the bisection with `2 * low` when it's below `high`.
    let two_times = low.saturating_mul(2);
    if two_times < high {
        match probe_retry(two_times, &mut retry)? {
            EstimateProbe::Success { .. } => high = two_times,
            EstimateProbe::Failed => low = two_times,
            EstimateProbe::Abort { message } => return Err(RpcError::invalid_params(message)),
            EstimateProbe::Timeout => unreachable!(),
        }
    }

    while low + TRX_PRECISION < high {
        let mid = (low + high) / 2;
        match probe_retry(mid, &mut retry)? {
            EstimateProbe::Success { .. } => high = mid,
            EstimateProbe::Failed => low = mid,
            EstimateProbe::Abort { message } => return Err(RpcError::invalid_params(message)),
            EstimateProbe::Timeout => unreachable!(),
        }
    }

    // Final confirmation probe at `high` (java re-runs to set the result).
    match probe_retry(high, &mut retry)? {
        EstimateProbe::Success { .. } => {
            // ceil(high / energyFee) — java `Math.ceil`.
            let energy_required = (high + energy_fee - 1) / energy_fee;
            Ok(Some(energy_required))
        }
        EstimateProbe::Failed => Ok(None),
        EstimateProbe::Abort { message } => Err(RpcError::invalid_params(message)),
        EstimateProbe::Timeout => unreachable!(),
    }
}

/// Map a constant-call `VmOutcome` into an `EstimateProbe`. Shared by
/// the JSON-RPC and gRPC `estimateEnergy` paths.
pub fn outcome_to_estimate_probe(outcome: &tron_tvm::execute::VmOutcome) -> EstimateProbe {
    use tron_tvm::execute::VmOutcome;
    match outcome {
        VmOutcome::Success { energy_used, .. } => EstimateProbe::Success {
            energy_used: *energy_used,
        },
        VmOutcome::Revert { .. }
        | VmOutcome::Halt { .. }
        | VmOutcome::TransferFailed { .. }
        | VmOutcome::CallTokenIgnored { .. } => EstimateProbe::Failed,
        VmOutcome::Timeout { .. } => EstimateProbe::Timeout,
        VmOutcome::PreflightError(msg) | VmOutcome::StoreFailed(msg) => EstimateProbe::Abort {
            message: msg.clone(),
        },
    }
}

/// `estimateEnergy(call)` — java `Wallet.estimateEnergy`: binary-searches
/// the minimal feeLimit at which the constant call still succeeds and
/// returns `ceil(feeLimit / energyFee)` as `energy_required`. Gated on
/// `vm.estimateEnergy` (and, like java, `vm.supportConstant`).
pub fn estimate_energy(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    // java `Wallet.estimateEnergy`: throws if estimateEnergy is off, then
    // throws again if supportConstant is off ("estimate energy cannot work").
    if !s.estimate_energy {
        return Err(RpcError::invalid_request(
            "this node does not support estimate energy \
             (set vm.estimateEnergy = true to enable)",
        ));
    }
    if !s.support_constant {
        return Err(RpcError::invalid_request(
            "this node does not support constant, so estimate energy cannot work \
             (set vm.supportConstant = true to enable)",
        ));
    }
    if let Some(refused) = missing_for_deployment(p, s.visible) {
        return Ok(refused);
    }
    let req = parse_constant_call_request(p, s.constant_call_energy_limit, constant_call_energy_fee(s))?;
    let energy_required = match energy_needed(&req.trigger, s)? {
        Ok(energy) => energy,
        Err((code, message)) => return Ok(refusal(code, &message, s.visible)),
    };
    let mut out = json!({ "result": { "result": true }, "energy_required": energy_required });

    // Energy breakdown — where the energy goes (per-opcode), the call-frame
    // tree, and the halting op/reason if it would fail. Best-effort: a missing
    // tracer backend or a parse error just omits the field, leaving the total.
    if let Ok((_outcome, logs, frames)) =
        traced_call_outputs(s, &req, tron_tvm::tracer::TracerOptions::default())
    {
        if let Value::Object(map) = &mut out {
            map.insert("energy_breakdown".to_string(), energy_breakdown_json(&logs, &frames));
        }
    }
    Ok(out)
}

/// The least Energy with which a call goes through, found by trial runs.
pub fn energy_needed(
    trigger: &tron_proto::TriggerSmartContract,
    s: &RpcState,
) -> Result<Result<i64, Refusal>, RpcError> {
    let Some(b) = &s.eth_call_backends else {
        return Err(RpcError::internal(
            "estimateEnergy not available: server built without EVM call backends",
        ));
    };
    if let Some(refused) = refused_call(b, trigger)? {
        return Ok(Err(refused));
    }
    let energy_fee = constant_call_energy_fee(s);
    let block_env = tron_tvm::execute::VmBlockEnv {
        block_number: s.dyn_props.latest_block_header_number().unwrap_or(0),
        block_timestamp_ms: s.dyn_props.latest_block_header_timestamp().unwrap_or(0),
        ..Default::default()
    };
    let call = ConstantCall::of(trigger);
    let (_, tx_id) = call.transaction(s)?;
    // Why the last trial that failed did.
    let mut failure = String::new();

    let max_energy = s.constant_call_energy_limit;
    let result = estimate_energy_search(
        energy_fee,
        s.max_fee_limit,
        s.estimate_energy_max_retry,
        |fee_limit| {
            // java `VMActuator.validate`: budget = min(maxEnergyForConstant,
            // feeLimit / energyFee).
            let budget = ((fee_limit / energy_fee.max(1)) as u64).min(max_energy);
            // Re-running the VM session each probe is required: each probe
            // must start from the same pre-call state (java resets the
            // context via `cleanContextAndTriggerConstantContract`). A fresh
            // `build_call_vm_stores` wraps fresh sessions, so rebuild it.
            let probe_stores = build_call_vm_stores(b);
            let (outcome, _rows, _penalty) =
                constant_call(s, &probe_stores, block_env, &call, budget, tx_id);
            let probe = outcome_to_estimate_probe(&outcome);
            if matches!(probe, EstimateProbe::Failed) {
                failure = match constant_end(outcome) {
                    Ok(_) => REVERTED.into(),
                    Err((_, message)) => message,
                };
            }
            probe
        },
    );
    use tron_proto::r#return::ResponseCode;
    Ok(match result {
        Ok(Some(energy)) => Ok(energy),
        Ok(None) => Err((ResponseCode::ContractExeError, failure)),
        // The trial was not run (its fields), or never came to an end.
        Err(e) if e.code == -32602 => Err((ResponseCode::ContractValidateError, e.message)),
        Err(e) => Err((ResponseCode::OtherError, e.message)),
    })
}

// =============================================================================
// Multi-sig: getApprovedList / getSignWeight
// =============================================================================
//
// Wallet UIs that build multi-sig transactions need to (a) see who
// has signed so far, and (b) check whether the cumulative weight
// crosses the active permission's threshold. java-tron exposes both
// at HTTP path `/wallet/getapprovedlist` and `/wallet/getsignweight`,
// both taking a raw `Transaction` proto.
//
// For our JSON-RPC the input is the protobuf-encoded Transaction in
// hex — same as `eth_sendRawTransaction` — so wallets can build it
// once and probe with either method.

/// `getApprovedList(rawTxHex)` — who has signed so far, of those who may.
pub fn get_approved_list(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let asked = signed_transaction(p)?;
    let list = approved_list(&asked.transaction, &asked.id, s);
    Ok(asked.with_transaction(print(&list, s.visible), s))
}

/// Who has signed a transaction of this id, of those who may.
pub fn approved_list(
    transaction: &tron_proto::Transaction,
    id: &[u8; 32],
    s: &RpcState,
) -> tron_proto::TransactionApprovedList {
    use tron_actuator::permission::SignWeightCode as Weight;
    use tron_proto::transaction_approved_list::{self, result::ResponseCode};
    if let Some((code, message)) = unread_signatures(transaction, s) {
        let code = match code {
            Weight::SignatureFormatError => ResponseCode::SignatureFormatError,
            _ => ResponseCode::OtherError,
        };
        let result = transaction_approved_list::Result { code: code as i32, message };
        return tron_proto::TransactionApprovedList { result: Some(result), ..Default::default() };
    }
    let (approved, code, message) = match sign_weight(transaction, id, s) {
        Ok(weight) => {
            let approved = weight.approved_list.iter().map(|a| a.as_bytes().to_vec()).collect();
            (approved, weight.code, weight.message)
        }
        Err((code, message)) => (Vec::new(), code, message),
    };
    let (code, message) = match code {
        Weight::EnoughPermission | Weight::NotEnoughPermission => (ResponseCode::Success, String::new()),
        Weight::SignatureFormatError => (ResponseCode::SignatureFormatError, message),
        Weight::ComputeAddressError => (ResponseCode::ComputeAddressError, message),
        Weight::PermissionError => {
            (ResponseCode::OtherError, format!("class org.tron.core.exception.PermissionException : {message}"))
        }
        Weight::OtherError => (ResponseCode::OtherError, message),
    };
    tron_proto::TransactionApprovedList {
        approved_list: approved,
        result: Some(transaction_approved_list::Result { code: code as i32, message }),
        transaction: Some(told_transaction(transaction, id)),
    }
}

/// What java refuses before it looks at the signatures; its answer then has no
/// transaction.
fn unread_signatures(
    transaction: &tron_proto::Transaction,
    s: &RpcState,
) -> Option<(tron_actuator::permission::SignWeightCode, String)> {
    use tron_actuator::permission::SignWeightCode as Weight;
    let contracts = transaction.raw_data.as_ref().map_or(0, |raw| raw.contract.len());
    if contracts > 1 {
        let why = "contract size should be exactly 1, this is extend feature ,actual :";
        return Some((Weight::OtherError, format!("Invalid transaction: {why}{contracts}")));
    }
    if transaction.signature.len() as i64 > s.dyn_props.get_long(b"TOTAL_SIGN_NUM").unwrap_or(5) {
        return Some((Weight::OtherError, "too many signatures".into()));
    }
    let odd = transaction.signature.iter().map(Vec::len).find(|len| !(65..=68).contains(len))?;
    Some((Weight::SignatureFormatError, format!("Signature size is {odd}")))
}

/// A transaction as every java answer about one has it.
pub fn told_transaction(transaction: &tron_proto::Transaction, id: &[u8; 32]) -> tron_proto::TransactionExtention {
    tron_proto::TransactionExtention {
        transaction: Some(transaction.clone()),
        txid: id.to_vec(),
        result: Some(tron_proto::Return { result: true, ..Default::default() }),
        ..Default::default()
    }
}

/// `getSignWeight(rawTxHex)` — the permission a transaction needs, who has
/// signed so far and whether that is enough.
pub fn get_sign_weight(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let asked = signed_transaction(p)?;
    let weight = signed_weight(&asked.transaction, &asked.id, s);
    Ok(asked.with_transaction(print(&weight, s.visible), s))
}

/// The permission a transaction of this id needs, who has signed it and whether
/// that is enough.
pub fn signed_weight(
    transaction: &tron_proto::Transaction,
    id: &[u8; 32],
    s: &RpcState,
) -> tron_proto::TransactionSignWeight {
    use tron_actuator::permission::SignWeightCode as Weight;
    use tron_proto::transaction_sign_weight::{self, result::ResponseCode};
    let unread = unread_signatures(transaction, s);
    let mut answer = tron_proto::TransactionSignWeight {
        transaction: unread.is_none().then(|| told_transaction(transaction, id)),
        ..Default::default()
    };
    let (code, message) = match unread.map_or_else(|| sign_weight(transaction, id, s), Err) {
        Ok(weight) => {
            answer.approved_list = weight.approved_list.iter().map(|a| a.as_bytes().to_vec()).collect();
            answer.current_weight = weight.current_weight;
            answer.permission = weight.permission;
            // Of these two java says nothing more.
            let told = matches!(weight.code, Weight::EnoughPermission | Weight::NotEnoughPermission);
            (weight.code, if told { String::new() } else { weight.message })
        }
        Err(refused) => refused,
    };
    let code = match code {
        Weight::EnoughPermission => ResponseCode::EnoughPermission,
        Weight::NotEnoughPermission => ResponseCode::NotEnoughPermission,
        Weight::SignatureFormatError => ResponseCode::SignatureFormatError,
        Weight::ComputeAddressError => ResponseCode::ComputeAddressError,
        Weight::PermissionError => ResponseCode::PermissionError,
        Weight::OtherError => ResponseCode::OtherError,
    };
    answer.result = Some(transaction_sign_weight::Result { code: code as i32, message });
    answer
}

/// The weight of a transaction's signatures, or why there is no permission to weigh
/// them by.
fn sign_weight(
    transaction: &tron_proto::Transaction,
    id: &[u8; 32],
    s: &RpcState,
) -> Result<tron_actuator::permission::SignWeight, (tron_actuator::permission::SignWeightCode, String)> {
    use tron_actuator::permission::{compute_sign_weight_with_id, PermissionError, SignWeightCode as Weight};
    let raw = transaction.raw_data.as_ref();
    if raw.is_none_or(|raw| raw.contract.is_empty()) {
        return Err((Weight::OtherError, "Invalid transaction: no valid contract".into()));
    }
    compute_sign_weight_with_id(&s.accounts, &s.dyn_props, transaction, id).map_err(|refused| {
        let why = match refused {
            PermissionError::OwnerAccountMissing => "Account does not exist!".into(),
            PermissionError::PermissionIdNotFound(_) => "Permission for this, does not exist!".into(),
            other => other.to_string(),
        };
        (Weight::PermissionError, why)
    })
}

struct SignedTransaction {
    transaction: tron_proto::Transaction,
    id: [u8; 32],
    /// In the form java gives what was sent, also with fields not known here.
    wire: Vec<u8>,
}

impl SignedTransaction {
    /// The answer with the transaction in it written as everywhere.
    fn with_transaction(&self, mut answer: Value, s: &RpcState) -> Value {
        if answer.get("transaction").is_none() {
            return answer;
        }
        answer["transaction"]["transaction"] = print_transaction_of(&self.transaction, &self.wire, s.visible);
        answer
    }
}

fn signed_transaction(p: &Value) -> Result<SignedTransaction, RpcError> {
    let (transaction, bytes) = parse_tx_param_with_bytes(p)?;
    let wire = tron_types::wire::transaction_as_java_keeps_it(&bytes, tron_chainbase::fork::chain_knows_pq());
    let wire = wire.unwrap_or(bytes);
    let id = submitted_tx_id(&transaction, &wire)?;
    Ok(SignedTransaction { transaction, id, wire })
}

/// Parse a protobuf-encoded Transaction from a hex string in
/// `params[0]`. Same input shape as `eth_sendRawTransaction`.
/// Parse a hex-encoded `Transaction` parameter, returning the decoded tx
/// AND the submitted wire bytes, so callers can derive the wire tx id
/// (java hashes the original `raw_data` bytes; a prost re-encode drops
/// unknown fields).
fn parse_tx_param_with_bytes(p: &Value) -> Result<(tron_proto::Transaction, Vec<u8>), RpcError> {
    if let Some(value) = p.get(0).filter(|v| v.is_object()) {
        let tx = crate::transaction_json::from_json(value)?;
        let bytes = tx.encode_to_vec();
        return Ok((tx, bytes));
    }
    let raw_str = p
        .get(0)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing tx hex or transaction JSON"))?;
    let bytes = parse_hex_bytes(raw_str)?;
    let tx = tron_proto::decode_lenient::<tron_proto::Transaction>(bytes.as_slice())
        .map_err(|e| RpcError::invalid_params(format!("decode transaction: {e}")))?;
    Ok((tx, bytes))
}

/// The wire tx id for a caller-submitted transaction: sha256 of the
/// ORIGINAL `raw_data` span, falling back to the prost re-encode id
/// (identical for canonical txs).
fn submitted_tx_id(tx: &tron_proto::Transaction, bytes: &[u8]) -> Result<[u8; 32], RpcError> {
    match tron_types::tx_id_from_tx_bytes(bytes) {
        Some(id) => Ok(id),
        None => tron_types::tx_id(tx).map_err(|e| RpcError::internal(format!("tx_id: {e:?}"))),
    }
}

// =============================================================================
// Solidified-state aliases (walletsolidity/* namespace)
// =============================================================================
//
// java-tron splits HTTP endpoints into `wallet/*` (latest state) and
// `walletsolidity/*` (state at `LATEST_SOLIDIFIED_BLOCK_NUM`). For
// block-keyed reads this is a real difference; the solidified variant
// is what wallets use for confirmed-only queries.
//
// Reads of the state lay the values from before the blocks that are not final
// over the latest state. Without what that takes they are an explicit error,
// never the latest state.

/// Whether the node still knows whose state it reads. Asked before and after every read of
/// committed state, with a gate or without.
fn may_read(s: &RpcState) -> Result<(), RpcError> {
    s.may_read.as_ref().map_or(Ok(()), |ask| ask())
}

/// Hold the runtime's apply gate, if there is one, across the full confirmed operation.
pub fn with_committed_state<T>(
    s: &RpcState,
    mut read: impl FnMut() -> Result<T, RpcError>,
) -> Result<T, RpcError> {
    may_read(s)?;
    let answer = match &s.committed_read_gate {
        None => read(),
        Some(gate) => {
            let mut answer = None;
            gate.read(&mut || {
                answer = Some(read());
                Ok(Value::Null)
            })?;
            answer.unwrap_or_else(|| Err(RpcError::internal("the committed state was not read")))
        }
    };
    may_read(s)?;
    answer
}

/// The most blocks above the last final one that a confirmed read goes through.
/// The network has about 20 of them, and no more than 27 while its witnesses
/// follow each other. When finality stands still, every value read costs a look
/// into each block more.
const BLOCKS_ABOVE_FINAL: i64 = 128;

/// The most memory for what those blocks changed. 27 blocks of a usual size take
/// 30 MiB; full ones, of nothing but payments, are reckoned at up to eight times
/// as much.
const FINAL_STATE_BYTES: usize = 256 << 20;

/// How often a confirmed read is made without the gate, on a node that has one: a read
/// disturbed twice is longer than the time between two blocks.
const FREE_READS: usize = 2;

/// How often a confirmed read is made because a block was applied meanwhile, and how
/// long each waits for the block being applied.
const FINAL_READS: usize = 5;
const FINAL_READ_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

/// What `read` finds in the state after the last final block. `read` may be called
/// again if the state changed meanwhile, and only its last answer counts.
///
/// No block waits for it at first: that no state was changed is told by the count of
/// changes. Only a read that was disturbed every time is made once more under the gate, on
/// a node that has one; a node with a witness has none, for its producer waits for no reader.
/// No count tells that the node has stopped: that is asked before and after each read, with a
/// gate or without.
pub fn at_final_state<T>(
    s: &RpcState,
    mut read: impl FnMut(&RpcState) -> Result<T, RpcError>,
) -> Result<T, RpcError> {
    let unavailable = |why: &str| RpcError::internal(format!("solidified state unavailable: {why}"));
    let known = s
        .final_state
        .as_ref()
        .ok_or_else(|| unavailable("this node keeps no undo records"))?;
    let mut read_once = || {
        let (count, _waiting) = state_at_rest(known.undo.changes()).map_err(unavailable)?;
        let answer = before_unfinal_blocks(s, known, count).and_then(|(view, balances)| match balances {
            // The virtual machine reads TRC-10 balances past the stores it is given.
            Some(rows) => tron_chainbase::with_account_asset_rows(rows, || read(&view)),
            None => read(&view),
        });
        Ok(known.undo.unchanged_since(count).then_some(answer))
    };
    let free = if s.committed_read_gate.is_some() { FREE_READS } else { FINAL_READS - 1 };
    for _ in 0..free {
        may_read(s)?;
        let answer = read_once();
        may_read(s)?;
        match answer {
            Ok(Some(answer)) => return answer,
            Ok(None) => {}
            Err(e) if s.committed_read_gate.is_none() => return Err(e),
            // The gate waits for the end of a block, however long that takes.
            Err(_) => break,
        }
    }
    with_committed_state(s, || {
        read_once()?.unwrap_or_else(|| Err(unavailable("the state kept changing while it was read")))
    })
}

/// How often the state has changed, once no block is being applied to it. Whoever had to wait for
/// that is left a moment to read, as long as he keeps what says so.
fn state_at_rest(
    changes: &tron_chainbase::StateChanges,
) -> Result<(u64, Option<tron_chainbase::Waiting>), &'static str> {
    let until = std::time::Instant::now() + FINAL_READ_WAIT;
    let mut waiting = None;
    loop {
        if let Some(count) = changes.at_rest() {
            return Ok((count, waiting));
        }
        if changes.is_broken() {
            return Err("a block was written in part; it is repaired when the node starts again");
        }
        if std::time::Instant::now() >= until {
            return Err("a block is being applied");
        }
        waiting.get_or_insert_with(|| changes.wait()).pause(std::time::Duration::from_millis(1));
    }
}

/// The state before the blocks that are not final yet, and the store of TRC-10
/// balances in it. That it is the state after the last final block is told by three
/// heights: the two of the chain, and the one the state itself names.
fn before_unfinal_blocks(
    s: &RpcState,
    known: &crate::state::FinalState,
    count: u64,
) -> Result<(RpcState, Option<Arc<dyn tron_chainbase::KvBackend>>), RpcError> {
    let unavailable = |why: String| RpcError::internal(format!("solidified state unavailable: {why}"));
    let last = final_head(s).map_err(|e| unavailable(e.message))?;
    // The last block of the state itself, which clients may not see yet: what it changed is
    // taken back too.
    let stored = known.stores.iter().find(|(id, _)| *id == tron_chainbase::UndoStoreId::DynProps);
    let head = match stored {
        Some((_, props)) => head_of(&tron_chainbase::DynamicPropertiesStore::new(props.clone())),
        None => applied_head(s),
    }
    .map_err(|e| unavailable(e.message))?;
    if !(0..=head).contains(&last) {
        return Err(unavailable(format!("the last final block is {last} and the head {head}")));
    }
    if head - last > BLOCKS_ABOVE_FINAL {
        return Err(unavailable(format!(
            "the last final block is {last} and the head {head}, \
             more than {BLOCKS_ABOVE_FINAL} blocks above it"
        )));
    }
    let blocks = known
        .undo
        .before_blocks(last + 1..=head, count, FINAL_STATE_BYTES)
        .map_err(|e| unavailable(e.to_string()))?;
    // No block's record has the final height, which rises after the block is written: the
    // view says the one it is made of.
    let height = tron_chainbase::UndoEntry {
        store: tron_chainbase::UndoStoreId::DynProps,
        key: tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM.to_vec(),
        before: Some(last.to_be_bytes().to_vec()),
    };
    let height = tron_chainbase::BlockUndoRecord { entries: vec![height] }.encode();
    let height = tron_chainbase::BlockBefore::decode(height).map_err(|e| unavailable(e.to_string()))?;
    let blocks: Arc<Vec<_>> = Arc::new(std::iter::once(Arc::new(height)).chain(blocks).collect());
    let view = |id: tron_chainbase::UndoStoreId| {
        let (_, live) = known.stores.iter().find(|(store, _)| *store == id)?;
        let view = tron_index::FinalStateBackend::new(live.clone(), id, blocks.clone());
        Some(Arc::new(view) as Arc<dyn tron_chainbase::KvBackend>)
    };
    let balances = view(tron_chainbase::UndoStoreId::AccountAsset);
    let at = crate::index_api::state_over(s, view);
    let built = applied_head(&at).map_err(|e| unavailable(e.message))?;
    if built != last {
        return Err(unavailable(format!("the undo records lead to block {built}, the last final block is {last}")));
    }
    Ok((at, balances))
}

/// `getNowBlockSolidity` — newest block at or before the solidified
/// head. Equivalent to java-tron's `walletsolidity/getnowblock`.
pub fn get_now_block_solidity(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    with_committed_state(s, || {
        let Ok(id) = s.block_index.get(final_head(s)?) else {
            return Ok(Value::Null);
        };
        let Ok(row) = s.blocks.get_row(&id) else {
            return Ok(Value::Null);
        };
        Ok(encode_block_for_rpc(&id, &row, true))
    })
}

/// `getBlockByNumSolidity(num)` — same as `getBlockByNum` but rejects
/// numbers above the solidified head with `Null`.
pub fn get_block_by_num_solidity(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    with_committed_state(s, || {
        let num = p
            .get(0)
            .and_then(|v| v.as_i64())
            .or_else(|| {
                p.get(0)
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse::<i64>().ok())
            })
            .ok_or_else(|| RpcError::invalid_params("missing block number"))?;
        if num > final_head(s)? {
            return Ok(Value::Null);
        }
        let Ok(id) = s.block_index.get(num) else {
            return Ok(Value::Null);
        };
        let Ok(row) = s.blocks.get_row(&id) else {
            return Ok(Value::Null);
        };
        Ok(encode_block_for_rpc(&id, &row, true))
    })
}

/// Confirmed transaction bodies require a known canonical inclusion height.
/// Runtime block references work even without a tx-id-keyed receipt index.
pub fn get_transaction_by_id_solidity(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    confirmed_transaction(p, s, transaction_json)
}

/// `/walletsolidity/gettransactionbyid`.
pub(crate) fn wallet_transaction_by_id_solidity(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    confirmed_transaction(p, s, wallet_transaction_json)
}

/// A transaction in a final block, as `print` writes it; null for any other.
fn confirmed_transaction(
    p: &Value,
    s: &RpcState,
    print: fn(&[u8; 32], FoundTransaction, &RpcState) -> Value,
) -> Result<Value, RpcError> {
    with_committed_state(s, || {
        let id = transaction_id(p)?;
        Ok(final_transaction(&id, final_head(s)?, s)?.map_or(Value::Null, |found| print(&id, found, s)))
    })
}

/// Confirmed receipts use both tx-id history and the runtime block receipt store.
pub fn get_transaction_info_by_id_solidity(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    with_committed_state(s, || {
        let id_str = p
            .get(0)
            .and_then(Value::as_str)
            .ok_or_else(|| RpcError::invalid_params("missing tx id"))?;
        let bytes = parse_hex_bytes(id_str)?;
        let id: [u8; 32] = bytes
            .try_into()
            .map_err(|_| RpcError::invalid_params("tx id must be 32 bytes"))?;
        let last = final_head(s)?;
        match info_up_to(&id, Some(last), s)? {
            Some(info) if (0..=last).contains(&info.block_number) => {
                Ok(print_transaction_info(&info, s.visible))
            }
            _ => Ok(Value::Null),
        }
    })
}

/// `walletsolidity/getaccount` reads the actual solidified account snapshot.
pub fn get_account_solidity(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    at_final_state(s, |at| get_account(p, at))
}

pub fn get_account_resource_solidity(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    at_final_state(s, |at| get_account_resource(p, at))
}

pub fn get_delegated_resource_solidity(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    at_final_state(s, |at| get_delegated_resource(p, at))
}

pub fn get_delegated_resource_v2_solidity(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    at_final_state(s, |at| get_delegated_resource_v2(p, at))
}

pub fn get_brokerage_solidity(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    at_final_state(s, |at| get_brokerage(p, at))
}

/// Reads of the last final state.
macro_rules! solid_reads {
    ($($name:ident: $read:ident;)+) => {
        $(pub fn $name(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
            at_final_state(s, |at| $read(p, at))
        })+
    };
}

solid_reads! {
    list_assets_solidity: list_assets;
    get_asset_issue_by_id_solidity: get_asset_issue_by_id;
    get_asset_issue_by_name_solidity: get_asset_issue_by_name;
    get_asset_issue_list_by_name_solidity: get_asset_issue_list_by_name;
    get_paginated_asset_issue_list_solidity: get_paginated_asset_issue_list;
    get_account_by_id_solidity: get_account_by_id;
    get_available_unfreeze_count_solidity: get_available_unfreeze_count;
    get_can_withdraw_unfreeze_amount_solidity: get_can_withdraw_unfreeze_amount;
    get_can_delegated_max_size_solidity: get_can_delegated_max_size;
    get_delegated_resource_account_index_solidity: get_delegated_resource_account_index;
    get_delegated_resource_account_index_v2_solidity: get_delegated_resource_account_index_v2;
    get_bandwidth_prices_solidity: get_bandwidth_prices;
    get_energy_prices_solidity: get_energy_prices;
    get_burn_trx_solidity: get_burn_trx;
    list_witnesses_solidity: list_witnesses;
    get_paginated_now_witness_list_solidity: now_witnesses;
    list_exchanges_solidity: list_exchanges;
    get_exchange_by_id_solidity: get_exchange_by_id;
    get_market_order_by_id_solidity: get_market_order_by_id;
    get_market_order_by_account_solidity: get_market_order_by_account;
    get_market_pair_list_solidity: get_market_pair_list;
    get_market_price_by_pair_solidity: get_market_price_by_pair;
    get_market_order_list_by_pair_solidity: get_market_order_list_by_pair;
    get_reward_solidity: get_reward;
    trigger_constant_contract_solidity: trigger_constant_contract_at;
    estimate_energy_solidity: estimate_energy;
}

pub fn get_node_info_solidity(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let mut info = get_node_info(p, s)?;
    info["block"] = info["solidityBlock"].clone();
    Ok(info)
}

pub fn get_transaction_info_by_block_num_solidity(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    of_final_block(p, s, get_transaction_info_by_block_num)
}

pub fn get_transaction_count_by_block_num_solidity(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    of_final_block(p, s, get_transaction_count_by_block_num)
}

/// `read` of the block with the number `params[0]`; one that is not final is
/// answered as one that is not there.
fn of_final_block(
    p: &Value,
    s: &RpcState,
    read: fn(&Value, &RpcState) -> Result<Value, RpcError>,
) -> Result<Value, RpcError> {
    let number = named_number(p, "missing block number")?;
    with_committed_state(s, || {
        let number = if number > final_head(s)? { i64::MAX } else { number };
        read(&json!([number]), s)
    })
}

// =============================================================================
// Block balance trace
// =============================================================================

/// `getBlockBalance({hash, number})` — the changes of balances in a block. This
/// node does not record them: they are there for the blocks of a database taken
/// over from a java-tron that did.
pub fn get_block_balance(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let (number, hash) = block_identifier(p)?;
    Ok(print(&balance_changes(number, &hash, s)?, s.visible))
}

/// The number and the hash of a `block_identifier`.
fn block_identifier(p: &Value) -> Result<(i64, Vec<u8>), RpcError> {
    let number = parse_i64_field(p, "number", 0)?;
    let hash = p.get(0).and_then(|asked| asked.get("hash")).and_then(Value::as_str).unwrap_or("");
    Ok((number, hex::decode(hash.strip_prefix("0x").unwrap_or(hash)).unwrap_or_default()))
}

/// The changes of balances in the block with this number and hash.
pub fn balance_changes(number: i64, hash: &[u8], s: &RpcState) -> Result<tron_proto::BlockBalanceTrace, RpcError> {
    identified_block(number, hash, s)?;
    let trace = match &s.balance_trace {
        Some(traces) => traces
            .get(number)
            .map_err(|e| RpcError::internal(format!("balance trace read: {e}")))?,
        None => None,
    };
    // They are kept by height, and the block there may have been replaced since. java writes
    // both the hash and the number.
    let of_block = |of: &tron_proto::block_balance_trace::BlockIdentifier| of.hash == hash && of.number == number;
    let trace = trace.filter(|trace| trace.block_identifier.as_ref().is_some_and(of_block));
    trace.ok_or_else(|| RpcError::invalid_params("This block does not exist"))
}

/// The block with this number and hash, checked as java does.
fn identified_block(number: i64, hash: &[u8], s: &RpcState) -> Result<tron_types::BlockId, RpcError> {
    if number < 0 {
        return Err(RpcError::invalid_params("block_identifier number less than 0"));
    }
    if hash.len() != 32 {
        return Err(RpcError::invalid_params("block_identifier hash length not equals 32"));
    }
    let id = there(s.block_index.get(number))?
        .ok_or_else(|| RpcError::invalid_params(format!("number: {number} is not found!")))?;
    if hash != id.as_bytes() {
        return Err(RpcError::invalid_params("number and hash do not match"));
    }
    Ok(id)
}

/// How long a balance that could not be told just now is left before it is read again.
const BALANCE_PAUSE: std::time::Duration = std::time::Duration::from_millis(10);

/// Most versions of an account that are gone through for the last change of its balance.
const MAX_BALANCE_VERSIONS: usize = 10_000;

pub fn get_account_balance(
    address: &Address,
    identifier: &Value,
    s: &RpcState,
) -> Result<Value, RpcError> {
    let (number, hash) = block_identifier(&json!([identifier]))?;
    Ok(print(&balance_at(address, number, &hash, s)?, s.visible))
}

/// java's `Wallet.getAccountBalance`: the balance at the block with this number and
/// hash, with the block that changed it last or, where that is older, the archive's
/// first. Only the archive knows other blocks than the last one. All of the answer is of
/// one branch, though blocks are applied while the archive is gone through.
pub fn balance_at(
    address: &Address,
    number: i64,
    hash: &[u8],
    s: &RpcState,
) -> Result<tron_proto::AccountBalanceResponse, RpcError> {
    let mut why = branch_changing();
    let began = std::time::Instant::now();
    for read in 0..BRANCH_READS {
        if read > 0 {
            // The archive may have made it wait already.
            if began.elapsed() >= FINAL_READ_WAIT {
                break;
            }
            std::thread::sleep(BALANCE_PAUSE);
        }
        let branch = s.filters.branch();
        let answer = balance_by_archive(address, number, hash, s);
        // An error too may come of a height that had no block just then.
        why = match answer {
            _ if s.filters.branch() != branch => branch_changing(),
            Ok(Err(not_now)) => not_now,
            Ok(Ok(answer)) => return Ok(answer),
            Err(e) => return Err(e),
        };
    }
    Err(why)
}

/// An answer, or why there is none just now although there may be one in a moment.
type JustNow<T> = Result<T, RpcError>;

/// With the archive if it has that block, else by the state of now if it is the last.
fn balance_by_archive(
    address: &Address,
    number: i64,
    hash: &[u8],
    s: &RpcState,
) -> Result<JustNow<tron_proto::AccountBalanceResponse>, RpcError> {
    use tron_index::IndexError as E;
    let archive = s.archive.as_ref().filter(|archive| archive.has_store(tron_chainbase::UndoStoreId::Accounts));
    let missing = match archive.map(|archive| archive.ticket(s, number)) {
        Some(ticket) => match ticket.read(|| balance_now(address, number, hash, s, Some(&ticket))) {
            Ok(answer) => return answer,
            Err(E::OutOfCoverage { head, .. }) => Some(head),
            Err(E::NoCoverage) => None,
            Err(e) => return Err(RpcError { message: format!("balance read: {e}"), ..e.into() }),
        },
        None => None,
    };
    // The archive has a block a moment after clients see it. Until then nobody knows
    // whether that block has changed the balance.
    if missing.is_some_and(|captured| captured + 1 == number) && number == head_number(s)? {
        let why = format!("the archive of states does not have block {number} yet, ask again");
        return Ok(Err(RpcError::server_error(why)));
    }
    balance_now(address, number, hash, s, None)
}

fn balance_now(
    address: &Address,
    number: i64,
    hash: &[u8],
    s: &RpcState,
    archive: Option<&tron_index::Ticket>,
) -> Result<JustNow<tron_proto::AccountBalanceResponse>, RpcError> {
    let failed = |e: String| RpcError::internal(format!("balance read: {e}"));
    let balance_of = |value: tron_index::AtHeight| match value {
        tron_index::AtHeight::Value(row) => tron_proto::decode_lenient::<tron_proto::Account>(&row[..])
            .map(|account| Some(account.balance))
            .map_err(|e| failed(e.to_string())),
        _ => Ok(None),
    };
    let accounts = tron_chainbase::UndoStoreId::Accounts;
    let found = with_committed_state(s, || {
        let id = identified_block(number, hash, s)?;
        let head = head_number(s)?;
        if archive.is_none() && number != head {
            return Err(RpcError::internal(format!(
                "the balance at block {number} is not in the archive of states ([index.archive]), \
                 only that at the last block, {head}, is known"
            )));
        }
        let version = match &archive {
            Some(ticket) => ticket.version_at(accounts, address.as_bytes(), number)?,
            None => None,
        };
        let (written, balance) = match (version, archive) {
            (Some((written, value)), _) => (written, balance_of(value)?),
            // Not written since the archive began: the row of now, as the ticket has it.
            (None, Some(ticket)) => {
                let rows = s.archive.as_ref().and_then(|archive| archive.at(accounts, ticket));
                let rows = rows.ok_or_else(|| failed("the archive has no accounts".into()))?;
                let account = tron_chainbase::AccountStore::new(rows).get(address);
                let account = account.map_err(|e| failed(e.to_string()))?;
                (ticket.base()?, account.map(|account| account.balance))
            }
            (None, None) => {
                let account = match account_after(head, address, s)? {
                    Ok(account) => account,
                    Err(not_now) => return Ok(Err(not_now)),
                };
                (number, account.map(|account| account.balance))
            }
        };
        Ok(Ok((id, written, balance)))
    })?;
    let (id, mut changed, balance) = match found {
        Ok(found) => found,
        Err(not_now) => return Ok(Err(not_now)),
    };
    // An account is also written for other things than its balance.
    if let (Some(ticket), Some(_)) = (archive, balance) {
        let mut left = MAX_BALANCE_VERSIONS;
        while changed > ticket.base()? {
            let older = ticket.version_at(accounts, address.as_bytes(), changed - 1)?;
            let Some((written, value)) = older else { break };
            if balance_of(value)? != balance {
                break;
            }
            left -= 1;
            if left == 0 {
                return Err(failed(format!("unchanged through {MAX_BALANCE_VERSIONS} writes of the account")));
            }
            changed = written;
        }
    } else {
        changed = number;
    }
    let hash = if changed == number {
        id
    } else {
        s.block_index.get(changed).map_err(|e| failed(e.to_string()))?
    };
    if !in_chain(&id, s)? {
        return Ok(Err(branch_changing()));
    }
    Ok(Ok(tron_proto::AccountBalanceResponse {
        balance: balance.unwrap_or(0),
        block_identifier: Some(tron_proto::block_balance_trace::BlockIdentifier {
            hash: hash.as_bytes().to_vec(),
            number: changed,
        }),
    }))
}

/// The row of an account after the last block clients see, whose height is `head`. The
/// state may be of another one: the next one is committed before it is shown, and a branch
/// is taken back only after its blocks are hidden. Not every reader has a gate that would
/// keep blocks from being applied meanwhile; the count of changes tells of them, also of
/// one whose account is written and its head not yet.
fn account_after(
    head: i64,
    address: &Address,
    s: &RpcState,
) -> Result<JustNow<Option<tron_proto::Account>>, RpcError> {
    let unavailable = |why: &str| RpcError::internal(format!("balance unavailable: {why}"));
    let count = match &s.state_changes {
        Some(changes) => Some((changes, state_at_rest(changes).map_err(unavailable)?)),
        None if s.committed_read_gate.is_some() => None,
        None => return Err(unavailable("this node does not tell whose state it reads")),
    };
    let last = s.dyn_props.latest_block_header_hash()?;
    let of_last =
        s.last_applied()? == last && last.is_none_or(|id| tron_types::BlockId::from_raw(id).num() as i64 == head);
    let account = s.accounts.get(address).map_err(|e| RpcError::internal(format!("balance read: {e}")))?;
    let unchanged = count.is_none_or(|(changes, (count, _))| changes.unchanged_since(count));
    let not_now = || RpcError::server_error("a block is being applied, ask again");
    Ok(if of_last && unchanged { Ok(account) } else { Err(not_now()) })
}

// =============================================================================
// Shielded TRC-20 key helpers
// =============================================================================
//
// These mirror java-tron's `wallet.getSpendingKey` etc. — stateless
// Sapling crypto utilities that TronWeb's shielded wallet UI calls into
// the node for. They don't touch chain state and could be performed
// client-side; we expose them for compatibility with TronWeb.
//
// All bytes are returned as `0x`-prefixed lowercase hex.

use group::GroupEncoding as _;
use sapling_crypto::constants::{
    CRH_IVK_PERSONALIZATION, PROOF_GENERATION_KEY_GENERATOR, SPENDING_KEY_GENERATOR,
};
use sapling_crypto::keys::{Diversifier, ExpandedSpendingKey, SaplingIvk};

/// `getSpendingKey` — return a fresh 32-byte spending key from the OS
/// CSPRNG. Wallets that maintain their own keys client-side should
/// prefer that path; this exists for TronWeb's `tronWeb.trx.getSpendingKey`
/// compatibility.
pub fn get_spending_key(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    let mut sk = [0u8; 32];
    fill_random(&mut sk)?;
    Ok(json!({ "value": hex_bytes(&sk) }))
}

/// `getExpandedSpendingKey(sk)` — derive `(ask, nsk, ovk)` from a
/// 32-byte spending key per ZIP-32 § 4. Returns the 96-byte
/// `ExpandedSpendingKey` serialization split into three 32-byte fields.
pub fn get_expanded_spending_key(p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    let sk = parse_hex_with_len(p, 0, 32, "spending key")?;
    let esk = ExpandedSpendingKey::from_spending_key(&sk);
    let bytes = esk.to_bytes();
    Ok(json!({
        "ask": hex_bytes(&bytes[..32]),
        "nsk": hex_bytes(&bytes[32..64]),
        "ovk": hex_bytes(&bytes[64..96]),
    }))
}

/// `getAkFromAsk(ask)` — derive the spend-validating key (ak) from
/// the spend-authorizing scalar (ask) via `ak = ask * SPENDING_KEY_GENERATOR`.
pub fn get_ak_from_ask(p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    let ask_bytes = parse_hex_with_len(p, 0, 32, "ask")?;
    let ask = parse_jubjub_scalar(&ask_bytes, "ask")?;
    let ak = SPENDING_KEY_GENERATOR * ask;
    Ok(json!({ "value": hex_bytes(&ak.to_bytes()) }))
}

/// `getNkFromNsk(nsk)` — derive the nullifier-deriving key (nk) from
/// the proof-generation scalar (nsk) via
/// `nk = nsk * PROOF_GENERATION_KEY_GENERATOR`.
pub fn get_nk_from_nsk(p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    let nsk_bytes = parse_hex_with_len(p, 0, 32, "nsk")?;
    let nsk = parse_jubjub_scalar(&nsk_bytes, "nsk")?;
    let nk = PROOF_GENERATION_KEY_GENERATOR * nsk;
    Ok(json!({ "value": hex_bytes(&nk.to_bytes()) }))
}

/// `getIncomingViewingKey(ak, nk)` — `ivk = CRH^ivk(ak, nk)`, the
/// Sapling shielded incoming-viewing key. Uses Blake2s with the
/// `Zcashivk` personalization, then masks the high 5 bits to keep the
/// result in the scalar field.
pub fn get_incoming_viewing_key(p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    let ak = parse_hex_with_len(p, 0, 32, "ak")?;
    let nk = parse_hex_with_len(p, 1, 32, "nk")?;
    let mut hasher = blake2s_simd::Params::new()
        .hash_length(32)
        .personal(CRH_IVK_PERSONALIZATION)
        .to_state();
    hasher.update(&ak);
    hasher.update(&nk);
    let mut ivk = [0u8; 32];
    ivk.copy_from_slice(hasher.finalize().as_bytes());
    // Drop the 5 high bits — required so `ivk` falls inside the
    // little-endian scalar field of Jubjub (matches sapling-crypto's
    // `crh_ivk` impl).
    ivk[31] &= 0x07;
    Ok(json!({ "value": hex_bytes(&ivk) }))
}

/// `getDiversifier` — random 11-byte diversifier that hashes to a
/// valid Jubjub subgroup point. Rejection-samples until a valid one
/// is found (most random 11-byte blobs work, but ~1/2 are rejected
/// per attempt by the group-hash, so this loop runs once or twice on
/// average).
pub fn get_diversifier(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    let mut buf = [0u8; 11];
    for _ in 0..32 {
        fill_random(&mut buf)?;
        let d = Diversifier(buf);
        if d.g_d().is_some() {
            return Ok(json!({ "value": hex_bytes(&buf) }));
        }
    }
    Err(RpcError::internal(
        "failed to find a valid diversifier in 32 attempts (statistically impossible)",
    ))
}

/// `getZenPaymentAddress(ivk, d)` — derive the shielded payment
/// address `(d || pk_d)` from an incoming viewing key + diversifier.
/// Returns `{ pkd, payment_address }`; the `payment_address` is the text
/// that wallets show as the shielded recipient, `ztron1…`.
pub fn get_zen_payment_address(p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    let ivk_bytes = parse_hex_with_len(p, 0, 32, "ivk")?;
    let d_bytes = parse_hex_with_len(p, 1, 11, "diversifier")?;
    let mut ivk_arr = [0u8; 32];
    ivk_arr.copy_from_slice(&ivk_bytes);
    let ivk_scalar_bytes = ivk_arr;
    let ivk_scalar = jubjub::Fr::from_bytes(&ivk_scalar_bytes);
    let ivk_scalar: jubjub::Fr = if ivk_scalar.is_some().into() {
        ivk_scalar.unwrap()
    } else {
        return Err(RpcError::invalid_params("ivk not in scalar field"));
    };
    let ivk = SaplingIvk(ivk_scalar);
    let mut d_arr = [0u8; 11];
    d_arr.copy_from_slice(&d_bytes);
    let diversifier = Diversifier(d_arr);
    match ivk.to_payment_address(diversifier) {
        Some(pa) => {
            // `pk_d().to_bytes()` is pub(crate); go through the inner
            // SubgroupPoint and use GroupEncoding for serialization.
            let pkd_bytes = pa.pk_d().inner().to_bytes();
            Ok(json!({
                "pkd": hex_bytes(&pkd_bytes),
                "payment_address": crate::shielded_address::encode(&pa.to_bytes()),
            }))
        }
        None => Err(RpcError::invalid_params(
            "invalid (diversifier, ivk) — produces identity pk_d",
        )),
    }
}

// =============================================================================
// Server-side builders (Tier 1) — return unsigned Transaction envelopes
// =============================================================================
//
// All builders share the same shape:
//   1. Decode the JSON `params[0]` object into a typed contract proto.
//   2. Wrap in a `Contract` of the right `ContractType`.
//   3. Call `builder::create_transaction` to check it and fill in ref_block, expiration, etc.
//   4. Hand back via `builder::tx_to_envelope`.
//
// The JSON params object keys mirror java-tron's HTTP-API field names so
// existing wallet code cross-uses without renaming.

use crate::builder::{build_unsigned_tx, tx_to_envelope, wrap_contract};
use tron_proto::transaction::contract::ContractType;

/// The answer of a builder: the unsigned transaction of this contract, with the
/// permission and the memo that were asked for.
fn unsigned<T: prost::Message>(
    p: &Value,
    s: &RpcState,
    kind: ContractType,
    contract: &T,
    fee_limit: i64,
) -> Result<Value, RpcError> {
    let mut transaction = crate::builder::create_transaction(s, wrap_contract(kind, contract, 0), fee_limit)?;
    set_permission_id(p, &mut transaction)?;
    if matches!(
        kind,
        ContractType::TransferContract
            | ContractType::TransferAssetContract
            | ContractType::MarketSellAssetContract
            | ContractType::MarketCancelOrderContract
    ) {
        set_extra_data(p, s, &mut transaction)?;
    }
    tx_to_envelope(&transaction)
}

pub(crate) const INVALID_PERMISSION_ID: &str = "invalid Permission_id: expect a 32-bit integer";

/// java's `Util.setTransactionPermissionId`: the permission of the owner that will
/// sign, 0 and less being the first one, which is not written.
fn set_permission_id(p: &Value, transaction: &mut tron_proto::Transaction) -> Result<(), RpcError> {
    let Some(asked) = p.get(0).and_then(|asked| asked.get("Permission_id")) else { return Ok(()) };
    let id = asked
        .as_i64()
        .or_else(|| asked.as_str()?.parse().ok())
        .and_then(|id| i32::try_from(id).ok())
        .ok_or_else(|| RpcError::invalid_params(INVALID_PERMISSION_ID))?;
    for contract in transaction.raw_data.iter_mut().flat_map(|raw| &mut raw.contract) {
        contract.permission_id = id.max(0);
    }
    Ok(())
}

/// java's `Util.setTransactionExtraData`: a memo, in hexadecimal or, with `visible`,
/// as text.
fn set_extra_data(p: &Value, s: &RpcState, transaction: &mut tron_proto::Transaction) -> Result<(), RpcError> {
    let Some(asked) = p.get(0).and_then(|asked| asked.get("extra_data")) else { return Ok(()) };
    let text = match asked {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    let data = if s.visible {
        text.into_bytes()
    } else {
        crate::java_json::from_hex(&text)
            .ok_or_else(|| RpcError::invalid_params("extra_data: INVALID hex String"))?
    };
    if let Some(raw) = &mut transaction.raw_data {
        raw.data = data;
    }
    Ok(())
}

/// Pull an `owner_address`/`to_address`/etc. field from `params[0]`
/// and decode as a 21-byte TRON address (hex with the `0x41` prefix
/// OR 20-byte hex which we prefix). Returns the raw 21-byte vec
/// — most contract protos hold `Vec<u8>` rather than the typed
/// `Address`.
fn parse_addr_field(p: &Value, field: &str) -> Result<Vec<u8>, RpcError> {
    let obj = p.get(0).and_then(|v| v.as_object()).ok_or_else(|| {
        RpcError::invalid_params("expected params: [{owner_address: ...}]")
    })?;
    let s = obj
        .get(field)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params(format!("missing {field}")))?;
    // Accept base58 / bare-hex / 0x-hex (see parse_eth_address).
    Ok(parse_eth_address(s)?.as_bytes().to_vec())
}

/// Pull a named field from `params[0]` as an i64. Accepts JSON number
/// or numeric string; defaults to `default` when absent.
fn parse_i64_field(p: &Value, field: &str, default: i64) -> Result<i64, RpcError> {
    let obj = match p.get(0).and_then(|v| v.as_object()) {
        Some(o) => o,
        None => return Ok(default),
    };
    match obj.get(field) {
        None => Ok(default),
        Some(v) if v.is_null() => Ok(default),
        Some(v) => v
            .as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
            .ok_or_else(|| {
                // java shows a text with its quotes.
                let shown = v.as_str().map_or_else(|| v.to_string(), |text| format!("\"{text}\""));
                RpcError::invalid_params(format!("Couldn't parse integer: For input string: \"{shown}\""))
            }),
    }
}

/// Pull a named field from `params[0]` as i32. Same semantics as
/// `parse_i64_field` but range-checked.
fn parse_i32_field(p: &Value, field: &str, default: i32) -> Result<i32, RpcError> {
    let v = parse_i64_field(p, field, default as i64)?;
    if !(i32::MIN as i64..=i32::MAX as i64).contains(&v) {
        return Err(RpcError::invalid_params(format!("{field}: out of i32 range")));
    }
    Ok(v as i32)
}

/// Parse a `resource` field as the `ResourceCode` enum: accepts the int
/// (0=BANDWIDTH, 1=ENERGY, 2=TRON_POWER) or the enum-name string that
/// java-tron / TronWeb send. Defaults to `default` when absent.
fn parse_resource_field(p: &Value, field: &str, default: i32) -> Result<i32, RpcError> {
    let obj = match p.get(0).and_then(|v| v.as_object()) {
        Some(o) => o,
        None => return Ok(default),
    };
    match obj.get(field) {
        None => Ok(default),
        Some(v) if v.is_null() => Ok(default),
        Some(v) => {
            if let Some(s) = v.as_str() {
                match s.to_ascii_uppercase().as_str() {
                    "BANDWIDTH" => Ok(0),
                    "ENERGY" => Ok(1),
                    "TRON_POWER" => Ok(2),
                    other => other.parse::<i32>().map_err(|_| {
                        RpcError::invalid_params(format!("resource: unknown ResourceCode {s:?}"))
                    }),
                }
            } else if let Some(n) = v.as_i64() {
                Ok(n as i32)
            } else {
                Err(RpcError::invalid_params(
                    "resource: expected a ResourceCode name or number",
                ))
            }
        }
    }
}

/// The bytes of a field of the contract `M` as java takes them: in hexadecimal, and
/// a name with `visible` as text. One left out is empty, which the check of the
/// contract judges.
fn parse_bytes_field<M: prost::Name>(p: &Value, s: &RpcState, field: &str) -> Result<Vec<u8>, RpcError> {
    let asked = p.get(0).unwrap_or(&Value::Null);
    crate::java_json::read_bytes::<M>(asked, field, s.visible).map_err(RpcError::invalid_params)
}

/// `createTransaction({owner_address, to_address, amount, ...})` —
/// TRX transfer.
pub fn create_transaction(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::TransferContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        to_address: parse_addr_field(p, "to_address")?,
        amount: parse_i64_field(p, "amount", 0)?,
    };
    unsigned(p, s, ContractType::TransferContract, &tc, 0)
}

/// `createCommonTransaction({contractType, …})`: an unsigned transaction of any
/// type of contract, whose fields are named as in its definition.
pub fn create_common_transaction(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let asked = p.get(0).unwrap_or(&Value::Null);
    let name = asked.get("contractType").and_then(|v| v.as_str());
    let name = name.ok_or_else(|| RpcError::invalid_params("Field 'contractType' is missing"))?;
    let kind = ContractType::from_str_name(name)
        .ok_or_else(|| RpcError::invalid_params("invalid contractType: expect a ContractType name"))?;
    if matches!(kind, ContractType::CustomContract | ContractType::GetContract) {
        return Err(RpcError::invalid_params(format!("don't have this type: {name}")));
    }
    let message = format!("protocol.{name}");
    let value = crate::java_json::read(&message, asked, s.visible).map_err(RpcError::invalid_params)?;
    let contract = tron_proto::transaction::Contract {
        r#type: kind as i32,
        parameter: Some(prost_types::Any { type_url: format!("type.googleapis.com/{message}"), value }),
        ..Default::default()
    };
    let mut transaction = crate::builder::create_transaction(s, contract, 0)?;
    set_permission_id(p, &mut transaction)?;
    tx_to_envelope(&transaction)
}

/// `transferAsset({owner_address, to_address, asset_name, amount})` —
/// TRC-10 transfer. `asset_name` is the asset's name bytes (hex) OR
/// id-as-decimal-string-bytes depending on `ALLOW_SAME_TOKEN_NAME`.
pub fn transfer_asset(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::TransferAssetContract {
        asset_name: parse_bytes_field::<tron_proto::TransferAssetContract>(p, s, "asset_name")?,
        owner_address: parse_addr_field(p, "owner_address")?,
        to_address: parse_addr_field(p, "to_address")?,
        amount: parse_i64_field(p, "amount", 0)?,
    };
    unsigned(p, s, ContractType::TransferAssetContract, &tc, 0)
}

/// `triggerSmartContract({owner_address, contract_address, call_value, data, fee_limit, ...})` —
/// build an unsigned VM call. Distinct from `triggerConstantContract`
/// which simulates against a snapshot and returns the call result;
/// this builds a real tx the wallet signs and broadcasts.
pub fn build_trigger_smart_contract(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    for field in ["owner_address", "contract_address"] {
        if p.get(0).and_then(|asked| asked.get(field)).and_then(Value::as_str).unwrap_or("").is_empty() {
            let text = format!("class java.security.InvalidParameterException : {field} isn't set.");
            return Ok(refusal(tron_proto::r#return::ResponseCode::OtherError, &text, s.visible));
        }
    }
    let tc = tron_proto::TriggerSmartContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        contract_address: parse_addr_field(p, "contract_address")?,
        call_value: parse_i64_field(p, "call_value", 0)?,
        data: tron_calldata(p.get(0).and_then(Value::as_object).ok_or_else(||RpcError::invalid_params("missing call object"))?)?,
        call_token_value: parse_i64_field(p, "call_token_value", 0)?,
        token_id: parse_i64_field(p, "token_id", 0)?,
    };
    if let (Some(b), Ok(address)) = (&s.eth_call_backends, tc.contract_address.as_slice().try_into()) {
        if !is_contract(b, address)? {
            let code = tron_proto::r#return::ResponseCode::ContractValidateError;
            return Ok(refusal(code, "No contract or not a valid smart contract", s.visible));
        }
    }
    let fee_limit = parse_i64_field(p, "fee_limit", 0)?;
    unsigned(p, s, ContractType::TriggerSmartContract, &tc, fee_limit)
}

/// `freezeBalanceV2({owner_address, frozen_balance, resource})` —
/// freeze TRX for bandwidth/energy/TRON_POWER. `resource` is the
/// `ResourceCode` int (0=BANDWIDTH, 1=ENERGY, 2=TRON_POWER).
pub fn freeze_balance_v2(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::FreezeBalanceV2Contract {
        owner_address: parse_addr_field(p, "owner_address")?,
        frozen_balance: parse_i64_field(p, "frozen_balance", 0)?,
        resource: parse_resource_field(p, "resource", 0)?,
    };
    unsigned(p, s, ContractType::FreezeBalanceV2Contract, &tc, 0)
}

/// `unfreezeBalanceV2({owner_address, unfreeze_balance, resource})`.
pub fn unfreeze_balance_v2(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::UnfreezeBalanceV2Contract {
        owner_address: parse_addr_field(p, "owner_address")?,
        unfreeze_balance: parse_i64_field(p, "unfreeze_balance", 0)?,
        resource: parse_resource_field(p, "resource", 0)?,
    };
    unsigned(p, s, ContractType::UnfreezeBalanceV2Contract, &tc, 0)
}

/// `withdrawExpireUnfreeze({owner_address})`.
pub fn withdraw_expire_unfreeze(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::WithdrawExpireUnfreezeContract {
        owner_address: parse_addr_field(p, "owner_address")?,
    };
    unsigned(p, s, ContractType::WithdrawExpireUnfreezeContract, &tc, 0)
}

/// `cancelAllUnfreezeV2({owner_address})`.
pub fn cancel_all_unfreeze_v2(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::CancelAllUnfreezeV2Contract {
        owner_address: parse_addr_field(p, "owner_address")?,
    };
    unsigned(p, s, ContractType::CancelAllUnfreezeV2Contract, &tc, 0)
}

/// `delegateResource({owner_address, resource, balance, receiver_address, lock, lock_period})`.
pub fn delegate_resource(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let lock = match p.get(0).and_then(|asked| asked.get("lock")) {
        None | Some(Value::Null) => false,
        // As text it comes in a form.
        Some(given) => given
            .as_bool()
            .or_else(|| given.as_str()?.parse().ok())
            .ok_or_else(|| RpcError::invalid_params("Expected \"true\" or \"false\"."))?,
    };
    let tc = tron_proto::DelegateResourceContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        resource: parse_resource_field(p, "resource", 0)?,
        balance: parse_i64_field(p, "balance", 0)?,
        receiver_address: parse_addr_field(p, "receiver_address")?,
        lock,
        lock_period: parse_i64_field(p, "lock_period", 0)?,
    };
    unsigned(p, s, ContractType::DelegateResourceContract, &tc, 0)
}

/// `unDelegateResource({owner_address, resource, balance, receiver_address})`.
pub fn un_delegate_resource(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::UnDelegateResourceContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        resource: parse_resource_field(p, "resource", 0)?,
        balance: parse_i64_field(p, "balance", 0)?,
        receiver_address: parse_addr_field(p, "receiver_address")?,
    };
    unsigned(p, s, ContractType::UnDelegateResourceContract, &tc, 0)
}

/// `voteWitnessAccount({owner_address, votes: [{vote_address, vote_count}, ...]})`.
pub fn vote_witness_account(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let obj = p.get(0).and_then(|v| v.as_object()).ok_or_else(|| {
        RpcError::invalid_params("expected params: [{owner_address, votes}]")
    })?;
    let votes_val = obj
        .get("votes")
        .and_then(|v| v.as_array())
        .ok_or_else(|| RpcError::invalid_params("missing votes array"))?;
    let mut votes = Vec::with_capacity(votes_val.len());
    for v in votes_val {
        let vo = v.as_object().ok_or_else(|| {
            RpcError::invalid_params("each vote must be {vote_address, vote_count}")
        })?;
        let addr_str = vo
            .get("vote_address")
            .and_then(|v| v.as_str())
            .ok_or_else(|| RpcError::invalid_params("vote.vote_address missing"))?;
        let bytes = parse_hex_bytes(addr_str)?;
        let addr = match bytes.len() {
            20 => {
                let mut out = vec![0u8; 21];
                out[0] = 0x41;
                out[1..].copy_from_slice(&bytes);
                out
            }
            21 if bytes[0] == 0x41 => bytes,
            n => {
                return Err(RpcError::invalid_params(format!(
                    "vote.vote_address must be 20- or 21-byte address (got {n})"
                )))
            }
        };
        let count = vo
            .get("vote_count")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| RpcError::invalid_params("vote.vote_count missing"))?;
        votes.push(tron_proto::vote_witness_contract::Vote {
            vote_address: addr,
            vote_count: count,
        });
    }
    let tc = tron_proto::VoteWitnessContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        votes,
        support: obj.get("support").and_then(Value::as_bool).unwrap_or(false),
    };
    unsigned(p, s, ContractType::VoteWitnessContract, &tc, 0)
}

/// `withdrawBalance({owner_address})` — claim accumulated SR voter
/// reward to the account balance.
pub fn withdraw_balance(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::WithdrawBalanceContract {
        owner_address: parse_addr_field(p, "owner_address")?,
    };
    unsigned(p, s, ContractType::WithdrawBalanceContract, &tc, 0)
}

/// `accountPermissionUpdate({owner_address, owner: Permission, witness?, actives?: [Permission]})`.
pub fn account_permission_update(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let obj = p
        .get(0)
        .and_then(|v| v.as_object())
        .ok_or_else(|| RpcError::invalid_params("expected params: [{...}]"))?;
    let owner_perm = obj
        .get("owner")
        .map(parse_permission_value)
        .transpose()?;
    let witness_perm = obj
        .get("witness")
        .map(parse_permission_value)
        .transpose()?;
    let actives = match obj.get("actives") {
        Some(v) => v
            .as_array()
            .ok_or_else(|| RpcError::invalid_params("actives must be array"))?
            .iter()
            .map(parse_permission_value)
            .collect::<Result<Vec<_>, _>>()?,
        None => Vec::new(),
    };
    let tc = tron_proto::AccountPermissionUpdateContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        owner: owner_perm,
        witness: witness_perm,
        actives,
    };
    unsigned(p, s, ContractType::AccountPermissionUpdateContract, &tc, 0)
}

/// Decode a `Permission` JSON object: `{type, id, permission_name, threshold,
/// operations (hex), keys: [{address, weight}, ...]}`.
fn parse_permission_value(v: &Value) -> Result<tron_proto::Permission, RpcError> {
    let o = v
        .as_object()
        .ok_or_else(|| RpcError::invalid_params("permission must be object"))?;
    let r#type = o.get("type").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
    let id = o.get("id").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
    let permission_name = o
        .get("permission_name")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let threshold = o.get("threshold").and_then(|v| v.as_i64()).unwrap_or(0);
    let parent_id = o.get("parent_id").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
    let operations = o
        .get("operations")
        .and_then(|v| v.as_str())
        .map(parse_hex_bytes)
        .transpose()?
        .unwrap_or_default();
    let keys_val = o
        .get("keys")
        .and_then(|v| v.as_array())
        .ok_or_else(|| RpcError::invalid_params("permission.keys missing"))?;
    let mut keys = Vec::with_capacity(keys_val.len());
    for k in keys_val {
        let ko = k
            .as_object()
            .ok_or_else(|| RpcError::invalid_params("permission.key must be object"))?;
        let addr_str = ko
            .get("address")
            .and_then(|v| v.as_str())
            .ok_or_else(|| RpcError::invalid_params("permission.key.address missing"))?;
        let bytes = parse_hex_bytes(addr_str)?;
        let addr = match bytes.len() {
            20 => {
                let mut out = vec![0u8; 21];
                out[0] = 0x41;
                out[1..].copy_from_slice(&bytes);
                out
            }
            21 if bytes[0] == 0x41 => bytes,
            _ => return Err(RpcError::invalid_params("permission.key.address bad len")),
        };
        let weight = ko
            .get("weight")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| RpcError::invalid_params("permission.key.weight missing"))?;
        keys.push(tron_proto::Key {
            address: addr,
            weight,
        });
    }
    Ok(tron_proto::Permission {
        r#type,
        id,
        permission_name,
        threshold,
        parent_id,
        operations,
        keys,
    })
}

/// `updateBrokerage({owner_address, brokerage})` — set the SR's voter
/// brokerage percentage (0..=100).
pub fn update_brokerage(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::UpdateBrokerageContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        brokerage: parse_i32_field(p, "brokerage", 0)?,
    };
    unsigned(p, s, ContractType::UpdateBrokerageContract, &tc, 0)
}

// =============================================================================
// Server-side builders (Tier 2) — account, witness, proposal, asset ops
// =============================================================================

/// `createAccount({owner_address, account_address, type?})` — explicit
/// account creation. Most accounts are auto-created on first receive,
/// but explicit creation lets the owner choose the `AccountType`
/// (0=Normal, 1=AssetIssue, 2=Contract).
pub fn create_account(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::AccountCreateContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        account_address: parse_addr_field(p, "account_address")?,
        r#type: parse_i32_field(p, "type", 0)?,
    };
    unsigned(p, s, ContractType::AccountCreateContract, &tc, 0)
}

/// `updateAccount({owner_address, account_name})` — set the account's
/// human-readable name. Account names are NOT unique on-chain.
pub fn update_account(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::AccountUpdateContract {
        account_name: parse_bytes_field::<tron_proto::AccountUpdateContract>(p, s, "account_name")?,
        owner_address: parse_addr_field(p, "owner_address")?,
    };
    unsigned(p, s, ContractType::AccountUpdateContract, &tc, 0)
}

/// `setAccountId({owner_address, account_id})` — set the account's
/// unique-on-chain id (distinct from `account_name`). Once set,
/// can be queried via `getAccountById`.
pub fn set_account_id(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::SetAccountIdContract {
        account_id: parse_bytes_field::<tron_proto::SetAccountIdContract>(p, s, "account_id")?,
        owner_address: parse_addr_field(p, "owner_address")?,
    };
    unsigned(p, s, ContractType::SetAccountIdContract, &tc, 0)
}

/// `createWitness({owner_address, url})` — register the account as a
/// SR candidate. Costs `WITNESS_ISSUE_FEE` (set by SR proposal).
pub fn create_witness(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::WitnessCreateContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        url: parse_bytes_field::<tron_proto::WitnessCreateContract>(p, s, "url")?,
    };
    unsigned(p, s, ContractType::WitnessCreateContract, &tc, 0)
}

/// `updateWitness({owner_address, update_url})` — update the SR's
/// metadata URL (tag is `update_url`, not `url`, per proto tag 12).
pub fn update_witness(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::WitnessUpdateContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        update_url: parse_bytes_field::<tron_proto::WitnessUpdateContract>(p, s, "update_url")?,
    };
    unsigned(p, s, ContractType::WitnessUpdateContract, &tc, 0)
}

/// `proposalCreate({owner_address, parameters: {key:value} | [{key, value}]})` —
/// SR proposes a chain-parameter change. Each entry is a
/// `(parameter_index, new_value)` pair; the set of valid indices is
/// documented in java-tron's `ProposalUtil`.
pub fn proposal_create(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let obj = p
        .get(0)
        .and_then(|v| v.as_object())
        .ok_or_else(|| RpcError::invalid_params("expected params: [{...}]"))?;
    let mut parameters: std::collections::BTreeMap<i64, i64> =
        std::collections::BTreeMap::new();
    match obj.get("parameters") {
        Some(Value::Array(arr)) => {
            for entry in arr {
                let e = entry.as_object().ok_or_else(|| {
                    RpcError::invalid_params("each parameter entry must be {key, value}")
                })?;
                let k = e.get("key").and_then(|v| v.as_i64()).ok_or_else(|| {
                    RpcError::invalid_params("parameter.key missing")
                })?;
                let v = e.get("value").and_then(|v| v.as_i64()).ok_or_else(|| {
                    RpcError::invalid_params("parameter.value missing")
                })?;
                parameters.insert(k, v);
            }
        }
        Some(Value::Object(map)) => {
            for (k, v) in map {
                let key: i64 = k
                    .parse()
                    .map_err(|_| RpcError::invalid_params(format!("parameter key '{k}' not int")))?;
                let val = v.as_i64().ok_or_else(|| {
                    RpcError::invalid_params(format!("parameter value for '{k}' not int"))
                })?;
                parameters.insert(key, val);
            }
        }
        Some(_) => {
            return Err(RpcError::invalid_params(
                "parameters must be a map or an array of {key, value}",
            ))
        }
        None => {
            return Err(RpcError::invalid_params("missing parameters"));
        }
    }
    let tc = tron_proto::ProposalCreateContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        parameters,
    };
    unsigned(p, s, ContractType::ProposalCreateContract, &tc, 0)
}

/// `proposalApprove({owner_address, proposal_id, is_add_approval})` —
/// add or remove the SR's approval. `is_add_approval = true` to add.
pub fn proposal_approve(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let is_add = p
        .get(0)
        .and_then(|v| v.as_object())
        .and_then(|o| o.get("is_add_approval"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let tc = tron_proto::ProposalApproveContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        proposal_id: parse_i64_field(p, "proposal_id", 0)?,
        is_add_approval: is_add,
    };
    unsigned(p, s, ContractType::ProposalApproveContract, &tc, 0)
}

/// `proposalDelete({owner_address, proposal_id})` — proposer cancels
/// a not-yet-activated proposal.
pub fn proposal_delete(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::ProposalDeleteContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        proposal_id: parse_i64_field(p, "proposal_id", 0)?,
    };
    unsigned(p, s, ContractType::ProposalDeleteContract, &tc, 0)
}

/// `createAssetIssue({owner_address, name, abbr, total_supply, trx_num,
/// num, precision?, start_time, end_time, description?, url?,
/// free_asset_net_limit?, public_free_asset_net_limit?,
/// frozen_supply?: [{frozen_amount, frozen_days}]})` — issue a TRC-10.
pub fn create_asset_issue(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let obj = p
        .get(0)
        .and_then(|v| v.as_object())
        .ok_or_else(|| RpcError::invalid_params("expected params: [{...}]"))?;
    let frozen_supply: Vec<tron_proto::asset_issue_contract::FrozenSupply> = obj
        .get("frozen_supply")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|e| {
                    let o = e.as_object()?;
                    Some(tron_proto::asset_issue_contract::FrozenSupply {
                        frozen_amount: o.get("frozen_amount")?.as_i64()?,
                        frozen_days: o.get("frozen_days")?.as_i64()?,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    let tc = tron_proto::AssetIssueContract {
        id: String::new(),
        owner_address: parse_addr_field(p, "owner_address")?,
        name: parse_bytes_field::<tron_proto::AssetIssueContract>(p, s, "name")?,
        abbr: parse_bytes_field::<tron_proto::AssetIssueContract>(p, s, "abbr")?,
        total_supply: parse_i64_field(p, "total_supply", 0)?,
        frozen_supply,
        trx_num: parse_i32_field(p, "trx_num", 0)?,
        precision: parse_i32_field(p, "precision", 0)?,
        num: parse_i32_field(p, "num", 0)?,
        start_time: parse_i64_field(p, "start_time", 0)?,
        end_time: parse_i64_field(p, "end_time", 0)?,
        order: 0,
        vote_score: 0,
        description: parse_bytes_field::<tron_proto::AssetIssueContract>(p, s, "description")?,
        url: parse_bytes_field::<tron_proto::AssetIssueContract>(p, s, "url")?,
        free_asset_net_limit: parse_i64_field(p, "free_asset_net_limit", 0)?,
        public_free_asset_net_limit: parse_i64_field(
            p,
            "public_free_asset_net_limit",
            0,
        )?,
        public_free_asset_net_usage: 0,
        public_latest_free_net_time: 0,
    };
    unsigned(p, s, ContractType::AssetIssueContract, &tc, 0)
}

/// `updateAsset({owner_address, description?, url?, new_limit?,
/// new_public_limit?})` — issuer-only metadata update for a TRC-10.
pub fn update_asset(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::UpdateAssetContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        description: parse_bytes_field::<tron_proto::UpdateAssetContract>(p, s, "description")?,
        url: parse_bytes_field::<tron_proto::UpdateAssetContract>(p, s, "url")?,
        new_limit: parse_i64_field(p, "new_limit", 0)?,
        new_public_limit: parse_i64_field(p, "new_public_limit", 0)?,
    };
    unsigned(p, s, ContractType::UpdateAssetContract, &tc, 0)
}

/// `participateAssetIssue({owner_address, to_address, asset_name, amount})` —
/// buy TRC-10 tokens during the issuance window. Pays in TRX at the
/// issue's `trx_num`/`num` exchange rate.
pub fn participate_asset_issue(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::ParticipateAssetIssueContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        to_address: parse_addr_field(p, "to_address")?,
        asset_name: parse_bytes_field::<tron_proto::ParticipateAssetIssueContract>(p, s, "asset_name")?,
        amount: parse_i64_field(p, "amount", 0)?,
    };
    unsigned(p, s, ContractType::ParticipateAssetIssueContract, &tc, 0)
}

/// `unfreezeAsset({owner_address})` — issuer reclaims expired
/// `frozen_supply` TRC-10 entries.
pub fn unfreeze_asset(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::UnfreezeAssetContract {
        owner_address: parse_addr_field(p, "owner_address")?,
    };
    unsigned(p, s, ContractType::UnfreezeAssetContract, &tc, 0)
}

// =============================================================================
// Server-side builders (Tier 3) — contract deploy/admin, exchange, market
// =============================================================================

/// `deployContract({owner_address, bytecode, abi?, name?, call_value?,
/// consume_user_resource_percent?, origin_energy_limit?, fee_limit?,
/// call_token_value?, token_id?, parameter? (constructor args, hex)})` —
/// deploys a new smart contract. Returns the unsigned `CreateSmartContract`
/// envelope. The contract address can be computed client-side from the
/// (owner_address, tx_id) pair.
///
/// `abi` is the list a compiler gives, as text or as JSON. As in java a contract
/// without one has an empty ABI.
pub fn deploy_contract(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let owner = parse_addr_field(p, "owner_address")?;
    // The constructor reads its parameters from behind the code.
    let mut digits = String::new();
    for field in ["bytecode", "parameter"] {
        match p.get(0).and_then(|asked| asked.get(field)) {
            None | Some(Value::Null) => {}
            Some(Value::String(text)) => digits.push_str(text.strip_prefix("0x").unwrap_or(text)),
            Some(_) => return Err(RpcError::invalid_params(format!("{field}: expected hexadecimal text"))),
        }
    }
    // Left out silently, unreadable code would make a contract without any.
    let bytecode = crate::java_json::from_hex(&digits)
        .ok_or_else(|| RpcError::invalid_params("bytecode: INVALID hex String"))?;
    let name = p
        .get(0)
        .and_then(|v| v.as_object())
        .and_then(|o| o.get("name"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let abi = match p.get(0).and_then(|asked| asked.get("abi")) {
        None | Some(Value::Null) => Default::default(),
        // java reads an empty text as a list and finds none.
        Some(Value::String(text)) if text.is_empty() => return Err(RpcError::invalid_params("invalid abi")),
        Some(Value::String(text)) => abi_from_json(text)?,
        Some(list) => abi_from_json(&list.to_string())?,
    };
    let smart = tron_proto::SmartContract {
        origin_address: owner.clone(),
        contract_address: Vec::new(), // computed on-chain from tx_id
        abi: Some(abi),
        bytecode,
        call_value: parse_i64_field(p, "call_value", 0)?,
        consume_user_resource_percent: parse_i64_field(
            p,
            "consume_user_resource_percent",
            0,
        )?,
        name: name.into_bytes(),
        origin_energy_limit: parse_i64_field(p, "origin_energy_limit", 0)?,
        code_hash: Vec::new(),
        trx_hash: Vec::new(),
        version: 0,
    };
    let tc = tron_proto::CreateSmartContract {
        owner_address: owner,
        new_contract: Some(smart),
        call_token_value: parse_i64_field(p, "call_token_value", 0)?,
        token_id: parse_i64_field(p, "token_id", 0)?,
    };
    let fee_limit = parse_i64_field(p, "fee_limit", 0)?;
    unsigned(p, s, ContractType::CreateSmartContract, &tc, fee_limit)
}

/// `updateSetting({owner_address, contract_address, consume_user_resource_percent})` —
/// contract origin can change the share of energy the caller pays.
pub fn update_setting(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::UpdateSettingContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        contract_address: parse_addr_field(p, "contract_address")?,
        consume_user_resource_percent: parse_i64_field(
            p,
            "consume_user_resource_percent",
            0,
        )?,
    };
    unsigned(p, s, ContractType::UpdateSettingContract, &tc, 0)
}

/// `updateEnergyLimit({owner_address, contract_address, origin_energy_limit})` —
/// contract origin's per-call energy cap.
pub fn update_energy_limit(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::UpdateEnergyLimitContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        contract_address: parse_addr_field(p, "contract_address")?,
        origin_energy_limit: parse_i64_field(p, "origin_energy_limit", 0)?,
    };
    unsigned(p, s, ContractType::UpdateEnergyLimitContract, &tc, 0)
}

/// `clearAbi({owner_address, contract_address})` — wipe the contract's
/// on-chain ABI entry.
pub fn clear_abi(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::ClearAbiContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        contract_address: parse_addr_field(p, "contract_address")?,
    };
    unsigned(p, s, ContractType::ClearAbiContract, &tc, 0)
}

/// `exchangeCreate({owner_address, first_token_id, first_token_balance,
/// second_token_id, second_token_balance})` — create a Bancor exchange
/// between two TRC-10 / TRX pairs. TRX is encoded as token id `_` (0x5f).
pub fn exchange_create(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::ExchangeCreateContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        first_token_id: parse_bytes_field::<tron_proto::ExchangeCreateContract>(p, s, "first_token_id")?,
        first_token_balance: parse_i64_field(p, "first_token_balance", 0)?,
        second_token_id: parse_bytes_field::<tron_proto::ExchangeCreateContract>(p, s, "second_token_id")?,
        second_token_balance: parse_i64_field(p, "second_token_balance", 0)?,
    };
    unsigned(p, s, ContractType::ExchangeCreateContract, &tc, 0)
}

/// `exchangeInject({owner_address, exchange_id, token_id, quant})` —
/// inject liquidity into an existing exchange.
pub fn exchange_inject(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::ExchangeInjectContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        exchange_id: parse_i64_field(p, "exchange_id", 0)?,
        token_id: parse_bytes_field::<tron_proto::ExchangeInjectContract>(p, s, "token_id")?,
        quant: parse_i64_field(p, "quant", 0)?,
    };
    unsigned(p, s, ContractType::ExchangeInjectContract, &tc, 0)
}

/// `exchangeWithdraw({owner_address, exchange_id, token_id, quant})` —
/// withdraw liquidity.
pub fn exchange_withdraw(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::ExchangeWithdrawContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        exchange_id: parse_i64_field(p, "exchange_id", 0)?,
        token_id: parse_bytes_field::<tron_proto::ExchangeWithdrawContract>(p, s, "token_id")?,
        quant: parse_i64_field(p, "quant", 0)?,
    };
    unsigned(p, s, ContractType::ExchangeWithdrawContract, &tc, 0)
}

/// `exchangeTransaction({owner_address, exchange_id, token_id, quant,
/// expected})` — swap `quant` of `token_id` for the paired token via
/// the Bancor curve. `expected` is the slippage-protection minimum.
pub fn exchange_transaction(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::ExchangeTransactionContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        exchange_id: parse_i64_field(p, "exchange_id", 0)?,
        token_id: parse_bytes_field::<tron_proto::ExchangeTransactionContract>(p, s, "token_id")?,
        quant: parse_i64_field(p, "quant", 0)?,
        expected: parse_i64_field(p, "expected", 0)?,
    };
    unsigned(p, s, ContractType::ExchangeTransactionContract, &tc, 0)
}

/// `marketSellAsset({owner_address, sell_token_id, sell_token_quantity,
/// buy_token_id, buy_token_quantity})` — post a DEX limit order.
/// `buy_token_quantity` is the minimum to receive (slippage cap).
pub fn market_sell_asset(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::MarketSellAssetContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        sell_token_id: parse_bytes_field::<tron_proto::MarketSellAssetContract>(p, s, "sell_token_id")?,
        sell_token_quantity: parse_i64_field(p, "sell_token_quantity", 0)?,
        buy_token_id: parse_bytes_field::<tron_proto::MarketSellAssetContract>(p, s, "buy_token_id")?,
        buy_token_quantity: parse_i64_field(p, "buy_token_quantity", 0)?,
    };
    unsigned(p, s, ContractType::MarketSellAssetContract, &tc, 0)
}

/// `marketCancelOrder({owner_address, order_id})` — cancel a DEX
/// order by its opaque id bytes.
pub fn market_cancel_order(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let tc = tron_proto::MarketCancelOrderContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        order_id: parse_bytes_field::<tron_proto::MarketCancelOrderContract>(p, s, "order_id")?,
    };
    unsigned(p, s, ContractType::MarketCancelOrderContract, &tc, 0)
}

/// `freezeBalance({owner_address, frozen_balance, frozen_duration,
/// resource?, receiver_address?})` — deprecated v1 freeze; kept for
/// completeness against pre-fork chains.
pub fn freeze_balance(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let receiver = parse_addr_field(p, "receiver_address").unwrap_or_default();
    let tc = tron_proto::FreezeBalanceContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        frozen_balance: parse_i64_field(p, "frozen_balance", 0)?,
        frozen_duration: parse_i64_field(p, "frozen_duration", 0)?,
        resource: parse_resource_field(p, "resource", 0)?,
        receiver_address: receiver,
    };
    unsigned(p, s, ContractType::FreezeBalanceContract, &tc, 0)
}

/// `unfreezeBalance({owner_address, resource?, receiver_address?})` —
/// deprecated v1 unfreeze.
pub fn unfreeze_balance(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let receiver = parse_addr_field(p, "receiver_address").unwrap_or_default();
    let tc = tron_proto::UnfreezeBalanceContract {
        owner_address: parse_addr_field(p, "owner_address")?,
        resource: parse_resource_field(p, "resource", 0)?,
        receiver_address: receiver,
    };
    unsigned(p, s, ContractType::UnfreezeBalanceContract, &tc, 0)
}

/// `getRcm` — random 32-byte note-commitment randomness, sampled from
/// the Jubjub scalar field via rejection sampling.
pub fn get_rcm(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    for _ in 0..32 {
        let mut buf = [0u8; 32];
        fill_random(&mut buf)?;
        // Clear the high 5 bits — matches sapling-crypto's
        // `jubjub::Fr::random` rejection-sampling shortcut.
        buf[31] &= 0x07;
        let cand = jubjub::Fr::from_bytes(&buf);
        if cand.is_some().into() {
            return Ok(json!({ "value": hex_bytes(&buf) }));
        }
    }
    Err(RpcError::internal(
        "failed to sample rcm in 32 attempts (statistically impossible)",
    ))
}

// ---- Shielded helper utilities --------------------------------------------

/// Fill `buf` with cryptographically-secure random bytes via the OS
/// entropy source. Maps any failure to an internal RPC error.
fn fill_random(buf: &mut [u8]) -> Result<(), RpcError> {
    getrandom::getrandom(buf).map_err(|e| RpcError::internal(format!("CSPRNG: {e}")))
}

/// Pull `params[idx]` as a hex string and decode to exactly `expected`
/// bytes, raising `invalid_params` on length mismatch.
fn parse_hex_with_len(
    p: &Value,
    idx: usize,
    expected: usize,
    name: &str,
) -> Result<Vec<u8>, RpcError> {
    let s = p
        .get(idx)
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params(format!("missing {name}")))?;
    let bytes = parse_hex_bytes(s)?;
    if bytes.len() != expected {
        return Err(RpcError::invalid_params(format!(
            "{name} must be {expected} bytes (got {})",
            bytes.len()
        )));
    }
    Ok(bytes)
}

/// Parse a 32-byte little-endian Jubjub scalar, rejecting values
/// outside the scalar field.
fn parse_jubjub_scalar(bytes: &[u8], name: &str) -> Result<jubjub::Fr, RpcError> {
    let mut buf = [0u8; 32];
    buf.copy_from_slice(bytes);
    let candidate = jubjub::Fr::from_bytes(&buf);
    if candidate.is_some().into() {
        Ok(candidate.unwrap())
    } else {
        Err(RpcError::invalid_params(format!(
            "{name} not in Jubjub scalar field"
        )))
    }
}


// =============================================================================
// ABI decoding RPCs
// =============================================================================

/// `decodeContractData(contract_address, data)` — decode a call's
/// 4-byte selector + ABI-encoded arguments against the ABI stored at
/// `contract_address`. Returns the function name, selector, and a
/// typed parameter list.
///
/// Useful for tooling that wants to display "what function was called
/// with what arguments" given a raw calldata blob — e.g. a block
/// explorer rendering a `TriggerSmartContract` transaction's
/// `parameter.data` field, or an off-chain indexer enriching its log.
///
/// Returns `null` when the contract has no stored ABI, or
/// `{"error": ...}` when the calldata doesn't match any function in
/// the ABI.
///
/// JSON shape: see [`crate::abi::decoded_call_to_json`].
pub fn decode_contract_data(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let Some(abis) = &s.abis else {
        return Ok(Value::Null);
    };
    let obj = p
        .get(0)
        .and_then(|v| v.as_object())
        .ok_or_else(|| RpcError::invalid_params("missing decode object"))?;
    let addr_str = obj
        .get("contract_address")
        .or_else(|| obj.get("contractAddress"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing contract_address"))?;
    let addr = parse_eth_address(addr_str)?;
    let data_str = obj
        .get("data")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing data"))?;
    let data = parse_hex_bytes(data_str)?;

    let Ok(Some(abi)) = abis.get(&addr) else {
        return Ok(Value::Null);
    };
    match crate::abi::decode_function_input(&abi, &data) {
        Ok(call) => Ok(crate::abi::decoded_call_to_json(&call)),
        Err(e) => Ok(json!({ "error": format!("{e}") })),
    }
}

/// `decodeEventLog(contract_address, topics, data)` — decode an event
/// log emitted by `contract_address`. `topics` is an array of `0x`-
/// prefixed 32-byte hex strings (first is the event signature hash for
/// non-anonymous events); `data` is the ABI-encoded non-indexed param
/// blob.
///
/// Returns `null` when the contract has no stored ABI, or
/// `{"error": ...}` when no event in the ABI matches `topics[0]`.
pub fn decode_event_log(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let Some(abis) = &s.abis else {
        return Ok(Value::Null);
    };
    let obj = p
        .get(0)
        .and_then(|v| v.as_object())
        .ok_or_else(|| RpcError::invalid_params("missing decode object"))?;
    let addr_str = obj
        .get("contract_address")
        .or_else(|| obj.get("contractAddress"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| RpcError::invalid_params("missing contract_address"))?;
    let addr = parse_eth_address(addr_str)?;
    let topics_arr = obj
        .get("topics")
        .and_then(|v| v.as_array())
        .ok_or_else(|| RpcError::invalid_params("missing topics array"))?;
    let mut topics: Vec<[u8; 32]> = Vec::with_capacity(topics_arr.len());
    for (i, t) in topics_arr.iter().enumerate() {
        let s = t.as_str().ok_or_else(|| {
            RpcError::invalid_params(format!("topics[{i}] must be a hex string"))
        })?;
        let bytes = parse_hex_bytes(s)?;
        if bytes.len() != 32 {
            return Err(RpcError::invalid_params(format!(
                "topics[{i}] must be 32 bytes (got {})",
                bytes.len()
            )));
        }
        let mut b = [0u8; 32];
        b.copy_from_slice(&bytes);
        topics.push(b);
    }
    let data_str = obj.get("data").and_then(|v| v.as_str()).unwrap_or("0x");
    let data = parse_hex_bytes(data_str)?;

    let Ok(Some(abi)) = abis.get(&addr) else {
        return Ok(Value::Null);
    };
    match crate::abi::decode_event_log(&abi, &topics, &data) {
        Ok(ev) => Ok(crate::abi::decoded_event_to_json(&ev)),
        Err(e) => Ok(json!({ "error": format!("{e}") })),
    }
}

// =============================================================================
// eth_* methods that java-tron has beside the usual ones.
//
// Categorised by behaviour:
//
// * "real" — does meaningful work backed by chainbase state
// * "no-uncle" / "no-mining" — TRON has none of these concepts; the
//   shape matches what every Ethereum-compatibility shim on a TRON-
//   derived chain returns (empty / zero)
// * "needs node-managed keys" — eth_sendTransaction / eth_sign /
//   eth_signTransaction; java-tron returns MethodNotFound for these
//   because the node doesn't hold private keys. Same approach here.
// * "deprecated" — eth_getCompilers / eth_compile* / eth_submit*; same
//   MethodNotFound shape as java-tron.
// =============================================================================

/// `eth_getBlockReceipts(blockNumOrHashOrTag)` — every receipt in a block as
/// an array; `null` for a block the node has not, and for the genesis block,
/// whose transactions have none.
pub fn eth_get_block_receipts(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let found = match hash_param(p, 0) {
        Ok(hash) => {
            let id = tron_types::BlockId::from_raw(hash);
            match there(s.blocks.get_row(&id))? {
                Some(row) => {
                    let results = results_of(&id, &row, s)?;
                    Some((id, row, results))
                }
                None => None,
            }
        }
        Err(_) => kept_chain_block(block_param(p, 0, s)?, s)?,
    };
    let Some((block_id, row, results)) = found.filter(|(id, ..)| id.num() != 0) else {
        return Ok(Value::Null);
    };
    let infos = results.required(row.block.transactions.len())?;
    Ok(Value::Array(encode_receipts(&block_id, &row.block, &infos, None, s)))
}

/// `eth_getUncleByBlockHashAndIndex(hash, index)` — TRON has no
/// uncles. Always `null`. Matches java-tron's `BlockResult` getter
/// (which returns null for any uncle query).
pub fn eth_get_uncle_by_block_hash_and_index(
    _p: &Value,
    _s: &RpcState,
) -> Result<Value, RpcError> {
    Ok(Value::Null)
}

/// `eth_getUncleByBlockNumberAndIndex(num, index)` — TRON has no
/// uncles. Always `null`.
pub fn eth_get_uncle_by_block_number_and_index(
    _p: &Value,
    _s: &RpcState,
) -> Result<Value, RpcError> {
    Ok(Value::Null)
}

/// `eth_getUncleCountByBlockHash(hash)` — TRON has no uncles. `"0x0"`.
pub fn eth_get_uncle_count_by_block_hash(
    _p: &Value,
    _s: &RpcState,
) -> Result<Value, RpcError> {
    Ok(json!("0x0"))
}

/// `eth_getUncleCountByBlockNumber(num)` — TRON has no uncles. `"0x0"`.
pub fn eth_get_uncle_count_by_block_number(
    _p: &Value,
    _s: &RpcState,
) -> Result<Value, RpcError> {
    Ok(json!("0x0"))
}

/// `eth_getWork()` — java-tron gives the hash of the last block, and no work.
pub fn eth_get_work(_p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let head = head_number(s)?;
    let hash = there(s.block_index.get(head))?.map(|id| hex_bytes(id.as_bytes()));
    Ok(json!([hash, null, null]))
}

/// `parity_nextNonce(addr)` — TRON has no per-account nonce. Delegate
/// to `eth_getTransactionCount` which returns `"0x0"`.
pub fn parity_next_nonce(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    eth_get_transaction_count(p, s)
}

/// `buildTransaction(args)` — a transaction to be signed and sent (java
/// `TronJsonRpcImpl.buildTransaction`, `BuildArguments`): without `to` a new
/// contract, to a contract a call, else a transfer of a token or of TRX.
pub fn build_transaction(p: &Value, s: &RpcState) -> Result<Value, RpcError> {
    let args = CallArguments::of(p)?;
    let number = |name: &str| args.0.get(name).and_then(Value::as_i64).unwrap_or(0);
    let permission = i32::try_from(number("permissionId")).unwrap_or(0).max(0);
    let visible = args.0.get("visible").and_then(Value::as_bool).unwrap_or(false);
    let bad_request = || RpcError::invalid_request("invalid json request");

    let from = address_of(args.text("from")).map_err(|_| bad_request())?;
    let owner_address = from.as_bytes().to_vec();
    let data = args.data()?;
    // geth's words. A client may look for them.
    if let (Some(input), Some(data)) = (args.text("input"), args.text("data")) {
        if loose_hex(input) != loose_hex(data) {
            return Err(RpcError::invalid_params(
                "both \"data\" and \"input\" are set and not equal. \
                 Please use \"input\" to pass transaction call data",
            ));
        }
    }
    let fee_limit = || {
        let limit = args.quantity("gas")?.checked_mul(constant_call_energy_fee(s));
        limit.ok_or_else(|| RpcError::invalid_params("invalid gas: fee limit overflow"))
    };

    let to = match args.text("to") {
        None | Some("" | "0x") => {
            if data.is_empty() {
                return Err(bad_request());
            }
            let contract = tron_proto::CreateSmartContract {
                new_contract: Some(tron_proto::SmartContract {
                    origin_address: owner_address.clone(),
                    abi: Some(abi_from_json(args.text("abi").unwrap_or_default())?),
                    bytecode: data,
                    call_value: args.value()?,
                    consume_user_resource_percent: number("consumeUserResourcePercent"),
                    origin_energy_limit: number("originEnergyLimit"),
                    name: args.text("name").unwrap_or_default().as_bytes().to_vec(),
                    ..Default::default()
                }),
                owner_address,
                call_token_value: number("tokenValue"),
                token_id: number("tokenId"),
            };
            if !(0..=100).contains(&number("consumeUserResourcePercent")) {
                return Err(RpcError::invalid_request("percent must be >= 0 and <= 100"));
            }
            let wrapped = wrap_contract(ContractType::CreateSmartContract, &contract, permission);
            let tx = build_unsigned_tx(s, wrapped, fee_limit()?)?;
            return Ok(json!({ "transaction": java_transaction(&tx, false) }));
        }
        to => address_of(to)?,
    };

    let is_contract = s.contracts.as_ref().map_or(Ok(false), |store| store.contains(&to))?;
    if is_contract {
        let contract = tron_proto::TriggerSmartContract {
            owner_address,
            contract_address: to.as_bytes().to_vec(),
            data,
            call_token_value: number("tokenValue"),
            token_id: number("tokenId"),
            call_value: args.value()?,
        };
        let wrapped = wrap_contract(ContractType::TriggerSmartContract, &contract, permission);
        let tx = build_unsigned_tx(s, wrapped, fee_limit()?)?;
        // java-tron prints a call in another way, which leaves `visible` out.
        return Ok(json!({ "transaction": print_transaction(&tx, visible) }));
    }

    let no_trx = matches!(args.text("value"), None | Some("" | "0x0"));
    let wrapped = if number("tokenId") > 0 && number("tokenValue") > 0 && no_trx {
        let contract = tron_proto::TransferAssetContract {
            asset_name: number("tokenId").to_string().into_bytes(),
            owner_address,
            to_address: to.as_bytes().to_vec(),
            amount: number("tokenValue"),
        };
        tron_actuator::asset::validate_transfer_asset(&s.accounts, &s.dyn_props, &contract)
            .map_err(|e| RpcError::invalid_request(e.to_string()))?;
        wrap_contract(ContractType::TransferAssetContract, &contract, permission)
    } else {
        if args.text("value").unwrap_or_default().is_empty() {
            return Err(bad_request());
        }
        let contract = tron_proto::TransferContract {
            owner_address,
            to_address: to.as_bytes().to_vec(),
            amount: args.value()?,
        };
        tron_actuator::validate_transfer(&s.accounts, s.contracts.as_deref(), &s.dyn_props, &contract)
            .map_err(|e| RpcError::invalid_request(e.to_string()))?;
        wrap_contract(ContractType::TransferContract, &contract, permission)
    };
    let mut tx = build_unsigned_tx(s, wrapped, 0)?;
    let note = args.text("extraData").unwrap_or_default();
    if let Some(raw) = tx.raw_data.as_mut() {
        raw.data = if visible {
            note.as_bytes().to_vec()
        } else {
            loose_hex(note).ok_or_else(|| RpcError::server_error(NOT_HEX))?
        };
    }
    Ok(json!({ "transaction": java_transaction(&tx, visible) }))
}

/// An unsigned transaction as `/wallet` gives it (java `Util.printCreateTransaction`).
fn java_transaction(tx: &tron_proto::Transaction, visible: bool) -> Value {
    let mut built = print_transaction(tx, visible);
    built["visible"] = json!(visible);
    built
}

/// The ABI as a compiler gives it: a list of entries, empty text for none.
fn abi_from_json(text: &str) -> Result<tron_proto::smart_contract::Abi, RpcError> {
    if text.is_empty() {
        return Ok(Default::default());
    }
    serde_json::from_str::<Value>(text)
        .ok()
        .and_then(|entries| crate::java_json::read("protocol.SmartContract.ABI", &json!({ "entrys": entries }), false).ok())
        .and_then(|bytes| tron_proto::decode_lenient::<tron_proto::smart_contract::Abi>(&bytes[..]).ok())
        .ok_or_else(|| RpcError::invalid_params("invalid abi"))
}

/// Three "node-managed keys" methods that java-tron also doesn't
/// support (it explicitly returns MethodNotFound — the node never
/// holds private keys). Same here. Build the unsigned tx via
/// `buildTransaction` / `eth_call`-style builders and sign client-side.
pub fn eth_send_transaction(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Err(RpcError::method_not_found("eth_sendTransaction"))
}

pub fn eth_sign(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Err(RpcError::method_not_found("eth_sign"))
}

pub fn eth_sign_transaction(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Err(RpcError::method_not_found("eth_signTransaction"))
}

/// PoW-mining methods — TRON is DPoS, no mining. Match java-tron's
/// MethodNotFound responses.
pub fn eth_submit_work(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Err(RpcError::method_not_found("eth_submitWork"))
}

pub fn eth_submit_hashrate(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Err(RpcError::method_not_found("eth_submitHashrate"))
}

/// Compiler family — deprecated on every modern Ethereum client.
/// java-tron returns MethodNotFound; mirror that.
pub fn eth_get_compilers(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Err(RpcError::method_not_found("eth_getCompilers"))
}

pub fn eth_compile_solidity(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Err(RpcError::method_not_found("eth_compileSolidity"))
}

pub fn eth_compile_lll(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Err(RpcError::method_not_found("eth_compileLLL"))
}

pub fn eth_compile_serpent(_p: &Value, _s: &RpcState) -> Result<Value, RpcError> {
    Err(RpcError::method_not_found("eth_compileSerpent"))
}

#[cfg(test)]
mod account_encoding_tests {
    use super::*;
    use tron_proto::account::{AccountResource, FreezeV2};

    /// As `getAccount` answers it, after the votes for Stake 2.0.
    fn read(a: &tron_proto::Account, genesis_ms: i64) -> Value {
        let dp = tron_chainbase::DynamicPropertiesStore::new(std::sync::Arc::new(tron_chainbase::MemBackend::new()));
        dp.put_long(b"UNFREEZE_DELAY_DAYS", 14);
        dp.put_long(b"ALLOW_CANCEL_ALL_UNFREEZE_V2", 1);
        let mut a = a.clone();
        apply_get_account_transforms(&mut a, &dp, None, genesis_ms);
        print_account(&a, false)
    }

    #[test]
    fn pending_v2_unfreezes_preserve_resource_amount_and_deadline() {
        use tron_proto::account::UnFreezeV2;
        let mut a = tron_proto::Account::default();
        assert!(read(&a, 0).get("unfrozenV2").is_none());
        a.unfrozen_v2 = vec![
            UnFreezeV2 { r#type: 0, unfreeze_amount: 123, unfreeze_expire_time: 1_800_000_000_000 },
            UnFreezeV2 { r#type: 1, unfreeze_amount: 456, unfreeze_expire_time: 1_800_000_030_000 },
        ];
        assert_eq!(read(&a, 0)["unfrozenV2"], json!([
            {"unfreeze_amount": 123, "unfreeze_expire_time": 1_800_000_000_000_i64},
            {"type": "ENERGY", "unfreeze_amount": 456, "unfreeze_expire_time": 1_800_000_030_000_i64}
        ]));
    }

    #[test]
    fn account_json_matches_java_tron_shape() {
        let a = tron_proto::Account {
            address: vec![0x41; 21],
            balance: 1_000,
            create_time: 1_606_989_672_000_i64,
            net_usage: 250,
            is_witness: true,
            net_window_size: 28_800_000,
            net_window_optimized: true,
            account_name: b"Ant Investment Group".to_vec(),
            frozen_v2: vec![FreezeV2 { r#type: 1, amount: 5_000 }],
            account_resource: Some(AccountResource {
                energy_usage: 999,
                energy_window_size: 28_800_000,
                energy_window_optimized: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        let v = read(&a, 0);
        let o = v.as_object().unwrap();

        // java-tron proto field names (snake_case), NOT eth camelCase.
        assert_eq!(o.get("create_time"), Some(&json!(1_606_989_672_000_i64)));
        assert_eq!(o.get("net_usage"), Some(&json!(250)));
        assert_eq!(o.get("is_witness"), Some(&json!(true)));
        assert_eq!(o.get("net_window_size"), Some(&json!(28_800_000)));
        assert!(o.get("createTime").is_none(), "no eth-style camelCase keys");
        assert!(o.get("netUsage").is_none());
        assert!(o.get("votesCount").is_none());
        // account_name rendered as HEX bytes (java's proto3 JsonFormat with
        // the default visible=false; the readable-text form is produced by
        // the HTTP layer's visible=true rewrite).
        assert_eq!(
            o.get("account_name"),
            Some(&json!(hex::encode("Ant Investment Group")))
        );
        // frozenV2 is normalized to all 3 ResourceCodes in canonical order
        // (java-tron's Wallet.sortFrozenV2List), padding absent ones with 0:
        // BANDWIDTH:0 → {}, ENERGY:5000, TRON_POWER:0 → {"type":"TRON_POWER"}.
        assert_eq!(
            o["frozenV2"],
            json!([{}, { "type": "ENERGY", "amount": 5_000 }, { "type": "TRON_POWER" }])
        );
        // Nested account_resource block, snake_case fields.
        assert_eq!(o["account_resource"]["energy_usage"], json!(999));
        assert_eq!(o["account_resource"]["energy_window_size"], json!(28_800_000));
        assert_eq!(o["account_resource"]["energy_window_optimized"], json!(true));
        // Default-valued fields omitted (proto3 omission, like java).
        assert!(o.get("allowance").is_none());
        assert!(o.get("frozen").is_none());
    }

    #[test]
    fn frozen_v2_is_padded_to_all_three_resources() {
        // java-tron's Wallet.getAccount always returns all 3 ResourceCodes
        // (zero-padded, canonical order), even for accounts that never froze.
        // Empty stored list → [BANDWIDTH:0, ENERGY:0, TRON_POWER:0].
        let empty = tron_proto::Account { address: vec![0x41; 21], ..Default::default() };
        assert_eq!(
            read(&empty, 0)["frozenV2"],
            json!([{}, { "type": "ENERGY" }, { "type": "TRON_POWER" }])
        );

        // A single non-zero bandwidth freeze keeps its amount and pads the rest.
        let bw = tron_proto::Account {
            address: vec![0x41; 21],
            frozen_v2: vec![FreezeV2 { r#type: 0, amount: 1_000_000 }],
            ..Default::default()
        };
        assert_eq!(
            read(&bw, 0)["frozenV2"],
            json!([{ "amount": 1_000_000 }, { "type": "ENERGY" }, { "type": "TRON_POWER" }])
        );
    }

    #[test]
    fn latest_consume_times_are_converted_from_slot_to_ms() {
        // We store latest_consume_time(_for_energy) / latest_consume_free_time
        // as slots (matching java's internal getHeadSlot()), but java-tron's
        // Wallet.getAccount emits them in ms: genesis + 3000 * slot.
        let a = tron_proto::Account {
            address: vec![0x41; 21],
            latest_consume_time: 591_849_058,
            latest_consume_free_time: 561_158_347,
            account_resource: Some(AccountResource {
                latest_consume_time_for_energy: 592_316_558,
                ..Default::default()
            }),
            ..Default::default()
        };

        // Mainnet genesis = 0 → value is exactly slot * 3000.
        let o = read(&a, 0);
        assert_eq!(o["latest_consume_time"], json!(1_775_547_174_000_i64));
        assert_eq!(o["latest_consume_free_time"], json!(1_683_475_041_000_i64));
        assert_eq!(
            o["account_resource"]["latest_consume_time_for_energy"],
            json!(1_776_949_674_000_i64)
        );

        // Non-zero genesis offsets the result: genesis + 3000 * slot.
        let o2 = read(&a, 1_000);
        assert_eq!(o2["latest_consume_time"], json!(1_775_547_174_000_i64 + 1_000));
    }

    #[test]
    fn merge_account_assets_imports_store_balances_when_optimized() {
        use std::sync::Arc;
        use tron_chainbase::{AccountAssetStore, KvBackend, MemBackend};
        let backend: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let store = AccountAssetStore::new(backend);
        let mut a = [0u8; 21];
        a[0] = 0x41;
        a[1..].fill(0xaa);
        let owner = tron_crypto::address::Address::from_raw(a);
        store.put(&owner, b"1000001", 100).unwrap();
        store.put(&owner, b"1000002", 200).unwrap();

        // Optimized account, empty inline asset_v2 → store balances merge in.
        let mut acct = tron_proto::Account {
            address: a.to_vec(),
            asset_optimized: true,
            ..Default::default()
        };
        store.import_all_asset(&mut acct);
        assert_eq!(acct.asset_v2.get("1000001"), Some(&100));
        assert_eq!(acct.asset_v2.get("1000002"), Some(&200));
        assert_eq!(acct.asset_v2.len(), 2);

        // Non-optimized account → no merge (balances already inline).
        let mut plain = tron_proto::Account {
            address: a.to_vec(),
            asset_optimized: false,
            ..Default::default()
        };
        store.import_all_asset(&mut plain);
        assert!(plain.asset_v2.is_empty());
    }

    #[test]
    fn materialized_asset_net_usage_pads_one_zero_entry_per_asset() {
        // java materializes a free_asset_net_usageV2 entry per held asset,
        // decayed to 0 when the asset was never used for free bandwidth.
        let mut acct = tron_proto::Account::default();
        acct.asset_v2.insert("1000001".into(), 100);
        acct.asset_v2.insert("1000002".into(), 200);
        let m = materialized_asset_net_usage(&acct, 1_000_000);
        assert_eq!(m.len(), 2);
        assert_eq!(m.get("1000001"), Some(&0));
        assert_eq!(m.get("1000002"), Some(&0));
    }
}

#[cfg(test)]
mod eth_call_tests {
    use super::*;

    fn call_obj() -> Value {
        json!([{
            "to": "0x412e988a386a799f506693793c6a5af6b54dfaabfb",
        }])
    }

    #[test]
    fn no_gas_field_defaults_below_cap() {
        let req = parse_eth_call_request(&call_obj(), 50_000_000).unwrap();
        // Default gas = (cap - 1M).min(15M) → 15M here.
        assert_eq!(req.gas, 15_000_000);
    }

    #[test]
    fn caller_gas_within_cap_is_passed_through() {
        let mut o = call_obj();
        o[0]["gas"] = json!("0x1c9c380"); // 30_000_000
        let req = parse_eth_call_request(&o, 50_000_000).unwrap();
        assert_eq!(req.gas, 30_000_000);
    }

    #[test]
    fn caller_gas_above_cap_is_clamped() {
        let mut o = call_obj();
        o[0]["gas"] = json!("0x5f5e1000"); // 1_600_000_000
        let req = parse_eth_call_request(&o, 50_000_000).unwrap();
        assert_eq!(req.gas, 50_000_000, "clamped to cap");
    }

    #[test]
    fn lower_cap_works_for_throttled_public_nodes() {
        let mut o = call_obj();
        o[0]["gas"] = json!("0x989680"); // 10_000_000
        // Operator configured a 5M cap; caller's 10M gets clamped.
        let req = parse_eth_call_request(&o, 5_000_000).unwrap();
        assert_eq!(req.gas, 5_000_000);
    }

    #[test]
    fn energy_breakdown_aggregates_by_opcode_and_flags_halt() {
        use tron_tvm::tracer::StructLog;
        let mk = |op: &str, cost: u64, err: Option<&str>| StructLog {
            pc: 0,
            op: 0,
            op_name: op.to_string(),
            gas: 0,
            gas_cost: cost,
            depth: 0,
            stack: vec![],
            error: err.map(|e| e.to_string()),
        };
        let logs = vec![
            mk("SSTORE", 20000, None),
            mk("SSTORE", 5000, None),
            mk("PUSH1", 3, None),
            mk("EXTCODESIZE", 0, Some("OutOfGas(Basic)")),
        ];
        let v = energy_breakdown_json(&logs, &[]);
        assert_eq!(v["ops_executed"], 4);
        // 4 log entries but 3 distinct opcodes (SSTORE appears twice).
        assert_eq!(v["total_unique_opcodes"], 3);
        // SSTORE (25000 across 2 ops) ranks first; PUSH1 is far down.
        assert_eq!(v["by_opcode"][0]["op"], "SSTORE");
        assert_eq!(v["by_opcode"][0]["energy"], 25000);
        assert_eq!(v["by_opcode"][0]["count"], 2);
        // The halting op + reason are surfaced (the "why it would OOG").
        assert_eq!(v["halt"]["op"], "EXTCODESIZE");
        assert_eq!(v["halt"]["reason"], "OutOfGas(Basic)");
    }
}

#[cfg(test)]
mod constant_call_tests {
    use super::*;

    fn trigger_obj() -> Value {
        json!([{
            "to": "0x412e988a386a799f506693793c6a5af6b54dfaabfb",
        }])
    }

    // ---- F1: constant-call energy ceiling -------------------------------

    #[test]
    fn constant_call_defaults_to_max_energy_for_constant() {
        // No gas/feeLimit → java budgets the full maxEnergyLimitForConstant.
        let req = parse_constant_call_request(&trigger_obj(), 100_000_000, 100).unwrap();
        assert_eq!(req.gas, 100_000_000);
    }

    #[test]
    fn constant_call_fee_limit_caps_below_max() {
        // feeLimit = 1_000_000_000 sun / energyFee 100 = 10_000_000 energy,
        // which is below the 100M ceiling → budget = 10M.
        let mut o = trigger_obj();
        o[0]["fee_limit"] = json!(1_000_000_000_i64);
        let req = parse_constant_call_request(&o, 100_000_000, 100).unwrap();
        assert_eq!(req.gas, 10_000_000);
    }

    #[test]
    fn constant_call_fee_limit_clamped_to_ceiling() {
        // feeLimit / energyFee = 200M, above the 100M ceiling → clamp to 100M.
        let mut o = trigger_obj();
        o[0]["fee_limit"] = json!(20_000_000_000_i64);
        let req = parse_constant_call_request(&o, 100_000_000, 100).unwrap();
        assert_eq!(req.gas, 100_000_000);
    }

    #[test]
    fn constant_call_explicit_gas_capped_to_ceiling() {
        let mut o = trigger_obj();
        o[0]["gas"] = json!("0xf4240"); // 1_000_000
        let req = parse_constant_call_request(&o, 100_000_000, 100).unwrap();
        assert_eq!(req.gas, 1_000_000);
        // Above the ceiling → clamped.
        o[0]["gas"] = json!("0x77359400"); // 2_000_000_000
        let req = parse_constant_call_request(&o, 100_000_000, 100).unwrap();
        assert_eq!(req.gas, 100_000_000);
    }

    // ---- F6: reject negative callValue on the constant-call path --------

    #[test]
    fn constant_call_rejects_negative_call_value() {
        let mut o = trigger_obj();
        o[0]["call_value"] = json!(-1_i64);
        let err = parse_constant_call_request(&o, 100_000_000, 100).unwrap_err();
        assert!(err.message.contains("callValue must be >= 0"));
    }

    // ---- F2: estimateEnergy binary search -------------------------------

    // A synthetic cost model: the call SUCCEEDS iff the energy budget is
    // >= `threshold`. The search must converge `ceil(high / energyFee)` to
    // the smallest energy that still succeeds, within TRX_PRECISION.
    fn run_search(threshold: u64, energy_fee: i64) -> Option<i64> {
        let max_fee_limit = 15_000_000_000;
        let max_energy = 100_000_000u64;
        estimate_energy_search(energy_fee, max_fee_limit, 3, |fee_limit| {
            let budget = ((fee_limit / energy_fee.max(1)) as u64).min(max_energy);
            if budget >= threshold {
                // The single-run energy_used is the threshold itself.
                EstimateProbe::Success {
                    energy_used: threshold,
                }
            } else {
                EstimateProbe::Failed
            }
        })
        .unwrap()
    }

    #[test]
    fn estimate_search_converges_near_threshold() {
        let energy_fee = 100;
        let threshold = 4_062; // mirrors the real USDT balanceOf energy_used.
        let result = run_search(threshold, energy_fee).expect("should succeed");
        // Within TRX_PRECISION/energyFee energy of the true threshold.
        let slack = TRX_PRECISION / energy_fee;
        assert!(
            result >= threshold as i64 && result <= threshold as i64 + slack,
            "result {result} not within [{threshold}, {}]",
            threshold as i64 + slack
        );
    }

    #[test]
    fn estimate_search_returns_none_when_always_failing() {
        // threshold above what maxFeeLimit can buy (100M ceiling) → never
        // succeeds → first probe FAILS → None.
        let result = run_search(200_000_000, 100);
        assert_eq!(result, None);
    }

    #[test]
    fn estimate_search_low_threshold_floors_to_one_trx_resolution() {
        // A trivially-cheap call still can't converge below TRX_PRECISION
        // of feeLimit; with energyFee 100 the floor is ~10_000 energy.
        let result = run_search(1, 100).expect("should succeed");
        assert!(result >= 1);
        assert!(result <= TRX_PRECISION / 100 + 1);
    }

    #[test]
    fn estimate_search_aborts_on_preflight() {
        let err = estimate_energy_search(100, 15_000_000_000, 3, |_fee| EstimateProbe::Abort {
            message: "no contract".to_string(),
        })
        .unwrap_err();
        assert!(err.message.contains("no contract"));
    }

    #[test]
    fn estimate_search_exhausts_retry_on_persistent_timeout() {
        let mut calls = 0u32;
        let err = estimate_energy_search(100, 15_000_000_000, 2, |_fee| {
            calls += 1;
            EstimateProbe::Timeout
        })
        .unwrap_err();
        assert!(err.message.contains("timed out"));
        // max_retry=2 → 3 attempts (initial + 2 retries) before giving up.
        assert_eq!(calls, 3);
    }

    // ---- #3 / #8: delegated-resource non-empty filter -------------------

    #[test]
    fn delegated_resource_non_empty_predicate() {
        let empty = tron_proto::DelegatedResource::default();
        assert!(!delegated_resource_non_empty(&empty));
        let with_frozen = tron_proto::DelegatedResource {
            frozen_balance_for_bandwidth: 1,
            ..Default::default()
        };
        assert!(delegated_resource_non_empty(&with_frozen));
        let with_expire = tron_proto::DelegatedResource {
            expire_time_for_energy: 123,
            ..Default::default()
        };
        assert!(delegated_resource_non_empty(&with_expire));
    }
}

#[cfg(test)]
mod eth_encoding_tests {
    use super::*;

    #[test]
    fn revert_error_carries_data_and_decodes_error_string() {
        // Solidity revert("boom") -> Error(string): selector + offset + len + bytes.
        let mut data = vec![0x08, 0xc3, 0x79, 0xa0];
        data.extend_from_slice(&[0u8; 31]);
        data.push(0x20); // ABI head: string offset = 0x20
        data.extend_from_slice(&[0u8; 31]);
        data.push(0x04); // string length = 4
        data.extend_from_slice(b"boom");
        data.extend_from_slice(&[0u8; 28]); // pad to a full 32-byte word

        let err = RpcError::revert(&data);
        assert_eq!(err.code, 3);
        assert_eq!(err.message, "REVERT opcode executed: boom", "Error(string) reason decoded");
        assert_eq!(err.data, Some(format!("0x{}", hex::encode(&data))), "raw revert data in `data`");
        assert_eq!(err.to_error_object()["data"], json!(format!("0x{}", hex::encode(&data))));

        // Empty / non-Error(string) revert: code 3, generic message, data "0x".
        let bare = RpcError::revert(&[]);
        assert_eq!(bare.message, "REVERT opcode executed");
        assert_eq!(bare.data.as_deref(), Some("0x"));
        // Truncated Error(string) (selector only) must NOT decode.
        assert_eq!(RpcError::revert(&[0x08, 0xc3, 0x79, 0xa0]).message, "REVERT opcode executed");

        // A plain constructor error omits the `data` member entirely.
        assert!(RpcError::invalid_params("x").to_error_object().get("data").is_none());
    }

    fn log(address: Vec<u8>, topics: Vec<Vec<u8>>, data: Vec<u8>) -> tron_proto::transaction_info::Log {
        tron_proto::transaction_info::Log { address, topics, data }
    }

    #[test]
    fn log_address_filter_matches_stored_20_byte_address() {
        // `eth_getLogs` stores log addresses as bare 20-byte EVM form;
        // `parse_eth_address` yields the 21-byte 0x41-prefixed TRON form, so
        // the filter must strip the prefix byte before comparing — otherwise
        // 21-vs-20 never matches and the address filter returns nothing.
        let stored: Vec<u8> = vec![0x99u8; 20];
        let filter_str = format!("0x{}", "99".repeat(20));
        let parsed = parse_eth_address(&filter_str).unwrap();
        let filter_key = parsed.as_bytes()[1..].to_vec();
        assert_eq!(filter_key, stored);
        // The full 21-byte form (the pre-fix bug) would NOT match.
        assert_ne!(parsed.as_bytes().to_vec(), stored);
    }

    #[test]
    fn json_hex_address_strips_41_prefix_and_nulls_empty() {
        // 21-byte 0x41-prefixed TRON address renders as its bare 20-byte body.
        let mut tron = vec![0x41u8];
        tron.extend_from_slice(&[0xabu8; 20]);
        assert_eq!(
            json_hex_address(&tron),
            Value::String(format!("0x{}", "ab".repeat(20)))
        );
        // Already 20-byte (no prefix) passes through unchanged.
        assert_eq!(
            json_hex_address(&[0xcd; 20]),
            Value::String(format!("0x{}", "cd".repeat(20)))
        );
        // Empty -> JSON null (java toJsonHexAddress).
        assert_eq!(json_hex_address(&[]), Value::Null);
    }

    #[test]
    fn receipt_status_uses_contract_result_not_info_result() {
        // ResourceReceipt.result is the contractResult enum: DEFAULT(0) and
        // SUCCESS(1) are success ("0x1"); REVERT(2)+ are failure ("0x0").
        // TransactionInfo.result (code enum) would flip these.
        let tx_id = [0u8; 32];
        let mk = |result: i32| {
            let info = tron_proto::TransactionInfo {
                block_number: 5,
                receipt: Some(tron_proto::ResourceReceipt {
                    energy_usage_total: 100,
                    result,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let v = encode_receipt_for_rpc(ReceiptContext {
                tx_id: &tx_id,
                info: &info,
                creates_contract: false,
                block_id: None,
                tx_index: 0,
                cumulative_gas: 0,
                cumulative_log_count: 0,
                from: Value::Null,
                to: Value::Null,
                energy_fee: 210,
            });
            v["status"].as_str().unwrap().to_string()
        };
        assert_eq!(mk(0), "0x1"); // DEFAULT
        assert_eq!(mk(1), "0x1"); // SUCCESS
        assert_eq!(mk(2), "0x0"); // REVERT
        assert_eq!(mk(10), "0x0"); // OUT_OF_ENERGY
    }

    #[test]
    fn receipt_cumulative_gas_and_log_index_and_fee() {
        let tx_id = [7u8; 32];
        let info = tron_proto::TransactionInfo {
            block_number: 9,
            receipt: Some(tron_proto::ResourceReceipt {
                energy_usage_total: 40,
                result: 1,
                ..Default::default()
            }),
            log: vec![
                log(vec![1u8; 20], vec![vec![2u8; 32]], vec![3u8; 4]),
                log(vec![4u8; 20], vec![], vec![]),
            ],
            ..Default::default()
        };
        let v = encode_receipt_for_rpc(ReceiptContext {
            tx_id: &tx_id,
            info: &info,
            creates_contract: false,
            block_id: None,
            tx_index: 3,
            cumulative_gas: 1000, // gas of preceding txs
            cumulative_log_count: 5, // logs of preceding txs
            from: Value::Null,
            to: Value::Null,
            energy_fee: 280,
        });
        // cumulativeGasUsed includes this tx's own usage (1000 + 40 = 1040).
        assert_eq!(v["cumulativeGasUsed"], json!("0x410"));
        assert_eq!(v["gasUsed"], json!("0x28"));
        assert_eq!(v["effectiveGasPrice"], json!("0x118")); // 280
        assert_eq!(v["transactionIndex"], json!("0x3"));
        let logs = v["logs"].as_array().unwrap();
        // logIndex is block-cumulative: 5 + 0, 5 + 1.
        assert_eq!(logs[0]["logIndex"], json!("0x5"));
        assert_eq!(logs[1]["logIndex"], json!("0x6"));
        assert_eq!(logs[0]["transactionIndex"], json!("0x3"));
    }

    #[test]
    fn eth_tx_signature_splits_r_s_v() {
        let mut sig = vec![0u8; 65];
        sig[0..32].copy_from_slice(&[0xaa; 32]); // r
        sig[32..64].copy_from_slice(&[0xbb; 32]); // s
        sig[64] = 0x1c; // v
        let tx = tron_proto::Transaction { signature: vec![sig], ..Default::default() };
        let (v, r, s) = eth_tx_signature(&tx);
        assert_eq!(r, Value::String(format!("0x{}", "aa".repeat(32))));
        assert_eq!(s, Value::String(format!("0x{}", "bb".repeat(32))));
        assert_eq!(v, json!("0x1c"));
        for (stored, told) in [(0, "0x1b"), (1, "0x1c"), (27, "0x1b"), (200, "0xe3")] {
            let sig = [vec![0; 64], vec![stored]].concat();
            let tx = tron_proto::Transaction { signature: vec![sig], ..Default::default() };
            assert_eq!(eth_tx_signature(&tx).0, json!(told));
        }
    }

    #[test]
    fn eth_tx_unsigned_yields_zero_rsv() {
        let tx = tron_proto::Transaction::default();
        let (v, r, s) = eth_tx_signature(&tx);
        assert_eq!(v, Value::String("0x00".to_string()));
        assert_eq!(r, Value::String(format!("0x{}", "00".repeat(32))));
        assert_eq!(s, Value::String(format!("0x{}", "00".repeat(32))));
    }

    #[test]
    fn eth_tx_input_only_for_trigger_smart_contract() {
        use prost::Message as _;
        // TriggerSmartContract carries data -> surfaced as input.
        let trigger = tron_proto::TriggerSmartContract {
            owner_address: vec![0x41; 21],
            contract_address: vec![0x41; 21],
            data: vec![0xde, 0xad, 0xbe, 0xef],
            ..Default::default()
        };
        let any = prost_types::Any {
            type_url: String::new(),
            value: trigger.encode_to_vec(),
        };
        let contract = tron_proto::transaction::Contract {
            r#type: tron_proto::transaction::contract::ContractType::TriggerSmartContract as i32,
            parameter: Some(any),
            ..Default::default()
        };
        let tx = tron_proto::Transaction {
            raw_data: Some(tron_proto::transaction::Raw {
                contract: vec![contract],
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(eth_tx_input(&tx), "0xdeadbeef");

        // A non-trigger tx yields "0x".
        let transfer = tron_proto::TransferContract {
            owner_address: vec![0x41; 21],
            to_address: vec![0x41; 21],
            amount: 5,
        };
        let any2 = prost_types::Any {
            type_url: String::new(),
            value: transfer.encode_to_vec(),
        };
        let tx2 = tron_proto::Transaction {
            raw_data: Some(tron_proto::transaction::Raw {
                contract: vec![tron_proto::transaction::Contract {
                    r#type: tron_proto::transaction::contract::ContractType::TransferContract as i32,
                    parameter: Some(any2),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(eth_tx_input(&tx2), "0x");
    }

    #[test]
    fn eth_tx_standalone_has_empty_block_fields() {
        // ctx=None mirrors java's TransactionResult(tx, wallet) form.
        let tx = tron_proto::Transaction::default();
        let mem = || std::sync::Arc::new(tron_chainbase::MemBackend::new());
        let s = RpcState::new(mem(), mem(), mem(), mem(), mem(), 1);
        let v = encode_eth_tx(&[9u8; 32], &tx, None, None, &s);
        assert_eq!(v["blockHash"], json!("0x"));
        assert_eq!(v["blockNumber"], json!("0x"));
        assert_eq!(v["transactionIndex"], json!("0x"));
        assert_eq!(v["gas"], json!("0x0"));
        assert_eq!(v["gasPrice"], json!("0x"));
        assert_eq!(v["type"], json!("0x0"));
        assert_eq!(v["nonce"], json!("0x0"));
    }

    #[test]
    fn parse_eth_address_accepts_tron_and_eth_forms() {
        // Every form a caller might send resolves to the same 21-byte address.
        let want = parse_eth_address("0x4e52313edd8bf9e3a067f4f188e5f06493f4785d").unwrap();
        assert_eq!(
            parse_eth_address("414e52313edd8bf9e3a067f4f188e5f06493f4785d").unwrap(),
            want,
            "bare TRON hex (41-prefixed)"
        );
        assert_eq!(
            parse_eth_address("TH7LAr74GTajgnYTbWz1j3qdvzfdhFDNV5").unwrap(),
            want,
            "base58check (T…)"
        );
        assert_eq!(
            parse_eth_address("0x414e52313edd8bf9e3a067f4f188e5f06493f4785d").unwrap(),
            want,
            "0x with full 21-byte body"
        );
    }

    #[test]
    fn parse_resource_field_accepts_enum_name_or_int() {
        let f = |v: serde_json::Value| {
            parse_resource_field(&json!([{ "resource": v }]), "resource", 0).unwrap()
        };
        assert_eq!(f(json!("BANDWIDTH")), 0);
        assert_eq!(f(json!("ENERGY")), 1);
        assert_eq!(f(json!("energy")), 1, "case-insensitive");
        assert_eq!(f(json!("TRON_POWER")), 2);
        assert_eq!(f(json!(1)), 1, "int still works");
        assert_eq!(
            parse_resource_field(&json!([{}]), "resource", 0).unwrap(),
            0,
            "absent → default"
        );
    }
}


#[cfg(test)]
mod tronweb_broadcast_tests {
    use super::*;
    #[test]
    fn signed_envelope_keeps_raw_wire_and_all_signatures() {
        let raw = tron_proto::transaction::Raw { timestamp: 123, expiration: 456, fee_limit: 789, ..Default::default() };
        let bytes = raw.encode_to_vec();
        let sig = vec![7u8;65];
        let mut envelope = json!({"raw_data_hex":hex::encode(&bytes),
          "txID":hex::encode(tron_crypto::hash::sha256(&bytes)),
          "signature":[hex::encode(&sig),format!("0x{}",hex::encode(&sig))]});
        let wire=broadcast_wire(&envelope).unwrap();
        let tx=tron_proto::Transaction::decode(wire.as_slice()).unwrap();
        assert_eq!(tx.raw_data.unwrap(),raw);assert_eq!(tx.signature,vec![sig.clone(),sig]);
        envelope["txID"]=json!("00".repeat(32));
        assert!(broadcast_wire(&envelope).is_err());
        // Without signatures it is a transaction still: the pool judges it.
        envelope.as_object_mut().unwrap().remove("txID");envelope["signature"]=json!([]);
        let unsigned=tron_proto::Transaction::decode(broadcast_wire(&envelope).unwrap().as_slice()).unwrap();
        assert!(unsigned.raw_data.is_some()&&unsigned.signature.is_empty());
    }
}


#[cfg(test)]
mod signed_broadcast_parser_regression {
    use super::*;

    fn fixture() -> (tron_proto::transaction::Raw, Value) {
        let contract = crate::builder::wrap_contract(
            tron_proto::transaction::contract::ContractType::TransferContract,
            &tron_proto::TransferContract {
                owner_address: vec![0x41; 21],
                to_address: vec![0x42; 21],
                amount: 1,
            },
            0,
        );
        let raw = tron_proto::transaction::Raw {
            ref_block_bytes: vec![0, 1],
            ref_block_hash: vec![0; 8],
            expiration: 60001,
            timestamp: 1,
            contract: vec![contract],
            data: b"memo".to_vec(),
            ..Default::default()
        };
        let encoded = raw.encode_to_vec();
        let envelope = json!({
            "raw_data_hex":hex::encode(&encoded),
            "txID":hex::encode(tron_crypto::hash::sha256(&encoded)),
            "signature":[hex::encode([0x11;65])]
        });
        (raw, envelope)
    }

    #[test]
    fn signed_broadcast_preserves_exact_raw_and_signatures() {
        let (raw, envelope) = fixture();
        let wire = broadcast_wire(&envelope).unwrap();
        let parsed = tron_proto::Transaction::decode(wire.as_slice()).unwrap();
        assert_eq!(
            parsed.raw_data.as_ref().unwrap().encode_to_vec(),
            raw.encode_to_vec()
        );
        assert_eq!(parsed.signature, vec![vec![0x11; 65]]);
        // Their length is the pool's to judge.
        for length in [0, 64, 68, 69] {
            let mut changed = envelope.clone();
            changed["signature"] = json!([hex::encode(vec![0x11; length])]);
            let wire = broadcast_wire(&changed).unwrap();
            let parsed = tron_proto::Transaction::decode(wire.as_slice()).unwrap();
            assert_eq!(parsed.signature, vec![vec![0x11; length]]);
        }
    }

    #[test]
    fn signed_broadcast_still_rejects_mismatch_noncanonical_raw_and_bad_signatures() {
        let (_, envelope) = fixture();
        let mut changed = envelope.clone();
        changed["txID"] = json!("00".repeat(32));
        assert!(broadcast_wire(&changed).is_err());
        let mut changed = envelope.clone();
        let mut raw = hex::decode(changed["raw_data_hex"].as_str().unwrap()).unwrap();
        raw.extend_from_slice(&[0xf8, 0x07, 0x01]); // Unknown raw field is noncanonical for broadcast.
        changed["raw_data_hex"] = json!(hex::encode(&raw));
        changed["txID"] = json!(hex::encode(tron_crypto::hash::sha256(&raw)));
        assert!(broadcast_wire(&changed).is_err());
        for signatures in [
            json!("00".repeat(65)),
            json!([7]),
            json!(["zz".repeat(65)]),
        ] {
            let mut changed = envelope.clone();
            changed["signature"] = signatures;
            assert!(broadcast_wire(&changed).is_err());
        }
    }
}

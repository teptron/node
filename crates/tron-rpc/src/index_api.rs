//! TronGrid-compatible `/v1` address-history endpoints, served from
//! the embedded index (`tron-index`).
//!
//! ```text
//! GET /v1/accounts/{address}/transactions            — native + contract calls
//! GET /v1/accounts/{address}/transactions/trc20      — TRC20 transfers
//! GET /v1/accounts/{address}/transactions/trc721     — not in TronGrid
//! GET /v1/accounts/{address}/transactions/internal   — not in TronGrid
//! GET /v1/contracts/{address}/events                  — event search (scope = "all")
//! ```
//!
//! Same query params as TronGrid (`limit`, `fingerprint`,
//! `only_from`/`only_to`, `only_confirmed`/`only_unconfirmed`,
//! `contract_address`, `min_timestamp`/`max_timestamp`, `order_by`),
//! so existing TronWeb / TronGrid client code is a drop-in. The
//! endpoints serve **whatever is indexed so far** while a backfill is
//! still running; every response carries a `meta.backfill` object
//! (`complete` + `indexed_from`) so clients can see history filling
//! in. `/transactions/internal` has no TronGrid equivalent — it is
//! an addition of this node following the same conventions.

use std::collections::HashMap;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};

use crate::methods::{block_of_id, results_of_id, Results, BRANCH_READS};
use crate::state::RpcState;
use tron_index::{IndexReader, PageQuery, TokenMeta};

/// TronGrid caps `limit` at 200 (default 20); mirror it.
const DEFAULT_LIMIT: usize = 20;
const MAX_LIMIT: usize = 200;

/// The route's work, taken up like that of every answer (see [`crate::blocking`]).
macro_rules! answered {
    ($handler:ident($($part:ident),+)) => {
        |$($part),+| crate::blocking::run_blocking(move || $handler($($part),+))
    };
}

/// Routes for the `/v1` history surface. Mounted unconditionally; the
/// handlers answer with a clear error when no index is attached.
pub fn router() -> Router<RpcState> {
    Router::new()
        .route("/v1/accounts/:address/transactions", get(answered!(account_transactions(state, address, query))))
        .route("/v1/accounts/:address/transactions/trc20", get(answered!(account_trc20(state, address, query))))
        .route("/v1/accounts/:address/transactions/trc721", get(answered!(account_trc721(state, address, query))))
        .route("/v1/accounts/:address/transactions/internal", get(answered!(account_internal(state, address, query))))
        .route("/v1/contracts/:address/events", get(answered!(contract_events(state, address, query))))
}

fn err_response(code: StatusCode, msg: impl Into<String>) -> (StatusCode, Json<Value>) {
    (code, Json(json!({ "success": false, "error": msg.into(), "data": [] })))
}

/// Record an internal fault server-side and answer the client with a stable,
/// generic 500 body. An inner error's `Display` text can carry store
/// internals or filesystem paths, so it is logged via `tracing` for the
/// operator and never surfaced to the caller — the same containment
/// `rpc_error_response` gives `-32603` internal errors. `context` names the
/// failing operation for the log only.
fn internal_error_response(
    context: &str,
    detail: impl std::fmt::Display,
) -> (StatusCode, Json<Value>) {
    tracing::error!(error = %detail, "index API internal error: {context}");
    err_response(StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
}

/// A page whose rows are completed from the blocks they are of. The index follows the chain
/// a moment later: `read` says whether a row was found to be of a block that was replaced,
/// and is asked again a few times then. What is still so is told without what is missing.
fn settled<T>(read: impl Fn() -> Result<(T, bool), Answer>) -> Result<T, Answer> {
    for _ in 1..BRANCH_READS {
        let (page, replaced) = read()?;
        if !replaced {
            return Ok(page);
        }
    }
    read().map(|(page, _)| page)
}

/// Parse a TRON address path/query param: base58 `T…`, `41…` hex, or
/// (`0x`-)20-byte hex.
fn parse_tron_address(s: &str) -> Result<[u8; 21], String> {
    let s = s.trim();
    if s.starts_with('T') {
        return tron_crypto::base58check::decode_address(s)
            .map(|a| *a.as_bytes())
            .map_err(|e| format!("bad base58 address: {e}"));
    }
    let hexstr = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
    let bytes = hex::decode(hexstr).map_err(|e| format!("bad hex address: {e}"))?;
    match bytes.len() {
        21 if bytes[0] == 0x41 => {
            let mut a = [0u8; 21];
            a.copy_from_slice(&bytes);
            Ok(a)
        }
        20 => {
            let mut a = [0u8; 21];
            a[0] = 0x41;
            a[1..].copy_from_slice(&bytes);
            Ok(a)
        }
        _ => Err("address must be 21 bytes (0x41-prefixed) or 20 bytes".into()),
    }
}

fn base58(addr: &[u8]) -> String {
    if addr.len() == 21 {
        let mut a = [0u8; 21];
        a.copy_from_slice(addr);
        tron_crypto::base58check::encode_address(&tron_crypto::address::Address::from_raw(a))
    } else {
        hex::encode(addr)
    }
}

fn parse_bool(q: &HashMap<String, String>, key: &str) -> bool {
    q.get(key).map(|v| v == "true" || v == "1").unwrap_or(false)
}

/// Build the engine-side query from the TronGrid params.
fn parse_page_query(q: &HashMap<String, String>) -> Result<PageQuery, String> {
    let limit = q
        .get("limit")
        .map(|v| v.parse::<usize>().map_err(|_| "bad limit".to_string()))
        .transpose()?
        .unwrap_or(DEFAULT_LIMIT)
        .clamp(1, MAX_LIMIT);
    let fingerprint = q
        .get("fingerprint")
        .filter(|v| !v.is_empty())
        .map(|v| hex::decode(v).map_err(|_| "bad fingerprint".to_string()))
        .transpose()?;
    let parse_ts = |key: &str| -> Result<Option<i64>, String> {
        q.get(key)
            .filter(|v| !v.is_empty())
            .map(|v| v.parse::<i64>().map_err(|_| format!("bad {key}")))
            .transpose()
    };
    let ascending = match q.get("order_by").map(|s| s.as_str()) {
        None | Some("block_timestamp,desc") | Some("block_timestamp desc") => false,
        Some("block_timestamp,asc") | Some("block_timestamp asc") => true,
        Some(other) => return Err(format!("unsupported order_by: {other}")),
    };
    let token = q
        .get("contract_address")
        .filter(|v| !v.is_empty())
        .map(|v| parse_tron_address(v))
        .transpose()?;
    Ok(PageQuery {
        limit,
        fingerprint,
        only_from: parse_bool(q, "only_from"),
        only_to: parse_bool(q, "only_to"),
        only_confirmed: parse_bool(q, "only_confirmed"),
        only_unconfirmed: parse_bool(q, "only_unconfirmed"),
        min_timestamp_ms: parse_ts("min_timestamp")?,
        max_timestamp_ms: parse_ts("max_timestamp")?,
        token,
        ascending,
        min_block: None,
        max_block: None,
    })
}

/// The TronGrid response envelope + our serve-during-backfill marker.
fn envelope(data: Vec<Value>, fingerprint: Option<Vec<u8>>, reader: &IndexReader) -> Value {
    let status = reader.status();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let mut meta = json!({
        "at": now_ms,
        "page_size": data.len(),
        "backfill": {
            "complete": status.backfill_complete && status.at_tip,
            "indexed_from": status.indexed_from,
        },
    });
    if let Some(fp) = fingerprint {
        meta["fingerprint"] = Value::String(hex::encode(fp));
    }
    json!({ "data": data, "success": true, "meta": meta })
}

/// `value` for a 32-byte big-endian amount, decimal-rendered (no
/// decimals applied — TronGrid semantics: raw token units).
fn be_bytes_to_decimal(bytes: &[u8]) -> String {
    // Repeated divmod by 10 over the big-endian digits — 32 bytes max,
    // so this is at most ~78 iterations of a 32-step inner loop.
    let mut digits: Vec<u8> = bytes.to_vec();
    let mut out = Vec::new();
    loop {
        let mut rem: u32 = 0;
        let mut all_zero = true;
        for d in digits.iter_mut() {
            let cur = (rem << 8) | *d as u32;
            *d = (cur / 10) as u8;
            rem = cur % 10;
            if *d != 0 {
                all_zero = false;
            }
        }
        out.push(b'0' + rem as u8);
        if all_zero {
            break;
        }
    }
    out.reverse();
    String::from_utf8(out).expect("ascii digits")
}

// ---------------------------------------------------------------------------
// Token-metadata cache (name / symbol / decimals via constant call)
// ---------------------------------------------------------------------------

fn selector(sig: &str) -> [u8; 4] {
    let h = tron_crypto::hash::keccak256(sig.as_bytes());
    [h[0], h[1], h[2], h[3]]
}

/// ABI-decode a `string` return (offset ‖ len ‖ bytes), falling back
/// to a `bytes32` short string for non-standard tokens.
fn decode_abi_string(data: &[u8]) -> Option<String> {
    if data.len() >= 64 {
        // `data` is contract-controlled: a hostile token can return any offset
        // word. Use checked arithmetic throughout so a huge offset yields
        // `None`, never a wrapping add that slips past a bounds guard into a
        // panicking slice (`data[offset + 24..offset + 32]` with start > end).
        let offset = u64::from_be_bytes(data[24..32].try_into().ok()?) as usize;
        let len_end = offset.checked_add(32)?;
        if data.len() >= len_end {
            let len = u64::from_be_bytes(data[len_end - 8..len_end].try_into().ok()?) as usize;
            let str_end = len_end.checked_add(len)?;
            if len <= 1024 && data.len() >= str_end {
                return String::from_utf8(data[len_end..str_end].to_vec()).ok();
            }
        }
    }
    if data.len() == 32 {
        // bytes32-style: NUL-trimmed.
        let trimmed: Vec<u8> = data.iter().copied().take_while(|b| *b != 0).collect();
        if !trimmed.is_empty() {
            return String::from_utf8(trimmed).ok();
        }
    }
    None
}

/// Max DISTINCT unresolved tokens a single history request will spend VM
/// constant-calls to resolve (each token costs up to 3 calls). Bounds the
/// per-request VM work an unauthenticated caller can trigger regardless of
/// how many distinct token contracts a page spans; tokens beyond the cap
/// serve their cached-or-empty metadata and self-heal on later requests.
const TOKEN_RESOLVE_BUDGET: u32 = 32;

/// One read-only call against current state; `None` on revert/halt, when
/// constant-call backends aren't wired, or when the operator has disabled
/// constant calls (`vm.supportConstant = false`) — the same gate
/// `trigger_constant_contract` enforces, so disabling public constant
/// calls also disables this internal metadata-resolution surface.
fn constant_call(s: &RpcState, contract: &[u8; 21], data: Vec<u8>) -> Option<Vec<u8>> {
    if !s.support_constant {
        return None;
    }
    let backends = s.eth_call_backends.as_ref()?;
    let vm_stores = crate::methods::build_call_vm_stores(backends);
    let block_env = tron_tvm::execute::VmBlockEnv {
        block_number: s.dyn_props.latest_block_header_number().unwrap_or(0),
        block_timestamp_ms: s.dyn_props.latest_block_header_timestamp().unwrap_or(0), ..Default::default()
    };
    let trigger = tron_proto::TriggerSmartContract {
        owner_address: vec![0x41; 21],
        contract_address: contract.to_vec(),
        data,
        ..Default::default()
    };
    // Metadata reads are tiny; 3M energy is far more than enough and
    // keeps a pathological token from burning the whole call cap.
    match crate::methods::dispatch_constant_trigger(s, &vm_stores, block_env, &trigger, 3_000_000).0
    {
        tron_tvm::execute::VmOutcome::Success { return_data, .. } => Some(return_data),
        _ => None,
    }
}

/// Resolve (and cache) a TRC20 token's metadata. Unresolved entries are
/// cached too and re-attempted so a token that starts answering later
/// self-heals — but only while `resolve_budget` (a per-request counter)
/// is non-zero, so one request can't fan out into unbounded VM work.
fn token_info(
    s: &RpcState,
    reader: &IndexReader,
    contract: &[u8; 21],
    resolve_budget: &mut u32,
) -> Value {
    let cached = reader.token_meta(contract).ok().flatten();
    let meta = match cached {
        Some(m) if m.resolved => m,
        cached => {
            // Spend a resolution only when the operator permits constant
            // calls and this request still has budget; otherwise serve the
            // cached (possibly unresolved) entry or an empty placeholder.
            if !s.support_constant || *resolve_budget == 0 {
                cached.unwrap_or(TokenMeta {
                    name: String::new(),
                    symbol: String::new(),
                    decimals: 0,
                    resolved: false,
                })
            } else {
                *resolve_budget -= 1;
                let name = constant_call(s, contract, selector("name()").to_vec())
                    .and_then(|d| decode_abi_string(&d));
                let symbol = constant_call(s, contract, selector("symbol()").to_vec())
                    .and_then(|d| decode_abi_string(&d));
                let decimals = constant_call(s, contract, selector("decimals()").to_vec())
                    .filter(|d| d.len() >= 32)
                    .map(|d| d[31] as i32);
                let resolved = name.is_some() || symbol.is_some() || decimals.is_some();
                let meta = TokenMeta {
                    name: name.unwrap_or_default(),
                    symbol: symbol.unwrap_or_default(),
                    decimals: decimals.unwrap_or(0),
                    resolved,
                };
                let _ = reader.put_token_meta(contract, &meta);
                meta
            }
        }
    };
    json!({
        "symbol": meta.symbol,
        "address": base58(contract),
        "decimals": meta.decimals,
        "name": meta.name,
    })
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

macro_rules! get_reader {
    ($state:expr) => {
        match $state.index.as_ref() {
            Some(r) => r,
            None => {
                return err_response(
                    StatusCode::NOT_IMPLEMENTED,
                    "address-history index not enabled on this node (set [index] enable = true)",
                )
            }
        }
    };
}

fn account_trc20(
    State(state): State<RpcState>,
    Path(address): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> (StatusCode, Json<Value>) {
    let reader = get_reader!(state);
    let addr = match parse_tron_address(&address) {
        Ok(a) => a,
        Err(e) => return err_response(StatusCode::BAD_REQUEST, e),
    };
    let query = match parse_page_query(&q) {
        Ok(p) => p,
        Err(e) => return err_response(StatusCode::BAD_REQUEST, e),
    };
    let page = match reader.trc20_page(&addr, &query) {
        Ok(p) => p,
        Err(e) => return internal_error_response("trc20_page", e),
    };
    // One resolution per DISTINCT token per request: token_info can run
    // up to three constant calls for an unresolved token, and a page
    // has up to 200 rows that are usually the same token.
    let mut token_memo: HashMap<[u8; 21], Value> = HashMap::new();
    let mut resolve_budget = TOKEN_RESOLVE_BUDGET;
    let data: Vec<Value> = page
        .rows
        .iter()
        .map(|r| {
            let mut token = [0u8; 21];
            if r.row.token.len() == 21 {
                token.copy_from_slice(&r.row.token);
            }
            let info = token_memo
                .entry(token)
                .or_insert_with(|| token_info(&state, reader, &token, &mut resolve_budget))
                .clone();
            json!({
                "transaction_id": hex::encode(&r.row.txid),
                "token_info": info,
                "block_timestamp": r.row.timestamp_ms,
                "block": r.parts.height,
                "from": base58(&r.row.from),
                "to": base58(&r.row.to),
                "type": "Transfer",
                "value": be_bytes_to_decimal(&r.row.amount),
                "confirmed": r.confirmed,
            })
        })
        .collect();
    (StatusCode::OK, Json(envelope(data, page.fingerprint, reader)))
}

/// `/trc721` — NFT transfer history. No TronGrid equivalent route; a
/// addition of this node following the `/trc20` shape, with
/// `token_id` (decimal) in place of `value`.
fn account_trc721(
    State(state): State<RpcState>,
    Path(address): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> (StatusCode, Json<Value>) {
    let reader = get_reader!(state);
    let addr = match parse_tron_address(&address) {
        Ok(a) => a,
        Err(e) => return err_response(StatusCode::BAD_REQUEST, e),
    };
    let query = match parse_page_query(&q) {
        Ok(p) => p,
        Err(e) => return err_response(StatusCode::BAD_REQUEST, e),
    };
    let page = match reader.trc721_page(&addr, &query) {
        Ok(p) => p,
        Err(e) => return internal_error_response("trc721_page", e),
    };
    let mut token_memo: HashMap<[u8; 21], Value> = HashMap::new();
    let mut resolve_budget = TOKEN_RESOLVE_BUDGET;
    let data: Vec<Value> = page
        .rows
        .iter()
        .map(|r| {
            let mut token = [0u8; 21];
            if r.row.token.len() == 21 {
                token.copy_from_slice(&r.row.token);
            }
            let info = token_memo
                .entry(token)
                .or_insert_with(|| token_info(&state, reader, &token, &mut resolve_budget))
                .clone();
            json!({
                "transaction_id": hex::encode(&r.row.txid),
                "token_info": info,
                "block_timestamp": r.row.timestamp_ms,
                "block": r.parts.height,
                "from": base58(&r.row.from),
                "to": base58(&r.row.to),
                "type": "Transfer",
                "token_id": be_bytes_to_decimal(&r.row.token_id),
                "confirmed": r.confirmed,
            })
        })
        .collect();
    (StatusCode::OK, Json(envelope(data, page.fingerprint, reader)))
}

fn account_transactions(
    State(state): State<RpcState>,
    Path(address): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> (StatusCode, Json<Value>) {
    let reader = get_reader!(state);
    let addr = match parse_tron_address(&address) {
        Ok(a) => a,
        Err(e) => return err_response(StatusCode::BAD_REQUEST, e),
    };
    let query = match parse_page_query(&q) {
        Ok(p) => p,
        Err(e) => return err_response(StatusCode::BAD_REQUEST, e),
    };
    // Hydrate full tx bodies from BlockStore — page-bounded (≤ limit
    // distinct blocks; rows in the same block share the decode). The body is that of the
    // block the row is of, also if that was replaced.
    let read = || {
        let page = reader.native_page(&addr, &query).map_err(|e| internal_error_response("native_page", e))?;
        let mut blocks: HashMap<i64, Option<tron_chainbase::BlockRow>> = HashMap::new();
        let mut replaced = false;
        let mut data = Vec::with_capacity(page.rows.len());
        for r in &page.rows {
            if !blocks.contains_key(&r.parts.height) {
                let id = reader
                    .block_of(r.parts.height, r.confirmed)
                    .map_err(|e| internal_error_response("block of a row", e))?;
                let block = id.map(|id| block_of_id(&id, &state)).transpose();
                let block = block.map_err(|e| internal_error_response("block of a row", e.message))?;
                replaced |= block.is_none();
                blocks.insert(r.parts.height, block.flatten());
            }
            let tx_json = blocks[&r.parts.height].as_ref().and_then(|kept| {
                let (place, header) = (r.parts.txidx as usize, kept.block.block_header.as_ref()?.raw_data.as_ref()?);
                let found = header.timestamp == r.row.timestamp_ms && kept.tx_ids.get(place).is_some_and(|id| r.row.txid[..] == id[..]);
                replaced |= !found;
                kept.block.transactions.get(place).filter(|_| found).map(transaction_to_json)
            });
            let mut v = json!({
                "txID": hex::encode(&r.row.txid),
                "blockNumber": r.parts.height,
                "block_timestamp": r.row.timestamp_ms,
                "direction": if r.row.direction == tron_index::DIR_FROM { "from" }
                             else if r.row.direction == tron_index::DIR_TO { "to" }
                             else { "both" },
                "confirmed": r.confirmed,
            });
            match tx_json {
                Some(tx) => {
                    for (k, val) in tx.as_object().into_iter().flatten() {
                        v[k] = val.clone();
                    }
                }
                None => v["data_unavailable"] = json!(true),
            }
            data.push(v);
        }
        Ok(((data, page.fingerprint), replaced))
    };
    match settled(read) {
        Ok((data, fingerprint)) => (StatusCode::OK, Json(envelope(data, fingerprint, reader))),
        Err(answer) => answer,
    }
}

fn account_internal(
    State(state): State<RpcState>,
    Path(address): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> (StatusCode, Json<Value>) {
    let reader = get_reader!(state);
    let addr = match parse_tron_address(&address) {
        Ok(a) => a,
        Err(e) => return err_response(StatusCode::BAD_REQUEST, e),
    };
    let query = match parse_page_query(&q) {
        Ok(p) => p,
        Err(e) => return err_response(StatusCode::BAD_REQUEST, e),
    };
    let page = match reader.internal_page(&addr, &query) {
        Ok(p) => p,
        Err(e) => return internal_error_response("internal_page", e),
    };
    let data: Vec<Value> = page
        .rows
        .iter()
        .map(|r| {
            json!({
                "transaction_id": hex::encode(&r.row.txid),
                "caller_address": base58(&r.row.caller),
                "transferTo_address": base58(&r.row.transfer_to),
                "call_value": r.row.call_value,
                "token_id": r.row.token_id,
                "rejected": r.row.rejected,
                "block_timestamp": r.row.timestamp_ms,
                "block": r.parts.height,
                "confirmed": r.confirmed,
            })
        })
        .collect();
    (StatusCode::OK, Json(envelope(data, page.fingerprint, reader)))
}

/// `/v1/contracts/{address}/events` — event search over the
/// `idx_logs` rows (written under `scope = "all"` / `capture_logs`).
/// TronGrid-style params: `event_name` (resolved to its topic0 hash
/// through the contract's stored ABI), or a raw 32-byte `topic0`;
/// `block_number` for one block; `min_block_timestamp` /
/// `max_block_timestamp`; `order_by=block_timestamp,asc|desc`;
/// `limit` / `fingerprint`. Topics + data hydrate from stored
/// transaction-info, and each event is ABI-decoded into `event_name`
/// + `result` when the contract's ABI is on chain.
fn contract_events(
    State(state): State<RpcState>,
    Path(address): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> (StatusCode, Json<Value>) {
    let reader = get_reader!(state);
    let addr = match parse_tron_address(&address) {
        Ok(a) => a,
        Err(e) => return err_response(StatusCode::BAD_REQUEST, e),
    };
    // TronGrid's timestamp params for this route carry a `block_`
    // prefix; normalize onto the shared parser's names.
    let mut q = q;
    for (from, to) in
        [("min_block_timestamp", "min_timestamp"), ("max_block_timestamp", "max_timestamp")]
    {
        if let Some(v) = q.get(from).cloned() {
            q.entry(to.to_string()).or_insert(v);
        }
    }
    let mut query = match parse_page_query(&q) {
        Ok(p) => p,
        Err(e) => return err_response(StatusCode::BAD_REQUEST, e),
    };
    query.token = None; // `contract_address` filter is not for this route
    if let Some(b) = q.get("block_number").filter(|v| !v.is_empty()) {
        let Ok(h) = b.parse::<i64>() else {
            return err_response(StatusCode::BAD_REQUEST, "bad block_number");
        };
        query.min_block = Some(h);
        query.max_block = Some(h);
    }

    // The contract's stored ABI — used both to resolve `event_name`
    // and to decode results.
    let abi = state.abis.as_ref().and_then(|abis| {
        abis.get(&tron_crypto::address::Address::from_raw(addr)).ok().flatten()
    });

    let topic0: Option<[u8; 32]> = match (
        q.get("event_name").filter(|v| !v.is_empty()),
        q.get("topic0").filter(|v| !v.is_empty()),
    ) {
        (Some(name), _) => {
            let Some(abi) = abi.as_ref() else {
                return err_response(
                    StatusCode::BAD_REQUEST,
                    "event_name requires the contract's ABI on chain — pass topic0 instead",
                );
            };
            use tron_proto::smart_contract::abi::entry::EntryType;
            let topic = abi
                .entrys
                .iter()
                .find(|e| e.r#type == EntryType::Event as i32 && e.name == *name)
                .map(crate::abi::event_topic0);
            match topic {
                Some(t) => Some(t),
                None => {
                    return err_response(
                        StatusCode::BAD_REQUEST,
                        format!("no event named '{name}' in the contract ABI"),
                    )
                }
            }
        }
        (None, Some(hexstr)) => {
            let stripped = hexstr.strip_prefix("0x").unwrap_or(hexstr);
            match hex::decode(stripped).ok().filter(|b| b.len() == 32) {
                Some(b) => {
                    let mut t = [0u8; 32];
                    t.copy_from_slice(&b);
                    Some(t)
                }
                None => return err_response(StatusCode::BAD_REQUEST, "topic0 must be 32 bytes hex"),
            }
        }
        (None, None) => None,
    };

    // Hydrate topics/data from the results of the block a row is of, one
    // store read per distinct block on the page.
    let read = || {
        let page = reader.logs_page(&addr, topic0, &query).map_err(|e| internal_error_response("logs_page", e))?;
        let mut blocks: HashMap<i64, Results> = HashMap::new();
        let mut replaced = false;
        let mut data = Vec::with_capacity(page.rows.len());
        for r in &page.rows {
            if !blocks.contains_key(&r.height) {
                let id = reader
                    .block_of(r.height, r.confirmed)
                    .map_err(|e| internal_error_response("block of a row", e))?;
                let results = id.map_or(Ok(Results::OtherBranch), |id| results_of_id(&id, &state));
                let results = results.map_err(|e| internal_error_response("results of a row", e.message))?;
                replaced |= matches!(results, Results::OtherBranch);
                blocks.insert(r.height, results);
            }
            let log = if let Results::Kept(infos) = &blocks[&r.height] {
                let info = infos.get(r.txidx as usize);
                let info = info.filter(|info| info.id == r.row.txid && info.block_time_stamp == r.row.timestamp_ms);
                let log = info.and_then(|info| info.log.get(r.logidx as usize)).filter(|log| {
                    let topic0 = log.topics.first().filter(|topic| topic.len() == 32);
                    log.address.ends_with(&addr[1..]) && topic0.map_or(&[0; 32][..], |topic| topic) == r.topic0
                });
                replaced |= log.is_none();
                log
            } else {
                None
            };
            let mut v = json!({
                "block_number": r.height,
                "block_timestamp": r.row.timestamp_ms,
                "contract_address": base58(&addr),
                "event_index": r.logidx,
                "transaction_id": hex::encode(&r.row.txid),
                "confirmed": r.confirmed,
            });
            if let Some(log) = log {
                v["topics"] = json!(log.topics.iter().map(hex::encode).collect::<Vec<_>>());
                v["data"] = json!(hex::encode(&log.data));
                if let Some(abi) = abi.as_ref() {
                    let topics: Vec<[u8; 32]> = log
                        .topics
                        .iter()
                        .filter(|t| t.len() == 32)
                        .map(|t| {
                            let mut b = [0u8; 32];
                            b.copy_from_slice(t);
                            b
                        })
                        .collect();
                    if topics.len() == log.topics.len() {
                        if let Ok(ev) = crate::abi::decode_event_log(abi, &topics, &log.data) {
                            v["event_name"] = json!(ev.name);
                            v["result"] = crate::abi::decoded_event_to_json(&ev);
                        }
                    }
                }
            } else {
                // The results of its block are pruned, or the block was
                // replaced — surface the pointer honestly.
                v["data_unavailable"] = json!(true);
            }
            data.push(v);
        }
        Ok(((data, page.fingerprint), replaced))
    };
    match settled(read) {
        Ok((data, fingerprint)) => (StatusCode::OK, Json(envelope(data, fingerprint, reader))),
        Err(answer) => answer,
    }
}

/// Stored-transaction → JSON in the full java/TronGrid shape (decoded
/// contract `parameter.value`, enum-name `type`), reusing the same
/// printer `getblockbynum` renders with.
fn transaction_to_json(tx: &tron_proto::Transaction) -> Value {
    json!({
        "raw_data": crate::java_json::print_transaction(tx, false)["raw_data"].take(),
        "signature": tx.signature.iter().map(hex::encode).collect::<Vec<_>>(),
        "ret": tx.ret.iter().map(|r| json!({
            "fee": r.fee,
            "contractRet": tron_proto::transaction::result::ContractResult::try_from(r.contract_ret)
                .map(|c| c.as_str_name().to_string())
                .unwrap_or_else(|_| r.contract_ret.to_string()),
        })).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_abi_string_rejects_hostile_offsets_without_panicking() {
        // A well-formed dynamic string: offset=32, len=3, "abc".
        let mut ok = vec![0u8; 96];
        ok[31] = 32; // offset word = 32
        ok[63] = 3; // length word = 3
        ok[64..67].copy_from_slice(b"abc");
        assert_eq!(decode_abi_string(&ok), Some("abc".to_string()));

        // Hostile offset near usize::MAX: offset + 32 wraps in a release
        // build; checked arithmetic must yield None, never a panicking slice.
        let mut evil = vec![0u8; 64];
        evil[24..32].copy_from_slice(&0xFFFF_FFFF_FFFF_FFE4u64.to_be_bytes());
        assert_eq!(decode_abi_string(&evil), None);

        // Offset just past the buffer, and an oversized length: both None.
        let mut oob = vec![0u8; 64];
        oob[31] = 200; // offset 200 > data.len()
        assert_eq!(decode_abi_string(&oob), None);
        let mut biglen = vec![0u8; 96];
        biglen[31] = 32;
        biglen[56..64].copy_from_slice(&u64::MAX.to_be_bytes()); // len = u64::MAX
        assert_eq!(decode_abi_string(&biglen), None);
    }

    #[test]
    fn decimal_rendering_handles_zero_small_and_u256_max() {
        assert_eq!(be_bytes_to_decimal(&[0u8; 32]), "0");
        let mut one_e9 = [0u8; 32];
        one_e9[24..].copy_from_slice(&1_000_000_000u64.to_be_bytes());
        assert_eq!(be_bytes_to_decimal(&one_e9), "1000000000");
        assert_eq!(
            be_bytes_to_decimal(&[0xff; 32]),
            "115792089237316195423570985008687907853269984665640564039457584007913129639935"
        );
    }

    #[test]
    fn address_parsing_accepts_base58_and_hex_forms() {
        let a41 = "41a614f803b6fd780986a42c78ec9c7f77e6ded13c";
        let parsed = parse_tron_address(a41).unwrap();
        assert_eq!(parsed[0], 0x41);
        // 20-byte form gets the 0x41 prefix.
        let a20 = "a614f803b6fd780986a42c78ec9c7f77e6ded13c";
        assert_eq!(parse_tron_address(a20).unwrap(), parsed);
        // Base58 round-trip.
        let b58 = base58(&parsed);
        assert!(b58.starts_with('T'));
        assert_eq!(parse_tron_address(&b58).unwrap(), parsed);
        assert!(parse_tron_address("zzz").is_err());
    }

    #[test]
    fn abi_string_decoding_standard_and_bytes32() {
        // Standard: offset=32, len=4, "USDT".
        let mut data = vec![0u8; 96];
        data[31] = 32;
        data[63] = 4;
        data[64..68].copy_from_slice(b"USDT");
        assert_eq!(decode_abi_string(&data).as_deref(), Some("USDT"));
        // bytes32 short-string fallback.
        let mut b32 = vec![0u8; 32];
        b32[..3].copy_from_slice(b"TRX");
        assert_eq!(decode_abi_string(&b32).as_deref(), Some("TRX"));
        assert_eq!(decode_abi_string(&[]), None);
    }

    #[test]
    fn selectors_match_known_erc20_values() {
        assert_eq!(selector("name()"), [0x06, 0xfd, 0xde, 0x03]);
        assert_eq!(selector("symbol()"), [0x95, 0xd8, 0x9b, 0x41]);
        assert_eq!(selector("decimals()"), [0x31, 0x3c, 0xe5, 0x67]);
    }

    #[test]
    fn internal_errors_are_sanitized_to_a_generic_body() {
        // The inner detail (which can carry store internals or filesystem
        // paths) must never reach the client body — the caller sees a stable
        // generic message; the detail goes to the server log instead.
        let (status, body) =
            internal_error_response("unit", "rocksdb: /var/lib/tron/index corrupt at cf=logs");
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        let err = body.0["error"].as_str().unwrap();
        assert_eq!(err, "internal server error");
        assert!(!err.contains("rocksdb"), "leaked store internal: {err}");
        assert!(!err.contains("/var/lib/tron"), "leaked filesystem path: {err}");
    }
}

// ---------------------------------------------------------------------------
// /v1/archive — historical-state reads (`[index.archive]`)
// ---------------------------------------------------------------------------

use std::sync::Arc;
use tron_chainbase::{KvBackend, UndoStoreId};
use tron_index::{ArchiveReader, IndexError, Ticket};

/// Everything the `/v1/archive` surface needs: the versioned-KV reader
/// plus the live backend per archived store (the fall-through half of
/// every at-height view). Built by the node runtime.
#[derive(Clone)]
pub struct ArchiveApiState {
    reader: ArchiveReader,
    backends: Arc<Vec<(UndoStoreId, Arc<dyn KvBackend>)>>,
}

impl ArchiveApiState {
    pub fn new(
        reader: ArchiveReader,
        backends: Vec<(UndoStoreId, Arc<dyn KvBackend>)>,
    ) -> Self {
        Self { reader, backends: Arc::new(backends) }
    }

    fn live(&self, id: UndoStoreId) -> Option<Arc<dyn KvBackend>> {
        self.backends.iter().find(|(i, _)| *i == id).map(|(_, b)| b.clone())
    }

    /// Whether the rows of this store are kept.
    pub(crate) fn has_store(&self, id: UndoStoreId) -> bool {
        self.live(id).is_some()
    }

    /// The one way to the state after block `height`; `s` counts the changes of its own.
    pub(crate) fn ticket(&self, s: &RpcState, height: i64) -> Ticket {
        // Of the places for answers most are left to those who need not wait.
        let waiting = (crate::blocking::answers() / 4).max(1);
        self.reader.clone().with_waiting(waiting).ticket(height, s.state_changes.clone())
    }

    /// An at-height `KvBackend` view of one store.
    pub(crate) fn at(&self, id: UndoStoreId, ticket: &Ticket) -> Option<Arc<dyn KvBackend>> {
        Some(Arc::new(ticket.over(id, self.live(id)?)))
    }

    /// Runs `read` with the TRC-10 balances of an earlier block: the virtual machine
    /// reads them past the stores it is given.
    pub(crate) fn with_balances_at<T>(&self, ticket: &Ticket, read: impl FnOnce() -> T) -> T {
        match self.at(UndoStoreId::AccountAsset, ticket) {
            Some(rows) => tron_chainbase::with_account_asset_rows(rows, read),
            None => read(),
        }
    }

    /// What `read` finds in the state after block `height`: of one state, or an error that says
    /// to ask again or why it could not be read. `read` may be called again, and only its last
    /// answer counts.
    pub(crate) fn read_at<T>(
        &self,
        s: &RpcState,
        height: i64,
        mut read: impl FnMut(&RpcState, &Ticket) -> T,
    ) -> Result<T, IndexError> {
        let ticket = self.ticket(s, height);
        let mut at_state = state_over(s, |id| self.at(id, &ticket));
        if let Some(stores) = &mut at_state.eth_call_backends {
            stores.block_index = stores.block_index.take().map(|ids| ticket.beside(ids));
        }
        ticket.read(|| self.with_balances_at(&ticket, || read(&at_state, &ticket)))
    }

    /// The archive's coverage window `[base, head]`, if any: a closed one has none just now.
    pub fn coverage(&self) -> Result<Option<(i64, i64)>, IndexError> {
        match self.reader.coverage() {
            Err(IndexError::NotOfTheChain) => Ok(None),
            coverage => coverage,
        }
    }

    /// Assemble the [`ForkBackends`](tron_sim::ForkBackends) from the
    /// archive's **live** raw backends. `ForkOverlay::new` wraps these in
    /// at-height views itself when forking historically, so this always
    /// hands over the live stores, including the ABI store omitted from
    /// read-only `eth_call` backends. Returns `None` only if a core
    /// store is missing from the archive's backend set.
    pub fn fork_backends(&self) -> Option<tron_sim::ForkBackends> {
        use UndoStoreId as Id;
        Some(tron_sim::ForkBackends {
            accounts: self.live(Id::Accounts)?,
            code: self.live(Id::Code)?,
            storage: self.live(Id::StorageRow)?,
            witnesses: self.live(Id::Witnesses)?,
            contract_state: self.live(Id::ContractState)?,
            dyn_props: self.live(Id::DynProps)?,
            delegated_resources: self.live(Id::DelegatedResources)?,
            delegation: self.live(Id::Delegation)?,
            contracts: self.live(Id::Contracts)?,
            votes: self.live(Id::Votes),
            abi: self.live(Id::Abi),
            block_index: self.live(Id::BlockIndex),
        })
    }
}

/// Routes for the at-height read surface.
pub fn archive_router() -> Router<RpcState> {
    use axum::routing::post;
    Router::new()
        .route("/v1/archive/coverage", get(answered!(archive_coverage(state))))
        .route("/v1/archive/account", get(answered!(archive_account(state, query, body))).post(answered!(archive_account(state, query, body))))
        .route(
            "/v1/archive/accountresource",
            get(answered!(archive_account_resource(state, query, body))).post(answered!(archive_account_resource(state, query, body))),
        )
        .route("/v1/archive/storage", get(answered!(archive_storage(state, query, body))).post(answered!(archive_storage(state, query, body))))
        .route(
            "/v1/archive/triggerconstantcontract",
            post(answered!(archive_trigger_constant(state, query, body))),
        )
}

/// Clone the RPC state with every store swapped for the view of an earlier
/// state that `view` gives; a store it gives none for stays as it is. The existing read methods then run **unchanged**
/// over historical state — including the presentation transforms
/// (decay, optimized-asset merge) and the constant-call VM, whose
/// block env derives from the archived dyn-props (which hold block
/// `H`'s head number/timestamp exactly, because the executor writes
/// them every block). `account_asset` is swapped too: the block commit
/// moves TRC10 balances out of the account row into that store, so the
/// optimized-asset merge must read the rows as of the same height.
pub(crate) fn state_over(s: &RpcState, view: impl Fn(UndoStoreId) -> Option<Arc<dyn KvBackend>>) -> RpcState {
    use tron_chainbase as cb;
    use UndoStoreId as Id;
    let mut at = s.clone();
    if let Some(b) = view(Id::Accounts) {
        at.accounts = Arc::new(cb::AccountStore::new(b));
    }
    if let Some(b) = view(Id::DynProps) {
        at.dyn_props = Arc::new(cb::DynamicPropertiesStore::new(b));
    }
    if at.account_assets.is_some() {
        if let Some(b) = view(Id::AccountAsset) {
            at.account_assets = Some(Arc::new(cb::AccountAssetStore::new(b)));
        }
    }
    if let Some(b) = view(Id::Witnesses) {
        at.witnesses = Some(Arc::new(cb::WitnessStore::new(b)));
    }
    if let Some(b) = view(Id::Delegation) {
        at.delegation = Some(Arc::new(cb::DelegationStore::new(b)));
    }
    if let Some(b) = view(Id::DelegatedResources) {
        at.delegated_resources = Some(Arc::new(cb::DelegatedResourceStore::new(b)));
    }
    if let Some(b) = view(Id::Proposals) {
        at.proposals = Some(Arc::new(cb::ProposalStore::new(b)));
    }
    if let Some(b) = view(Id::AssetV1) {
        at.assets_v1 = Some(Arc::new(cb::AssetIssueStore::new(b)));
    }
    if let Some(b) = view(Id::AssetV2) {
        at.assets_v2 = Some(Arc::new(cb::AssetIssueV2Store::new(b)));
    }
    if let Some(b) = view(Id::ExchangeV2) {
        at.exchanges_v2 = Some(Arc::new(cb::ExchangeV2Store::new(b)));
    }
    if let Some(b) = view(Id::Contracts) {
        at.contracts = Some(Arc::new(cb::ContractStore::new(b)));
    }
    if let Some(b) = view(Id::Abi) {
        at.abis = Some(Arc::new(cb::AbiStore::new(b)));
    }
    if let Some(b) = view(Id::IdIndex) {
        at.account_id_index = Some(Arc::new(cb::AccountIdIndexStore::new(b)));
    }
    if let Some(b) = view(Id::Nullifiers) {
        at.nullifiers = Some(Arc::new(cb::NullifierStore::new(b)));
    }
    if let Some(b) = view(Id::Code) {
        at.code = Some(Arc::new(cb::CodeStore::new(b)));
    }
    if let Some(b) = view(Id::StorageRow) {
        at.storage = Some(Arc::new(cb::StorageRowStore::new(b)));
    }
    if let Some(b) = view(Id::DelegatedResourceAccountIndex) {
        at = at.with_delegated_resource_account_index(b);
    }
    if let Some(b) = view(Id::MarketOrders) {
        at.market_orders = Some(Arc::new(cb::MarketOrderStore::new(b)));
    }
    if let Some(b) = view(Id::MarketAccount) {
        at.market_accounts = Some(Arc::new(cb::MarketAccountStore::new(b)));
    }
    // Constant-call backends: same swap at the raw-backend level. The
    // block_index stays live (append-only by height; BLOCKHASH only
    // looks at heights ≤ H because the block env says the head is H).
    if let Some(live) = &s.eth_call_backends {
        let swap = |id: Id, fallback: &Arc<dyn KvBackend>| -> Arc<dyn KvBackend> {
            view(id).unwrap_or_else(|| fallback.clone())
        };
        at.eth_call_backends = Some(crate::state::EthCallBackends {
            accounts: swap(Id::Accounts, &live.accounts),
            code: swap(Id::Code, &live.code),
            storage: swap(Id::StorageRow, &live.storage),
            witnesses: swap(Id::Witnesses, &live.witnesses),
            votes: swap(Id::Votes, &live.votes),
            contract_state: swap(Id::ContractState, &live.contract_state),
            dyn_props: swap(Id::DynProps, &live.dyn_props),
            delegated_resources: swap(Id::DelegatedResources, &live.delegated_resources),
            delegation: swap(Id::Delegation, &live.delegation),
            contracts: swap(Id::Contracts, &live.contracts),
            block_index: live.block_index.clone(),
        });
    }
    at
}

/// The `block` param.
fn parse_block_param(
    q: &HashMap<String, String>,
    body: Option<&Value>,
) -> Result<i64, &'static str> {
    match body.and_then(|b| b.get("block")).and_then(|v| v.as_i64()) {
        Some(h) => Ok(h),
        None => q.get("block").ok_or("missing 'block' parameter")?.parse().map_err(|_| "bad 'block' parameter"),
    }
}

/// Map an inner `RpcError` to a REST status: client mistakes
/// (bad/missing params, gated method) become 400, everything else 500.
/// The clean `message` is surfaced — never the `{:?}` struct dump.
fn rpc_error_response(e: crate::methods::RpcError) -> (StatusCode, Json<Value>) {
    // -32602 invalid params / -32600 invalid request → caller error.
    let code = if e.code == -32602 || e.code == -32600 {
        StatusCode::BAD_REQUEST
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };
    err_response(code, e.message)
}

/// Run `method` with caller-built `params` on the state after the queried
/// block, as one reading of the archive.
/// All `/v1/archive` read handlers funnel through here so the gating,
/// coverage check, response envelope, and `visible` rewrite stay
/// identical across the surface.
fn run_archive_method(
    method: fn(&Value, &RpcState) -> Result<Value, crate::methods::RpcError>,
    state: &RpcState,
    q: &HashMap<String, String>,
    body: Option<&Value>,
    build_params: impl FnOnce(&ArchiveApiState) -> Result<Value, (StatusCode, Json<Value>)>,
) -> (StatusCode, Json<Value>) {
    let Some(arch) = state.archive.as_ref() else {
        return err_response(
            StatusCode::NOT_IMPLEMENTED,
            "historical-state archive not enabled on this node (set [index.archive] enabled = true)",
        );
    };
    let h = match parse_block_param(q, body) {
        Ok(h) => h,
        Err(e) => return err_response(StatusCode::BAD_REQUEST, e),
    };
    let params = match build_params(arch) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let visible = q.get("visible").is_some_and(|v| v == "true");
    let mut state = state.clone();
    state.visible = visible;
    let answer = arch.read_at(&state, h, |at_state, _| method(&params, at_state));
    match answer.unwrap_or_else(|e| match e {
        // It is mended by itself, or the caller's own.
        IndexError::OutOfCoverage { .. } | IndexError::NoCoverage | IndexError::Overtaken | IndexError::NotOfTheChain => Err(e.into()),
        e => {
            tracing::warn!(error = %e, "archive read");
            Err(crate::methods::RpcError::internal("internal server error"))
        }
    }) {
        Ok(v) => {
            let mut out = json!({ "success": true, "block": h, "data": v });
            // As `/wallet` answers: `41…`, or `T…` if asked for.
            crate::http_rest::rewrite_addresses(&mut out, visible);
            (StatusCode::OK, Json(out))
        }
        Err(e) => rpc_error_response(e),
    }
}

/// Build the at-height `params` for an address-keyed method:
/// `params[0]` = the contract/account address as hex.
fn archive_method(
    method: fn(&Value, &RpcState) -> Result<Value, crate::methods::RpcError>,
    state: &RpcState,
    address: Option<&str>,
    q: &HashMap<String, String>,
    body: Option<&Value>,
) -> (StatusCode, Json<Value>) {
    run_archive_method(method, state, q, body, |_arch| match address {
        Some(a) => {
            let addr =
                parse_tron_address(a).map_err(|e| err_response(StatusCode::BAD_REQUEST, e))?;
            Ok(Value::Array(vec![Value::String(format!("0x{}", hex::encode(&addr[1..])))]))
        }
        None => {
            // Pass the JSON body through as params[0] (the builder
            // convention), addresses normalized to hex.
            let mut b = body.cloned().unwrap_or_else(|| json!({}));
            crate::http_rest::translate_addresses_to_hex(&mut b);
            Ok(Value::Array(vec![b]))
        }
    })
}

/// GET takes `address`/`block` as query params; POST also accepts
/// them in the JSON body (body wins). One handler serves both —
/// `Option<Json<...>>` extracts `None` on a body-less GET — so the
/// precedence rules cannot drift between verbs.
fn archive_account(
    State(state): State<RpcState>,
    Query(q): Query<HashMap<String, String>>,
    body: Option<Json<Value>>,
) -> (StatusCode, Json<Value>) {
    archive_address_method(crate::methods::get_account, state, q, body)
}

fn archive_account_resource(
    State(state): State<RpcState>,
    Query(q): Query<HashMap<String, String>>,
    body: Option<Json<Value>>,
) -> (StatusCode, Json<Value>) {
    archive_address_method(crate::methods::get_account_resource, state, q, body)
}

fn archive_address_method(
    method: fn(&Value, &RpcState) -> Result<Value, crate::methods::RpcError>,
    state: RpcState,
    q: HashMap<String, String>,
    body: Option<Json<Value>>,
) -> (StatusCode, Json<Value>) {
    let body = body.map(|Json(b)| b);
    let address = body
        .as_ref()
        .and_then(|b| b.get("address"))
        .and_then(|v| v.as_str())
        .map(str::to_owned)
        .or_else(|| q.get("address").cloned());
    let Some(address) = address else {
        return err_response(StatusCode::BAD_REQUEST, "missing 'address' parameter");
    };
    archive_method(method, &state, Some(&address), &q, body.as_ref())
}

/// `GET|POST /v1/archive/storage` — one contract storage slot as of a
/// height. `address` (the contract), `slot` (a `0x` QUANTITY or full
/// 32-byte hex word), and `block` come from query params or the JSON
/// body (body wins, mirroring the other archive handlers). Reuses the
/// live `eth_getStorageAt` read over the at-height `StorageRowStore`,
/// so the slot-key composition and zero-fill stay byte-identical to the
/// live path. Returns `data` = the 32-byte slot value as `0x…64-hex`.
fn archive_storage(
    State(state): State<RpcState>,
    Query(q): Query<HashMap<String, String>>,
    body: Option<Json<Value>>,
) -> (StatusCode, Json<Value>) {
    let body = body.map(|Json(b)| b);
    let field = |name: &str| -> Option<String> {
        body.as_ref()
            .and_then(|b| b.get(name))
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .or_else(|| q.get(name).cloned())
    };
    let Some(address) = field("address") else {
        return err_response(StatusCode::BAD_REQUEST, "missing 'address' parameter");
    };
    let Some(slot) = field("slot") else {
        return err_response(StatusCode::BAD_REQUEST, "missing 'slot' parameter");
    };
    run_archive_method(
        crate::methods::storage_at,
        &state,
        &q,
        body.as_ref(),
        |_arch| {
            let addr = parse_tron_address(&address)
                .map_err(|e| err_response(StatusCode::BAD_REQUEST, e))?;
            // `storage_at` expects a `0x`-prefixed slot (QUANTITY
            // or full word); normalize a bare-hex slot so either form
            // works from the REST surface.
            let slot_hex = if slot.starts_with("0x") || slot.starts_with("0X") {
                slot.clone()
            } else {
                format!("0x{slot}")
            };
            Ok(Value::Array(vec![
                Value::String(format!("0x{}", hex::encode(&addr[1..]))),
                Value::String(slot_hex),
            ]))
        },
    )
}

/// `POST /v1/archive/triggerconstantcontract` — the standard
/// `/wallet/triggerconstantcontract` body plus a `block` field. The
/// whole VM environment comes out of the archived dyn-props at H, so
/// `block.number` / `block.timestamp` opcodes see block H's values.
fn archive_trigger_constant(
    State(state): State<RpcState>,
    Query(q): Query<HashMap<String, String>>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    archive_method(
        crate::methods::trigger_constant_contract_at,
        &state,
        None,
        &q,
        Some(&body),
    )
}

/// `GET /v1/archive/coverage` — the served at-height window. Lets a
/// client discover the valid `block` range before issuing reads (every
/// other archive route rejects out-of-range heights with this same
/// window in the error). Returns `404`-shaped `success:false` when the
/// archive is off, `{base, head, ...}` otherwise.
fn archive_coverage(State(state): State<RpcState>) -> (StatusCode, Json<Value>) {
    let Some(arch) = state.archive.as_ref() else {
        return err_response(
            StatusCode::NOT_IMPLEMENTED,
            "historical-state archive not enabled on this node (set [index.archive] enabled = true)",
        );
    };
    match arch.reader.coverage() {
        Ok(Some((base, head))) => (
            StatusCode::OK,
            Json(json!({
                "success": true,
                "data": { "base": base, "head": head, "blocks": head - base + 1 },
            })),
        ),
        Ok(None) => (
            StatusCode::OK,
            Json(json!({
                "success": true,
                "data": Value::Null,
                "note": "archive enabled but no blocks captured yet",
            })),
        ),
        // It is mended by itself, and the text has nothing of the inside of the node.
        Err(e @ tron_index::IndexError::NotOfTheChain) => err_response(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => internal_error_response("archive coverage", e),
    }
}

// ---------------------------------------------------------------------------
// /v1/commitment — the hash of the whole state ([index.commitment])
// ---------------------------------------------------------------------------

use tron_chainbase::{dynamic_properties_keys as keys, DynamicPropertiesStore, StorageRowStore};
use tron_crypto::address::Address;
use tron_index::{Checkpoint, CommitmentError, End, Proof, TreeView, COMMITMENT_EVERY};

/// `0x`-prefixed lowercase hex of a byte slice, matching the archive routes.
fn hex0x(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

/// The routes for the hash of the state. They are always there, and answer `501`
/// where the node keeps none.
pub fn commitment_router() -> Router<RpcState> {
    Router::new()
        .route("/v1/commitment/root", get(answered!(commitment_root(state, query))))
        .route("/v1/commitment/roots", get(answered!(commitment_roots(state))))
        .route("/v1/commitment/status", get(answered!(commitment_status(state))))
        .route("/v1/commitment/proof", get(answered!(commitment_proof(state, query, body))).post(answered!(commitment_proof(state, query, body))))
}

fn commitment_disabled() -> Answer {
    err_response(
        StatusCode::NOT_IMPLEMENTED,
        "this node keeps no hash of its state (set [index.commitment] enabled = true)",
    )
}
fn commitment_not_ready() -> Answer {
    err_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "the hash of the state is not ready: the node is going through its state, or has not yet found the block \
         of the hash it has among the final ones of its chain, see /v1/commitment/status",
    )
}

/// The tree's reader, or the answer of a node without one.
macro_rules! get_commitment {
    ($state:expr) => {
        match $state.commitment.as_ref() {
            Some(r) => r,
            None => return commitment_disabled(),
        }
    };
}

/// Map an `UndoStoreId` to its lowercase variant name for the response. The
/// inverse of [`store_from_name`].
fn store_name(store: UndoStoreId) -> &'static str {
    use UndoStoreId as Id;
    match store {
        Id::Accounts => "accounts",
        Id::Witnesses => "witnesses",
        Id::Votes => "votes",
        Id::Delegation => "delegation",
        Id::DelegatedResources => "delegatedresources",
        Id::DynProps => "dynprops",
        Id::Proposals => "proposals",
        Id::NameIndex => "nameindex",
        Id::IdIndex => "idindex",
        Id::AssetV1 => "assetv1",
        Id::AssetV2 => "assetv2",
        Id::Contracts => "contracts",
        Id::Abi => "abi",
        Id::ExchangeV1 => "exchangev1",
        Id::ExchangeV2 => "exchangev2",
        Id::MarketOrders => "marketorders",
        Id::MarketAccount => "marketaccount",
        Id::AccountAsset => "accountasset",
        Id::Nullifiers => "nullifiers",
        Id::MerkleTrees => "merkletrees",
        Id::Code => "code",
        Id::StorageRow => "storagerow",
        Id::ContractState => "contractstate",
        Id::BlockIndex => "blockindex",
        Id::WitnessSchedule => "witnessschedule",
        Id::DelegatedResourceAccountIndex => "delegatedresourceaccountindex",
    }
}

/// Parse a `store` param into an `UndoStoreId`: either a variant NAME
/// (case-insensitive, e.g. `accounts`, `storagerow`, `code`) or its numeric
/// discriminant (`0..=25`). The numeric form goes through `UndoStoreId::from_u8`
/// so the accepted range stays in lockstep with the enum.
fn store_from_name(s: &str) -> Result<UndoStoreId, String> {
    let t = s.trim();
    if let Ok(n) = t.parse::<u8>() {
        return UndoStoreId::from_u8(n)
            .ok_or_else(|| format!("unknown store discriminant: {n} (valid range 0..=25)"));
    }
    use UndoStoreId as Id;
    let id = match t.to_ascii_lowercase().as_str() {
        "accounts" => Id::Accounts,
        "witnesses" => Id::Witnesses,
        "votes" => Id::Votes,
        "delegation" => Id::Delegation,
        "delegatedresources" => Id::DelegatedResources,
        "dynprops" => Id::DynProps,
        "proposals" => Id::Proposals,
        "nameindex" => Id::NameIndex,
        "idindex" => Id::IdIndex,
        "assetv1" => Id::AssetV1,
        "assetv2" => Id::AssetV2,
        "contracts" => Id::Contracts,
        "abi" => Id::Abi,
        "exchangev1" => Id::ExchangeV1,
        "exchangev2" => Id::ExchangeV2,
        "marketorders" => Id::MarketOrders,
        "marketaccount" => Id::MarketAccount,
        "accountasset" => Id::AccountAsset,
        "nullifiers" => Id::Nullifiers,
        "merkletrees" => Id::MerkleTrees,
        "code" => Id::Code,
        "storagerow" => Id::StorageRow,
        "contractstate" => Id::ContractState,
        "blockindex" => Id::BlockIndex,
        "witnessschedule" => Id::WitnessSchedule,
        "delegatedresourceaccountindex" => Id::DelegatedResourceAccountIndex,
        other => return Err(format!("unknown store name: {other}")),
    };
    Ok(id)
}

/// Decode a `0x`-optional hex string into raw bytes.
fn parse_hex_key(s: &str) -> Result<Vec<u8>, String> {
    let s = s.trim();
    let stripped = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
    hex::decode(stripped).map_err(|e| format!("bad hex key: {e}"))
}

/// What a proof is asked for.
enum Wanted {
    Row(UndoStoreId, Vec<u8>),
    /// A slot of a contract's storage. Under which key its row lies depends on the
    /// state, so that is found out at the root the proof is made for.
    Slot(Address, [u8; 32]),
}

/// What a `/proof` request names. `field` reads a param from the body (when
/// present) else the query string (body wins, mirroring the archive handlers).
fn wanted(field: impl Fn(&str) -> Option<String>) -> Result<Wanted, String> {
    // Sugar 1: `account=<T-addr|41-hex>` ⇒ Accounts store, 21-byte raw key.
    if let Some(account) = field("account") {
        return Ok(Wanted::Row(UndoStoreId::Accounts, parse_tron_address(&account)?.to_vec()));
    }
    // Sugar 2: `address`+`slot` ⇒ the slot's row in the StorageRow store.
    match (field("address"), field("slot")) {
        (Some(address), Some(slot)) => {
            let contract = Address::from_raw(parse_tron_address(&address)?);
            let slot = slot.trim();
            let digits = slot.strip_prefix("0x").or_else(|| slot.strip_prefix("0X")).unwrap_or(slot);
            let slot = crate::methods::word_of(digits, "slot").map_err(|e| e.message)?;
            return Ok(Wanted::Slot(contract, slot));
        }
        (Some(_), None) => return Err("'address' requires 'slot' (contract storage sugar)".into()),
        (None, Some(_)) => return Err("'slot' requires 'address' (contract storage sugar)".into()),
        (None, None) => {}
    }
    // Explicit form: `store` (name or discriminant) + `key` (raw hex).
    let store = store_from_name(&field("store").ok_or("missing 'store' parameter")?)?;
    let key = parse_hex_key(&field("key").ok_or("missing 'key' parameter")?)?;
    if !tron_chainbase::is_state(store) {
        return Err(format!("the store '{}' is not part of the state hash", store_name(store)));
    }
    if !tron_chainbase::is_compared(store, &key) {
        return Err("the value of this row is not part of the state hash".into());
    }
    Ok(Wanted::Row(store, key))
}

type Answer = (StatusCode, Json<Value>);

/// The keys a contract's slot can lie under in this tree, in the order the
/// virtual machine reads them: the 48-byte one, which a slot gets when it is
/// written under `ALLOW_OPTIMIZE_TVM_STORAGE`, and the older one of 32 bytes.
///
/// They are made of the contract's row and of two settings, and those this node
/// holds as its head has them, some blocks above the tree's. So the tree has to
/// have each of them just so; if one is another by now, there is no telling.
fn slot_keys(
    state: &RpcState,
    tree: &TreeView<'_>,
    contract: &Address,
    slot: &[u8; 32],
) -> Result<Result<Vec<Vec<u8>>, Answer>, CommitmentError> {
    if tree.has(UndoStoreId::Contracts, contract.as_bytes(), None)? {
        let none = format!("no contract at this address after block {}", tree.at.height);
        return Ok(Err(err_response(StatusCode::NOT_FOUND, none)));
    }
    let unreadable = |e: tron_chainbase::StoreError| CommitmentError::Backend(e.to_string());
    let row = match &state.contracts {
        Some(contracts) => contracts.get_raw(contract).map_err(unreadable)?,
        None => None,
    };
    let mut same = tree.has(UndoStoreId::Contracts, contract.as_bytes(), row.as_deref())?;
    // `DynamicPropertiesStore::allow_tvm_storage_optimization`, but of the very bytes
    // the tree is asked about: another read could give others.
    let mut optimized = false;
    for setting in [keys::ALLOW_OPTIMIZE_TVM_STORAGE, keys::ALLOW_OPTIMIZE_TVM_STORAGE_KEY] {
        let value = state.dyn_props.try_get_bytes(setting).map_err(unreadable)?;
        same &= tree.has(UndoStoreId::DynProps, setting, value.as_deref())?;
        optimized |= value.is_some_and(|value| DynamicPropertiesStore::long_of(&value) == 1);
    }
    let (true, Some(row)) = (same, row) else {
        let changed = format!(
            "the contract or the layout of storage changed after block {}, which the hash is of: \
             ask again in a minute, or name the row by store and key",
            tree.at.height
        );
        return Ok(Err(err_response(StatusCode::SERVICE_UNAVAILABLE, changed)));
    };
    let made = tron_proto::decode_lenient::<tron_proto::SmartContract>(row.as_slice())
        .map_err(|e| CommitmentError::Backend(e.to_string()))?;
    let (addr_hash, v1) = crate::methods::storage_layout(contract, &made);
    let mut keys = vec![StorageRowStore::compose_key_with_addr_hash(&addr_hash, slot, v1).to_vec()];
    if optimized {
        keys.insert(0, StorageRowStore::new_row_key(&addr_hash, slot).to_vec());
    }
    Ok(Ok(keys))
}

fn checkpoint_json(at: &Checkpoint) -> Value {
    json!({ "height": at.height, "block": hex0x(&at.block), "root": hex0x(&at.tree.hash), "rows": at.tree.rows })
}

/// One key with its proof: the way to its place in the tree, and what is there. The
/// tree has only the hash of a value; the value itself a client has from elsewhere.
fn proof_json((key, proof): &(Vec<u8>, Proof)) -> Value {
    let mut data = json!({
        "key": hex0x(key),
        "leaf_path": hex0x(&proof.path),
        "siblings": proof.siblings.iter().map(|hash| hex0x(hash)).collect::<Vec<_>>(),
    });
    match &proof.end {
        End::Row(value) => data["value_hash"] = json!(hex0x(value)),
        End::Other((path, value)) => {
            data["neighbour"] = json!({ "leaf_path": hex0x(path), "value_hash": hex0x(value) });
        }
        End::Nothing => {}
    }
    data
}

/// The answer for a row by the keys it can lie under, tried in this order up to
/// the one that has it. The first part of the answer is about that key or, with
/// no row at all, the first; `not_under` proves that it is under none of the rest.
fn proof_data(at: &Checkpoint, store: UndoStoreId, mut tried: Vec<(Vec<u8>, Proof)>) -> Value {
    let found = tried.iter().position(|(_, proof)| matches!(proof.end, End::Row(_)));
    let mut data = proof_json(&tried.remove(found.unwrap_or(0)));
    data["height"] = json!(at.height);
    data["block"] = json!(hex0x(&at.block));
    data["root"] = json!(hex0x(&at.tree.hash));
    data["store"] = json!(store_name(store));
    data["included"] = json!(found.is_some());
    if !tried.is_empty() {
        data["not_under"] = tried.iter().map(proof_json).collect();
    }
    data
}

/// `GET /v1/commitment/root`: the hash of the state after the last final block whose
/// number divides by [`COMMITMENT_EVERY`], or with `height` after an earlier one.
fn commitment_root(State(state): State<RpcState>, Query(q): Query<HashMap<String, String>>) -> Answer {
    let reader = get_commitment!(state);
    let height = match q.get("height").map(|height| height.trim().parse::<i64>()).transpose() {
        Ok(height) => height,
        Err(_) => return err_response(StatusCode::BAD_REQUEST, "'height' is not the number of a block"),
    };
    let root = reader.view(|tree| match height {
        None => Ok(Some(tree.at)),
        Some(height) => tree.root_after(height),
    });
    match root {
        Ok(Some(Some(at))) => (StatusCode::OK, Json(json!({ "success": true, "data": checkpoint_json(&at) }))),
        Ok(Some(None)) => err_response(
            StatusCode::NOT_FOUND,
            format!(
                "no hash of the state after this block: a node has those it has made, of blocks whose number divides by \
                 {COMMITMENT_EVERY}, but not of each of them, and keeps them for {} blocks; /v1/commitment/roots lists \
                 the blocks",
                tron_index::ROOTS_KEPT
            ),
        ),
        Ok(None) => commitment_not_ready(),
        Err(e) => internal_error_response("commitment root", e),
    }
}

/// `GET /v1/commitment/roots`: the blocks that [`commitment_root`] has a hash for, from
/// the earliest on. A node that had to catch up has made none for the blocks between,
/// so two nodes are compared at a block that both of them list.
fn commitment_roots(State(state): State<RpcState>) -> Answer {
    let reader = get_commitment!(state);
    match reader.view(|tree| tree.heights()) {
        Ok(Some(heights)) => (StatusCode::OK, Json(json!({ "success": true, "data": { "heights": heights } }))),
        Ok(None) => commitment_not_ready(),
        Err(e) => internal_error_response("commitment roots", e),
    }
}

/// `GET /v1/commitment/status`: the block the hash is of, the head and the last final
/// block as the builder last saw them and, while the state is gone through for the
/// first time, how far that is.
fn commitment_status(State(state): State<RpcState>) -> Answer {
    let reader = get_commitment!(state);
    match reader.status() {
        Ok(status) => (
            StatusCode::OK,
            Json(json!({
                "success": true,
                "data": {
                    "head": status.head,
                    "last_final": status.last_final,
                    "tree": status.at.as_ref().map(checkpoint_json),
                    "first_pass": status.pass_rows.map(|rows| json!({ "rows_read": rows })),
                },
            })),
        ),
        Err(e) => internal_error_response("commitment status", e),
    }
}

/// `GET|POST /v1/commitment/proof`: that a row is in the state the hash is of, or that
/// it is not. The row is named by `store` (its name or number) and `key` (in hex), by
/// `account`, or by `address` and `slot`; in the query, or in a JSON body, which wins.
/// How a client checks the answer is in docs/state-root.md.
fn commitment_proof(
    State(state): State<RpcState>,
    Query(q): Query<HashMap<String, String>>,
    body: Option<Json<Value>>,
) -> Answer {
    let reader = get_commitment!(state);
    let body = body.map(|Json(b)| b);
    let field = |name: &str| -> Option<String> {
        body.as_ref()
            .and_then(|b| b.get(name))
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .or_else(|| q.get(name).cloned())
    };
    let wanted = match wanted(field) {
        Ok(wanted) => wanted,
        Err(e) => return err_response(StatusCode::BAD_REQUEST, e),
    };
    let answer = reader.view(|tree| {
        let (store, keys) = match &wanted {
            Wanted::Row(store, key) => (*store, vec![key.clone()]),
            Wanted::Slot(contract, slot) => match slot_keys(&state, tree, contract, slot)? {
                Ok(keys) => (UndoStoreId::StorageRow, keys),
                Err(refused) => return Ok(Err(refused)),
            },
        };
        let mut tried = Vec::with_capacity(keys.len());
        for key in keys {
            let proof = tree.prove(store, &key)?;
            let found = matches!(proof.end, End::Row(_));
            tried.push((key, proof));
            if found {
                break;
            }
        }
        Ok(Ok(proof_data(&tree.at, store, tried)))
    });
    match answer {
        Ok(Some(Ok(data))) => (StatusCode::OK, Json(json!({ "success": true, "data": data }))),
        Ok(Some(Err(refused))) => refused,
        Ok(None) => commitment_not_ready(),
        Err(e) => internal_error_response("commitment proof", e),
    }
}

#[cfg(test)]
mod archive_tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    use tron_chainbase::MemBackend;
    use tron_index::ArchiveWriter;

    fn mem() -> Arc<dyn KvBackend> {
        Arc::new(MemBackend::new())
    }

    /// A fresh `RpcState` with no archive attached.
    fn fresh_state() -> RpcState {
        RpcState::new(mem(), mem(), mem(), mem(), mem(), 11_111)
    }

    /// A `RpcState` whose archive covers `[base, base + 1]`. The
    /// writer's first captured block sets `base = head = height - 1`,
    /// then advances `head` to `height`; capturing block `base + 1`
    /// over empty deltas therefore yields coverage `[base, base + 1]`.
    /// Live backends are empty `MemBackend`s, so every at-height read
    /// falls through to "absent".
    fn state_with_archive(base: i64) -> RpcState {
        let archive_backend = mem();
        let writer = ArchiveWriter::new(archive_backend.clone(), None, Vec::new());
        writer.check_or_init().expect("init archive");
        writer.on_block_applied(base + 1, Some(&[])).expect("capture");
        let reader = ArchiveReader::at_rest(archive_backend);
        assert_eq!(reader.coverage().unwrap(), Some((base, base + 1)));
        // One live backend per store the at-height views might touch;
        // empty MemBackends are enough to exercise routing + coverage.
        let backends: Vec<(UndoStoreId, Arc<dyn KvBackend>)> = [
            UndoStoreId::Accounts,
            UndoStoreId::DynProps,
            UndoStoreId::StorageRow,
            UndoStoreId::Code,
            UndoStoreId::Contracts,
        ]
        .iter()
        .map(|id| (*id, mem()))
        .collect();
        fresh_state().with_archive(ArchiveApiState::new(reader, backends))
    }

    async fn get(state: RpcState, uri: &str) -> (StatusCode, Value) {
        let app = crate::http_rest::router(state);
        let resp = app
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, json)
    }

    #[test]
    fn rpc_error_status_mapping() {
        use crate::methods::RpcError;
        assert_eq!(
            rpc_error_response(RpcError::invalid_params("x")).0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            rpc_error_response(RpcError::invalid_request("x")).0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            rpc_error_response(RpcError::internal("x")).0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        // The clean message is surfaced, not the `{:?}` struct dump.
        let (_, body) = rpc_error_response(RpcError::invalid_params("bad slot"));
        assert_eq!(body.0["error"], "bad slot");
    }

    #[tokio::test]
    async fn archive_disabled_returns_501_on_every_route() {
        for uri in [
            "/v1/archive/coverage",
            "/v1/archive/account?address=410000000000000000000000000000000000000000&block=5",
            "/v1/archive/accountresource?address=410000000000000000000000000000000000000000&block=5",
            "/v1/archive/storage?address=410000000000000000000000000000000000000000&slot=0x0&block=5",
        ] {
            let (status, body) = get(fresh_state(), uri).await;
            assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "uri={uri}");
            assert_eq!(body["success"], Value::Bool(false), "uri={uri}");
        }
    }

    #[tokio::test]
    async fn coverage_endpoint_reports_the_window() {
        let (status, body) = get(state_with_archive(100), "/v1/archive/coverage").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["success"], Value::Bool(true));
        assert_eq!(body["data"]["base"], 100);
        assert_eq!(body["data"]["head"], 101);
        assert_eq!(body["data"]["blocks"], 2);
    }

    /// Every route says why there is no answer, and that it is worth to ask again.
    #[tokio::test]
    async fn a_closed_archive_names_the_reason_on_every_route() {
        let properties = mem();
        let writer = ArchiveWriter::new(mem(), None, vec![(UndoStoreId::DynProps, properties.clone())]);
        writer.check_or_init().unwrap();
        let id = [7; 32];
        let key = tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH;
        let delta = tron_index::DeltaRef { store: UndoStoreId::DynProps, key, before: None, after: Some(&id) };
        writer.on_block_applied(101, Some(&[delta])).unwrap();
        // The chain has a block more.
        let properties = tron_chainbase::DynamicPropertiesStore::new(properties);
        properties.save_latest_block_header_number(102);
        properties.save_latest_block_header_hash(&[8; 32]);
        writer.align_with_chain().unwrap();
        let backends = vec![(UndoStoreId::Accounts, mem()), (UndoStoreId::DynProps, mem())];
        let state = fresh_state().with_archive(ArchiveApiState::new(writer.reader(), backends));
        let of = "address=410000000000000000000000000000000000000000&block=101";
        for (uri, code) in [
            ("/v1/archive/coverage".to_string(), StatusCode::INTERNAL_SERVER_ERROR),
            (format!("/v1/archive/account?{of}"), StatusCode::INTERNAL_SERVER_ERROR),
            (format!("/v1/archive/accountresource?{of}"), StatusCode::INTERNAL_SERVER_ERROR),
            (format!("/v1/archive/storage?{of}&slot=0x0"), StatusCode::INTERNAL_SERVER_ERROR),
        ] {
            let (status, body) = get(state.clone(), &uri).await;
            assert_eq!(status, code, "{uri}: {body}");
            assert_eq!(body["error"], tron_index::IndexError::NotOfTheChain.to_string(), "{uri}");
        }
    }

    #[tokio::test]
    async fn out_of_range_block_is_rejected_with_the_window() {
        let addr = "410000000000000000000000000000000000000000";
        // Above head.
        let (status, body) =
            get(state_with_archive(100), &format!("/v1/archive/account?address={addr}&block=999")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["success"], Value::Bool(false));
        assert!(
            body["error"].as_str().unwrap().contains("[100, 101]"),
            "error names the window: {body:?}"
        );
        // Below base.
        let (status, _) =
            get(state_with_archive(100), &format!("/v1/archive/account?address={addr}&block=1")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn missing_required_params_are_400() {
        let st = state_with_archive(100);
        // Missing block.
        let (status, _) = get(
            st.clone(),
            "/v1/archive/account?address=410000000000000000000000000000000000000000",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        // Missing address.
        let (status, _) = get(st.clone(), "/v1/archive/account?block=100").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        // Storage missing slot.
        let (status, _) = get(
            st,
            "/v1/archive/storage?address=410000000000000000000000000000000000000000&block=100",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn in_range_account_read_succeeds_and_is_null_for_absent() {
        // Live backends are empty, so an in-range account read resolves
        // to an absent account — `get_account` returns JSON null. The
        // point is the route runs end-to-end at a historical height.
        let addr = "410000000000000000000000000000000000000000";
        let (status, body) =
            get(state_with_archive(100), &format!("/v1/archive/account?address={addr}&block=100")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["success"], Value::Bool(true));
        assert_eq!(body["block"], 100);
        assert_eq!(body["data"], Value::Null);
    }

    #[tokio::test]
    async fn in_range_storage_read_returns_zero_word_for_absent_slot() {
        let addr = "410000000000000000000000000000000000000000";
        // Slot accepted both as a `0x` QUANTITY and as bare hex.
        for slot in ["0x0", "0", "0x00000000000000000000000000000000000000000000000000000000000000ff"]
        {
            let uri = format!("/v1/archive/storage?address={addr}&slot={slot}&block=100");
            let (status, body) = get(state_with_archive(100), &uri).await;
            assert_eq!(status, StatusCode::OK, "slot={slot}");
            assert_eq!(body["success"], Value::Bool(true), "slot={slot}");
            // Absent slot → 32 zero bytes.
            assert_eq!(
                body["data"].as_str().unwrap(),
                "0x0000000000000000000000000000000000000000000000000000000000000000",
                "slot={slot}"
            );
        }
    }
}

#[cfg(test)]
mod commitment_tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use prost::Message as _;
    use tower::ServiceExt;
    use tron_chainbase::{KvError, MemBackend};
    use tron_chainbase::{BlockUndoRecord, BlockUndoStore, UndoEntry};
    use tron_crypto::keccak256;
    use tron_index::{Advance, CommitmentBuilder, CommitmentStore, StateSource};
    use UndoStoreId::{Accounts, Contracts, DynProps, StorageRow};

    fn mem() -> Arc<dyn KvBackend> {
        Arc::new(MemBackend::new())
    }

    /// A state with no tree.
    fn fresh_state() -> RpcState {
        RpcState::new(mem(), mem(), mem(), mem(), mem(), 11_111)
    }

    async fn get(state: RpcState, uri: &str) -> (StatusCode, Value) {
        let app = crate::http_rest::router(state);
        let resp = app
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, json)
    }

    async fn post(state: RpcState, uri: &str, body: Value) -> (StatusCode, Value) {
        let app = crate::http_rest::router(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, json)
    }

    fn bytes(value: &Value) -> Vec<u8> {
        hex::decode(value.as_str().expect("a text").strip_prefix("0x").expect("0x")).unwrap()
    }
    /// The hash a proof leads to, reckoned as a client does from the answer alone and
    /// the value it has for the row; none if the answer is not one about that row.
    fn leads_to(store: UndoStoreId, answer: &Value, value: Option<&[u8]>) -> Option<String> {
        let keccak = |parts: &[&[u8]]| keccak256(&parts.concat());
        let path = keccak(&[&[store as u8], &bytes(&answer["key"])]);
        let siblings = answer["siblings"].as_array().unwrap();
        let bit = |path: &[u8], level: usize| path[level / 8] >> (7 - level % 8) & 1 == 1;
        let mut hash = match (value, answer.get("neighbour")) {
            (Some(value), None) => keccak(&[&[0], &path, &keccak(&[value])]),
            (None, None) => [0; 32],
            (None, Some(other)) => {
                let at = bytes(&other["leaf_path"]);
                if at == path || (0..siblings.len()).any(|level| bit(&at, level) != bit(&path, level)) {
                    return None;
                }
                keccak(&[&[0], &at, &bytes(&other["value_hash"])])
            }
            (Some(_), Some(_)) => return None,
        };
        for (level, other) in siblings.iter().enumerate().rev() {
            let other = bytes(other);
            hash = if bit(&path, level) { keccak(&[&[1], &other, &hash]) } else { keccak(&[&[1], &hash, &other]) };
        }
        Some(hex0x(&hash))
    }

    #[test]
    fn store_name_parsing_round_trips_names_and_discriminants() {
        for n in 0u8..=25 {
            let id = UndoStoreId::from_u8(n).unwrap();
            // Name round-trips through the parser.
            assert_eq!(store_from_name(store_name(id)).unwrap(), id);
            // Numeric discriminant parses to the same variant.
            assert_eq!(store_from_name(&n.to_string()).unwrap(), id);
        }
        // Case-insensitive names.
        assert_eq!(store_from_name("ACCOUNTS").unwrap(), UndoStoreId::Accounts);
        assert_eq!(store_from_name("StorageRow").unwrap(), UndoStoreId::StorageRow);
        // Out-of-range discriminant and unknown name are errors.
        assert!(store_from_name("26").is_err());
        assert!(store_from_name("nope").is_err());
    }

    /// A node with its tree. What a block writes is in the node's stores at once, and
    /// in the tree after [`Chain::tree`].
    struct Chain {
        state: RpcState,
        stores: Vec<(UndoStoreId, Arc<dyn KvBackend>)>,
        undo: Arc<dyn KvBackend>,
        tree: CommitmentBuilder,
        /// The database of the tree.
        kept: Arc<dyn KvBackend>,
        head: i64,
        dir: tempfile::TempDir,
    }
    type Row<'a> = (UndoStoreId, &'a [u8], Option<&'a [u8]>);
    impl Chain {
        fn new() -> Self {
            let undo = mem();
            let stores: Vec<_> = (0..=u8::MAX).map_while(UndoStoreId::from_u8).map(|id| (id, mem())).collect();
            let store = |id: UndoStoreId| stores[id as usize].1.clone();
            let (dir, kept) = (tempfile::tempdir().unwrap(), mem());
            let tree = Self::builder(&stores, &undo, &kept, &dir);
            let mut state = fresh_state().with_commitment(tree.reader());
            state.contracts = Some(Arc::new(tron_chainbase::ContractStore::new(store(Contracts))));
            state.storage = Some(Arc::new(StorageRowStore::new(store(StorageRow))));
            state.dyn_props = Arc::new(DynamicPropertiesStore::new(store(DynProps)));
            Self { state, stores, undo, tree, kept, head: 0, dir }
        }
        fn builder(
            stores: &[(UndoStoreId, Arc<dyn KvBackend>)],
            undo: &Arc<dyn KvBackend>,
            kept: &Arc<dyn KvBackend>,
            dir: &tempfile::TempDir,
        ) -> CommitmentBuilder {
            let kept = kept.clone();
            let kept = CommitmentStore::new(dir.path().join("commitment"), move |_| Ok(kept.clone())).unwrap();
            let source =
                StateSource { stores: stores.to_vec(), undo: undo.clone(), between_blocks: Box::new(|run| run()) };
            CommitmentBuilder::new(source, kept, Arc::default())
        }
        /// The node stopped and started again.
        fn restart(&mut self) {
            self.tree = Self::builder(&self.stores, &self.undo, &self.kept, &self.dir);
            self.state = self.state.clone().with_commitment(self.tree.reader());
        }
        /// The id of a block, which begins with its height.
        fn id_of(height: i64) -> [u8; 32] {
            let mut id = [7; 32];
            id[..8].copy_from_slice(&height.to_be_bytes());
            id
        }
        fn block(&mut self, rows: &[Row<'_>]) {
            self.head += 1;
            let (height, id) = (self.head.to_be_bytes(), Self::id_of(self.head));
            let own: [Row<'_>; 2] = [
                (UndoStoreId::BlockIndex, &height, Some(&id)),
                (DynProps, keys::LATEST_BLOCK_HEADER_NUMBER, Some(&height)),
            ];
            let mut record = BlockUndoRecord::new();
            for (store, key, value) in rows.iter().chain(&own) {
                let backend = &self.stores[*store as usize].1;
                record.push(UndoEntry { store: *store, key: key.to_vec(), before: backend.get(key).unwrap() });
                match value {
                    Some(value) => backend.put(key, value).unwrap(),
                    None => backend.delete(key).unwrap(),
                }
            }
            BlockUndoStore::new(self.undo.clone()).put(self.head, &record).unwrap();
        }
        /// The tree goes on to the next block it can be of, the head now, final.
        fn tree(&mut self) {
            while {
                self.block(&[]);
                self.head % COMMITMENT_EVERY != 0
            } {}
            self.stores[DynProps as usize].1.put(keys::LATEST_SOLIDIFIED_BLOCK_NUM, &self.head.to_be_bytes()).unwrap();
            let (Advance::Passed(at) | Advance::Stepped(at)) = self.tree.advance(true).unwrap() else { panic!() };
            assert_eq!(at.height, self.head);
        }
        async fn proof(&self, query: &str) -> (StatusCode, Value) {
            get(self.state.clone(), &format!("/v1/commitment/proof?{query}")).await
        }
        async fn root(&self, query: &str) -> (StatusCode, Value) {
            get(self.state.clone(), &format!("/v1/commitment/root{query}")).await
        }
    }

    const MADE: &str = "41a614f803b6fd780986a42c78ec9c7f77e6ded13c";
    /// A contract made by CREATE2, of the first version, so that everything its row
    /// can say about its storage counts: the row, and the keys of slot 7, the newer
    /// one first.
    fn made_by_create2() -> ([u8; 21], Vec<u8>, [Vec<u8>; 2]) {
        let address = parse_tron_address(MADE).unwrap();
        let row = tron_proto::SmartContract { version: 1, trx_hash: vec![7; 32], ..Default::default() };
        let hash = StorageRowStore::addr_hash(&Address::from_raw(address), &[7; 32]);
        let mut slot = [0u8; 32];
        slot[31] = 7;
        let keys = [
            StorageRowStore::new_row_key(&hash, &slot).to_vec(),
            StorageRowStore::compose_key_with_addr_hash(&hash, &slot, true).to_vec(),
        ];
        (address, row.encode_to_vec(), keys)
    }
    const ON: &[u8] = &1i64.to_be_bytes();

    #[tokio::test]
    async fn a_slot_is_proved_by_the_row_the_virtual_machine_reads() {
        let (address, row, [newer, older]) = made_by_create2();
        let (seven, nine) = ([7u8; 32], [9u8; 32]);
        // The setting, what lies under either key; the key of the answer, and the
        // one that is proved to be empty as well.
        for (optimized, under_newer, under_older, named, value, not_under) in [
            (false, None, Some(seven), &older, Some(seven), None),
            (false, None, None, &older, None, None),
            (true, None, Some(seven), &older, Some(seven), Some(&newer)),
            (true, Some(nine), Some(seven), &newer, Some(nine), None),
            (true, None, None, &newer, None, Some(&older)),
        ] {
            let mut chain = Chain::new();
            let mut rows = vec![(Contracts, &address[..], Some(&row[..]))];
            if optimized {
                rows.push((DynProps, keys::ALLOW_OPTIMIZE_TVM_STORAGE_KEY, Some(ON)));
            }
            for (key, value) in [(&newer, &under_newer), (&older, &under_older)] {
                rows.extend(value.as_ref().map(|v| (StorageRow, &key[..], Some(&v[..]))));
            }
            chain.block(&rows);
            chain.tree();
            for slot in ["0x7", "7", "0X07"] {
                let (status, body) = chain.proof(&format!("address={MADE}&slot={slot}")).await;
                assert_eq!(status, StatusCode::OK, "{body}");
                let data = &body["data"];
                assert_eq!((&data["height"], &data["block"]), (&json!(20), &json!(hex0x(&Chain::id_of(20)))));
                assert_eq!((&data["store"], &data["key"]), (&json!("storagerow"), &json!(hex0x(named))));
                assert_eq!(data["included"], json!(value.is_some()));
                let root = data["root"].as_str().map(str::to_owned);
                assert_eq!(leads_to(StorageRow, data, value.as_ref().map(|v| &v[..])), root);
                match not_under {
                    None => assert_eq!(data.get("not_under"), None),
                    Some(key) => {
                        assert_eq!(data["not_under"].as_array().unwrap().len(), 1);
                        let other = &data["not_under"][0];
                        assert_eq!((&other["key"], other.get("value_hash")), (&json!(hex0x(key)), None));
                        assert_eq!(leads_to(StorageRow, other, None), root);
                    }
                }
            }
            // eth_getStorageAt reads the same row.
            let read = crate::methods::eth_get_storage_at(&json!([MADE, "0x7", "latest"]), &chain.state);
            assert_eq!(read.unwrap(), json!(hex0x(&value.unwrap_or_default())));
        }
    }

    /// The tree is some blocks behind the head, and which key a slot lies under is a
    /// matter of the state after its block.
    #[tokio::test]
    async fn a_slot_is_not_looked_up_by_what_came_after_the_root() {
        let (address, row, [newer, older]) = made_by_create2();
        let (seven, slot) = ([7u8; 32], format!("address={MADE}&slot=0x7"));
        let refused = |(status, body): (StatusCode, Value)| (status, body["error"].as_str().unwrap_or_default().to_owned());

        // The contract destroys itself in block 21; its rows stay.
        let mut chain = Chain::new();
        chain.block(&[
            (Contracts, &address, Some(&row)),
            (DynProps, keys::ALLOW_OPTIMIZE_TVM_STORAGE_KEY, Some(ON)),
            (StorageRow, &newer, Some(&seven)),
        ]);
        chain.tree();
        chain.block(&[(Contracts, &address, None)]);
        let by_key = format!("store=storagerow&key={}", hex0x(&newer));
        assert_eq!(chain.proof(&by_key).await.1["data"]["height"], 20);
        let (status, error) = refused(chain.proof(&slot).await);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(error.contains("changed after block 20"), "{error}");
        chain.tree();
        let (status, error) = refused(chain.proof(&slot).await);
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(error.contains("no contract at this address after block 40"), "{error}");
        // Made anew in block 41, it is not in the tree of block 40 yet.
        chain.block(&[(Contracts, &address, Some(&row))]);
        assert_eq!(chain.proof(&slot).await.0, StatusCode::NOT_FOUND);
        assert_eq!(chain.proof(&by_key).await.1["data"]["included"], true);

        // The setting is switched on in block 21, and the slot moves to its newer key.
        let mut chain = Chain::new();
        chain.block(&[(Contracts, &address, Some(&row)), (StorageRow, &older, Some(&seven))]);
        chain.tree();
        chain.block(&[
            (DynProps, keys::ALLOW_OPTIMIZE_TVM_STORAGE_KEY, Some(ON)),
            (StorageRow, &older, None),
            (StorageRow, &newer, Some(&seven)),
        ]);
        assert_eq!(chain.proof(&slot).await.0, StatusCode::SERVICE_UNAVAILABLE);
        chain.tree();
        let (status, body) = chain.proof(&slot).await;
        assert_eq!((status, &body["data"]["height"]), (StatusCode::OK, &json!(40)));
        assert_eq!((&body["data"]["key"], &body["data"]["included"]), (&json!(hex0x(&newer)), &json!(true)));
    }

    /// The settings of a node whose first read of one of them gives something else
    /// than the reads after it.
    struct OtherAtFirst {
        settings: Arc<dyn KvBackend>,
        first: std::sync::Mutex<Option<(&'static [u8], Result<Option<Vec<u8>>, KvError>)>>,
    }
    impl KvBackend for OtherAtFirst {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
            match self.first.lock().unwrap().take_if(|(of, _)| *of == key) {
                Some((_, read)) => read,
                None => self.settings.get(key),
            }
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
            self.settings.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), KvError> {
            self.settings.delete(key)
        }
    }
    /// Asks twice for a slot that lies under its newer key, as the setting in the
    /// tree has it, on a node whose first read of the setting gives `first`.
    async fn slot_with(setting: &'static [u8], first: Result<Option<Vec<u8>>, KvError>) -> [(StatusCode, Value); 2] {
        let (address, row, [newer, _]) = made_by_create2();
        let mut chain = Chain::new();
        chain.block(&[
            (Contracts, &address, Some(&row)),
            (DynProps, setting, Some(ON)),
            (StorageRow, &newer, Some(&[7; 32])),
        ]);
        chain.tree();
        let settings = chain.stores[DynProps as usize].1.clone();
        let settings = OtherAtFirst { settings, first: Some((setting, first)).into() };
        chain.state.dyn_props = Arc::new(DynamicPropertiesStore::new(Arc::new(settings)));
        let slot = format!("address={MADE}&slot=0x7");
        [chain.proof(&slot).await, chain.proof(&slot).await]
    }
    const SETTINGS: [&[u8]; 2] = [keys::ALLOW_OPTIMIZE_TVM_STORAGE, keys::ALLOW_OPTIMIZE_TVM_STORAGE_KEY];

    /// While blocks are taken back and others applied, a setting can be another one a
    /// moment later. A slot that is there is never said to be missing for that.
    #[tokio::test]
    async fn a_slot_is_looked_up_by_the_setting_that_the_tree_confirmed() {
        for setting in SETTINGS {
            for first in [None, Some(0i64.to_be_bytes().to_vec())] {
                let [first, second] = slot_with(setting, Ok(first)).await;
                assert_eq!(first.0, StatusCode::SERVICE_UNAVAILABLE, "{}", first.1);
                assert_eq!((second.0, &second.1["data"]["included"]), (StatusCode::OK, &json!(true)));
            }
        }
    }

    #[tokio::test]
    async fn a_setting_that_cannot_be_read_is_answered_as_a_failure() {
        for setting in SETTINGS {
            let [first, second] = slot_with(setting, Err(KvError::Backend("no such disk".into()))).await;
            assert_eq!((first.0, &first.1["error"]), (StatusCode::INTERNAL_SERVER_ERROR, &json!("internal server error")));
            assert_eq!((second.0, &second.1["data"]["included"]), (StatusCode::OK, &json!(true)));
        }
    }

    #[tokio::test]
    async fn disabled_returns_501_on_every_route() {
        for uri in [
            "/v1/commitment/root",
            "/v1/commitment/roots",
            "/v1/commitment/status",
            "/v1/commitment/proof?store=accounts&key=0x00",
        ] {
            let (status, body) = get(fresh_state(), uri).await;
            assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "uri={uri}");
            assert_eq!(body["success"], Value::Bool(false), "uri={uri}");
            assert!(
                body["error"]
                    .as_str()
                    .unwrap()
                    .contains("[index.commitment] enabled = true"),
                "uri={uri}: {body:?}"
            );
        }
    }

    #[tokio::test]
    async fn the_hash_is_told_for_the_last_final_block_and_for_earlier_ones() {
        let mut chain = Chain::new();
        chain.block(&[(Accounts, b"a", Some(b"1"))]);
        let status = |state: RpcState| async { get(state, "/v1/commitment/status").await.1["data"].take() };
        for answer in [chain.root("").await, chain.proof("store=accounts&key=0x00").await] {
            assert_eq!(answer.0, StatusCode::SERVICE_UNAVAILABLE);
            assert!(answer.1["error"].as_str().unwrap().contains("not ready"));
        }
        let nothing = json!({ "head": null, "last_final": null, "tree": null, "first_pass": null });
        assert_eq!(status(chain.state.clone()).await, nothing);

        chain.tree();
        let (code, first) = chain.root("").await;
        assert_eq!((code, &first["success"]), (StatusCode::OK, &json!(true)));
        // The account and the number of the head; that of the last final block is left out.
        let expected = json!({
            "height": 20, "block": hex0x(&Chain::id_of(20)), "root": first["data"]["root"], "rows": 2
        });
        assert_eq!(first["data"], expected);
        chain.block(&[(Accounts, b"a", Some(b"2"))]);
        chain.tree();
        let (_, second) = chain.root("").await;
        assert_eq!(second["data"]["height"], 40);
        assert_ne!(second["data"]["root"], first["data"]["root"]);
        assert_eq!(chain.root("?height=20").await, (StatusCode::OK, first));
        assert_eq!(chain.root("?height=40").await, (StatusCode::OK, second.clone()));
        for (height, code) in [
            ("21", StatusCode::NOT_FOUND),
            ("60", StatusCode::NOT_FOUND),
            ("latest", StatusCode::BAD_REQUEST),
            ("", StatusCode::BAD_REQUEST),
        ] {
            assert_eq!(chain.root(&format!("?height={height}")).await.0, code, "{height}");
        }
        let expected = json!({ "head": 40, "last_final": 40, "tree": second["data"], "first_pass": null });
        assert_eq!(status(chain.state.clone()).await, expected);
    }

    /// After a start nothing is told of the tree of before, by any request, until its
    /// block is found on the chain; and never if it is not there.
    #[tokio::test]
    async fn the_hash_of_before_a_start_is_told_when_the_chain_has_its_block() {
        const ROUTES: [&str; 4] = ["root", "root?height=20", "roots", "proof?store=accounts&key=0x00"];
        let mut chain = Chain::new();
        chain.tree();
        chain.tree();
        let mut wrong = Vec::new();
        for (when, told) in [("running", true), ("started", false), ("looked", true), ("another chain", false)] {
            match when {
                "started" => chain.restart(),
                "looked" => assert_eq!(chain.tree.advance(false), Ok(Advance::Current)),
                "another chain" => {
                    let mut other = Chain::id_of(40);
                    other[31] = 8;
                    chain.stores[UndoStoreId::BlockIndex as usize].1.put(&40i64.to_be_bytes(), &other).unwrap();
                    assert!(matches!(chain.tree.advance(false), Ok(Advance::PassWanted(_))));
                }
                _ => {}
            }
            for route in ROUTES {
                let (code, body) = get(chain.state.clone(), &format!("/v1/commitment/{route}")).await;
                let expected = if told { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };
                let plain = body["error"].as_str().is_some_and(|why| why.contains("not ready"));
                if code != expected || plain == told {
                    wrong.push(format!("{when}, {route}: {code} {body}"));
                }
            }
            let (code, status) = get(chain.state.clone(), "/v1/commitment/status").await;
            if code != StatusCode::OK || status["data"]["tree"]["height"] != (if told { json!(40) } else { Value::Null }) {
                wrong.push(format!("{when}: {status}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// A node that had to go over several blocks at once has a hash of the last of
    /// them alone, and the list says which there are.
    #[tokio::test]
    async fn the_blocks_that_have_a_hash_are_listed() {
        let mut chain = Chain::new();
        chain.tree();
        (0..45).for_each(|_| chain.block(&[]));
        chain.tree();
        chain.tree();
        let (code, body) = get(chain.state.clone(), "/v1/commitment/roots").await;
        assert_eq!((code, &body["data"]), (StatusCode::OK, &json!({ "heights": [20, 80, 100] })));
        for height in [20, 80, 100] {
            assert_eq!(chain.root(&format!("?height={height}")).await.1["data"]["height"], height);
        }
        let (code, body) = chain.root("?height=60").await;
        assert_eq!(code, StatusCode::NOT_FOUND);
        assert!(body["error"].as_str().unwrap().contains("/v1/commitment/roots lists"), "{body}");
    }

    /// With what the answer says and the value the client has, and nothing else, the
    /// proof leads to the hash; with another value, or for a row that is there as if
    /// it were not, it does not.
    #[tokio::test]
    async fn a_proof_is_checked_by_the_answer_alone() {
        let mut chain = Chain::new();
        let keys: Vec<[u8; 21]> = (0..200).map(|n| std::array::from_fn(|i| if i == 0 { 0x41 } else { n })).collect();
        let value = |n: usize| format!("account {n}").into_bytes();
        let values: Vec<_> = (0..200).map(value).collect();
        let rows: Vec<Row<'_>> = keys.iter().zip(&values).map(|(key, value)| (Accounts, &key[..], Some(&value[..]))).collect();
        chain.block(&rows[..150]);
        chain.tree();
        let root = chain.root("").await.1["data"]["root"].as_str().unwrap().to_owned();
        let mut neighbours = 0;
        for (n, key) in keys.iter().enumerate() {
            let named = hex::encode(key);
            let queries = [format!("store=accounts&key={named}"), format!("store=0&key=0x{named}"), format!("account={named}")];
            let (code, body) = chain.proof(&queries[n % 3]).await;
            assert_eq!(code, StatusCode::OK, "{body}");
            let data = &body["data"];
            assert_eq!((&data["store"], &data["key"]), (&json!("accounts"), &json!(hex0x(key))));
            assert_eq!((data["root"].as_str(), &data["included"]), (Some(&root[..]), &json!(n < 150)));
            assert_eq!(bytes(&data["leaf_path"]), keccak256(&[&[0], &key[..]].concat()));
            let there = (n < 150).then(|| &values[n][..]);
            assert_eq!(leads_to(Accounts, data, there).as_ref(), Some(&root));
            assert_ne!(leads_to(Accounts, data, Some(b"another")).as_ref(), Some(&root));
            assert_eq!(data.get("value_hash").map(bytes), there.map(|value| keccak256(value).to_vec()));
            neighbours += usize::from(data.get("neighbour").is_some());
            if n < 150 {
                assert_ne!(leads_to(Accounts, data, None).as_ref(), Some(&root));
            }
        }
        assert!((1..50).contains(&neighbours), "{neighbours}: some end at another row, some at none");

        // The body wins over the query.
        let body = json!({ "store": "0", "key": hex0x(&keys[3]) });
        let (code, body) = post(chain.state.clone(), "/v1/commitment/proof?store=5&key=0x00", body).await;
        assert_eq!((code, &body["data"]["key"]), (StatusCode::OK, &json!(hex0x(&keys[3]))));
    }

    #[tokio::test]
    async fn bad_proof_inputs_are_400() {
        let mut chain = Chain::new();
        chain.tree();
        let last_final = format!("store=dynprops&key={}", hex0x(keys::LATEST_SOLIDIFIED_BLOCK_NUM));
        for (query, why) in [
            ("", "missing store and key"),
            ("store=accounts", "missing key"),
            ("key=0x00", "missing store"),
            ("store=bogus&key=0x00", "unknown store name"),
            ("store=99&key=0x00", "out-of-range discriminant"),
            ("store=accounts&key=0xzz", "malformed hex key"),
            ("account=not-an-address", "bad address"),
            ("address=410000000000000000000000000000000000000001", "address without slot"),
            ("address=410000000000000000000000000000000000000001&slot=0xzz", "malformed slot"),
            // Not in the tree, so that no row would be one it has not.
            ("store=blockindex&key=0x0000000000000001", "a store outside the state"),
            ("store=21&key=0x0000000000000001", "the same store by its number"),
            (&last_final, "a row that is not compared"),
        ] {
            let (status, body) = chain.proof(query).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{why}: {query}");
            assert_eq!(body["success"], Value::Bool(false), "{why}: {query}");
        }
    }
}

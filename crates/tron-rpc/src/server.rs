//! Axum-based HTTP transport for JSON-RPC.
//!
//! One POST endpoint at `/jsonrpc`, java-tron's path, and at `/`. It takes a
//! JSON-RPC 2.0 request or a batch of them, dispatches to method functions by
//! name, and answers as java-tron's `JsonRpcServlet` does.
//!
//! The dispatch table lives in this module; method implementations
//! live in [`crate::methods`].

use std::net::SocketAddr;

use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::header::CONTENT_TYPE,
    response::IntoResponse,
    routing::post,
    Router,
};
use serde_json::{json, Value};

use crate::methods::{self, RpcError};
use crate::state::RpcState;

/// The largest request taken, java-tron's `node.jsonrpc.maxMessageSize`.
const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;

/// java-tron's defaults for `node.jsonrpc.maxBatchSize` and `maxResponseSize`.
const LIMITS: Limits = Limits { calls: 100, answer_bytes: 25 * 1024 * 1024 };

#[derive(Clone, Copy)]
struct Limits {
    /// Calls in one batch.
    calls: usize,
    /// Bytes of one answer, a batch's as a whole.
    answer_bytes: usize,
}

/// Build an axum [`Router`] that handles JSON-RPC at `/`. When the
/// `RpcState` carries a pubsub broker, the router also mounts the
/// `/ws` WebSocket endpoint for `eth_subscribe`.
pub fn router(state: RpcState) -> Router {
    router_with_limits(
        state,
        crate::RateLimitRegistry::empty(),
        crate::GlobalRateLimiter::disabled(),
    )
}

/// [`router`] with rate-limit gating. java-tron's JSON-RPC endpoint is
/// an HTTP servlet behind the same `rate.limiter.http` filter chain
/// (component `JsonRpcServlet`) plus the node-wide GlobalRateLimiter —
/// we mirror that: a configured `jsonrpc` component limits every
/// JSON-RPC POST, and the global limiter applies regardless.
pub fn router_with_limits(
    state: RpcState,
    limits: crate::RateLimitRegistry,
    global: crate::GlobalRateLimiter,
) -> Router {
    let mut r = Router::new()
        .route("/", post(handle))
        .route("/jsonrpc", post(handle))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES));
    if state.pubsub.is_some() {
        r = r.route("/ws", axum::routing::get(crate::pubsub::ws_upgrade_handler));
    }
    let r = r.with_state(state);
    if limits.get("jsonrpc").is_none() && global.is_disabled() {
        return r;
    }
    r.layer(axum::middleware::from_fn_with_state(
        (limits, global),
        jsonrpc_rate_limit_middleware,
    ))
}

/// Whole-endpoint rate limit for JSON-RPC: one `jsonrpc` component
/// (matches java's `JsonRpcServlet` after servlet-suffix
/// normalization) + the global limiter. 429 on overrun.
async fn jsonrpc_rate_limit_middleware(
    axum::extract::State((reg, global)): axum::extract::State<(
        crate::RateLimitRegistry,
        crate::GlobalRateLimiter,
    )>,
    req: axum::http::Request<axum::body::Body>,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let ip = req
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|ci| ci.0.ip());
    let mut _guard = None;
    let component_ok = match reg.get("jsonrpc") {
        Some(limit) => {
            let (ok, guard) = limit.try_acquire(ip);
            _guard = guard;
            ok
        }
        None => true,
    };
    if !component_ok || !global.try_acquire(ip) {
        return (
            axum::http::StatusCode::TOO_MANY_REQUESTS,
            "rate limit exceeded",
        )
            .into_response();
    }
    let response = next.run(req).await;
    drop(_guard);
    response
}

/// Convenience: bind a TCP listener and serve the JSON-RPC API on
/// `addr` until the future is cancelled.
pub async fn serve(state: RpcState, addr: SocketAddr) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let app = router(state);
    axum::serve(listener, app.into_make_service()).await
}

/// Lightweight handle type so callers can hold onto the bound address
/// (e.g. when binding to port 0 to let the OS choose).
pub struct RpcServer {
    pub local_addr: SocketAddr,
    pub state: RpcState,
}

/// One handler for a call and for a batch. The type of the request's content is
/// not looked at, as in java-tron.
async fn handle(State(state): State<RpcState>, body: Bytes) -> impl IntoResponse {
    let answer = answer_request(&body, LIMITS, &|method, params| {
        let result = dispatch(method, params, &state);
        // Per-method counter — records both success and failure paths
        // so operators can spot a method that's erroring at a high rate.
        if let Some(m) = &state.metrics {
            m.record_rpc_request(method, result.is_ok());
        }
        result
    })
    .await;
    ([(CONTENT_TYPE, "application/json-rpc")], answer)
}

/// Methods that may read hundreds of blocks and more in one call. The changes of a
/// filter are as many blocks as have come since it was asked last.
const SCANS: [&str; 3] = ["eth_getLogs", "eth_getFilterLogs", "eth_getFilterChanges"];

/// Do the work of a call when it is its turn (see [`crate::blocking`]).
async fn run_call<T>(method: &str, work: impl FnOnce() -> T) -> T {
    if SCANS.contains(&method) {
        crate::blocking::run_scan(work).await
    } else {
        crate::blocking::run_blocking(work).await
    }
}

/// What a method gives back, and what is to be confirmed once the client gets it.
struct Outcome {
    value: Value,
    told: Option<methods::Told>,
}

impl From<Value> for Outcome {
    fn from(value: Value) -> Self {
        Self { value, told: None }
    }
}

type Call<'a> = &'a (dyn Fn(&str, &Value) -> Result<Outcome, RpcError> + Sync);

/// The answer to the body of a request (java `JsonRpcServlet.doPostInternal`).
/// It is empty if there were only notifications, calls without an `id`.
async fn answer_request(body: &[u8], limits: Limits, call: Call<'_>) -> String {
    let Ok(request) = serde_json::from_slice::<Value>(body) else {
        return refusal(-32700, "JSON parse error", None);
    };
    let too_large = |request: &Value| {
        let message = format!("Response exceeds the limit of {} bytes", limits.answer_bytes);
        refusal(-32003, &message, request.get("id"))
    };
    let Value::Array(requests) = request else {
        if let Some(reason) = invalid_request(&request) {
            return refusal(-32600, reason, request.get("id"));
        }
        let (answer, told) = answer_call(&request, call).await;
        if answer.len() > limits.answer_bytes {
            return too_large(&request);
        }
        confirm(told);
        return answer;
    };
    if requests.is_empty() {
        return refusal(-32600, "Invalid Request", None);
    }
    if requests.len() > limits.calls {
        let message =
            format!("Batch size {} exceeds the limit of {}", requests.len(), limits.calls);
        return format!("[{}]", refusal(-32005, &message, None));
    }

    // Call by call: a client that has left ends the batch at the next one.
    //
    // Once the answer is full nothing is run any more: every call that waits for
    // an answer is told so, however long that makes the whole.
    let mut answers = String::from("[");
    let mut full = false;
    for request in &requests {
        let invalid = invalid_request(request);
        let (mut answer, told) = match invalid {
            Some(reason) => (refusal(-32600, reason, request.get("id")), None),
            None if !full => answer_call(request, call).await,
            None if request.get("id").is_some() => (too_large(request), None),
            None => continue,
        };
        if answer.is_empty() {
            continue;
        }
        let comma = if answers.len() > 1 { "," } else { "" };
        if !full && answers.len() + comma.len() + answer.len() + "]".len() > limits.answer_bytes {
            full = true;
            if invalid.is_none() {
                answer = too_large(request);
            }
        } else {
            confirm(told);
        }
        answers.push_str(comma);
        answers.push_str(&answer);
    }
    if answers.len() == 1 {
        return String::new();
    }
    answers.push(']');
    answers
}

fn confirm(told: Option<methods::Told>) {
    if let Some(told) = told {
        told.confirm();
    }
}

/// Run one valid call. A notification that succeeds has no answer; one that
/// fails has, with `id: null`. The other part is to be confirmed when the answer is
/// given.
async fn answer_call(request: &Value, call: Call<'_>) -> (String, Option<methods::Told>) {
    let id = request.get("id");
    let method = request["method"].as_str().unwrap_or_default();
    run_call(method, || match call(method, request.get("params").unwrap_or(&Value::Null)) {
        Ok(_) if id.is_none() => (String::new(), None),
        Ok(Outcome { value, told }) => (json!({ "jsonrpc": "2.0", "id": id, "result": value }).to_string(), told),
        Err(err) => (json!({ "jsonrpc": "2.0", "id": id, "error": err.to_error_object() }).to_string(), None),
    })
    .await
}

/// An error of the request itself. An `id` that is neither a string nor a
/// number is given back as null.
fn refusal(code: i32, message: &str, id: Option<&Value>) -> String {
    let id = id.filter(|id| id.is_string() || id.is_number());
    json!({ "jsonrpc": "2.0", "error": { "code": code, "message": message }, "id": id }).to_string()
}

/// Why a request is no JSON-RPC 2.0 call, in java's words
/// (`JsonRpcRequestValidator.invalidRequestMessage`).
fn invalid_request(request: &Value) -> Option<&'static str> {
    const INVALID: Option<&str> = Some("Invalid Request");
    let Some(request) = request.as_object() else { return INVALID };
    if request.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Some("Invalid Request: jsonrpc must be \"2.0\"");
    }
    match request.get("id") {
        None | Some(Value::String(_)) => {}
        Some(Value::Number(id)) if id.is_i64() => {}
        Some(Value::Number(_)) => {
            return Some(
                "Invalid Request: numeric id must be an integer literal within the signed 64-bit range",
            )
        }
        Some(_) => return INVALID,
    }
    if !matches!(
        request.get("params"),
        None | Some(Value::Null | Value::Array(_) | Value::Object(_))
    ) {
        return INVALID;
    }
    match request.get("method").and_then(Value::as_str) {
        None | Some("") => INVALID,
        Some(_) => None,
    }
}

/// Build a dedicated metrics-only axum router that serves the
/// Prometheus exposition format at `/metrics`. Run on a separate
/// port from the main JSON-RPC so the two endpoints can be exposed
/// to different audiences (RPC public, metrics internal).
pub fn metrics_router(metrics: std::sync::Arc<crate::metrics::Metrics>) -> Router {
    Router::new()
        .route(
            "/metrics",
            axum::routing::get(move || {
                let m = metrics.clone();
                async move {
                    (
                        [(
                            axum::http::header::CONTENT_TYPE,
                            "text/plain; version=0.0.4; charset=utf-8",
                        )],
                        m.to_prometheus_text(),
                    )
                }
            }),
        )
}

/// Pub-visible alias of [`dispatch`] so [`crate::pubsub`]'s WS
/// handler can forward non-subscription requests through the same
/// method table. Keeps the WS surface identical to the HTTP one. An answer over
/// WS has no greatest size.
pub async fn ws_dispatch(method: &str, params: &Value, state: &RpcState) -> Result<Value, RpcError> {
    let Outcome { value, told } = run_call(method, || dispatch(method, params, state)).await?;
    confirm(told);
    Ok(value)
}

/// A method of java-tron gets its parameters as java-tron reads them, and its
/// errors carry the `data` java-tron's do.
fn dispatch(method: &str, params: &Value, state: &RpcState) -> Result<Outcome, RpcError> {
    let given = params.as_array().map_or(0, Vec::len);
    let Some(takes) = java_parameters(method, given) else {
        return run_method(method, params, state);
    };
    let params = read_parameters(takes, params)?;
    run_method(method, &params, state).map_err(|mut error| {
        if error.data.is_none() && error.code != -32603 {
            error.data = Some("{}".to_owned());
        }
        error
    })
}

/// What java-tron reads a parameter as.
enum Takes {
    Text,
    Flag,
    Number,
    List,
    Any,
    /// An object with fields of these names. Others are let through.
    Object(&'static [(&'static str, Takes)]),
}

/// The parameters of the methods this node has in common with java-tron (java
/// `TronJsonRpc`), except those java-tron only refuses and this node answers.
fn java_parameters(method: &str, given: usize) -> Option<&'static [Takes]> {
    use Takes::*;
    const CALL: Takes = Object(&[
        ("from", Text),
        ("to", Text),
        ("gas", Text),
        ("gasPrice", Text),
        ("value", Text),
        ("data", Text),
        ("input", Text),
        ("nonce", Text),
    ]);
    const BUILD: Takes = Object(&[
        ("from", Text),
        ("to", Text),
        ("gas", Text),
        ("gasPrice", Text),
        ("value", Text),
        ("data", Text),
        ("input", Text),
        ("nonce", Text),
        ("tokenId", Number),
        ("tokenValue", Number),
        ("abi", Text),
        ("consumeUserResourcePercent", Number),
        ("originEnergyLimit", Number),
        ("name", Text),
        ("permissionId", Number),
        ("extraData", Text),
        ("visible", Flag),
    ]);
    const FILTER: Takes = Object(&[
        ("fromBlock", Text),
        ("toBlock", Text),
        ("blockHash", Text),
        ("topics", List),
    ]);
    Some(match method {
        "web3_clientVersion" | "net_version" | "net_listening" | "net_peerCount" | "eth_chainId"
        | "eth_protocolVersion" | "eth_blockNumber" | "eth_gasPrice" | "eth_coinbase"
        | "eth_syncing" | "eth_mining" | "eth_hashrate" | "eth_accounts" | "eth_getWork"
        | "eth_getCompilers" | "eth_newBlockFilter" => &[],
        "web3_sha3" | "eth_getBlockTransactionCountByHash" | "eth_getBlockTransactionCountByNumber"
        | "eth_getTransactionByHash" | "eth_getTransactionReceipt" | "eth_getBlockReceipts"
        | "eth_getUncleCountByBlockHash" | "eth_getUncleCountByBlockNumber"
        | "eth_uninstallFilter" | "eth_getFilterChanges" | "eth_getFilterLogs"
        | "eth_compileSolidity" | "eth_compileLLL" | "eth_compileSerpent" => &[Text],
        "eth_getBlockByHash" | "eth_getBlockByNumber" => &[Text, Flag],
        "eth_getBalance" | "eth_getCode" | "eth_getTransactionByBlockHashAndIndex"
        | "eth_getTransactionByBlockNumberAndIndex" | "eth_getUncleByBlockHashAndIndex"
        | "eth_getUncleByBlockNumberAndIndex" | "eth_sign" | "eth_submitHashrate" => &[Text, Text],
        "eth_getStorageAt" | "eth_submitWork" => &[Text, Text, Text],
        "eth_call" => &[CALL, Any],
        // Libraries name a block here, which java-tron has no place for.
        "eth_estimateGas" if given == 2 => &[CALL, Any],
        "eth_estimateGas" | "eth_sendTransaction" | "eth_signTransaction" => &[CALL],
        "eth_newFilter" | "eth_getLogs" => &[FILTER],
        "buildTransaction" => &[BUILD],
        _ => return None,
    })
}

/// The parameters in the types the method takes. As in java-tron there have to
/// be all of them, a number stands for a string, and `null` is let through.
fn read_parameters(takes: &[Takes], params: &Value) -> Result<Value, RpcError> {
    let params = match params {
        Value::Array(params) => params.as_slice(),
        Value::Object(names) if !names.is_empty() => {
            return Err(RpcError::invalid_params("method parameters invalid"));
        }
        _ => &[],
    };
    if params.len() != takes.len() {
        return Err(RpcError::invalid_params("method parameters invalid"));
    }
    let read = |(i, (takes, param)): (usize, (&Takes, &Value))| {
        read_parameter(takes, param).ok_or_else(|| {
            RpcError::invalid_params(format!("Failed to read method parameter at index {i}"))
        })
    };
    takes.iter().zip(params).enumerate().map(read).collect()
}

fn read_parameter(takes: &Takes, param: &Value) -> Option<Value> {
    if param.is_null() {
        return Some(Value::Null);
    }
    match takes {
        Takes::Any => Some(param.clone()),
        Takes::Text => match param {
            Value::String(_) => Some(param.clone()),
            Value::Number(_) | Value::Bool(_) => Some(json!(param.to_string())),
            _ => None,
        },
        Takes::Flag => match param {
            Value::Bool(_) => Some(param.clone()),
            Value::Number(number) => number.as_i64().map(|number| json!(number != 0)),
            Value::String(text) => match text.trim() {
                "" => Some(Value::Null),
                "true" | "True" | "TRUE" => Some(json!(true)),
                "false" | "False" | "FALSE" => Some(json!(false)),
                _ => None,
            },
            _ => None,
        },
        Takes::Number => match param {
            Value::Number(number) => number.as_i64().map(|number| json!(number)),
            Value::String(text) if text.trim().is_empty() => Some(Value::Null),
            Value::String(text) => text.trim().parse::<i64>().ok().map(|number| json!(number)),
            _ => None,
        },
        Takes::List => param.is_array().then(|| param.clone()),
        Takes::Object(fields) => {
            let mut object = param.as_object()?.clone();
            for (name, takes) in *fields {
                if let Some(field) = object.get_mut(*name) {
                    *field = read_parameter(takes, field)?;
                }
            }
            Some(Value::Object(object))
        }
    }
}

fn run_method(method: &str, params: &Value, state: &RpcState) -> Result<Outcome, RpcError> {
    if method == "eth_getFilterChanges" {
        let (value, told) = methods::eth_get_filter_changes(params, state)?;
        return Ok(Outcome { value, told: Some(told) });
    }
    answer_of(method, params, state).map(Outcome::from)
}

fn answer_of(method: &str, params: &Value, state: &RpcState) -> Result<Value, RpcError> {
    use methods::*;
    match method {
        "web3_clientVersion" => web3_client_version(params, state),
        "web3_sha3" => web3_sha3(params, state),
        "net_version" => net_version(params, state),
        "net_listening" => net_listening(params, state),
        "eth_chainId" => eth_chain_id(params, state),
        "eth_protocolVersion" => eth_protocol_version(params, state),
        "eth_blockNumber" => eth_block_number(params, state),
        "eth_gasPrice" => eth_gas_price(params, state),
        "eth_getBalance" => eth_get_balance(params, state),
        "eth_getBlockByNumber" => eth_get_block_by_number(params, state),
        "eth_getBlockByHash" => eth_get_block_by_hash(params, state),
        "eth_getTransactionByHash" => eth_get_transaction_by_hash(params, state),
        "eth_getTransactionCount" => eth_get_transaction_count(params, state),
        "eth_getCode" => eth_get_code(params, state),
        "eth_getStorageAt" => eth_get_storage_at(params, state),
        "eth_getBlockTransactionCountByNumber" => {
            eth_get_block_transaction_count_by_number(params, state)
        }
        "eth_getBlockTransactionCountByHash" => {
            eth_get_block_transaction_count_by_hash(params, state)
        }
        "eth_syncing" => eth_syncing(params, state),
        "eth_mining" => eth_mining(params, state),
        "eth_hashrate" => eth_hashrate(params, state),
        "eth_accounts" => eth_accounts(params, state),
        "eth_coinbase" => eth_coinbase(params, state),
        "eth_maxPriorityFeePerGas" => eth_max_priority_fee_per_gas(params, state),
        "eth_feeHistory" => eth_fee_history(params, state),
        "eth_getTransactionByBlockNumberAndIndex" => {
            eth_get_transaction_by_block_number_and_index(params, state)
        }
        "eth_getTransactionByBlockHashAndIndex" => {
            eth_get_transaction_by_block_hash_and_index(params, state)
        }
        "eth_blobBaseFee" => eth_blob_base_fee(params, state),
        "net_peerCount" => net_peer_count(params, state),

        // TRON wallet-style methods.
        "getAccount" => get_account(params, state),
        "getNowBlock" => get_now_block(params, state),
        "getBlockByNum" => get_block_by_num(params, state),
        "getChainParameters" => get_chain_parameters(params, state),
        "listWitnesses" => list_witnesses(params, state),
        "getDelegatedResource" => get_delegated_resource(params, state),
        "getBrokerage" => get_brokerage(params, state),
        "getReward" => get_reward(params, state),
        "getBurnTrx" => get_burn_trx(params, state),
        "listProposals" => list_proposals(params, state),
        "getAssetIssueById" => get_asset_issue_by_id(params, state),
        "getExchangeById" => get_exchange_by_id(params, state),
        "getNodeInfo" => get_node_info(params, state),
        "getBandwidthPrices" => get_bandwidth_prices(params, state),
        "getEnergyPrices" => get_energy_prices(params, state),

        // TVM read-only execution.
        "eth_call" => eth_call(params, state),
        "eth_simulateV1" => crate::eth_simulate::eth_simulate_v1(params, state),

        // Fork simulation.
        "tron_simulateBundle" => crate::sim::tron_simulate_bundle(params, state),
        "tron_forkCreate" => crate::sim::tron_fork_create(params, state),
        "tron_forkCall" => crate::sim::tron_fork_call(params, state),
        "tron_forkSnapshot" => crate::sim::tron_fork_snapshot(params, state),
        "tron_forkRevert" => crate::sim::tron_fork_revert(params, state),
        "tron_forkStateDiff" => crate::sim::tron_fork_state_diff(params, state),
        "tron_forkDelete" => crate::sim::tron_fork_delete(params, state),
        "tron_forkList" => crate::sim::tron_fork_list(params, state),
        "eth_supportedEntryPoints" => crate::bundler::eth_supported_entry_points(state),
        "eth_sendUserOperation" => crate::bundler::eth_send_user_operation(params, state),
        "eth_getUserOperationByHash" => crate::bundler::eth_get_user_operation_by_hash(params, state),
        "eth_getUserOperationReceipt" => crate::bundler::eth_get_user_operation_receipt(params, state),
        "eth_estimateUserOperationGas" => crate::bundler::eth_estimate_user_operation_gas(params, state),
        "debug_bundler_sendBundleNow" => crate::bundler::debug_bundler_send_bundle_now(state),
        "debug_bundler_setBundlingMode" => crate::bundler::debug_bundler_set_bundling_mode(params, state),
        "debug_bundler_dumpMempool" => crate::bundler::debug_bundler_dump_mempool(params, state),
        "debug_bundler_clearMempool" => crate::bundler::debug_bundler_clear_mempool(state),
        "debug_bundler_clearState" => crate::bundler::debug_bundler_clear_state(state),
        "debug_bundler_dumpReputation" => crate::bundler::debug_bundler_dump_reputation(params, state),
        "debug_bundler_setReputation" => crate::bundler::debug_bundler_set_reputation(params, state),
        "debug_bundler_clearReputation" => crate::bundler::debug_bundler_clear_reputation(state),
        "debug_bundler_getStakeStatus" => crate::bundler::debug_bundler_get_stake_status(params, state),
        "eth_estimateGas" => eth_estimate_gas(params, state),
        "eth_getTransactionReceipt" => eth_get_transaction_receipt(params, state),
        "eth_getLogs" => eth_get_logs(params, state),

        // TRON-flavoured RPCs that mirror the same things.
        "getTransactionInfoById" => get_transaction_info_by_id(params, state),
        "getTransactionInfoByBlockNum" => get_transaction_info_by_block_num(params, state),
        "listAssets" | "getAssetIssueList" => list_assets(params, state),
        "listExchanges" => list_exchanges(params, state),
        "getNextMaintenanceTime" => get_next_maintenance_time(params, state),
        "getNodes" | "listNodes" => get_nodes(params, state),
        "getAccountById" => get_account_by_id(params, state),
        "triggerConstantContract" => trigger_constant_contract(params, state),

        // Broadcast — mempool-backed when attached, otherwise rejecting.
        "broadcastTransaction" | "broadcastHex" => broadcast_transaction_v2(params, state),
        "eth_sendRawTransaction" => eth_send_raw_transaction_v2(params, state),

        // txpool_* (geth-compat mempool inspection).
        "txpool_status" => txpool_status(params, state),
        "txpool_content" => txpool_content(params, state),
        "txpool_inspect" => txpool_inspect(params, state),

        // debug_* / trace_* (EVM trace surface).
        "debug_traceCall" => debug_trace_call(params, state),
        "debug_traceTransaction" => debug_trace_transaction(params, state),
        "debug_traceBlockByNumber" => debug_trace_block_by_number(params, state),
        "debug_traceBlockByHash" => debug_trace_block_by_hash(params, state),
        "trace_call" => trace_call(params, state),
        "trace_transaction" => trace_transaction(params, state),
        "trace_block" => trace_block(params, state),

        // Filter family.
        "eth_newFilter" => eth_new_filter(params, state),
        "eth_newBlockFilter" => eth_new_block_filter(params, state),
        "eth_newPendingTransactionFilter" => eth_new_pending_transaction_filter(params, state),
        "eth_uninstallFilter" => eth_uninstall_filter(params, state),
        "eth_getFilterLogs" => eth_get_filter_logs(params, state),

        // Account-state proofs (EIP-1186). TRON has no MPT; method
        // returns empty proof arrays but populated values.
        "eth_getProof" => eth_get_proof(params, state),

        // ============================
        // Account / resource (TRON HTTP API parity)
        // ============================
        "getAccountResource" => get_account_resource(params, state),
        "getAccountNet" => get_account_net(params, state),

        // ============================
        // Delegate / unfreeze (v2 staking)
        // ============================
        "getDelegatedResourceV2" => get_delegated_resource_v2(params, state),
        "getDelegatedResourceAccountIndex" => get_delegated_resource_account_index(params, state),
        "getDelegatedResourceAccountIndexV2" => {
            get_delegated_resource_account_index_v2(params, state)
        }
        "getCanWithdrawUnfreezeAmount" => get_can_withdraw_unfreeze_amount(params, state),
        "getAvailableUnfreezeCount" => get_available_unfreeze_count(params, state),

        // ============================
        // Block pagination
        // ============================
        "getBlock" => get_block(params, state),
        "getBlockById" => get_block_by_id(params, state),
        "getBlockByLimitNext" => get_block_by_limit_next(params, state),
        "getBlockByLatestNum" => get_block_by_latest_num(params, state),

        // ============================
        // Contract / asset / proposal lookups
        // ============================
        "getContract" => get_contract(params, state),
        "getContractInfo" => get_contract_info(params, state),
        "decodeContractData" | "decodecontractdata" => decode_contract_data(params, state),
        "decodeEventLog" | "decodeeventlog" => decode_event_log(params, state),
        "getProposalById" => get_proposal_by_id(params, state),
        "getAssetIssueByAccount" => get_asset_issue_by_account(params, state),
        "validateAddress" => validate_address(params, state),
        "getPendingSize" => get_pending_size(params, state),

        // ============================
        // Market (DEX) read methods
        // ============================
        "getMarketOrderById" => get_market_order_by_id(params, state),
        "getMarketOrderByAccount" => get_market_order_by_account(params, state),
        "getMarketPriceByPair" => get_market_price_by_pair(params, state),
        "getMarketPairList" => get_market_pair_list(params, state),
        "getMarketOrderListByPair" => get_market_order_list_by_pair(params, state),

        // ============================
        // Asset-by-name + pagination
        // ============================
        "getAssetIssueByName" => get_asset_issue_by_name(params, state),
        "getAssetIssueListByName" => get_asset_issue_list_by_name(params, state),
        "getPaginatedAssetIssueList" => get_paginated_asset_issue_list(params, state),
        "getPaginatedProposalList" => get_paginated_proposal_list(params, state),
        "getPaginatedExchangeList" => get_paginated_exchange_list(params, state),

        // ============================
        // Transaction + misc
        // ============================
        "getTransactionById" => get_transaction_by_id(params, state),
        "getTotalTransaction" | "totalTransaction" => get_total_transaction(params, state),
        "getTransactionCountByBlockNum" => get_transaction_count_by_block_num(params, state),
        "getCanDelegatedMaxSize" => get_can_delegated_max_size(params, state),
        "getMemoFee" => get_memo_fee(params, state),
        "estimateEnergy" => estimate_energy(params, state),

        // ============================
        // Multi-sig
        // ============================
        "getApprovedList" => get_approved_list(params, state),
        "getSignWeight" => get_sign_weight(params, state),

        // ============================
        // Solidified-state aliases (walletsolidity/* namespace)
        // ============================
        "getNowBlockSolidity" | "walletsolidity_getNowBlock" => {
            get_now_block_solidity(params, state)
        }
        "getBlockByNumSolidity" | "walletsolidity_getBlockByNum" => {
            get_block_by_num_solidity(params, state)
        }
        "getTransactionByIdSolidity" | "walletsolidity_getTransactionById" => {
            get_transaction_by_id_solidity(params, state)
        }
        "getTransactionInfoByIdSolidity" | "walletsolidity_getTransactionInfoById" => {
            get_transaction_info_by_id_solidity(params, state)
        }
        "getAccountSolidity" | "walletsolidity_getAccount" => {
            get_account_solidity(params, state)
        }
        "getDelegatedResourceSolidity" | "walletsolidity_getDelegatedResource" => {
            get_delegated_resource_solidity(params, state)
        }

        // ============================
        // Per-block balance trace
        // ============================
        "getBlockBalanceTrace" => get_block_balance(params, state),

        // ============================
        // Builder endpoints (Tier 1) — return unsigned Transaction envelopes
        // ============================
        "createTransaction" => create_transaction(params, state),
        "transferAsset" => transfer_asset(params, state),
        "triggerSmartContract" => build_trigger_smart_contract(params, state),
        "freezeBalanceV2" => freeze_balance_v2(params, state),
        "unfreezeBalanceV2" => unfreeze_balance_v2(params, state),
        "withdrawExpireUnfreeze" => withdraw_expire_unfreeze(params, state),
        "cancelAllUnfreezeV2" => cancel_all_unfreeze_v2(params, state),
        "delegateResource" => delegate_resource(params, state),
        "unDelegateResource" => un_delegate_resource(params, state),
        "voteWitnessAccount" => vote_witness_account(params, state),
        "withdrawBalance" => withdraw_balance(params, state),
        "accountPermissionUpdate" => account_permission_update(params, state),
        "updateBrokerage" => update_brokerage(params, state),

        // ============================
        // Builder endpoints (Tier 2) — account, witness, proposal, asset
        // ============================
        "createAccount" => create_account(params, state),
        "updateAccount" => update_account(params, state),
        "setAccountId" => set_account_id(params, state),
        "createWitness" => create_witness(params, state),
        "updateWitness" => update_witness(params, state),
        "proposalCreate" => proposal_create(params, state),
        "proposalApprove" => proposal_approve(params, state),
        "proposalDelete" => proposal_delete(params, state),
        "createAssetIssue" => create_asset_issue(params, state),
        "updateAsset" => update_asset(params, state),
        "participateAssetIssue" => participate_asset_issue(params, state),
        "unfreezeAsset" => unfreeze_asset(params, state),

        // ============================
        // Builder endpoints (Tier 3) — contract deploy/admin, exchange, market
        // ============================
        "deployContract" => deploy_contract(params, state),
        "updateSetting" => update_setting(params, state),
        "updateEnergyLimit" => update_energy_limit(params, state),
        "clearAbi" | "clearABI" | "clearContractABI" => clear_abi(params, state),
        "exchangeCreate" => exchange_create(params, state),
        "exchangeInject" => exchange_inject(params, state),
        "exchangeWithdraw" => exchange_withdraw(params, state),
        "exchangeTransaction" => exchange_transaction(params, state),
        "marketSellAsset" => market_sell_asset(params, state),
        "marketCancelOrder" => market_cancel_order(params, state),
        "freezeBalance" => freeze_balance(params, state),
        "unfreezeBalance" => unfreeze_balance(params, state),

        // ============================
        // Shielded TRC-20 key helpers
        // ============================
        "getSpendingKey" => get_spending_key(params, state),
        "getExpandedSpendingKey" => get_expanded_spending_key(params, state),
        "getAkFromAsk" => get_ak_from_ask(params, state),
        "getNkFromNsk" => get_nk_from_nsk(params, state),
        "getIncomingViewingKey" => get_incoming_viewing_key(params, state),
        "getDiversifier" => get_diversifier(params, state),
        "getZenPaymentAddress" => get_zen_payment_address(params, state),
        "getRcm" => get_rcm(params, state),

        // ============================
        // eth_* parity additions (java-tron exposes; we'd been
        // returning MethodNotFound). Real impls for getBlockReceipts /
        // parity_nextNonce / buildTransaction; no-op shapes for
        // uncle / work; documented MethodNotFound for the
        // node-manages-keys + deprecated-compiler families.
        // ============================
        "eth_getBlockReceipts" => eth_get_block_receipts(params, state),
        "eth_getUncleByBlockHashAndIndex" => {
            eth_get_uncle_by_block_hash_and_index(params, state)
        }
        "eth_getUncleByBlockNumberAndIndex" => {
            eth_get_uncle_by_block_number_and_index(params, state)
        }
        "eth_getUncleCountByBlockHash" => eth_get_uncle_count_by_block_hash(params, state),
        "eth_getUncleCountByBlockNumber" => eth_get_uncle_count_by_block_number(params, state),
        "eth_getWork" => eth_get_work(params, state),
        "parity_nextNonce" => parity_next_nonce(params, state),
        "buildTransaction" => build_transaction(params, state),
        // Node-managed keys — not supported.
        "eth_sendTransaction" => eth_send_transaction(params, state),
        "eth_sign" => eth_sign(params, state),
        "eth_signTransaction" => eth_sign_transaction(params, state),
        // PoW / deprecated.
        "eth_submitWork" => eth_submit_work(params, state),
        "eth_submitHashrate" => eth_submit_hashrate(params, state),
        "eth_getCompilers" => eth_get_compilers(params, state),
        "eth_compileSolidity" => eth_compile_solidity(params, state),
        "eth_compileLLL" => eth_compile_lll(params, state),
        "eth_compileSerpent" => eth_compile_serpent(params, state),

        _ => Err(RpcError::unknown_method()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `echo` gives its parameters back, anything else is not known.
    fn echo(method: &str, params: &Value) -> Result<Outcome, RpcError> {
        match method {
            "echo" => Ok(params.clone().into()),
            _ => Err(RpcError::unknown_method()),
        }
    }

    fn text(body: &str, limits: Limits) -> String {
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        runtime.block_on(answer_request(body.as_bytes(), limits, &echo))
    }

    fn answer(body: &str, limits: Limits) -> Value {
        match text(body, limits).as_str() {
            "" => Value::Null,
            text => serde_json::from_str(text).unwrap(),
        }
    }

    fn call(id: Value, params: Value) -> Value {
        json!({ "jsonrpc": "2.0", "method": "echo", "params": params, "id": id })
    }

    fn error(code: i32, message: &str, id: Value) -> Value {
        json!({ "jsonrpc": "2.0", "error": { "code": code, "message": message }, "id": id })
    }

    #[test]
    fn a_batch_is_answered_in_its_order() {
        let batch = json!([
            call(json!(1), json!(["a"])),
            { "jsonrpc": "2.0", "method": "echo", "params": ["nobody waits"] },
            7,
            call(json!("x"), json!(["b"])),
        ]);
        assert_eq!(
            answer(&batch.to_string(), LIMITS),
            json!([
                { "jsonrpc": "2.0", "id": 1, "result": ["a"] },
                error(-32600, "Invalid Request", Value::Null),
                { "jsonrpc": "2.0", "id": "x", "result": ["b"] },
            ])
        );
    }

    #[test]
    fn notifications_are_answered_only_when_they_fail() {
        let note = json!({ "jsonrpc": "2.0", "method": "echo" });
        assert_eq!(answer(&note.to_string(), LIMITS), Value::Null);
        assert_eq!(answer(&json!([note, note]).to_string(), LIMITS), Value::Null);
        let unknown = json!({ "jsonrpc": "2.0", "method": "nope" });
        let told = answer(&unknown.to_string(), LIMITS);
        assert_eq!((&told["id"], &told["error"]["code"]), (&Value::Null, &json!(-32601)));
    }

    #[test]
    fn a_batch_has_a_least_and_a_greatest_size() {
        assert_eq!(answer("[]", LIMITS), error(-32600, "Invalid Request", Value::Null));
        let calls = |n: usize| Value::Array(vec![call(json!(1), json!([])); n]).to_string();
        assert_eq!(answer(&calls(100), LIMITS).as_array().unwrap().len(), 100);
        assert_eq!(
            answer(&calls(101), LIMITS),
            json!([error(-32005, "Batch size 101 exceeds the limit of 100", Value::Null)])
        );
    }

    #[test]
    fn what_goes_over_the_size_of_an_answer_is_refused() {
        let one = text(&call(json!(1), json!(["a"])).to_string(), LIMITS);
        // Room for the brackets, two answers and the comma between them.
        let limits = Limits { calls: 9, answer_bytes: 2 * one.len() + 3 };
        let message = format!("Response exceeds the limit of {} bytes", limits.answer_bytes);
        let ok = json!({ "jsonrpc": "2.0", "id": 1, "result": ["a"] });
        let batch = |n: usize| {
            let mut calls = vec![call(json!(1), json!(["a"])); n];
            calls.push(json!({ "jsonrpc": "2.0", "method": "echo" }));
            Value::Array(calls).to_string()
        };
        assert_eq!(answer(&batch(2), limits), json!([ok, ok]));
        let full = error(-32003, &message, json!(1));
        assert_eq!(answer(&batch(4), limits), json!([ok, ok, full, full]));

        let limits = Limits { calls: 9, answer_bytes: one.len() };
        let single = |text: &str| answer(&call(json!(1), json!([text])).to_string(), limits);
        assert_eq!(single("a"), ok);
        assert_eq!(single("ab")["error"]["code"], -32003);
    }

    /// A filter for logs, and a block with two of them that came after it was made.
    fn filter_with_two_logs() -> (RpcState, Value) {
        let mem = || std::sync::Arc::new(tron_chainbase::MemBackend::new());
        let state = RpcState::new(mem(), mem(), mem(), mem(), mem(), 1);
        let all = crate::LogFilter { to_block: i64::MAX, ..Default::default() };
        let filter = state.filters.create(crate::filters::FilterKind::Log(all)).unwrap();
        let log = || tron_proto::transaction_info::Log { address: vec![1; 20], data: vec![7; 500], ..Default::default() };
        let info = tron_proto::TransactionInfo { id: vec![2; 32], log: vec![log(), log()], ..Default::default() };
        state.filters.block_applied(tron_types::BlockId::from_raw([3; 32]), &[2; 32], vec![info]);
        (state, crate::filters::encode_filter_id(filter))
    }

    #[test]
    fn changes_that_do_not_fit_into_the_answer_are_told_again() {
        let ask = |state: &RpcState, body: &Value, limits: Limits| {
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let call = |method: &str, params: &Value| dispatch(method, params, state);
            let answer = runtime.block_on(answer_request(body.to_string().as_bytes(), limits, &call));
            serde_json::from_str::<Value>(&answer).unwrap_or_default()
        };
        let changes = |filter: &Value| {
            json!({ "jsonrpc": "2.0", "method": "eth_getFilterChanges", "params": [filter], "id": 1 })
        };
        let found = |answer: &Value| answer["result"].as_array().map(Vec::len);
        let small = Limits { calls: 9, answer_bytes: 1000 };
        for in_batch in [false, true] {
            let (state, filter) = filter_with_two_logs();
            let one = changes(&filter);
            let asked = if in_batch { json!([one]) } else { one.clone() };
            let of = |answer: Value| if in_batch { answer[0].clone() } else { answer };
            for _ in 0..2 {
                assert_eq!(of(ask(&state, &asked, small))["error"]["code"], -32003, "batch {in_batch}");
            }
            // Nobody hears what a call without an id has found.
            let mut note = one.clone();
            note.as_object_mut().unwrap().remove("id");
            assert_eq!(ask(&state, &note, LIMITS), Value::Null);

            assert_eq!(found(&of(ask(&state, &asked, LIMITS))), Some(2), "batch {in_batch}");
            assert_eq!(found(&of(ask(&state, &asked, LIMITS))), Some(0), "batch {in_batch}");
        }

        // What there was room for has been told, and what came after it has not.
        let (state, logs) = filter_with_two_logs();
        let blocks = state.filters.create(crate::filters::FilterKind::BlockHeader).unwrap();
        state.filters.block_applied(tron_types::BlockId::from_raw([5; 32]), &[3; 32], vec![]);
        let batch = json!([changes(&crate::filters::encode_filter_id(blocks)), changes(&logs)]);
        let answer = ask(&state, &batch, small);
        assert_eq!((found(&answer[0]), &answer[1]["error"]["code"]), (Some(1), &json!(-32003)));
        let answer = ask(&state, &batch, LIMITS);
        assert_eq!((found(&answer[0]), found(&answer[1])), (Some(0), Some(2)));
    }

    #[test]
    fn a_request_that_is_no_call_is_refused_in_javas_words() {
        for body in ["", "{", "nope", r#"{"jsonrpc":"2.0"} 1"#, "\u{0}"] {
            assert_eq!(answer(body, LIMITS), error(-32700, "JSON parse error", Value::Null), "{body}");
        }
        let id = "Invalid Request: numeric id must be an integer literal within the signed 64-bit range";
        let version = "Invalid Request: jsonrpc must be \"2.0\"";
        for (request, message, id) in [
            (json!(5), "Invalid Request", Value::Null),
            (json!({ "method": "echo", "id": 1 }), version, json!(1)),
            (json!({ "jsonrpc": "1.0", "method": "echo", "id": 1 }), version, json!(1)),
            (call(json!(1.5), json!([])), id, json!(1.5)),
            (call(json!(u64::MAX), json!([])), id, json!(u64::MAX)),
            (call(json!(true), json!([])), "Invalid Request", Value::Null),
            (call(Value::Null, json!([])), "Invalid Request", Value::Null),
            (call(json!("s"), json!("x")), "Invalid Request", json!("s")),
            (json!({ "jsonrpc": "2.0", "id": 1 }), "Invalid Request", json!(1)),
            (json!({ "jsonrpc": "2.0", "id": 1, "method": "" }), "Invalid Request", json!(1)),
            (json!({ "jsonrpc": "2.0", "id": 1, "method": 3 }), "Invalid Request", json!(1)),
        ] {
            assert_eq!(answer(&request.to_string(), LIMITS), error(-32600, message, id), "{request}");
        }
    }
}

//! java-tron-compatible HTTP REST API.
//!
//! Mirrors the surface that `FullNodeHttpApiService` exposes on port
//! 8090 in java-tron — the API that TronWeb, TronGrid, and the
//! reference wallet-cli speak. Each endpoint is a thin shim around
//! one of the [`crate::methods`] functions that already produce the
//! right-shaped JSON; the shim:
//!
//! * Translates the HTTP request body / query string into the
//!   positional-array `params` that `methods::*` expects.
//! * Honours the `visible` convention — when `true`, addresses in the
//!   request body arrive as `T...` base58 (we decode to hex first) and
//!   the response is post-processed to re-encode them back.
//! * Mounts both `/wallet/*` (full-node aliases) and
//!   `/walletsolidity/*` (solidified-state reads) URL prefixes.

use std::net::SocketAddr;

use axum::extract::{Query, Request, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use tron_crypto::address::Address;

use crate::java_json::{print_block, print_block_header, print_transaction};
use crate::methods;
use crate::state::RpcState;

/// Mount every `/wallet/*` + `/walletsolidity/*` endpoint on a fresh
/// [`Router`]. Equivalent to [`router_with_rate_limits`] called with
/// an empty registry — kept as a stable entry point for tests and
/// callers that don't configure rate-limits.
pub fn router(state: RpcState) -> Router {
    router_with_rate_limits(state, crate::RateLimitRegistry::empty())
}

/// [`router_with_limits`] with the global limiter disabled — kept as a
/// stable entry point for existing callers.
pub fn router_with_rate_limits(state: RpcState, limits: crate::RateLimitRegistry) -> Router {
    router_with_limits(state, limits, crate::GlobalRateLimiter::disabled())
}

/// Mount the endpoints with rate-limit gating. When the registry is
/// non-empty, each request's path-tail is looked up (lowercased) and
/// `try_acquire` runs before the handler; the node-wide
/// [`GlobalRateLimiter`](crate::GlobalRateLimiter) is consulted after
/// the per-component check (java-tron's ordering). Failures return
/// HTTP 429. Per-IP buckets use the socket peer address when the
/// server is built with `into_make_service_with_connect_info`.
pub fn router_with_limits(
    state: RpcState,
    limits: crate::RateLimitRegistry,
    global: crate::GlobalRateLimiter,
) -> Router {
    // Helper: bind a route whose handler delegates to a JSON-RPC
    // builder method. The HTTP body is wrapped in `[body]` to match the
    // `params[0]` shape that `methods::*` expects.
    macro_rules! builder {
        ($name:literal, $method:path) => {
            post(|state, asked| forward_builder($name, $method, state, asked))
        };
    }
    // A read is answered by GET and by POST.
    macro_rules! read {
        ($handler:expr) => {
            get($handler).post($handler)
        };
    }
    // Forward a java-shaped request to a positional-params method:
    // each listed field is plucked from the body (Null when absent)
    // and passed in order. `[]` with "@body" passes the WHOLE body as
    // params[0] (tx-shaped endpoints).
    macro_rules! mapped {
        ($method:path, @body) => {
            post(|state, asked| forward_mapped($method, &["@body"], state, asked))
        };
        ($method:path, [$($field:literal),*]) => {
            read!(|state, asked| forward_mapped($method, &[$($field),*], state, asked))
        };
    }
    macro_rules! getter_no_arg {
        ($method:path) => {
            get(|state, query, body| forward_no_arg($method, state, query, body))
                .post(|state, query, body| forward_no_arg($method, state, query, body))
        };
    }
    macro_rules! by_address {
        ($method:path, $field:literal) => {
            read!(|state, asked| by_address($method, $field, state, asked))
        };
    }

    let router = Router::new()
        // ---- /wallet read endpoints (pre-existing) ----
        .route("/wallet/getnowblock", get(get_now_block).post(get_now_block))
        .route("/wallet/getblockbynum", read!(get_block_by_num))
        .route("/wallet/getblockbyid", read!(get_block_by_id))
        .route("/wallet/getaccount", by_address!(methods::get_account, "address"))
        .route("/wallet/getaccountresource", by_address!(methods::get_account_resource, "address"))
        .route("/wallet/getcontract", by_address!(methods::get_contract, "value"))
        .route("/wallet/gettransactionbyid", read!(get_transaction_by_id))
        .route("/wallet/gettransactioninfobyid", read!(get_transaction_info_by_id))
        .route("/wallet/listwitnesses", getter_no_arg!(methods::list_witnesses))
        .route("/wallet/getchainparameters", getter_no_arg!(methods::get_chain_parameters))
        .route("/wallet/broadcasttransaction", post(broadcast_transaction))
        .route("/wallet/validateaddress", read!(validate_address))
        // ---- /wallet builder endpoints (unsigned-tx envelopes) ----
        .route("/wallet/createtransaction", builder!("createTransaction", methods::create_transaction))
        .route("/wallet/createCommonTransaction", builder!("createCommonTransaction", methods::create_common_transaction))
        .route("/wallet/transferasset", builder!("transferAsset", methods::transfer_asset))
        .route("/wallet/triggersmartcontract", builder!("triggerSmartContract", methods::build_trigger_smart_contract))
        .route("/wallet/triggerconstantcontract", builder!("triggerConstantContract", methods::trigger_constant_contract))
        .route("/wallet/deploycontract", builder!("deployContract", methods::deploy_contract))
        .route("/wallet/updatesetting", builder!("updateSetting", methods::update_setting))
        .route("/wallet/updateenergylimit", builder!("updateEnergyLimit", methods::update_energy_limit))
        .route("/wallet/clearcontractabi", builder!("clearAbi", methods::clear_abi))
        .route("/wallet/estimateenergy", builder!("estimateEnergy", methods::estimate_energy))
        // Stake 2.0
        .route("/wallet/freezebalancev2", builder!("freezeBalanceV2", methods::freeze_balance_v2))
        .route("/wallet/unfreezebalancev2", builder!("unfreezeBalanceV2", methods::unfreeze_balance_v2))
        .route("/wallet/withdrawexpireunfreeze", builder!("withdrawExpireUnfreeze", methods::withdraw_expire_unfreeze))
        .route("/wallet/cancelallunfreezev2", builder!("cancelAllUnfreezeV2", methods::cancel_all_unfreeze_v2))
        .route("/wallet/delegateresource", builder!("delegateResource", methods::delegate_resource))
        .route("/wallet/undelegateresource", builder!("unDelegateResource", methods::un_delegate_resource))
        // Stake 1.0 (legacy)
        .route("/wallet/freezebalance", builder!("freezeBalance", methods::freeze_balance))
        .route("/wallet/unfreezebalance", builder!("unfreezeBalance", methods::unfreeze_balance))
        // Witness / vote / reward
        .route("/wallet/votewitnessaccount", builder!("voteWitnessAccount", methods::vote_witness_account))
        .route("/wallet/withdrawbalance", builder!("withdrawBalance", methods::withdraw_balance))
        .route("/wallet/createwitness", builder!("createWitness", methods::create_witness))
        .route("/wallet/updatewitness", builder!("updateWitness", methods::update_witness))
        .route("/wallet/updateBrokerage", builder!("updateBrokerage", methods::update_brokerage))
        .route("/wallet/updatebrokerage", builder!("updateBrokerage", methods::update_brokerage))
        // Account
        .route("/wallet/createaccount", builder!("createAccount", methods::create_account))
        .route("/wallet/updateaccount", builder!("updateAccount", methods::update_account))
        .route("/wallet/setaccountid", builder!("setAccountId", methods::set_account_id))
        .route("/wallet/accountpermissionupdate", builder!("accountPermissionUpdate", methods::account_permission_update))
        // Asset
        .route("/wallet/createassetissue", builder!("createAssetIssue", methods::create_asset_issue))
        .route("/wallet/updateasset", builder!("updateAsset", methods::update_asset))
        .route("/wallet/participateassetissue", builder!("participateAssetIssue", methods::participate_asset_issue))
        .route("/wallet/unfreezeasset", builder!("unfreezeAsset", methods::unfreeze_asset))
        // Proposal
        .route("/wallet/proposalcreate", builder!("proposalCreate", methods::proposal_create))
        .route("/wallet/proposalapprove", builder!("proposalApprove", methods::proposal_approve))
        .route("/wallet/proposaldelete", builder!("proposalDelete", methods::proposal_delete))
        // Exchange / Market
        .route("/wallet/exchangecreate", builder!("exchangeCreate", methods::exchange_create))
        .route("/wallet/exchangeinject", builder!("exchangeInject", methods::exchange_inject))
        .route("/wallet/exchangewithdraw", builder!("exchangeWithdraw", methods::exchange_withdraw))
        .route("/wallet/exchangetransaction", builder!("exchangeTransaction", methods::exchange_transaction))
        .route("/wallet/marketsellasset", builder!("marketSellAsset", methods::market_sell_asset))
        .route("/wallet/marketcancelorder", builder!("marketCancelOrder", methods::market_cancel_order))
        // ---- /wallet additional reads ----
        .route("/wallet/getbandwidthprices", getter_no_arg!(methods::get_bandwidth_prices))
        .route("/wallet/getenergyprices", getter_no_arg!(methods::get_energy_prices))
        .route("/wallet/getburntrx", getter_no_arg!(methods::get_burn_trx))
        .route("/wallet/getnodeinfo", getter_no_arg!(methods::get_node_info))
        .route("/wallet/getnextmaintenancetime", getter_no_arg!(methods::get_next_maintenance_time))
        .route("/wallet/listnodes", getter_no_arg!(methods::get_nodes))
        .route("/net/listnodes", getter_no_arg!(methods::get_nodes))
        .route(
            "/wallet/getpaginatednowwitnesslist",
            mapped!(methods::get_paginated_now_witness_list, ["offset", "limit"]),
        )
        .route("/wallet/gettransactionfrompending", read!(get_transaction_from_pending))
        .route("/wallet/gettransactionlistfrompending", getter_no_arg!(methods::get_transaction_list_from_pending))
        .route("/wallet/gettransactionreceiptbyid", read!(get_transaction_receipt_by_id))
        .route("/wallet/getpendingsize", getter_no_arg!(methods::get_pending_size))
        .route("/wallet/getmemofee", getter_no_arg!(methods::get_memo_fee))
        .route("/wallet/getcontractinfo", by_address!(methods::get_contract_info, "value"))
        .route("/wallet/getblockbylatestnum", read!(http_get_block_by_latest_num))
        .route("/wallet/getblockbylimitnext", read!(http_get_block_by_limit_next))
        .route("/wallet/getaccountbalance", post(http_get_account_balance))
        // ---- /walletsolidity (confirmed state, never latest aliases) ----
        .route("/walletsolidity/getnowblock", get(get_now_block_solidity).post(get_now_block_solidity))
        .route("/walletsolidity/getblockbynum", read!(get_block_by_num_solidity))
        .route("/walletsolidity/getblock", read!(get_block_solidity))
        .route("/walletsolidity/getaccount", by_address!(methods::get_account_solidity, "address"))
        .route("/walletsolidity/getaccountresource", by_address!(methods::get_account_resource_solidity, "address"))
        .route("/walletsolidity/getblockbyid", read!(get_block_by_id_solidity))
        .route("/walletsolidity/getblockbylatestnum", read!(get_block_by_latest_num_solidity))
        .route("/walletsolidity/getblockbylimitnext", read!(get_block_by_limit_next_solidity))
        .route("/walletsolidity/gettransactionbyid", read!(get_transaction_by_id_solidity))
        .route("/walletsolidity/gettransactioninfobyid", read!(get_transaction_info_by_id_solidity))
        // ---- java parity sweep (4.8.x servlet list) ----
        // Reads forwarded onto the same positional-params methods the
        // JSON-RPC surface dispatches to; bodies use java's field names.
        // Under java's spelling and in small letters.
        .route("/wallet/getReward", mapped!(methods::get_reward, ["address"]))
        .route("/wallet/getreward", mapped!(methods::get_reward, ["address"]))
        .route("/wallet/getBrokerage", mapped!(methods::get_brokerage, ["address"]))
        .route("/wallet/getbrokerage", mapped!(methods::get_brokerage, ["address"]))
        .route(
            "/wallet/getdelegatedresource",
            mapped!(methods::get_delegated_resource, ["fromAddress", "toAddress"]),
        )
        .route(
            "/wallet/getdelegatedresourcev2",
            mapped!(methods::get_delegated_resource_v2, ["fromAddress", "toAddress"]),
        )
        .route(
            "/wallet/getdelegatedresourceaccountindex",
            mapped!(methods::get_delegated_resource_account_index, ["value"]),
        )
        .route(
            "/wallet/getdelegatedresourceaccountindexv2",
            mapped!(methods::get_delegated_resource_account_index_v2, ["value"]),
        )
        .route(
            "/wallet/getcandelegatedmaxsize",
            mapped!(methods::get_can_delegated_max_size, ["owner_address", "type"]),
        )
        .route(
            "/wallet/getavailableunfreezecount",
            mapped!(methods::get_available_unfreeze_count, ["owner_address"]),
        )
        .route(
            "/wallet/getcanwithdrawunfreezeamount",
            mapped!(
                methods::get_can_withdraw_unfreeze_amount,
                ["owner_address", "timestamp"]
            ),
        )
        .route("/wallet/getaccountbyid", mapped!(methods::get_account_by_id, ["account_id"]))
        .route("/wallet/getaccountnet", by_address!(methods::get_account_net, "address"))
        .route(
            "/wallet/getassetissuebyaccount",
            mapped!(methods::get_asset_issue_by_account, ["address"]),
        )
        .route(
            "/wallet/getassetissuebyid",
            mapped!(methods::get_asset_issue_by_id, ["value"]),
        )
        .route(
            "/wallet/getassetissuebyname",
            mapped!(methods::get_asset_issue_by_name, ["value"]),
        )
        .route(
            "/wallet/getassetissuelistbyname",
            mapped!(methods::get_asset_issue_list_by_name, ["value"]),
        )
        .route("/wallet/getassetissuelist", getter_no_arg!(methods::list_assets))
        .route(
            "/wallet/getpaginatedassetissuelist",
            mapped!(methods::get_paginated_asset_issue_list, ["offset", "limit"]),
        )
        .route(
            "/wallet/getpaginatedproposallist",
            mapped!(methods::get_paginated_proposal_list, ["offset", "limit"]),
        )
        .route(
            "/wallet/getpaginatedexchangelist",
            mapped!(methods::get_paginated_exchange_list, ["offset", "limit"]),
        )
        .route("/wallet/listproposals", getter_no_arg!(methods::list_proposals))
        .route("/wallet/listexchanges", getter_no_arg!(methods::list_exchanges))
        .route("/wallet/getproposalbyid", mapped!(methods::get_proposal_by_id, ["id"]))
        .route("/wallet/getexchangebyid", mapped!(methods::get_exchange_by_id, ["id"]))
        .route(
            "/wallet/getmarketorderbyaccount",
            mapped!(methods::get_market_order_by_account, ["value"]),
        )
        .route(
            "/wallet/getmarketorderbyid",
            mapped!(methods::get_market_order_by_id, ["value"]),
        )
        .route(
            "/wallet/getmarketorderlistbypair",
            mapped!(
                methods::get_market_order_list_by_pair,
                ["sell_token_id", "buy_token_id"]
            ),
        )
        .route(
            "/wallet/getmarketpricebypair",
            mapped!(
                methods::get_market_price_by_pair,
                ["sell_token_id", "buy_token_id"]
            ),
        )
        .route("/wallet/getmarketpairlist", getter_no_arg!(methods::get_market_pair_list))
        .route("/wallet/getblock", read!(http_get_block))
        .route(
            "/wallet/getblockbalance",
            mapped!(methods::get_block_balance, @body),
        )
        .route(
            "/wallet/gettransactioninfobyblocknum",
            mapped!(methods::get_transaction_info_by_block_num, ["num"]),
        )
        .route(
            "/wallet/gettransactioncountbyblocknum",
            mapped!(methods::get_transaction_count_by_block_num, ["num"]),
        )
        .route("/wallet/totaltransaction", getter_no_arg!(methods::get_total_transaction))
        .route("/wallet/getsignweight", mapped!(methods::get_sign_weight, @body))
        .route("/wallet/getapprovedlist", mapped!(methods::get_approved_list, @body))
        .route(
            "/wallet/broadcasthex",
            post(broadcast_hex),
        )
        // java's name for what we already serve at clearcontractabi.
        .route("/wallet/clearabi", builder!("clearabi", methods::clear_abi))
        // Solidity mirrors for the read set java exposes there.
        .route(
            "/walletsolidity/getdelegatedresource",
            mapped!(methods::get_delegated_resource_solidity, ["fromAddress", "toAddress"]),
        )
        .route(
            "/walletsolidity/getdelegatedresourcev2",
            mapped!(methods::get_delegated_resource_v2_solidity, ["fromAddress", "toAddress"]),
        )
        .route(
            "/walletsolidity/getassetissuelist",
            getter_no_arg!(methods::list_assets_solidity),
        )
        .route("/walletsolidity/getReward", mapped!(methods::get_reward_solidity, ["address"]))
        .route("/walletsolidity/getreward", mapped!(methods::get_reward_solidity, ["address"]))
        .route("/walletsolidity/getBrokerage", mapped!(methods::get_brokerage_solidity, ["address"]))
        .route("/walletsolidity/getbrokerage", mapped!(methods::get_brokerage_solidity, ["address"]))
        .route("/walletsolidity/getaccountbyid", mapped!(methods::get_account_by_id_solidity, ["account_id"]))
        .route("/walletsolidity/getassetissuebyid", mapped!(methods::get_asset_issue_by_id_solidity, ["value"]))
        .route("/walletsolidity/getassetissuebyname", mapped!(methods::get_asset_issue_by_name_solidity, ["value"]))
        .route(
            "/walletsolidity/getassetissuelistbyname",
            mapped!(methods::get_asset_issue_list_by_name_solidity, ["value"]),
        )
        .route(
            "/walletsolidity/getpaginatedassetissuelist",
            mapped!(methods::get_paginated_asset_issue_list_solidity, ["offset", "limit"]),
        )
        .route(
            "/walletsolidity/getavailableunfreezecount",
            mapped!(methods::get_available_unfreeze_count_solidity, ["owner_address"]),
        )
        .route(
            "/walletsolidity/getcanwithdrawunfreezeamount",
            mapped!(methods::get_can_withdraw_unfreeze_amount_solidity, ["owner_address", "timestamp"]),
        )
        .route(
            "/walletsolidity/getcandelegatedmaxsize",
            mapped!(methods::get_can_delegated_max_size_solidity, ["owner_address", "type"]),
        )
        .route(
            "/walletsolidity/getdelegatedresourceaccountindex",
            mapped!(methods::get_delegated_resource_account_index_solidity, ["value"]),
        )
        .route(
            "/walletsolidity/getdelegatedresourceaccountindexv2",
            mapped!(methods::get_delegated_resource_account_index_v2_solidity, ["value"]),
        )
        .route("/walletsolidity/getbandwidthprices", getter_no_arg!(methods::get_bandwidth_prices_solidity))
        .route("/walletsolidity/getenergyprices", getter_no_arg!(methods::get_energy_prices_solidity))
        .route("/walletsolidity/getburntrx", getter_no_arg!(methods::get_burn_trx_solidity))
        .route("/walletsolidity/getnodeinfo", getter_no_arg!(methods::get_node_info_solidity))
        .route("/walletsolidity/listwitnesses", getter_no_arg!(methods::list_witnesses_solidity))
        .route(
            "/walletsolidity/getpaginatednowwitnesslist",
            mapped!(methods::get_paginated_now_witness_list_solidity, ["offset", "limit"]),
        )
        .route("/walletsolidity/listexchanges", getter_no_arg!(methods::list_exchanges_solidity))
        .route("/walletsolidity/getexchangebyid", mapped!(methods::get_exchange_by_id_solidity, ["id"]))
        .route("/walletsolidity/getmarketorderbyid", mapped!(methods::get_market_order_by_id_solidity, ["value"]))
        .route(
            "/walletsolidity/getmarketorderbyaccount",
            mapped!(methods::get_market_order_by_account_solidity, ["value"]),
        )
        .route("/walletsolidity/getmarketpairlist", getter_no_arg!(methods::get_market_pair_list_solidity))
        .route(
            "/walletsolidity/getmarketpricebypair",
            mapped!(methods::get_market_price_by_pair_solidity, ["sell_token_id", "buy_token_id"]),
        )
        .route(
            "/walletsolidity/getmarketorderlistbypair",
            mapped!(methods::get_market_order_list_by_pair_solidity, ["sell_token_id", "buy_token_id"]),
        )
        .route(
            "/walletsolidity/gettransactioninfobyblocknum",
            mapped!(methods::get_transaction_info_by_block_num_solidity, ["num"]),
        )
        .route(
            "/walletsolidity/gettransactioncountbyblocknum",
            mapped!(methods::get_transaction_count_by_block_num_solidity, ["num"]),
        )
        .route(
            "/walletsolidity/triggerconstantcontract",
            builder!("triggerConstantContract", methods::trigger_constant_contract_solidity),
        )
        .route(
            "/walletsolidity/estimateenergy",
            builder!("estimateEnergy", methods::estimate_energy_solidity),
        )
        // ---- /monitor (java-tron operational endpoints) ----
        // `/monitor/getnodeinfo` is the standard `MetricsInfoServlet`
        // shape — same payload as `/wallet/getnodeinfo`, just a
        // different mount point so existing dashboards
        // (`addr/monitor/getnodeinfo`) work.
        .route(
            "/monitor/getnodeinfo",
            getter_no_arg!(methods::get_node_info),
        )
        // `/monitor/getstatsinfo` is java-tron's `MetricsServlet`,
        // returning a `MetricsInfo`-shaped JSON for Grafana / external
        // monitoring tools.
        .route(
            "/monitor/getstatsinfo",
            get(get_stats_info).post(get_stats_info),
        )
        // ---- Shielded TRC-20 / TRC-10 key-derivation servlets ----
        // Match java-tron's `wallet/getspendingkey` etc. The crypto
        // primitives live in the same JSON-RPC method handlers used by
        // the Ethereum surface (`getSpendingKey` / `getAkFromAsk` /
        // `getNkFromNsk` / `getIncomingViewingKey` / etc.); each HTTP
        // handler is a thin shim that translates the POST body into
        // positional JSON-RPC params and rewrites field names back
        // into the java-tron shape (`value`/`ask`/`nsk`/`ovk`/...).
        .route(
            "/wallet/getspendingkey",
            get(http_get_spending_key).post(http_get_spending_key),
        )
        .route(
            "/wallet/getexpandedspendingkey",
            read!(http_get_expanded_spending_key),
        )
        .route("/wallet/getakfromask", read!(http_get_ak_from_ask))
        .route("/wallet/getnkfromnsk", read!(http_get_nk_from_nsk))
        .route(
            "/wallet/getincomingviewingkey",
            read!(http_get_incoming_viewing_key),
        )
        .route(
            "/wallet/getdiversifier",
            get(http_get_diversifier).post(http_get_diversifier),
        )
        .route(
            "/wallet/getzenpaymentaddress",
            read!(http_get_zen_payment_address),
        )
        .route("/wallet/getrcm", get(http_get_rcm).post(http_get_rcm))
        // ---- Solidity (read-only) aliases for the same surface ----
        .route(
            "/walletsolidity/getspendingkey",
            get(http_get_spending_key).post(http_get_spending_key),
        )
        .route(
            "/walletsolidity/getexpandedspendingkey",
            read!(http_get_expanded_spending_key),
        )
        .route(
            "/walletsolidity/getakfromask",
            read!(http_get_ak_from_ask),
        )
        .route(
            "/walletsolidity/getnkfromnsk",
            read!(http_get_nk_from_nsk),
        )
        .route(
            "/walletsolidity/getincomingviewingkey",
            read!(http_get_incoming_viewing_key),
        )
        .route(
            "/walletsolidity/getdiversifier",
            get(http_get_diversifier).post(http_get_diversifier),
        )
        .route(
            "/walletsolidity/getzenpaymentaddress",
            read!(http_get_zen_payment_address),
        )
        .route(
            "/walletsolidity/getrcm",
            get(http_get_rcm).post(http_get_rcm),
        )
        .layer(axum::middleware::from_fn(numbers_as_asked))
        // TronGrid-style /v1 address-history surface (served from the
        // embedded index when [index] is enabled; a clear error
        // otherwise).
        .merge(silent_gets())
        .merge(crate::index_api::router())
        .merge(crate::index_api::archive_router())
        .merge(crate::index_api::commitment_router())
        .merge(crate::sim::sim_router())
        .with_state(state);
    // Rate-limit middleware: when the registry is empty the closure
    // returns immediately. Otherwise it parses the path tail and
    // consults the registry, rejecting with HTTP 429 on overrun.
    use axum::middleware::from_fn_with_state;
    let router = if limits.is_empty() && global.is_disabled() {
        router
    } else {
        router.layer(from_fn_with_state((limits, global), rate_limit_middleware))
    };
    router
}

/// What java answers to a GET with status 200 and no text: these it answers by
/// POST only.
fn silent_gets() -> Router<RpcState> {
    let names = [
        "accountpermissionupdate",
        "clearabi",
        "createassetissue",
        "createtransaction",
        "createwitness",
        "deploycontract",
        "estimateenergy",
        "getapprovedlist",
        "getsignweight",
        "marketcancelorder",
        "marketsellasset",
        "participateassetissue",
        "proposalapprove",
        "proposalcreate",
        "proposaldelete",
        "setaccountid",
        "transferasset",
        "triggerconstantcontract",
        "triggersmartcontract",
        "undelegateresource",
        "unfreezeasset",
        "unfreezebalance",
        "unfreezebalancev2",
        "updateaccount",
        "updateasset",
        "updateenergylimit",
        "updatesetting",
        "updatewitness",
        "votewitnessaccount",
        "withdrawbalance",
        "withdrawexpireunfreeze",
    ];
    let confirmed = ["estimateenergy", "triggerconstantcontract"].map(|name| format!("/walletsolidity/{name}"));
    names
        .iter()
        .map(|name| format!("/wallet/{name}"))
        .chain(confirmed)
        .fold(Router::new(), |router, path| router.route(&path, get(|| async {})))
}

/// Per-request rate-limit middleware. Looks up the request path's
/// last segment in the registry; on bucket overflow returns HTTP 429.
/// `PreemptibleCounter` guards are dropped after the inner handler
/// returns so the slot is freed when the response is sent.
async fn rate_limit_middleware(
    axum::extract::State((reg, global)): axum::extract::State<(
        crate::RateLimitRegistry,
        crate::GlobalRateLimiter,
    )>,
    req: axum::http::Request<axum::body::Body>,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let path = req.uri().path().to_string();
    let component = crate::rate_limit::component_for_http_path(&path);
    // Source IP for per-IP buckets — present when the server was built
    // with `into_make_service_with_connect_info::<SocketAddr>()`;
    // absent (anonymous shared bucket) otherwise.
    let ip = req
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|ci| ci.0.ip());
    let mut _guard = None;
    // Per-component first, then the node-wide limiter — java-tron's
    // RateLimiterServlet ordering (an exhausted global still consumes
    // the per-component token).
    let component_ok = match reg.get(&component) {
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
    // Hold the guard for the duration of the inner request — drops
    // automatically when the response is built. Preemptible
    // semantics: the slot is freed only after the handler returns.
    let response = next.run(req).await;
    drop(_guard);
    response
}

/// Generic forwarder: HTTP body → `params[0]` → method call →
/// address-rewritten JSON response. Handles the visible-flag base58 ↔
/// hex translation in both directions.
async fn forward_builder(
    name: &'static str,
    method: fn(&Value, &RpcState) -> Result<Value, methods::RpcError>,
    State(mut state): State<RpcState>,
    Asked { mut body, visible }: Asked,
) -> (StatusCode, Json<Value>) {
    state.visible = visible;
    // Always normalise addresses — java-tron accepts bare hex (`41...`)
    // *and* base58 (`T...`), but our JSON-RPC layer requires `0x` hex.
    // This is a no-op for already-prefixed values.
    translate_addresses_to_hex(&mut body);
    let params = Value::Array(vec![body]);
    // The method reads RocksDB-backed stores synchronously; keep it off
    // the async worker so a disk-blocked read can't starve the server
    // under heavy sync load (see `crate::blocking`).
    match crate::blocking::run_blocking(|| method(&params, &state)).await {
        Ok(mut v) => {
            let Some(transaction) = unsigned_transaction(&v, visible) else {
                // Written already as asked: a constant call or a refusal.
                return api_ok(v);
            };
            v = transaction;
            if name == "triggerSmartContract" {
                api_ok(json!({"result":{"result":true},"txid":v["txID"],"transaction":v}))
            } else {
                api_ok(v)
            }
        }
        // Of a call java tells it in the form of the call's result, with its exception.
        Err(e) if e.code == methods::INVALID_PARAMS
            && matches!(name, "triggerSmartContract" | "triggerConstantContract" | "estimateEnergy") =>
        {
            let class = if e.message == methods::INVALID_PERMISSION_ID {
                "org.tron.core.exception.InvalidHttpParameterException"
            } else {
                "org.tron.core.services.http.servlets.JsonFormat$ParseException"
            };
            let code = tron_proto::r#return::ResponseCode::OtherError;
            api_ok(methods::refusal(code, &format!("class {class} : {}", e.message), visible))
        }
        Err(e) => api_err(e),
    }
}

/// The transaction a builder made, as java writes it: without `signature`,
/// which TronWeb would take, even empty, for "already signed".
fn unsigned_transaction(envelope: &Value, visible: bool) -> Option<Value> {
    let raw = envelope.get("raw_data_hex")?.as_str()?;
    let raw = hex::decode(raw.strip_prefix("0x").unwrap_or(raw)).ok()?;
    let transaction = tron_proto::Transaction {
        raw_data: Some(tron_proto::decode_lenient::<tron_proto::transaction::Raw>(raw.as_slice()).ok()?),
        ..Default::default()
    };
    let mut printed = print_transaction(&transaction, visible);
    printed["visible"] = json!(visible);
    Some(printed)
}

/// Like [`forward_builder`] but for read endpoints that take no params.
/// Honours `?visible=true` for response rewriting.
/// Pluck java's named body fields into a positional params array and
/// call the method. `"@body"` passes the whole body as params[0].
async fn forward_mapped(
    method: fn(&Value, &RpcState) -> Result<Value, methods::RpcError>,
    fields: &'static [&'static str],
    State(mut state): State<RpcState>,
    Asked { mut body, visible }: Asked,
) -> (StatusCode, Json<Value>) {
    state.visible = visible;
    translate_addresses_to_hex(&mut body);
    let params = if fields == ["@body"] {
        Value::Array(vec![body])
    } else {
        Value::Array(
            fields
                .iter()
                .map(|f| body.get(*f).cloned().unwrap_or(Value::Null))
                .collect(),
        )
    };
    match crate::blocking::run_blocking(|| method(&params, &state)).await {
        Ok(v) => api_ok(v),
        Err(e) => api_err(e),
    }
}

async fn forward_no_arg(
    method: fn(&Value, &RpcState) -> Result<Value, methods::RpcError>,
    State(mut state): State<RpcState>,
    Query(query): Query<std::collections::HashMap<String, String>>,
    body: axum::body::Bytes,
) -> (StatusCode, Json<Value>) {
    // A body is not needed, and whatever comes in its place is no error.
    state.visible = visible_flag(&serde_json::from_slice(&body).unwrap_or_default(), &query);
    let params = Value::Array(vec![]);
    match crate::blocking::run_blocking(|| method(&params, &state)).await {
        Ok(v) => api_ok(v),
        Err(e) => api_err(e),
    }
}

/// A read of what is at the address in the body's `field`.
async fn by_address(
    read: fn(&Value, &RpcState) -> Result<Value, methods::RpcError>,
    field: &'static str,
    State(mut state): State<RpcState>,
    Asked { body, visible }: Asked,
) -> (StatusCode, Json<Value>) {
    state.visible = visible;
    let address = match read_address(&body, field, state.visible) {
        Ok(address) => address,
        Err(e) => return api_err_str(e.to_string()),
    };
    let params = json!([format!("0x{}", hex::encode(address.as_bytes()))]);
    match crate::blocking::run_blocking(|| read(&params, &state)).await {
        Ok(v) => api_ok(v),
        Err(e) => api_err(e),
    }
}

// ----- Custom read handlers (positional-args JSON-RPC methods) -----------
//
// These four methods take positional `params[i]` rather than the
// `params[0] = body_object` shape that `forward_builder` produces.
// Wrap each with a small handler that pulls the right field(s) out of
// the HTTP body, builds the positional params array, and forwards.

/// Most blocks of one list answer (java's `BLOCK_LIMIT_NUM`).
const MAX_BLOCKS: i64 = 100;

/// `/wallet/getblockbylatestnum` — `{num: N}`: the last N blocks,
/// the oldest first; `{}` for none or for a hundred and more, as in java.
async fn http_get_block_by_latest_num(state: State<RpcState>, asked: Asked) -> (StatusCode, Json<Value>) {
    latest_blocks(state, asked, false).await
}

/// The same with the last final block as the last.
async fn get_block_by_latest_num_solidity(state: State<RpcState>, asked: Asked) -> (StatusCode, Json<Value>) {
    latest_blocks(state, asked, true).await
}

async fn latest_blocks(
    State(mut state): State<RpcState>,
    Asked { body, visible }: Asked,
    solid: bool,
) -> (StatusCode, Json<Value>) {
    state.visible = visible;
    let n = match body.get("num").and_then(Value::as_i64) {
        Some(n) => n,
        None => return api_err_str("missing 'num'".into()),
    };
    if n <= 0 || n >= MAX_BLOCKS {
        return api_ok(json!({}));
    }
    answer_blocks(&state, solid, |head| (head + 1 - n).max(0)..head + 1).await
}

/// The blocks of the heights named for the head, the last block or the last
/// final one, and none above it.
async fn answer_blocks(
    state: &RpcState,
    solid: bool,
    heights: impl Fn(i64) -> std::ops::Range<i64> + Sync,
) -> (StatusCode, Json<Value>) {
    let read = |head: i64| {
        let heights = heights(head);
        methods::wallet_blocks(heights.start..heights.end.min(head + 1), state)
    };
    let result = crate::blocking::run_blocking(|| {
        if solid {
            methods::with_committed_state(state, || Ok(read(methods::final_head(state)?)))
        } else {
            Ok(read(state.dyn_props.latest_block_header_number().unwrap_or(0)))
        }
    }).await;
    match result {
        Ok(v) => api_ok(v),
        Err(e) => api_err(e),
    }
}

/// `/wallet/getblockbylimitnext` — `{startNum, endNum}`.
/// Returns blocks in `[startNum, endNum)`; `{}` for an empty range or one of
/// more than a hundred, as in java.
async fn http_get_block_by_limit_next(state: State<RpcState>, asked: Asked) -> (StatusCode, Json<Value>) {
    blocks_between(state, asked, false).await
}

/// The same, without blocks that are not final.
async fn get_block_by_limit_next_solidity(state: State<RpcState>, asked: Asked) -> (StatusCode, Json<Value>) {
    blocks_between(state, asked, true).await
}

async fn blocks_between(
    State(mut state): State<RpcState>,
    Asked { body, visible }: Asked,
    solid: bool,
) -> (StatusCode, Json<Value>) {
    state.visible = visible;
    let start = match body
        .get("startNum")
        .or_else(|| body.get("start_num"))
        .and_then(Value::as_i64)
    {
        Some(n) => n,
        None => return api_err_str("missing 'startNum'".into()),
    };
    let end = match body
        .get("endNum")
        .or_else(|| body.get("end_num"))
        .and_then(Value::as_i64)
    {
        Some(n) => n,
        None => return api_err_str("missing 'endNum'".into()),
    };
    if end <= start || end - start.max(0) > MAX_BLOCKS {
        return api_ok(json!({}));
    }
    answer_blocks(&state, solid, |_| start.max(0)..end).await
}

/// Most calls one `/wallet/bulk` may carry.
pub const MAX_BULK_CALLS: usize = 64;
/// Largest `/wallet/bulk` request body.
const MAX_BULK_REQUEST: usize = 1 << 20;
/// Budget of all answers of one bulk together; a call whose answer would
/// pass it is answered `response_too_large` on its own.
const MAX_BULK_ANSWER: usize = 16 << 20;
/// The read-only wallet methods a bulk may carry (under `/wallet/` or
/// `/walletsolidity/`). Anything else — a broadcast, a transaction
/// builder, any call that changes state — is refused per call.
const BULK_READS: &[&str] = &[
    "getnowblock",
    "getblockbynum",
    "getblockbyid",
    "getblockbylimitnext",
    "getblockbylatestnum",
    "getaccount",
    "getaccountresource",
    "getaccountnet",
    "getavailableunfreezecount",
    "getcanwithdrawunfreezeamount",
    "getchainparameters",
    "listwitnesses",
    "gettransactionbyid",
    "gettransactioninfobyid",
    "triggerconstantcontract",
    "getcontract",
    "getcontractinfo",
    "getdelegatedresource",
    "getdelegatedresourcev2",
    "getdelegatedresourceaccountindex",
    "getdelegatedresourceaccountindexv2",
    "getcandelegatedmaxsize",
    "getReward",
    "getreward",
    "getBrokerage",
    "getbrokerage",
    "getnodeinfo",
    "getnextmaintenancetime",
    "getbandwidthprices",
    "getenergyprices",
];

/// Add `POST /wallet/bulk` to `app`: a JSON list of `{path, body}` wallet
/// reads, answered as a list in the same order, each item
/// `{"status": <HTTP status>, "body": <answer>}` exactly as the call would
/// be answered alone (it runs through `app`, rate limits and gates
/// included), or `{"status": <code>, "error": <reason>}` when the call
/// is refused. Calls run one after another. Apply last, to the finished
/// router.
pub fn with_bulk(app: Router) -> Router {
    let inner = app.clone();
    app.route(
        "/wallet/bulk",
        post(
            move |connect: Option<axum::Extension<axum::extract::ConnectInfo<SocketAddr>>>,
                  body: axum::body::Bytes| {
                wallet_bulk(inner.clone(), connect.map(|c| c.0), body)
            },
        ),
    )
}

async fn wallet_bulk(
    app: Router,
    connect: Option<axum::extract::ConnectInfo<SocketAddr>>,
    body: axum::body::Bytes,
) -> (StatusCode, Json<Value>) {
    if body.len() > MAX_BULK_REQUEST {
        return (StatusCode::PAYLOAD_TOO_LARGE, Json(json!({"Error": "bulk too large"})));
    }
    let calls = match serde_json::from_slice::<Value>(&body) {
        Ok(Value::Array(calls)) if !calls.is_empty() && calls.len() <= MAX_BULK_CALLS => calls,
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"Error": format!(
                    "invalid bulk: a list of 1..={MAX_BULK_CALLS} {{path, body}} calls"
                )})),
            )
        }
    };
    let mut budget = MAX_BULK_ANSWER;
    let mut answers = Vec::with_capacity(calls.len());
    for call in &calls {
        let answer = bulk_call(&app, connect, call).await;
        let size = serde_json::to_vec(&answer).map_or(usize::MAX, |b| b.len());
        if size > budget {
            answers.push(json!({"status": 413, "error": "response_too_large"}));
        } else {
            budget -= size;
            answers.push(answer);
        }
    }
    (StatusCode::OK, Json(Value::Array(answers)))
}

async fn bulk_call(
    app: &Router,
    connect: Option<axum::extract::ConnectInfo<SocketAddr>>,
    call: &Value,
) -> Value {
    use tower::ServiceExt as _;
    let Some(path) = call.get("path").and_then(Value::as_str) else {
        return json!({"status": 400, "error": "invalid_call"});
    };
    let read = path
        .strip_prefix("/wallet/")
        .or_else(|| path.strip_prefix("/walletsolidity/"))
        .is_some_and(|method| BULK_READS.contains(&method));
    if !read {
        return json!({"status": 403, "error": "not_allowed_in_bulk"});
    }
    let body = call.get("body").cloned().unwrap_or_else(|| json!({}));
    let mut request = match axum::http::Request::post(path)
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(serde_json::to_vec(&body).unwrap_or_default()))
    {
        Ok(request) => request,
        Err(_) => return json!({"status": 400, "error": "invalid_call"}),
    };
    if let Some(connect) = connect {
        request.extensions_mut().insert(connect);
    }
    let response = match app.clone().oneshot(request).await {
        Ok(response) => response,
        Err(never) => match never {},
    };
    let status = response.status().as_u16();
    match axum::body::to_bytes(response.into_body(), MAX_BULK_ANSWER).await {
        Ok(bytes) => match serde_json::from_slice::<Value>(&bytes) {
            Ok(answer) => json!({"status": status, "body": answer}),
            Err(_) => json!({"status": status, "text": String::from_utf8_lossy(&bytes)}),
        },
        Err(_) => json!({"status": 413, "error": "response_too_large"}),
    }
}

/// `POST /wallet/getaccountbalance` —
/// `{account_identifier: {address}, block_identifier: {hash, number}}` as java, or,
/// without a block, the balance of now.
async fn http_get_account_balance(
    State(mut state): State<RpcState>,
    Asked { body, visible }: Asked,
) -> (StatusCode, Json<Value>) {
    // Account identifier — either nested `{account_identifier: {address}}`
    // (java-tron's request shape) or flat `{address}` (forgiving alias).
    let address_str = body
        .get("account_identifier")
        .and_then(|ai| ai.get("address"))
        .and_then(Value::as_str)
        .or_else(|| body.get("address").and_then(Value::as_str));
    let address_str = match address_str {
        Some(s) => s,
        None => {
            return api_err_str(
                "missing 'account_identifier.address' (or 'address')".into(),
            );
        }
    };
    let synth_body = json!({ "address": address_str });
    let addr = match read_address(&synth_body, "address", visible) {
        Ok(a) => a,
        Err(e) => return api_err_str(e.to_string()),
    };
    if let Some(block) = body.get("block_identifier") {
        state.visible = visible;
        return match crate::blocking::run_blocking(|| methods::get_account_balance(&addr, block, &state)).await {
            Ok(v) => api_ok(v),
            Err(e) => api_err(e),
        };
    }
    match crate::blocking::run_blocking(|| state.accounts.get(&addr)).await {
        Ok(account) => api_ok(json!({"balance": account.map_or(0, |account| account.balance)})),
        Err(e) => api_err(e.into()),
    }
}

/// Bind a TCP listener and serve the HTTP REST API on `addr` until
/// the caller drops the future.
pub async fn serve(state: RpcState, addr: SocketAddr) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let app = router(state);
    axum::serve(listener, app.into_make_service()).await
}

// =============================================================================
// Request → params translation helpers
// =============================================================================

/// What a request asks for: the body of a POST, or the query of a GET, under the
/// same names in java. `visible` may come in the query of either.
struct Asked {
    body: Value,
    visible: bool,
}

#[axum::async_trait]
impl<S: Send + Sync> axum::extract::FromRequest<S> for Asked {
    type Rejection = (StatusCode, Json<Value>);

    async fn from_request(request: Request, _: &S) -> Result<Self, Self::Rejection> {
        let query = query_of(&request);
        let body = asked_body(request, &query).await?;
        let body = body.ok_or_else(|| api_err_str("1:1: Expected \"{\".".into()))?;
        Ok(Self { visible: visible_flag(&body, &query), body })
    }
}

fn query_of(request: &Request) -> std::collections::HashMap<String, String> {
    Query::try_from_uri(request.uri()).map(|Query(q)| q).unwrap_or_default()
}

/// `None` for a POST without a body.
async fn asked_body(
    request: Request,
    query: &std::collections::HashMap<String, String>,
) -> Result<Option<Value>, (StatusCode, Json<Value>)> {
    use axum::extract::FromRequest as _;
    if request.method() != axum::http::Method::POST {
        return Ok(Some(query_as_body(query)));
    }
    let kind = request.headers().get(axum::http::header::CONTENT_TYPE);
    let form = kind.is_some_and(|kind| kind == "application/x-www-form-urlencoded");
    let body = axum::body::Bytes::from_request(request, &()).await.map_err(|e| {
        (e.status(), Json(json!({"Error": e.body_text(), "code": -32602})))
    })?;
    read_body(&body, form).map_err(|e| api_err_str(e.into()))
}

/// As java's `PostParams`: JSON whatever it is said to be, and pairs where they are
/// said to be a form.
fn read_body(body: &[u8], form: bool) -> Result<Option<Value>, &'static str> {
    const MAX_PAIRS: usize = 1000;
    if body.is_empty() {
        return Ok(None);
    }
    match serde_json::from_slice(body) {
        Ok(Value::Object(mut asked)) => {
            for (name, value) in &mut asked {
                if let Value::String(text) = value {
                    *value = typed(name, text);
                }
            }
            return Ok(Some(Value::Object(asked)));
        }
        Err(_) if form => {}
        _ => return Err("INVALID JSON body"),
    }
    if body.iter().filter(|b| **b == b'&').count() >= MAX_PAIRS {
        return Err("form has too many parameters, the limit is 1000");
    }
    let mut asked = serde_json::Map::new();
    for pair in body.split(|b| *b == b'&').filter(|pair| !pair.is_empty()) {
        let (name, value) = match pair.iter().position(|b| *b == b'=') {
            Some(at) => (&pair[..at], &pair[at + 1..]),
            None => (pair, &[][..]),
        };
        let (name, value) = unescape(name).zip(unescape(value)).ok_or("INVALID form body")?;
        match asked.get_mut(&name) {
            None => {
                let value = typed(&name, &value);
                asked.insert(name, value);
            }
            Some(Value::Array(values)) => values.push(json!(value)),
            Some(first) => *first = json!([first.take(), value]),
        }
    }
    Ok(Some(Value::Object(asked)))
}

/// A name or a value of a form; `None` for a `%` without its two digits.
fn unescape(text: &[u8]) -> Option<String> {
    let mut out = Vec::with_capacity(text.len());
    let mut rest = text;
    while let [first, after @ ..] = rest {
        rest = after;
        out.push(match first {
            b'+' => b' ',
            b'%' => {
                let (digits, after) = rest.split_at_checked(2)?;
                rest = after;
                hex::decode(digits).ok()?[0]
            }
            other => *other,
        });
    }
    Some(String::from_utf8_lossy(&out).into_owned())
}

/// java has numbers of 64 bits as text for `int64_as_string=true`, for a GET only.
async fn numbers_as_asked(request: Request, next: axum::middleware::Next) -> axum::response::Response {
    let asked = request.method() == axum::http::Method::GET
        && query_of(&request).get("int64_as_string").is_some_and(|text| text.eq_ignore_ascii_case("true"));
    let answer = next.run(request);
    if asked {
        crate::java_json::INT64_AS_STRING.scope((), answer).await
    } else {
        answer.await
    }
}

/// A query as the body that asks for the same. What is not a number where one
/// is wanted stays text, for the read to refuse.
fn query_as_body(query: &std::collections::HashMap<String, String>) -> Value {
    let fields = query.iter().map(|(name, text)| {
        // java takes either of `getavailableunfreezecount`.
        let name = if name == "ownerAddress" { "owner_address" } else { name };
        (name.to_owned(), typed(name, text))
    });
    Value::Object(fields.collect())
}

/// What `text` means in the field `name`, or the text itself.
fn typed(name: &str, text: &str) -> Value {
    match name {
        "num" | "startNum" | "endNum" | "offset" | "limit" | "type" | "timestamp" | "id" => {
            text.parse::<i64>().map_or_else(|_| json!(text), |n| json!(n))
        }
        "detail" | "lock" | "is_add_approval" | "support" if text.eq_ignore_ascii_case("true") => json!(true),
        "detail" | "lock" | "is_add_approval" | "support" if text.eq_ignore_ascii_case("false") => json!(false),
        _ => json!(text),
    }
}

/// Default-true on missing — both query strings and JSON bodies write
/// the absence as no-key, and java-tron defaults `visible` to `false`.
/// We default to `false` to match.
fn visible_flag(body: &Value, query: &std::collections::HashMap<String, String>) -> bool {
    match body.get("visible") {
        Some(Value::Bool(v)) => return *v,
        // As a form has it.
        Some(Value::String(v)) => return v.eq_ignore_ascii_case("true"),
        _ => {}
    }
    if let Some(s) = query.get("visible") {
        return matches!(s.to_lowercase().as_str(), "true" | "1");
    }
    false
}

/// Pull an address field from a JSON body. It is a `T...` base58 string with
/// `visible` or by its form, otherwise hex (`0x41...` or `41...`).
fn read_address(body: &Value, field: &str, visible: bool) -> Result<Address, ApiError> {
    let s = body
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::BadRequest(format!("missing {field}")))?;
    if (visible && hex::decode(s.strip_prefix("0x").unwrap_or(s)).is_err()) || s.starts_with('T') {
        tron_crypto::base58check::decode_address(s)
            .map_err(|e| ApiError::BadRequest(format!("{field} base58: {e:?}")))
    } else {
        // Reuse the eth-style decoder used by JSON-RPC handlers.
        let s = s.strip_prefix("0x").unwrap_or(s);
        let raw = hex::decode(s).map_err(|e| ApiError::BadRequest(format!("{field} hex: {e}")))?;
        let bytes = match raw.len() {
            21 if raw[0] == 0x41 => raw,
            20 => {
                let mut full = Vec::with_capacity(21);
                full.push(0x41);
                full.extend_from_slice(&raw);
                full
            }
            _ => {
                return Err(ApiError::BadRequest(format!(
                    "{field} must be 20 or 21 bytes hex, got {} bytes",
                    raw.len()
                )))
            }
        };
        let mut buf = [0u8; 21];
        buf.copy_from_slice(&bytes);
        Ok(Address::from_raw(buf))
    }
}

/// java-tron's HTTP API formats addresses as `41<20 hex>` (no `0x`)
/// when visible is false; `T...` base58 when visible is true.
/// Our internal `methods::*` functions emit `0x41<20 hex>`; we strip
/// the `0x` for HTTP compatibility.
fn format_address(addr_bytes: &[u8], visible: bool) -> String {
    if addr_bytes.len() == 21 && visible {
        let mut buf = [0u8; 21];
        buf.copy_from_slice(addr_bytes);
        return tron_crypto::base58check::encode_address(&Address::from_raw(buf));
    }
    hex::encode(addr_bytes)
}

/// Fields whose values are TRON addresses, used by both
/// [`rewrite_addresses`] (response side) and
/// [`translate_addresses_to_hex`] (request side).
static ADDR_FIELDS: &[&str] = &[
    "address",
    "owner_address",
    "ownerAddress",
    "to_address",
    "toAddress",
    "contract_address",
    "contractAddress",
    "from",
    "fromAddress",
    "to",
    "origin_address",
    "originAddress",
    "transfer_to_address",
    "transferToAddress",
    "caller_address",
    "callerAddress",
    "witness_address",
    "witnessAddress",
    "receiver_address",
    "receiverAddress",
    "account_address",
    "accountAddress",
    "vote_address",
    "voteAddress",
];

/// Walk an incoming HTTP body and normalise every address field into
/// the `0x`-prefixed hex form the JSON-RPC method handlers expect:
/// * `T...` (34 chars) → base58-decode → `0x41...`
/// * bare hex (`41...` or `...`) → prepend `0x`
/// * already-`0x`-prefixed → leave alone
/// * non-string or unknown shape → leave alone (downstream parser
///   will reject with a clear error)
pub(crate) fn translate_addresses_to_hex(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if ADDR_FIELDS.contains(&k.as_str()) {
                    if let Some(s) = v.as_str() {
                        if let Some(normalized) = normalize_address_string(s) {
                            *v = Value::String(normalized);
                        }
                    }
                }
                translate_addresses_to_hex(v);
            }
        }
        Value::Array(arr) => {
            for item in arr.iter_mut() {
                translate_addresses_to_hex(item);
            }
        }
        _ => {}
    }
}

fn normalize_address_string(s: &str) -> Option<String> {
    if s.starts_with("0x") || s.starts_with("0X") {
        return None;
    }
    if s.starts_with('T') && s.len() == 34 {
        if let Ok(addr) = tron_crypto::base58check::decode_address(s) {
            return Some(format!("0x{}", hex::encode(addr.as_bytes())));
        }
        return None;
    }
    // Treat any other purely-hex string as bare hex needing the `0x`
    // prefix. Reject obvious non-hex (e.g., URLs, asset names) by
    // checking every char.
    if !s.is_empty() && s.chars().all(|c| c.is_ascii_hexdigit()) {
        return Some(format!("0x{s}"));
    }
    None
}

/// Walk a JSON value and translate every field whose name is in the
/// `address_fields` set: strip leading `0x`, and (if `visible`)
/// convert to base58. This is the post-processing step matching
/// java-tron's `Util.formatAddress`/`setVisible`.
pub(crate) fn rewrite_addresses(value: &mut Value, visible: bool) {
    match value {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if ADDR_FIELDS.contains(&k.as_str()) {
                    if let Some(s) = v.as_str() {
                        // Accept both `0x41...` and `41...`. Decode +
                        // re-encode under the desired format.
                        let stripped = s.strip_prefix("0x").unwrap_or(s);
                        if let Ok(raw) = hex::decode(stripped) {
                            *v = Value::String(format_address(&raw, visible));
                            continue;
                        }
                    }
                }
                // java's `visible=true` also renders `account_name` as
                // readable text (the serializer emits hex bytes under the
                // default visible=false, matching proto3 JsonFormat).
                if visible && k == "account_name" {
                    if let Some(s) = v.as_str() {
                        if let Ok(raw) = hex::decode(s) {
                            *v = Value::String(String::from_utf8_lossy(&raw).into_owned());
                            continue;
                        }
                    }
                }
                rewrite_addresses(v, visible);
            }
        }
        Value::Array(arr) => {
            for item in arr.iter_mut() {
                rewrite_addresses(item, visible);
            }
        }
        _ => {}
    }
}

// =============================================================================
// Endpoint handlers
// =============================================================================

async fn get_now_block(
    State(state): State<RpcState>,
    Query(query): Query<std::collections::HashMap<String, String>>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let visible = visible_flag(&serde_json::from_slice(&body).unwrap_or_default(), &query);
    // Synchronous store reads — run off the async worker so a
    // disk-blocked read can't starve the server under heavy sync load
    // (see `crate::blocking`).
    let printed = crate::blocking::run_blocking(|| {
        resolve_head_block(&state).map(|(id, block)| print_block(&id, &block, visible))
    }).await;
    // Genuinely no head yet (pre-genesis). java-tron's getNowBlock
    // returns an empty block envelope in that case.
    api_ok(printed.unwrap_or_else(|| json!({})))
}

async fn get_now_block_solidity(
    State(state): State<RpcState>,
    Query(query): Query<std::collections::HashMap<String, String>>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let visible = visible_flag(&serde_json::from_slice(&body).unwrap_or_default(), &query);
    let result = crate::blocking::run_blocking(|| {
        methods::with_committed_state(&state, || {
            let Ok(id) = state.block_index.get(methods::final_head(&state)?) else {
                return Ok(json!({}));
            };
            let Ok(block) = state.blocks.get_raw(&id) else {
                return Ok(json!({}));
            };
            Ok(print_block(&id, &block, visible))
        })
    }).await;
    match result {
        Ok(v) => api_ok(v),
        Err(e) => api_err(e),
    }
}

/// Resolve the current head block (`getNowBlock` / java's
/// `dbManager.getHead()`).
///
/// The head pointer (`latest_block_header_hash`) is written *after* the
/// block bytes and the `block_index` row during apply, so a read that
/// observes the hash always finds the block. Resolving via the hash is a
/// single cross-store hop (dyn_props → blocks); the number→index→blocks
/// path is kept only as a fallback for snapshots that pre-date the hash
/// key. Returns `None` only when there is genuinely no head yet.
fn resolve_head_block(state: &RpcState) -> Option<(tron_types::BlockId, Vec<u8>)> {
    if let Ok(Some(raw)) = state.dyn_props.latest_block_header_hash() {
        let id = tron_types::BlockId::from_raw(raw);
        if let Ok(block) = state.blocks.get_raw(&id) {
            return Some((id, block));
        }
    }
    let head = state.dyn_props.latest_block_header_number().unwrap_or(0);
    let id = state.block_index.get(head).ok()?;
    let block = state.blocks.get_raw(&id).ok()?;
    Some((id, block))
}

/// `/monitor/getstatsinfo` handler — `methods::get_stats_info` is
/// arg-free so this is just a thin axum wrapper.
async fn get_stats_info(State(state): State<RpcState>) -> impl IntoResponse {
    api_ok(crate::blocking::run_blocking(|| methods::get_stats_info(&json!([]), &state)).await)
}

// =============================================================================
// Shielded key-derivation servlets
// =============================================================================
//
// Mirror java-tron's `/wallet/getspendingkey` family. Each handler
// pulls fields out of the POST body (or returns immediately for the
// arg-free ones), forwards to the matching JSON-RPC method, and
// reshapes the response into the field names java-tron uses on the
// wire. `0x` prefixes are NOT emitted — java-tron clients expect
// raw lowercase hex, so we strip the prefix the JSON-RPC layer adds.

fn strip_0x_in_object(value: &mut Value) {
    match value {
        Value::String(s) => {
            if let Some(rest) = s.strip_prefix("0x") {
                *s = rest.to_string();
            }
        }
        Value::Array(arr) => {
            for v in arr {
                strip_0x_in_object(v);
            }
        }
        Value::Object(map) => {
            for v in map.values_mut() {
                strip_0x_in_object(v);
            }
        }
        _ => {}
    }
}

/// Pull a `"value"` hex string out of a JSON body. Java-tron's
/// shielded servlets use `{"value": "<hex>"}` consistently for the
/// one-arg shape; clients pass it WITHOUT a `0x` prefix. The
/// JSON-RPC layer's parser requires the prefix, so we re-add it
/// before forwarding.
fn body_value_hex(body: &Value) -> Option<String> {
    body.get("value")
        .and_then(|v| v.as_str())
        .map(|s| ensure_0x_prefix(s))
}

fn ensure_0x_prefix(s: &str) -> String {
    if s.starts_with("0x") || s.starts_with("0X") {
        s.to_string()
    } else {
        format!("0x{s}")
    }
}

async fn http_get_spending_key(State(state): State<RpcState>) -> impl IntoResponse {
    let params = json!([]);
    match methods::get_spending_key(&params, &state) {
        Ok(mut v) => {
            strip_0x_in_object(&mut v);
            api_ok(v)
        }
        Err(e) => api_err(e),
    }
}

async fn http_get_expanded_spending_key(
    State(state): State<RpcState>,
    Asked { body, .. }: Asked,
) -> impl IntoResponse {
    let Some(hex_str) = body_value_hex(&body) else {
        return api_err(methods::RpcError::invalid_params(
            "missing `value` field with the 32-byte spending key",
        ));
    };
    let params = json!([hex_str]);
    match methods::get_expanded_spending_key(&params, &state) {
        Ok(mut v) => {
            strip_0x_in_object(&mut v);
            api_ok(v)
        }
        Err(e) => api_err(e),
    }
}

async fn http_get_ak_from_ask(
    State(state): State<RpcState>,
    Asked { body, .. }: Asked,
) -> impl IntoResponse {
    let Some(hex_str) = body_value_hex(&body) else {
        return api_err(methods::RpcError::invalid_params(
            "missing `value` field with the 32-byte ask scalar",
        ));
    };
    let params = json!([hex_str]);
    match methods::get_ak_from_ask(&params, &state) {
        Ok(mut v) => {
            strip_0x_in_object(&mut v);
            api_ok(v)
        }
        Err(e) => api_err(e),
    }
}

async fn http_get_nk_from_nsk(
    State(state): State<RpcState>,
    Asked { body, .. }: Asked,
) -> impl IntoResponse {
    let Some(hex_str) = body_value_hex(&body) else {
        return api_err(methods::RpcError::invalid_params(
            "missing `value` field with the 32-byte nsk scalar",
        ));
    };
    let params = json!([hex_str]);
    match methods::get_nk_from_nsk(&params, &state) {
        Ok(mut v) => {
            strip_0x_in_object(&mut v);
            api_ok(v)
        }
        Err(e) => api_err(e),
    }
}

async fn http_get_incoming_viewing_key(
    State(state): State<RpcState>,
    Asked { body, .. }: Asked,
) -> impl IntoResponse {
    let ak = body.get("ak").and_then(|v| v.as_str()).map(ensure_0x_prefix);
    let nk = body.get("nk").and_then(|v| v.as_str()).map(ensure_0x_prefix);
    let (Some(ak), Some(nk)) = (ak, nk) else {
        return api_err(methods::RpcError::invalid_params(
            "missing `ak` or `nk` field; both are required",
        ));
    };
    let params = json!([ak, nk]);
    match methods::get_incoming_viewing_key(&params, &state) {
        Ok(mut v) => {
            strip_0x_in_object(&mut v);
            api_ok(v)
        }
        Err(e) => api_err(e),
    }
}

async fn http_get_diversifier(State(state): State<RpcState>) -> impl IntoResponse {
    let params = json!([]);
    match methods::get_diversifier(&params, &state) {
        Ok(mut v) => {
            strip_0x_in_object(&mut v);
            api_ok(v)
        }
        Err(e) => api_err(e),
    }
}

async fn http_get_zen_payment_address(
    State(state): State<RpcState>,
    Asked { body, .. }: Asked,
) -> impl IntoResponse {
    let ivk = body.get("ivk").and_then(|v| v.as_str()).map(ensure_0x_prefix);
    let d = body.get("d").and_then(|v| v.as_str()).map(ensure_0x_prefix);
    let (Some(ivk), Some(d)) = (ivk, d) else {
        return api_err(methods::RpcError::invalid_params(
            "missing `ivk` or `d` field; both are required",
        ));
    };
    let params = json!([ivk, d]);
    match methods::get_zen_payment_address(&params, &state) {
        Ok(mut v) => {
            strip_0x_in_object(&mut v);
            api_ok(v)
        }
        Err(e) => api_err(e),
    }
}

async fn http_get_rcm(State(state): State<RpcState>) -> impl IntoResponse {
    let params = json!([]);
    match methods::get_rcm(&params, &state) {
        Ok(mut v) => {
            strip_0x_in_object(&mut v);
            api_ok(v)
        }
        Err(e) => api_err(e),
    }
}

/// The block of `getblockbynum`: as in java the first one where none is named.
fn block_number(body: &Value) -> Option<i64> {
    body.get("num").map_or(Some(0), Value::as_i64)
}

async fn get_block_by_num(
    State(state): State<RpcState>,
    Asked { body, visible }: Asked,
) -> impl IntoResponse {
    let Some(num) = block_number(&body) else {
        return api_err_str("'num' is not a number".into());
    };
    let printed = crate::blocking::run_blocking(|| {
        let id = state.block_index.get(num).ok()?;
        let block = state.blocks.get_raw(&id).ok()?;
        Some(print_block(&id, &block, visible))
    }).await;
    api_ok(printed.unwrap_or_else(|| json!({})))
}

async fn get_block_by_num_solidity(
    State(state): State<RpcState>,
    Asked { body, visible }: Asked,
) -> impl IntoResponse {
    let Some(num) = block_number(&body) else {
        return api_err_str("'num' is not a number".into());
    };
    let result = crate::blocking::run_blocking(|| {
        methods::with_committed_state(&state, || {
            if num < 0 || num > methods::final_head(&state)? {
                return Ok(json!({}));
            }
            let Ok(id) = state.block_index.get(num) else {
                return Ok(json!({}));
            };
            let Ok(block) = state.blocks.get_raw(&id) else {
                return Ok(json!({}));
            };
            Ok(print_block(&id, &block, visible))
        })
    }).await;
    match result {
        Ok(v) => api_ok(v),
        Err(e) => api_err(e),
    }
}

/// The block of an id, when it is final.
async fn get_block_by_id_solidity(State(state): State<RpcState>, Asked { body, visible }: Asked) -> (StatusCode, Json<Value>) {
    let asked = json!({"id_or_num": body["value"], "detail": true, "visible": visible});
    if body["value"].as_str().is_none_or(|id| id.trim_start_matches("0x").len() != 64) {
        return api_err_str("'value' must be a 32-byte hex string".into());
    }
    answer_get_block(&state, &Default::default(), asked, true).await
}

async fn get_block_by_id(
    State(state): State<RpcState>,
    Asked { body, visible }: Asked,
) -> impl IntoResponse {
    let hash_str = match body.get("value").and_then(Value::as_str) {
        Some(s) => s.to_string(),
        None => return api_err_str("missing 'value' (block id)".into()),
    };
    let hash_str = hash_str.strip_prefix("0x").unwrap_or(&hash_str);
    let bytes = match hex::decode(hash_str) {
        Ok(b) if b.len() == 32 => b,
        _ => return api_err_str("'value' must be a 32-byte hex string".into()),
    };
    let mut raw = [0u8; 32];
    raw.copy_from_slice(&bytes);
    let id = tron_types::BlockId::from_raw(raw);
    let printed = crate::blocking::run_blocking(|| {
        state.blocks.get_raw(&id).map(|block| print_block(&id, &block, visible))
    }).await;
    api_ok(printed.unwrap_or_else(|_| json!({})))
}

/// `/wallet/getblock` — `{id_or_num?, detail?}`. java-tron's
/// unified block fetch: `id_or_num` is either a numeric string (block
/// number) or a 32-byte block-hash hex; absent → head block. Renders the
/// TRON HTTP block shape (`print_block`) like the other
/// `/wallet/getblock*` routes, NOT the ETH-style JSON-RPC shape. As in java
/// the transactions are told only with `detail: true`.
async fn http_get_block(State(state): State<RpcState>, request: Request) -> (StatusCode, Json<Value>) {
    asked_get_block(&state, request, false).await
}

/// `/walletsolidity/getblock` — the same over solidified blocks only:
/// absent → the solidified head, a block above it or off the chain → `{}`.
async fn get_block_solidity(State(state): State<RpcState>, request: Request) -> (StatusCode, Json<Value>) {
    asked_get_block(&state, request, true).await
}

async fn asked_get_block(state: &RpcState, request: Request, solid: bool) -> (StatusCode, Json<Value>) {
    let query = query_of(&request);
    match asked_body(request, &query).await {
        // Asked for nothing, it is the last block.
        Ok(body) => answer_get_block(state, &query, body.unwrap_or_else(|| query_as_body(&query)), solid).await,
        Err(refused) => refused,
    }
}

async fn answer_get_block(
    state: &RpcState,
    query: &std::collections::HashMap<String, String>,
    body: Value,
    solid: bool,
) -> (StatusCode, Json<Value>) {
    let visible = visible_flag(&body, query);
    let detail = body.get("detail").and_then(Value::as_bool).unwrap_or(false);
    let id_or_num = body.get("id_or_num").or_else(|| body.get("idOrNum"));
    // `last`: the final block, where only the final ones are told.
    let find = |last: Option<i64>| {
        let id = match id_or_num {
            // Numeric (string or JSON number) → block number.
            Some(Value::Number(n)) => state.block_index.get(n.as_i64()?).ok()?,
            Some(Value::String(s)) if s.parse::<i64>().is_ok() => {
                state.block_index.get(s.parse::<i64>().ok()?).ok()?
            }
            // 32-byte hex → block hash.
            Some(Value::String(s)) => {
                let bytes = hex::decode(s.strip_prefix("0x").unwrap_or(s)).ok()?;
                tron_types::BlockId::from_raw(bytes.try_into().ok()?)
            }
            // Absent → head block.
            _ => {
                let head = last.or_else(|| state.dyn_props.latest_block_header_number()).unwrap_or(0);
                state.block_index.get(head).ok()?
            }
        };
        let block = state.blocks.get_raw(&id).ok()?;
        if let Some(last) = last {
            let number = id.num() as i64;
            if number > last || state.block_index.get(number).ok()? != id {
                return None;
            }
        }
        Some((id, block))
    };
    let result = crate::blocking::run_blocking(|| {
        let read = || {
            let last = if solid { Some(methods::final_head(state)?) } else { None };
            let Some((id, block)) = find(last) else {
                return Ok(json!({}));
            };
            Ok(if detail { print_block(&id, &block, visible) } else { print_block_header(&id, &block, visible) })
        };
        if solid {
            methods::with_committed_state(state, read)
        } else {
            read()
        }
    }).await;
    match result {
        Ok(v) => api_ok(v),
        Err(e) => api_err(e),
    }
}

async fn get_transaction_by_id(
    state: State<RpcState>,
    asked: Asked,
) -> impl IntoResponse {
    transaction_by_id(methods::wallet_transaction_by_id, state, asked).await
}

async fn get_transaction_by_id_solidity(
    state: State<RpcState>,
    asked: Asked,
) -> impl IntoResponse {
    transaction_by_id(methods::wallet_transaction_by_id_solidity, state, asked).await
}

async fn get_transaction_info_by_id(
    state: State<RpcState>,
    asked: Asked,
) -> impl IntoResponse {
    transaction_by_id(methods::get_transaction_info_by_id, state, asked).await
}

async fn get_transaction_info_by_id_solidity(
    state: State<RpcState>,
    asked: Asked,
) -> impl IntoResponse {
    transaction_by_id(methods::get_transaction_info_by_id_solidity, state, asked).await
}

async fn get_transaction_from_pending(state: State<RpcState>, asked: Asked) -> impl IntoResponse {
    transaction_by_id(methods::get_transaction_from_pending, state, asked).await
}

async fn get_transaction_receipt_by_id(state: State<RpcState>, asked: Asked) -> impl IntoResponse {
    transaction_by_id(methods::get_transaction_receipt_by_id, state, asked).await
}

/// A read asked for `{value: <transaction id>}`.
async fn transaction_by_id(
    read: fn(&Value, &RpcState) -> Result<Value, methods::RpcError>,
    State(mut state): State<RpcState>,
    Asked { body, visible }: Asked,
) -> (StatusCode, Json<Value>) {
    state.visible = visible;
    let Some(txid) = body.get("value").and_then(Value::as_str) else {
        return api_err_str("missing 'value' (tx id)".into());
    };
    let params = json!([ensure_0x_prefix(txid)]);
    match crate::blocking::run_blocking(|| read(&params, &state)).await {
        Ok(v) => api_ok(v),
        Err(e) => api_err(e),
    }
}

async fn validate_address(
    State(state): State<RpcState>,
    Asked { body, .. }: Asked,
) -> impl IntoResponse {
    let addr = match body.get("address").and_then(Value::as_str) {
        Some(s) => s.to_string(),
        None => return api_err_str("missing 'address'".into()),
    };
    match methods::validate_address(&Value::Array(vec![Value::String(addr)]), &state) {
        Ok(v) => api_ok(v),
        Err(e) => api_err(e),
    }
}

/// `POST /wallet/broadcasttransaction`. On success java writes no `code`:
/// TronWeb takes any for a failure. `txid` is there also beside a refusal,
/// where the body names a transaction.
async fn broadcast_transaction(
    State(state): State<RpcState>,
    Asked { body, visible }: Asked,
) -> impl IntoResponse {
    // Preserve raw_data_hex AND signatures from the TronWeb envelope.
    let inner = body.get("transaction").cloned().unwrap_or(body);
    match crate::blocking::run_blocking(|| methods::broadcast(&inner, &state)).await {
        Ok((outcome, id)) => {
            let mut v = crate::java_json::print(&broadcast_return(&outcome), visible);
            if let Some(id) = id {
                v["txid"] = json!(hex::encode(id));
            }
            api_ok(v)
        }
        Err(e) => api_err(e),
    }
}

/// `POST /wallet/broadcasthex` — body `{transaction: <hex>}`. java always
/// writes `code` and `message` here, the message as text, and the transaction
/// as a string of JSON.
async fn broadcast_hex(
    State(state): State<RpcState>,
    Asked { body, .. }: Asked,
) -> impl IntoResponse {
    let Some(wire) = body.get("transaction").and_then(Value::as_str) else {
        return api_err_str("missing 'transaction'".into());
    };
    let wire = ensure_0x_prefix(wire);
    let bytes = hex::decode(&wire[2..]).unwrap_or_default();
    // The id java gives it, whatever the order its fields were sent in.
    let kept = tron_types::wire::transaction_as_java_keeps_it(&bytes, tron_chainbase::fork::chain_knows_pq());
    let (Some(id), Ok(transaction)) = (
        kept.and_then(|kept| tron_types::tx_id_from_tx_bytes(&kept)),
        tron_proto::decode_lenient::<tron_proto::Transaction>(bytes.as_slice()),
    ) else {
        return api_err_str("'transaction' is not a transaction in hexadecimal".into());
    };
    match crate::blocking::run_blocking(|| methods::broadcast(&Value::String(wire), &state)).await {
        Ok((outcome, _)) => {
            let answer = broadcast_return(&outcome);
            api_ok(json!({
                "result": answer.result,
                "code": answer.code().as_str_name(),
                "message": String::from_utf8_lossy(&answer.message),
                "transaction": crate::java_json::print(&transaction, true).to_string(),
                "txid": hex::encode(id),
            }))
        }
        Err(e) => api_err(e),
    }
}

/// java's `Return` of a broadcast.
fn broadcast_return(outcome: &crate::SubmitOutcome) -> tron_proto::Return {
    match outcome {
        crate::SubmitOutcome::Rejected { code, reason } => tron_proto::Return {
            result: false,
            code: code.java_number(),
            message: code.java_message(reason).into_bytes(),
        },
        _ => tron_proto::Return { result: true, ..Default::default() },
    }
}

// =============================================================================
// Response helpers
// =============================================================================

// java wallet HTTP serializes an absent protobuf message as {}, unlike JSON-RPC null.
fn api_ok(v: Value) -> (StatusCode, Json<Value>) {
    (
        StatusCode::OK,
        Json(if v.is_null() { json!({}) } else { v }),
    )
}

fn api_err(e: methods::RpcError) -> (StatusCode, Json<Value>) {
    (
        StatusCode::OK,
        Json(json!({
            "Error": e.message,
            "code": e.code,
        })),
    )
}

fn api_err_str(msg: String) -> (StatusCode, Json<Value>) {
    (
        StatusCode::OK,
        Json(json!({
            "Error": msg,
            "code": -32602,
        })),
    )
}

#[derive(Debug, thiserror::Error)]
enum ApiError {
    #[error("{0}")]
    BadRequest(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn visible_true_renders_account_name_as_text() {
        let mut v = json!({ "account_name": hex::encode("Blackhole") });
        rewrite_addresses(&mut v, true);
        assert_eq!(v["account_name"], json!("Blackhole"));
        // visible=false leaves the hex untouched (java parity).
        let mut v = json!({ "account_name": hex::encode("Blackhole") });
        rewrite_addresses(&mut v, false);
        assert_eq!(v["account_name"], json!(hex::encode("Blackhole")));
    }

    #[test]
    fn rewrite_addresses_handles_hex_to_base58() {
        let mut v = json!({
            "address": "0x412e988a386a799f506693793c6a5af6b54dfaabfb",
            "amount": 100,
            "nested": {
                "owner_address": "412e988a386a799f506693793c6a5af6b54dfaabfb",
            },
        });
        rewrite_addresses(&mut v, true);
        let s = v["address"].as_str().unwrap();
        assert!(s.starts_with('T'), "expected T-prefixed address, got {s}");
        let nested = v["nested"]["owner_address"].as_str().unwrap();
        assert!(nested.starts_with('T'));
        // Non-address fields untouched.
        assert_eq!(v["amount"], 100);
    }

    #[test]
    fn rewrite_addresses_strips_0x_when_visible_false() {
        let mut v = json!({
            "owner_address": "0x412e988a386a799f506693793c6a5af6b54dfaabfb",
        });
        rewrite_addresses(&mut v, false);
        assert_eq!(
            v["owner_address"].as_str().unwrap(),
            "412e988a386a799f506693793c6a5af6b54dfaabfb",
            "java-tron writes addresses as no-0x hex when visible=false"
        );
    }

    #[test]
    fn read_address_accepts_base58_when_visible_true() {
        let body = json!({
            "address": "TEDapYSVvAZ3aYH7w8N9tMEEFKaNKUD5Bp",
        });
        let addr = read_address(&body, "address", true).unwrap();
        assert_eq!(addr.as_bytes()[0], 0x41);
        assert_eq!(addr.as_bytes().len(), 21);
    }

    #[test]
    fn read_address_accepts_hex_when_visible_false() {
        let body = json!({
            "address": "412e988a386a799f506693793c6a5af6b54dfaabfb",
        });
        let addr = read_address(&body, "address", false).unwrap();
        assert_eq!(addr.as_bytes()[0], 0x41);
        assert_eq!(addr.as_bytes().len(), 21);
    }

    #[test]
    fn read_address_accepts_20_byte_eth_form_when_visible_false() {
        // 20-byte form (without 0x41 prefix) — the eth-style form
        // that our JSON-RPC layer also accepts.
        let body = json!({
            "address": "0x2e988a386a799f506693793c6a5af6b54dfaabfb",
        });
        let addr = read_address(&body, "address", false).unwrap();
        assert_eq!(addr.as_bytes()[0], 0x41);
        assert_eq!(&addr.as_bytes()[1..], &hex::decode("2e988a386a799f506693793c6a5af6b54dfaabfb").unwrap());
    }

    #[test]
    fn visible_flag_defaults_false() {
        let body = json!({});
        let query = std::collections::HashMap::new();
        assert!(!visible_flag(&body, &query));
    }

    #[test]
    fn visible_flag_picks_up_query_string() {
        let body = json!({});
        let mut q = std::collections::HashMap::new();
        q.insert("visible".into(), "true".into());
        assert!(visible_flag(&body, &q));
        let mut q2 = std::collections::HashMap::new();
        q2.insert("visible".into(), "1".into());
        assert!(visible_flag(&body, &q2));
    }

    #[test]
    fn visible_flag_body_overrides_query() {
        let body = json!({ "visible": false });
        let mut q = std::collections::HashMap::new();
        q.insert("visible".into(), "true".into());
        assert!(!visible_flag(&body, &q));
    }
}

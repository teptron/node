//! The node's JSON-RPC and HTTP interfaces, backed by `tron-chainbase` state:
//! java-tron's `eth_*`, `net_*` and `web3_*` methods, its `/wallet` and
//! `/walletsolidity` endpoints ([`http_rest`]), account history, the archive of
//! state and fork simulation.

pub mod abi;
pub mod blocking;
pub mod builder;
pub mod bundler;
pub mod eth_simulate;
pub mod filters;
pub mod http_rest;
pub mod index_api;
pub use index_api::ArchiveApiState;
pub mod last_block;
pub use last_block::{LastBlock, Rows};
pub(crate) mod java_json;
pub mod mempool;
pub mod metrics;
pub mod network;
pub mod pubsub;
pub mod rate_limit;
pub mod server;
pub mod methods;
pub mod shielded_address;
mod transaction_json;
pub mod sim;
pub mod state;

pub use filters::{FilterKind, FilterRegistry, LogFilter};
pub use mempool::{InMemoryMempool, Mempool, RefusalCode, SubmitOutcome};
pub use metrics::Metrics;
pub use network::Network;
pub use pubsub::{HeadEvent, LogEvent, PubSubBroker, SyncEvent};
pub mod lite_gate;
pub use rate_limit::{
    build_rate_limit, component_for_http_path, normalize_component, parse_params,
    GlobalRateLimiter, IpQpsBuckets, PreemptibleCounter, QpsBucket, RateLimit,
    RateLimitRegistry,
};
pub use server::{serve, RpcServer};
pub use state::{EthCallBackends, RpcState};

/// What `eth_chainId` reports on mainnet: the last four bytes of its genesis
/// id. Not the number of the P2P network, 11111.
pub const MAINNET_CHAIN_ID: u64 = 0x2b66_53dc;

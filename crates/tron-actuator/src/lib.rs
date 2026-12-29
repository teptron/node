//! Transaction-execution layer (the "actuator" tier in java-tron).
//!
//! For each TRON contract type (Transfer, Vote, Freeze, AssetIssue, …)
//! there's a pair of pure functions:
//!
//! * `validate_*` — read-only check that the contract is legal in the
//!   current state. Returns [`ActuatorError`] on rejection.
//! * `execute_*` — apply the state transition. Must only be called *after*
//!   a successful validate, and assumes the same state. The return value
//!   is an [`ExecutionResult`] with the fee and what the stored
//!   `TransactionInfo` tells of the contract.
//!
//! [`dispatch`] picks the pair by the contract's type.

pub mod account;
pub mod asset;
pub mod contract_admin;
pub mod deferred;
pub mod delegate;
pub mod dispatch;
pub mod exchange;
pub mod freeze;
pub mod freeze_v2;
pub mod helpers;
pub mod jdk_dtoa;
pub mod market;
pub mod permission;
pub mod proposal;
pub mod shielded_transfer;
pub mod transfer;
pub mod vote_witness;
pub mod witness;

pub use dispatch::{dispatch_execute, dispatch_validate, ActuatorStores, ActuatorTxCtx};
pub use helpers::{check_add, check_mul, check_sub, decode_address};
pub use transfer::{execute_transfer, validate_transfer, ExecutionResult, TransactionRetExtras};
pub use vote_witness::{
    execute_vote_witness, validate_vote_witness, MAX_VOTE_NUMBER, TRX_PRECISION,
};

/// Errors raised by validate or execute. What a check refuses with is told in
/// the words of java-tron's `ContractValidateException`, letter by letter:
/// wallets and scripts read them.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum ActuatorError {
    #[error("invalid owner address")]
    InvalidOwnerAddress,
    #[error("invalid to address")]
    InvalidToAddress,
    #[error("invalid address")]
    InvalidAddress,
    #[error("owner account does not exist")]
    OwnerAccountMissing,
    #[error("target account does not exist")]
    TargetAccountMissing,
    #[error("amount must be greater than 0")]
    NonPositiveAmount,
    #[error("insufficient balance: account has {balance}, needs {needed}")]
    InsufficientBalance { balance: i64, needed: i64 },
    #[error("long overflow")]
    Overflow,
    #[error("store error: {0}")]
    Store(String),
    /// The store itself failed — the backend could not be read or written,
    /// or a stored row did not decode or had the wrong length
    /// ([`tron_chainbase::StoreError::is_store_failure`]) — not the
    /// transaction. Told as
    /// [`Self::Store`] is; kept apart so a caller that must not take a
    /// store's failure for the transaction's (block production's trial
    /// run) can tell them by type.
    #[error("store error: {0}")]
    Storage(String),

    // --- Witness/governance ---------------------------------------------
    #[error("witness does not exist")]
    WitnessMissing,

    // --- Proposal -------------------------------------------------------
    #[error("proposal does not exist")]
    ProposalMissing,
    #[error("proposal parameter out of range")]
    ProposalParameterOutOfRange,

    // --- Asset ----------------------------------------------------------
    #[error("asset does not exist")]
    AssetMissing,
    #[error("insufficient asset balance: has {has}, needs {needs}")]
    InsufficientAssetBalance { has: i64, needs: i64 },

    // --- Freeze / resource ----------------------------------------------
    #[error("invalid resource code")]
    InvalidResourceCode,
    #[error("delegated resource does not exist")]
    DelegatedResourceMissing,
    #[error("no delegated resource to undelegate")]
    NothingToUndelegate,

    // --- Exchange / market ----------------------------------------------
    #[error("only the exchange creator can perform this operation")]
    NotExchangeOwner,
    #[error("token quantity must be > 0")]
    NonPositiveTokenQuant,
    #[error("exchange output below expected amount")]
    ExchangeOutputBelowExpected,
    #[error("market not enabled")]
    MarketDisabled,
    #[error("market sell-token and buy-token must differ")]
    MarketSameTokens,
    #[error("market order does not exist")]
    MarketOrderMissing,
    #[error("market order already canceled or filled")]
    MarketOrderNotActive,
    #[error("market token id is not a valid number")]
    MarketInvalidTokenId,
    #[error("market token quantity exceeds the per-order limit")]
    MarketQuantityLimitExceeded,
    #[error("maximum number of active market orders exceeded")]
    MarketTooManyOrders,
    #[error("market sell-token does not exist")]
    MarketSellTokenMissing,
    #[error("market buy-token does not exist")]
    MarketBuyTokenMissing,

    // --- Smart contract admin -------------------------------------------
    #[error("smart contract does not exist")]
    ContractMissing,
    #[error("consume_user_resource_percent must be in 0..=100")]
    PercentOutOfRange,

    /// java's words where they are fixed.
    #[error("{0}")]
    Validate(&'static str),
    /// java's words with a number, a name or an address in them.
    #[error("{0}")]
    Refused(String),
    #[error("execute error: {0}")]
    Execute(&'static str),
    #[error("permission denied: {0}")]
    PermissionDenied(String),

    // --- No actuator ----------------------------------------------------
    #[error("not implemented in this v1 port: {0}")]
    NotImplemented(&'static str),
}

impl From<tron_chainbase::StoreError> for ActuatorError {
    fn from(e: tron_chainbase::StoreError) -> Self {
        if e.is_store_failure() {
            Self::Storage(e.to_string())
        } else {
            Self::Store(e.to_string())
        }
    }
}

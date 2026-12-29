//! The TRON Virtual Machine: `revm` with TRON's opcodes, precompiles and
//! energy.
//!
//! * [`execute`] — the entry points for `TriggerSmartContract` and
//!   `CreateSmartContract`. The block executor and the constant calls of the
//!   RPC run through them.
//! * [`database`] — revm's `Database` over the chain's stores, with the
//!   20-byte ↔ 21-byte address conversion.
//! * [`tron_host`] — what TRON's opcodes read and write in the stores.
//! * [`evm`] — installs TRON's opcodes and [`evm::TronPrecompiles`], which
//!   sends java's precompile addresses to [`PrecompileImpl`] and the rest to
//!   revm.
//! * [`context`] — what a precompile may ask of the surrounding frame.
//! * [`energy`] — the energy tables and the dynamic-energy penalty.

pub mod address;
pub mod context;
pub mod database;
pub mod energy;
pub mod evm;
pub mod execute;
pub mod internal_tx;
pub mod pq_precompiles;
pub mod precompiles;
pub mod proposals;
pub mod reward;
pub mod shielded;
pub mod staking_journal;
pub mod tracer;
pub mod trc10;
pub mod tron_host;
pub mod votes;

pub use address::PrecompileAddress;
pub use context::{EvmContext, EvmContextError};
pub use energy::{
    effective_energy_cost, energy_fee_in_sun, energy_to_gas, energy_with_dynamic_penalty,
    gas_to_energy, tron_gas_params, tron_gas_params_for, tron_static_gas_table, EnergyError,
    EnergyParams,
    DYNAMIC_ENERGY_FACTOR_DECIMAL,
};
pub use precompiles::{
    PrecompileError, PrecompileImpl, PrecompileResult, ALL_PRECOMPILES,
};
pub use proposals::ProposalSet;

/// Private test builds shorten native V2 unfreeze days; ordinary builds retain
/// the protocol's 86,400,000 ms. Never use devnet-fast on a public network.
pub const fn unfreeze_day_ms() -> i64 {
    if cfg!(feature = "devnet-fast") { 30_000 } else { 86_400_000 }
}

/// Actual V2 unfreeze delay. The isolated private binary alone recognizes this
/// immutable genesis property; ordinary public builds retain protocol behavior.
pub fn unfreeze_delay_ms(properties: &tron_chainbase::DynamicPropertiesStore) -> i64 {
    #[cfg(feature = "private-network")]
    if let Some(delay) = properties.get_long(b"PRIVATE_UNFREEZE_DELAY_MS") {
        if (60_000..=86_400_000).contains(&delay) {
            return delay;
        }
    }
    properties.get_long(b"UNFREEZE_DELAY_DAYS").unwrap_or(14).max(0)
        .saturating_mul(unfreeze_day_ms())
}

#[cfg(test)]
mod unfreeze_period_tests {
    #[test]
    fn public_build_ignores_private_timing_and_protocol_properties() {
        #[cfg(not(feature = "private-network"))]
        {
            let dp = tron_chainbase::DynamicPropertiesStore::new(
                std::sync::Arc::new(tron_chainbase::MemBackend::new()));
            dp.put_long(b"UNFREEZE_DELAY_DAYS", 14);
            dp.put_long(b"PRIVATE_UNFREEZE_DELAY_MS", 300_000);
            dp.put_long(b"PRIVATE_PROTOCOL_VERSION", tron_chainbase::BLOCK_VERSION as i64);
            assert_eq!(super::unfreeze_delay_ms(&dp), 14 * super::unfreeze_day_ms());
            assert!(!tron_chainbase::energy_limit_hard_fork_active(&dp));
        }
    }
    #[test]
    fn native_day_is_protocol_default_except_explicit_devnet_feature() {
        assert_eq!(super::unfreeze_day_ms(), if cfg!(feature="devnet-fast") {30_000} else {86_400_000});
    }
}

//! Event subscribe / logsfilter.
//!
//! Mirrors java-tron's `org.tron.common.logsfilter` subsystem. Pure
//! plumbing: define the trigger shapes, a listener trait, a fan-out
//! bus, reference listeners. Concrete backends (Kafka) implement
//! [`EventListener`] in their own crates and register with a
//! [`PluginRegistry`].
//!
//! ## Integration
//!
//! `tron-node` builds the [`EventBus`] from its configuration
//! (`event_loader`); its sync driver calls [`emit_block_and_transactions`]
//! after each block applies and decodes the logs against the contract's ABI
//! (`abi_event_decoder`). An empty bus skips the payload construction.
//!
//! ## Wire compatibility
//!
//! Every trigger struct serializes to the exact JSON shape java-tron's
//! Kafka plugin produces (camelCase field names, same field set, same
//! types). A TronGrid worker pointed at our event stream sees the same
//! bytes it would from java-tron — no consumer-side translation.

pub mod bus;
pub mod emit;
pub mod listener;
pub mod listeners;
pub mod plugin;
pub mod trigger;

pub use bus::{EventBus, EventBusBuilder};
pub use emit::{emit_block_and_transactions, TxOutcomeSlice};
pub use listeners::{FilteredListener, TriggerFilter};
pub use listener::EventListener;
pub use plugin::{PluginError, PluginFactory, PluginParams, PluginRegistry, TopicEnable};
pub use trigger::{
    BlockEvent, ContractEvent, ContractLogEvent, SolidifiedBlockEvent, TransactionEvent,
};

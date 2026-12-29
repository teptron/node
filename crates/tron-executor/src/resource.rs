//! Shared resource-accounting math used by both bandwidth and energy.
//!
//! The implementation lives in `tron_types::resource`, which the actuators
//! (delegate / undelegate usage-transfer) can reach too: `tron-executor`
//! depends on `tron-actuator`.
//!
//! Reference: `chainbase/src/main/java/org/tron/core/db/ResourceProcessor.java`.

pub use tron_types::resource::*;

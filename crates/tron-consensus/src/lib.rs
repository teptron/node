//! DPoS consensus primitives for TRON.
//!
//! * [`slot`] — pure math: given a timestamp and the genesis time,
//!   which absolute slot are we in? Which of the 27 SRs is scheduled
//!   to produce it?
//! * [`validate`] — java's `DposService.validBlock`: was this block
//!   produced in time, and by the SR that owns the slot?
//! * [`maintenance`] — what happens every 6 hours at the end of a cycle:
//!   the votes are counted, the top 27 become the active SR list, rewards
//!   and brokerage are carried over.
//! * [`proposals`] — approved proposals change the chain's parameters.
//! * [`solidify`] — which block is final.
//! * [`fork_choice`] — the longest chain containing the last solidified
//!   block wins.
//! * [`khaos`] — the tree of recent blocks from which forks are switched.
//! * [`producer`] — builds and signs a block.
//! * [`pbft`], [`sr_epoch`] — the votes over blocks and SR lists, and which
//!   SR list a vote is checked against.
//! * [`history_block_hash`] — the block hashes kept in a contract's storage.

pub mod fork_choice;
pub mod history_block_hash;
pub mod khaos;
pub mod maintenance;
pub mod pbft;
pub mod producer;
pub mod proposals;
pub mod slot;
pub mod solidify;
pub mod sr_epoch;
pub mod validate;

pub use fork_choice::{best_head, best_head_with_solidified, ForkChoice, ForkChoiceError};
pub use khaos::{
    KhaosBlock, KhaosDb, NonCommonBlockError, PushError as KhaosPushError, PushOutcome,
};
pub use pbft::{
    agree_node_count, block_data_payload, cast_commit, cast_prepare, parse_block_data_payload,
    recover_signer, sign_pbft_raw, BlockVoteTally, PbftVoteTally,
};
pub use maintenance::{
    apply_maintenance, bytestring_hash_code, compute_next_maintenance_time,
    is_maintenance_boundary, rebuild_asset_v2_from_v1, update_active_witnesses, MaintenanceOutcome,
    MaintenanceReport, DEFAULT_MAINTENANCE_INTERVAL_MS,
};
pub use slot::{
    ab_slot, scheduled_witness, scheduled_witness_index, slot_from_head, slot_time_ms,
    BLOCK_FILLED_SLOTS_NUMBER, BLOCK_PRODUCED_INTERVAL_MS, MAX_ACTIVE_WITNESS_NUM, SINGLE_REPEAT,
    SOLIDIFIED_THRESHOLD_PCT,
};
pub use producer::{assemble_block, encode_for_broadcast, produce_block, ProducerError};
pub use proposals::{activate_expired_proposals, parameter_id_to_key, ProposalActivationReport};
pub use solidify::{latest_solid_block, solid_block_from_witnesses, solidity_threshold, RecentBlock};
pub use sr_epoch::{shared_from_current, SharedSrEpochSnapshot, SrEpochSnapshot};
pub use validate::{
    check_block_message_admission, tx_fits_in_block, tx_pack_size, validate_block_consensus,
    verify_block_witness, BlockAdmissionError, ConsensusError, BLOCK_SIZE, MAINTENANCE_SKIP_SLOTS,
    MAX_BLOCK_MESSAGE_SIZE,
};

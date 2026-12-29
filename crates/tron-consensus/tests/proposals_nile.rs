//! What Nile's java does with an approved proposal otherwise than mainnet's.

use std::sync::Arc;

use tron_chainbase::fork::{set_chain, Chain, NILE_VERSION_4_8_1};
use tron_chainbase::{DynamicPropertiesStore, KvBackend, MemBackend, ProposalStore};
use tron_consensus::activate_expired_proposals;
use tron_crypto::address::Address;
use tron_proto::Proposal;

/// `ProposalService.process` of Nile's java writes 0 whatever was proposed: since
/// 4.8.1 a proposal to open the market, once approved, leaves it closed. Before,
/// in October 2020, one opened it.
#[test]
fn an_approved_proposal_opens_the_market_only_before_4_8_1() {
    set_chain(Chain::Nile);
    let mem = || -> Arc<dyn KvBackend> { Arc::new(MemBackend::new()) };
    let witness = Address::from_raw([0x41; 21]);
    for (passed, value, after) in [(false, 1, 1), (true, 1, 0), (true, 0, 0)] {
        let proposals = ProposalStore::new(mem());
        let dp = DynamicPropertiesStore::new(mem());
        dp.save_latest_block_header_timestamp(1_790_000_000_000);
        dp.put_long(b"ALLOW_MARKET_TRANSACTION", 1 - after);
        if passed {
            dp.save_fork_stats(NILE_VERSION_4_8_1, &[1; 27]);
        }
        let proposal = Proposal {
            proposal_id: 1,
            parameters: [(44, value)].into(),
            expiration_time: 1_790_000_000_000,
            approvals: vec![witness.as_bytes().to_vec()],
            ..Default::default()
        };
        proposals.put(1, &proposal).unwrap();
        activate_expired_proposals(&proposals, &dp, 1_790_000_000_000, &[witness]).unwrap();
        assert_eq!(dp.get_long(b"ALLOW_MARKET_TRANSACTION"), Some(after), "{passed} {value}");
        // The two contracts of the market are allowed to permissions either way.
        assert_eq!(dp.get_bytes(b"ACTIVE_DEFAULT_OPERATIONS").unwrap()[6] & 0x30, 0x30);
    }
}

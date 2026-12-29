//! A replay follows the chain of its configuration. The chain is the process's, so
//! this has a process of its own.
// The private-network build has its own genesis and no public chain.
#![cfg(not(feature = "private-network"))]

use tron_node::config::{ChainName, NodeConfig};

#[test]
fn a_replay_runs_by_the_rules_of_the_configured_chain() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    std::fs::write(&blocks, []).unwrap();
    let config = NodeConfig { chain: ChainName::Nile, data_dir: dir.path().join("data"), ..Default::default() };
    assert_eq!(tron_types::chain(), tron_types::Chain::Mainnet);
    let report = tron_node::run_replay(&config, &blocks, None, true).unwrap();
    assert_eq!((report.applied, report.head), (0, 0));
    assert_eq!(tron_types::chain(), tron_types::Chain::Nile);
    assert!(tron_chainbase::fork::chain_knows_pq());
}

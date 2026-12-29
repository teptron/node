//! The node, its connections and the nodes it knows, as HTTP tells them.

use std::sync::Arc;

use tonic::Request;
use tron_chainbase::{KvBackend, MemBackend};
use tron_grpc::proto::wallet_server::Wallet as _;
use tron_grpc::WalletService;
use tron_proto::protocol::EmptyMessage;
use tron_rpc::network::PeerInfo;
use tron_rpc::RpcState;

#[tokio::test]
async fn the_node_tells_its_peers_and_the_nodes_it_knows() {
    let mem = || Arc::new(MemBackend::new()) as Arc<dyn KvBackend>;
    let state = RpcState::new(mem(), mem(), mem(), mem(), mem(), 1).with_support_constant(true);
    state.dyn_props.save_latest_block_header_number(9);
    state.dyn_props.save_latest_solidified_block_num(7);
    let network = state.network.clone();
    let wallet = WalletService::new(state);
    let ask = || Request::new(EmptyMessage::default());
    assert!(wallet.list_nodes(ask()).await.unwrap().into_inner().nodes.is_empty());

    // The network starts after the server.
    let peer = PeerInfo { host: "/192.0.2.1".into(), port: 18888, is_active: true, ..Default::default() };
    let peers = vec![peer];
    network.peers_from({
        let peers = peers.clone();
        move || peers.clone()
    });
    network.nodes_from(|| vec!["192.0.2.7:18889".parse().unwrap()]);
    let info = wallet.get_node_info(ask()).await.unwrap().into_inner();
    assert_eq!((&info.block[..], &info.solidity_block[..]), ("Num:9,ID:", "Num:7,ID:"));
    assert_eq!(info.peer_info_list, peers);
    let config = info.config_node_info.unwrap();
    assert_eq!((&config.code_version[..], config.support_constant), (tron_types::CODE_VERSION, true));
    let nodes = wallet.list_nodes(ask()).await.unwrap().into_inner().nodes;
    let address = nodes[0].address.as_ref().unwrap();
    assert_eq!((nodes.len(), &address.host[..], address.port), (1, &b"192.0.2.7"[..], 18889));
}

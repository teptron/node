//! A follower and a block in an encoding of its own, on the chain of the process.
use std::sync::Arc;
use std::time::Duration;

use hex_literal::hex;
use prost::Message as _;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tron_chainbase::{AccountStore, BlockStore, KvBackend, MemBackend};
use tron_crypto::address::Address;
use tron_crypto::hash::sha256;
use tron_crypto::signature::RecoverableSignature;
use tron_executor::StateBackends;
use tron_net::{Frame, HelloInputs, Libp2pHelloInputs, MessageType, PeerConnection, MAINNET_P2P_VERSION};
use tron_node::sync::{AcceptOutcome, SyncConfig, SyncDriver};
use tron_proto::transaction::contract::ContractType;
use tron_proto::transaction::{Contract, Raw};
use tron_proto::{
    block_header, chain_inventory, inventory, Account, Block, BlockHeader, ChainInventory, Endpoint, Inventory,
    TransferContract,
};
use tron_types::{block_id_from_block, genesis_block_id, sign_block, BlockId};

const ALICE: [u8; 21] = hex!("412e988a386a799f506693793c6a5af6b54dfaabfb");
const ALICE_PRIV: [u8; 32] = hex!("1234567890123456789012345678901234567890123456789012345678901234");
const BOB: [u8; 21] = hex!("41a614f803b6fd780986a42c78ec9c7f77e6ded13c");
const FIRST_TIME: i64 = 1_700_000_003_000;

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

/// A length-delimited field.
fn field(number: u8, content: &[u8]) -> Vec<u8> {
    let mut out = vec![number << 3 | 2];
    prost::encoding::encode_varint(content.len() as u64, &mut out);
    [out, content.to_vec()].concat()
}

fn signature(over: &[u8]) -> Vec<u8> {
    RecoverableSignature::sign_prehash(&ALICE_PRIV, &sha256(over)).unwrap().to_bytes().to_vec()
}

/// Block 2: as a peer sends it, as java keeps it, and the id of its transaction.
struct Odd {
    id: BlockId,
    sent: Vec<u8>,
    kept: Vec<u8>,
    tx_id: [u8; 32],
    /// The same header over other transactions.
    bad: Vec<u8>,
}

fn odd_block(parent: &BlockId) -> Odd {
    // Field 1 as a number, where java knows bytes: prost refuses the message,
    // java puts it among the unknown fields.
    let odd = hex!("0807");
    let transfer = TransferContract { owner_address: ALICE.to_vec(), to_address: BOB.to_vec(), amount: 1_000 };
    let raw = Raw {
        ref_block_bytes: vec![0, 1],
        ref_block_hash: parent.as_bytes()[8..16].to_vec(),
        contract: vec![Contract {
            r#type: ContractType::TransferContract as i32,
            parameter: Some(prost_types::Any {
                type_url: "type.googleapis.com/protocol.TransferContract".into(),
                value: [&odd[..], &transfer.encode_to_vec()].concat(),
            }),
            ..Default::default()
        }],
        timestamp: FIRST_TIME,
        expiration: FIRST_TIME + 60_000,
        ..Default::default()
    }
    .encode_to_vec();
    let signed = [&raw[..], &odd].concat();
    let tx = [field(1, &signed), field(2, &signature(&signed))].concat();
    // The odd field first, and the signature before what it signs.
    let sent_tx = [field(2, &signature(&signed)), field(1, &[&odd[..], &raw].concat())].concat();

    let header = block_header::Raw {
        number: 2,
        parent_hash: parent.as_bytes().to_vec(),
        timestamp: FIRST_TIME + 3_000,
        tx_trie_root: sha256(&tx).to_vec(),
        witness_address: ALICE.to_vec(),
        version: 28,
        ..Default::default()
    }
    .encode_to_vec();
    // The unknown field 20 is signed and part of the id.
    let signed = [&header[..], &hex!("a00107")].concat();
    let sent_header = [
        field(2, &[signature(&signed), vec![0xee; 3]].concat()),
        field(15, &[0x55]),
        field(1, &[&hex!("a00107")[..], &header].concat()),
    ]
    .concat();
    let kept_header = [field(1, &signed), field(2, &signature(&signed))].concat();
    let mut id = sha256(&signed);
    id[..8].copy_from_slice(&2u64.to_be_bytes());
    Odd {
        id: BlockId::from_raw(id),
        sent: [field(2, &sent_header), field(9, &[0x55]), field(1, &sent_tx)].concat(),
        kept: [field(1, &tx), field(2, &kept_header)].concat(),
        tx_id: sha256(&[&raw[..], &odd].concat()),
        bad: [field(1, &tx), field(1, &tx), field(2, &kept_header)].concat(),
    }
}

/// A peer first gives a copy of the block with other transactions, then the block
/// itself, in an encoding prost refuses and java reads. The second copy is
/// applied, kept in java's bytes, given to a peer in them, and answered for.
pub async fn a_follower_takes_the_block() {
    let genesis = genesis_block_id(&tron_types::chain().genesis_inputs());
    let (blocks, index, transactions) = (mem(), mem(), mem());
    let state = StateBackends {
        accounts: mem(),
        witnesses: mem(),
        votes: mem(),
        delegation: mem(),
        delegated_resources: mem(),
        delegated_resource_account_index: None,
        dyn_props: mem(),
        proposals: mem(),
        name_index: mem(),
        id_index: mem(),
        asset_v1: mem(),
        asset_v2: mem(),
        contracts: mem(),
        abi: mem(),
        exchange_v1: mem(),
        exchange_v2: mem(),
        market_orders: mem(),
        market_account: mem(),
        nullifiers: mem(),
        merkle_trees: None,
        code: Some(mem()),
        storage_row: Some(mem()),
        contract_state: Some(mem()),
        chain: Some(tron_chainbase::ChainTransactions::new(transactions.clone(), blocks.clone(), index.clone())),
        block_index: Some(index),
        witness_schedule: Some(mem()),
        reward_vi: None,
        account_asset: None,
    };
    let accounts = AccountStore::new(state.accounts.clone());
    for (address, balance) in [(ALICE, 1_000_000_000), (BOB, 0)] {
        let account = Account { address: address.to_vec(), balance, ..Default::default() };
        accounts.put(&Address::from_raw(address), &account).unwrap();
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let cfg = SyncConfig {
        peers: vec![format!("127.0.0.1:{port}")],
        max_blocks: None,
        tail_interval: Duration::from_secs(1),
        initial_backoff: Duration::from_millis(50),
        blocks_backend: blocks.clone(),
        progress_log_interval: 0,
        advertise_port: 18_888,
        tip_test: false,
        p2p_rate_limits: Default::default(),
        fetch_block_timeout: Duration::from_millis(200),
        fetch_inflight_per_peer: 64,
        peer_is_fast_forward: false,
        follow_tip: false,
    };
    let hook = Arc::new(tron_node::index_hook::IndexHook::new(mem()));
    let registry = tron_node::PeerRegistry::new();
    let mut driver = SyncDriver::new(state.clone(), cfg).with_index_hook(hook).with_peer_registry(registry.clone());
    let both_have = || registry.snapshot()[0].block_both_have;

    let mut first = Block {
        block_header: Some(BlockHeader {
            raw_data: Some(block_header::Raw {
                number: 1,
                parent_hash: vec![0; 32],
                timestamp: FIRST_TIME,
                tx_trie_root: tron_types::calc_tx_trie_root(&[]).map(|root| root.to_vec()).unwrap_or_default(),
                witness_address: ALICE.to_vec(),
                version: 28,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    sign_block(&mut first, &ALICE_PRIV).unwrap();
    let first_id = block_id_from_block(&first).unwrap();
    assert!(matches!(driver.accept_block(&first, None), AcceptOutcome::Accepted(_)));

    let odd = odd_block(&first_id);
    assert!(Block::decode(odd.sent.as_slice()).is_err(), "prost takes it: no test of anything");
    assert_ne!(odd.sent, odd.kept);

    let (stop, stopped) = broadcast::channel(1);
    let peer = async {
        let (stream, _) = listener.accept().await.unwrap();
        let mut conn = PeerConnection::new(stream);
        let from = Endpoint {
            address: b"127.0.0.1".to_vec(),
            port: port.into(),
            node_id: vec![0xaa; 64],
            ..Default::default()
        };
        conn.libp2p_handshake(Libp2pHelloInputs { from: from.clone(), network_id: 11_111, version: 2, timestamp_ms: 0 })
            .await
            .unwrap();
        conn.handshake(HelloInputs {
            from,
            version: MAINNET_P2P_VERSION,
            timestamp_ms: 0,
            genesis,
            solid: first_id,
            head: odd.id,
            node_type: 0,
            lowest_block_num: 0,
            code_version: b"peer",
        })
        .await
        .unwrap();
        loop {
            let frame = conn.next_frame().await.expect("a frame").expect("the follower let the peer go");
            match frame.ty {
                MessageType::SyncBlockChain => {
                    let ids = [&first_id, &odd.id]
                        .map(|id| chain_inventory::BlockId { hash: id.as_bytes().to_vec(), number: id.num() as i64 });
                    let have = ChainInventory { ids: ids.to_vec(), remain_num: 0 };
                    send(&mut conn, MessageType::BlockChainInventory, have.encode_to_vec()).await;
                }
                MessageType::FetchInvData => {
                    let asked = Inventory::decode(frame.payload).unwrap();
                    assert_eq!(asked.ids, [odd.id.as_bytes().to_vec()]);
                    assert_eq!(both_have(), Some(first_id), "the first of the peer's list");
                    send(&mut conn, MessageType::Block, odd.bad.clone()).await;
                    send(&mut conn, MessageType::Block, odd.sent.clone()).await;
                    // Answered after both are done with.
                    let ask = Inventory { r#type: inventory::InventoryType::Block as i32, ids: asked.ids };
                    send(&mut conn, MessageType::FetchInvData, ask.encode_to_vec()).await;
                }
                MessageType::Block => {
                    assert_eq!(both_have(), Some(odd.id), "the block the peer gave");
                    break frame.payload;
                }
                MessageType::Libp2pKeepAlivePing => {
                    let pong = tron_proto::libp2p::KeepAliveMessage {
                        timestamp: tron_net::keepalive::keepalive_timestamp_ms(),
                    };
                    send(&mut conn, MessageType::Libp2pKeepAlivePong, pong.encode_to_vec()).await;
                }
                MessageType::P2pDisconnect | MessageType::Libp2pDisconnect => {
                    panic!("the follower let the peer go: {:?} {}", frame.ty, hex::encode(&frame.payload))
                }
                _ => {}
            }
        }
    };
    // The time is a guard for a test that would hang, not part of what is tested.
    let served = tokio::select! {
        served = tokio::time::timeout(Duration::from_secs(120), peer) => served.expect("the block in two minutes"),
        _ = driver.run(stopped) => panic!("the follower ended"),
    };
    drop(stop);

    assert_eq!(hex::encode(served), hex::encode(&odd.kept), "what a peer is given");
    assert_eq!(BlockStore::new(blocks.clone()).get_raw(&odd.id).unwrap(), odd.kept);
    assert_eq!(accounts.get(&Address::from_raw(BOB)).unwrap().unwrap().balance, 1_000);

    let rpc = tron_rpc::RpcState::new(
        state.accounts.clone(),
        blocks,
        state.block_index.clone().unwrap(),
        transactions,
        state.dyn_props.clone(),
        1,
    );
    let block = tron_rpc::methods::get_block(&json!([2, true]), &rpc).unwrap();
    assert_eq!(block["hash"], format!("0x{}", hex::encode(odd.id.as_bytes())), "{block}");
    assert_eq!(block["transactions"].as_array().map(Vec::len), Some(1), "{block}");
    let tx_id = format!("0x{}", hex::encode(odd.tx_id));
    let tx = tron_rpc::methods::get_transaction_by_id(&json!([tx_id]), &rpc).unwrap();
    assert_eq!(tx["txID"], tx_id, "{tx}");
    assert_eq!(tx["raw_data"]["contract"][0]["parameter"]["value"]["amount"], 1_000, "{tx}");
}

async fn send(conn: &mut PeerConnection<tokio::net::TcpStream>, ty: MessageType, payload: Vec<u8>) {
    conn.send_frame(Frame { ty, payload: payload.into() }).await.unwrap();
}

//! What runs a contract on the state of an earlier block sees the TRC-10 balances
//! of that block, though the virtual machine takes them from the store the whole
//! process has.
use std::sync::Arc;

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use prost::Message;
use serde_json::{json, Value};
use tower::ServiceExt;
use tron_chainbase::{AccountAssetStore, AccountStore, DynamicPropertiesStore, KvBackend, MemBackend, UndoStoreId as Id};
use tron_crypto::address::Address;
use tron_index::{ArchiveWriter, DeltaRef};
use tron_proto::transaction::{contract::ContractType, Contract, Raw};
use tron_proto::{Account, Block, BlockHeader, Transaction, TriggerSmartContract};
use tron_rpc::{sim, ArchiveApiState, EthCallBackends, RpcState};
use tron_sim::{SimConfig, SimState};

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

const CALLER: [u8; 21] = [0x41; 21];
const CONTRACT: [u8; 21] = {
    let mut address = [3; 21];
    address[0] = 0x41;
    address
};

/// A contract that answers its balance of token 1000001: 5 after block 11 and 7
/// after block 12, which has one call of it.
fn state() -> (RpcState, [u8; 32]) {
    let stores: Vec<(Id, Arc<dyn KvBackend>)> = [
        Id::Accounts,
        Id::AccountAsset,
        Id::Code,
        Id::StorageRow,
        Id::Witnesses,
        Id::ContractState,
        Id::DynProps,
        Id::DelegatedResources,
        Id::Delegation,
        Id::Contracts,
        Id::Votes,
        Id::Abi,
        Id::BlockIndex,
    ]
    .map(|id| (id, mem()))
    .into();
    let of = |id: Id| stores.iter().find(|(known, _)| *known == id).unwrap().1.clone();
    tron_chainbase::set_account_asset_backend(of(Id::AccountAsset));

    let properties = DynamicPropertiesStore::new(of(Id::DynProps));
    for name in [&b"ALLOW_TVM_TRANSFER_TRC10"[..], b" ALLOW_SAME_TOKEN_NAME", b"ALLOW_ASSET_OPTIMIZATION"] {
        properties.put_long(name, 1);
    }
    properties.save_latest_block_header_number(12);
    let names = tron_chainbase::BlockIndexStore::new(of(Id::BlockIndex));
    names.put(&tron_types::BlockId::from_raw([0; 32])).unwrap();
    // tokenBalance(this, 1000001)
    let program = hex::decode("30620f4241d160005260206000f3").unwrap();
    let hash = tron_tvm::database::code_hash(&program).to_vec();
    let contract = Address::from_raw(CONTRACT);
    tron_chainbase::CodeStore::new(of(Id::Code)).put(&hash, &program).unwrap();
    let account = Account {
        address: CONTRACT.to_vec(),
        code: program,
        code_hash: hash,
        asset_optimized: true,
        ..Default::default()
    };
    AccountStore::new(of(Id::Accounts)).put(&contract, &account).unwrap();
    tron_chainbase::ContractStore::new(of(Id::Contracts)).put(&contract, &Default::default()).unwrap();

    let balances = AccountAssetStore::new(of(Id::AccountAsset));
    let row = |balance| {
        balances.put(&contract, b"1000001", balance).unwrap();
        of(Id::AccountAsset).scan_all().unwrap().remove(0)
    };
    let (key, five) = row(5);
    let (_, seven) = row(7);
    let rows = mem();
    let writer = ArchiveWriter::new(rows.clone(), None, stores.clone());
    writer.check_or_init().unwrap();
    let id = DeltaRef { store: Id::DynProps, key: tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH, before: None, after: Some(&[11; 32]) };
    writer.on_block_applied(11, Some(&[id])).unwrap();
    let change = DeltaRef { store: Id::AccountAsset, key: &key, before: Some(&five), after: Some(&seven) };
    writer.on_block_applied(12, Some(&[change])).unwrap();

    let call = TriggerSmartContract {
        owner_address: CALLER.to_vec(),
        contract_address: CONTRACT.to_vec(),
        ..Default::default()
    };
    let contract = Contract {
        r#type: ContractType::TriggerSmartContract as i32,
        parameter: Some(prost_types::Any { value: call.encode_to_vec(), ..Default::default() }),
        ..Default::default()
    };
    let transaction = Transaction {
        raw_data: Some(Raw { contract: vec![contract], ..Default::default() }),
        ..Default::default()
    };
    let tx_id = tron_types::tx_id(&transaction).unwrap();
    let header = tron_proto::block_header::Raw { number: 12, parent_hash: vec![11; 32], ..Default::default() };
    let block = Block {
        transactions: vec![transaction],
        block_header: Some(BlockHeader { raw_data: Some(header), ..Default::default() }),
    };
    let backends = EthCallBackends {
        accounts: of(Id::Accounts),
        code: of(Id::Code),
        storage: of(Id::StorageRow),
        witnesses: of(Id::Witnesses),
        votes: of(Id::Votes),
        contract_state: of(Id::ContractState),
        dyn_props: of(Id::DynProps),
        delegated_resources: of(Id::DelegatedResources),
        delegation: of(Id::Delegation),
        contracts: of(Id::Contracts),
        block_index: None,
    };
    let state = RpcState::new(of(Id::Accounts), mem(), mem(), mem(), of(Id::DynProps), 1)
        .with_contract_stores(of(Id::Contracts), mem())
        .with_support_constant(true)
        .with_eth_call_backends(backends)
        .with_archive(ArchiveApiState::new(tron_index::ArchiveReader::at_rest(rows.clone()), stores))
        .with_sim(Arc::new(SimState::new(SimConfig { enabled: true, ..Default::default() })));
    let id = tron_types::block_id_from_block(&block).unwrap();
    state.blocks.put(&id, &block).unwrap();
    state.block_index.put(&id).unwrap();
    state.transactions.put_block_ref(&tx_id, 12).unwrap();
    (state, tx_id)
}

async fn archived(state: &RpcState, block: i64) -> Value {
    let body = json!({
        "owner_address": hex::encode(CALLER), "contract_address": hex::encode(CONTRACT), "data": "", "block": block,
    });
    let request = Request::post("/v1/archive/triggerconstantcontract")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let answer = tron_rpc::http_rest::router(state.clone()).oneshot(request).await.unwrap();
    let answer: Value = serde_json::from_slice(&answer.into_body().collect().await.unwrap().to_bytes()).unwrap();
    answer["data"]["constant_result"][0].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_at_a_height_sees_the_token_balance_of_that_height() {
    let (state, tx_id) = state();
    let word = |balance: i64| format!("{balance:064x}");
    let address = |raw: [u8; 21]| tron_crypto::base58check::encode_address(&Address::from_raw(raw));
    let calls = json!([{"ownerAddress": address(CALLER), "contractAddress": address(CONTRACT)}]);
    let told = |answer: &Value| answer["blocks"][0]["calls"][0]["returnData"].clone();

    let mut wrong = Vec::new();
    let mut check = |what: &str, got: Value, want: Value| {
        if got != want {
            wrong.push(format!("{what}: {got}, not {want}"));
        }
    };
    for (block, balance) in [(11, 5), (12, 7)] {
        let word0x = json!(format!("0x{}", word(balance)));
        check(&format!("archive at {block}"), archived(&state, block).await, json!(word(balance)));

        let bundle = json!([{"base": {"block": block}, "calls": calls}]);
        let answer = sim::tron_simulate_bundle(&bundle, &state).unwrap();
        check(&format!("simulation at {block}"), told(&answer), word0x.clone());

        // Another token given to the contract takes in the ones it has.
        let given = json!({"accounts": {address(CONTRACT): {"trc10": {"1000002": "1"}}}});
        for overrides in [json!({}), given] {
            let fork = json!([{"base": {"block": block}, "overrides": overrides}]);
            let fork = sim::tron_fork_create(&fork, &state).unwrap()["forkId"].clone();
            let answer = sim::tron_fork_call(&json!([fork, {"calls": calls}]), &state).unwrap();
            check(&format!("fork at {block} with {overrides}"), told(&answer), word0x.clone());
        }

        let evm = |raw: [u8; 21]| format!("0x{}", hex::encode(&raw[1..]));
        let call = json!({"from": evm(CALLER), "to": evm(CONTRACT)});
        let call = json!([{"blockStateCalls": [{"calls": [call]}]}, format!("0x{block:x}")]);
        let answer = sim::eth_simulate_v1_via_engine(&call, &state).unwrap();
        check(&format!("eth_simulateV1 at {block}"), answer[0]["calls"][0]["returnData"].clone(), word0x);
    }
    // The call of block 12 ran on the state after block 11.
    let trace = tron_rpc::methods::debug_trace_transaction(&json!([format!("0x{}", hex::encode(tx_id))]), &state).unwrap();
    check("trace", json!([trace["tracedAtHeight"], trace["returnValue"]]), json!([11, word(5)]));
    assert!(wrong.is_empty(), "{wrong:#?}");
}

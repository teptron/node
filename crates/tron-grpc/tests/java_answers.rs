//! What the methods answer is what java-tron's `RpcApiService` answers.

use std::sync::Arc;

use prost::Message as _;
use tonic::Request;
use tron_chainbase::{KvBackend, MemBackend};
use tron_grpc::proto::wallet_server::Wallet as _;
use tron_grpc::WalletService;
use tron_proto::protocol::r#return::ResponseCode;
use tron_proto::protocol::{
    Account, BlockExtention, BlockLimit, BlockReq, BytesMessage, EmptyMessage,
    GetAvailableUnfreezeCountRequestMessage, NumberMessage, Return, TriggerSmartContract,
};
use tron_proto::{ResourceReceipt, Transaction, TransactionInfo, TransactionRet};
use tron_rpc::mempool::MempoolEntry;
use tron_rpc::RpcState;

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

fn bytes(value: &[u8]) -> Request<BytesMessage> {
    Request::new(BytesMessage { value: value.to_vec() })
}

fn number(num: i64) -> Request<NumberMessage> {
    Request::new(NumberMessage { num })
}

#[tokio::test]
async fn the_results_of_transactions_are_told() {
    let of = |id: u8, receipt: ResourceReceipt| TransactionInfo {
        id: vec![id; 32],
        block_number: 7,
        fee: 100,
        receipt: Some(receipt),
        ..Default::default()
    };
    let first = of(1, ResourceReceipt { energy_usage_total: 9, origin_energy_usage: 4, ..Default::default() });
    // The owner's part of nothing: java leaves it out when asked by the id.
    let second = of(2, ResourceReceipt { origin_energy_usage: 4, ..Default::default() });
    let results = mem();
    let row = TransactionRet { transactioninfo: vec![first.clone(), second.clone()], ..Default::default() };
    tron_chainbase::TransactionRetStore::new(results.clone()).put(7, &row).unwrap();
    let state = RpcState::new(mem(), mem(), mem(), mem(), mem(), 1).with_transaction_ret(results);
    state.dyn_props.save_latest_block_header_number(7);
    for id in [1, 2] {
        state.transactions.put_block_ref(&[id; 32], 7).unwrap();
    }
    let wallet = WalletService::new(state);

    let by_id = async |id: &[u8]| wallet.get_transaction_info_by_id(bytes(id)).await.unwrap().into_inner();
    assert_eq!(by_id(&[1; 32]).await, first);
    let cleared = TransactionInfo { receipt: Some(ResourceReceipt::default()), ..second.clone() };
    assert_eq!(by_id(&[2; 32]).await, cleared);
    // An unknown one, and what is no id.
    assert_eq!(by_id(&[3; 32]).await, TransactionInfo::default());
    assert_eq!(by_id(&[1; 5]).await, TransactionInfo::default());

    let of_block =
        async |num| wallet.get_transaction_info_by_block_num(number(num)).await.unwrap().into_inner().transaction_info;
    assert_eq!(of_block(7).await, [first, second]);
    for num in [-1, 0, 8] {
        assert!(of_block(num).await.is_empty());
    }
}

/// However old: the store of transactions names the block.
#[tokio::test]
async fn a_transaction_is_found_in_its_block() {
    let transaction = Transaction {
        raw_data: Some(tron_proto::transaction::Raw { timestamp: 5, ..Default::default() }),
        ..Default::default()
    };
    let header = tron_proto::block_header::Raw { number: 3, ..Default::default() };
    let block = tron_proto::Block {
        block_header: Some(tron_proto::BlockHeader { raw_data: Some(header), ..Default::default() }),
        transactions: vec![transaction.clone()],
    };
    let block_id = tron_types::block_id_from_block(&block).unwrap();
    let state = RpcState::new(mem(), mem(), mem(), mem(), mem(), 1);
    state.blocks.put(&block_id, &block).unwrap();
    state.block_index.put(&block_id).unwrap();
    state.dyn_props.save_latest_block_header_number(1_000);
    let id = tron_types::tx_id(&transaction).unwrap();
    state.transactions.put_block_ref(&id, 3).unwrap();
    // One whose block is not kept any more.
    state.transactions.put_block_ref(&[4; 32], 4).unwrap();
    let wallet = WalletService::new(state);
    let of = async |id: &[u8]| wallet.get_transaction_by_id(bytes(id)).await.unwrap().into_inner();
    assert_eq!(of(&id).await, transaction);
    for id in [&[4; 32][..], &[9; 32], &[1; 5]] {
        assert_eq!(of(id).await, Transaction::default());
    }
}

#[tokio::test]
async fn the_transactions_that_wait_for_a_block_are_told() {
    struct Waiting(MempoolEntry);
    impl tron_rpc::Mempool for Waiting {
        fn submit_tron(&self, _: &[u8]) -> tron_rpc::SubmitOutcome {
            tron_rpc::SubmitOutcome::Unsupported
        }
        fn pending_count(&self) -> usize {
            1
        }
        fn pending_snapshot(&self) -> Vec<MempoolEntry> {
            vec![self.0.clone()]
        }
    }
    let transaction = Transaction {
        raw_data: Some(tron_proto::transaction::Raw { timestamp: 5, ..Default::default() }),
        signature: vec![vec![7]],
        ..Default::default()
    };
    let id = tron_types::tx_id(&transaction).unwrap();
    let entry = MempoolEntry { tx_id: id, raw_bytes: transaction.encode_to_vec(), received_at_ms: 1 };
    let empty = RpcState::new(mem(), mem(), mem(), mem(), mem(), 1);
    let none = WalletService::new(empty.clone());
    let wallet = WalletService::new(empty.with_mempool(Arc::new(Waiting(entry))));

    let ask = || Request::new(EmptyMessage::default());
    let ids = async |wallet: &WalletService| {
        wallet.get_transaction_list_from_pending(ask()).await.unwrap().into_inner().tx_id
    };
    assert_eq!(ids(&wallet).await, [hex::encode(id)]);
    assert!(ids(&none).await.is_empty());
    assert_eq!(wallet.get_pending_size(ask()).await.unwrap().into_inner().num, 1);
    let of = async |id: &[u8]| wallet.get_transaction_from_pending(bytes(id)).await.unwrap().into_inner();
    assert_eq!(of(&id).await, transaction);
    assert_eq!(of(&[9; 32]).await, Transaction::default());
}

/// A chain of the blocks 0 to `head`, each with one transaction.
fn chain(head: i64) -> RpcState {
    let state = RpcState::new(mem(), mem(), mem(), mem(), mem(), 1);
    for number in 0..=head {
        let header = tron_proto::block_header::Raw { number, ..Default::default() };
        let raw = tron_proto::transaction::Raw { timestamp: number, ..Default::default() };
        let block = tron_proto::Block {
            block_header: Some(tron_proto::BlockHeader { raw_data: Some(header), ..Default::default() }),
            transactions: vec![Transaction { raw_data: Some(raw), ..Default::default() }],
        };
        let id = tron_types::block_id_from_block(&block).unwrap();
        state.blocks.put(&id, &block).unwrap();
        state.block_index.put(&id).unwrap();
        state.dyn_props.save_latest_block_header_hash(id.as_bytes());
    }
    state.dyn_props.save_latest_block_header_number(head);
    state
}

fn numbers(blocks: &[tron_proto::Block]) -> Vec<i64> {
    let number = |block: &tron_proto::Block| Some(block.block_header.as_ref()?.raw_data.as_ref()?.number);
    blocks.iter().map(|block| number(block).unwrap()).collect()
}

#[tokio::test]
async fn blocks_are_told_as_many_as_java_tells() {
    let wallet = WalletService::new(chain(120));
    let latest = async |num| numbers(&wallet.get_block_by_latest_num(number(num)).await.unwrap().into_inner().block);
    assert_eq!(latest(3).await, [118, 119, 120]);
    assert_eq!(latest(99).await.len(), 99);
    for num in [-1, 0, 100] {
        assert!(latest(num).await.is_empty(), "{num}");
    }
    let limit = async |start_num, end_num| {
        let asked = Request::new(BlockLimit { start_num, end_num });
        numbers(&wallet.get_block_by_limit_next(asked).await.unwrap().into_inner().block)
    };
    assert_eq!(limit(5, 8).await, [5, 6, 7]);
    assert_eq!(limit(1, 101).await.len(), 100);
    for (start, end) in [(0, 101), (8, 5), (-3, 2)] {
        assert!(limit(start, end).await.is_empty(), "{start}..{end}");
    }
    let count = async |num| wallet.get_transaction_count_by_block_num(number(num)).await.unwrap().into_inner().num;
    assert_eq!((count(7).await, count(121).await), (1, -1));
}

#[tokio::test]
async fn a_block_is_told_with_what_is_asked() {
    let state = chain(4);
    let id = hex::encode(state.block_index.get(2).unwrap().as_bytes());
    let wallet = WalletService::new(state);
    let ask = async |id_or_num: &str, detail| {
        wallet.get_block(Request::new(BlockReq { id_or_num: id_or_num.into(), detail })).await.map(|b| b.into_inner())
    };
    let whole = ask("2", true).await.unwrap();
    let told = whole.transactions[0].result.clone().unwrap();
    assert!(told.result);
    assert_eq!(ask(&id, true).await.unwrap(), whole);
    let short = ask(&id, false).await.unwrap();
    assert_eq!(short, BlockExtention { transactions: Vec::new(), ..whole });
    assert_eq!(ask("", false).await.unwrap().block_header.unwrap().raw_data.unwrap().number, 4);
    assert_eq!(ask("5", true).await.unwrap(), BlockExtention::default());
    for (asked, why) in [("-1", "num must be non-positive number."), ("beef", "id must be legal block hash.")] {
        let refused = ask(asked, true).await.unwrap_err();
        assert_eq!((refused.code(), refused.message()), (tonic::Code::InvalidArgument, why));
    }
}

#[tokio::test]
async fn the_chain_is_told_under_javas_names() {
    let state = chain(1);
    state.dyn_props.put_long(b"ENERGY_FEE", 210);
    let history = "0:100,1542607200000:210";
    state.dyn_props.save_energy_price_history(history);
    let wallet = WalletService::new(state);
    let ask = || Request::new(EmptyMessage::default());
    let told = wallet.get_chain_parameters(ask()).await.unwrap().into_inner().chain_parameter;
    let of = |name: &str| told.iter().find(|one| one.key == name).map(|one| one.value);
    assert_eq!(told[0].key, "getMaintenanceTimeInterval");
    assert_eq!((of("getEnergyFee"), of("getAllowTvmCancun")), (Some(210), Some(0)));
    assert_eq!(of("ENERGY_FEE"), None);
    assert_eq!(wallet.get_energy_prices(ask()).await.unwrap().into_inner().prices, history);
    let refused = wallet.buy_storage(Request::new(Default::default())).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unimplemented);
}

#[tokio::test]
async fn nobody_has_nothing() {
    let wallet = WalletService::new(chain(1));
    let nobody = || Request::new(Account { address: vec![0x41; 21], ..Default::default() });
    assert_eq!(wallet.get_account_net(nobody()).await.unwrap().into_inner(), Default::default());
    assert_eq!(wallet.get_account_resource(nobody()).await.unwrap().into_inner(), Default::default());
    let asked = GetAvailableUnfreezeCountRequestMessage { owner_address: vec![0x41; 21] };
    assert_eq!(wallet.get_available_unfreeze_count(Request::new(asked)).await.unwrap().into_inner().count, 0);
    // What is no address is nobody too.
    for who in [&[0x41; 21][..], &[1, 2, 3], &[]] {
        assert_eq!(wallet.get_brokerage_info(bytes(who)).await.unwrap().into_inner().num, 20);
        assert_eq!(wallet.get_reward_info(bytes(who)).await.unwrap().into_inner().num, 0);
    }
}

/// The balance is that of the block that is named. Without the archive only the last one
/// is known, and any other is not answered with it.
#[tokio::test]
async fn a_balance_is_told_of_the_block_it_is_asked_for() {
    use tron_proto::protocol::{block_balance_trace::BlockIdentifier, AccountBalanceRequest, AccountIdentifier};
    let state = chain(3);
    let owner = tron_crypto::address::Address::from_raw([0x41; 21]);
    state.accounts.put(&owner, &Account { balance: 9, ..Default::default() }).unwrap();
    let block = |number| {
        let id = state.block_index.get(number).unwrap();
        BlockIdentifier { hash: id.as_bytes().to_vec(), number }
    };
    let (last, before) = (block(3), block(2));
    let mixed = BlockIdentifier { number: 2, ..last.clone() };
    let wallet = WalletService::new(state.with_state_changes(Default::default()));
    let ask = async |address: &[u8], block_identifier: Option<BlockIdentifier>| {
        let account_identifier = Some(AccountIdentifier { address: address.to_vec() });
        wallet.get_account_balance(Request::new(AccountBalanceRequest { account_identifier, block_identifier })).await
    };
    let told = ask(&[0x41; 21], Some(last.clone())).await.unwrap().into_inner();
    assert_eq!((told.balance, told.block_identifier), (9, Some(last.clone())));
    let refused = ask(&[0x41; 21], Some(before)).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Internal);
    assert!(refused.message().contains("block 2 is not in the archive"), "{refused}");
    // As java: of a wrong request nothing is said.
    for (address, block) in [(&[0x41; 21][..], Some(mixed)), (&[0x41; 21], None), (&[], Some(last))] {
        let refused = ask(address, block).await.unwrap_err();
        assert_eq!((refused.code(), refused.message()), (tonic::Code::Unknown, ""));
    }
}

/// A constant call that names no contract tries out the deployment of its data.
#[tokio::test]
async fn a_call_without_a_contract_tries_out_a_deployment() {
    let backends = tron_rpc::EthCallBackends {
        accounts: mem(),
        code: mem(),
        storage: mem(),
        witnesses: mem(),
        votes: mem(),
        contract_state: mem(),
        dyn_props: mem(),
        delegated_resources: mem(),
        delegation: mem(),
        contracts: mem(),
        block_index: Some(mem()),
    };
    let state = chain(1).with_support_constant(true).with_estimate_energy(true).with_eth_call_backends(backends);
    let wallet = WalletService::new(state);
    let runtime = hex::decode("600760005260206000f3").unwrap();
    // The ten bytes of `runtime` into memory, and back as the contract's code.
    let constructor = [&[0x69][..], &runtime, &hex::decode("600052600a6016f3").unwrap()].concat();
    let asked = |contract_address: &[u8]| {
        Request::new(TriggerSmartContract {
            owner_address: vec![0x41; 21],
            contract_address: contract_address.to_vec(),
            data: constructor.clone(),
            ..Default::default()
        })
    };
    let told = wallet.trigger_constant_contract(asked(&[])).await.unwrap().into_inner();
    assert!(told.result.unwrap().result);
    assert_eq!(told.constant_result, [runtime]);
    assert!((2_001..2_100).contains(&told.energy_used), "{}", told.energy_used);
    let made = &told.transaction.unwrap().raw_data.unwrap().contract[0];
    assert_eq!(made.r#type(), tron_proto::transaction::contract::ContractType::CreateSmartContract);
    let estimate = wallet.estimate_energy(asked(&[])).await.unwrap().into_inner();
    assert!(estimate.result.unwrap().result && estimate.energy_required >= told.energy_used);
    let nowhere = wallet.trigger_constant_contract(asked(&[0x41; 21])).await.unwrap().into_inner();
    assert_eq!(nowhere.result.unwrap().message, b"Contract validate error : Smart contract is not exist.");
}

/// Refusals of a call are told in `result`, not as a status.
#[tokio::test]
async fn a_call_that_is_not_made_says_why() {
    let wallet = WalletService::new(chain(1));
    let asked = || {
        Request::new(TriggerSmartContract {
            owner_address: vec![0x41; 21],
            contract_address: vec![0x41; 21],
            ..Default::default()
        })
    };
    let said = |result: Option<Return>| {
        let result = result.unwrap();
        assert!(!result.result);
        assert_eq!(result.code, ResponseCode::ContractValidateError as i32);
        String::from_utf8(result.message).unwrap()
    };
    let call = wallet.trigger_constant_contract(asked()).await.unwrap().into_inner();
    assert_eq!(said(call.result), "Contract validate error : this node does not support constant");
    let estimate = wallet.estimate_energy(asked()).await.unwrap().into_inner();
    assert_eq!(said(estimate.result), "Contract validate error : this node does not support estimate energy");
    let call = wallet.trigger_contract(asked()).await.unwrap().into_inner();
    assert_eq!(said(call.result), "Contract validate error : No contract or not a valid smart contract");
}

/// A transaction without a contract has no weight, and that is an answer.
#[tokio::test]
async fn signatures_are_weighed_as_java_weighs_them() {
    let wallet = WalletService::new(chain(1));
    let weigh = async |transaction: Transaction| {
        let weight = wallet.get_transaction_sign_weight(Request::new(transaction)).await.unwrap().into_inner();
        let result = weight.result.unwrap();
        (weight.transaction.is_some(), result.code, result.message)
    };
    let raw = tron_proto::transaction::Raw { timestamp: 5, ..Default::default() };
    let bare = Transaction { raw_data: Some(raw), ..Default::default() };
    let other = tron_proto::transaction_sign_weight::result::ResponseCode::OtherError as i32;
    let odd = tron_proto::transaction_sign_weight::result::ResponseCode::SignatureFormatError as i32;
    assert_eq!(weigh(bare.clone()).await, (true, other, "Invalid transaction: no valid contract".into()));
    let short = Transaction { signature: vec![vec![1; 3]], ..bare };
    assert_eq!(weigh(short).await, (false, odd, "Signature size is 3".into()));
}

/// Neither the newest blocks nor their transactions and results.
#[tokio::test]
async fn final_blocks_end_where_they_are_final() {
    use tron_grpc::proto::wallet_solidity_server::WalletSolidity;
    let results = mem();
    let state = chain(9).with_transaction_ret(results.clone());
    state.dyn_props.save_latest_solidified_block_num(6);
    let sent = |num: i64| tron_types::tx_id(&state.blocks.get(&state.block_index.get(num).unwrap()).unwrap().transactions[0]);
    let ids = [6, 7].map(|num| (num, sent(num).unwrap()));
    for (num, id) in ids {
        let info = TransactionInfo { id: id.to_vec(), block_number: num, ..Default::default() };
        let row = TransactionRet { transactioninfo: vec![info], ..Default::default() };
        tron_chainbase::TransactionRetStore::new(results.clone()).put(num, &row).unwrap();
        state.transactions.put_block_ref(&id, num).unwrap();
    }
    let node = WalletService::new(state);
    let now = WalletSolidity::get_now_block(&node, Request::new(EmptyMessage::default())).await.unwrap().into_inner();
    assert_eq!(numbers(&[now]), [6]);
    let found = async |num| {
        let block = WalletSolidity::get_block_by_num(&node, number(num)).await.unwrap().into_inner();
        let count = WalletSolidity::get_transaction_count_by_block_num(&node, number(num)).await.unwrap().into_inner();
        let infos = WalletSolidity::get_transaction_info_by_block_num(&node, number(num)).await.unwrap().into_inner();
        (block.block_header.is_some(), count.num, infos.transaction_info.len())
    };
    assert_eq!((found(6).await, found(7).await), ((true, 1, 1), (false, -1, 0)));
    let info = async |id: [u8; 32]| {
        WalletSolidity::get_transaction_info_by_id(&node, bytes(&id)).await.unwrap().into_inner().block_number
    };
    assert_eq!((info(ids[0].1).await, info(ids[1].1).await), (6, 0));
    let whole = async |id: [u8; 32]| {
        WalletSolidity::get_transaction_by_id(&node, bytes(&id)).await.unwrap().into_inner().raw_data.is_some()
    };
    assert_eq!((whole(ids[0].1).await, whole(ids[1].1).await), (true, false));
}

/// Two blocks may stand at one height; only the one of the chain is final, by its
/// number and by its id, with its transactions or without. `Wallet` tells of both.
#[tokio::test]
async fn a_block_beside_the_chain_is_not_final() {
    use tron_grpc::proto::wallet_solidity_server::WalletSolidity;
    let results = mem();
    let state = chain(9).with_transaction_ret(results.clone());
    state.dyn_props.save_latest_solidified_block_num(6);
    let id_at = |num| state.block_index.get(num).unwrap();
    let mut other = state.blocks.get(&id_at(6)).unwrap();
    other.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp = 777;
    other.transactions[0].raw_data.as_mut().unwrap().timestamp = 777;
    let beside = tron_types::block_id_from_block(&other).unwrap();
    state.blocks.put(&beside, &other).unwrap();
    let of_chain = tron_types::tx_id(&state.blocks.get(&id_at(6)).unwrap().transactions[0]).unwrap();
    let of_beside = tron_types::tx_id(&other.transactions[0]).unwrap();
    for id in [of_chain, of_beside] {
        // The reference outlives the block it was made for.
        state.transactions.put_block_ref(&id, 6).unwrap();
    }
    let info = TransactionInfo { id: of_chain.to_vec(), block_number: 6, ..Default::default() };
    let row = TransactionRet { transactioninfo: vec![info], ..Default::default() };
    tron_chainbase::TransactionRetStore::new(results).put(6, &row).unwrap();
    let ids = [id_at(6), beside, id_at(7), id_at(5)].map(|id| id.as_bytes().to_vec());
    let mut unknown = id_at(5).as_bytes().to_vec();
    unknown[31] ^= 1;
    let node = WalletService::new(state);

    let [of_6, of_beside_6, of_7, of_5] = &ids;
    for detail in [true, false] {
        let ask = |id: &[u8]| Request::new(BlockReq { id_or_num: hex::encode(id), detail });
        let count = usize::from(detail);
        let told = async |id: &[u8]| {
            let found = WalletSolidity::get_block(&node, ask(id)).await?.into_inner();
            Ok::<_, tonic::Status>((found.blockid, found.block_header.is_some(), found.transactions.len()))
        };
        assert_eq!(told(of_6).await.unwrap(), (of_6.clone(), true, count));
        assert_eq!(told(of_5).await.unwrap(), (of_5.clone(), true, count));
        assert_eq!(told(of_beside_6).await.unwrap(), (Vec::new(), false, 0), "detail: {detail}");
        assert_eq!(told(&unknown).await.unwrap(), (Vec::new(), false, 0));
        assert_eq!(told(of_7).await.unwrap_err().message(), "id must be legal block hash.");
        for id in [of_6, of_beside_6, of_7] {
            let newest = tron_grpc::proto::wallet_server::Wallet::get_block(&node, ask(id)).await;
            assert_eq!(newest.unwrap().into_inner().blockid, *id, "Wallet");
        }
    }
    for (id, known) in [(of_chain, true), (of_beside, false)] {
        let whole = WalletSolidity::get_transaction_by_id(&node, bytes(&id)).await.unwrap().into_inner();
        let info = WalletSolidity::get_transaction_info_by_id(&node, bytes(&id)).await.unwrap().into_inner();
        assert_eq!((whole.raw_data.is_some(), info.block_number == 6), (known, known));
    }
}

/// Of the head, not of the last final block.
#[tokio::test]
async fn a_transaction_may_refer_to_the_head() {
    let state = chain(5);
    state.dyn_props.save_latest_solidified_block_num(2);
    let head = state.block_index.get(5).unwrap();
    let node = WalletService::new(state);
    let told = tron_grpc::proto::database_server::Database::get_block_reference(&node, Request::new(EmptyMessage::default()));
    let told = told.await.unwrap().into_inner();
    assert_eq!((told.block_num, &told.block_hash[..]), (5, &head.as_bytes()[..]));
}

/// `WalletSolidity` tells the state after the last final block, `Wallet` the newest.
#[tokio::test]
async fn an_account_is_told_as_it_was_after_the_last_final_block() {
    use tron_chainbase::{AccountStore, BlockUndoRecord, BlockUndoStore, DynamicPropertiesStore, UndoEntry, UndoStoreId};
    use tron_grpc::proto::wallet_solidity_server::WalletSolidity;
    let who = tron_crypto::address::Address::from_raw([0x41; 21]);
    let (accounts, properties) = (mem(), mem());
    let holds = |balance| {
        let account = Account { address: who.as_bytes().to_vec(), balance, ..Default::default() };
        AccountStore::new(accounts.clone()).put(&who, &account).unwrap();
    };
    let head = b"latest_block_header_number".to_vec();
    let dp = DynamicPropertiesStore::new(properties.clone());
    holds(5);
    dp.save_latest_block_header_number(7);
    dp.save_latest_solidified_block_num(7);
    // Block 8 takes two of them.
    let key = who.as_bytes().to_vec();
    let entries = vec![
        UndoEntry { store: UndoStoreId::Accounts, before: accounts.get(&key).unwrap(), key },
        UndoEntry { store: UndoStoreId::DynProps, before: properties.get(&head).unwrap(), key: head },
    ];
    let undo = BlockUndoStore::new(mem());
    undo.put(8, &BlockUndoRecord { entries }).unwrap();
    holds(3);
    dp.save_latest_block_header_number(8);
    let bare = RpcState::new(accounts.clone(), mem(), mem(), mem(), properties.clone(), 1);
    let stores = vec![(UndoStoreId::Accounts, accounts.clone()), (UndoStoreId::DynProps, properties.clone())];
    let node = WalletService::new(bare.clone().with_final_state(undo, stores));
    let ask = || Request::new(Account { address: who.as_bytes().to_vec(), ..Default::default() });
    let newest = tron_grpc::proto::wallet_server::Wallet::get_account(&node, ask()).await;
    assert_eq!(newest.unwrap().into_inner().balance, 3);
    assert_eq!(WalletSolidity::get_account(&node, ask()).await.unwrap().into_inner().balance, 5);
    // Not known is an error, never the newest state.
    let refused = WalletSolidity::get_account(&WalletService::new(bare), ask()).await.unwrap_err();
    assert!(refused.message().starts_with("solidified state unavailable"), "{refused}");
}

/// What the chain would refuse is not made: the older methods tell nothing, the
/// newer ones why.
#[tokio::test]
async fn a_refused_contract_makes_no_transaction() {
    use tron_proto::protocol::{CreateSmartContract, SmartContract, TransactionExtention};
    use tron_proto::transaction::{contract::ContractType, Contract, Raw};
    use tron_proto::TransferContract;
    let check: tron_rpc::builder::ContractCheck = Arc::new(|contract| {
        let sent = TransferContract::decode(&contract.parameter.as_ref().unwrap().value[..]).unwrap();
        if sent.amount > 5 { Err("balance is not sufficient.".into()) } else { Ok(()) }
    });
    let wallet = WalletService::new(chain(1).with_contract_check(check));
    let sends = |amount| TransferContract { owner_address: vec![0x41; 21], to_address: vec![0x41; 21], amount };
    let old = async |amount| wallet.create_transaction(Request::new(sends(amount))).await.unwrap().into_inner();
    assert_eq!(old(6).await, Transaction::default());
    assert!(old(5).await.raw_data.is_some());

    let why = |told: TransactionExtention| {
        let result = told.result.unwrap();
        assert_eq!((told.transaction, told.txid.len(), result.result), (None, 0, false));
        assert_eq!(result.code, ResponseCode::ContractValidateError as i32);
        String::from_utf8(result.message).unwrap()
    };
    let new = async |amount| wallet.create_transaction2(Request::new(sends(amount))).await.unwrap().into_inner();
    assert_eq!(why(new(6).await), "Contract validate error : balance is not sufficient.");
    let made = new(5).await;
    assert_eq!(made.txid, tron_types::tx_id(made.transaction.as_ref().unwrap()).unwrap());
    let new_contract = Some(SmartContract { consume_user_resource_percent: 101, ..Default::default() });
    let deploy = CreateSmartContract { new_contract, ..Default::default() };
    let deploy = wallet.deploy_contract(Request::new(deploy)).await.unwrap().into_inner();
    assert_eq!(why(deploy), "Contract validate error : percent must be >= 0 and <= 100");

    // Of a whole transaction only the contract itself is taken, and there is one.
    let common = async |amounts: &[i64]| {
        let of = |amount: &i64| Contract {
            permission_id: 2,
            ..tron_rpc::builder::wrap_contract(ContractType::TransferContract, &sends(*amount), 0)
        };
        let raw = Raw { contract: amounts.iter().map(of).collect(), fee_limit: 9, ..Default::default() };
        let asked = Transaction { raw_data: Some(raw), ..Default::default() };
        wallet.create_common_transaction(Request::new(asked)).await.unwrap().into_inner()
    };
    let raw = common(&[5]).await.transaction.unwrap().raw_data.unwrap();
    assert_eq!((raw.fee_limit, raw.contract[0].permission_id), (0, 0));
    assert_eq!(why(common(&[6]).await), "Contract validate error : balance is not sufficient.");
    assert_eq!(why(common(&[]).await), "Contract validate error : No contract!");
    let two = "Contract validate error : contract size should be exactly 1, this is extend feature ,actual :2";
    assert_eq!(why(common(&[1, 1]).await), two);
}

/// A store that counts its reads.
#[derive(Default)]
struct Counted(MemBackend, std::sync::atomic::AtomicUsize);

impl Counted {
    /// The reads since the last time.
    fn reads(&self) -> usize {
        self.1.swap(0, std::sync::atomic::Ordering::SeqCst)
    }
}

impl KvBackend for Counted {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.0.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.0.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.0.delete(key)
    }
}

/// Without its transactions a block is what it is with them, however it is asked for, and one
/// that cannot be read is not there either way.
#[tokio::test]
async fn a_block_without_detail_has_its_header_and_id() {
    let state = chain(9);
    let broken = state.block_index.get(7).unwrap();
    state.blocks.put_raw(&broken, b"\x0a\x02\x0a\x05").unwrap();
    state.dyn_props.save_latest_solidified_block_num(8);
    let ids: Vec<_> = [6, 7].iter().map(|num| hex::encode(state.block_index.get(*num).unwrap().as_bytes())).collect();
    let node = WalletService::new(state);
    let mut there = Vec::new();
    for id_or_num in ["", "6", "7", "12", &ids[0], &ids[1]] {
        let ask = async |detail| {
            let asked = Request::new(BlockReq { id_or_num: id_or_num.into(), detail });
            node.get_block(asked).await.unwrap().into_inner()
        };
        let mut whole = ask(true).await;
        let has_transactions = !whole.transactions.is_empty();
        whole.transactions.clear();
        assert_eq!(ask(false).await, whole, "{id_or_num}");
        there.push((!whole.blockid.is_empty(), has_transactions));
    }
    assert_eq!(there, [(true, true), (true, true), (false, false), (false, false), (true, true), (false, false)]);
}

/// A transaction is told as final up to the height that was final when its block was looked for.
#[tokio::test]
async fn a_transaction_above_the_final_block_is_not_looked_for() {
    use tron_grpc::proto::wallet_solidity_server::WalletSolidity;
    let rows = Arc::new(Counted::default());
    let mut state = chain(9);
    state.dyn_props.save_latest_solidified_block_num(5);
    let of_six = state.blocks.get(&state.block_index.get(6).unwrap()).unwrap().transactions[0].clone();
    let id = tron_types::tx_id(&of_six).unwrap();
    state.transactions.put_block_ref(&id, 6).unwrap();
    state.blocks = Arc::new(tron_chainbase::BlockStore::new(rows.clone()));
    let node = WalletService::new(state);
    let told = WalletSolidity::get_transaction_by_id(&node, bytes(&id)).await.unwrap().into_inner();
    assert_eq!((told, rows.reads()), (Default::default(), 0));
}

/// A block with the ids of its transactions, and a final transaction, are each made of one read of
/// the row of the block.
#[tokio::test]
async fn a_block_is_read_once_for_an_answer() {
    use tron_grpc::proto::wallet_solidity_server::WalletSolidity;
    let rows = Arc::new(Counted::default());
    let mut state = chain(9);
    state.dyn_props.save_latest_solidified_block_num(6);
    let blocks = std::mem::replace(&mut state.blocks, Arc::new(tron_chainbase::BlockStore::new(rows.clone())));
    for num in 0..=9 {
        let id = state.block_index.get(num).unwrap();
        state.blocks.put_raw(&id, &blocks.get_raw(&id).unwrap()).unwrap();
    }
    let transaction = blocks.get(&state.block_index.get(6).unwrap()).unwrap().transactions[0].clone();
    let id = tron_types::tx_id(&transaction).unwrap();
    state.transactions.put_block_ref(&id, 6).unwrap();
    let node = WalletService::new(state);

    rows.reads();
    let found = WalletSolidity::get_transaction_by_id(&node, bytes(&id)).await.unwrap().into_inner();
    assert_eq!((found, rows.reads()), (transaction, 1));
    let block = WalletSolidity::get_block_by_num2(&node, number(6)).await.unwrap().into_inner();
    assert_eq!((&block.transactions[0].txid[..], rows.reads()), (&id[..], 1));
    let asked = Request::new(BlockReq { id_or_num: hex::encode(&block.blockid), detail: true });
    assert_eq!((WalletSolidity::get_block(&node, asked).await.unwrap().into_inner(), rows.reads()), (block, 1));
    let asked = Request::new(BlockLimit { start_num: 2, end_num: 5 });
    let told = node.get_block_by_limit_next2(asked).await.unwrap().into_inner().block;
    assert_eq!((told.len(), rows.reads()), (3, 3));
    assert_eq!(numbers(&[WalletSolidity::get_block_by_num(&node, number(6)).await.unwrap().into_inner()]), [6]);
    assert_eq!(rows.reads(), 1);
}

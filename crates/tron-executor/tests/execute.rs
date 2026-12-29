//! End-to-end tests of [`tron_executor::execute_block`].
//!
//! Each test sets up a fresh in-memory state, constructs one or more
//! blocks (signing them with a known witness key), and runs them
//! through the executor. Assertions cover:
//!
//! * State mutations match the contracts in the block.
//! * A transaction that may not be in a block refuses it (more in `refused_blocks.rs`).
//! * Head-pointer fields in `DynamicPropertiesStore` advance per block.
//! * A ShieldedTransfer tx goes to its actuator.

use std::sync::Arc;

use hex_literal::hex;
use prost::Message;
use prost_types::Any;
use tron_chainbase::{
    AbiStore, AccountIdIndexStore, AccountIndexStore, AccountStore, AssetIssueStore,
    AssetIssueV2Store, ContractStore, DelegatedResourceStore, DelegationStore,
    DynamicPropertiesStore, ExchangeStore, ExchangeV2Store, KvBackend, MarketOrderStore,
    MemBackend, ProposalStore, VotesStore, WitnessStore,
};
use tron_crypto::address::Address;
use tron_executor::{execute_block, BlockExecError, StateBackends, TxOutcome};
use tron_proto::block_header::Raw as BlockHeaderRaw;
use tron_proto::transaction::contract::ContractType;
use tron_proto::transaction::{Contract as TxContract, Raw as TxRaw};
use tron_proto::{
    Account, AccountType, Block, BlockHeader, FreezeBalanceV2Contract, Transaction,
    TransferContract,
};
use tron_types::{calc_tx_trie_root, sign_block};

const ALICE: [u8; 21] = hex!("412e988a386a799f506693793c6a5af6b54dfaabfb");
const ALICE_PRIV: [u8; 32] =
    hex!("1234567890123456789012345678901234567890123456789012345678901234");
const BOB: [u8; 21] = hex!("41a614f803b6fd780986a42c78ec9c7f77e6ded13c");
const CARROL: [u8; 21] = hex!("4171b0af54e0a1182a5e0947d6a64f3b22740ef318");

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}
fn addr(b: [u8; 21]) -> Address {
    Address::from_raw(b)
}

/// One backend per store — distinct keyspaces. Holds both the typed
/// stores (for direct setup/assertions in tests) AND the raw backends
/// (for handing to `execute_block` via `StateBackends`).
struct StateBundle {
    // Raw backends per store.
    accounts_be: Arc<dyn KvBackend>,
    witnesses_be: Arc<dyn KvBackend>,
    votes_be: Arc<dyn KvBackend>,
    delegation_be: Arc<dyn KvBackend>,
    delegated_resources_be: Arc<dyn KvBackend>,
    dyn_props_be: Arc<dyn KvBackend>,
    proposals_be: Arc<dyn KvBackend>,
    name_index_be: Arc<dyn KvBackend>,
    id_index_be: Arc<dyn KvBackend>,
    asset_v1_be: Arc<dyn KvBackend>,
    asset_v2_be: Arc<dyn KvBackend>,
    contracts_be: Arc<dyn KvBackend>,
    abi_be: Arc<dyn KvBackend>,
    exchange_v1_be: Arc<dyn KvBackend>,
    exchange_v2_be: Arc<dyn KvBackend>,
    market_orders_be: Arc<dyn KvBackend>,
    market_account_be: Arc<dyn KvBackend>,
    // Typed views for setup/assertions.
    accounts: AccountStore,
    #[allow(dead_code)]
    witnesses: WitnessStore,
    #[allow(dead_code)]
    votes: VotesStore,
    #[allow(dead_code)]
    delegation: DelegationStore,
    #[allow(dead_code)]
    delegated_resources: DelegatedResourceStore,
    dyn_props: DynamicPropertiesStore,
    #[allow(dead_code)]
    proposals: ProposalStore,
    #[allow(dead_code)]
    name_index: AccountIndexStore,
    #[allow(dead_code)]
    id_index: AccountIdIndexStore,
    #[allow(dead_code)]
    asset_v1: AssetIssueStore,
    #[allow(dead_code)]
    asset_v2: AssetIssueV2Store,
    #[allow(dead_code)]
    contracts: ContractStore,
    #[allow(dead_code)]
    abi: AbiStore,
    #[allow(dead_code)]
    exchange_v1: ExchangeStore,
    #[allow(dead_code)]
    exchange_v2: ExchangeV2Store,
    #[allow(dead_code)]
    market_orders: MarketOrderStore,
    nullifiers_be: Arc<dyn KvBackend>,
}

impl StateBundle {
    fn fresh() -> Self {
        let (accounts_be, witnesses_be, votes_be, delegation_be) = (mem(), mem(), mem(), mem());
        let (delegated_resources_be, dyn_props_be, proposals_be, name_index_be) =
            (mem(), mem(), mem(), mem());
        let (id_index_be, asset_v1_be, asset_v2_be, contracts_be) = (mem(), mem(), mem(), mem());
        let (abi_be, exchange_v1_be, exchange_v2_be, market_orders_be) =
            (mem(), mem(), mem(), mem());
        let nullifiers_be = mem();
        let market_account_be = mem();
        // Seed the committed head (block 0) timestamp so the per-tx expiration
        // window has a realistic reference: `head_block_time_ms` reads this
        // value (java's `getHeadBlockTimeStamp`). The default `transfer_tx`
        // expiration is `head + MAXIMUM_TIME_UNTIL_EXPIRATION` (24h), which
        // sits exactly at the accepted upper bound (the check is strict `>`),
        // so default fixtures pass both expiration bounds. Without a head the
        // genesis fallback (ts = 0) would reject any far-future expiration.
        let base_dyn_props = DynamicPropertiesStore::new(dyn_props_be.clone());
        base_dyn_props.save_latest_block_header_timestamp(1_700_000_000_000);
        Self {
            accounts: AccountStore::new(accounts_be.clone()),
            witnesses: WitnessStore::new(witnesses_be.clone()),
            votes: VotesStore::new(votes_be.clone()),
            delegation: DelegationStore::new(delegation_be.clone()),
            delegated_resources: DelegatedResourceStore::new(delegated_resources_be.clone()),
            dyn_props: DynamicPropertiesStore::new(dyn_props_be.clone()),
            proposals: ProposalStore::new(proposals_be.clone()),
            name_index: AccountIndexStore::new(name_index_be.clone()),
            id_index: AccountIdIndexStore::new(id_index_be.clone()),
            asset_v1: AssetIssueStore::new(asset_v1_be.clone()),
            asset_v2: AssetIssueV2Store::new(asset_v2_be.clone()),
            contracts: ContractStore::new(contracts_be.clone()),
            abi: AbiStore::new(abi_be.clone()),
            exchange_v1: ExchangeStore::new(exchange_v1_be.clone()),
            exchange_v2: ExchangeV2Store::new(exchange_v2_be.clone()),
            market_orders: MarketOrderStore::new(market_orders_be.clone()),
            nullifiers_be,
            accounts_be,
            witnesses_be,
            votes_be,
            delegation_be,
            delegated_resources_be,
            dyn_props_be,
            proposals_be,
            name_index_be,
            id_index_be,
            asset_v1_be,
            asset_v2_be,
            contracts_be,
            abi_be,
            exchange_v1_be,
            exchange_v2_be,
            market_orders_be,
            market_account_be,
        }
    }

    /// Build the [`StateBackends`] handle that `execute_block` consumes.
    fn backends(&self) -> StateBackends {
        StateBackends {
            accounts: self.accounts_be.clone(),
            witnesses: self.witnesses_be.clone(),
            votes: self.votes_be.clone(),
            delegation: self.delegation_be.clone(),
            delegated_resources: self.delegated_resources_be.clone(),
            delegated_resource_account_index: None,
            dyn_props: self.dyn_props_be.clone(),
            proposals: self.proposals_be.clone(),
            name_index: self.name_index_be.clone(),
            id_index: self.id_index_be.clone(),
            asset_v1: self.asset_v1_be.clone(),
            asset_v2: self.asset_v2_be.clone(),
            contracts: self.contracts_be.clone(),
            abi: self.abi_be.clone(),
            exchange_v1: self.exchange_v1_be.clone(),
            exchange_v2: self.exchange_v2_be.clone(),
            market_orders: self.market_orders_be.clone(),
            market_account: self.market_account_be.clone(),
            nullifiers: self.nullifiers_be.clone(),
            merkle_trees: None,
            // VM stores not attached for non-VM contract tests.
            code: None,
            storage_row: None,
            contract_state: None,
            chain: None,
            block_index: None,
            witness_schedule: None,
            reward_vi: None,
        account_asset: None,
    }
    }
}

fn put_account(store: &AccountStore, address: [u8; 21], balance: i64) {
    store.put(
        &addr(address),
        &Account {
            address: address.to_vec(),
            balance,
            r#type: AccountType::Normal as i32,
            ..Default::default()
        },
    ).unwrap();
}

fn transfer_tx(owner: [u8; 21], to: [u8; 21], amount: i64) -> Transaction {
    let tc = TransferContract {
        owner_address: owner.to_vec(),
        to_address: to.to_vec(),
        amount,
    };
    let mut tx = Transaction {
        raw_data: Some(TxRaw {
            ref_block_bytes: vec![0, 1],
            ref_block_num: 0,
            ref_block_hash: vec![0u8; 8],
            // 24h past the base block timestamp — well into the future
            // for every block this file builds (`build_block(N)` uses
            // `base + N*3000ms`). Keeps the per-tx expiration gate from
            // rejecting transfers in tests that aren't about expiration.
            expiration: 1_700_000_000_000 + 86_400_000,
            auths: Vec::new(),
            data: Vec::new(),
            contract: vec![TxContract {
                r#type: ContractType::TransferContract as i32,
                parameter: Some(Any {
                    type_url: "type.googleapis.com/protocol.TransferContract".into(),
                    value: tc.encode_to_vec(),
                }),
                provider: Vec::new(),
                contract_name: Vec::new(),
                permission_id: 0,
            }],
            scripts: Vec::new(),
            timestamp: 1_700_000_000_000,
            fee_limit: 0,
        }),
        signature: Vec::new(),
        ret: Vec::new(),
        unparsed_field10: None,
        pq_auth_sig: Vec::new(),
    };
    // Sign with ALICE_PRIV when ALICE is the owner — every test in this
    // file uses ALICE as the sender. The executor enforces permissions, so
    // the signature is required.
    if owner == ALICE {
        tron_types::sign_transaction(&mut tx, &ALICE_PRIV).expect("sign");
    }
    tx
}

/// Build a signed block over `transactions`. `parent_hash` is the raw
/// 32 bytes of the previous BlockId (or zeros for the chain head).
fn build_block(number: i64, parent_hash: [u8; 32], transactions: Vec<Transaction>) -> Block {
    let tx_root = calc_tx_trie_root(&transactions).map(|h| h.to_vec()).unwrap_or_default();
    let mut block = Block {
        transactions,
        block_header: Some(BlockHeader {
            raw_data: Some(BlockHeaderRaw {
                timestamp: 1_700_000_000_000 + number * 3000,
                tx_trie_root: tx_root,
                parent_hash: parent_hash.to_vec(),
                number,
                witness_id: 0,
                witness_address: ALICE.to_vec(),
                version: 28,
                account_state_root: Vec::new(),
                ..Default::default()
            }),
            witness_signature: Vec::new(),
            pq_auth_sig: None,
        }),
    };
    sign_block(&mut block, &ALICE_PRIV).expect("sign");
    block
}

/// Why the block was refused for one of its transactions, or its report.
fn told<T>(answer: Result<T, BlockExecError>) -> Result<T, String> {
    answer.map_err(|e| match e {
        BlockExecError::NotIncludable { reason, .. } => reason,
        other => panic!("{other:?}"),
    })
}

// =============================================================================
// Tests
// =============================================================================

#[test]
fn empty_block_advances_head_pointer() {
    let state = StateBundle::fresh();
    let block = build_block(1, [0u8; 32], Vec::new());
    let report = execute_block(&state.backends(), &block, None).unwrap();
    assert_eq!(report.tx_results.len(), 0);
    assert_eq!(state.dyn_props.latest_block_header_number(), Some(1));
    assert!(state.dyn_props.latest_block_header_timestamp().unwrap() > 0);
    let saved_hash = state.dyn_props.latest_block_header_hash().unwrap().unwrap();
    assert_eq!(saved_hash, *report.block_id.as_bytes());
}

#[test]
fn single_transfer_is_applied_to_state() {
    let state = StateBundle::fresh();
    put_account(&state.accounts, ALICE, 1_000_000);
    put_account(&state.accounts, BOB, 0);

    let tx = transfer_tx(ALICE, BOB, 250_000);
    let block = build_block(1, [0u8; 32], vec![tx]);
    let report = execute_block(&state.backends(), &block, None).unwrap();

    assert_eq!(report.successes(), 1);
    assert_eq!(report.failures(), 0);
    assert_eq!(
        state.accounts.get(&addr(ALICE)).unwrap().unwrap().balance,
        750_000
    );
    assert_eq!(
        state.accounts.get(&addr(BOB)).unwrap().unwrap().balance,
        250_000
    );
}

/// There is a block but no last one, so whether the chain has a transaction cannot be told. Block 1
/// alone need not ask, there is none before it; what has another number is refused with that error,
/// and what has none for that. Twice in itself a block may have a transaction never.
#[test]
fn only_block_1_is_not_asked_of_the_chain() {
    use tron_chainbase::{BlockIndexStore, ChainTransactions, StoreError};
    use tron_executor::ExecConfig;
    let config = ExecConfig { verify_tx_trie: false, ..ExecConfig::unsigned() };
    let run = |block: &Block| {
        let state = StateBundle::fresh();
        put_account(&state.accounts, ALICE, 1_000_000);
        put_account(&state.accounts, BOB, 0);
        let index = mem();
        let mut named = [0; 32];
        named[7] = 1;
        BlockIndexStore::new(index.clone()).put(&tron_types::BlockId::from_raw(named)).unwrap();
        let backends = StateBackends { chain: Some(ChainTransactions::new(mem(), mem(), index)), ..state.backends() };
        tron_executor::execute_block_with_config(&backends, block, None, &config)
    };
    let tx = transfer_tx(ALICE, BOB, 250_000);
    let numbered = |number| build_block(number, [0; 32], vec![tx.clone()]);
    assert_eq!(run(&numbered(1)).unwrap().successes(), 1);
    let mut without = numbered(1);
    without.block_header.as_mut().unwrap().raw_data = None;
    let without_header = Block { block_header: None, ..numbered(1) };
    for block in [numbered(0), numbered(-1), numbered(2)] {
        let answer = run(&block).map(|report| report.successes());
        assert!(matches!(answer, Err(BlockExecError::Store(StoreError::Incomplete(_)))), "{answer:?}");
    }
    for block in [without, without_header] {
        let answer = run(&block).map(|report| report.successes());
        assert!(matches!(answer, Err(BlockExecError::NoHeader)), "{answer:?}");
    }
    let twice = run(&build_block(1, [0; 32], vec![tx.clone(), tx.clone()])).map(|report| report.successes());
    assert!(matches!(twice, Err(BlockExecError::Repeated { .. })), "{twice:?}");
}

#[test]
fn smart_contract_tx_is_rejected_via_notimplemented() {
    // Forge a tx whose ContractType is TriggerSmartContract. We don't
    // bother populating a real TriggerSmartContract proto — the
    // dispatch table returns NotImplemented before unpacking.
    //
    // The tx needs a signature so it passes the permission/multi-sig
    // check (which runs before the VM branch — java-tron parity).
    // We use a forged 65-byte signature; the permission code only counts
    // signatures, it doesn't verify them at this layer.
    let state = StateBundle::fresh();
    put_account(&state.accounts, ALICE, 1_000_000);

    let trigger_tx = Transaction {
        raw_data: Some(TxRaw {
            contract: vec![TxContract {
                r#type: ContractType::TriggerSmartContract as i32,
                parameter: Some(Any {
                    type_url: "type.googleapis.com/protocol.TriggerSmartContract".into(),
                    value: Vec::new(),
                }),
                ..Default::default()
            }],
            timestamp: 1_700_000_000_000,
            expiration: 1_700_000_060_000,
            ..Default::default()
        }),
        signature: vec![vec![0u8; 65]],
        ret: Vec::new(),
        unparsed_field10: None,
        pq_auth_sig: Vec::new(),
    };

    let block = build_block(1, [0u8; 32], vec![trigger_tx]);
    // Without the stores of the VM the rule is not known here, unless the empty owner is refused first.
    let answer = execute_block(&state.backends(), &block, None).map(|report| report.tx_results);
    assert!(
        matches!(answer, Err(BlockExecError::UnknownRule { .. } | BlockExecError::NotIncludable { .. })),
        "{answer:?}"
    );
}

#[test]
fn shielded_transfer_tx_validates_through_real_actuator() {
    // An empty body fails validation on the ALLOW_SAME_TOKEN_NAME feature
    // flag — a `Validate` error variant, not `NotImplemented`.
    let state = StateBundle::fresh();
    let tx = Transaction {
        raw_data: Some(TxRaw {
            contract: vec![TxContract {
                r#type: ContractType::ShieldedTransferContract as i32,
                parameter: Some(Any::default()),
                ..Default::default()
            }],
            timestamp: 1_700_000_000_000,
            expiration: 1_700_000_060_000,
            ..Default::default()
        }),
        signature: Vec::new(),
        ret: Vec::new(),
        unparsed_field10: None,
        pq_auth_sig: Vec::new(),
    };
    let block = build_block(1, [0u8; 32], vec![tx]);
    let refused = told(execute_block(&state.backends(), &block, None)).map(|report| report.tx_results);
    assert!(refused.as_ref().is_err_and(|why| why.starts_with("Invalid(Validate(")), "{refused:?}");
}

#[test]
fn parent_link_must_match() {
    let state = StateBundle::fresh();
    // Build block 1 with parent = zeros (genesis case is OK with None).
    let block = build_block(1, [0u8; 32], Vec::new());
    // Now claim its parent should have been all-0xff bytes — must fail.
    use tron_types::BlockId;
    let wrong_parent = BlockId::from_raw([0xff; 32]);
    match execute_block(&state.backends(), &block, Some(wrong_parent)) {
        Err(BlockExecError::Structural(_)) => {}
        other => panic!("expected Structural error, got {other:?}"),
    }
}

#[test]
fn tx_trie_root_mismatch_aborts_block() {
    let state = StateBundle::fresh();
    put_account(&state.accounts, ALICE, 1_000_000);
    put_account(&state.accounts, BOB, 0);

    // Build a valid block then corrupt the header's tx_trie_root.
    let mut block = build_block(1, [0u8; 32], vec![transfer_tx(ALICE, BOB, 1)]);
    block
        .block_header
        .as_mut()
        .unwrap()
        .raw_data
        .as_mut()
        .unwrap()
        .tx_trie_root = vec![0xab; 32];
    // Need to re-sign since the raw_data changed.
    sign_block(&mut block, &ALICE_PRIV).unwrap();

    match execute_block(&state.backends(), &block, None) {
        Err(BlockExecError::Structural(_)) => {}
        other => panic!("expected Structural error, got {other:?}"),
    }
    // State should NOT have been mutated (the executor aborted at step 1).
    assert_eq!(state.accounts.get(&addr(BOB)).unwrap().unwrap().balance, 0);
}

/// **Full multi-block chain replay**: build three linked blocks, execute
/// each with the previous's BlockId as expected parent. Verifies head
/// pointers advance correctly across blocks.
#[test]
fn three_block_chain_replays_with_correct_parent_links() {
    let state = StateBundle::fresh();
    put_account(&state.accounts, ALICE, 1_000_000);
    put_account(&state.accounts, BOB, 0);

    let block1 = build_block(1, [0u8; 32], vec![transfer_tx(ALICE, BOB, 100)]);
    let r1 = execute_block(&state.backends(), &block1, None).unwrap();

    let block2 = build_block(2, *r1.block_id.as_bytes(), vec![transfer_tx(ALICE, BOB, 200)]);
    let r2 = execute_block(&state.backends(), &block2, Some(r1.block_id)).unwrap();

    let block3 = build_block(3, *r2.block_id.as_bytes(), vec![transfer_tx(ALICE, BOB, 300)]);
    let r3 = execute_block(&state.backends(), &block3, Some(r2.block_id)).unwrap();

    assert_eq!(state.dyn_props.latest_block_header_number(), Some(3));
    let saved_hash = state.dyn_props.latest_block_header_hash().unwrap().unwrap();
    assert_eq!(saved_hash, *r3.block_id.as_bytes());
    assert_eq!(state.accounts.get(&addr(BOB)).unwrap().unwrap().balance, 600);
    assert_eq!(
        state.accounts.get(&addr(ALICE)).unwrap().unwrap().balance,
        1_000_000 - 600
    );
}

/// Companion: a normal-sized transfer is NOT rejected by the size gate —
/// pins that the +128 result headroom doesn't false-trip a legitimate tx
/// well under the limit.
#[test]
fn normal_size_transaction_passes_the_size_gate() {
    let state = StateBundle::fresh();
    put_account(&state.accounts, ALICE, 1_000_000);
    put_account(&state.accounts, BOB, 0);

    let block = build_block(1, [0u8; 32], vec![transfer_tx(ALICE, BOB, 100)]);
    let report = execute_block(&state.backends(), &block, None).unwrap();
    assert!(
        matches!(report.tx_results[0].outcome, TxOutcome::Success),
        "got: {:?}",
        report.tx_results[0].outcome
    );
    assert_eq!(state.accounts.get(&addr(BOB)).unwrap().unwrap().balance, 100);
}

/// Regression: the default `ExecConfig` requires a non-empty
/// `witness_signature` and rejects unsigned blocks with
/// `BlockValidateError::MissingSignature`. Without this gate, any caller
/// that bypassed `sync::accept_block` (the production layer that
/// pre-validates) could silently apply a peer-injected block.
///
/// The dry-run path that produces `account_state_root` for in-construction
/// blocks (see `dry_run_for_state_root`) and a handful of executor tests
/// opt out via `ExecConfig::unsigned()`.
#[test]
fn unsigned_block_is_rejected_under_default_config() {
    use tron_types::BlockValidateError;

    let state = StateBundle::fresh();
    let mut block = build_block(1, [0u8; 32], Vec::new());
    // Strip the signature `build_block` attached. Header is otherwise
    // well-formed (correct tx_trie_root, matching witness_address).
    block
        .block_header
        .as_mut()
        .unwrap()
        .witness_signature
        .clear();

    match execute_block(&state.backends(), &block, None) {
        Err(BlockExecError::Structural(BlockValidateError::MissingSignature)) => {}
        other => panic!(
            "expected Structural(MissingSignature) under default-strict config, got {other:?}"
        ),
    }
    // And state was NOT mutated — head pointer must still be unset.
    assert_eq!(state.dyn_props.latest_block_header_number(), None);
}

/// Companion to the test above: with `ExecConfig::unsigned()`, the same
/// unsigned block applies successfully. This is the path used by
/// `dry_run_for_state_root` during block production.
#[test]
fn unsigned_block_is_accepted_when_explicitly_opted_out() {
    use tron_executor::{execute_block_with_config, ExecConfig};

    let state = StateBundle::fresh();
    let mut block = build_block(1, [0u8; 32], Vec::new());
    block
        .block_header
        .as_mut()
        .unwrap()
        .witness_signature
        .clear();

    let report =
        execute_block_with_config(&state.backends(), &block, None, &ExecConfig::unsigned())
            .expect("opt-out config should accept unsigned block");
    assert_eq!(report.tx_results.len(), 0);
    assert_eq!(state.dyn_props.latest_block_header_number(), Some(1));
}

// =============================================================================
// Block-STM: parallel execution must be byte-identical to serial.
// =============================================================================

/// Full dump of every store's key→value, sorted, for state comparison.
fn dump_state(b: &StateBundle) -> Vec<(&'static str, std::collections::BTreeMap<Vec<u8>, Vec<u8>>)> {
    let one = |be: &Arc<dyn KvBackend>| -> std::collections::BTreeMap<Vec<u8>, Vec<u8>> {
        be.scan_all().unwrap().into_iter().collect()
    };
    vec![
        ("accounts", one(&b.accounts_be)),
        ("witnesses", one(&b.witnesses_be)),
        ("votes", one(&b.votes_be)),
        ("delegation", one(&b.delegation_be)),
        ("delegated_resources", one(&b.delegated_resources_be)),
        ("dyn_props", one(&b.dyn_props_be)),
        ("proposals", one(&b.proposals_be)),
        ("name_index", one(&b.name_index_be)),
        ("id_index", one(&b.id_index_be)),
        ("asset_v1", one(&b.asset_v1_be)),
        ("asset_v2", one(&b.asset_v2_be)),
        ("contracts", one(&b.contracts_be)),
        ("abi", one(&b.abi_be)),
        ("exchange_v1", one(&b.exchange_v1_be)),
        ("exchange_v2", one(&b.exchange_v2_be)),
        ("market_orders", one(&b.market_orders_be)),
        ("nullifiers", one(&b.nullifiers_be)),
    ]
}

/// A FreezeBalanceV2(BANDWIDTH) tx — bumps the chain-wide `TOTAL_NET_WEIGHT`
/// accumulator. Signed by ALICE when owned by ALICE (mirrors `transfer_tx`).
fn freeze_v2_bw_tx(owner: [u8; 21], amount: i64) -> Transaction {
    let c = FreezeBalanceV2Contract {
        owner_address: owner.to_vec(),
        frozen_balance: amount,
        resource: 0, // BANDWIDTH
    };
    let mut tx = Transaction {
        raw_data: Some(TxRaw {
            ref_block_bytes: vec![0, 1],
            ref_block_num: 0,
            ref_block_hash: vec![0u8; 8],
            expiration: 1_700_000_000_000 + 86_400_000,
            auths: Vec::new(),
            data: Vec::new(),
            contract: vec![TxContract {
                r#type: ContractType::FreezeBalanceV2Contract as i32,
                parameter: Some(Any {
                    type_url: "type.googleapis.com/protocol.FreezeBalanceV2Contract".into(),
                    value: c.encode_to_vec(),
                }),
                provider: Vec::new(),
                contract_name: Vec::new(),
                permission_id: 0,
            }],
            scripts: Vec::new(),
            timestamp: 1_700_000_000_000,
            fee_limit: 0,
        }),
        signature: Vec::new(),
        ret: Vec::new(),
        unparsed_field10: None,
        pq_auth_sig: Vec::new(),
    };
    if owner == ALICE {
        tron_types::sign_transaction(&mut tx, &ALICE_PRIV).expect("sign");
    }
    tx
}

/// Derive a deterministic (private_key, 21-byte address) pair (mirrors the
/// helper in `vm_integration.rs`) so the second sender can actually sign — the
/// per-tx permission check is unconditional, unsigned txs are rejected.
fn derive_keypair(seed: u8) -> ([u8; 32], [u8; 21]) {
    use tron_crypto::signature::RecoverableSignature;
    let mut priv_key = [0u8; 32];
    priv_key[0] = 0x10;
    priv_key[31] = seed;
    let dummy = [0x42u8; 32];
    let sig = RecoverableSignature::sign_prehash(&priv_key, &dummy).expect("sign");
    let pubkey = sig.recover_uncompressed_pubkey(&dummy).expect("recover");
    let h = tron_crypto::hash::keccak256(&pubkey[1..]);
    let mut addr = [0u8; 21];
    addr[0] = 0x41;
    addr[1..].copy_from_slice(&h[12..]);
    (priv_key, addr)
}

/// A TransferContract tx signed with an arbitrary key (for senders other than
/// ALICE, whose key is the only one `transfer_tx` knows).
fn signed_transfer_tx(priv_key: &[u8; 32], owner: [u8; 21], to: [u8; 21], amount: i64) -> Transaction {
    let mut tx = transfer_tx(owner, to, amount); // unsigned for non-ALICE owners
    tx.signature.clear();
    tron_types::sign_transaction(&mut tx, priv_key).expect("sign");
    tx
}

/// A dyn_props key
/// that is BOTH written (`+=`) AND read-and-branched within tx execution must NOT
/// be delta-ized — the delta scheme would feed a later tx `base + own_delta`
/// instead of `base + Σ lower deltas`, diverging from serial with no read-set
/// entry to catch it. `TOTAL_NET_WEIGHT` is exactly that: a FreezeBalanceV2 bumps
/// it, and a same-block bandwidth-charged transfer reads it (as a `==0` gate +
/// divisor in `calculate_global_net_limit`) to decide frozen-quota vs free/fee.
///
/// Block: [ FreezeBalanceV2(ALICE, BANDWIDTH), Transfer(BOB→d1) ] on a fresh
/// chain (TOTAL_NET_WEIGHT base 0). With the weight wrongly treated as a delta,
/// BOB's parallel transfer reads weight 0 → net_limit 0 → free/fee path, while
/// serial reads ALICE's freeze (weight > 0) → frozen-quota path → different BOB
/// account proto + different fee accumulators. Must be byte-identical.
#[test]
fn parallel_many_freezes_one_block_weight_matches_serial() {
    // The live-divergent counter is TOTAL_NET_WEIGHT (+ ENERGY/TRON_POWER).
    // It is a CONFLICT key under Block-STM (read-for-decisions, not
    // delta-ized): MANY freeze txs in one block each read the running
    // weight and write weight+own_delta. If value-based validation fails
    // to re-execute a later freeze against an earlier freeze's committed
    // write, a delta is lost → the final weight is base+Σ MINUS the
    // dropped deltas — exactly "ours TOTAL_NET_WEIGHT below java",
    // permanently (it's an accumulator). Interleave bandwidth-reading
    // transfers so the scheduler sees the full read/write web.
    use tron_executor::{execute_block_with_config, ExecConfig};

    const FREEZERS: u8 = 8;
    let freezers: Vec<([u8;32],[u8;21])> = (0..FREEZERS).map(|i| derive_keypair(0xA0 + i)).collect();
    let (charlie_priv, charlie) = derive_keypair(0xB7);
    fn rcpt() -> [u8;21] { let mut a=[0u8;21]; a[0]=0x41; a[20]=0xe1; a }

    let setup = |b: &StateBundle| {
        b.dyn_props.save_unfreeze_delay_days(14);
        for (_, f) in &freezers { put_account(&b.accounts, *f, 10_000_000_000_000); }
        put_account(&b.accounts, rcpt(), 1);
        b.accounts.put(&addr(charlie), &Account {
            address: charlie.to_vec(), balance: 1_000_000_000, r#type: AccountType::Normal as i32,
            frozen_v2: vec![tron_proto::account::FreezeV2 { r#type: 0, amount: 1_000_000_000 }],
            ..Default::default()
        }).unwrap();
    };
    // Sign a FreezeBalanceV2 with an arbitrary key (freeze_v2_bw_tx only
    // signs for ALICE).
    let signed_freeze = |pk: &[u8;32], owner: [u8;21], amount: i64| -> Transaction {
        use prost::Message as _;
        let c = tron_proto::FreezeBalanceV2Contract { owner_address: owner.to_vec(), frozen_balance: amount, resource: 0 };
        let mut tx = Transaction {
            raw_data: Some(tron_proto::transaction::Raw {
                ref_block_bytes: vec![0,1], ref_block_num: 0, ref_block_hash: vec![0u8;8],
                expiration: 1_700_000_000_000 + 86_400_000, auths: Vec::new(), data: Vec::new(),
                contract: vec![tron_proto::transaction::Contract {
                    r#type: ContractType::FreezeBalanceV2Contract as i32,
                    parameter: Some(prost_types::Any {
                        type_url: "type.googleapis.com/protocol.FreezeBalanceV2Contract".into(),
                        value: c.encode_to_vec(),
                    }),
                    provider: Vec::new(), contract_name: Vec::new(), permission_id: 0,
                }],
                scripts: Vec::new(), timestamp: 1_700_000_000_000, fee_limit: 0,
            }),
            signature: Vec::new(), ret: Vec::new(),
            unparsed_field10: None,
            pq_auth_sig: Vec::new(),
        };
        tron_types::sign_transaction(&mut tx, pk).expect("sign");
        tx
    };
    // One block: 8 distinct freezers each freeze a DIFFERENT amount (so a
    // dropped delta is detectable), plus a weight-reading transfer.
    let txs = || {
        let mut v: Vec<Transaction> = freezers.iter().enumerate()
            .map(|(i,(pk,f))| signed_freeze(pk, *f, 1_000_000_000 * (i as i64 + 1)))
            .collect();
        v.push(signed_transfer_tx(&charlie_priv, charlie, rcpt(), 1));
        v
    };

    let serial_cfg = ExecConfig { parallel_exec: false, ..ExecConfig::unsigned() };
    let par_cfg = ExecConfig { parallel_exec: true, ..ExecConfig::unsigned() };
    let s = StateBundle::fresh(); setup(&s);
    let rs = execute_block_with_config(&s.backends(), &build_block(1,[0u8;32],txs()), None, &serial_cfg).expect("serial");
    let p_ = StateBundle::fresh(); setup(&p_);
    let rp = execute_block_with_config(&p_.backends(), &build_block(1,[0u8;32],txs()), None, &par_cfg).expect("parallel");

    let so: Vec<_> = rs.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    let po: Vec<_> = rp.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    assert!(so.iter().all(|o| o=="Success"), "setup wrong: {so:?}");
    assert_eq!(so, po, "tx outcomes diverged");
    let wt_s = s.dyn_props.get_long(tron_chainbase::dynamic_properties_keys::TOTAL_NET_WEIGHT).unwrap_or(0);
    let wt_p = p_.dyn_props.get_long(tron_chainbase::dynamic_properties_keys::TOTAL_NET_WEIGHT).unwrap_or(0);
    // Σ of frozen/TRX_PRECISION: amounts 1e9..8e9 → weight deltas 1000..8000 = 36000.
    assert!(wt_s > 0, "weight moved");
    assert_eq!(wt_s, wt_p, "TOTAL_NET_WEIGHT lost a delta under parallel (serial={wt_s} parallel={wt_p})");
    assert_eq!(dump_state(&s), dump_state(&p_), "many-freeze block diverged from serial");
}

/// Several `UnDelegateResource` transactions of the same owner and receiver in one block, each of a third of
/// what was delegated; the last one deletes the row. Each reads and writes the row and both accounts. If one
/// is not executed again after an earlier one has written them, its third is lost, and the owner's
/// `delegated_frozen_v2_balance_for_energy` does not come to 0. Parallel must equal serial.
///
/// If only the first third was delegated, the second transaction finds no row, and a block with a transaction
/// that cannot be executed is refused whole: no row is changed, in parallel or not.
#[test]
fn parallel_conflicting_undelegate_matches_serial() {
    use prost::Message as _;
    use tron_executor::{execute_block_with_config, ExecConfig};

    const DELEG: i64 = 9_000_000_000;
    let (owner_priv, owner) = derive_keypair(0xD1);
    let (_recv_priv, receiver) = derive_keypair(0xD2);

    let setup = |b: &StateBundle, delegated: i64| {
        b.dyn_props.save_unfreeze_delay_days(14);
        b.dyn_props.put_long(
            tron_chainbase::dynamic_properties_keys::ALLOW_DELEGATE_RESOURCE,
            1,
        );
        // Non-zero weights so undelegate's usage-transfer math has a divisor.
        b.dyn_props.save_total_energy_weight(1_000_000);
        b.dyn_props.save_total_energy_current_limit(90_000_000_000);
        // Owner holds the delegated-OUT side (no held frozen_v2 yet).
        let owner_res = tron_proto::account::AccountResource {
            delegated_frozen_v2_balance_for_energy: delegated,
            ..Default::default()
        };
        b.accounts
            .put(
                &addr(owner),
                &Account {
                    address: owner.to_vec(),
                    balance: 1_000_000_000,
                    r#type: AccountType::Normal as i32,
                    account_resource: Some(owner_res),
                    ..Default::default()
                },
            )
            .unwrap();
        // Receiver holds the acquired side.
        let recv_res = tron_proto::account::AccountResource {
            acquired_delegated_frozen_v2_balance_for_energy: delegated,
            ..Default::default()
        };
        b.accounts
            .put(
                &addr(receiver),
                &Account {
                    address: receiver.to_vec(),
                    balance: 1,
                    r#type: AccountType::Normal as i32,
                    account_resource: Some(recv_res),
                    ..Default::default()
                },
            )
            .unwrap();
        // The single (owner → receiver) unlocked delegation record.
        let key = DelegatedResourceStore::v2_unlocked_key(&addr(owner), &addr(receiver));
        b.delegated_resources
            .put_raw(
                &key,
                &tron_proto::DelegatedResource {
                    from: owner.to_vec(),
                    to: receiver.to_vec(),
                    frozen_balance_for_bandwidth: 0,
                    frozen_balance_for_energy: delegated,
                    expire_time_for_bandwidth: 0,
                    expire_time_for_energy: 0,
                },
            )
            .unwrap();
    };

    // Each its own transaction: a block that has one twice is refused.
    let undelegate = |nth: i64| -> Transaction {
        let c = tron_proto::UnDelegateResourceContract {
            owner_address: owner.to_vec(),
            receiver_address: receiver.to_vec(),
            resource: 1, // ENERGY
            balance: DELEG,
        };
        let mut tx = Transaction {
            raw_data: Some(TxRaw {
                ref_block_bytes: vec![0, 1],
                ref_block_num: 0,
                ref_block_hash: vec![0u8; 8],
                expiration: 1_700_000_000_000 + 86_400_000,
                auths: Vec::new(),
                data: Vec::new(),
                contract: vec![TxContract {
                    r#type: ContractType::UnDelegateResourceContract as i32,
                    parameter: Some(Any {
                        type_url: "type.googleapis.com/protocol.UnDelegateResourceContract".into(),
                        value: c.encode_to_vec(),
                    }),
                    provider: Vec::new(),
                    contract_name: Vec::new(),
                    permission_id: 0,
                }],
                scripts: Vec::new(),
                timestamp: 1_700_000_000_000 + nth,
                fee_limit: 0,
            }),
            signature: Vec::new(),
            ret: Vec::new(),
            unparsed_field10: None,
            pq_auth_sig: Vec::new(),
        };
        tron_types::sign_transaction(&mut tx, &owner_priv).expect("sign");
        tx
    };
    let txs = || vec![undelegate(1), undelegate(2), undelegate(3)];

    let serial_cfg = ExecConfig { parallel_exec: false, ..ExecConfig::unsigned() };
    let par_cfg = ExecConfig { parallel_exec: true, ..ExecConfig::unsigned() };
    let s = StateBundle::fresh();
    setup(&s, 3 * DELEG);
    let rs = execute_block_with_config(&s.backends(), &build_block(1, [0u8; 32], txs()), None, &serial_cfg)
        .expect("serial");
    let p_ = StateBundle::fresh();
    setup(&p_, 3 * DELEG);
    let rp = execute_block_with_config(&p_.backends(), &build_block(1, [0u8; 32], txs()), None, &par_cfg)
        .expect("parallel");

    let so: Vec<_> = rs.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    let po: Vec<_> = rp.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    let s_succ = so.iter().filter(|o| o.as_str() == "Success").count();
    assert_eq!(s_succ, 3, "{so:?}");
    assert_eq!(so, po, "undelegate outcomes diverged serial vs parallel: {so:?} vs {po:?}");

    let owner_acc = p_.accounts.get(&addr(owner)).unwrap().unwrap();
    let deleg_en = owner_acc
        .account_resource
        .as_ref()
        .map(|r| r.delegated_frozen_v2_balance_for_energy)
        .unwrap_or(0);
    assert_eq!(deleg_en, 0, "of what was delegated");
    assert_eq!(dump_state(&s), dump_state(&p_), "conflicting-undelegate block diverged from serial");

    let refused = [&serial_cfg, &par_cfg].map(|cfg| {
        let node = StateBundle::fresh();
        setup(&node, DELEG);
        let before = dump_state(&node);
        let told = execute_block_with_config(&node.backends(), &build_block(1, [0u8; 32], txs()), None, cfg);
        assert!(dump_state(&node) == before, "parallel {}: a refused block has left something", cfg.parallel_exec);
        told.expect_err("the second one has nothing to give back").to_string()
    });
    assert_eq!(refused[0], refused[1], "refused for another reason");
    let one = StateBundle::fresh();
    setup(&one, DELEG);
    let alone = execute_block_with_config(&one.backends(), &build_block(1, [0u8; 32], vec![undelegate(1)]), None, &serial_cfg);
    assert_eq!(format!("{:?}", alone.expect("the first one alone").tx_results[0].outcome), "Success");
}

/// Energy-rental fan-out: ONE owner
/// delegates energy to MANY receivers in a single block. Every delegate
/// read-modify-writes the SAME owner account (`frozen_v2[ENERGY] -= b`,
/// `delegated_frozen_v2_balance_for_energy += b`), so all N txs conflict on the
/// owner account. If Block-STM loses any owner write (or applies one twice),
/// the owner's held/delegated split diverges from serial.
/// Parallel MUST equal serial across the full state.
#[test]
fn parallel_many_delegates_same_owner_matches_serial() {
    use prost::Message as _;
    use tron_executor::{execute_block_with_config, ExecConfig};

    const N: i64 = 8;
    const EACH: i64 = 1_000_000_000;
    let (owner_priv, owner) = derive_keypair(0xC1);
    let receivers: Vec<[u8; 21]> = (0..N as u8).map(|i| derive_keypair(0xE0 + i).1).collect();

    let setup = |b: &StateBundle| {
        b.dyn_props.save_unfreeze_delay_days(14);
        b.dyn_props.put_long(
            tron_chainbase::dynamic_properties_keys::ALLOW_DELEGATE_RESOURCE,
            1,
        );
        b.dyn_props.save_total_energy_weight(1_000_000);
        b.dyn_props.save_total_energy_current_limit(90_000_000_000);
        // Owner holds exactly N*EACH energy frozen-V2 to delegate out.
        b.accounts
            .put(
                &addr(owner),
                &Account {
                    address: owner.to_vec(),
                    balance: 1_000_000_000,
                    r#type: AccountType::Normal as i32,
                    frozen_v2: vec![tron_proto::account::FreezeV2 {
                        r#type: 1, // ENERGY
                        amount: N * EACH,
                    }],
                    ..Default::default()
                },
            )
            .unwrap();
        for r in &receivers {
            put_account(&b.accounts, *r, 1);
        }
    };

    let delegate = |to: [u8; 21], amount: i64| -> Transaction {
        let c = tron_proto::DelegateResourceContract {
            owner_address: owner.to_vec(),
            receiver_address: to.to_vec(),
            resource: 1, // ENERGY
            balance: amount,
            lock: false,
            lock_period: 0,
        };
        let mut tx = Transaction {
            raw_data: Some(TxRaw {
                ref_block_bytes: vec![0, 1],
                ref_block_num: 0,
                ref_block_hash: vec![0u8; 8],
                expiration: 1_700_000_000_000 + 86_400_000,
                auths: Vec::new(),
                data: Vec::new(),
                contract: vec![TxContract {
                    r#type: ContractType::DelegateResourceContract as i32,
                    parameter: Some(Any {
                        type_url: "type.googleapis.com/protocol.DelegateResourceContract".into(),
                        value: c.encode_to_vec(),
                    }),
                    provider: Vec::new(),
                    contract_name: Vec::new(),
                    permission_id: 0,
                }],
                scripts: Vec::new(),
                timestamp: 1_700_000_000_000,
                fee_limit: 0,
            }),
            signature: Vec::new(),
            ret: Vec::new(),
            unparsed_field10: None,
            pq_auth_sig: Vec::new(),
        };
        tron_types::sign_transaction(&mut tx, &owner_priv).expect("sign");
        tx
    };
    let txs = || receivers.iter().map(|r| delegate(*r, EACH)).collect::<Vec<_>>();

    let serial_cfg = ExecConfig { parallel_exec: false, ..ExecConfig::unsigned() };
    let par_cfg = ExecConfig { parallel_exec: true, ..ExecConfig::unsigned() };
    let s = StateBundle::fresh();
    setup(&s);
    let rs = execute_block_with_config(&s.backends(), &build_block(1, [0u8; 32], txs()), None, &serial_cfg)
        .expect("serial");
    let p_ = StateBundle::fresh();
    setup(&p_);
    let rp = execute_block_with_config(&p_.backends(), &build_block(1, [0u8; 32], txs()), None, &par_cfg)
        .expect("parallel");

    let so: Vec<_> = rs.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    let po: Vec<_> = rp.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    assert!(so.iter().all(|o| o.as_str() == "Success"), "serial setup wrong: {so:?}");
    assert_eq!(so, po, "delegate outcomes diverged serial vs parallel");

    // After N delegates of EACH, owner must hold 0 frozen + N*EACH delegated.
    let oa = p_.accounts.get(&addr(owner)).unwrap().unwrap();
    let held: i64 = oa.frozen_v2.iter().filter(|f| f.r#type == 1).map(|f| f.amount).sum();
    let deleg = oa.account_resource.as_ref().map(|r| r.delegated_frozen_v2_balance_for_energy).unwrap_or(0);
    assert_eq!(held, 0, "parallel: owner held energy should be 0, got {held}");
    assert_eq!(deleg, N * EACH, "parallel: owner delegated energy should be {}, got {deleg}", N * EACH);
    assert_eq!(dump_state(&s), dump_state(&p_), "many-delegate block diverged from serial");
}

/// Energy-rental churn: ONE owner, in a single
/// block, delegates EACH energy to receiver R_i and then undelegates it back —
/// for many receivers, interleaved. Every tx RMWs the same owner account and
/// each undelegate depends on (and must re-validate against) its delegate's
/// committed write to the per-(owner,R_i) record. This is the densest
/// owner-account conflict web. Parallel
/// MUST end byte-identical to serial, with no negative delegated balance.
#[test]
fn parallel_delegate_undelegate_churn_matches_serial() {
    use prost::Message as _;
    use tron_executor::{execute_block_with_config, ExecConfig};

    const N: usize = 12;
    const EACH: i64 = 1_000_000_000;
    let (owner_priv, owner) = derive_keypair(0xF1);
    let receivers: Vec<[u8; 21]> = (0..N as u8).map(|i| derive_keypair(0x30 + i).1).collect();

    let setup = |b: &StateBundle| {
        b.dyn_props.save_unfreeze_delay_days(14);
        b.dyn_props.put_long(
            tron_chainbase::dynamic_properties_keys::ALLOW_DELEGATE_RESOURCE,
            1,
        );
        b.dyn_props.save_total_energy_weight(1_000_000);
        b.dyn_props.save_total_energy_current_limit(90_000_000_000);
        b.accounts
            .put(
                &addr(owner),
                &Account {
                    address: owner.to_vec(),
                    balance: 1_000_000_000,
                    r#type: AccountType::Normal as i32,
                    frozen_v2: vec![tron_proto::account::FreezeV2 {
                        r#type: 1,
                        amount: (N as i64) * EACH,
                    }],
                    ..Default::default()
                },
            )
            .unwrap();
        for r in &receivers {
            put_account(&b.accounts, *r, 1);
        }
    };

    let deleg_tx = |to: [u8; 21], undelegate: bool| -> Transaction {
        let (ty, type_url, value) = if undelegate {
            let c = tron_proto::UnDelegateResourceContract {
                owner_address: owner.to_vec(),
                receiver_address: to.to_vec(),
                resource: 1,
                balance: EACH,
            };
            (
                ContractType::UnDelegateResourceContract as i32,
                "type.googleapis.com/protocol.UnDelegateResourceContract",
                c.encode_to_vec(),
            )
        } else {
            let c = tron_proto::DelegateResourceContract {
                owner_address: owner.to_vec(),
                receiver_address: to.to_vec(),
                resource: 1,
                balance: EACH,
                lock: false,
                lock_period: 0,
            };
            (
                ContractType::DelegateResourceContract as i32,
                "type.googleapis.com/protocol.DelegateResourceContract",
                c.encode_to_vec(),
            )
        };
        let mut tx = Transaction {
            raw_data: Some(TxRaw {
                ref_block_bytes: vec![0, 1],
                ref_block_num: 0,
                ref_block_hash: vec![0u8; 8],
                expiration: 1_700_000_000_000 + 86_400_000,
                auths: Vec::new(),
                data: Vec::new(),
                contract: vec![TxContract {
                    r#type: ty,
                    parameter: Some(Any { type_url: type_url.into(), value }),
                    provider: Vec::new(),
                    contract_name: Vec::new(),
                    permission_id: 0,
                }],
                scripts: Vec::new(),
                timestamp: 1_700_000_000_000,
                fee_limit: 0,
            }),
            signature: Vec::new(),
            ret: Vec::new(),
            unparsed_field10: None,
            pq_auth_sig: Vec::new(),
        };
        tron_types::sign_transaction(&mut tx, &owner_priv).expect("sign");
        tx
    };
    // delegate R0, undelegate R0, delegate R1, undelegate R1, ...
    let txs = || {
        let mut v = Vec::new();
        for r in &receivers {
            v.push(deleg_tx(*r, false));
            v.push(deleg_tx(*r, true));
        }
        v
    };

    let serial_cfg = ExecConfig { parallel_exec: false, ..ExecConfig::unsigned() };
    let par_cfg = ExecConfig { parallel_exec: true, ..ExecConfig::unsigned() };
    let s = StateBundle::fresh();
    setup(&s);
    let rs = execute_block_with_config(&s.backends(), &build_block(1, [0u8; 32], txs()), None, &serial_cfg)
        .expect("serial");
    let p_ = StateBundle::fresh();
    setup(&p_);
    let rp = execute_block_with_config(&p_.backends(), &build_block(1, [0u8; 32], txs()), None, &par_cfg)
        .expect("parallel");

    let so: Vec<_> = rs.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    let po: Vec<_> = rp.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    assert_eq!(so, po, "delegate/undelegate churn outcomes diverged: {so:?} vs {po:?}");

    let oa = p_.accounts.get(&addr(owner)).unwrap().unwrap();
    let deleg = oa.account_resource.as_ref().map(|r| r.delegated_frozen_v2_balance_for_energy).unwrap_or(0);
    assert!(deleg >= 0, "parallel: delegated energy NEGATIVE: {deleg}");
    assert_eq!(dump_state(&s), dump_state(&p_), "delegate/undelegate churn diverged from serial");
}

/// One sender makes N transfers to N receivers
/// in one block — each tx RMWs the sender's balance + bandwidth window, a dense
/// dependency chain on a single account, as in every
/// block with multiple txs from the same signer (exchanges, contracts).
#[test]
fn parallel_same_sender_many_transfers_matches_serial() {
    use tron_executor::{execute_block_with_config, ExecConfig};
    const N: usize = 12;
    let (sender_priv, sender) = derive_keypair(0x5A);
    let receivers: Vec<[u8; 21]> = (0..N as u8).map(|i| derive_keypair(0x60 + i).1).collect();
    let setup = |b: &StateBundle| {
        put_account(&b.accounts, sender, 100_000_000_000);
        for r in &receivers {
            put_account(&b.accounts, *r, 1);
        }
    };
    let txs = || {
        receivers
            .iter()
            .map(|r| signed_transfer_tx(&sender_priv, sender, *r, 1_000_000))
            .collect::<Vec<_>>()
    };
    let serial_cfg = ExecConfig { parallel_exec: false, ..ExecConfig::unsigned() };
    let par_cfg = ExecConfig { parallel_exec: true, ..ExecConfig::unsigned() };
    let s = StateBundle::fresh();
    setup(&s);
    let _ = execute_block_with_config(&s.backends(), &build_block(1, [0u8; 32], txs()), None, &serial_cfg).expect("serial");
    let p_ = StateBundle::fresh();
    setup(&p_);
    let _ = execute_block_with_config(&p_.backends(), &build_block(1, [0u8; 32], txs()), None, &par_cfg).expect("parallel");
    let ss = s.accounts.get(&addr(sender)).unwrap().unwrap();
    let sp = p_.accounts.get(&addr(sender)).unwrap().unwrap();
    assert_eq!(ss.balance, sp.balance, "sender balance: serial={} parallel={}", ss.balance, sp.balance);
    assert_eq!(ss.free_net_usage, sp.free_net_usage, "sender free_net_usage: serial={} parallel={}", ss.free_net_usage, sp.free_net_usage);
    assert_eq!(dump_state(&s), dump_state(&p_), "same-sender transfers diverged from serial");
}

#[test]
fn parallel_weight_dependent_block_is_byte_identical_to_serial() {
    use tron_executor::{execute_block_with_config, ExecConfig};

    let (charlie_priv, charlie) = derive_keypair(0x77);
    let d1 = {
        let mut a = [0u8; 21];
        a[0] = 0x41;
        a[20] = 0xe1;
        a
    };
    // CHARLIE holds frozen-V2 bandwidth so its transfer takes the account-net
    // path (which reads TOTAL_NET_WEIGHT). Set directly so setup itself doesn't
    // bump the weight — base stays 0 until ALICE's in-block freeze.
    let setup = |b: &StateBundle| {
        // Enable the V2-staking fork so FreezeBalanceV2 validates (else tx0
        // fails, no weight is written, and there's nothing to diverge on).
        b.dyn_props.save_unfreeze_delay_days(14);
        put_account(&b.accounts, ALICE, 10_000_000_000_000);
        put_account(&b.accounts, d1, 1); // pre-exists ⇒ plain transfer, not account-creation
        b.accounts
            .put(
                &addr(charlie),
                &Account {
                    address: charlie.to_vec(),
                    balance: 1_000_000_000,
                    r#type: AccountType::Normal as i32,
                    frozen_v2: vec![tron_proto::account::FreezeV2 {
                        r#type: 0, // BANDWIDTH
                        amount: 1_000_000_000,
                    }],
                    ..Default::default()
                },
            )
            .unwrap();
    };
    let txs = || {
        vec![
            freeze_v2_bw_tx(ALICE, 1_000_000_000_000), // writes TOTAL_NET_WEIGHT
            signed_transfer_tx(&charlie_priv, charlie, d1, 1), // reads TOTAL_NET_WEIGHT
        ]
    };

    let serial_cfg = ExecConfig { parallel_exec: false, ..ExecConfig::unsigned() };
    let par_cfg = ExecConfig {
        parallel_exec: true,
        ..ExecConfig::unsigned()
    };

    let s = StateBundle::fresh();
    setup(&s);
    let rs = execute_block_with_config(&s.backends(), &build_block(1, [0u8; 32], txs()), None, &serial_cfg)
        .expect("serial");

    let p = StateBundle::fresh();
    setup(&p);
    let rp = execute_block_with_config(&p.backends(), &build_block(1, [0u8; 32], txs()), None, &par_cfg)
        .expect("parallel");

    // Both txs must succeed (a rejected freeze/transfer would make the divergence
    // vacuous — see the keypair/fork-flag setup above).
    let so: Vec<_> = rs.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    assert_eq!(so, vec!["Success", "Success"], "setup wrong: a tx was rejected");
    let po: Vec<_> = rp.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    assert_eq!(so, po, "tx outcomes diverged");

    // The decisive check: CHARLIE's transfer must take the SAME bandwidth path in
    // both (account-net, having seen ALICE's in-block freeze raise the weight).
    // If the weight were delta-ized, parallel would read weight 0 → free-net.
    assert_eq!(
        dump_state(&s),
        dump_state(&p),
        "parallel diverged from serial on a weight-dependent (freeze + bandwidth) block"
    );
}

#[test]
fn parallel_execution_is_byte_identical_to_serial() {
    use tron_executor::{execute_block_with_config, ExecConfig};

    fn rcpt(n: u8) -> [u8; 21] {
        let mut a = [0u8; 21];
        a[0] = 0x41;
        a[20] = n;
        a
    }
    let (d1, d2, d3, d4) = (rcpt(0xd1), rcpt(0xd2), rcpt(0xd3), rcpt(0xd4));
    let ((bob_key, bob), (carrol_key, carrol)) = (derive_keypair(0xb0), derive_keypair(0xca));

    let fund = |b: &StateBundle| {
        put_account(&b.accounts, ALICE, 1_000_000_000);
        put_account(&b.accounts, bob, 1_000_000_000);
        put_account(&b.accounts, carrol, 1_000_000_000);
    };
    // Independent (different senders) + conflicting (same sender) + shared
    // recipient (d1 credited by two txs) — exercises the re-execution path.
    let txs = || {
        vec![
            transfer_tx(ALICE, d1, 100),
            signed_transfer_tx(&bob_key, bob, d2, 200),
            signed_transfer_tx(&carrol_key, carrol, d3, 300),
            transfer_tx(ALICE, d4, 50), // conflicts with ALICE's first tx
            signed_transfer_tx(&bob_key, bob, d1, 20), // conflicts with bob's first tx + shares d1
        ]
    };

    let serial_cfg = ExecConfig { parallel_exec: false, ..ExecConfig::unsigned() };
    let par_cfg = ExecConfig {
        parallel_exec: true,
        ..ExecConfig::unsigned()
    };

    let s = StateBundle::fresh();
    fund(&s);
    let rs = execute_block_with_config(&s.backends(), &build_block(1, [0u8; 32], txs()), None, &serial_cfg)
        .expect("serial");

    let p = StateBundle::fresh();
    fund(&p);
    let rp = execute_block_with_config(&p.backends(), &build_block(1, [0u8; 32], txs()), None, &par_cfg)
        .expect("parallel");

    // Every store, byte-for-byte.
    assert_eq!(dump_state(&s), dump_state(&p), "parallel state diverged from serial");
    // Per-tx outcomes identical and in order.
    let so: Vec<_> = rs.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    let po: Vec<_> = rp.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    assert_eq!(so, po, "tx outcomes diverged");
    // Block ids identical (tx_trie + header).
    assert_eq!(rs.block_id, rp.block_id);
}

#[test]
fn parallel_free_net_chain_is_byte_identical_to_serial() {
    // Every funded account with no frozen bandwidth pays its transfer from the
    // daily FREE quota, which read-modify-writes the chain-global
    // `PUBLIC_NET_USAGE` via a windowed-average `increase()`. Serial threads that
    // single counter through all N txs — an N-deep dependency chain that is the
    // dominant Block-STM tax on real mainnet blocks. The parallel path excludes
    // it from the MVCC chain (a deferred-sequential key) and replays the exact
    // fold at commit. With N DISTINCT senders → distinct recipients, the only
    // write all txs share is `PUBLIC_NET_USAGE`, so a byte-identical result
    // proves the deferred fold reproduces the serial windowed-average chain
    // exactly (ceil/floor rounding and all). A wrong fold (bad order / off-by-one
    // / missed decay) diverges here.
    use tron_executor::{execute_block_with_config, ExecConfig};

    fn rcpt(n: u8) -> [u8; 21] {
        let mut a = [0u8; 21];
        a[0] = 0x41;
        a[1] = 0xb0;
        a[20] = n;
        a
    }

    const N: u8 = 16;
    // Distinct, validly-signed senders (signatures are required even under
    // `ExecConfig::unsigned()`, which only skips tx-trie verification).
    let keypairs: Vec<([u8; 32], [u8; 21])> = (0..N).map(|i| derive_keypair(0x50 + i)).collect();
    let fund = |b: &StateBundle| {
        for (_, sender) in &keypairs {
            put_account(&b.accounts, *sender, 1_000_000_000);
        }
        for i in 0..N {
            put_account(&b.accounts, rcpt(i), 1); // pre-exists ⇒ plain transfer
        }
    };
    let txs = || {
        keypairs
            .iter()
            .enumerate()
            .map(|(i, (priv_key, sender))| signed_transfer_tx(priv_key, *sender, rcpt(i as u8), 100))
            .collect::<Vec<_>>()
    };

    let serial_cfg = ExecConfig { parallel_exec: false, ..ExecConfig::unsigned() };
    let par_cfg = ExecConfig {
        parallel_exec: true,
        ..ExecConfig::unsigned()
    };

    let s = StateBundle::fresh();
    fund(&s);
    let rs = execute_block_with_config(&s.backends(), &build_block(1, [0u8; 32], txs()), None, &serial_cfg)
        .expect("serial");

    let p = StateBundle::fresh();
    fund(&p);
    let rp = execute_block_with_config(&p.backends(), &build_block(1, [0u8; 32], txs()), None, &par_cfg)
        .expect("parallel");

    // All txs must have actually spent free net (else the test is vacuous).
    let so: Vec<_> = rs.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    assert!(so.iter().all(|o| o == "Success"), "setup wrong, a tx was rejected: {so:?}");
    let po: Vec<_> = rp.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    assert_eq!(so, po, "tx outcomes diverged");

    // Non-vacuous: the free-net path was exercised and the counter moved.
    let su = s.dyn_props.public_net_usage();
    assert!(su > 0, "free-net path not exercised — PUBLIC_NET_USAGE stayed 0");
    assert_eq!(
        su,
        p.dyn_props.public_net_usage(),
        "deferred PUBLIC_NET fold != serial windowed-average chain"
    );

    // Every store, byte-for-byte (PUBLIC_NET_USAGE + PUBLIC_NET_TIME included).
    assert_eq!(
        dump_state(&s),
        dump_state(&p),
        "parallel diverged from serial on a free-net (PUBLIC_NET_USAGE chain) block"
    );
    assert_eq!(rs.block_id, rp.block_id);
}

// ---------------------------------------------------------------------------
// State-delta capture (ExecConfig::capture_state_deltas)
// ---------------------------------------------------------------------------

/// Capture is OFF by default — no allocation, report carries None.
#[test]
fn state_deltas_absent_by_default() {
    let state = StateBundle::fresh();
    put_account(&state.accounts, ALICE, 1_000_000);
    let block = build_block(1, [0u8; 32], vec![transfer_tx(ALICE, BOB, 100)]);
    let undo = tron_chainbase::BlockUndoStore::new(mem());
    let report = tron_executor::execute_block_with_undo_and_config(
        &state.backends(),
        &block,
        None,
        &undo,
        &tron_executor::ExecConfig::unsigned(),
        None,
    )
    .unwrap();
    assert!(report.state_deltas.is_none());
}

/// With capture on, the report carries one (store, key) entry per
/// committed write with exact pre/post images, sorted by (store, key),
/// and the SAME set on the plain-undo and checkpoint commit paths.
#[test]
fn state_deltas_capture_pre_and_post_images_on_both_commit_paths() {
    let cfg = tron_executor::ExecConfig {
        capture_state_deltas: true,
        ..tron_executor::ExecConfig::unsigned()
    };
    let run_plain = || {
        let state = StateBundle::fresh();
        put_account(&state.accounts, ALICE, 1_000_000);
        put_account(&state.accounts, BOB, 0);
        let block = build_block(1, [0u8; 32], vec![transfer_tx(ALICE, BOB, 250_000)]);
        let undo = tron_chainbase::BlockUndoStore::new(mem());
        tron_executor::execute_block_with_undo_and_config(
            &state.backends(),
            &block,
            None,
            &undo,
            &cfg,
            None,
        )
        .unwrap()
    };
    let run_checkpoint = || {
        let state = StateBundle::fresh();
        put_account(&state.accounts, ALICE, 1_000_000);
        put_account(&state.accounts, BOB, 0);
        let block = build_block(1, [0u8; 32], vec![transfer_tx(ALICE, BOB, 250_000)]);
        let undo = tron_chainbase::BlockUndoStore::new(mem());
        let cp_root = std::env::temp_dir().join(format!(
            "tron-delta-capture-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let cp = tron_chainbase::CheckPointV2::new(&cp_root);
        let out = tron_executor::execute_block_with_undo_checkpoint_and_config(
            &state.backends(),
            &block,
            None,
            &undo,
            &cp,
            &cfg,
            None,
        )
        .unwrap();
        // Don't leave the checkpoint staging dir behind under the system temp dir.
        drop(cp);
        let _ = std::fs::remove_dir_all(&cp_root);
        out
    };

    let plain = run_plain().state_deltas.expect("captured on plain path");
    let checkpointed = run_checkpoint()
        .state_deltas
        .expect("captured on checkpoint path");
    assert!(!plain.is_empty());
    assert_eq!(plain, checkpointed, "both commit paths capture the identical write-set");

    // Sorted by (store, key) — the deterministic-consumption contract.
    let keys: Vec<(u8, Vec<u8>)> =
        plain.iter().map(|d| (d.store as u8, d.key.clone())).collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(keys, sorted);

    // The account mutations carry exact pre/post images.
    use prost::Message as _;
    let balance_of = |bytes: &Option<Vec<u8>>| -> Option<i64> {
        bytes
            .as_ref()
            .and_then(|b| tron_proto::Account::decode(b.as_slice()).ok())
            .map(|a| a.balance)
    };
    let alice_delta = plain
        .iter()
        .find(|d| d.store == tron_chainbase::UndoStoreId::Accounts && d.key == ALICE.to_vec())
        .expect("alice account delta present");
    assert_eq!(balance_of(&alice_delta.before), Some(1_000_000));
    assert_eq!(balance_of(&alice_delta.after), Some(750_000));
    let bob_delta = plain
        .iter()
        .find(|d| d.store == tron_chainbase::UndoStoreId::Accounts && d.key == BOB.to_vec())
        .expect("bob account delta present");
    assert_eq!(balance_of(&bob_delta.after), Some(250_000));

    // Head-pointer writes are part of the write-set too (dyn props).
    assert!(plain.iter().any(|d| d.store == tron_chainbase::UndoStoreId::DynProps));
}

// =============================================================================
// Flat fees: multi-sign + memo (java-tron Manager.consumeMultiSignFee /
// consumeMemoFee) and the actuator fee in the result.
// =============================================================================

/// A tx with more than one signature pays MULTI_SIGN_FEE (1 TRX
/// default) from the owner's balance, burned — and the receipt carries
/// it for the stored TransactionInfo.fee aggregation.
#[test]
fn second_signature_charges_the_multi_sign_fee() {
    // A second keypair for the 2-of-2 owner permission.
    let dave_priv: [u8; 32] =
        hex!("9876543210987654321098765432109876543210987654321098765432109876");
    let dave: [u8; 21] = {
        use tron_crypto::signature::RecoverableSignature;
        let dummy = [0x42u8; 32];
        let sig = RecoverableSignature::sign_prehash(&dave_priv, &dummy).expect("sign");
        let pubkey = sig.recover_uncompressed_pubkey(&dummy).expect("recover");
        let h = tron_crypto::hash::keccak256(&pubkey[1..]);
        let mut a = [0u8; 21];
        a[0] = 0x41;
        a[1..].copy_from_slice(&h[12..]);
        a
    };

    let state = StateBundle::fresh();
    // Post-#49 mainnet era: the multi-sign fee is burned (pre-#49 blackhole-
    // account credit is covered by chainbase's dispose_fee_to_blackhole tests).
    state.dyn_props.put_long(b"ALLOW_BLACKHOLE_OPTIMIZATION", 1);
    // ALICE with a 2-of-2 owner permission (ALICE + DAVE) — the real
    // multi-sign shape; both signatures are required and the tx pays
    // the multi-sign fee for carrying more than one.
    state
        .accounts
        .put(
            &addr(ALICE),
            &Account {
                address: ALICE.to_vec(),
                balance: 10_000_000,
                r#type: AccountType::Normal as i32,
                owner_permission: Some(tron_proto::Permission {
                    r#type: 0,
                    id: 0,
                    permission_name: "owner".into(),
                    threshold: 2,
                    keys: vec![
                        tron_proto::Key { address: ALICE.to_vec(), weight: 1 },
                        tron_proto::Key { address: dave.to_vec(), weight: 1 },
                    ],
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .unwrap();
    put_account(&state.accounts, BOB, 0);

    let mut tx = transfer_tx(ALICE, BOB, 100); // transfer_tx signs with ALICE_PRIV
    tron_types::sign_transaction(&mut tx, &dave_priv).expect("dave co-signs");
    let block = build_block(1, [0u8; 32], vec![tx]);

    let report = execute_block(&state.backends(), &block, None).unwrap();
    let res = &report.tx_results[0];
    assert!(res.outcome.is_success(), "got {:?}", res.outcome);
    assert_eq!(res.receipt.multi_sign_fee, 1_000_000);
    assert_eq!(
        state.accounts.get(&addr(ALICE)).unwrap().unwrap().balance,
        10_000_000 - 100 - 1_000_000
    );
    assert_eq!(state.dyn_props.get_long(b"BURN_TRX_AMOUNT"), Some(1_000_000));
    // (Single-signature txs paying no multi-sign fee is implicit in
    // every other test here: their receipt.multi_sign_fee is 0.)
}

/// A non-empty memo (`raw_data.data`) pays MEMO_FEE once the SR
/// proposal sets it; with the property unset (0) the memo is free.
#[test]
fn memo_fee_charges_only_when_the_property_is_set() {
    let state = StateBundle::fresh();
    put_account(&state.accounts, ALICE, 10_000_000);
    put_account(&state.accounts, BOB, 0);

    // MEMO_FEE unset → free.
    let mut tx = transfer_tx(ALICE, BOB, 100);
    tx.raw_data.as_mut().unwrap().data = b"hello".to_vec();
    tron_types::sign_transaction(&mut tx, &ALICE_PRIV).expect("re-sign");
    tx.signature.drain(..tx.signature.len() - 1); // keep only the fresh signature
    let block = build_block(1, [0u8; 32], vec![tx.clone()]);
    let report = execute_block(&state.backends(), &block, None).unwrap();
    assert!(report.tx_results[0].outcome.is_success(), "got {:?}", report.tx_results[0].outcome);
    assert_eq!(report.tx_results[0].receipt.memo_fee, 0);
    assert_eq!(
        state.accounts.get(&addr(ALICE)).unwrap().unwrap().balance,
        10_000_000 - 100
    );

    // Proposal sets MEMO_FEE = 1 TRX → the next memo tx pays it.
    state.dyn_props.put_long(b"MEMO_FEE", 1_000_000);
    let mut tx2 = transfer_tx(ALICE, BOB, 100);
    tx2.raw_data.as_mut().unwrap().data = b"world".to_vec();
    tron_types::sign_transaction(&mut tx2, &ALICE_PRIV).expect("re-sign");
    tx2.signature.drain(..tx2.signature.len() - 1);
    let block2 = build_block(2, *report.block_id.as_bytes(), vec![tx2]);
    let report2 = execute_block(&state.backends(), &block2, Some(report.block_id)).unwrap();
    let res = &report2.tx_results[0];
    assert!(res.outcome.is_success(), "got {:?}", res.outcome);
    assert_eq!(res.receipt.memo_fee, 1_000_000);
    assert_eq!(
        state.accounts.get(&addr(ALICE)).unwrap().unwrap().balance,
        10_000_000 - 200 - 1_000_000
    );
}

/// The actuator-charged fee (here: createNewAccountFeeInSystemContract,
/// set by proposal) surfaces on `TxResult::actuator_fee` — java's
/// `ProgramResult.ret.fee` half of the TransactionInfo.fee sum.
#[test]
fn actuator_fee_is_reported_on_the_result() {
    let state = StateBundle::fresh();
    put_account(&state.accounts, ALICE, 10_000_000);
    // The in-system-contract creation fee (distinct from the bandwidth
    // processor's CREATE_ACCOUNT_FEE) — mainnet sets it to 1 TRX.
    state.dyn_props.put_long(b"CREATE_NEW_ACCOUNT_FEE_IN_SYSTEM_CONTRACT", 1_000_000);

    // CARROL doesn't exist → transfer pays the actuator-side creation
    // fee AND the bandwidth-side flat create fee.
    let block = build_block(1, [0u8; 32], vec![transfer_tx(ALICE, CARROL, 500)]);
    let report = execute_block(&state.backends(), &block, None).unwrap();
    let res = &report.tx_results[0];
    assert!(res.outcome.is_success(), "got {:?}", res.outcome);
    assert_eq!(res.actuator_fee, 1_000_000, "in-system-contract creation fee");
    assert_eq!(res.receipt.net_fee, 100_000, "bandwidth-side flat create-account fee");
    assert_eq!(
        state.accounts.get(&addr(ALICE)).unwrap().unwrap().balance,
        10_000_000 - 500 - 1_000_000 - 100_000
    );
}

#[test]
fn parallel_conflicting_create_account_burn_matches_serial() {
    // The LIVE-divergent shape: ONE hot sender does MANY transfers to
    // fresh accounts in the same block. Same sender on every tx → a
    // write-write conflict on its account row → Block-STM RE-EXECUTES
    // the conflicting txs. Each create-account tx also bumps the
    // delta-ized BURN_TRX_AMOUNT / TOTAL_CREATE_ACCOUNT_COST counters
    // (the create fee burn). If a re-executed tx's delta is counted
    // more than once, BURN_TRX over-counts vs serial — the live
    // "ours burns more" signal. This forces that path.
    use tron_executor::{execute_block_with_config, ExecConfig};

    fn fresh_rcpt(n: u16) -> [u8; 21] {
        let mut a = [0u8; 21];
        a[0] = 0x41;
        a[1] = 0xf0;
        a[18] = (n >> 8) as u8;
        a[19] = n as u8;
        a[20] = 0xcd;
        a
    }

    // ONE sender, no frozen bandwidth → each create-account charges the
    // flat fee (burned). 8 transfers to 8 fresh accounts in one block.
    let (priv_key, sender) = derive_keypair(0xC1);
    const N: u16 = 8;
    let fund = |b: &StateBundle| {
        put_account(&b.accounts, sender, 1_000_000_000);
        // Post-#49 mainnet era: create-account fees burn (the test asserts the
        // burn counter moved and matches between serial and parallel).
        b.dyn_props.put_long(b"ALLOW_BLACKHOLE_OPTIMIZATION", 1);
    };
    let txs = || {
        (0..N)
            .map(|i| signed_transfer_tx(&priv_key, sender, fresh_rcpt(i), 1000))
            .collect::<Vec<_>>()
    };

    let serial_cfg = ExecConfig { parallel_exec: false, ..ExecConfig::unsigned() };
    let par_cfg = ExecConfig { parallel_exec: true, ..ExecConfig::unsigned() };

    let s = StateBundle::fresh();
    fund(&s);
    let rs = execute_block_with_config(&s.backends(), &build_block(1, [0u8; 32], txs()), None, &serial_cfg).expect("serial");

    let p = StateBundle::fresh();
    fund(&p);
    let rp = execute_block_with_config(&p.backends(), &build_block(1, [0u8; 32], txs()), None, &par_cfg).expect("parallel");

    let so: Vec<_> = rs.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    let po: Vec<_> = rp.tx_results.iter().map(|r| format!("{:?}", r.outcome)).collect();
    assert_eq!(so, po, "tx outcomes diverged");
    assert!(so.iter().all(|o| o == "Success"), "setup wrong: {so:?}");

    let burn_s = s.dyn_props.get_long(tron_chainbase::dynamic_properties_keys::BURN_TRX_AMOUNT).unwrap_or(0);
    let burn_p = p.dyn_props.get_long(tron_chainbase::dynamic_properties_keys::BURN_TRX_AMOUNT).unwrap_or(0);
    let cac_s = s.dyn_props.get_long(tron_chainbase::dynamic_properties_keys::TOTAL_CREATE_ACCOUNT_COST).unwrap_or(0);
    let cac_p = p.dyn_props.get_long(tron_chainbase::dynamic_properties_keys::TOTAL_CREATE_ACCOUNT_COST).unwrap_or(0);
    assert!(burn_s > 0, "non-vacuous: burn moved");
    assert_eq!(burn_s, burn_p, "BURN_TRX_AMOUNT diverged under conflict re-execution (serial={burn_s} parallel={burn_p})");
    assert_eq!(cac_s, cac_p, "TOTAL_CREATE_ACCOUNT_COST diverged (serial={cac_s} parallel={cac_p})");
    assert_eq!(dump_state(&s), dump_state(&p), "conflicting create-account state diverged from serial");
}

#[test]
fn pipelined_parallel_create_account_chain_matches_classic_serial() {
    // The live-divergent path: transfers to NON-EXISTENT recipients
    // (account creation + create-account bandwidth/fee), executed with
    // parallel_exec + the apply pipeline + deferred fsync, vs classic
    // serial. Each created account, the create-account fee burn
    // (TOTAL_CREATE_ACCOUNT_COST, BURN_TRX), and the windowed bandwidth
    // must match serial byte-for-byte across blocks.
    use tron_chainbase::{BlockUndoStore, CheckPointV2, MemBackend};
    use tron_executor::{
        execute_block_with_undo_checkpoint_and_config, ApplyPipeline, ExecConfig,
    };

    fn fresh_rcpt(block: u8, n: u8) -> [u8; 21] {
        let mut a = [0u8; 21];
        a[0] = 0x41;
        a[1] = 0xe0 + block;
        a[19] = n;
        a[20] = 0xab;
        a
    }
    fn tmp_root(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "tron-pipe-ca-{tag}-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    const SENDERS: u8 = 6;
    const BLOCKS: u8 = 4;
    let keypairs: Vec<([u8; 32], [u8; 21])> =
        (0..SENDERS).map(|i| derive_keypair(0x90 + i)).collect();
    // Senders have NO frozen bandwidth → create-account falls to the
    // flat create-account fee path (burned from balance).
    let fund = |b: &StateBundle| {
        for (_, sender) in &keypairs {
            put_account(&b.accounts, *sender, 1_000_000_000);
        }
        // recipients deliberately NOT pre-created.
    };
    let block_txs = |k: u8| {
        keypairs
            .iter()
            .enumerate()
            .map(|(i, (priv_key, sender))| {
                signed_transfer_tx(priv_key, *sender, fresh_rcpt(k - 1, i as u8), 1000)
            })
            .collect::<Vec<_>>()
    };
    let chain = || {
        let mut blocks = Vec::new();
        let mut parent = [0u8; 32];
        for k in 1..=BLOCKS {
            let b = build_block(k as i64, parent, block_txs(k));
            parent = *tron_types::block_id_from_block(&b).unwrap().as_bytes();
            blocks.push(b);
        }
        blocks
    };

    let serial_cfg = ExecConfig { parallel_exec: false, ..ExecConfig::unsigned() };
    let s = StateBundle::fresh();
    fund(&s);
    let undo_s = BlockUndoStore::new(Arc::new(MemBackend::new()) as Arc<dyn KvBackend>);
    let root_s = tmp_root("serial");
    let cp_s = CheckPointV2::new(&root_s);
    let mut serial_outcomes = Vec::new();
    for b in chain() {
        let r = execute_block_with_undo_checkpoint_and_config(
            &s.backends(), &b, None, &undo_s, &cp_s, &serial_cfg, None,
        ).expect("serial apply");
        for t in &r.tx_results {
            serial_outcomes.push(format!("{:?}", t.outcome));
        }
    }

    let par_cfg = ExecConfig {
        parallel_exec: true,
        defer_store_fsync: true,
        ..ExecConfig::unsigned()
    };
    let p = StateBundle::fresh();
    fund(&p);
    let undo_p = BlockUndoStore::new(Arc::new(MemBackend::new()) as Arc<dyn KvBackend>);
    let root_p = tmp_root("pipelined");
    let cp_p = CheckPointV2::new(&root_p);
    let backends = p.backends();
    let mut pipeline = ApplyPipeline::new(&backends, undo_p, cp_p);
    let mut par_outcomes = Vec::new();
    for b in chain() {
        let r = pipeline.apply(&b, None, &par_cfg, None).expect("pipelined apply");
        for t in &r.tx_results {
            par_outcomes.push(format!("{:?}", t.outcome));
        }
    }
    pipeline.flush().expect("flush");

    assert!(
        serial_outcomes.iter().all(|o| o == "Success"),
        "setup wrong, a serial tx failed: {serial_outcomes:?}"
    );
    assert_eq!(serial_outcomes, par_outcomes, "tx outcomes diverged");
    assert_eq!(
        dump_state(&s),
        dump_state(&p),
        "pipelined+parallel create-account state diverged from classic serial"
    );

    let _ = std::fs::remove_dir_all(&root_s);
    let _ = std::fs::remove_dir_all(&root_p);
}

#[test]
fn pipelined_parallel_weight_chain_matches_classic_serial() {
    // Catch-up shape of the weight hazard: across MULTIPLE blocks through
    // the apply pipeline, a FreezeBalanceV2 (writes TOTAL_NET_WEIGHT) and
    // a bandwidth-reading transfer (reads it for the frozen-quota gate)
    // interleave. Block N's weight write is pending in the pipeline
    // overlay while block N+1 reads it. Must equal classic serial across
    // every store + the global weight counters.
    use tron_chainbase::{BlockUndoStore, CheckPointV2, MemBackend};
    use tron_executor::{execute_block_with_undo_checkpoint_and_config, ApplyPipeline, ExecConfig};

    fn tmp_root(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("tron-pipe-wt-{tag}-{}",
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()))
    }
    let (charlie_priv, charlie) = derive_keypair(0xD7);
    fn rcpt(k: u8) -> [u8;21] { let mut a=[0u8;21]; a[0]=0x41; a[1]=0xd0+k; a[20]=0xe1; a }
    const BLOCKS: u8 = 4;
    let setup = |b: &StateBundle| {
        b.dyn_props.save_unfreeze_delay_days(14);
        put_account(&b.accounts, ALICE, 10_000_000_000_000);
        for k in 0..BLOCKS { put_account(&b.accounts, rcpt(k), 1); }
        b.accounts.put(&addr(charlie), &Account {
            address: charlie.to_vec(), balance: 1_000_000_000, r#type: AccountType::Normal as i32,
            frozen_v2: vec![tron_proto::account::FreezeV2 { r#type: 0, amount: 1_000_000_000 }],
            ..Default::default()
        }).unwrap();
    };
    // Each block: ALICE freezes a chunk (bumps weight), CHARLIE transfers
    // (reads weight). Weight chains across blocks.
    let block_txs = |k: u8| vec![
        freeze_v2_bw_tx(ALICE, 1_000_000_000_000),
        signed_transfer_tx(&charlie_priv, charlie, rcpt(k-1), 1),
    ];
    let chain = || {
        let mut blocks=Vec::new(); let mut parent=[0u8;32];
        for k in 1..=BLOCKS {
            let b = build_block(k as i64, parent, block_txs(k));
            parent = *tron_types::block_id_from_block(&b).unwrap().as_bytes();
            blocks.push(b);
        }
        blocks
    };

    let serial_cfg = ExecConfig { parallel_exec: false, ..ExecConfig::unsigned() };
    let s = StateBundle::fresh(); setup(&s);
    let undo_s = BlockUndoStore::new(Arc::new(MemBackend::new()) as Arc<dyn KvBackend>);
    let root_s = tmp_root("serial"); let cp_s = CheckPointV2::new(&root_s);
    for b in chain() {
        execute_block_with_undo_checkpoint_and_config(&s.backends(), &b, None, &undo_s, &cp_s, &serial_cfg, None).expect("serial");
    }

    let par_cfg = ExecConfig { parallel_exec: true, defer_store_fsync: true, ..ExecConfig::unsigned() };
    let p = StateBundle::fresh(); setup(&p);
    let undo_p = BlockUndoStore::new(Arc::new(MemBackend::new()) as Arc<dyn KvBackend>);
    let root_p = tmp_root("pipe"); let cp_p = CheckPointV2::new(&root_p);
    let backends = p.backends();
    let mut pipe = ApplyPipeline::new(&backends, undo_p, cp_p);
    for b in chain() { pipe.apply(&b, None, &par_cfg, None).expect("pipelined"); }
    pipe.flush().expect("flush");

    let wt_s = s.dyn_props.get_long(tron_chainbase::dynamic_properties_keys::TOTAL_NET_WEIGHT).unwrap_or(0);
    let wt_p = p.dyn_props.get_long(tron_chainbase::dynamic_properties_keys::TOTAL_NET_WEIGHT).unwrap_or(0);
    assert!(wt_s > 0, "weight moved");
    assert_eq!(wt_s, wt_p, "TOTAL_NET_WEIGHT diverged under pipeline (serial={wt_s} parallel={wt_p})");
    assert_eq!(dump_state(&s), dump_state(&p), "pipelined weight-chain state diverged from serial");
    let _ = std::fs::remove_dir_all(&root_s); let _ = std::fs::remove_dir_all(&root_p);
}

#[test]
fn pipelined_parallel_free_net_chain_matches_classic_serial() {
    // The catch-up shape: multi-block chains of free-net transfers
    // executed with BOTH `vm.parallel_exec` (Block-STM + the deferred
    // PUBLIC_NET fold) AND the apply pipeline (block N's writes pending
    // in the overlay while block N+1 executes). The deferred fold and
    // every per-account read of block N+1 must see block N's pending
    // writes through the overlay; any miss diverges the windowed
    // bandwidth accounting and the balances.
    use tron_chainbase::{BlockUndoStore, CheckPointV2, MemBackend};
    use tron_executor::{
        execute_block_with_undo_checkpoint_and_config, ApplyPipeline, ExecConfig,
    };

    fn rcpt(block: u8, n: u8) -> [u8; 21] {
        let mut a = [0u8; 21];
        a[0] = 0x41;
        a[1] = 0xc0 + block;
        a[20] = n;
        a
    }
    fn tmp_root(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "tron-pipe-par-{tag}-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    const SENDERS: u8 = 8;
    const BLOCKS: u8 = 4;
    let keypairs: Vec<([u8; 32], [u8; 21])> =
        (0..SENDERS).map(|i| derive_keypair(0x70 + i)).collect();
    let fund = |b: &StateBundle| {
        for (_, sender) in &keypairs {
            put_account(&b.accounts, *sender, 1_000_000_000);
        }
        for blk in 0..BLOCKS {
            for i in 0..SENDERS {
                put_account(&b.accounts, rcpt(blk, i), 1);
            }
        }
    };
    // Block `k` (1-based): every sender pays a fresh recipient — the
    // sender rows + PUBLIC_NET_USAGE chain across blocks.
    let block_txs = |k: u8| {
        keypairs
            .iter()
            .enumerate()
            .map(|(i, (priv_key, sender))| {
                signed_transfer_tx(priv_key, *sender, rcpt(k - 1, i as u8), 100 + k as i64)
            })
            .collect::<Vec<_>>()
    };
    let chain = || {
        let mut blocks = Vec::new();
        let mut parent = [0u8; 32];
        for k in 1..=BLOCKS {
            let b = build_block(k as i64, parent, block_txs(k));
            parent = *tron_types::block_id_from_block(&b).unwrap().as_bytes();
            blocks.push(b);
        }
        blocks
    };

    // Classic serial reference.
    let serial_cfg = ExecConfig { parallel_exec: false, ..ExecConfig::unsigned() };
    let s = StateBundle::fresh();
    fund(&s);
    let undo_s = BlockUndoStore::new(Arc::new(MemBackend::new()) as Arc<dyn KvBackend>);
    let root_s = tmp_root("serial");
    let cp_s = CheckPointV2::new(&root_s);
    for b in chain() {
        execute_block_with_undo_checkpoint_and_config(
            &s.backends(),
            &b,
            None,
            &undo_s,
            &cp_s,
            &serial_cfg,
            None,
        )
        .expect("serial apply");
    }

    // Pipelined + parallel + deferred fsync — the catch-up shape.
    let par_cfg = ExecConfig {
        parallel_exec: true,
        defer_store_fsync: true,
        ..ExecConfig::unsigned()
    };
    let p = StateBundle::fresh();
    fund(&p);
    let undo_p = BlockUndoStore::new(Arc::new(MemBackend::new()) as Arc<dyn KvBackend>);
    let root_p = tmp_root("pipelined");
    let cp_p = CheckPointV2::new(&root_p);
    let backends = p.backends();
    let mut pipeline = ApplyPipeline::new(&backends, undo_p, cp_p);
    for b in chain() {
        pipeline.apply(&b, None, &par_cfg, None).expect("pipelined apply");
    }
    pipeline.flush().expect("flush");

    // The free-net counter must have moved (non-vacuous) and match.
    let su = s.dyn_props.public_net_usage();
    assert!(su > 0, "free-net path not exercised");
    assert_eq!(
        su,
        p.dyn_props.public_net_usage(),
        "deferred PUBLIC_NET fold diverged under the pipeline"
    );
    // Every store byte-for-byte.
    assert_eq!(
        dump_state(&s),
        dump_state(&p),
        "pipelined+parallel state diverged from classic serial"
    );

    let _ = std::fs::remove_dir_all(&root_s);
    let _ = std::fs::remove_dir_all(&root_p);
}

/// The size counts the signatures; the room for two results is asked for only
/// under proposal 88.
#[test]
fn the_size_limit_counts_the_whole_transaction() {
    const MAX: usize = 500 * 1024;
    let refused = |size: usize, optimized: i64| {
        let state = StateBundle::fresh();
        state.dyn_props.put_long(b"CONSENSUS_LOGIC_OPTIMIZATION", optimized);
        put_account(&state.accounts, ALICE, 1_000_000_000_000);
        put_account(&state.accounts, BOB, 0);
        let mut tx = transfer_tx(ALICE, BOB, 100);
        // The lengths of a long memo and of the raw data take three bytes each.
        tx.raw_data.as_mut().unwrap().data = vec![0; 100_000];
        let more = size - tx.encoded_len();
        tx.raw_data.as_mut().unwrap().data = vec![0; 100_000 + more];
        tx.signature.clear();
        tron_types::sign_transaction(&mut tx, &ALICE_PRIV).expect("re-sign");
        assert_eq!(tx.encoded_len(), size);
        let block = build_block(1, [0u8; 32], vec![tx]);
        told(execute_block(&state.backends(), &block, None)).is_err_and(|why| why.starts_with("TooBig {"))
    };
    assert!(!refused(MAX, 0));
    assert!(refused(MAX + 1, 0));
    assert!(!refused(MAX - 128, 1));
    assert!(refused(MAX - 127, 1));
}

/// A block of the Nile test network, 81 transfers after a missed slot, goes through
/// under proposal 88 with the check of results on. Its senders are given money.
#[test]
fn a_block_of_nile_passes_with_the_check_of_results() {
    let hex = include_str!("fixtures/nile-block-73944930.hex");
    let bytes = hex::decode(hex.trim()).unwrap();
    let block = Block::decode(bytes.as_slice()).unwrap();
    assert_eq!(
        hex::encode(tron_types::block_id_from_block(&block).unwrap().as_bytes()),
        "0000000004684f623e6e3cca8804935200b47715727eecc43bb243a88729d684"
    );
    let root = calc_tx_trie_root(&block.transactions).unwrap().to_vec();
    assert_eq!(root, block.block_header.as_ref().unwrap().raw_data.as_ref().unwrap().tx_trie_root);

    let state = StateBundle::fresh();
    // The time of its parent.
    state.dyn_props.save_latest_block_header_timestamp(1_798_387_800_000);
    state.dyn_props.put_long(b"CONSENSUS_LOGIC_OPTIMIZATION", 1);
    for tx in &block.transactions {
        let parameter = tx.raw_data.as_ref().unwrap().contract[0].parameter.as_ref().unwrap();
        let transfer = TransferContract::decode(parameter.value.as_slice()).unwrap();
        let owner = transfer.owner_address.try_into().unwrap();
        put_account(&state.accounts, owner, 1_000_000_000_000);
    }
    let config = tron_executor::ExecConfig { verify_contract_ret: true, ..Default::default() };
    let wire = tron_types::tx_wire_infos_from_block_bytes(&bytes).unwrap();
    // Such a row gives its time and its ids without being decoded.
    let ids = wire.iter().map(|tx| tx.tx_id.unwrap()).collect();
    let time = tron_types::wire::block_time(&block);
    assert_eq!(tron_types::wire::time_and_tx_ids(&bytes), Some((time, ids)));
    let report = tron_executor::execute_block_with_config_and_wire(
        &state.backends(),
        &block,
        None,
        &config,
        Some(&wire),
    )
    .unwrap();
    assert_eq!(report.tx_results.len(), 81);
    assert!(report.tx_results.iter().all(|r| r.outcome == TxOutcome::Success));
}

/// Under proposal 88 a transaction must live until the next slot, which is two
/// slots later after a maintenance; one without an expiry is refused as well.
#[test]
fn an_expiry_before_the_next_slot_is_refused_under_proposal_88() {
    const HEAD: i64 = 1_700_000_001_000;
    let expired = |expiration: i64, optimized: i64, after_maintenance: i64| {
        let state = StateBundle::fresh();
        state.dyn_props.put_long(b"CONSENSUS_LOGIC_OPTIMIZATION", optimized);
        state.dyn_props.save_latest_block_header_timestamp(HEAD);
        state.dyn_props.save_state_flag(after_maintenance);
        put_account(&state.accounts, ALICE, 1_000_000);
        put_account(&state.accounts, BOB, 0);
        let mut tx = transfer_tx(ALICE, BOB, 100);
        tx.raw_data.as_mut().unwrap().expiration = expiration;
        tx.signature.clear();
        tron_types::sign_transaction(&mut tx, &ALICE_PRIV).expect("re-sign");
        let block = build_block(1, [0u8; 32], vec![tx]);
        told(execute_block(&state.backends(), &block, None)).is_err_and(|why| why.starts_with("Expired {"))
    };
    assert!(!expired(HEAD + 1, 0, 0));
    assert!(expired(HEAD + 2_999, 1, 0));
    assert!(!expired(HEAD + 3_000, 1, 0));
    assert!(expired(HEAD + 8_999, 1, 1));
    assert!(!expired(HEAD + 9_000, 1, 1));
    assert!(expired(0, 1, 0));
}

/// What a transfer that came in a block with these bytes for its result was
/// charged, on the serial and on the parallel path. `clear`: its size without the
/// result, a memo filling it up.
fn transfer_with_result(
    result: &[u8],
    clear: Option<usize>,
    vm: i64,
    optimized: i64,
) -> Result<(i64, i64), String> {
    use tron_proto::wire::put_bytes;
    let mut tx = transfer_tx(ALICE, BOB, 100);
    if let Some(clear) = clear {
        // The lengths of a long memo and of the raw data take three bytes each.
        tx.raw_data.as_mut().unwrap().data = vec![1; 100_000];
        let more = clear - tx.encoded_len();
        tx.raw_data.as_mut().unwrap().data = vec![1; 100_000 + more];
        tx.signature.clear();
        tron_types::sign_transaction(&mut tx, &ALICE_PRIV).unwrap();
    }
    let mut tx_bytes = tx.encode_to_vec();
    assert_eq!(tx_bytes.len(), clear.unwrap_or(201));
    put_bytes(&mut tx_bytes, 5, result);
    let mut came = Vec::new();
    put_bytes(&mut came, 1, &tx_bytes);
    put_bytes(&mut came, 2, &build_block(1, [0; 32], vec![tx]).block_header.unwrap().encode_to_vec());

    let (block, kept) = tron_types::wire::receive_block(&came, false).unwrap();
    let wire = tron_types::tx_wire_infos_from_block_bytes(kept.as_deref().unwrap_or(&came)).unwrap();
    let mut told = [false, true].map(|parallel_exec| {
        let state = StateBundle::fresh();
        state.dyn_props.put_long(b"ALLOW_CREATION_OF_CONTRACTS", vm);
        state.dyn_props.put_long(b"CONSENSUS_LOGIC_OPTIMIZATION", optimized);
        put_account(&state.accounts, ALICE, 1_000_000_000);
        put_account(&state.accounts, BOB, 0);
        let config =
            tron_executor::ExecConfig { verify_tx_trie: false, parallel_exec, ..Default::default() };
        let report = tron_executor::execute_block_with_config_and_wire(
            &state.backends(),
            &block,
            None,
            &config,
            Some(&wire),
        );
        told(report).map(|report| {
            let result = &report.tx_results[0];
            assert_eq!(result.outcome, TxOutcome::Success);
            (result.receipt.net_usage, result.receipt.net_fee)
        })
    });
    assert_eq!(format!("{:?}", told[0]), format!("{:?}", told[1]), "the parallel path");
    std::mem::replace(&mut told[0], Ok((0, 0)))
}

/// Results as a block may carry them, with the length of what java holds.
fn results() -> [(&'static str, Vec<u8>, i64); 5] {
    let mut longest = Vec::new();
    tron_proto::wire::put_bytes(&mut longest, 100, &[0; 61]);
    [
        ("empty", Vec::new(), 0),
        ("a field java does not know", hex!("a00601").to_vec(), 3),
        ("a map entry of zero, written out", hex!("e2010a0a06454e455247591000").to_vec(), 13),
        // java writes the zero when it writes the entry again.
        ("a map entry of zero, left out", hex!("e201080a06454e45524759").to_vec(), 13),
        ("the longest java takes", longest, 64),
    ]
}

/// java `BandwidthProcessor.consume`: with the VM a transfer pays for what it is
/// without its result and for the room of one, whatever the result holds; before
/// it, for all it is as java keeps it.
#[test]
fn a_result_is_charged_as_java_counts_it() {
    let mut told = Vec::new();
    let mut expected = Vec::new();
    for (what, result, kept) in results() {
        for optimized in [0, 1] {
            for (vm, bytes) in [(1, 265), (0, 201 + 2 + kept)] {
                let case = format!("{what}, VM: {vm}, 88: {optimized}");
                told.push((case.clone(), format!("{:?}", transfer_with_result(&result, None, vm, optimized))));
                expected.push((case, format!("Ok(({bytes}, 0))")));
            }
        }
    }
    assert_eq!(told, expected);
}

/// java `getResultSerializedSize`: the bytes of the result as they are, those java
/// does not know too, and without the field around them.
#[test]
fn a_result_of_more_than_64_bytes_is_refused() {
    let mut long = Vec::new();
    tron_proto::wire::put_bytes(&mut long, 100, &[0; 62]);
    assert_eq!(long.len(), 65);
    for (vm, optimized) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
        let refused = format!("{:?}", transfer_with_result(&long, None, vm, optimized));
        assert!(
            refused.contains("the result size is 65 bytes, maxResultSize 64"),
            "VM: {vm}, 88: {optimized}: {refused}"
        );
    }
}

/// java `Manager.validateCommon`: without its results and with room for two, under
/// proposal 88; as it is, always.
#[test]
fn a_result_does_not_move_the_limits_of_a_transaction() {
    const MAX: usize = 500 * 1024;
    let one_too_many = Err(format!("{:?}", TxOutcome::TooBig { size_bytes: MAX as i64 + 1, max_size: MAX as i64 }));
    for (what, result, kept) in results() {
        for vm in [0, 1] {
            // One byte for the field, one for the length.
            let framed = 2 + kept as usize;
            let paid = |clear: usize| {
                let bytes = if vm == 1 { clear + 64 } else { clear + framed };
                (0, bytes as i64 * 10)
            };
            let told = transfer_with_result(&result, Some(MAX - 128), vm, 1);
            assert_eq!(told.unwrap(), paid(MAX - 128), "{what}, VM: {vm}, 88");
            let one_more = transfer_with_result(&result, Some(MAX - 127), vm, 1);
            assert_eq!(one_more, one_too_many, "{what}, VM: {vm}, 88");

            let told = transfer_with_result(&result, Some(MAX - framed), vm, 0);
            assert_eq!(told.unwrap(), paid(MAX - framed), "{what}, VM: {vm}");
            let one_more = transfer_with_result(&result, Some(MAX - framed + 1), vm, 0);
            assert_eq!(one_more, one_too_many, "{what}, VM: {vm}");
        }
    }
}

/// java `Manager.validateCommon`: what expires not after the parent is refused,
/// whether proposal 88 is on or not, on every path a block takes; only the look at
/// the next slot is the proposal's.
#[test]
fn what_has_expired_at_the_parent_is_always_refused() {
    const HEAD: i64 = 1_700_000_001_000;
    let expired = |expiration: i64, optimized: i64, parallel_exec: bool| {
        let state = StateBundle::fresh();
        state.dyn_props.put_long(b"CONSENSUS_LOGIC_OPTIMIZATION", optimized);
        state.dyn_props.save_latest_block_header_timestamp(HEAD);
        put_account(&state.accounts, ALICE, 1_000_000);
        put_account(&state.accounts, BOB, 0);
        let mut tx = transfer_tx(ALICE, BOB, 100);
        tx.raw_data.as_mut().unwrap().expiration = expiration;
        tx.signature.clear();
        tron_types::sign_transaction(&mut tx, &ALICE_PRIV).expect("re-sign");
        let block = build_block(1, [0u8; 32], vec![tx]);
        let wire = tron_types::tx_wire_infos_from_block_bytes(&block.encode_to_vec()).unwrap();
        let config = tron_executor::ExecConfig { parallel_exec, ..Default::default() };
        let report = tron_executor::execute_block_with_config_and_wire(
            &state.backends(),
            &block,
            None,
            &config,
            Some(&wire),
        );
        let refused = told(report).map(|report| report.failures());
        let moved = state.accounts.get(&addr(BOB)).unwrap().unwrap().balance;
        assert_eq!(moved, if refused.is_err() { 0 } else { 100 }, "{refused:?}");
        refused.is_err_and(|why| why.starts_with("Expired {"))
    };
    let cases = [
        (i64::MIN, true, true),
        (-1, true, true),
        (0, true, true),
        (HEAD, true, true),
        (HEAD + 1, false, true),
        (HEAD + 2_999, false, true),
        (HEAD + 3_000, false, false),
    ];
    for parallel in [false, true] {
        let told = cases.map(|(at, ..)| (at, expired(at, 0, parallel), expired(at, 1, parallel)));
        assert_eq!(told, cases, "expiry, refused without 88, refused under 88; parallel: {parallel}");
    }
}

/// Parameters come into force in the order the contract's bytes list them, whatever
/// else the bytes hold: from the transaction in a block, over an approval, to the
/// maintenance. 21 sets the multiplier to 50, so what 29 says stands only after it.
#[test]
fn parameters_keep_the_order_of_the_contract_s_bytes_up_to_the_maintenance() {
    use tron_proto::wire::{put_bytes, put_varint};
    let owner = {
        let mut out = Vec::new();
        put_bytes(&mut out, 1, &ALICE);
        out
    };
    let entry = |inside: &[u8]| {
        let mut out = Vec::new();
        put_bytes(&mut out, 2, inside);
        out
    };
    let parameter = |id: u64, value: u64| {
        let mut out = Vec::new();
        put_varint(&mut out, 1, id);
        put_varint(&mut out, 2, value);
        entry(&out)
    };
    let (multiplier, adaptive) = (parameter(29, 100), parameter(21, 1));
    // Field 99 as a group, and one with a group in it.
    let group = hex!("9b069c06").to_vec();
    let deep = hex!("9b06 0801 9b06 1202aabb 9c06 9c06").to_vec();
    // The value before the key; the key twice, the last one counts; the group in the
    // entry; the key in a wire type java does not know it by.
    let odd = [
        entry(&hex!("1064 081d")),
        entry(&hex!("0815 081d 1064")),
        entry(&hex!("9b069c06 081d 1064")),
        entry(&hex!("081d 1064 0a0115")),
    ];
    let mut cases = vec![
        ("plain", [multiplier.clone(), adaptive.clone()].concat(), [29, 21]),
        ("the other way round", [adaptive.clone(), multiplier.clone()].concat(), [21, 29]),
        ("a group before them", [group.clone(), multiplier.clone(), adaptive.clone()].concat(), [29, 21]),
        ("a group between them", [multiplier.clone(), deep, adaptive.clone()].concat(), [29, 21]),
        ("fixed numbers before them", [hex!("9906 0102030405060708 9d06 01020304").to_vec(), multiplier.clone(), adaptive.clone()].concat(), [29, 21]),
        ("one given again", [multiplier.clone(), adaptive.clone(), multiplier.clone()].concat(), [29, 21]),
    ];
    for entry in odd {
        cases.push(("an entry in another form", [entry, adaptive.clone()].concat(), [29, 21]));
    }
    let mut told = Vec::new();
    let mut expected = Vec::new();
    for (what, parameters, order) in cases {
        let state = StateBundle::fresh();
        put_account(&state.accounts, ALICE, 1_000_000_000);
        let witness = tron_proto::Witness { address: ALICE.to_vec(), ..Default::default() };
        state.witnesses.put(&addr(ALICE), &witness).unwrap();
        for version in [tron_chainbase::fork::VERSION_3_5, tron_chainbase::fork::VERSION_3_6_5] {
            state.dyn_props.save_fork_stats(version, &[1; 27]);
        }
        state.dyn_props.put_long(b"TOTAL_ENERGY_LIMIT", 90_000_000_000);
        state.dyn_props.put_long(b"NEXT_MAINTENANCE_TIME", 1_700_000_100_000);
        let mut tx = transfer_tx(ALICE, BOB, 1);
        let contract = &mut tx.raw_data.as_mut().unwrap().contract[0];
        contract.r#type = ContractType::ProposalCreateContract as i32;
        contract.parameter = Some(Any {
            type_url: "type.googleapis.com/protocol.ProposalCreateContract".into(),
            value: [owner.clone(), parameters].concat(),
        });
        tx.signature.clear();
        tron_types::sign_transaction(&mut tx, &ALICE_PRIV).unwrap();
        let report = execute_block(&state.backends(), &build_block(1, [0; 32], vec![tx]), None).unwrap();
        assert_eq!(report.tx_results[0].outcome, TxOutcome::Success, "{what}");

        let mut proposal = state.proposals.get(1).unwrap().unwrap();
        proposal.approvals.push(ALICE.to_vec());
        state.proposals.put(1, &proposal).unwrap();
        let end = proposal.expiration_time + 1;
        tron_consensus::activate_expired_proposals(&state.proposals, &state.dyn_props, end, &[addr(ALICE)]).unwrap();
        let ids: Vec<i64> = state.proposals.parameters_in_order(1).unwrap().into_iter().map(|(id, _)| id).collect();
        told.push((what, ids, state.dyn_props.get_long(b"ADAPTIVE_RESOURCE_LIMIT_MULTIPLIER")));
        expected.push((what, order.to_vec(), Some(if order[0] == 29 { 50 } else { 100 })));
    }
    assert_eq!(told, expected);
}

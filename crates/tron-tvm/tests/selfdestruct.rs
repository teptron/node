//! SELFDESTRUCT parity tests — java-tron `Program.suicide` / `suicide2`
//! (TIP-6780 / proposal #94 `ALLOW_TVM_SELFDESTRUCT_RESTRICTION`).
//!
//! Pinned behavior:
//!   * Pre-#94, other-beneficiary: balance + TRC-10 sweep to the
//!     beneficiary; the contract's account / code / contract / abi rows
//!     are deleted at commit (`TransactionTrace.deleteContract`).
//!   * Pre-#94, self-beneficiary: balance goes to the BURN account
//!     (java's blackhole), not silently zeroed.
//!   * #94 on, pre-existing contract, other-beneficiary: balance +
//!     TRC-10 move, but the contract SURVIVES (no deletion).
//!   * #94 on, pre-existing contract, self-beneficiary: pure no-op.
//!   * `canSuicide`: outstanding v1 delegated balance REVERTs the frame.

use std::sync::Arc;

use tron_chainbase::{
    AbiStore, AccountAssetStore, AccountStore, CodeStore, ContractStateStore, ContractStore,
    DelegatedResourceStore, DelegationStore, DynamicPropertiesStore, KvBackend, MemBackend,
    StorageRowStore, VotesStore, WitnessStore,
};
use tron_crypto::address::Address;
use tron_proto::account::{AccountResource, Frozen};
use tron_proto::{Account, TriggerSmartContract};
use tron_tvm::database::code_hash;
use tron_tvm::execute::{execute_trigger, VmBlockEnv, VmOutcome, VmStores};

/// Mainnet burn account (`TLsV52sRDL79HXGGm9yzwKibb6BeruhUzy`).
const BLACKHOLE: [u8; 21] = [
    0x41, 0x77, 0x94, 0x4d, 0x19, 0xc0, 0x52, 0xb7, 0x3e, 0xe2, 0x28, 0x68, 0x23, 0xaa, 0x83,
    0xf8, 0x13, 0x8c, 0xb7, 0x03, 0x2f,
];

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

fn fresh_stores(restriction: bool) -> VmStores {
    let dynamic_properties = Arc::new(DynamicPropertiesStore::new(mem()));
    dynamic_properties.put_long(b"ALLOW_TVM_TRANSFER_TRC10", 1);
    dynamic_properties.put_long(b"ALLOW_TVM_FREEZE", 1);
    dynamic_properties.put_long(b"ALLOW_TVM_VOTE", 1);
    // `Program.createAccountIfNotExist` — which lets SELFDESTRUCT hand its
    // inheritance to an address with no store row — is gated on
    // ALLOW_TVM_SOLIDITY_059 (#32). java's `ProposalUtil` makes #32 a
    // prerequisite of both ALLOW_TVM_FREEZE (#52) and ALLOW_TVM_VOTE (#59)
    // above, so a fixture enabling those must enable this too. Tests that model
    // the pre-#32 era build their stores with `pre_059_stores`.
    dynamic_properties.put_long(b"ALLOW_TVM_SOLIDITY_059", 1);
    // FreezeV2 = supportUnfreezeDelay() = UNFREEZE_DELAY_DAYS > 0.
    dynamic_properties.put_long(b"UNFREEZE_DELAY_DAYS", 14);
    if restriction {
        dynamic_properties.put_long(b"ALLOW_TVM_SELFDESTRUCT_RESTRICTION", 1);
    }
    dynamic_properties.save_latest_block_header_timestamp(1_700_000_000_000);
    VmStores {
        accounts: Arc::new(AccountStore::new(mem())),
        code: Arc::new(CodeStore::new(mem())),
        storage: Arc::new(StorageRowStore::new(mem())),
        witnesses: Arc::new(WitnessStore::new(mem())),
        contract_state: Arc::new(ContractStateStore::new(mem())),
        dynamic_properties,
        delegated_resources: Arc::new(DelegatedResourceStore::new(mem())),
        delegated_resource_account_index: None,
        delegation: Arc::new(DelegationStore::new(mem())),
        block_index: None,
        contracts: Some(Arc::new(ContractStore::new(mem()))),
        votes: Some(Arc::new(VotesStore::new(mem()))),
        reward_vi: None,
        abi: Some(Arc::new(AbiStore::new(mem()))),
    }
}

fn tron_addr(byte: u8) -> [u8; 21] {
    let mut a = [0u8; 21];
    a[0] = 0x41;
    a[1..].fill(byte);
    a
}

/// Runtime bytecode: `PUSH20 <beneficiary-evm> SELFDESTRUCT`.
fn suicide_bytecode(beneficiary: [u8; 21]) -> Vec<u8> {
    let mut code = vec![0x73];
    code.extend_from_slice(&beneficiary[1..]);
    code.push(0xff);
    code
}

fn install_contract(stores: &VmStores, addr: [u8; 21], bytecode: Vec<u8>, balance: i64) {
    let hash = code_hash(&bytecode);
    stores.code.put(hash.as_slice(), &bytecode).unwrap();
    // Address-keyed row too — what `deleteContract` removes on mainnet.
    stores.code.put(&addr, &bytecode).unwrap();
    stores
        .accounts
        .put(
            &Address::from_raw(addr),
            &Account {
                address: addr.to_vec(),
                balance,
                code: bytecode,
                code_hash: hash.as_slice().to_vec(),
                ..Default::default()
            },
        )
        .unwrap();
    if let Some(contracts) = &stores.contracts {
        contracts
            .put(
                &Address::from_raw(addr),
                &tron_proto::SmartContract {
                    contract_address: addr.to_vec(),
                    ..Default::default()
                },
            )
            .unwrap();
    }
}

fn install_caller(stores: &VmStores, addr: [u8; 21], balance: i64) {
    stores
        .accounts
        .put(
            &Address::from_raw(addr),
            &Account {
                address: addr.to_vec(),
                balance,
                ..Default::default()
            },
        )
        .unwrap();
}

fn run(stores: &VmStores, caller: [u8; 21], contract: [u8; 21]) -> VmOutcome {
    let trigger = TriggerSmartContract {
        owner_address: caller.to_vec(),
        contract_address: contract.to_vec(),
        ..Default::default()
    };
    let block = VmBlockEnv {
        block_number: 100,
        block_timestamp_ms: 1_700_000_000_000, ..Default::default()
    };
    execute_trigger(stores, block, &trigger, 1_000_000)
}

fn balance_of(stores: &VmStores, addr: [u8; 21]) -> i64 {
    stores
        .accounts
        .get(&Address::from_raw(addr))
        .unwrap()
        .map(|a| a.balance)
        .unwrap_or(0)
}

#[test]
fn pre_restriction_suicide_transfers_and_deletes_all_rows() {
    let stores = fresh_stores(false);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0x22);
    let heir = tron_addr(0x33);
    install_caller(&stores, caller, 1_000_000);
    install_caller(&stores, heir, 5);
    install_contract(&stores, contract, suicide_bytecode(heir), 777);
    // TRC-10 holdings sweep to the heir too.
    {
        let a = Address::from_raw(contract);
        let mut acc = stores.accounts.get(&a).unwrap().unwrap();
        acc.asset_v2.insert("1000001".to_string(), 42);
        stores.accounts.put(&a, &acc).unwrap();
    }

    let out = run(&stores, caller, contract);
    assert!(matches!(out, VmOutcome::Success { .. }), "{out:?}");

    assert_eq!(balance_of(&stores, heir), 5 + 777, "TRX inherited");
    let heir_acc = stores.accounts.get(&Address::from_raw(heir)).unwrap().unwrap();
    assert_eq!(heir_acc.asset_v2.get("1000001"), Some(&42), "TRC-10 swept");

    // deleteContract: account + code(address row) + contract + abi gone.
    assert!(stores.accounts.get(&Address::from_raw(contract)).unwrap().is_none());
    assert!(stores.code.get(&contract).unwrap().is_none());
    assert!(stores
        .contracts
        .as_ref()
        .unwrap()
        .get(&Address::from_raw(contract))
        .unwrap()
        .is_none());
}

#[test]
fn pre_restriction_self_suicide_burns_to_blackhole() {
    let stores = fresh_stores(false);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0x44);
    install_caller(&stores, caller, 1_000_000);
    install_contract(&stores, contract, suicide_bytecode(contract), 999);

    let out = run(&stores, caller, contract);
    assert!(matches!(out, VmOutcome::Success { .. }), "{out:?}");

    assert!(
        stores.accounts.get(&Address::from_raw(contract)).unwrap().is_none(),
        "contract destroyed"
    );
    assert_eq!(
        balance_of(&stores, BLACKHOLE),
        999,
        "self-beneficiary balance goes to the burn account, not thin air"
    );
}

#[test]
fn restriction_preexisting_contract_transfers_but_survives() {
    let stores = fresh_stores(true);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0x55);
    let heir = tron_addr(0x66);
    install_caller(&stores, caller, 1_000_000);
    install_caller(&stores, heir, 0);
    install_contract(&stores, contract, suicide_bytecode(heir), 321);

    let out = run(&stores, caller, contract);
    assert!(matches!(out, VmOutcome::Success { .. }), "{out:?}");

    assert_eq!(balance_of(&stores, heir), 321, "balance transferred");
    let acc = stores.accounts.get(&Address::from_raw(contract)).unwrap();
    assert!(acc.is_some(), "pre-existing contract NOT destroyed under #94");
    assert_eq!(acc.unwrap().balance, 0, "but emptied");
    assert!(
        stores.code.get(&contract).unwrap().is_some(),
        "code row survives under #94"
    );
}

#[test]
fn restriction_self_suicide_is_a_noop() {
    let stores = fresh_stores(true);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0x77);
    install_caller(&stores, caller, 1_000_000);
    install_contract(&stores, contract, suicide_bytecode(contract), 555);

    let out = run(&stores, caller, contract);
    assert!(matches!(out, VmOutcome::Success { .. }), "{out:?}");

    let acc = stores.accounts.get(&Address::from_raw(contract)).unwrap();
    assert!(acc.is_some(), "contract untouched");
    let acc = acc.unwrap();
    assert_eq!(acc.balance, 555, "balance untouched (java suicide2 early return)");
    assert!(acc.frozen.is_empty() && acc.account_resource.is_none(), "no stake entries added");
    assert_eq!(balance_of(&stores, BLACKHOLE), 0, "nothing burned");
}

/// java's `suicide2` ends the contract's Stake 1.0 with `clearOwnerFreeze`:
/// `setFrozenForBandwidth(0, 0)` and `setFrozenForEnergy(0, 0)`. Both leave an
/// empty entry, for a contract that never staked too; of the Bandwidth list
/// only the first entry is replaced.
#[test]
fn restriction_suicide_leaves_empty_stake_entries() {
    const NOW: i64 = 1_700_000_000_000;
    let stake = |trx: i64| Frozen { frozen_balance: trx * 1_000_000, expire_time: NOW - 1 };
    // (Bandwidth entries, Energy stake, Bandwidth entries afterwards, TRX for the heir)
    let cases = [
        (vec![], None, vec![Frozen::default()], 0),
        (vec![stake(5)], Some(stake(4)), vec![Frozen::default()], 9),
        (vec![stake(5), stake(2)], None, vec![Frozen::default(), stake(2)], 5),
    ];
    for (bandwidth, energy, left, inherited) in cases {
        let case = format!("Bandwidth {bandwidth:?}, Energy {energy:?}");
        let stores = fresh_stores(true);
        let totals = &stores.dynamic_properties;
        totals.put_long(b"TOTAL_NET_WEIGHT", 100);
        totals.put_long(b"TOTAL_ENERGY_WEIGHT", 100);
        let caller = tron_addr(0x11);
        let contract = tron_addr(0x55);
        let heir = tron_addr(0x66);
        install_caller(&stores, caller, 1_000_000);
        install_caller(&stores, heir, 0);
        install_contract(&stores, contract, suicide_bytecode(heir), 0);
        let address = Address::from_raw(contract);
        let mut account = stores.accounts.get(&address).unwrap().unwrap();
        account.frozen = bandwidth.clone();
        account.account_resource = energy.map(|energy| AccountResource {
            frozen_balance_for_energy: Some(energy),
            ..Default::default()
        });
        stores.accounts.put(&address, &account).unwrap();

        let out = run(&stores, caller, contract);
        assert!(matches!(out, VmOutcome::Success { .. }), "{case}: {out:?}");
        let account = stores.accounts.get(&address).unwrap().unwrap();
        assert_eq!(account.frozen, left, "{case}");
        assert_eq!(
            account.account_resource.and_then(|r| r.frozen_balance_for_energy),
            Some(Frozen::default()),
            "{case}"
        );
        assert_eq!(balance_of(&stores, heir), inherited * 1_000_000, "{case}");
        let bandwidth = bandwidth.first().map_or(0, |f| f.frozen_balance / 1_000_000);
        assert_eq!(totals.get_long(b"TOTAL_NET_WEIGHT").unwrap(), 100 - bandwidth, "{case}");
        assert_eq!(
            totals.get_long(b"TOTAL_ENERGY_WEIGHT").unwrap(),
            100 - (inherited - bandwidth),
            "{case}"
        );
    }
}

/// The empty entries are seen by the contract that goes on living: java's
/// UNFREEZE for Bandwidth asks for an entry that has expired
/// (`getFrozenCount() > 0`), not for an amount, so it succeeds once and takes
/// the entry away. For Energy it asks for an amount and is refused.
#[test]
fn a_contract_emptied_under_restriction_unfreezes_its_empty_entry_once() {
    let stores = fresh_stores(true);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0x55);
    let heir = tron_addr(0x66);
    install_caller(&stores, caller, 1_000_000);
    install_caller(&stores, heir, 0);
    // No input: SELFDESTRUCT. Otherwise UNFREEZE(own address, resource =
    // input length - 1), and its answer is returned.
    let mut code = vec![0x36, 0x60, 0x1a, 0x57]; // CALLDATASIZE, PUSH1 26, JUMPI
    code.extend_from_slice(&suicide_bytecode(heir));
    code.extend_from_slice(&[
        0x5b, // JUMPDEST
        0x30, // ADDRESS (receiver)
        0x60, 0x01, 0x36, 0x03, // PUSH1 1, CALLDATASIZE, SUB (resource)
        0xd6, // UNFREEZE
        0x60, 0x00, 0x52, // PUSH1 0, MSTORE
        0x60, 0x20, 0x60, 0x00, 0xf3, // PUSH1 32, PUSH1 0, RETURN
    ]);
    install_contract(&stores, contract, code, 0);
    let call = |input: &[u8]| {
        let trigger = TriggerSmartContract {
            owner_address: caller.to_vec(),
            contract_address: contract.to_vec(),
            data: input.to_vec(),
            ..Default::default()
        };
        let block = VmBlockEnv {
            block_number: 100,
            block_timestamp_ms: 1_700_000_000_000,
            ..Default::default()
        };
        match execute_trigger(&stores, block, &trigger, 1_000_000) {
            VmOutcome::Success { return_data, .. } => return_data.last().copied(),
            out => panic!("{out:?}"),
        }
    };
    let entries = || stores.accounts.get(&Address::from_raw(contract)).unwrap().unwrap().frozen;
    const BANDWIDTH: &[u8] = &[0];
    const ENERGY: &[u8] = &[0, 0];

    assert_eq!(call(BANDWIDTH), Some(0), "nothing to unfreeze before");
    assert_eq!(call(&[]), None, "the contract destroys itself and stays");
    assert_eq!(call(ENERGY), Some(0), "an empty Energy stake is no stake");
    assert_eq!(entries(), vec![Frozen::default()]);
    assert_eq!(call(BANDWIDTH), Some(1), "the empty entry is unfrozen");
    assert_eq!(entries(), vec![]);
    assert_eq!(call(BANDWIDTH), Some(0), "and is gone");
}

#[test]
fn outstanding_delegation_reverts_the_suicide() {
    let stores = fresh_stores(false);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0x88);
    let heir = tron_addr(0x99);
    install_caller(&stores, caller, 1_000_000);
    install_contract(&stores, contract, suicide_bytecode(heir), 100);
    // Outstanding v1 delegation → canSuicide == false → frame reverts.
    {
        let a = Address::from_raw(contract);
        let mut acc = stores.accounts.get(&a).unwrap().unwrap();
        acc.delegated_frozen_balance_for_bandwidth = 1_000_000;
        stores.accounts.put(&a, &acc).unwrap();
    }

    let out = run(&stores, caller, contract);
    assert!(matches!(out, VmOutcome::Revert { .. }), "{out:?}");
    assert!(
        stores.accounts.get(&Address::from_raw(contract)).unwrap().is_some(),
        "revert leaves the contract alone"
    );
    assert_eq!(balance_of(&stores, heir), 0);
}

/// SELFDESTRUCT's `NEW_ACCT_CALL` (25000) top-up keys on java-tron's
/// `isDeadAccount` — store non-existence (`getAccount == null`), NOT EIP-161
/// emptiness. A beneficiary that EXISTS in the account store but is empty
/// (zero balance/nonce/no code) is alive in TRON (accounts are never pruned),
/// so it must NOT incur the 25000 top-up. Pins the energy at the bare
/// `PUSH20 (3) + SUICIDE_V2 (5000)` = 5003 for an existing-but-empty heir.
#[test]
fn restriction_suicide_existing_empty_heir_no_new_acct_topup() {
    let stores = fresh_stores(true);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0xaa);
    let heir = tron_addr(0xbb);
    install_caller(&stores, caller, 1_000_000);
    // Heir EXISTS in the store but is empty (balance 0).
    install_caller(&stores, heir, 0);
    install_contract(&stores, contract, suicide_bytecode(heir), 0);

    let out = run(&stores, caller, contract);
    let VmOutcome::Success { energy_used, .. } = out else {
        panic!("expected success, got {out:?}");
    };
    assert_eq!(
        energy_used, 5003,
        "PUSH20 (3) + SUICIDE_V2 (5000); the 25000 NEW_ACCT_CALL top-up must \
         NOT apply to an existing-but-empty beneficiary (java isDeadAccount = \
         getAccount == null)"
    );
}

/// Counterpart: a beneficiary with NO store row IS a dead account, so the
/// 25000 top-up DOES apply — `PUSH20 (3) + SUICIDE_V2 (5000) + NEW_ACCT_CALL
/// (25000)` = 30003.
#[test]
fn restriction_suicide_absent_heir_charges_new_acct_topup() {
    let stores = fresh_stores(true);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0xac);
    let heir = tron_addr(0xad); // never installed → no store row
    install_caller(&stores, caller, 1_000_000);
    install_contract(&stores, contract, suicide_bytecode(heir), 0);

    let out = run(&stores, caller, contract);
    let VmOutcome::Success { energy_used, .. } = out else {
        panic!("expected success, got {out:?}");
    };
    assert_eq!(
        energy_used, 30003,
        "PUSH20 (3) + SUICIDE_V2 (5000) + NEW_ACCT_CALL (25000) for a \
         store-absent (dead) beneficiary"
    );
}

/// With the SELFDESTRUCT restriction (#94) OFF, the
/// dead-beneficiary NEW_ACCT_CALL (25000) top-up is gated SOLELY on
/// `ALLOW_ENERGY_ADJUSTMENT` (#81). java `getSuicideCost` (pre-#81) charges no
/// top-up; `getSuicideCost2` (#81) adds 25000 for a dead heir. The SUICIDE base
/// is 0 without the restriction (no SUICIDE_V2 = 5000).
#[test]
fn absent_heir_topup_gated_on_energy_adjustment_without_restriction() {
    let caller = tron_addr(0x11);
    let contract = tron_addr(0xac);
    let heir = tron_addr(0xad); // never installed → dead account

    // #81 ON: PUSH20 (3) + SUICIDE (0) + NEW_ACCT_CALL (25000).
    let stores = fresh_stores(false);
    stores
        .dynamic_properties
        .put_long(b"ALLOW_ENERGY_ADJUSTMENT", 1);
    install_caller(&stores, caller, 1_000_000);
    install_contract(&stores, contract, suicide_bytecode(heir), 0);
    let out = run(&stores, caller, contract);
    let VmOutcome::Success { energy_used, .. } = out else {
        panic!("expected success, got {out:?}");
    };
    assert_eq!(
        energy_used, 25003,
        "#81 on, restriction off: PUSH20 (3) + NEW_ACCT_CALL (25000)"
    );

    // #81 OFF (pre-#81): no top-up — PUSH20 (3) + SUICIDE (0) only.
    let stores0 = fresh_stores(false);
    install_caller(&stores0, caller, 1_000_000);
    install_contract(&stores0, contract, suicide_bytecode(heir), 0);
    let out0 = run(&stores0, caller, contract);
    let VmOutcome::Success { energy_used, .. } = out0 else {
        panic!("expected success, got {out0:?}");
    };
    assert_eq!(
        energy_used, 3,
        "pre-#81: no NEW_ACCT_CALL top-up for a dead beneficiary"
    );
}

/// The GasFree-withdrawal shape (mainnet block 83,324,067, tx 73b9ba50…):
/// an `asset_optimized` deposit shell whose TRC-10 holdings live ONLY in the
/// separate account-asset store (empty inline `asset_v2`) SELFDESTRUCTs with a
/// STORE-ABSENT beneficiary. java `MUtil.transferAllToken` reads the dying
/// account's `getAssetMapV2()` — which imports the optimized balances first —
/// and forwards every token to the freshly-created obtainer.
///
/// This pins the two coupled requirements that the 83,324,209 DelegateResource
/// divergence depended on:
///   1. `tron_suicide` must `import_all_asset` the optimized owner BEFORE the
///      sweep, or it reads an empty inline map and forwards nothing.
///   2. The obtainer, created fresh holding ONLY TRC-10 (zero TRX, no code),
///      must survive the commit-time empty-account skip because its imported
///      asset map is non-empty.
/// Without (1) the obtainer is created token-less and (2) then prunes it away,
/// leaving the receiver absent — exactly the symptom that failed the later
/// DelegateResource to that address.
#[test]
fn optimized_shell_suicide_forwards_store_assets_to_fresh_heir() {
    // Install the process-wide account-asset backend (java
    // `AssetUtil.setAccountAssetStore`) so `import_all_asset` is live. Keyed by
    // address, so the other tests in this binary (all non-optimized accounts)
    // are unaffected. `OnceLock::set` is idempotent across this file's tests.
    let asset_backend = mem();
    tron_chainbase::set_account_asset_backend(asset_backend.clone());
    let asset_store = AccountAssetStore::new(asset_backend);

    let stores = fresh_stores(false);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0xc2); // the deposit shell
    let heir = tron_addr(0xc3); // fresh GasFree wallet — NO store row
    install_caller(&stores, caller, 1_000_000);
    install_contract(&stores, contract, suicide_bytecode(heir), 0);

    // Mark the shell asset-optimized with its TRC-10 balances held ONLY in the
    // account-asset store and an EMPTY inline `asset_v2` — the real on-chain
    // representation of an optimized account (java
    // `AssetUtil.getAssetOptimization`).
    {
        let a = Address::from_raw(contract);
        let mut acc = stores.accounts.get(&a).unwrap().unwrap();
        acc.asset_optimized = true;
        acc.asset_v2.clear();
        stores.accounts.put(&a, &acc).unwrap();
        asset_store.put(&a, b"1005074", 2_222_222).unwrap();
        asset_store.put(&a, b"1005157", 8_888_888).unwrap();
        asset_store.put(&a, b"1005155", 2_000_000).unwrap();
    }

    let out = run(&stores, caller, contract);
    assert!(matches!(out, VmOutcome::Success { .. }), "{out:?}");

    // The heir must exist (NOT pruned) and carry every swept token inline.
    let heir_acc = stores
        .accounts
        .get(&Address::from_raw(heir))
        .unwrap()
        .expect("fresh token-only heir survives commit (non-empty asset map is not pruned)");
    assert_eq!(heir_acc.asset_v2.get("1005074"), Some(&2_222_222));
    assert_eq!(heir_acc.asset_v2.get("1005157"), Some(&8_888_888));
    assert_eq!(heir_acc.asset_v2.get("1005155"), Some(&2_000_000));

    // The shell is destroyed; its inline asset map is gone with it.
    assert!(
        stores.accounts.get(&Address::from_raw(contract)).unwrap().is_none(),
        "dying shell account deleted at commit"
    );
}

/// A deposit shell is CREATE2-deployed IN THE SAME TX, and its
/// constructor immediately SELFDESTRUCTs to a fresh wallet. The dying
/// owner therefore has NO row in the committed `AccountStore` — it lives only
/// in the in-flight revm journal until the final commit.
///
/// java reads the owner from the in-flight `Repository`
/// (`getContractState().getAccount(owner)`), which sees the same-tx deployment,
/// so `Program.suicide` still runs `createAccountIfNotExist(obtainer)` and
/// persists the freshly-created (empty) beneficiary. Our host reads the
/// COMMITTED store, so it synthesizes the empty
/// account the in-flight Repository would return; without it the obtainer is
/// missing for later transactions.
///
/// The reproduction needs a NESTED deploy: a top-level factory contract (which
/// IS pre-installed in the store) runs a CREATE2 whose child's constructor
/// SELFDESTRUCTs to a fresh heir. Only the nested child is journal-only (the
/// `in_store=false` case); a top-level `execute_create` contract is pre-written
/// to the store before its constructor runs, so it would never hit the bail.
#[test]
fn same_tx_created_contract_suicide_persists_fresh_heir() {
    let stores = fresh_stores(false);
    // CREATE2 needs ALLOW_TVM_CONSTANTINOPLE (revm PETERSBURG); the suicide's
    // `createAccountIfNotExist` is gated on ALLOW_TVM_SOLIDITY_059 (java).
    stores.dynamic_properties.put_long(b"ALLOW_TVM_CONSTANTINOPLE", 1);
    stores.dynamic_properties.put_long(b"ALLOW_TVM_SOLIDITY_059", 1);
    let caller = tron_addr(0x11);
    let factory = tron_addr(0xf0);
    let heir = tron_addr(0xd1); // fresh GasFree wallet — NO store row
    install_caller(&stores, caller, 1_000_000_000);

    // The child's init code = its constructor: PUSH20 <heir-evm> SELFDESTRUCT.
    // It self-destructs before returning runtime, so the child is created and
    // destroyed within this one tx and never reaches the committed store.
    let mut child_init = vec![0x73u8]; // PUSH20
    child_init.extend_from_slice(&heir[1..]);
    child_init.push(0xff); // SELFDESTRUCT
    assert_eq!(child_init.len(), 22);

    // Factory runtime: place the 22-byte child init code at memory offset 0,
    // then CREATE2(value=0, offset=0, size=22, salt=0).
    //   PUSH32 <child_init left-aligned, right-padded to 32>  ; the init bytes
    //   PUSH1 0   MSTORE                                      ; mem[0..32]=word
    //   PUSH1 0   ; salt
    //   PUSH1 22  ; size
    //   PUSH1 0   ; offset
    //   PUSH1 0   ; value
    //   CREATE2
    //   STOP
    let mut word = [0u8; 32];
    word[..22].copy_from_slice(&child_init); // left-aligned, MSTORE keeps order
    let mut factory_runtime = vec![0x7fu8]; // PUSH32
    factory_runtime.extend_from_slice(&word);
    factory_runtime.extend_from_slice(&[
        0x60, 0x00, // PUSH1 0  (mem offset)
        0x52, // MSTORE
        0x60, 0x00, // PUSH1 0  (salt)
        0x60, 0x16, // PUSH1 22 (size)
        0x60, 0x00, // PUSH1 0  (offset)
        0x60, 0x00, // PUSH1 0  (value)
        0xf5, // CREATE2
        0x00, // STOP
    ]);
    install_contract(&stores, factory, factory_runtime, 0);

    let out = run(&stores, caller, factory);
    assert!(matches!(out, VmOutcome::Success { .. }), "{out:?}");

    // The fresh heir MUST exist after commit — java's createAccountIfNotExist
    // creates it and never prunes it; our synthetic-owner path must do the same.
    let heir_acc = stores
        .accounts
        .get(&Address::from_raw(heir))
        .unwrap()
        .expect("fresh heir of a same-tx (nested CREATE2) self-destructing contract must persist");
    assert_eq!(heir_acc.address, heir.to_vec());
    // Stamped with the head-block timestamp (java createNormalAccount).
    assert_eq!(heir_acc.create_time, 1_700_000_000_000);
}

/// A top-level `CreateSmartContract` whose constructor is `PUSH20 <heir>
/// SELFDESTRUCT` (mainnet, e.g. the deploys by TXS9qiSTmp5emt8NqCJe3Yt485sS9cpBX3
/// and tx 5edc2160…e764 at block 88,247,433).
///
/// java registers the contract with `putNewContract` before the constructor
/// runs, so `isNewContract` holds and `suicide2` takes the destroying path with
/// proposal #94 active too; `TransactionTrace.finalization` then removes the
/// account, code and contract rows. A mainnet state comparison at block
/// 88,671,735 found eleven such addresses still present in our state — account,
/// contract and ABI rows — and absent from java's.
fn deploy_that_destroys_itself_leaves_no_rows(restriction: bool) {
    let stores = fresh_stores(restriction);
    stores.dynamic_properties.put_long(b"ALLOW_TVM_CONSTANTINOPLE", 1);
    let caller = tron_addr(0x11);
    let heir = tron_addr(0xe1);
    install_caller(&stores, caller, 1_000_000_000);
    install_caller(&stores, heir, 5);

    let tx_id = [7u8; 32];
    let create = tron_proto::CreateSmartContract {
        owner_address: caller.to_vec(),
        new_contract: Some(tron_proto::SmartContract {
            origin_address: caller.to_vec(),
            bytecode: suicide_bytecode(heir),
            name: b"a".to_vec(),
            call_value: 1_000,
            abi: Some(Default::default()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let block = VmBlockEnv {
        block_number: 100,
        block_timestamp_ms: 1_700_000_000_000,
        ..Default::default()
    };
    let out = tron_tvm::execute::execute_create(&stores, block, &create, &tx_id, 1_000_000);
    assert!(matches!(out, VmOutcome::Success { .. }), "{out:?}");

    let deployed = Address::from_raw(tron_tvm::execute::derive_top_level_contract_address(
        &tx_id, &caller,
    ));
    assert!(
        stores.accounts.get(&deployed).unwrap().is_none(),
        "no account row may be left (restriction {restriction})"
    );
    assert!(
        stores.code.get(deployed.as_bytes()).unwrap().is_none(),
        "no code row may be left (restriction {restriction})"
    );
    assert!(
        stores.contracts.as_ref().unwrap().get(&deployed).unwrap().is_none(),
        "no contract row may be left (restriction {restriction})"
    );
    assert!(
        !stores.abi.as_ref().unwrap().contains(&deployed).unwrap(),
        "no ABI row may be left (restriction {restriction})"
    );
    assert_eq!(balance_of(&stores, heir), 5 + 1_000, "the heir receives the endowment");
}

/// java commits a transaction's storage cache (`commitStorageCache`) whether or
/// not the contract destroyed itself in it, and `deleteContract` afterwards
/// removes the account, code, contract and abi — never storage rows. So a slot
/// written by a contract that dies in the same transaction stays behind.
#[test]
fn storage_written_before_self_destruction_stays_behind() {
    let rows = mem();
    let mut stores = fresh_stores(true);
    stores.storage = Arc::new(tron_chainbase::StorageRowStore::new(rows.clone()));
    stores.dynamic_properties.put_long(b"ALLOW_TVM_CONSTANTINOPLE", 1);
    let caller = tron_addr(0x12);
    let heir = tron_addr(0xe2);
    install_caller(&stores, caller, 1_000_000_000);
    install_caller(&stores, heir, 5);

    // Constructor: SSTORE(0, 7), then SELFDESTRUCT(heir).
    let mut constructor = vec![0x60, 0x07, 0x60, 0x00, 0x55];
    constructor.extend_from_slice(&suicide_bytecode(heir));
    let create = tron_proto::CreateSmartContract {
        owner_address: caller.to_vec(),
        new_contract: Some(tron_proto::SmartContract {
            origin_address: caller.to_vec(),
            bytecode: constructor,
            name: b"a".to_vec(),
            abi: Some(Default::default()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let block = VmBlockEnv {
        block_number: 100,
        block_timestamp_ms: 1_700_000_000_000,
        ..Default::default()
    };
    let tx_id = [8u8; 32];
    let out = tron_tvm::execute::execute_create(&stores, block, &create, &tx_id, 1_000_000);
    assert!(matches!(out, VmOutcome::Success { .. }), "{out:?}");

    let deployed = Address::from_raw(tron_tvm::execute::derive_top_level_contract_address(
        &tx_id, &caller,
    ));
    assert!(stores.accounts.get(&deployed).unwrap().is_none(), "the contract is gone");
    let left: Vec<Vec<u8>> = rows.scan_prefix(&[]).unwrap().into_iter().map(|(_, v)| v).collect();
    let mut seven = vec![0u8; 32];
    seven[31] = 7;
    assert_eq!(left, vec![seven], "its one written slot is still stored");
}

#[test]
fn deploy_that_destroys_itself_leaves_no_rows_before_restriction() {
    deploy_that_destroys_itself_leaves_no_rows(false);
}

#[test]
fn deploy_that_destroys_itself_leaves_no_rows_under_restriction() {
    deploy_that_destroys_itself_leaves_no_rows(true);
}

// ---------------------------------------------------------------------------
// ALLOW_TVM_SOLIDITY_059 (#32): SELFDESTRUCT may not create its obtainer
// before the proposal activates.
//
// java `Program.suicide` calls `createAccountIfNotExist(getContractState(),
// obtainer)` — a no-op before #32 — and then `MUtil.transfer(.., balance)`.
// `MUtil.transfer` opens with `if (0 == amount) { return; }`, so the dying
// contract's balance decides which of three java outcomes applies:
//
//   balance > 0  → `VMUtils.validateForSmartContract` throws "no ToAccount";
//                  the catch yields a `TransferException` under
//                  ALLOW_TVM_CONSTANTINOPLE (#26), else a
//                  `BytecodeExecutionException`.
//   balance == 0 with ALLOW_TVM_TRANSFER_TRC10 → the transfer no-ops and
//                  `MUtil.transferAllToken` calls `importAllAsset()` on the
//                  obtainer's null `AccountCapsule` → NullPointerException.
//                  An NPE is not a `ContractValidateException`, so the local
//                  catch misses it and `VMActuator`'s `catch (Throwable)`
//                  spends all energy — always UNKNOWN, never TRANSFER_FAILED.
//   balance == 0 without TRC-10 → java SUCCEEDS, having never created the
//                  obtainer. Only the phantom row must not appear.
// ---------------------------------------------------------------------------

/// Stores modelling the pre-#32 era: no ALLOW_TVM_SOLIDITY_059, and none of the
/// later proposals (#52 freeze, #59 vote) that java's `ProposalUtil` makes
/// conditional on it. `trc10` toggles ALLOW_TVM_TRANSFER_TRC10 (#18) and
/// `constantinople` ALLOW_TVM_CONSTANTINOPLE (#26), both of which legitimately
/// predate #32.
fn pre_059_stores(trc10: bool, constantinople: bool) -> VmStores {
    let dynamic_properties = Arc::new(DynamicPropertiesStore::new(mem()));
    if trc10 {
        dynamic_properties.put_long(b"ALLOW_TVM_TRANSFER_TRC10", 1);
    }
    if constantinople {
        dynamic_properties.put_long(b"ALLOW_TVM_CONSTANTINOPLE", 1);
    }
    dynamic_properties.save_latest_block_header_timestamp(1_700_000_000_000);
    VmStores {
        accounts: Arc::new(AccountStore::new(mem())),
        code: Arc::new(CodeStore::new(mem())),
        storage: Arc::new(StorageRowStore::new(mem())),
        witnesses: Arc::new(WitnessStore::new(mem())),
        contract_state: Arc::new(ContractStateStore::new(mem())),
        dynamic_properties,
        delegated_resources: Arc::new(DelegatedResourceStore::new(mem())),
        delegated_resource_account_index: None,
        delegation: Arc::new(DelegationStore::new(mem())),
        block_index: None,
        contracts: Some(Arc::new(ContractStore::new(mem()))),
        votes: Some(Arc::new(VotesStore::new(mem()))),
        reward_vi: None,
        abi: Some(Arc::new(AbiStore::new(mem()))),
    }
}

/// Balance > 0 with #26 active: `MUtil.transfer` reaches
/// `validateForSmartContract`, which rejects the absent obtainer, and the catch
/// raises a `TransferException`. The transaction fails as TRANSFER_FAILED, the
/// heir is never created, and the contract row survives because all state is
/// unwound (no delete-account is recorded).
#[test]
fn suicide_absent_heir_pre_059_with_balance_transfer_failed() {
    let stores = pre_059_stores(true, true);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0xac);
    let heir = tron_addr(0xad); // never installed
    install_caller(&stores, caller, 1_000_000);
    install_contract(&stores, contract, suicide_bytecode(heir), 500_000);

    let out = run(&stores, caller, contract);
    let VmOutcome::TransferFailed { reason, energy_used } = out else {
        panic!("expected TransferFailed, got {out:?}");
    };
    assert_eq!(
        reason.to_string(),
        "transfer all token or transfer all trx failed in suicide: Validate InternalTransfer error, \
         no ToAccount. And not allowed to create an account in a smartContract."
    );
    assert!(
        energy_used < 1_000_000,
        "a TransferException is spend-all-exempt; got {energy_used}"
    );
    assert!(
        stores
            .accounts
            .get(&Address::from_raw(heir))
            .unwrap()
            .is_none(),
        "the heir must not be created before ALLOW_TVM_SOLIDITY_059"
    );
    assert!(
        stores
            .accounts
            .get(&Address::from_raw(contract))
            .unwrap()
            .is_some(),
        "the failed transaction is unwound, so the contract row survives"
    );
}

/// Balance 0 with TRC-10 active: java skips the transfer and NPEs inside
/// `MUtil.transferAllToken`. An NPE never reaches the
/// `allowTvmConstantinople` branch of the catch, so the result is the
/// spend-all UNKNOWN flavour even with #26 active.
#[test]
fn suicide_absent_heir_pre_059_zero_balance_trc10_on_spends_all() {
    let stores = pre_059_stores(true, true);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0xac);
    let heir = tron_addr(0xad); // never installed
    install_caller(&stores, caller, 1_000_000);
    install_contract(&stores, contract, suicide_bytecode(heir), 0);

    let out = run(&stores, caller, contract);
    let VmOutcome::Halt { reason, result, energy_used, .. } = out else {
        panic!("expected Halt, got {out:?}");
    };
    assert_eq!(reason.to_string(), "Unknown Exception");
    assert_eq!(
        result,
        tron_proto::transaction::result::ContractResult::Unknown,
        "an NPE is not a TransferException, so the result is UNKNOWN"
    );
    assert_eq!(energy_used, 1_000_000, "all energy is spent");
    assert!(
        stores
            .accounts
            .get(&Address::from_raw(heir))
            .unwrap()
            .is_none(),
        "the heir must not be created"
    );
    assert!(
        stores
            .accounts
            .get(&Address::from_raw(contract))
            .unwrap()
            .is_some(),
        "the failed transaction is unwound, so the contract row survives"
    );
}

/// Balance 0 with TRC-10 inactive: `MUtil.transfer` returns at `amount == 0`
/// and `transferAllToken` is never called, so java SUCCEEDS. The contract is
/// still destroyed; the only observable difference from the post-#32 era is
/// that the obtainer row is never written — the phantom-account case.
#[test]
fn suicide_absent_heir_pre_059_zero_balance_trc10_off_succeeds_without_creating_heir() {
    let stores = pre_059_stores(false, true);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0xac);
    let heir = tron_addr(0xad); // never installed
    install_caller(&stores, caller, 1_000_000);
    install_contract(&stores, contract, suicide_bytecode(heir), 0);

    let out = run(&stores, caller, contract);
    assert!(
        matches!(out, VmOutcome::Success { .. }),
        "expected Success, got {out:?}"
    );
    assert!(
        stores
            .accounts
            .get(&Address::from_raw(contract))
            .unwrap()
            .is_none(),
        "the dying contract is still destroyed"
    );
    assert!(
        stores
            .accounts
            .get(&Address::from_raw(heir))
            .unwrap()
            .is_none(),
        "no phantom row may be created for the never-created obtainer"
    );
}

/// The gate keys on the obtainer's EXISTENCE, not on the proposal alone: with
/// #32 off but the heir already installed, `createAccountIfNotExist` has
/// nothing to do and `validateForSmartContract` passes, so the inheritance
/// proceeds exactly as it always did.
#[test]
fn suicide_existing_heir_pre_059_unaffected() {
    let stores = pre_059_stores(true, true);
    let caller = tron_addr(0x11);
    let contract = tron_addr(0xac);
    let heir = tron_addr(0xad);
    install_caller(&stores, caller, 1_000_000);
    install_caller(&stores, heir, 5);
    install_contract(&stores, contract, suicide_bytecode(heir), 500_000);

    let out = run(&stores, caller, contract);
    assert!(
        matches!(out, VmOutcome::Success { .. }),
        "expected Success, got {out:?}"
    );
    assert_eq!(
        balance_of(&stores, heir),
        500_005,
        "the heir inherits the contract's whole balance"
    );
    assert!(
        stores
            .accounts
            .get(&Address::from_raw(contract))
            .unwrap()
            .is_none(),
        "the contract is destroyed"
    );
}

/// CALL(all the energy, `to`, no value, no input, no output), then `end`.
fn calling(to: [u8; 21], end: &[u8]) -> Vec<u8> {
    let mut code = [0x60, 0].repeat(5);
    code.push(0x73);
    code.extend_from_slice(&to[1..]);
    code.extend_from_slice(&[0x5a, 0xf1, 0x50]);
    code.extend_from_slice(end);
    code
}

/// The tokens of an account as its row lists them.
fn tokens(stores: &VmStores, addr: [u8; 21]) -> Vec<(String, i64)> {
    use tron_proto::wire::{read_field, Value};
    let row = stores.accounts.row(&Address::from_raw(addr)).unwrap().unwrap();
    let (mut rest, mut out) = (&row[..], Vec::new());
    while !rest.is_empty() {
        let (56, Value::Bytes(mut entry)) = read_field(&mut rest, 0).unwrap() else { continue };
        let Some((1, Value::Bytes(id))) = read_field(&mut entry, 1) else { panic!("no key") };
        let Some((2, Value::Varint(balance))) = read_field(&mut entry, 1) else { panic!("no value") };
        out.push((String::from_utf8(id.to_vec()).unwrap(), balance as i64));
    }
    out
}

/// Tokens that come to an account one after another.
fn give(stores: &VmStores, addr: [u8; 21], came: &[(&str, i64)]) {
    let address = Address::from_raw(addr);
    for (id, balance) in came {
        let mut account = stores.accounts.get(&address).unwrap().unwrap();
        account.asset_v2.insert(id.to_string(), *balance);
        stores.accounts.put(&address, &account).unwrap();
    }
}

fn listed(tokens: &[(&str, i64)]) -> Vec<(String, i64)> {
    tokens.iter().map(|(id, balance)| (id.to_string(), *balance)).collect()
}

/// java's `MUtil.transferAllToken` goes through the tokens as the contract's row lists
/// them, one of which nothing is left too: those the heir has stay in their places, the
/// others follow in that order.
#[test]
fn the_heir_lists_the_tokens_as_the_contract_did() {
    let held = [("1000184", 5), ("1000002", 0), ("1000323", 7), ("1000001", 9)];
    for (has, then) in [
        (&[][..], &held[..]),
        (
            &[("1000500", 1), ("1000323", 2)],
            &[("1000500", 1), ("1000323", 9), ("1000184", 5), ("1000002", 0), ("1000001", 9)],
        ),
    ] {
        let stores = fresh_stores(false);
        let (caller, contract, heir) = (tron_addr(0x11), tron_addr(0x22), tron_addr(0x33));
        install_caller(&stores, caller, 1_000_000);
        install_caller(&stores, heir, 5);
        install_contract(&stores, contract, suicide_bytecode(heir), 777);
        give(&stores, contract, &held);
        give(&stores, heir, has);

        let out = run(&stores, caller, contract);
        assert!(matches!(out, VmOutcome::Success { .. }), "{out:?}");
        assert_eq!(tokens(&stores, heir), listed(then));
    }
}

/// SELFDESTRUCT in a call that reverts leaves both rows as they were.
#[test]
fn a_reverted_selfdestruct_leaves_the_tokens_in_their_order() {
    let stores = fresh_stores(false);
    let (caller, contract, heir) = (tron_addr(0x11), tron_addr(0x22), tron_addr(0x33));
    let (outer, reverts) = (tron_addr(0x44), tron_addr(0x55));
    install_caller(&stores, caller, 1_000_000);
    install_caller(&stores, heir, 5);
    install_contract(&stores, contract, suicide_bytecode(heir), 777);
    install_contract(&stores, reverts, calling(contract, &[0x60, 0, 0x60, 0, 0xfd]), 0);
    install_contract(&stores, outer, calling(reverts, &[0]), 0);
    let (held, has) = ([("1000184", 5), ("1000002", 3)], [("1000500", 1), ("1000323", 2)]);
    give(&stores, contract, &held);
    give(&stores, heir, &has);

    let out = run(&stores, caller, outer);
    assert!(matches!(out, VmOutcome::Success { .. }), "{out:?}");
    assert_eq!(balance_of(&stores, contract), 777, "taken back");
    assert_eq!(tokens(&stores, contract), listed(&held));
    assert_eq!(tokens(&stores, heir), listed(&has));
}

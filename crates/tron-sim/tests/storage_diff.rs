//! What the storage diff says: the contract, the slot, the value before and
//! after, whichever key the chain's rules lay the row under.

use std::collections::BTreeMap;
use std::sync::Arc;

use tron_chainbase::{
    ContractStore, DynamicPropertiesStore, KvBackend, MemBackend, StorageRowStore,
};
use tron_crypto::address::Address;
use tron_proto::SmartContract;
use tron_sim::{
    run_bundle, AccountOverride, BlockSpec, CallSpec, CallStatus, DecodedStateDiff, DiffLevel,
    ForkBackends, ForkOverlay, OverrideSet, SimConfig, SimRequest, StorageDiff, StoragePlace,
};

/// The rules a row's key depends on: the oldest, proposal 99, proposal 102.
const RULES: [Option<&[u8]>; 3] =
    [None, Some(b"ALLOW_OPTIMIZE_TVM_STORAGE"), Some(b"ALLOW_OPTIMIZE_TVM_STORAGE_KEY")];

/// Stores the first word of the call's data in slot 0.
const STORE: [u8; 7] = [0x60, 0x00, 0x35, 0x60, 0x00, 0x55, 0x00];
/// Reads slot 0 and stops.
const READ: [u8; 5] = [0x60, 0x00, 0x54, 0x50, 0x00];

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

fn addr(n: u8) -> Address {
    let mut a = [0u8; 21];
    a[0] = 0x41;
    a[20] = n;
    Address::from_raw(a)
}

fn word(n: u8) -> [u8; 32] {
    let mut w = [0u8; 32];
    w[31] = n;
    w
}

/// A chain with one contract of its own rows.
struct Chain {
    storage: Arc<dyn KvBackend>,
    contracts: Arc<dyn KvBackend>,
    dyn_props: Arc<dyn KvBackend>,
    row: SmartContract,
}

impl Chain {
    fn new(rule: Option<&[u8]>, version: i32, trx_hash: Vec<u8>) -> Self {
        let chain = Self {
            storage: mem(),
            contracts: mem(),
            dyn_props: mem(),
            row: SmartContract { version, trx_hash, ..Default::default() },
        };
        ContractStore::new(chain.contracts.clone()).put(&addr(0x10), &chain.row).unwrap();
        if let Some(rule) = rule {
            DynamicPropertiesStore::new(chain.dyn_props.clone()).put_long(rule, 1);
        }
        chain
    }

    /// The key `slot` lies under: the newer one of 48 bytes or the older one.
    fn key(&self, slot: u8, newer: bool) -> Vec<u8> {
        let hash = StorageRowStore::addr_hash(&addr(0x10), &self.row.trx_hash);
        match newer {
            true => StorageRowStore::new_row_key(&hash, &word(slot)).to_vec(),
            false => StorageRowStore::compose_key_with_addr_hash(
                &hash,
                &word(slot),
                self.row.version == 1,
            )
            .to_vec(),
        }
    }

    fn hold(&self, slot: u8, newer: bool, value: u8) {
        self.storage.put(&self.key(slot, newer), &word(value)).unwrap();
    }

    fn fork(&self) -> ForkOverlay {
        let fb = ForkBackends {
            accounts: mem(),
            code: mem(),
            storage: self.storage.clone(),
            witnesses: mem(),
            contract_state: mem(),
            dyn_props: self.dyn_props.clone(),
            delegated_resources: mem(),
            delegation: mem(),
            contracts: self.contracts.clone(),
            votes: Some(mem()),
            abi: Some(mem()),
            block_index: Some(mem()),
        };
        ForkOverlay::new(&fb, None).unwrap()
    }
}

/// Gives the contract `code` and calls it once with each of `data`.
fn request(code: &[u8], state: Option<BTreeMap<[u8; 32], [u8; 32]>>, data: &[u8]) -> SimRequest {
    let mut overrides = OverrideSet::default();
    overrides
        .accounts
        .insert(addr(0x10), AccountOverride { code: Some(code.to_vec()), state, ..Default::default() });
    overrides
        .accounts
        .insert(addr(0x11), AccountOverride { balance: Some(1_000_000_000), ..Default::default() });
    let calls = data
        .iter()
        .map(|n| CallSpec::Trigger {
            from: addr(0x11),
            to: addr(0x10),
            value: 0,
            data: word(*n).to_vec(),
            energy: Some(1_000_000),
            token_id: 0,
            token_value: 0,
        })
        .collect();
    SimRequest {
        blocks: vec![BlockSpec { overrides, calls }],
        return_state_diff: DiffLevel::PerCall,
        ..Default::default()
    }
}

/// The diff of the whole request and that of each call.
fn run(fork: &mut ForkOverlay, req: &SimRequest) -> (DecodedStateDiff, Vec<Vec<StorageDiff>>) {
    let res = run_bundle(fork, req, &SimConfig::default(), [0; 16], None).unwrap();
    let calls = &res.blocks[0].calls;
    assert!(calls.iter().all(|c| c.status == CallStatus::Success), "{calls:?}");
    let each = calls.iter().map(|c| c.state_diff.clone().unwrap().storage).collect();
    (res.state_diff.unwrap(), each)
}

fn changed(place: StoragePlace, before: u8, after: u8) -> StorageDiff {
    StorageDiff { contract: Some(addr(0x10)), place, before: word(before), after: word(after) }
}

fn slot(slot: u8, before: u8, after: u8) -> StorageDiff {
    changed(StoragePlace::Slot(word(slot)), before, after)
}

#[test]
fn a_change_is_told_by_contract_and_slot() {
    // An ordinary contract, one made by CREATE2, one of the first version.
    for (version, trx_hash) in [(0, vec![]), (0, vec![0xab; 32]), (1, vec![])] {
        for rule in RULES {
            // Nothing there yet; a row under the older key; under the newer one.
            for held in [None, Some(false), Some(true)] {
                if held == Some(true) && rule.is_none() {
                    continue;
                }
                let chain = Chain::new(rule, version, trx_hash.clone());
                let before = if let Some(newer) = held {
                    chain.hold(0, newer, 5);
                    5
                } else {
                    0
                };
                let mut fork = chain.fork();
                let (all, each) = run(&mut fork, &request(&STORE, None, &[7, 9, 9, 0]));
                let case = format!("version {version}, rule {rule:?}, held {held:?}");
                assert_eq!(
                    each,
                    [vec![slot(0, before, 7)], vec![slot(0, 7, 9)], vec![], vec![slot(0, 9, 0)]],
                    "{case}"
                );
                let expected = if before == 0 { vec![] } else { vec![slot(0, before, 0)] };
                assert_eq!(all.storage, expected, "{case}");
            }
        }
    }
}

#[test]
fn a_row_moved_to_the_newer_key_is_no_change() {
    for rule in RULES {
        let chain = Chain::new(rule, 0, vec![]);
        chain.hold(0, false, 5);
        let (all, _) = run(&mut chain.fork(), &request(&READ, None, &[0]));
        assert_eq!(all.storage, [], "{rule:?}");
        // Proposal 99 moves a row that is only read; the others leave it.
        let moved = rule == Some(b"ALLOW_OPTIMIZE_TVM_STORAGE");
        assert_eq!(all.raw.storage.len(), if moved { 2 } else { 0 }, "{rule:?}");
    }
}

#[test]
fn rows_a_state_override_removes_are_told_by_their_key() {
    for rule in RULES {
        let chain = Chain::new(rule, 0, vec![]);
        let newer = rule.is_some();
        chain.hold(1, false, 5);
        chain.hold(2, newer, 6);
        chain.hold(4, false, 8);
        // The new storage names slot 1 again, so that one is told by its slot.
        let state = BTreeMap::from([(word(1), word(9)), (word(3), word(7))]);
        let (all, _) = run(&mut chain.fork(), &request(&READ, Some(state), &[0]));
        let mut removed = [(chain.key(2, newer), 6), (chain.key(4, false), 8)];
        removed.sort();
        let expected = [
            slot(1, 5, 9),
            slot(3, 0, 7),
            changed(StoragePlace::Row(removed[0].0.clone()), removed[0].1, 0),
            changed(StoragePlace::Row(removed[1].0.clone()), removed[1].1, 0),
        ];
        assert_eq!(all.storage, expected, "{rule:?}");
    }
}

#[test]
fn what_was_taken_back_is_no_change() {
    for rule in RULES {
        let chain = Chain::new(rule, 0, vec![]);
        chain.hold(0, false, 5);
        let mut fork = chain.fork();
        run(&mut fork, &request(&STORE, None, &[7]));
        let point = fork.checkpoint();
        run(&mut fork, &request(&STORE, None, &[8]));
        assert_eq!(fork.cumulative_diff().unwrap().slots, [slot(0, 5, 8)], "{rule:?}");
        fork.revert_to(point);
        assert_eq!(fork.cumulative_diff().unwrap().slots, [slot(0, 5, 7)], "{rule:?}");
    }
}

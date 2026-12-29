//! Which inner calls leave a row in `internal_transactions`, and what is in it:
//! those java-tron's `Program.callToAddress` and `createContractImpl` record.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tron_chainbase::{
    AccountStore, CodeStore, ContractStateStore, DelegatedResourceStore, DelegationStore,
    DynamicPropertiesStore, KvBackend, KvError, MemBackend, StorageRowStore, WitnessStore,
};
use tron_crypto::address::Address;
use tron_proto::{Account, InternalTransaction, TriggerSmartContract};
use tron_tvm::database::code_hash;
use tron_tvm::execute::{execute_trigger_with_trace_tx_id, VmBlockEnv, VmOutcome, VmStores};

const CALL: u8 = 0xf1;
const CALLCODE: u8 = 0xf2;
const DELEGATECALL: u8 = 0xf4;
const STATICCALL: u8 = 0xfa;
const SENDER: [u8; 21] = tron(0xa0);
const PROXY: [u8; 21] = tron(0xb0);
const LOGIC: [u8; 21] = tron(0xc0);
const HOLDER: [u8; 21] = tron(0xd0);
/// The transaction whose inner calls these are.
const ROOT: [u8; 32] = [7; 32];

const fn tron(byte: u8) -> [u8; 21] {
    let mut address = [byte; 21];
    address[0] = 0x41;
    address
}
fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}
fn stores() -> VmStores {
    stores_with(mem())
}
fn stores_with(properties: Arc<dyn KvBackend>) -> VmStores {
    let dynamic_properties = Arc::new(DynamicPropertiesStore::new(properties));
    dynamic_properties.put_long(b"ALLOW_TVM_SOLIDITY_059", 1);
    VmStores {
        dynamic_properties,
        accounts: Arc::new(AccountStore::new(mem())),
        code: Arc::new(CodeStore::new(mem())),
        storage: Arc::new(StorageRowStore::new(mem())),
        witnesses: Arc::new(WitnessStore::new(mem())),
        contract_state: Arc::new(ContractStateStore::new(mem())),
        delegated_resources: Arc::new(DelegatedResourceStore::new(mem())),
        delegated_resource_account_index: None,
        delegation: Arc::new(DelegationStore::new(mem())),
        block_index: None,
        contracts: None,
        votes: None,
        reward_vi: None,
        abi: None,
    }
}
fn install(stores: &VmStores, address: [u8; 21], code: Vec<u8>, balance: i64) {
    let hash = code_hash(&code);
    stores.code.put(hash.as_slice(), &code).unwrap();
    let account = Account {
        address: address.to_vec(),
        balance,
        code_hash: hash.as_slice().to_vec(),
        code,
        ..Default::default()
    };
    stores.accounts.put(&Address::from_raw(address), &account).unwrap();
}
/// One call without data; its answer stays on the stack.
fn call(op: u8, to: &[u8], value: u8) -> Vec<u8> {
    let mut code = vec![0x60, 0, 0x60, 0, 0x60, 0, 0x60, 0]; // no output, no input
    if matches!(op, CALL | CALLCODE) {
        code.extend([0x60, value]);
    }
    code.push(0x5f + to.len() as u8); // PUSHn
    code.extend(to);
    code.extend([0x61, 0xff, 0xff, op]); // 65535 of Energy
    code
}
/// The rows of a call of `PROXY`, whose code is `code`.
fn rows(stores: &VmStores, code: Vec<u8>, balance: i64) -> Vec<InternalTransaction> {
    install(stores, SENDER, vec![], 1_000_000);
    install(stores, PROXY, code, balance);
    let trigger = TriggerSmartContract {
        owner_address: SENDER.to_vec(),
        contract_address: PROXY.to_vec(),
        ..Default::default()
    };
    let block = VmBlockEnv { block_number: 1, block_timestamp_ms: 1_700_000_000_000, ..Default::default() };
    let (outcome, rows, _) = execute_trigger_with_trace_tx_id(stores, block, &trigger, 1_000_000, ROOT);
    assert!(matches!(outcome, VmOutcome::Success { .. }), "{outcome:?}");
    rows.iter().map(|row| row.to_proto()).collect()
}
/// A row under `parent`, the hash of the call that made it, with this number and
/// this input.
fn row_of(parent: &[u8], nonce: u8, input: &[u8], from: [u8; 21], to: [u8; 21], sun: i64) -> InternalTransaction {
    let numbers = [&sun.to_be_bytes()[..], &[0, 0, 0, 0, 0, 0, 0, nonce]].concat();
    InternalTransaction {
        hash: tron_crypto::hash::keccak256(&[parent, &to, input, &numbers].concat()).to_vec(),
        caller_address: from.to_vec(),
        transfer_to_address: to.to_vec(),
        call_value_info: vec![tron_proto::internal_transaction::CallValueInfo {
            call_value: sun,
            ..Default::default()
        }],
        note: b"call".to_vec(),
        ..Default::default()
    }
}

#[test]
fn a_proxy_is_on_both_sides_of_its_delegatecall() {
    let stores = stores();
    // What the logic calls, the proxy calls.
    install(&stores, LOGIC, call(STATICCALL, &HOLDER[1..], 0), 0);
    install(&stores, HOLDER, vec![0], 0);
    let found = rows(&stores, call(DELEGATECALL, &LOGIC[1..], 0), 0);
    let first = row_of(&ROOT, 1, &[], PROXY, PROXY, 0);
    let second = row_of(&first.hash, 2, &[], PROXY, HOLDER, 0);
    assert_eq!(found, [first, second]);
}

#[test]
fn a_precompile_leaves_no_row() {
    let mut code = call(STATICCALL, &[1], 0);
    code.extend(call(CALL, &[4], 0));
    code.extend(call(DELEGATECALL, &[2], 0));
    assert_eq!(rows(&stores(), code, 0), []);
}

/// Counts how often the settings of the virtual machine are read as a whole, by one
/// of them that nothing else asks for.
#[derive(Default)]
struct Settings {
    rows: MemBackend,
    read: AtomicUsize,
}
impl KvBackend for Settings {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        if key == b"ALLOW_TVM_BLOB" {
            self.read.fetch_add(1, Ordering::SeqCst);
        }
        self.rows.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.rows.delete(key)
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.rows.scan_all()
    }
}

/// The settings are read once for a transaction, however many contracts it calls.
/// Only the address of a precompile asks for them again: it is one or not as its
/// proposal says.
#[test]
fn a_call_of_a_contract_does_not_read_the_settings() {
    // The rows of four calls of `to`, and how often the settings were read.
    let of = |to: &[u8], solidity_059: i64| {
        let settings = Arc::new(Settings::default());
        let stores = stores_with(settings.clone());
        stores.dynamic_properties.put_long(b"ALLOW_TVM_SOLIDITY_059", solidity_059);
        install(&stores, HOLDER, vec![0], 0);
        let code = [CALL, CALLCODE, DELEGATECALL, STATICCALL].iter().flat_map(|op| call(*op, to, 0)).collect();
        (rows(&stores, code, 0).len(), settings.read.load(Ordering::SeqCst))
    };
    // `BatchValidateSign` is there by ALLOW_TVM_SOLIDITY_059.
    let (contract, precompile, not_yet) = (of(&HOLDER[1..], 1), of(&[9], 1), of(&[9], 0));
    let all = format!("a contract {contract:?}, a precompile {precompile:?}, not one yet {not_yet:?}");
    assert_eq!((contract.0, precompile.0, not_yet.0), (4, 0, 4), "rows: {all}");
    assert!(precompile.1 > 1 && not_yet.1 > 1, "{all}");
    assert_eq!(contract.1, 1, "{all}");
}

#[test]
fn a_call_beyond_the_balance_leaves_no_row() {
    let stores = stores();
    install(&stores, HOLDER, vec![0], 0);
    let mut code = call(CALL, &HOLDER[1..], 6);
    code.extend(call(CALL, &HOLDER[1..], 5));
    code.extend([0x60, 0, 0x60, 0, 0x60, 9, 0xf0]); // CREATE with 9 sun
    assert_eq!(rows(&stores, code, 5), [row_of(&ROOT, 1, &[], PROXY, HOLDER, 5)]);
}

/// The input of a call is in its hash, a creation has no receiver there, and what
/// was refused has no number.
#[test]
fn a_hash_is_of_the_parent_the_receiver_the_input_the_value_and_the_number() {
    let stores = stores();
    // The logic writes three bytes into its memory and calls the holder with them.
    let mut logic = vec![0x62, 0xaa, 0xbb, 0xcc, 0x60, 0, 0x52]; // MSTORE(0, 0xaabbcc)
    logic.extend([0x60, 0, 0x60, 0, 0x60, 3, 0x60, 29, 0x60, 0, 0x73]);
    logic.extend(&HOLDER[1..]);
    logic.extend([0x61, 0xff, 0xff, CALL]);
    install(&stores, LOGIC, logic, 0);
    install(&stores, HOLDER, vec![0], 0);
    let mut code = call(CALL, &LOGIC[1..], 2);
    code.extend(call(CALL, &HOLDER[1..], 9)); // beyond the balance
    // The constructor is one byte, STOP, from memory that is zero.
    code.extend([0x60, 1, 0x60, 0, 0x60, 3, 0xf0]); // CREATE with 3 sun
    code.extend(call(CALL, &HOLDER[1..], 0));
    code.push(0x73);
    code.extend(&HOLDER[1..]);
    code.push(0xff); // SELFDESTRUCT
    let found = rows(&stores, code, 6);

    let outer = row_of(&ROOT, 1, &[], PROXY, LOGIC, 2);
    let inner = row_of(&outer.hash, 2, &[0xaa, 0xbb, 0xcc], LOGIC, HOLDER, 0);
    let created = InternalTransaction {
        hash: tron_crypto::hash::keccak256(
            &[&ROOT[..], &[0], &3i64.to_be_bytes(), &3i64.to_be_bytes()].concat(),
        )
        .to_vec(),
        note: b"create".to_vec(),
        ..row_of(&[], 0, &[], PROXY, found[2].transfer_to_address.clone().try_into().unwrap(), 3)
    };
    let last = row_of(&ROOT, 4, &[], PROXY, HOLDER, 0);
    let destroyed = InternalTransaction { note: b"suicide".to_vec(), ..row_of(&ROOT, 5, &[], PROXY, HOLDER, 1) };
    assert_eq!(found, [outer, inner, created, last, destroyed]);
}

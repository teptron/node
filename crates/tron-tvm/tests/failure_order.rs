//! Which failure java-tron names when an instruction fails, in what words, and
//! what is charged.
//!
//! `VM.play` looks at one instruction in a fixed order: is it enabled, has the
//! stack its operands and room for its result, does the memory it asks for fit
//! (`EnergyCost.checkMemorySize`, while the price is worked out), and only then
//! is there energy for the whole price. The block carries the name of the
//! failure (`contractRet`), and a node that names another one refuses the block.
//! The penalty of a contract with a factor is counted when the price is taken,
//! so not for an instruction that failed before.
//!
//! What is expected here is worked out from `OperationRegistry`, `EnergyCost` and
//! the messages in `Program`, or is the receipt of a block of Nile.

use std::sync::Arc;

use tron_chainbase::{
    AccountStore, CodeStore, ContractStateStore, DelegatedResourceStore, DelegationStore,
    DynamicPropertiesStore, KvBackend, MemBackend, StorageRowStore, WitnessStore,
};
use tron_crypto::address::Address;
use tron_proto::transaction::result::ContractResult;
use tron_proto::{Account, ContractState, CreateSmartContract, SmartContract, TriggerSmartContract};
use tron_tvm::database::code_hash;
use tron_tvm::execute::{execute_create_with_trace, execute_trigger_with_trace, OutOfTime, VmBlockEnv, VmOutcome, VmStores};

const OWNER: u8 = 0xa0;
/// The contract that is called.
const ROOT: u8 = 0xc0;
/// One it may call.
const INNER: u8 = 0xc1;

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

fn address(fill: u8) -> [u8; 21] {
    let mut address = [fill; 21];
    address[0] = 0x41;
    address
}

/// Everything java's table can have, with the restriction of SELFDESTRUCT.
const PROPOSALS: &[&[u8]] = &[
    b"ALLOW_TVM_CONSTANTINOPLE",
    b"ALLOW_TVM_SOLIDITY_059",
    b"ALLOW_TVM_ISTANBUL",
    b"ALLOW_TVM_LONDON",
    b"ALLOW_TVM_SHANGHAI",
    b"ALLOW_TVM_CANCUN",
    b"ALLOW_TVM_BLOB",
    b"ALLOW_TVM_OSAKA",
    b"ALLOW_TVM_TRANSFER_TRC10",
    b"ALLOW_TVM_FREEZE",
    b"ALLOW_TVM_VOTE",
    b"ALLOW_TVM_COMPATIBLE_EVM",
    b"ALLOW_TVM_SELFDESTRUCT_RESTRICTION",
    b"ALLOW_HIGHER_LIMIT_FOR_MAX_CPU_TIME_OF_ONE_TX",
    b"ALLOW_ENERGY_ADJUSTMENT",
    b"ALLOW_MULTI_SIGN",
    b"UNFREEZE_DELAY_DAYS",
    b"ALLOW_DYNAMIC_ENERGY",
];

struct Rig {
    stores: VmStores,
}

/// What a call ended with.
#[derive(Debug)]
struct End {
    /// The failure; `None` if the call returned or reverted.
    failure: Option<ContractResult>,
    /// java's words for it.
    text: String,
    outcome: VmOutcome,
    penalty: u64,
}

impl Rig {
    fn new(proposals: &[&[u8]]) -> Self {
        let dynamic_properties = Arc::new(DynamicPropertiesStore::new(mem()));
        for name in proposals {
            dynamic_properties.put_long(name, 1);
        }
        let rig = Self {
            stores: VmStores {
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
                contracts: None,
                votes: None,
                reward_vi: None,
                abi: None,
            },
        };
        rig.account(OWNER, &[]);
        rig
    }

    fn account(&self, fill: u8, code: &[u8]) {
        let mut account =
            Account { address: address(fill).to_vec(), balance: 1_000_000_000, ..Default::default() };
        if !code.is_empty() {
            let hash = code_hash(code);
            self.stores.code.put(hash.as_slice(), code).unwrap();
            account.code = code.to_vec();
            account.code_hash = hash.as_slice().to_vec();
        }
        self.stores.accounts.put(&Address::from_raw(address(fill)), &account).unwrap();
    }

    /// A contract whose instructions cost half as much again.
    fn contract(&self, fill: u8, code: &[u8], factor: i64) {
        self.account(fill, code);
        let state = ContractState { energy_factor: factor, ..Default::default() };
        self.stores.contract_state.put(&Address::from_raw(address(fill)), &state).unwrap();
    }

    fn usage(&self, fill: u8) -> i64 {
        self.stores.contract_state.get(&Address::from_raw(address(fill))).unwrap().unwrap().energy_usage
    }

    /// Calls the root contract.
    fn call(&self, energy: u64) -> End {
        self.call_that(None, energy)
    }

    /// Calls the root contract, and the block may say that the call ran out of time.
    fn call_that(&self, out_of_time: Option<OutOfTime>, energy: u64) -> End {
        let used = self.usage(ROOT);
        let trigger = TriggerSmartContract {
            owner_address: address(OWNER).to_vec(),
            contract_address: address(ROOT).to_vec(),
            ..Default::default()
        };
        let block = VmBlockEnv {
            block_number: 100,
            block_timestamp_ms: 1_700_000_000_000,
            out_of_time,
            ..Default::default()
        };
        let accounts = || {
            [OWNER, ROOT, 1].map(|fill| self.stores.accounts.get(&Address::from_raw(address(fill))).unwrap())
        };
        let before = accounts();
        let (outcome, _, penalty) = execute_trigger_with_trace(&self.stores, block, &trigger, energy);
        let (failure, text) = match &outcome {
            VmOutcome::Halt { reason, result, energy_used, .. } => {
                assert_eq!(*energy_used, energy, "a halt takes all the energy");
                (Some(*result), reason.to_string())
            }
            VmOutcome::TransferFailed { reason, .. } => {
                (Some(ContractResult::TransferFailed), reason.to_string())
            }
            _ => (None, String::new()),
        };
        if failure.is_some() {
            assert_eq!(accounts(), before, "a failed call leaves the accounts as they were");
            assert_eq!(self.usage(ROOT), used, "nor does it count for the contract's factor");
        }
        End { failure, text, outcome, penalty }
    }

    /// Deploys with the constructor `code`: its failure and java's words for it.
    fn create_that(&self, out_of_time: Option<OutOfTime>, code: &[u8], energy: u64) -> (Option<ContractResult>, String) {
        let create = CreateSmartContract {
            owner_address: address(OWNER).to_vec(),
            new_contract: Some(SmartContract {
                origin_address: address(OWNER).to_vec(),
                bytecode: code.to_vec(),
                origin_energy_limit: 1,
                ..Default::default()
            }),
            ..Default::default()
        };
        let block = VmBlockEnv {
            block_number: 100,
            block_timestamp_ms: 1_700_000_000_000,
            out_of_time,
            ..Default::default()
        };
        match execute_create_with_trace(&self.stores, block, &create, &[7; 32], energy).0 {
            VmOutcome::Halt { reason, result, .. } => (Some(result), reason.to_string()),
            VmOutcome::TransferFailed { reason, .. } => (Some(ContractResult::TransferFailed), reason.to_string()),
            VmOutcome::Success { .. } | VmOutcome::Revert { .. } => (None, String::new()),
            other => panic!("{other:?}"),
        }
    }
}

/// Runs `code` in a contract with `factor` under all the proposals.
fn run(code: &[u8], energy: u64, factor: i64) -> End {
    let rig = Rig::new(PROPOSALS);
    rig.contract(ROOT, code, factor);
    rig.call(energy)
}

/// `PUSH32 value`.
fn push32(value: [u8; 32]) -> Vec<u8> {
    [&[0x7f][..], &value].concat()
}

/// `PUSH32 value` with `value` in the lowest bytes.
fn push(value: u64) -> Vec<u8> {
    let mut word = [0; 32];
    word[24..].copy_from_slice(&value.to_be_bytes());
    push32(word)
}

/// An instruction of java's table: words it takes and leaves, and its price when
/// all it takes are ones and the memory is empty.
struct Op {
    code: u8,
    name: String,
    takes: usize,
    leaves: usize,
    price: u64,
    /// The proposal without which it is not in the table.
    proposal: Option<&'static [u8]>,
}

fn table() -> Vec<Op> {
    let mut ops = Vec::new();
    let mut add = |proposal: Option<&'static [u8]>, rows: &[(u8, &str, usize, usize, u64)]| {
        for &(code, name, takes, leaves, price) in rows {
            ops.push(Op { code, name: name.into(), takes, leaves, price, proposal });
        }
    };
    // One word of memory costs 3, two cost 6; a word copied 3, one hashed 6.
    add(None, &[
        (0x00, "STOP", 0, 0, 0),
        (0x01, "ADD", 2, 1, 3),
        (0x02, "MUL", 2, 1, 5),
        (0x03, "SUB", 2, 1, 3),
        (0x04, "DIV", 2, 1, 5),
        (0x05, "SDIV", 2, 1, 5),
        (0x06, "MOD", 2, 1, 5),
        (0x07, "SMOD", 2, 1, 5),
        (0x08, "ADDMOD", 3, 1, 8),
        (0x09, "MULMOD", 3, 1, 8),
        (0x0a, "EXP", 2, 1, 10 + 10),
        (0x0b, "SIGNEXTEND", 2, 1, 5),
        (0x10, "LT", 2, 1, 3),
        (0x11, "GT", 2, 1, 3),
        (0x12, "SLT", 2, 1, 3),
        (0x13, "SGT", 2, 1, 3),
        (0x14, "EQ", 2, 1, 3),
        (0x15, "ISZERO", 1, 1, 3),
        (0x16, "AND", 2, 1, 3),
        (0x17, "OR", 2, 1, 3),
        (0x18, "XOR", 2, 1, 3),
        (0x19, "NOT", 1, 1, 3),
        (0x1a, "BYTE", 2, 1, 3),
        (0x20, "SHA3", 2, 1, 30 + 3 + 6),
        (0x30, "ADDRESS", 0, 1, 2),
        (0x31, "BALANCE", 1, 1, 20),
        (0x32, "ORIGIN", 0, 1, 2),
        (0x33, "CALLER", 0, 1, 2),
        (0x34, "CALLVALUE", 0, 1, 2),
        (0x35, "CALLDATALOAD", 1, 1, 3),
        (0x36, "CALLDATASIZE", 0, 1, 2),
        (0x37, "CALLDATACOPY", 3, 0, 3 + 3),
        (0x38, "CODESIZE", 0, 1, 2),
        (0x39, "CODECOPY", 3, 0, 3 + 3),
        (0x3a, "GASPRICE", 0, 1, 2),
        (0x3b, "EXTCODESIZE", 1, 1, 20),
        (0x3c, "EXTCODECOPY", 4, 0, 20 + 3 + 3),
        (0x3d, "RETURNDATASIZE", 0, 1, 2),
        (0x3e, "RETURNDATACOPY", 3, 0, 3 + 3),
        (0x40, "BLOCKHASH", 1, 1, 20),
        (0x41, "COINBASE", 0, 1, 2),
        (0x42, "TIMESTAMP", 0, 1, 2),
        (0x43, "NUMBER", 0, 1, 2),
        (0x44, "DIFFICULTY", 0, 1, 2),
        (0x45, "GASLIMIT", 0, 1, 2),
        (0x50, "POP", 1, 0, 2),
        (0x51, "MLOAD", 1, 1, 1 + 6),
        (0x52, "MSTORE", 2, 0, 1 + 6),
        (0x53, "MSTORE8", 2, 0, 1 + 3),
        (0x54, "SLOAD", 1, 1, 50),
        (0x55, "SSTORE", 2, 0, 20_000),
        (0x56, "JUMP", 1, 0, 8),
        (0x57, "JUMPI", 2, 0, 10),
        (0x58, "PC", 0, 1, 2),
        (0x59, "MSIZE", 0, 1, 2),
        (0x5a, "GAS", 0, 1, 2),
        (0x5b, "JUMPDEST", 0, 0, 1),
        (0xf0, "CREATE", 3, 1, 32_000 + 3),
        (0xf1, "CALL", 7, 1, 40 + 9_000 + 25_000 + 3),
        (0xf2, "CALLCODE", 7, 1, 40 + 9_000 + 3),
        (0xf3, "RETURN", 2, 0, 3),
        (0xf4, "DELEGATECALL", 6, 1, 40 + 3),
        (0xfa, "STATICCALL", 6, 1, 40 + 3),
        (0xfd, "REVERT", 2, 0, 3),
        (0xff, "SUICIDE", 1, 0, 5_000 + 25_000),
    ]);
    for n in 1..=32 {
        add(None, &[(0x5f + n, &format!("PUSH{n}"), 0, 1, 3)]);
    }
    for n in 1..=16 {
        let words = usize::from(n);
        add(None, &[(0x7f + n, &format!("DUP{n}"), words, words + 1, 3)]);
        add(None, &[(0x8f + n, &format!("SWAP{n}"), words + 1, words + 1, 3)]);
    }
    for n in 0..=4 {
        let price = 375 * (1 + u64::from(n)) + 8 + 3;
        add(None, &[(0xa0 + n, &format!("LOG{n}"), 2 + usize::from(n), 0, price)]);
    }
    add(Some(b"ALLOW_TVM_CONSTANTINOPLE"), &[
        (0x1b, "SHL", 2, 1, 3),
        (0x1c, "SHR", 2, 1, 3),
        (0x1d, "SAR", 2, 1, 3),
        (0x3f, "EXTCODEHASH", 1, 1, 400),
        (0xf5, "CREATE2", 4, 1, 32_000 + 3 + 6),
    ]);
    add(Some(b"ALLOW_TVM_ISTANBUL"), &[(0x46, "CHAINID", 0, 1, 2), (0x47, "SELFBALANCE", 0, 1, 5)]);
    add(Some(b"ALLOW_TVM_LONDON"), &[(0x48, "BASEFEE", 0, 1, 2)]);
    add(Some(b"ALLOW_TVM_SHANGHAI"), &[(0x5f, "PUSH0", 0, 1, 2)]);
    add(Some(b"ALLOW_TVM_CANCUN"), &[
        (0x5c, "TLOAD", 1, 1, 100),
        (0x5d, "TSTORE", 2, 0, 100),
        (0x5e, "MCOPY", 3, 0, 3 + 3 + 3),
    ]);
    add(Some(b"ALLOW_TVM_BLOB"), &[(0x49, "BLOBHASH", 1, 1, 3), (0x4a, "BLOBBASEFEE", 0, 1, 2)]);
    add(Some(b"ALLOW_TVM_OSAKA"), &[(0x1e, "CLZ", 1, 1, 5)]);
    add(Some(b"ALLOW_TVM_TRANSFER_TRC10"), &[
        (0xd0, "CALLTOKEN", 8, 1, 40 + 9_000 + 25_000 + 3),
        (0xd1, "TOKENBALANCE", 2, 1, 20),
        (0xd2, "CALLTOKENVALUE", 0, 1, 2),
        (0xd3, "CALLTOKENID", 0, 1, 2),
    ]);
    add(Some(b"ALLOW_TVM_SOLIDITY_059"), &[(0xd4, "ISCONTRACT", 1, 1, 20)]);
    add(Some(b"ALLOW_TVM_FREEZE"), &[
        (0xd5, "FREEZE", 3, 1, 20_000 + 25_000),
        (0xd6, "UNFREEZE", 2, 1, 20_000),
        (0xd7, "FREEZEEXPIRETIME", 2, 1, 50),
    ]);
    // Two arrays of one element, each with its length: 64 bytes from byte 1.
    add(Some(b"ALLOW_TVM_VOTE"), &[
        (0xd8, "VOTEWITNESS", 4, 1, 30_000 + 9),
        (0xd9, "WITHDRAWREWARD", 0, 1, 20_000),
    ]);
    add(Some(b"UNFREEZE_DELAY_DAYS"), &[
        (0xda, "FREEZEBALANCEV2", 2, 1, 10_000),
        (0xdb, "UNFREEZEBALANCEV2", 2, 1, 10_000),
        (0xdc, "CANCELALLUNFREEZEV2", 0, 1, 10_000),
        (0xdd, "WITHDRAWEXPIREUNFREEZE", 0, 1, 10_000),
        (0xde, "DELEGATERESOURCE", 3, 1, 10_000),
        (0xdf, "UNDELEGATERESOURCE", 3, 1, 10_000),
    ]);
    ops
}

/// `n` times PUSH1 1, then the instruction.
fn after_ones(n: usize, op: u8) -> Vec<u8> {
    let mut code = [0x60, 1].repeat(n);
    code.push(op);
    code
}

/// The energy the ones take, and the penalty in it.
fn ones(n: usize, factor: i64) -> (u64, u64) {
    let each = scaled(3, factor);
    (n as u64 * each, n as u64 * (each - 3))
}

fn scaled(price: u64, factor: i64) -> u64 {
    price * (10_000 + factor as u64) / 10_000
}

const NO_ACCOUNT: &str = "Validate InternalTransfer error, no ToAccount. \
     And not allowed to create an account in a smartContract.";
const NO_ACCOUNT_FOR_A_TOKEN: &str = "Validate InternalTransfer error, no ToAccount. \
     And not allowed to create account in smart contract.";

/// `Program.Exception` of a RETURNDATACOPY where nothing was returned.
fn no_return_data(offset: u64, size: u64) -> String {
    format!("Illegal RETURNDATACOPY arguments: offset ({offset:064x}) + size ({size:064x}) > RETURNDATASIZE (0)")
}

/// `Program.spendEnergy`, and with a factor `Program.spendEnergyWithPenalty`.
fn no_energy(op: &Op, factor: i64, used: u64, left: u64) -> String {
    let (name, price) = (&op.name, op.price);
    let whole = scaled(price, factor);
    let head = format!("Not enough energy for '{name}' operation executing: ");
    if matches!(op.code, 0xd0 | 0xf1 | 0xf2 | 0xf4 | 0xfa) {
        return format!("{head}opEnergy[{whole}], programEnergy[{left}]");
    }
    let penalty = if factor > 0 { format!(" penaltyEnergy[{}],", whole - price) } else { String::new() };
    let limit = used + left;
    format!("{head}curInvokeEnergyLimit[{limit}], curOpEnergy[{price}],{penalty} usedEnergy[{used}]")
}

fn report(wrong: Vec<String>) {
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Every instruction with too few operands, with no room for what it leaves, and
/// with one unit of energy less than its price; with the whole price it runs.
#[test]
fn every_instruction_is_looked_at_in_the_order_of_java() {
    let mut wrong = Vec::new();
    for op in table() {
        for factor in [0, 3_333, 5_000] {
            let mut check = |what: &str, end: End, java: Option<ContractResult>, text: &str, penalty: u64| {
                if end.failure != java || end.text != text || end.penalty != penalty {
                    wrong.push(format!(
                        "{} {what}, factor {factor}: java {java:?} {text:?} penalty {penalty}, ours {end:?}",
                        op.name
                    ));
                }
            };
            if op.takes > 0 {
                let (energy, penalty) = ones(op.takes - 1, factor);
                let end = run(&after_ones(op.takes - 1, op.code), energy, factor);
                let text = format!("Expected stack size {} but actual {};", op.takes, op.takes - 1);
                check("with too few operands", end, Some(ContractResult::StackTooSmall), &text, penalty);
            }
            if op.leaves > op.takes {
                let (energy, penalty) = ones(1024, factor);
                let end = run(&after_ones(1024, op.code), energy, factor);
                let text = "Expected: overflow 1024 elements stack limit";
                check("on a full stack", end, Some(ContractResult::StackTooLarge), text, penalty);
            }
            let (energy, penalty) = ones(op.takes, factor);
            let price = scaled(op.price, factor);
            if price > 0 {
                let end = run(&after_ones(op.takes, op.code), energy + price - 1, factor);
                let text = no_energy(&op, factor, energy, price - 1);
                check("one unit short", end, Some(ContractResult::OutOfEnergy), &text, penalty);
            }
            let end = run(&after_ones(op.takes, op.code), energy + price, factor);
            let no_token = "validateForSmartContract failure:not valid token id".to_string();
            let (ends_with, text) = match op.name.as_str() {
                "JUMP" | "JUMPI" => {
                    let text = "Operation with pc isn't 'JUMPDEST': PC[1];".into();
                    (Some(ContractResult::BadJumpDestination), text)
                }
                // There is no return data; the arrays have no lengths; the token
                // is none a contract can name; TRX cannot go to a precompile that
                // has no account.
                "RETURNDATACOPY" => (Some(ContractResult::Unknown), no_return_data(1, 1)),
                "VOTEWITNESS" => {
                    let text = "TVM VoteWitness: memory array length do not match length parameter!".into();
                    (Some(ContractResult::Unknown), text)
                }
                "TOKENBALANCE" => (Some(ContractResult::Unknown), no_token),
                "CALL" => (Some(ContractResult::Unknown), "transfer failure".into()),
                "CALLTOKEN" => (Some(ContractResult::TransferFailed), no_token),
                _ => (None, String::new()),
            };
            check("with its price", end, ends_with, &text, penalty + price - op.price);
        }
    }
    report(wrong);
}

/// A byte that is no instruction, or one whose proposal is not on, is refused
/// before anything else is looked at.
#[test]
fn an_instruction_that_is_not_enabled_is_named_first() {
    let ops = table();
    let mut wrong = Vec::new();
    let mut check = |what: String, proposals: &[&[u8]], code: u8| {
        let rig = Rig::new(proposals);
        rig.contract(ROOT, &[code], 5_000);
        let end = rig.call(0);
        let text = format!("Invalid operation code: opCode[{code:02x}];");
        if end.failure != Some(ContractResult::IllegalOperation) || end.text != text || end.penalty != 0 {
            wrong.push(format!("{what}: {end:?}"));
        }
    };
    for code in 0..=0xffu8 {
        if !ops.iter().any(|op| op.code == code) {
            check(format!("0x{code:02x}"), PROPOSALS, code);
        }
    }
    for op in ops.iter().filter(|op| op.proposal.is_some()) {
        check(op.name.clone(), &[b"ALLOW_DYNAMIC_ENERGY"], op.code);
    }
    report(wrong);
}

/// Instructions with more than one thing wrong, and those java stops only after
/// it has taken their price.
#[test]
fn the_failure_named_is_the_first_java_looks_for() {
    use ContractResult::{BadJumpDestination, OutOfEnergy, OutOfMemory, TransferFailed, Unknown};
    let huge = push32([0xff; 32]);
    // The last byte of memory there can be, and one more than there can be.
    let end = push(3 * 1024 * 1024);
    let beyond = push(3 * 1024 * 1024 + 1);
    let positive = push32([0x7f; 32]);
    let one = push(1);
    let zero = push(0);
    let nothing = no_return_data(1, 0);
    let one_byte = no_return_data(0, 1);
    // 98,304 words of memory, and 6 for each word hashed.
    let all = "Not enough energy for 'SHA3' operation executing: \
               curInvokeEnergyLimit[6], curOpEnergy[19759134], usedEnergy[6]";
    let copy = "Not enough energy for 'RETURNDATACOPY' operation executing: \
                curInvokeEnergyLimit[14], curOpEnergy[6], usedEnergy[9]";
    let create = "Not enough energy for 'CREATE' operation executing: \
                  curInvokeEnergyLimit[32008], curOpEnergy[32000], usedEnergy[9]";
    let log = "Not enough energy for 'LOG0' operation executing: opEnergy[25165832], programEnergy[1000]";
    let no_long = "BigInteger out of long range";
    let no_token = "validateForSmartContract failure:not valid token id";
    // Operands from the last to the first, energy beyond them, java's failure, its
    // words ("" of an OutOfMemoryException, which names the instruction) and the
    // price it has taken.
    let cases: Vec<(&str, Vec<&Vec<u8>>, u8, u64, ContractResult, &str, u64)> = vec![
        ("SHA3 beyond the memory", vec![&beyond, &zero], 0x20, 0, OutOfMemory, "", 0),
        ("SHA3 of all the memory", vec![&end, &zero], 0x20, 0, OutOfEnergy, all, 0),
        ("SHA3 of any size", vec![&huge, &huge], 0x20, 0, OutOfMemory, "", 0),
        ("CALLDATACOPY beyond", vec![&beyond, &zero, &zero], 0x37, 0, OutOfMemory, "", 0),
        ("CODECOPY beyond", vec![&huge, &zero, &zero], 0x39, 0, OutOfMemory, "", 0),
        ("EXTCODECOPY beyond", vec![&one, &zero, &end, &zero], 0x3c, 0, OutOfMemory, "", 0),
        ("MCOPY from beyond", vec![&one, &end, &zero], 0x5e, 0, OutOfMemory, "", 0),
        ("MCOPY to beyond", vec![&one, &zero, &end], 0x5e, 0, OutOfMemory, "", 0),
        ("MLOAD beyond", vec![&huge], 0x51, 0, OutOfMemory, "", 0),
        ("MSTORE beyond", vec![&one, &huge], 0x52, 0, OutOfMemory, "", 0),
        ("MSTORE8 beyond", vec![&one, &end], 0x53, 0, OutOfMemory, "", 0),
        ("RETURN beyond", vec![&beyond, &zero], 0xf3, 0, OutOfMemory, "", 0),
        ("REVERT beyond", vec![&huge, &huge], 0xfd, 0, OutOfMemory, "", 0),
        ("CREATE beyond", vec![&beyond, &zero, &one], 0xf0, 0, OutOfMemory, "", 0),
        ("CREATE2 beyond", vec![&zero, &huge, &zero, &one], 0xf5, 0, OutOfMemory, "", 0),
        ("CALL with input beyond", vec![&zero, &zero, &beyond, &zero, &one, &one, &one], 0xf1, 0, OutOfMemory, "", 0),
        ("CALL with output beyond", vec![&beyond, &zero, &one, &zero, &one, &one, &one], 0xf1, 0, OutOfMemory, "", 0),
        ("STATICCALL beyond", vec![&huge, &zero, &zero, &zero, &one, &one], 0xfa, 0, OutOfMemory, "", 0),
        ("VOTEWITNESS beyond", vec![&huge, &one, &zero, &one], 0xd8, 0, OutOfMemory, "", 0),
        ("VOTEWITNESS of any length", vec![&zero, &huge, &zero, &zero], 0xd8, 0, OutOfMemory, "", 0),
        // Nothing is needed for a size of zero, wherever it is.
        ("RETURNDATACOPY of nothing beyond", vec![&zero, &one, &huge], 0x3e, 0, Unknown, &nothing, 0),
        // LOG compares the energy with 8 for each byte before it looks at the memory.
        ("LOG0 of too much", vec![&beyond, &zero], 0xa0, 1_000, OutOfEnergy, log, 0),
        ("LOG0 of a size whose price is no long", vec![&huge, &zero], 0xa0, 1_000, Unknown, no_long, 0),
        ("LOG0 far away", vec![&one, &end], 0xa0, 8, OutOfMemory, "", 0),
        // Taken, and then found wrong.
        ("JUMP to nowhere", vec![&huge], 0x56, 8, BadJumpDestination, "Operation with pc isn't 'JUMPDEST': PC[-1];", 8),
        ("RETURNDATACOPY of what is not there, short", vec![&one, &zero, &zero], 0x3e, 5, OutOfEnergy, copy, 0),
        ("RETURNDATACOPY of what is not there", vec![&one, &zero, &zero], 0x3e, 6, Unknown, &one_byte, 6),
        ("CREATE with more than a long, short", vec![&zero, &zero, &huge], 0xf0, 31_999, OutOfEnergy, create, 0),
        ("CREATE with more than a long", vec![&zero, &zero, &huge], 0xf0, 32_000, Unknown, no_long, 32_000),
        ("CALLCODE with more than a long", vec![&zero, &zero, &zero, &zero, &huge, &one, &zero], 0xf2, 9_040, Unknown, no_long, 9_040),
        ("TOKENBALANCE of no long", vec![&zero, &positive], 0xd1, 20, TransferFailed, no_token, 20),
    ];
    let mut wrong = Vec::new();
    let ops = table();
    for (what, operands, op, energy, java, text, taken) in cases {
        let name = &ops.iter().find(|known| known.code == op).unwrap().name;
        let text = match text {
            "" => format!("Out of Memory when '{name}' operation executing"),
            text => text.to_string(),
        };
        let code = [operands.iter().flat_map(|word| word.iter().copied()).collect(), vec![op]].concat();
        let before = operands.len() as u64;
        let end = run(&code, 3 * before + energy, 0);
        if end.failure != Some(java) || end.text != text {
            wrong.push(format!("{what}: java {java:?} {text:?}, ours {end:?}"));
        }
        // The penalty of what was taken, and of nothing else.
        let energy = 4 * before + energy * 3 / 2;
        let end = run(&code, energy, 5_000);
        if end.failure != Some(java) || end.penalty != before + taken / 2 {
            wrong.push(format!("{what}, factor: java {java:?} penalty {}, ours {end:?}", before + taken / 2));
        }
    }
    report(wrong);
}

/// The size of an array of votes wraps round 2^256 before Osaka: java asks for no
/// memory, takes the price and finds that the length is not the one in memory.
#[test]
fn the_size_of_an_array_of_votes_wraps_before_osaka() {
    // 32 x length + 32 is 2^256.
    let mut length = [0xff; 32];
    length[0] = 0x07;
    let zero = push(0);
    let code = [&zero[..], &zero, &zero, &push32(length), &[0xd8]].concat();
    let before: Vec<&[u8]> = PROPOSALS.iter().copied().filter(|name| *name != b"ALLOW_TVM_OSAKA").collect();
    for (proposals, java) in
        [(&before[..], ContractResult::Unknown), (PROPOSALS, ContractResult::OutOfMemory)]
    {
        let rig = Rig::new(proposals);
        rig.contract(ROOT, &code, 0);
        assert_eq!(rig.call(12 + 30_003).failure, Some(java));
    }
}

/// STATICCALL to the inner contract with `energy`, then the end.
fn static_call(energy: u64) -> Vec<u8> {
    let zero = push(0);
    let mut to = [0; 32];
    to[12..].fill(INNER);
    [&zero[..], &zero, &zero, &zero, &push32(to), &push(energy), &[0xfa]].concat()
}

/// In a static call java takes the price of an instruction that writes and only
/// then refuses it. The call ends without a failure: that of an inner one is its
/// own, and only takes its energy.
#[test]
fn an_instruction_refused_in_a_static_call_is_paid_for() {
    let mut wrong = Vec::new();
    let writers = [
        "SSTORE", "TSTORE", "LOG0", "LOG4", "CREATE", "CREATE2", "CALL", "CALLTOKEN", "SUICIDE",
        "FREEZE", "UNFREEZE", "VOTEWITNESS", "WITHDRAWREWARD", "FREEZEBALANCEV2",
        "UNFREEZEBALANCEV2", "CANCELALLUNFREEZEV2", "WITHDRAWEXPIREUNFREEZE", "DELEGATERESOURCE",
        "UNDELEGATERESOURCE",
    ];
    for op in table().into_iter().filter(|op| writers.contains(&op.name.as_str())) {
        let (ones_energy, ones_penalty) = ones(op.takes, 5_000);
        let price = scaled(op.price, 5_000);
        for (short, taken) in [(1, 0), (0, price - op.price)] {
            let given = ones_energy + price - short;
            let rig = Rig::new(PROPOSALS);
            rig.contract(ROOT, &static_call(given), 0);
            rig.contract(INNER, &after_ones(op.takes, op.code), 5_000);
            let end = rig.call(1_000_000);
            let VmOutcome::Success { energy_used, .. } = end.outcome else {
                wrong.push(format!("{}: {end:?}", op.name));
                continue;
            };
            // The six operands and STATICCALL itself.
            if energy_used != 18 + 40 + given
                || end.penalty != ones_penalty + taken
                || rig.usage(INNER) != 0
                || rig.usage(ROOT) != 58
            {
                wrong.push(format!(
                    "{} {short} short: penalty {} for {}, energy {energy_used} for {}, usage {} and {}",
                    op.name, end.penalty, ones_penalty + taken, 58 + given, rig.usage(INNER), rig.usage(ROOT),
                ));
            }
        }
    }
    report(wrong);
}

/// What a contract has used counts when it returns or reverts, not when it fails.
#[test]
fn only_a_frame_that_ends_counts_for_the_factor() {
    for (what, inner, ends) in [
        ("returns", vec![0x60, 1, 0x50], true),
        ("reverts", vec![0x60, 0, 0x60, 0, 0xfd], false),
        ("fails", vec![0x60, 1, 0x01], false),
    ] {
        let rig = Rig::new(PROPOSALS);
        rig.contract(ROOT, &static_call(1_000), 0);
        rig.contract(INNER, &inner, 5_000);
        let end = rig.call(1_000_000);
        assert_eq!(end.failure, None, "{what}");
        assert_eq!(rig.usage(INNER) > 0, ends, "{what}: {end:?}");
        assert_eq!(rig.usage(ROOT), 58, "{what}");
    }
}

/// A word with the address of a contract.
fn push_address(fill: u8) -> Vec<u8> {
    let mut to = [0; 32];
    to[12..].fill(fill);
    push32(to)
}

/// The words of receipts of Nile, for the same energy and the same instruction.
#[test]
fn the_words_are_those_of_the_receipts_of_nile() {
    // A slot written for 20,000, 658 times PUSH1 POP, one PUSH1, the slot again.
    let mut sstore = vec![0x60, 1, 0x60, 1, 0x55];
    sstore.extend([0x60, 1, 0x50].repeat(658));
    sstore.extend([0x60, 1, 0x60, 1, 0x60, 1, 0x55]);
    for (code, energy, text) in [
        (
            sstore,
            26_435,
            "Not enough energy for 'SSTORE' operation executing: curInvokeEnergyLimit[26435], \
             curOpEnergy[5000], usedEnergy[23305]",
        ),
        (
            vec![0x36],
            0,
            "Not enough energy for 'CALLDATASIZE' operation executing: curInvokeEnergyLimit[0], \
             curOpEnergy[2], usedEnergy[0]",
        ),
        (
            vec![0x60, 0x80, 0x60, 0x40, 0x52],
            10,
            "Not enough energy for 'MSTORE' operation executing: curInvokeEnergyLimit[10], \
             curOpEnergy[10], usedEnergy[6]",
        ),
    ] {
        let end = run(&code, energy, 0);
        assert_eq!((end.failure, end.text.as_str()), (Some(ContractResult::OutOfEnergy), text));
    }
}

/// A slot that has a value costs 5,000, also when this transaction gave it none.
#[test]
fn the_price_told_for_a_slot_is_that_of_its_value() {
    let rig = Rig::new(PROPOSALS);
    rig.contract(ROOT, &after_ones(2, 0x55), 0);
    let text = |price: u64, left: u64| {
        format!(
            "Not enough energy for 'SSTORE' operation executing: curInvokeEnergyLimit[{}], \
             curOpEnergy[{price}], usedEnergy[6]",
            6 + left
        )
    };
    for left in [0, 4_999, 5_000, 19_999] {
        assert_eq!(rig.call(6 + left).text, text(20_000, left));
    }
    assert_eq!(rig.call(6 + 20_000).failure, None);
    for left in [0, 4_999] {
        assert_eq!(rig.call(6 + left).text, text(5_000, left));
    }
    assert_eq!(rig.call(6 + 5_000).failure, None);

    // A zero this transaction has written is a value as well.
    let code = [&[0x60, 0, 0x60, 1, 0x55][..], &after_ones(2, 0x55)].concat();
    let end = run(&code, 5_012 + 4_999, 0);
    let written = "Not enough energy for 'SSTORE' operation executing: curInvokeEnergyLimit[10011], \
                   curOpEnergy[5000], usedEnergy[5012]";
    assert_eq!(end.text, written);
    assert_eq!(run(&code, 5_012 + 5_000, 0).failure, None);
}

/// A transfer that java's checks refuse: a `TransferException` since
/// `ALLOW_TVM_CONSTANTINOPLE`, another failure in other words before.
#[test]
fn a_refused_transfer_is_told_as_java_tells_it() {
    use ContractResult::{TransferFailed, Unknown};
    const TOKEN: u64 = 1_000_001;
    let absent = 0xdd;
    let zero = push(0);
    let huge = push32([0xff; 32]);
    let one = push(1);
    let call = |to: Vec<u8>, value: &[u8]| {
        [&zero[..], &zero, &zero, &zero, value, &to, &zero, &[0xf1]].concat()
    };
    let call_token = |to: Vec<u8>, token: u64| {
        [&zero[..], &zero, &zero, &zero, &push(token), &one, &to, &zero, &[0xd0]].concat()
    };
    let token_balance = |token: &[u8]| [&push_address(ROOT), token, &[0xd1]].concat();
    let refused = |why: &str| format!("validateForSmartContract failure:{why}");
    let trx = |why: &str| (TransferFailed, format!("transfer trx failed: {why}"));
    let trc10 = |why: &str| (TransferFailed, format!("transfer trc10 failed: {why}"));
    let to_itself = "Cannot transfer TRX to yourself.";
    let token_to_itself = "Cannot transfer asset to yourself.";
    let no_long = || (Unknown, "BigInteger out of long range".to_string());
    let no_token = refused("not valid token id");
    // The code, what java says since the proposal and what before.
    let cases = [
        ("TRX to itself", call(push_address(ROOT), &one), trx(to_itself), (Unknown, refused(to_itself))),
        ("TRX to nobody", call(push_address(absent), &one), trx(NO_ACCOUNT), (Unknown, refused(NO_ACCOUNT))),
        (
            "too much TRX",
            call(push_address(INNER), &huge),
            (TransferFailed, "endowment out of long range".to_string()),
            no_long(),
        ),
        ("too much TRX to a precompile", call(one.clone(), &huge), no_long(), no_long()),
        (
            "a token to itself",
            call_token(push_address(ROOT), TOKEN),
            trc10(token_to_itself),
            (Unknown, refused(token_to_itself)),
        ),
        (
            "a token to nobody",
            call_token(push_address(absent), TOKEN),
            trc10(NO_ACCOUNT_FOR_A_TOKEN),
            (Unknown, refused(NO_ACCOUNT_FOR_A_TOKEN)),
        ),
        (
            "a token to a precompile without an account",
            call_token(one.clone(), TOKEN),
            (Unknown, refused(NO_ACCOUNT_FOR_A_TOKEN)),
            (Unknown, refused(NO_ACCOUNT_FOR_A_TOKEN)),
        ),
        (
            "no token",
            call_token(push_address(INNER), 1_000_000),
            (TransferFailed, no_token.clone()),
            (Unknown, no_token.clone()),
        ),
        (
            "the balance of no token",
            token_balance(&push(1_000_000)),
            (Unknown, no_token.clone()),
            (Unknown, no_token.clone()),
        ),
        (
            "the balance of a token whose number is no long",
            // It is read with its sign.
            token_balance(&push32([0x7f; 32])),
            (TransferFailed, no_token.clone()),
            no_long(),
        ),
    ];
    let mut wrong = Vec::new();
    for constantinople in [true, false] {
        let mut proposals: Vec<&[u8]> = vec![b"ALLOW_TVM_TRANSFER_TRC10", b"ALLOW_MULTI_SIGN"];
        if constantinople {
            proposals.push(b"ALLOW_TVM_CONSTANTINOPLE");
        }
        for (what, code, since, before) in &cases {
            let rig = Rig::new(&proposals);
            rig.contract(ROOT, code, 0);
            rig.account(INNER, &[]);
            let root = Address::from_raw(address(ROOT));
            let mut account = rig.stores.accounts.get(&root).unwrap().unwrap();
            account.asset_v2.insert(TOKEN.to_string(), 5);
            rig.stores.accounts.put(&root, &account).unwrap();
            let end = rig.call(100_000);
            let (failure, text) = if constantinople { since } else { before };
            if end.failure != Some(*failure) || &end.text != text {
                wrong.push(format!("{what}, {constantinople}: java {failure:?} {text:?}, ours {end:?}"));
            }
        }
    }
    report(wrong);
}

/// What a nested call failed of is not told: the transaction ends as its first
/// call does.
#[test]
fn only_the_first_call_s_failure_is_told() {
    // The words of STATICCALL's result alone are too few for ADD.
    for (what, after, failure, text) in [
        ("returns", vec![], None, ""),
        ("fails", vec![0x01], Some(ContractResult::StackTooSmall), "Expected stack size 2 but actual 1;"),
        ("reverts", vec![0x60, 0, 0x60, 0, 0xfd], None, ""),
    ] {
        let rig = Rig::new(PROPOSALS);
        rig.contract(ROOT, &[static_call(1_000), after].concat(), 0);
        rig.contract(INNER, &[0xfe], 0);
        let end = rig.call(100_000);
        assert_eq!((end.failure, end.text.as_str()), (failure, text), "{what}");
        assert_eq!(matches!(end.outcome, VmOutcome::Revert { .. }), what == "reverts");
    }
}

/// An instruction pays for its parts one after another here. Whichever it has no energy
/// for, nothing of it is paid, and what was paid before it stays paid, with the penalty.
#[test]
fn what_was_paid_before_a_failed_instruction_stays_paid() {
    // PUSH1 2, PUSH1 2, EXP, POP: 28, and with a third more, rounded down each time, 34.
    let factor = 3_333;
    let paid = [0x60, 2, 0x60, 2, 0x0a, 0x50];
    let mut wrong = Vec::new();
    for op in table().into_iter().filter(|op| op.price > 3) {
        let (energy, penalty) = ones(op.takes, factor);
        assert_eq!(penalty, 0, "3 and a third of it is 3");
        let whole = scaled(op.price, factor);
        let code = [&paid[..], &after_ones(op.takes, op.code)].concat();
        for left in [whole / 4, whole / 2, whole * 3 / 4, whole - 1] {
            let end = run(&code, 34 + energy + left, factor);
            let text = no_energy(&op, factor, 34 + energy, left);
            if end.failure != Some(ContractResult::OutOfEnergy) || end.text != text || end.penalty != 6 {
                wrong.push(format!("{} with {left} of {whole}: java {text:?}, ours {end:?}", op.name));
            }
        }
    }
    report(wrong);
}

/// A call that a block of another node records as OUT_OF_TIME: java stops it at the
/// first look at its clock, after the price of the first instruction, unless it fails
/// before that. With ALLOW_ENERGY_ADJUSTMENT it looks once more when the call has ended.
#[test]
fn a_call_out_of_time_is_stopped_where_java_first_looks_at_the_clock() {
    let ops = table();
    let without = |name: &[u8]| -> Vec<&'static [u8]> { PROPOSALS.iter().copied().filter(|of| *of != name).collect() };
    let every = without(b"ALLOW_ENERGY_ADJUSTMENT");
    let mut wrong = Vec::new();
    for (proposals, all, last_look) in [
        (&every[..], true, false),
        (&[&b"ALLOW_DYNAMIC_ENERGY"[..]][..], false, false),
        (PROPOSALS, true, true),
    ] {
        for code in 0..=0xffu8 {
            let op = ops.iter().find(|op| op.code == code && (all || op.proposal.is_none()));
            for factor in [0, 3_333, 5_000] {
                // The energy, what java throws without the last look, its words and the penalty.
                let cases: Vec<(u64, ContractResult, String, u64)> = match op {
                    None => {
                        let text = format!("Invalid operation code: opCode[{code:02x}];");
                        vec![(100, ContractResult::IllegalOperation, text, 0)]
                    }
                    Some(op) if op.takes > 0 => {
                        let text = format!("Expected stack size {} but actual 0;", op.takes);
                        vec![(100_000, ContractResult::StackTooSmall, text, 0)]
                    }
                    Some(op) => {
                        let whole = scaled(op.price, factor);
                        let text = format!("CPU timeout for '{}' operation executing", op.name);
                        let stopped = (whole, ContractResult::OutOfTime, text, whole - op.price);
                        let short = whole.checked_sub(1).map(|left| {
                            (left, ContractResult::OutOfEnergy, no_energy(op, factor, 0, left), 0)
                        });
                        [Some(stopped), short].into_iter().flatten().collect()
                    }
                };
                for (energy, mut java, mut text, penalty) in cases {
                    if last_look && java != ContractResult::OutOfTime {
                        java = ContractResult::OutOfTime;
                        let begun = op.map_or("STOP", |op| &op.name);
                        text = format!("CPU timeout for '{begun}(TX_LAST_OP)' operation executing");
                    }
                    let rig = Rig::new(proposals);
                    rig.contract(ROOT, &[code], factor);
                    let end = rig.call_that(Some(OutOfTime::AnothersBlock), energy);
                    if end.failure != Some(java) || end.text != text || end.penalty != penalty {
                        wrong.push(format!(
                            "0x{code:02x} with {energy}, factor {factor}: java {java:?} {text:?} penalty {penalty}, ours {end:?}"
                        ));
                    }
                    // In its own block java does not look at the call at all.
                    let end = rig.call_that(Some(OutOfTime::OwnBlock), energy);
                    let own = (Some(ContractResult::OutOfTime), "Already Time Out", 0);
                    if (end.failure, end.text.as_str(), end.penalty) != own {
                        wrong.push(format!("0x{code:02x} with {energy}, factor {factor}, own block: {end:?}"));
                    }
                }
            }
        }
    }
    report(wrong);
}

/// Each instruction follows a proposal of its own (`OperationRegistry`), whatever else is on:
/// with one proposal alone and with all but one, as the first instruction of a call and of a
/// constructor, whether the block says that it ran out of time or nothing.
#[test]
fn an_instruction_is_there_by_its_own_proposal_alone() {
    let ops: Vec<Op> = table().into_iter().filter(|op| op.proposal.is_some()).collect();
    let mut gates: Vec<&[u8]> = ops.iter().filter_map(|op| op.proposal).collect();
    gates.dedup();
    assert_eq!(gates.len(), 12);
    let mut sets: Vec<Vec<&[u8]>> = gates.iter().map(|gate| vec![*gate]).collect();
    sets.extend(gates.iter().map(|without| gates.iter().copied().filter(|gate| gate != without).collect()));
    let mut wrong = Vec::new();
    for (set, last_look) in sets.iter().flat_map(|set| [(set, false), (set, true)]) {
        let mut proposals = set.clone();
        if last_look {
            proposals.push(b"ALLOW_ENERGY_ADJUSTMENT");
        }
        for op in &ops {
            let there = set.contains(&op.proposal.unwrap());
            // The energy, and what java throws without a look at the clock; `None`: it gets to it.
            let mut cases = Vec::new();
            if !there {
                let text = format!("Invalid operation code: opCode[{:02x}];", op.code);
                cases.push((0, Some((ContractResult::IllegalOperation, text.clone()))));
                cases.push((100_000, Some((ContractResult::IllegalOperation, text))));
            } else if op.takes > 0 {
                let text = format!("Expected stack size {} but actual 0;", op.takes);
                cases.push((100_000, Some((ContractResult::StackTooSmall, text))));
            } else {
                cases.push((op.price - 1, Some((ContractResult::OutOfEnergy, no_energy(op, 0, 0, op.price - 1)))));
                cases.push((op.price, None));
            }
            for ((energy, java), create, recorded) in cases
                .iter()
                .flat_map(|case| [(case, false, false), (case, false, true), (case, true, false), (case, true, true)])
            {
                let rig = Rig::new(&proposals);
                let out_of_time = recorded.then_some(OutOfTime::AnothersBlock);
                let (failure, text) = if create {
                    rig.create_that(out_of_time, &[op.code], *energy)
                } else {
                    rig.contract(ROOT, &[op.code], 0);
                    let end = rig.call_that(out_of_time, *energy);
                    (end.failure, end.text)
                };
                let java = match java {
                    _ if recorded && last_look && java.is_some() => {
                        let begun = if there { &op.name } else { "STOP" };
                        let text = format!("CPU timeout for '{begun}(TX_LAST_OP)' operation executing");
                        Some((ContractResult::OutOfTime, text))
                    }
                    None if recorded => {
                        let text = format!("CPU timeout for '{}' operation executing", op.name);
                        Some((ContractResult::OutOfTime, text))
                    }
                    java => java.clone(),
                };
                let as_java = match &java {
                    Some((failed, words)) => failure == Some(*failed) && text == *words,
                    // It has begun; what it does then is not looked at here.
                    None => !matches!(failure, Some(ContractResult::IllegalOperation | ContractResult::OutOfEnergy)),
                };
                if !as_java {
                    let on: Vec<_> = proposals.iter().map(|name| String::from_utf8_lossy(name)).collect();
                    wrong.push(format!(
                        "{} with {energy}, create {create}, recorded {recorded}, {on:?}: java {java:?}, ours {failure:?} {text:?}",
                        op.name
                    ));
                }
            }
        }
    }
    report(wrong);
}

/// A contract without code has no machine, so there is no clock to look at either.
#[test]
fn a_call_of_no_code_does_not_run_out_of_time() {
    for out_of_time in [None, Some(OutOfTime::AnothersBlock), Some(OutOfTime::OwnBlock)] {
        let rig = Rig::new(PROPOSALS);
        rig.contract(ROOT, &[], 5_000);
        let end = rig.call_that(out_of_time, 1_000);
        assert!(matches!(end.outcome, VmOutcome::Success { energy_used: 0, .. }), "{out_of_time:?}: {end:?}");
    }
}

/// The factor of a contract that cannot be read is not taken for none: the run says
/// that the store is at fault. When it can be read again the call goes as ever.
#[test]
fn a_dynamic_energy_row_that_cannot_be_read_is_a_fault_of_the_store() {
    let rows = mem();
    let mut rig = Rig::new(PROPOSALS);
    rig.stores.contract_state = Arc::new(ContractStateStore::new(rows.clone()));
    rig.contract(INNER, &[0x60, 1, 0x50], 5_000);
    rig.contract(ROOT, &[&static_call(1_000)[..], &[0x50]].concat(), 5_000);
    let trigger = TriggerSmartContract {
        owner_address: address(OWNER).to_vec(),
        contract_address: address(ROOT).to_vec(),
        ..Default::default()
    };
    for of in [ROOT, INNER] {
        let row = rows.get(&address(of)).unwrap().unwrap();
        for out_of_time in [None, Some(OutOfTime::AnothersBlock)] {
            // Stopped at its first instruction the call does not get to the inner contract.
            if of == INNER && out_of_time.is_some() {
                continue;
            }
            rows.put(&address(of), &[0xff]).unwrap();
            let block = VmBlockEnv { block_number: 100, out_of_time, ..Default::default() };
            let (outcome, ..) = execute_trigger_with_trace(&rig.stores, block, &trigger, 100_000);
            assert!(matches!(outcome, VmOutcome::StoreFailed(_)), "0x{of:x}, {out_of_time:?}: {outcome:?}");
            assert_eq!(rows.get(&address(of)).unwrap().unwrap(), [0xff], "0x{of:x}: the row was written over");
            rows.put(&address(of), &row).unwrap();
        }
    }
    assert_eq!(rig.call(100_000).failure, None);
}

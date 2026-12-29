//! Which failure java-tron names when an instruction fails.
//!
//! `VM.play` looks at an instruction in a fixed order: is it enabled, has the
//! stack its operands and room for its result, does the memory it asks for fit,
//! is there energy for the whole price. Only then does it take the price and run
//! the instruction. Our instructions charge piece by piece and look at some
//! things in another order, so one that fails is judged again here, on the stack,
//! the memory and the energy as they were before it. Nothing is run twice.
//!
//! Why it failed is written down for the receipt (`Host::tron_note_failure`).
//!
//! This is reached from a failed instruction only.

use crate::{
    instructions::{contract::vote_witness_memory, utility::IntoAddress},
    interpreter::Interpreter,
    interpreter_types::{
        InputsTr, InterpreterTypes as ITy, MemoryTr, ReturnData, RuntimeFlag, StackTr,
    },
    num_words, GasTable, Host, InstructionResult, STACK_LIMIT,
};
use bytecode::opcode::*;
use context_interface::TronFailure;
use primitives::{hardfork::SpecId, U256};

const CALLTOKEN: u8 = 0xd0;
const FREEZE: u8 = 0xd5;
const VOTEWITNESS: u8 = 0xd8;

/// Most words an instruction's price depends on: CALLTOKEN has eight operands.
const PRICED_WORDS: usize = 8;

/// What `Storage.checkAlias` has no time for.
pub(crate) const STORAGE_CHECK: &str = "storage check";

/// `EnergyCost.MEM_LIMIT`.
const MEMORY_LIMIT: u64 = 3 * 1024 * 1024;
/// `EnergyCost.NEW_ACCT_CALL`.
const NEW_ACCOUNT: u64 = 25_000;
/// `EnergyCost.VT_CALL`.
const CALL_WITH_VALUE: u64 = 9_000;

/// The words that were on top of the stack before an instruction, the top first.
type Operands = [U256; PRICED_WORDS];

/// What there was before an instruction. The stack keeps its own length, see
/// `StackTr::tron_mark`.
#[derive(Clone, Copy)]
pub(crate) struct Before {
    pub(crate) energy: u64,
}

/// An instruction that failed, and what there was before it.
struct FailedOp {
    op: u8,
    /// Its price in the gas table.
    static_gas: u64,
    /// The length of the stack.
    stack_len: usize,
    energy_left: u64,
    /// What it failed with; `None` if there was no energy for its static price
    /// and it was not run.
    found: Option<InstructionResult>,
}

/// Why an instruction has no price to pay.
enum Stop {
    /// java throws this instead.
    Failure(TronFailure),
    /// The database failed.
    Fault,
}

impl From<TronFailure> for Stop {
    fn from(failure: TronFailure) -> Self {
        Self::Failure(failure)
    }
}

/// The result of an instruction that ended the run of its code: its own if it did
/// not fail, else the one java has for the failure. Leaves the energy tracker as
/// java's: the instruction's price and its penalty taken if java took them, not
/// touched if java did not.
///
/// `ended` is what the instruction `op` ended with; `None` if there was no energy for
/// its static price and it was not run. `before` is what there was before it.
#[cold]
#[inline(never)]
pub(crate) fn tron_ended<IT: ITy, H: Host + ?Sized>(
    interpreter: &mut Interpreter<IT>,
    host: &mut H,
    gas_table: &GasTable,
    op: u8,
    before: Before,
    ended: Option<InstructionResult>,
) -> InstructionResult {
    let found = ended.unwrap_or(InstructionResult::OutOfGas);
    if !found.is_halt() || !host.tron_enabled() {
        return found;
    }
    let failed = FailedOp {
        op,
        static_gas: u64::from(gas_table[usize::from(op)]),
        stack_len: interpreter.stack.tron_marked_len(),
        energy_left: before.energy,
        found: ended,
    };
    match found {
        // Raised by the instruction's action, with its price already taken and the
        // failure written down.
        InstructionResult::TronBytecodeExecution
        | InstructionResult::PrecompileThrow
        | InstructionResult::TronPrecompileTransferFailure
        | InstructionResult::FatalExternalError => return found,
        // java reads the slot of an SSTORE to price it.
        InstructionResult::TronOutOfTime if failed.op != SSTORE => return found,
        _ => {}
    }

    // These are the instruction's operands, also where it has taken them: taking
    // moves the end of the stack and leaves the words. One that failed has written
    // over none of them: what leaves a word does so as its last step, in the place of
    // an operand or above the end, and after that nothing fails.
    let operands: Operands = interpreter.stack.tron_marked_words();

    let spent = match failed.found {
        Some(_) => failed.energy_left.saturating_sub(interpreter.gas.remaining()),
        None => 0,
    };
    interpreter.gas.tron_undo_op(failed.energy_left, spent);
    if found == InstructionResult::TronOutOfTime {
        return found;
    }

    match judge(interpreter, host, &failed, &operands, spent) {
        Ok(price) => {
            let _ = interpreter.gas.record_regular_cost(price);
            let failure = refused(interpreter, &operands, found);
            host.tron_note_failure(failure);
            found
        }
        Err(Stop::Failure(failure)) => thrown(host, failure),
        Err(Stop::Fault) => InstructionResult::FatalExternalError,
    }
}

/// Ends the running instruction with a failure java's action throws.
#[cold]
#[inline(never)]
pub(crate) fn thrown<H: Host + ?Sized>(host: &mut H, failure: TronFailure) -> InstructionResult {
    let result = result_of(&failure);
    host.tron_note_failure(failure);
    result
}

/// What java's action throws for an instruction it has taken the price of, where
/// ours finds that out before it takes the price.
fn refused<IT: ITy>(
    interpreter: &Interpreter<IT>,
    w: &Operands,
    found: InstructionResult,
) -> TronFailure {
    match found {
        InstructionResult::StateChangeDuringStaticCall
        | InstructionResult::CallNotAllowedInsideStatic => TronFailure::StaticCall,
        InstructionResult::InvalidJump => {
            TronFailure::BadJump(u32::try_from(w[0]).map_or(-1, |pc| pc as i32))
        }
        InstructionResult::OutOfOffset => TronFailure::ReturnData {
            offset: w[1],
            size: w[2],
            held: interpreter.return_data.buffer().len(),
        },
        _ => TronFailure::Ours(std::format!("{found:?}")),
    }
}

/// `RuntimeImpl.setResultCode` keys on the exception; these results lead to the
/// same code.
fn result_of(failure: &TronFailure) -> InstructionResult {
    match failure {
        TronFailure::InvalidOpcode(_) => InstructionResult::OpcodeNotFound,
        TronFailure::StackTooSmall { .. } => InstructionResult::StackUnderflow,
        TronFailure::StackTooLarge => InstructionResult::StackOverflow,
        TronFailure::OutOfMemory { .. } => InstructionResult::MemoryLimitOOG,
        TronFailure::OutOfEnergy { .. }
        | TronFailure::OutOfOpEnergy { .. }
        | TronFailure::CodeTooDear { .. } => InstructionResult::OutOfGas,
        TronFailure::BadJump(_) => InstructionResult::InvalidJump,
        TronFailure::StaticCall => InstructionResult::StateChangeDuringStaticCall,
        TronFailure::ReturnData { .. } => InstructionResult::OutOfOffset,
        TronFailure::Timeout(_)
        | TronFailure::TimeoutAt { .. }
        | TronFailure::TimeoutAfter { .. }
        | TronFailure::AlreadyTimedOut => InstructionResult::TronOutOfTime,
        TronFailure::Transfer(..) => InstructionResult::TransferFailed,
        TronFailure::InvalidCode => InstructionResult::CreateContractStartingWithEF,
        TronFailure::NotALong
        | TronFailure::LongWord(_)
        | TronFailure::Execution(..)
        | TronFailure::Unknown
        | TronFailure::Ours(_) => InstructionResult::TronBytecodeExecution,
    }
}

/// What `VM.play` does before the instruction's action: its price without the
/// penalty if there is energy for both, else what java throws.
fn judge<IT: ITy, H: Host + ?Sized>(
    interpreter: &mut Interpreter<IT>,
    host: &mut H,
    failed: &FailedOp,
    w: &Operands,
    spent: u64,
) -> Result<u64, Stop> {
    let op = failed.op;
    // The table has no action and no price for what java's does not have, so such an
    // instruction ends with one of these and with nothing else.
    let unknown = matches!(
        failed.found,
        Some(
            InstructionResult::OpcodeNotFound
                | InstructionResult::InvalidFEOpcode
                | InstructionResult::NotActivated
        )
    );
    if unknown {
        return Err(TronFailure::InvalidOpcode(op).into());
    }

    let (needed, returned) = stack_use(op);
    if failed.stack_len < needed {
        return Err(TronFailure::StackTooSmall { needed, held: failed.stack_len }.into());
    }
    if failed.stack_len - needed + returned > STACK_LIMIT {
        return Err(TronFailure::StackTooLarge.into());
    }

    let price = price(interpreter, host, failed, w, spent)?;
    let total = interpreter.gas.tron_scaled(price);
    if total <= failed.energy_left {
        return Ok(price);
    }
    Err(match op {
        CALL | CALLCODE | DELEGATECALL | STATICCALL | CALLTOKEN => {
            TronFailure::OutOfOpEnergy { op, price: total, left: failed.energy_left }
        }
        _ => TronFailure::OutOfEnergy {
            op,
            limit: interpreter.gas.limit(),
            price,
            penalty: (interpreter.gas.tron_dynamic_factor() > 0).then(|| total - price),
            used: interpreter.gas.limit() - failed.energy_left,
        },
    }
    .into())
}

/// `EnergyCost.get*Cost`: the price of the whole instruction without the penalty.
fn price<IT: ITy, H: Host + ?Sized>(
    interpreter: &mut Interpreter<IT>,
    host: &mut H,
    failed: &FailedOp,
    w: &Operands,
    spent: u64,
) -> Result<u64, Stop> {
    let op = failed.op;
    let base = failed.static_gas;
    let memory_size = interpreter.memory.size();
    let memory = |need: U256| memory_price(op, memory_size, need);
    let no_energy = failed.found == Some(InstructionResult::OutOfGas);

    Ok(match op {
        EXP => base + 10 * w[1].byte_len() as u64,
        KECCAK256 => base + memory(end(w[0], w[1]))? + 6 * words(w[1]),
        CALLDATACOPY | CODECOPY | RETURNDATACOPY => base + memory(end(w[0], w[2]))? + 3 * words(w[2]),
        EXTCODECOPY => base + memory(end(w[1], w[3]))? + 3 * words(w[3]),
        MCOPY => base + memory(end(w[0].max(w[1]), w[2]))? + 3 * words(w[2]),
        MLOAD | MSTORE => base + memory(end(w[0], U256::from(32)))?,
        MSTORE8 => base + memory(end(w[0], U256::ONE))?,
        RETURN | REVERT => base + memory(end(w[0], w[1]))?,
        LOG0..=LOG4 => {
            let data = w[1].checked_mul(U256::from(8));
            if data.is_none_or(|data| data > U256::from(failed.energy_left)) {
                let data = data.and_then(|data| i64::try_from(data).ok()).ok_or(TronFailure::NotALong)?;
                return Err(TronFailure::OutOfOpEnergy {
                    op,
                    price: data as u64,
                    left: failed.energy_left,
                }
                .into());
            }
            375 * (1 + u64::from(op - LOG0)) + 8 * w[1].to::<u64>() + memory(end(w[0], w[1]))?
        }
        SSTORE => {
            // Only the price of a slot that had no value is more than the 5000
            // the instruction pays before it reads the slot.
            let fresh = if no_energy && spent >= interpreter.gas.tron_scaled(5_000) {
                true
            } else {
                let address = interpreter.input.target_address();
                let Some(held) = host.sload(address, w[0]) else {
                    return Err(Stop::Fault);
                };
                if host.tron_take_pending_out_of_time() {
                    return Err(TronFailure::Timeout(STORAGE_CHECK).into());
                }
                !w[1].is_zero() && held.is_zero() && !host.tron_slot_written(address, w[0])
            };
            if fresh {
                20_000
            } else {
                5_000
            }
        }
        CREATE => 32_000 + memory(end(w[1], w[2]))?,
        CREATE2 => 32_000 + memory(end(w[1], w[2]))? + 6 * words(w[2]),
        SELFDESTRUCT => {
            let restriction = host.tron_selfdestruct_restriction();
            let base = if restriction { 5_000 } else { 0 };
            let dead = (restriction || host.tron_allow_energy_adjustment())
                && ((no_energy && spent >= interpreter.gas.tron_scaled(base))
                    || !host.tron_account_exists_or_created(w[0].into_address()));
            base + if dead { NEW_ACCOUNT } else { 0 }
        }
        FREEZE => {
            let dead = no_energy || !host.tron_account_exists_or_created(w[2].into_address());
            base + if dead { NEW_ACCOUNT } else { 0 }
        }
        VOTEWITNESS => {
            let osaka = interpreter.runtime_flag.spec_id().is_enabled_in(SpecId::OSAKA);
            base + memory(vote_witness_memory(&w[0], &w[1], &w[2], &w[3], osaka))?
        }
        CALL | CALLCODE | DELEGATECALL | STATICCALL | CALLTOKEN => {
            let ranges = match op {
                CALLTOKEN => 4,
                CALL | CALLCODE => 3,
                _ => 2,
            };
            let mut price = base;
            if ranges > 2 && !w[2].is_zero() {
                price += CALL_WITH_VALUE;
                if op != CALLCODE {
                    // The instruction reads the account as soon as it has paid
                    // this much, and pays for a new one next.
                    let paid = interpreter.gas.tron_scaled(price);
                    let dead = if failed.found.is_some() && spent >= paid {
                        no_energy || spent > paid
                    } else {
                        let address = w[1].into_address();
                        let Ok(account) = host.load_account_info_skip_cold_load(address, false, false)
                        else {
                            return Err(Stop::Fault);
                        };
                        account.is_empty && !host.tron_account_exists(address)
                    };
                    if dead {
                        price += NEW_ACCOUNT;
                    }
                }
            }
            let input = end(w[ranges], w[ranges + 1]);
            let output = end(w[ranges + 2], w[ranges + 3]);
            price + memory(input.max(output))?
        }
        _ => base,
    })
}

/// `EnergyCost.memNeeded`. An end beyond a word is beyond the limit in any case.
fn end(offset: U256, size: U256) -> U256 {
    if size.is_zero() {
        U256::ZERO
    } else {
        offset.saturating_add(size)
    }
}

/// Words that `size` bytes take. For a size within the memory limit; a larger one
/// has already failed.
fn words(size: U256) -> u64 {
    num_words(size.saturating_to()) as u64
}

/// `EnergyCost.calcMemEnergy` without the part for a copy.
fn memory_price(op: u8, size: usize, need: U256) -> Result<u64, Stop> {
    if need > U256::from(MEMORY_LIMIT) {
        return Err(TronFailure::OutOfMemory { op }.into());
    }
    let price = |words: u64| 3 * words + words * words / 512;
    Ok(price(words(need)).saturating_sub(price(num_words(size) as u64)))
}

/// Words an instruction takes from the stack and puts there, as
/// `OperationRegistry` has them.
fn stack_use(op: u8) -> (usize, usize) {
    match op {
        STOP | JUMPDEST => (0, 0),
        ADDMOD | MULMOD => (3, 1),
        ADD..=SMOD | EXP | SIGNEXTEND | LT..=EQ | AND..=XOR | BYTE..=SAR | KECCAK256 => (2, 1),
        ISZERO | NOT | CLZ => (1, 1),
        BALANCE | CALLDATALOAD | EXTCODESIZE | EXTCODEHASH | BLOCKHASH | BLOBHASH | MLOAD | SLOAD
        | TLOAD => (1, 1),
        CALLDATACOPY | CODECOPY | RETURNDATACOPY | MCOPY => (3, 0),
        EXTCODECOPY => (4, 0),
        POP | JUMP | SELFDESTRUCT => (1, 0),
        MSTORE | MSTORE8 | SSTORE | TSTORE | JUMPI | RETURN | REVERT => (2, 0),
        PUSH0..=PUSH32 => (0, 1),
        DUP1..=DUP16 => {
            let n = usize::from(op - DUP1) + 1;
            (n, n + 1)
        }
        SWAP1..=SWAP16 => {
            let n = usize::from(op - SWAP1) + 2;
            (n, n)
        }
        LOG0..=LOG4 => (2 + usize::from(op - LOG0), 0),
        CREATE => (3, 1),
        CREATE2 => (4, 1),
        CALL | CALLCODE => (7, 1),
        DELEGATECALL | STATICCALL => (6, 1),
        CALLTOKEN => (8, 1),
        // TOKENBALANCE, UNFREEZE, FREEZEEXPIRETIME, FREEZEBALANCEV2, UNFREEZEBALANCEV2.
        0xd1 | 0xd6 | 0xd7 | 0xda | 0xdb => (2, 1),
        // ISCONTRACT.
        0xd4 => (1, 1),
        // FREEZE, DELEGATERESOURCE, UNDELEGATERESOURCE.
        0xd5 | 0xde | 0xdf => (3, 1),
        VOTEWITNESS => (4, 1),
        // What only puts one word: ADDRESS, CALLER, PC, GAS, CALLTOKENVALUE,
        // CALLTOKENID, WITHDRAWREWARD, CANCELALLUNFREEZEV2,
        // WITHDRAWEXPIREUNFREEZE and their like.
        _ => (0, 1),
    }
}

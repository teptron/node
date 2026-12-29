//! Why java-tron ended a call: the exception its VM threw. `Display` gives
//! java's message, which a node writes into the receipt (`resMessage`) and tells
//! to who made a constant call.
//!
//! A failure is written down as it is found and put into words only for the
//! first call of a transaction, the only one whose failure is told.

use core::fmt;
use primitives::{hex, Bytes, B256, U256};
use std::string::String;

/// An exception of java's VM.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TronFailure {
    /// `Program.Exception.invalidOpCode`.
    InvalidOpcode(u8),
    /// `Program.verifyStackSize`.
    StackTooSmall {
        /// Words the instruction takes.
        needed: usize,
        /// Words on the stack.
        held: usize,
    },
    /// `Program.verifyStackOverflow`.
    StackTooLarge,
    /// `EnergyCost.checkMemorySize`.
    OutOfMemory {
        /// The instruction.
        op: u8,
    },
    /// `Program.spendEnergy` and `spendEnergyWithPenalty`.
    OutOfEnergy {
        /// The instruction.
        op: u8,
        /// Energy the call began with.
        limit: u64,
        /// Price without the penalty.
        price: u64,
        /// The penalty, if the contract has a factor.
        penalty: Option<u64>,
        /// Energy the call had spent before the instruction.
        used: u64,
    },
    /// The check of their own that LOG and the calls make in `EnergyCost`.
    OutOfOpEnergy {
        /// The instruction.
        op: u8,
        /// Price, for a call with the penalty, for a LOG of its data alone.
        price: u64,
        /// Energy left before the instruction.
        left: u64,
    },
    /// `BigInteger.longValueExact` of a number that is no `long`.
    NotALong,
    /// `Program.verifyJumpDest`: the destination, -1 if it has more than four bytes.
    BadJump(i32),
    /// `StaticCallModificationException`.
    StaticCall,
    /// `ReturnDataCopyIllegalBoundsException`.
    ReturnData {
        /// Where to copy from.
        offset: U256,
        /// How much.
        size: U256,
        /// How much there is.
        held: usize,
    },
    /// An `OutOfTimeException` that does not depend on a clock.
    Timeout(&'static str),
    /// `Program.checkCPUTimeLimit`.
    TimeoutAt {
        /// The instruction.
        op: u8,
    },
    /// The look at the clock after the call (`VMActuator.execute`).
    TimeoutAfter {
        /// The last instruction java had begun; 0 if none.
        op: u8,
    },
    /// `Program.Exception.alreadyTimeOut`.
    AlreadyTimedOut,
    /// `new DataWord` of more than 32 bytes.
    LongWord(Bytes),
    /// `BytecodeExecutionException`: what failed and why.
    Execution(&'static str, &'static str),
    /// `TransferException`: what failed and why.
    Transfer(&'static str, &'static str),
    /// The code a constructor returned begins with 0xEF.
    InvalidCode,
    /// There is no energy to keep the code a constructor returned.
    CodeTooDear {
        /// What it takes.
        price: u64,
        /// Energy left.
        left: u64,
    },
    /// An exception without a message (`VM.play`).
    Unknown,
    /// A failure java has no words for, or whose words are its machine's: told in ours.
    Ours(String),
}

impl fmt::Display for TronFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidOpcode(op) => write!(f, "Invalid operation code: opCode[{op:02x}];"),
            Self::StackTooSmall { needed, held } => {
                write!(f, "Expected stack size {needed} but actual {held};")
            }
            Self::StackTooLarge => f.write_str("Expected: overflow 1024 elements stack limit"),
            Self::OutOfMemory { op } => {
                write!(f, "Out of Memory when '{}' operation executing", Name(*op))
            }
            Self::OutOfEnergy { op, limit, price, penalty, used } => {
                write!(
                    f,
                    "Not enough energy for '{}' operation executing: \
                     curInvokeEnergyLimit[{limit}], curOpEnergy[{price}], ",
                    Name(*op)
                )?;
                if let Some(penalty) = penalty {
                    write!(f, "penaltyEnergy[{penalty}], ")?;
                }
                write!(f, "usedEnergy[{used}]")
            }
            Self::OutOfOpEnergy { op, price, left } => write!(
                f,
                "Not enough energy for '{}' operation executing: opEnergy[{price}], programEnergy[{left}]",
                Name(*op)
            ),
            Self::NotALong => f.write_str("BigInteger out of long range"),
            Self::BadJump(pc) => write!(f, "Operation with pc isn't 'JUMPDEST': PC[{pc}];"),
            Self::StaticCall => {
                f.write_str("Attempt to call a state modifying opcode inside STATICCALL")
            }
            Self::ReturnData { offset, size, held } => write!(
                f,
                "Illegal RETURNDATACOPY arguments: offset ({}) + size ({}) > RETURNDATASIZE ({held})",
                hex::encode(B256::from(*offset)),
                hex::encode(B256::from(*size)),
            ),
            Self::Timeout(what) => write!(f, "CPU timeout for {what}"),
            Self::TimeoutAt { op } => {
                write!(f, "CPU timeout for '{}' operation executing", Name(*op))
            }
            Self::TimeoutAfter { op } => {
                write!(f, "CPU timeout for '{}(TX_LAST_OP)' operation executing", Name(*op))
            }
            Self::AlreadyTimedOut => f.write_str("Already Time Out"),
            Self::LongWord(word) => {
                write!(f, "Data word can't exceed 32 bytes: {}", hex::encode(word))
            }
            Self::Execution(what, why) | Self::Transfer(what, why) => write!(f, "{what}{why}"),
            Self::InvalidCode => f.write_str("invalid code: must not begin with 0xef"),
            Self::CodeTooDear { price, left } => write!(
                f,
                "Not enough energy for 'save just created contract code' executing: \
                 needEnergy[{price}], leftEnergy[{left}];"
            ),
            Self::Unknown => f.write_str("Unknown Exception"),
            Self::Ours(text) => f.write_str(text),
        }
    }
}

impl TronFailure {
    /// The class of the exception, as `Class.toString` has it.
    pub fn class(&self) -> &'static str {
        match self {
            Self::InvalidOpcode(_) => "class org.tron.core.vm.program.Program$IllegalOperationException",
            Self::StackTooSmall { .. } => "class org.tron.core.vm.program.Program$StackTooSmallException",
            Self::StackTooLarge => "class org.tron.core.vm.program.Program$StackTooLargeException",
            Self::OutOfMemory { .. } => "class org.tron.core.vm.program.Program$OutOfMemoryException",
            Self::OutOfEnergy { .. } | Self::OutOfOpEnergy { .. } | Self::CodeTooDear { .. } => {
                "class org.tron.core.vm.program.Program$OutOfEnergyException"
            }
            Self::NotALong => "class java.lang.ArithmeticException",
            Self::BadJump(_) => "class org.tron.core.vm.program.Program$BadJumpDestinationException",
            Self::StaticCall => {
                "class org.tron.core.vm.program.Program$StaticCallModificationException"
            }
            Self::ReturnData { .. } => {
                "class org.tron.core.vm.program.Program$ReturnDataCopyIllegalBoundsException"
            }
            Self::Timeout(_)
            | Self::TimeoutAt { .. }
            | Self::TimeoutAfter { .. }
            | Self::AlreadyTimedOut => {
                "class org.tron.core.vm.program.Program$OutOfTimeException"
            }
            Self::Execution(..) => "class org.tron.core.vm.program.Program$BytecodeExecutionException",
            Self::Transfer(..) => "class org.tron.core.vm.program.Program$TransferException",
            Self::InvalidCode => "class org.tron.core.vm.program.Program$InvalidCodeException",
            Self::LongWord(_) | Self::Unknown | Self::Ours(_) => "class java.lang.RuntimeException",
        }
    }
}

/// The name of an instruction in java's `Op`.
struct Name(u8);

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let op = self.0;
        f.write_str(match op {
            0x00 => "STOP",
            0x01 => "ADD",
            0x02 => "MUL",
            0x03 => "SUB",
            0x04 => "DIV",
            0x05 => "SDIV",
            0x06 => "MOD",
            0x07 => "SMOD",
            0x08 => "ADDMOD",
            0x09 => "MULMOD",
            0x0a => "EXP",
            0x0b => "SIGNEXTEND",
            0x10 => "LT",
            0x11 => "GT",
            0x12 => "SLT",
            0x13 => "SGT",
            0x14 => "EQ",
            0x15 => "ISZERO",
            0x16 => "AND",
            0x17 => "OR",
            0x18 => "XOR",
            0x19 => "NOT",
            0x1a => "BYTE",
            0x1b => "SHL",
            0x1c => "SHR",
            0x1d => "SAR",
            0x1e => "CLZ",
            0x20 => "SHA3",
            0x30 => "ADDRESS",
            0x31 => "BALANCE",
            0x32 => "ORIGIN",
            0x33 => "CALLER",
            0x34 => "CALLVALUE",
            0x35 => "CALLDATALOAD",
            0x36 => "CALLDATASIZE",
            0x37 => "CALLDATACOPY",
            0x38 => "CODESIZE",
            0x39 => "CODECOPY",
            0x3a => "GASPRICE",
            0x3b => "EXTCODESIZE",
            0x3c => "EXTCODECOPY",
            0x3d => "RETURNDATASIZE",
            0x3e => "RETURNDATACOPY",
            0x3f => "EXTCODEHASH",
            0x40 => "BLOCKHASH",
            0x41 => "COINBASE",
            0x42 => "TIMESTAMP",
            0x43 => "NUMBER",
            0x44 => "DIFFICULTY",
            0x45 => "GASLIMIT",
            0x46 => "CHAINID",
            0x47 => "SELFBALANCE",
            0x48 => "BASEFEE",
            0x49 => "BLOBHASH",
            0x4a => "BLOBBASEFEE",
            0x50 => "POP",
            0x51 => "MLOAD",
            0x52 => "MSTORE",
            0x53 => "MSTORE8",
            0x54 => "SLOAD",
            0x55 => "SSTORE",
            0x56 => "JUMP",
            0x57 => "JUMPI",
            0x58 => "PC",
            0x59 => "MSIZE",
            0x5a => "GAS",
            0x5b => "JUMPDEST",
            0x5c => "TLOAD",
            0x5d => "TSTORE",
            0x5e => "MCOPY",
            0x5f..=0x7f => return write!(f, "PUSH{}", op - 0x5f),
            0x80..=0x8f => return write!(f, "DUP{}", op - 0x7f),
            0x90..=0x9f => return write!(f, "SWAP{}", op - 0x8f),
            0xa0..=0xa4 => return write!(f, "LOG{}", op - 0xa0),
            0xd0 => "CALLTOKEN",
            0xd1 => "TOKENBALANCE",
            0xd2 => "CALLTOKENVALUE",
            0xd3 => "CALLTOKENID",
            0xd4 => "ISCONTRACT",
            0xd5 => "FREEZE",
            0xd6 => "UNFREEZE",
            0xd7 => "FREEZEEXPIRETIME",
            0xd8 => "VOTEWITNESS",
            0xd9 => "WITHDRAWREWARD",
            0xda => "FREEZEBALANCEV2",
            0xdb => "UNFREEZEBALANCEV2",
            0xdc => "CANCELALLUNFREEZEV2",
            0xdd => "WITHDRAWEXPIREUNFREEZE",
            0xde => "DELEGATERESOURCE",
            0xdf => "UNDELEGATERESOURCE",
            0xf0 => "CREATE",
            0xf1 => "CALL",
            0xf2 => "CALLCODE",
            0xf3 => "RETURN",
            0xf4 => "DELEGATECALL",
            0xf5 => "CREATE2",
            0xfa => "STATICCALL",
            0xfd => "REVERT",
            0xff => "SUICIDE",
            // No instruction; java formats the missing name.
            _ => "null",
        })
    }
}

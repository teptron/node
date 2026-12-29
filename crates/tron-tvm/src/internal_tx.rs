//! Internal-transaction tracing — record per-frame `CALL` / `CREATE`
//! traces during EVM execution and surface them on the
//! `TransactionInfo.internal_transactions` proto field.
//!
//! Mirrors java-tron's `org.tron.common.runtime.InternalTransaction`
//! (chainbase) and `ProgramResult.addInternalTransaction` (per-call
//! accumulation in the program runtime).
//!
//! ## What we record
//!
//! For every nested `CALL` / `CALLCODE` / `DELEGATECALL` / `STATICCALL`
//! / `CALLTOKEN`, every nested `CREATE` / `CREATE2`, and every
//! `SELFDESTRUCT`, the inspector captures one [`InternalTxTrace`] entry:
//!
//! * caller / target (21-byte TRON addresses, `0x41` prefix)
//! * TRX call value (zero for STATICCALL / DELEGATECALL; the destroyed
//!   contract's balance for SELFDESTRUCT)
//! * TRC-10 token id + value (zero for non-CALLTOKEN frames)
//! * the hash java names it by: of the row it is under, its target, its call data or
//!   init code, its value and its number in the transaction
//! * note: `"call"`, `"create"`, or `"suicide"`
//! * rejected: `true` if the frame itself or any **ancestor** frame
//!   reverted / halted (matches java-tron's `rejectInternalTransactions`
//!   semantics)
//!
//! ## What we do NOT record
//!
//! * The top-level frame — that **is** the user-facing transaction,
//!   not an internal one. Detected via "this is the first frame the
//!   inspector has seen" (depth check).
//! * Calls of precompiles, and calls and creations refused for want of balance
//!   or for depth: java-tron has no row of them either.
//!
//! ## How we attribute rejection
//!
//! On every frame start we push the current `internal_txs.len()` onto
//! a `frame_starts` stack. On frame end, if the frame reverted/halted,
//! every entry in `internal_txs[start..]` is marked `rejected = true`.
//! Because a parent's revert always happens **after** its children's
//! frame_ends (the EVM unwinds bottom-up), success-then-parent-revert
//! correctly flips the children's flag too.

use revm::primitives::U256;

/// One captured internal transaction. The encoding into proto happens
/// at the executor → store boundary; this struct is the VM-internal
/// representation.
#[derive(Debug, Clone)]
pub struct InternalTxTrace {
    /// 21-byte TRON address of the frame's caller.
    pub caller_address: [u8; 21],
    /// 21-byte TRON address of the frame's target (callee, or — for
    /// a CREATE — the freshly-derived contract address).
    pub transfer_to_address: [u8; 21],
    /// TRX value transferred (CALL/CREATE). `U256` to preserve full
    /// precision; the proto field is `int64` but java-tron treats it
    /// the same — overflow is a contract-author problem.
    pub call_value: U256,
    /// TRC-10 token id (non-zero only on CALLTOKEN frames).
    pub token_id: i64,
    /// TRC-10 token amount (non-zero only on CALLTOKEN frames).
    pub token_value: i64,
    /// java's `InternalTransaction.getHash`, see [`row_hash`]; zeros where the run
    /// was told that nobody reads it.
    pub hash: [u8; 32],
    /// "call", "create", or "suicide" — matches the java-tron `note`
    /// field.
    pub note: &'static str,
    /// True if this frame OR any ancestor reverted/halted.
    pub rejected: bool,
}

impl InternalTxTrace {
    /// Render to the wire-format proto. Truncates `call_value` to
    /// `i64::MAX` if it overflows — matches java-tron behavior, which
    /// stores `BigInteger.longValueExact()` and accepts the resulting
    /// downcast.
    pub fn to_proto(&self) -> tron_proto::InternalTransaction {
        let trx_value = u256_to_i64_saturating(self.call_value);

        // java writes the TRX always, also none of it.
        let mut call_values = vec![tron_proto::internal_transaction::CallValueInfo {
            call_value: trx_value,
            token_id: String::new(),
        }];
        if self.token_value != 0 || self.token_id != 0 {
            call_values.push(tron_proto::internal_transaction::CallValueInfo {
                call_value: self.token_value,
                token_id: if self.token_id != 0 {
                    self.token_id.to_string()
                } else {
                    String::new()
                },
            });
        }

        tron_proto::InternalTransaction {
            hash: self.hash.to_vec(),
            caller_address: self.caller_address.to_vec(),
            transfer_to_address: self.transfer_to_address.to_vec(),
            call_value_info: call_values,
            note: self.note.as_bytes().to_vec(),
            rejected: self.rejected,
            extra: String::new(),
        }
    }
}

/// java's `InternalTransaction.getHash`. `parent` is the hash of the call the row was
/// made in, for the outermost the transaction's ID; `receiver` is empty for a
/// creation; `nonce` counts the inner transactions of the whole transaction from 1.
pub(crate) fn row_hash(
    parent: &[u8; 32],
    receiver: &[u8],
    data: &[u8],
    value: U256,
    nonce: u64,
) -> [u8; 32] {
    let value = u256_to_i64_saturating(value).to_be_bytes();
    tron_crypto::hash::keccak256(&[parent, receiver, data, &value, &nonce.to_be_bytes()].concat())
}

fn u256_to_i64_saturating(v: U256) -> i64 {
    // Anything that fits in u64 maps directly; we then saturate to i64.
    let bytes = v.to_be_bytes::<32>();
    // Top 24 bytes non-zero → definitely > u64::MAX, saturate.
    if bytes[..24].iter().any(|b| *b != 0) {
        return i64::MAX;
    }
    let mut low = [0u8; 8];
    low.copy_from_slice(&bytes[24..]);
    let as_u64 = u64::from_be_bytes(low);
    as_u64.min(i64::MAX as u64) as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn u256_saturation_handles_overflow() {
        assert_eq!(u256_to_i64_saturating(U256::ZERO), 0);
        assert_eq!(u256_to_i64_saturating(U256::from(42u64)), 42);
        assert_eq!(
            u256_to_i64_saturating(U256::from(i64::MAX as u64)),
            i64::MAX
        );
        // u64::MAX > i64::MAX → saturates to i64::MAX.
        assert_eq!(u256_to_i64_saturating(U256::from(u64::MAX)), i64::MAX);
        // Anything above 2^64 saturates.
        let big = U256::from(u64::MAX) + U256::from(1u64);
        assert_eq!(u256_to_i64_saturating(big), i64::MAX);
    }

    #[test]
    fn to_proto_emits_trx_then_token_call_value_entries() {
        let trace = InternalTxTrace {
            caller_address: [0x41; 21],
            transfer_to_address: [0x42; 21],
            call_value: U256::from(100u64),
            token_id: 1000001,
            token_value: 50,
            hash: [0x99; 32],
            note: "call",
            rejected: false,
        };
        let proto = trace.to_proto();
        assert_eq!(proto.hash, [0x99; 32]);
        assert_eq!(proto.caller_address, vec![0x41; 21]);
        assert_eq!(proto.transfer_to_address, vec![0x42; 21]);
        assert_eq!(proto.note, b"call");
        assert!(!proto.rejected);
        // Two entries: TRX first, then TRC-10.
        assert_eq!(proto.call_value_info.len(), 2);
        assert_eq!(proto.call_value_info[0].call_value, 100);
        assert_eq!(proto.call_value_info[0].token_id, "");
        assert_eq!(proto.call_value_info[1].call_value, 50);
        assert_eq!(proto.call_value_info[1].token_id, "1000001");
    }

    #[test]
    fn to_proto_has_a_trx_entry_also_for_no_trx() {
        let trace = InternalTxTrace {
            caller_address: [0x41; 21],
            transfer_to_address: [0x42; 21],
            call_value: U256::ZERO,
            token_id: 0,
            token_value: 0,
            hash: [0; 32],
            note: "call",
            rejected: false,
        };
        let proto = trace.to_proto();
        assert_eq!(proto.call_value_info, vec![Default::default()]);
    }

    /// Rows a java-tron node gives of transactions on Nile: parent, receiver, input,
    /// value, number and hash.
    #[test]
    fn hashes_are_those_of_java() {
        let bytes = |text: &str| hex::decode(text).unwrap();
        for (parent, receiver, data, value, nonce, hash) in [
            (
                "6e4e2e3cf750e097c819f21b5c589e3079c959c0f256a1a3f330d1bd2a47c7fc",
                "41fcf978ae67d065b4d53342ab7247275c76c0fd02",
                "0000000000006b004bb1001e9d83c68ac3964a0c",
                0,
                1,
                "87e867d708712ef28d6c041576243b1b5a8835b46d20fe16bef34440bff05a57",
            ),
            (
                "a40371bbb32558a4c7878eb4427ae3a90c5124854cd350f2957f8fbce8897e08",
                "414282e98b8b07a800c01e00dc4c336f24affe04e9",
                "71be34820000000000000000000000000000000000000000000000000000000000000001000000000000000000000000000000000000000000000000000000000000000275a061232e0af850256cc5fb09418a0b6a446bfa025615923651a636556cf39a00000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000086000000000000000000000000000000000000000000000000000000000000000b000000000000000000000000000000000000000000000000000000000000000e",
                0,
                1,
                "89667ff3604c6e1b6e270e3545418cfe93059857b1644e307dd15c9d0b29fe07",
            ),
            (
                "3d846e2ba5d6b33a10a8d0243e0d943247f5ba9e5b56c5b926894f61989f3bb1",
                "41c0369fec9d12fa5bd8c3fe7a7f460211592f71da",
                "",
                100000,
                3,
                "3a900e2df348a179abd4613b07d911c5ef5311671281a147505b848f03352c7d",
            ),
            (
                "9988062e1cd37fb246208ebc588f065d23603ccc8bf0aba7bd31039e8a9a4fe2",
                "41caf2eec28a7406742aec8e50c105296774fe96f8",
                "5c60da1b",
                0,
                3,
                "56b32230bbbfd15bf62f271fa48a361433d78683c3dc28fea70ea00e214ce144",
            ),
            (
                "a2f2a59cb9b7795ff2a202fee3f5a27ba696b68c1000e6c6a2e2104fec6c6407",
                "41a6056051945bc2f574ae81cd9021671e03ee05dd",
                "",
                0,
                9,
                "a339338cbfa66dcad2777b29c67281dcc8e4a264db26fc0995176798e7ba2dc7",
            ),
            (
                "df2cd73060cd56409dbf33187bc21f7de612344a48b0b5bb5e3b6052900cc965",
                "",
                "3d602d80600a3d3981f3363d3d373d3d3d363d73e1cb8ec055a3e0b98efde6ef42e4956b25929fdd5af43d82803e903d91602b57fd5bf3",
                0,
                1,
                "3d581de2d8f9018573b666070f03f34d74d5b77e23c9e1959c5d11f89209e7ff",
            ),
            (
                "6257153aeed4ed1abdf6eb31ac5b4da75e5a6497ddc015a1281f453c0207edb6",
                "",
                "3d602d80600a3d3981f3363d3d373d3d3d363d73e1cb8ec055a3e0b98efde6ef42e4956b25929fdd5af43d82803e903d91602b57fd5bf3",
                0,
                1,
                "d2cbe22114ecf9c8c28df96ca6896194f4cb97b404890945204455ef03b3cb4f",
            ),
        ] {
            let parent = bytes(parent).try_into().unwrap();
            let found = row_hash(&parent, &bytes(receiver), &bytes(data), U256::from(value as u64), nonce);
            assert_eq!(hex::encode(found), hash);
        }
    }
}

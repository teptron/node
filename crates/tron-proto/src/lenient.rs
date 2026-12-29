//! java-tron-compatible lenient protobuf decoding, for every message that comes
//! from outside or was stored from there.
//!
//! java-tron's generated message parsers (protobuf-java 3.x
//! `Builder.mergeFrom(CodedInputStream, ...)`) dispatch a `switch` over the
//! **full field key** — `(field_number << 3) | wire_type` — and put a field whose
//! key matches no known field's exact tag among the unknown ones, whatever its
//! number. The crucial consequence: a field whose number IS known but whose wire
//! type is not the one of its declared type keeps its default value, and the
//! message is read.
//!
//! prost dispatches on the field number alone and then validates the wire type,
//! so the same input makes it refuse the whole message, and with it the whole
//! transaction and the whole block it lies in. A `TriggerSmartContract` whose
//! call-data was mis-encoded under field 3 (`call_value`, varint) as a
//! length-delimited value (tag `0x1a`) is on mainnet. prost is stricter in tags,
//! lengths and varints too, see [`crate::wire`].
//!
//! [`decode_lenient`] reads as java does: when prost refuses, it is given the
//! known fields only, picked out by java's rules on every level. What java
//! refuses (a cut message, an invalid wire type, the field number zero, an
//! unbalanced group, a string that is not UTF-8) is refused here as well.

use prost::{DecodeError, Message, Name};

use crate::wire::{known_fields, Shape};

/// Decode a protobuf message the way java-tron's generated parser does, see the
/// module docs. The unknown fields are lost: what is hashed, signed or measured
/// is taken from the bytes.
pub fn decode_lenient<T: Message + Default + Name>(bytes: &[u8]) -> Result<T, DecodeError> {
    // What prost takes, java reads the same way; nearly every message ends here.
    T::decode(bytes).or_else(|refused| {
        let known = Shape::of(&T::full_name()).and_then(|shape| known_fields(bytes, shape, 0));
        T::decode(known.ok_or(refused)?.as_slice())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CreateSmartContract, TriggerSmartContract};
    use hex_literal::hex;

    /// The exact `TriggerSmartContract` `Any.value` from mainnet block
    /// 83,449,286 tx
    /// 295eab54767bb6a9ef482beff84c8aced52fa57814d9bb414c0f5d96b0ca1813.
    /// Field 1 (owner) and field 2 (contract = USDT) are well formed; the
    /// ERC-20 `transfer` calldata that should have been field 4 (`data`,
    /// tag 0x22) was mis-encoded under field 3 (`call_value`) as a
    /// length-delimited value (tag 0x1a, 68 bytes), and two further stray
    /// varint fields (numbers 14 and 18) trail it. None of fields 3, 14, 18
    /// match a `TriggerSmartContract` field's exact tag, so java skips all
    /// three and executes an empty-data call; the strict prost decode
    /// rejected the whole message on the field-3 wire-type mismatch.
    const MALFORMED_TRIGGER: [u8; 129] = hex!(
        "0a1541255e50c4cd410c17222826da304619449c28ad8c"
        "121541a614f803b6fd780986a42c78ec9c7f77e6ded13c"
        "1a44a9059cbb00000000000000000000000033db753723de253573902fb8b23ccd7e88461abb"
        "0000000000000000000000000000000000000000000000000000000000981d68"
        "7084928ee7ea33"
        "900180c2d72f"
    );

    #[test]
    fn skips_known_field_with_mismatched_wire_type() {
        // Sanity: the strict prost decode must reject this input, otherwise
        // the lenient path is not exercising the divergence.
        assert!(
            TriggerSmartContract::decode(MALFORMED_TRIGGER.as_slice()).is_err(),
            "strict prost decode is expected to reject the mis-encoded field 3"
        );

        let c: TriggerSmartContract =
            decode_lenient(&MALFORMED_TRIGGER).expect("java skips the stray field");

        assert_eq!(
            c.owner_address,
            hex!("41255e50c4cd410c17222826da304619449c28ad8c"),
            "owner address must decode (field 1)"
        );
        assert_eq!(
            c.contract_address,
            hex!("41a614f803b6fd780986a42c78ec9c7f77e6ded13c"),
            "contract address (USDT) must decode (field 2)"
        );
        // The mis-encoded field 3 (and the stray fields 14/18) are skipped,
        // so every value field keeps its default — java's view
        // (gettransactionbyid: data_len=0, call_value absent).
        assert!(c.data.is_empty(), "data must be empty — java skips field 3");
        assert_eq!(c.call_value, 0, "call_value must default to 0");
        assert_eq!(c.call_token_value, 0, "call_token_value must default to 0");
        assert_eq!(c.token_id, 0, "token_id must default to 0");
    }

    #[test]
    fn well_formed_trigger_keeps_data() {
        // A normal TriggerSmartContract with proper field-4 `data` must still
        // decode its data — no regression from the lenient path.
        let original = TriggerSmartContract {
            owner_address: hex!("41255e50c4cd410c17222826da304619449c28ad8c").to_vec(),
            contract_address: hex!("41a614f803b6fd780986a42c78ec9c7f77e6ded13c").to_vec(),
            call_value: 1234,
            data: hex!("a9059cbbdeadbeef").to_vec(),
            call_token_value: 0,
            token_id: 0,
        };
        let bytes = original.encode_to_vec();
        let c: TriggerSmartContract = decode_lenient(&bytes).expect("well-formed decodes");
        assert_eq!(c, original, "lenient decode is identity on valid input");
        assert_eq!(c.data, hex!("a9059cbbdeadbeef"), "field-4 data preserved");
        assert_eq!(c.call_value, 1234, "field-3 call_value preserved");
    }

    #[test]
    fn create_smart_contract_roundtrips() {
        // Lenient decode must be the identity on any well-formed message, not
        // just TriggerSmartContract.
        let original = CreateSmartContract {
            owner_address: hex!("41255e50c4cd410c17222826da304619449c28ad8c").to_vec(),
            new_contract: None,
            call_token_value: 7,
            token_id: 1000001,
        };
        let bytes = original.encode_to_vec();
        let c: CreateSmartContract = decode_lenient(&bytes).expect("well-formed decodes");
        assert_eq!(c, original);
    }

    #[test]
    fn truncated_input_still_errors() {
        // java throws InvalidProtocolBufferException on a truncated field; the
        // lenient decoder must not paper over a genuinely malformed stream.
        // A length-delimited field 1 declaring 0x44 (68) bytes but with the
        // body cut short is a structural error, exactly like the mainnet tx's
        // field but truncated.
        let truncated = hex!("0a44a9059cbb"); // claims 68 bytes, supplies 4
        assert!(
            decode_lenient::<TriggerSmartContract>(&truncated).is_err(),
            "truncated length-delimited body must error like java"
        );
    }

    #[test]
    fn invalid_wire_type_still_errors() {
        // Wire type 6 is invalid in protobuf; java's skipField throws and
        // prost's decode_key rejects it. Lenient decode must propagate.
        let invalid = hex!("0e00"); // tag 1, wire type 6 (invalid)
        assert!(
            decode_lenient::<TriggerSmartContract>(&invalid).is_err(),
            "invalid wire type must error like java"
        );
    }

    /// What prost refuses and protobuf-java reads, on every level of a message,
    /// and what java makes of it. The reasons are in protobuf-java's
    /// `CodedInputStream.ArrayDecoder` and in the generated `mergeFrom`.
    #[test]
    fn odd_encodings_are_read_as_java_reads_them() {
        use crate::{
            AccountPermissionUpdateContract, Block, CreateSmartContract, ProposalCreateContract, Transaction,
            TransferContract, VoteWitnessContract,
        };
        fn both<T: Message + Default + Name + PartialEq>(what: &str, came: &[u8], read: &[u8]) {
            assert!(T::decode(came).is_err(), "{what}: prost takes it, no case of this table");
            let expected = T::decode(read).unwrap();
            assert_eq!(decode_lenient::<T>(came), Ok(expected), "{what}");
        }
        let raw = |inside: &[u8]| [&[0x0a, inside.len() as u8][..], inside].concat();
        let in_raw: [(&str, &[u8], &[u8]); 7] = [
            // `switch (tag)` has no case for 0x08 and 0x72: parseUnknownField.
            ("a known number as a varint", &hex!("0807 7005"), &hex!("7005")),
            ("a known number as bytes", &hex!("7201aa 7005"), &hex!("7005")),
            // readTag is readRawVarint32: the bits above 32 are dropped.
            ("a tag of more than 32 bits", &hex!("f08080808001 07"), &hex!("7007")),
            ("a tag of 33 bits", &hex!("f080808010 05"), &hex!("7005")),
            // So is a length.
            ("a length of more than 32 bits", &hex!("52 8180808010 55 7005"), &hex!("520155 7005")),
            // readRawVarint64SlowPath shifts the tenth byte's upper bits out.
            ("a tenth byte above one", &hex!("70 ffffffffffffffffff7f"), &hex!("70 ffffffffffffffffff01")),
            // A contract's parameter, one level further down.
            ("inside a contract", &hex!("5a07 0a0155 0801 1007"), &hex!("5a02 0801")),
        ];
        for (what, came, read) in in_raw {
            both::<Transaction>(what, &raw(came), &raw(read));
            both::<Block>(what, &raw(&raw(came)), &raw(&raw(read)));
        }
        both::<TransferContract>("an amount as bytes", &hex!("0a0141 1a0155"), &hex!("0a0141"));
        both::<TransferContract>("an owner as a varint", &hex!("0807 120142 1805"), &hex!("120142 1805"));
        both::<CreateSmartContract>("inside the new contract", &hex!("0a0141 1205 0801 220155"), &hex!("0a0141 1203 220155"));
        both::<VoteWitnessContract>("inside a vote", &hex!("0a0141 1204 0801 1003"), &hex!("0a0141 1202 1003"));
        both::<AccountPermissionUpdateContract>("inside a permission", &hex!("1206 0a0155 1a0161"), &hex!("1203 1a0161"));
        // MapEntryLite.parseEntry skips a field that is neither key nor value.
        both::<ProposalCreateContract>("inside an entry of a map", &hex!("1207 0a0155 0809 1003"), &hex!("1204 0809 1003"));
        both::<ProposalCreateContract>("an entry without its value", &hex!("1205 0809 120155"), &hex!("1202 0809"));
    }

    /// A list of numbers is read packed and unpacked, inside a message that
    /// prost refuses for another field.
    #[test]
    fn a_packed_list_is_read_beside_an_odd_field() {
        use crate::AuthenticationPath;
        let read: AuthenticationPath = decode_lenient(&hex!("0a03 010001 0d00000000 0801")).unwrap();
        assert_eq!(read.value, [true, false, true, true]);
    }

    #[test]
    fn what_java_refuses_is_refused() {
        use crate::{CreateSmartContract, Transaction, TransferContract};
        let deep = [vec![0x7b; 101], vec![0x7c; 101]].concat();
        // Each behind a field prost refuses and java skips, and by itself.
        let cases: [(&str, &[u8]); 8] = [
            ("a cut length-delimited field", &hex!("1205aa")),
            ("a cut varint", &hex!("18ff")),
            // CodedInputStream.readTag: invalidTag.
            ("the field number zero", &hex!("0001")),
            ("a zero tag as an end", &hex!("00")),
            // checkLastTagWas(0) after the end-group tag ended the message.
            ("an end of a group alone", &hex!("0c")),
            ("a wire type that is none", &hex!("0e00")),
            // readBytes: negativeSize.
            ("a negative length", &hex!("12 ffffffff0f aa")),
            ("groups deeper than a hundred", deep.as_slice()),
        ];
        for (what, bytes) in cases {
            assert!(decode_lenient::<TransferContract>(bytes).is_err(), "{what}");
            let behind = [&hex!("0807")[..], bytes].concat();
            assert!(decode_lenient::<TransferContract>(&behind).is_err(), "{what}, behind an odd field");
        }
        // readStringRequireUtf8: the type_url of a parameter, the name in an ABI.
        let transaction = hex!("0a0b 0807 5a07 1205 0a03 ff6162");
        assert!(decode_lenient::<Transaction>(&transaction).is_err());
        let contract = hex!("1209 1a07 0a05 1a03 ff6162");
        assert!(decode_lenient::<CreateSmartContract>(&contract).is_err());
    }
}

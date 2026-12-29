//! Protobuf messages as java-tron's `JsonFormat` writes them.
//!
//! The names and types come from the `.proto` definitions, so every message is
//! written by the same rules: the fields' names as they are defined, unset
//! fields left out, enums by name, maps as lists of `{key, value}`, bytes in
//! hexadecimal without `0x`. With `visible` the addresses are in Base58 and the
//! names are text; which fields these are is java's list
//! (`HttpSelfFormatFieldName`).

use std::collections::{BTreeMap, HashMap};
use std::sync::LazyLock;

use prost::Message as _;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{DescriptorProto, EnumDescriptorProto, FileDescriptorSet};
use serde_json::{json, Map, Value};
use tron_proto::transaction::{contract::ContractType, Contract};
use tron_proto::{BlockHeader, Transaction, TransactionInfo};

/// Address fields (java's `AddressFieldNameMap`), without `protocol.`.
const ADDRESSES: &[&str] = &[
    "Account.address",
    "AccountCreateContract.account_address",
    "AccountId.address",
    "AccountIdentifier.address",
    "ClearABIContract.contract_address",
    "DelegateResourceContract.receiver_address",
    "DelegatedResource.from",
    "DelegatedResource.to",
    "DelegatedResourceAccountIndex.account",
    "DelegatedResourceAccountIndex.fromAccounts",
    "DelegatedResourceAccountIndex.toAccounts",
    "DelegatedResourceMessage.fromAddress",
    "DelegatedResourceMessage.toAddress",
    "Exchange.creator_address",
    "FreezeBalanceContract.receiver_address",
    "InternalTransaction.caller_address",
    "InternalTransaction.transferTo_address",
    "Key.address",
    "ParticipateAssetIssueContract.to_address",
    "Proposal.approvals",
    "Proposal.proposer_address",
    "ShieldedTransferContract.transparent_from_address",
    "ShieldedTransferContract.transparent_to_address",
    "SmartContract.contract_address",
    "SmartContract.origin_address",
    "TransactionApprovedList.approved_list",
    "TransactionBalanceTrace.Operation.address",
    "TransactionInfo.Log.address",
    "TransactionInfo.contract_address",
    "TransactionSignWeight.approved_list",
    "TransferAssetContract.to_address",
    "TransferContract.to_address",
    "TriggerSmartContract.contract_address",
    "UnDelegateResourceContract.receiver_address",
    "UnfreezeBalanceContract.receiver_address",
    "UpdateEnergyLimitContract.contract_address",
    "UpdateSettingContract.contract_address",
    "Vote.vote_address",
    "VoteWitnessContract.Vote.vote_address",
    "Votes.address",
    "Witness.address",
    "BlockHeader.raw.witness_address",
];

/// Text fields (java's `NameFieldNameMap`), without `protocol.`.
const NAMES: &[&str] = &[
    "Account.account_id",
    "Account.account_name",
    "Account.asset_issued_ID",
    "Account.asset_issued_name",
    "AccountId.name",
    "AccountUpdateContract.account_name",
    "Address.host",
    "AssetIssueContract.abbr",
    "AssetIssueContract.description",
    "AssetIssueContract.name",
    "AssetIssueContract.url",
    "Exchange.first_token_id",
    "Exchange.second_token_id",
    "ExchangeCreateContract.first_token_id",
    "ExchangeCreateContract.second_token_id",
    "ExchangeInjectContract.token_id",
    "ExchangeTransactionContract.token_id",
    "ExchangeWithdrawContract.token_id",
    "MarketOrder.buy_token_id",
    "MarketOrder.sell_token_id",
    "MarketOrderPair.buy_token_id",
    "MarketOrderPair.sell_token_id",
    "MarketPriceList.buy_token_id",
    "MarketPriceList.sell_token_id",
    "MarketSellAssetContract.buy_token_id",
    "MarketSellAssetContract.sell_token_id",
    "Note.memo",
    "ParticipateAssetIssueContract.asset_name",
    "Return.message",
    "SetAccountIdContract.account_id",
    "Transaction.Contract.ContractName",
    "TransactionInfo.resMessage",
    "TransferAssetContract.asset_name",
    "UpdateAssetContract.description",
    "UpdateAssetContract.url",
    "WitnessCreateContract.url",
    "WitnessUpdateContract.update_url",
    "authority.permission_name",
];

/// Messages written with their unset fields too (java's `JsonFormat.MESSAGES`).
const WHOLE: &[&str] = &[
    "protocol.AccountBalanceResponse",
    "protocol.BlockBalanceTrace",
    "protocol.TransactionBalanceTrace",
    "protocol.TransactionBalanceTrace.Operation",
];

/// java writes a longer "address" in hexadecimal.
const MAX_BASE58_ADDRESS_SIZE: usize = 128;

#[derive(Clone, Copy, PartialEq)]
enum Text {
    Hex,
    Address,
    Name,
    /// Text whatever is asked for.
    Plain,
}

struct Field {
    name: String,
    kind: Type,
    /// The message or the enum of the field, with its package.
    of: String,
    repeated: bool,
    one_of: bool,
    text: Text,
}

struct Shape {
    fields: BTreeMap<u32, Field>,
    /// Unset fields are written as well: a map's entry has both its halves.
    whole: bool,
}

struct Definitions {
    messages: HashMap<String, Shape>,
    enums: HashMap<String, (String, HashMap<i32, String>)>,
}

static DEFINITIONS: LazyLock<Definitions> = LazyLock::new(|| {
    let set = FileDescriptorSet::decode(tron_proto::FILE_DESCRIPTOR_SET)
        .expect("the definitions built into tron-proto");
    let mut out = Definitions { messages: HashMap::new(), enums: HashMap::new() };
    for file in &set.file {
        for message in &file.message_type {
            out.add_message(file.package(), message);
        }
        for listed in &file.enum_type {
            out.add_enum(file.package(), listed);
        }
    }
    out
});

impl Definitions {
    fn add_message(&mut self, within: &str, message: &DescriptorProto) {
        let full = format!("{within}.{}", message.name());
        let fields = message
            .field
            .iter()
            .filter(|field| !tron_proto::wire::OURS.contains(&field.name()))
            .map(|field| {
                let name = format!("{full}.{}", field.name());
                let plain = name.strip_prefix("protocol.").unwrap_or(&name);
                // An `owner_address` is an address in every message that has one.
                let text = if field.name() == "owner_address" || ADDRESSES.contains(&plain) {
                    Text::Address
                } else if NAMES.contains(&plain) {
                    Text::Name
                } else if plain == "SmartContract.name" {
                    // A `string` in java's definitions, `bytes` in ours.
                    Text::Plain
                } else {
                    Text::Hex
                };
                let number = field.number() as u32;
                let field = Field {
                    name: field.name().to_owned(),
                    kind: field.r#type(),
                    of: field.type_name().trim_start_matches('.').to_owned(),
                    repeated: field.label() == Label::Repeated,
                    one_of: field.oneof_index.is_some(),
                    text,
                };
                (number, field)
            })
            .collect();
        let whole = message.options.as_ref().is_some_and(|o| o.map_entry())
            || WHOLE.contains(&full.as_str());
        for nested in &message.nested_type {
            self.add_message(&full, nested);
        }
        for listed in &message.enum_type {
            self.add_enum(&full, listed);
        }
        self.messages.insert(full, Shape { fields, whole });
    }

    fn add_enum(&mut self, within: &str, listed: &EnumDescriptorProto) {
        let values = listed.value.iter().map(|v| (v.number(), v.name().to_owned())).collect();
        self.enums
            .insert(format!("{within}.{}", listed.name()), (listed.name().to_owned(), values));
    }

    fn enum_name(&self, of: &str, number: i32) -> String {
        let Some((name, values)) = self.enums.get(of) else {
            return number.to_string();
        };
        values
            .get(&number)
            .cloned()
            .unwrap_or_else(|| format!("UNKNOWN_ENUM_VALUE_{name}_{number}"))
    }
}

/// One value on the wire. TRON's messages have varints, doubles and
/// length-delimited values only.
#[derive(Clone, Copy)]
enum Wire<'a> {
    Varint(u64),
    Fixed64(u64),
    Bytes(&'a [u8]),
}

fn varint(buf: &mut &[u8]) -> Option<u64> {
    prost::encoding::decode_varint(buf).ok()
}

fn take<'a>(buf: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (head, rest) = buf.split_at_checked(n)?;
    *buf = rest;
    Some(head)
}

tokio::task_local! {
    /// Set while a request is answered that wants numbers of 64 bits as text.
    pub(crate) static INT64_AS_STRING: ();
}

/// A number of 64 bits, as text where the request asks for it: more than a script
/// can count exactly.
pub(crate) fn int64(n: impl Into<Value> + std::fmt::Display) -> Value {
    match INT64_AS_STRING.try_with(|()| ()) {
        Ok(()) => json!(n.to_string()),
        Err(_) => n.into(),
    }
}

/// The message as java writes it.
pub(crate) fn print<M: prost::Message + prost::Name>(message: &M, visible: bool) -> Value {
    print_wire(&M::full_name(), &message.encode_to_vec(), visible).unwrap_or_else(|| json!({}))
}

/// An account (java's `Util.printAccount`): the number of its token is text in
/// every answer.
pub(crate) fn print_account(account: &tron_proto::Account, visible: bool) -> Value {
    let mut out = print(account, visible);
    if !account.asset_issued_id.is_empty() {
        out["asset_issued_ID"] = json!(String::from_utf8_lossy(&account.asset_issued_id));
    }
    out
}

/// The same from a message's bytes; `None` where java's parser refuses them or
/// the message is not defined.
pub(crate) fn print_wire(name: &str, mut wire: &[u8], visible: bool) -> Option<Value> {
    let shape = DEFINITIONS.messages.get(name)?;
    let mut found: BTreeMap<u32, Vec<Wire<'_>>> = BTreeMap::new();
    while !wire.is_empty() {
        let key = varint(&mut wire)?;
        if key == 0 {
            break;
        }
        let value = match key & 7 {
            0 => Wire::Varint(varint(&mut wire)?),
            1 => Wire::Fixed64(u64::from_le_bytes(take(&mut wire, 8)?.try_into().ok()?)),
            2 => {
                let length = usize::try_from(varint(&mut wire)?).ok()?;
                Wire::Bytes(take(&mut wire, length)?)
            }
            // Of no field: skipped.
            5 => {
                take(&mut wire, 4)?;
                continue;
            }
            _ => return None,
        };
        found.entry(u32::try_from(key >> 3).ok()?).or_default().push(value);
    }
    let mut out = Map::new();
    for (number, field) in &shape.fields {
        let values = found.remove(number).unwrap_or_default();
        if let Some(value) = field.print(&values, shape.whole, visible)? {
            out.insert(field.name.clone(), value);
        }
    }
    Some(Value::Object(out))
}

/// The bytes of a message given as java's `JsonFormat` takes it: the names of the
/// definitions, enums by name or number, maps as lists of `{key, value}`, bytes
/// as they are printed. What the message has no field for is passed over.
pub(crate) fn read(name: &str, asked: &Value, visible: bool) -> Result<Vec<u8>, String> {
    let shape = DEFINITIONS.messages.get(name).ok_or_else(|| format!("no message {name}"))?;
    let asked = asked.as_object().ok_or_else(|| format!("{name} is not an object"))?;
    let mut out = Vec::new();
    for (number, field) in &shape.fields {
        let value = match asked.get(&field.name) {
            Some(value) if !value.is_null() => value,
            _ => continue,
        };
        let values = match value {
            Value::Array(list) if field.repeated => &list[..],
            _ => std::slice::from_ref(value),
        };
        let keep = shape.whole || field.repeated || field.one_of;
        for value in values {
            field.read(*number, value, keep, visible, &mut out).map_err(|e| format!("{}: {e}", field.name))?;
        }
    }
    Ok(out)
}

/// java's `ByteArray.fromHexString`: `0x` may be there, and the first zero may not.
pub(crate) fn from_hex(text: &str) -> Option<Vec<u8>> {
    let digits = text.strip_prefix("0x").unwrap_or(text);
    if digits.len() % 2 == 1 {
        hex::decode(format!("0{digits}")).ok()
    } else {
        hex::decode(digits).ok()
    }
}

/// One field of bytes of the message `M`, taken as `read` takes it; empty when it
/// is left out.
pub(crate) fn read_bytes<M: prost::Name>(asked: &Value, name: &str, visible: bool) -> Result<Vec<u8>, String> {
    let message = M::full_name();
    let field = DEFINITIONS.messages.get(&message).and_then(|shape| shape.fields.values().find(|f| f.name == name));
    let field = field.ok_or_else(|| format!("{message} has no {name}"))?;
    match asked.get(name) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(value) => {
            let bytes = value.as_str().ok_or_else(|| "not a text".to_owned()).and_then(|text| field.bytes(text, visible));
            bytes.map_err(|e| format!("{name}: {e}"))
        }
    }
}

impl Field {
    /// Add the value to the message; a zero only when it is to `keep`.
    fn read(&self, number: u32, value: &Value, keep: bool, visible: bool, out: &mut Vec<u8>) -> Result<(), String> {
        use prost::encoding::{encode_key, encode_varint, WireType};
        let long = match self.kind {
            Type::Message => Some(read(&self.of, value, visible)?),
            Type::String => Some(value.as_str().ok_or("not a text")?.into()),
            Type::Bytes => Some(self.bytes(value.as_str().ok_or("not a text")?, visible)?),
            _ => None,
        };
        if let Some(bytes) = long {
            if keep || !bytes.is_empty() || self.kind == Type::Message {
                encode_key(number, WireType::LengthDelimited, out);
                encode_varint(bytes.len() as u64, out);
                out.extend(bytes);
            }
            return Ok(());
        }
        let text = value.as_str();
        let whole = || value.as_i64().or_else(|| text?.parse().ok());
        let n = match self.kind {
            Type::Bool => value.as_bool().or_else(|| text?.parse().ok()).map(u64::from),
            Type::Int32 => whole().and_then(|n| i32::try_from(n).ok()).map(|n| n as u64),
            Type::Int64 => whole().map(|n| n as u64),
            Type::Enum => match (whole(), DEFINITIONS.enums.get(&self.of)) {
                (Some(n), Some((_, names))) => names.contains_key(&(n as i32)).then_some(n as u64),
                // Of an ABI a compiler writes `function`, the definition has `Function`.
                (None, Some((_, names))) => text.and_then(|text| {
                    let small = text.bytes().all(|b| b.is_ascii_lowercase());
                    let same = |name: &str| name == text || small && name.eq_ignore_ascii_case(text) && name[1..] == text[1..];
                    names.iter().find(|(_, name)| same(name)).map(|(n, _)| *n as u64)
                }),
                _ => None,
            },
            // No message of a contract has another kind.
            _ => None,
        };
        let n = n.ok_or_else(|| format!("{value} is not of its type"))?;
        if keep || n != 0 {
            encode_key(number, WireType::Varint, out);
            encode_varint(n, out);
        }
        Ok(())
    }

    fn bytes(&self, text: &str, visible: bool) -> Result<Vec<u8>, String> {
        let bytes = match self.text {
            Text::Plain => return Ok(text.into()),
            Text::Name if visible => return Ok(text.into()),
            Text::Address if text.starts_with('T') => {
                tron_crypto::base58check::decode_address(text).ok().map(|a| a.as_bytes().to_vec())
            }
            _ => from_hex(text),
        };
        bytes.ok_or_else(|| "INVALID hex String".into())
    }

    /// `Some(None)`: the field is left out.
    fn print(&self, values: &[Wire<'_>], whole: bool, visible: bool) -> Option<Option<Value>> {
        if self.repeated {
            let mut list = Vec::new();
            for value in values {
                match (*value, self.kind) {
                    (Wire::Bytes(b), Type::String | Type::Bytes | Type::Message) => {
                        list.push(self.long(b, visible)?)
                    }
                    // Numbers come packed.
                    (Wire::Bytes(mut packed), Type::Double) => {
                        while !packed.is_empty() {
                            let bits = take(&mut packed, 8)?.try_into().ok()?;
                            list.push(json!(f64::from_le_bytes(bits)));
                        }
                    }
                    (Wire::Bytes(mut packed), _) => {
                        while !packed.is_empty() {
                            list.push(self.number(varint(&mut packed)?));
                        }
                    }
                    (value, _) => list.extend(self.short(value)),
                }
            }
            return Some((whole || !list.is_empty()).then_some(Value::Array(list)));
        }
        if self.kind == Type::Message {
            // Parts of one message are one message.
            let parts: Vec<&[u8]> = values
                .iter()
                .filter_map(|v| if let Wire::Bytes(b) = v { Some(*b) } else { None })
                .collect();
            if parts.is_empty() {
                return Some(None);
            }
            return self.long(&parts.concat(), visible).map(Some);
        }
        let mut last = None;
        for value in values {
            let printed = match (*value, self.kind) {
                (Wire::Bytes(b), Type::String | Type::Bytes) => {
                    Some((self.long(b, visible)?, b.is_empty()))
                }
                (Wire::Bytes(_), _) => None,
                (value @ (Wire::Varint(n) | Wire::Fixed64(n)), _) => {
                    self.short(value).map(|printed| (printed, n == 0))
                }
            };
            // A value of another wire type is not this field's.
            last = printed.or(last);
        }
        Some(match last {
            Some((value, unset)) if !unset || whole || self.one_of => Some(value),
            None if whole && !self.one_of => Some(match self.kind {
                Type::String | Type::Bytes => json!(""),
                Type::Double => json!(0.0),
                _ => self.number(0),
            }),
            _ => None,
        })
    }

    fn short(&self, value: Wire<'_>) -> Option<Value> {
        match (value, self.kind) {
            (_, Type::String | Type::Bytes | Type::Message) => None,
            (Wire::Fixed64(bits), Type::Double) => Some(json!(f64::from_bits(bits))),
            (Wire::Varint(_), Type::Double) => None,
            (Wire::Varint(n), _) => Some(self.number(n)),
            _ => None,
        }
    }

    fn number(&self, n: u64) -> Value {
        match self.kind {
            Type::Bool => json!(n != 0),
            Type::Int32 => json!(n as i32),
            Type::Uint32 => json!(n as u32),
            Type::Uint64 => int64(n),
            Type::Enum => json!(DEFINITIONS.enum_name(&self.of, n as i32)),
            _ => int64(n as i64),
        }
    }

    fn long(&self, bytes: &[u8], visible: bool) -> Option<Value> {
        Some(match (self.kind, self.text) {
            (Type::Message, _) => print_wire(&self.of, bytes, visible)?,
            (Type::String, _) => json!(std::str::from_utf8(bytes).ok()?),
            (_, Text::Plain) => json!(String::from_utf8_lossy(bytes)),
            (_, Text::Address) if visible && bytes.len() <= MAX_BASE58_ADDRESS_SIZE => {
                json!(tron_crypto::base58check::encode_check(bytes))
            }
            (_, Text::Name) if visible => match std::str::from_utf8(bytes) {
                Ok(text) => json!(text),
                Err(_) => json!(hex::encode(bytes)),
            },
            _ => json!(hex::encode(bytes)),
        })
    }
}

/// A transaction made here, which has no other bytes than its encoding.
pub(crate) fn print_transaction(transaction: &Transaction, visible: bool) -> Value {
    print_transaction_of(transaction, &[], visible)
}

/// A transaction as java's `Util.printTransactionToJSON` writes it: with its
/// id, the bytes it signs and its contracts decoded. `wire` is the transaction as
/// it is stored or was sent: the decoded one has lost the fields not known here.
pub(crate) fn print_transaction_of(transaction: &Transaction, wire: &[u8], visible: bool) -> Value {
    let raw = transaction.raw_data.as_ref();
    let bytes = tron_types::raw_data_from_tx_bytes(wire).map(<[u8]>::to_vec);
    let bytes = bytes.unwrap_or_else(|| raw.map(|raw| raw.encode_to_vec()).unwrap_or_default());
    let id = tron_crypto::hash::sha256(&bytes);
    let mut out = print(transaction, visible);
    let contracts = raw.map_or(&[][..], |raw| &raw.contract);
    // One whose bytes are not of its type is left out, as in java.
    let printed: Vec<Value> = contracts.iter().filter_map(|c| print_contract(c, visible)).collect();
    if out.get("raw_data").is_none() {
        out["raw_data"] = json!({});
    }
    out["raw_data"]["contract"] = json!(printed);
    out["raw_data_hex"] = json!(hex::encode(&bytes));
    out["txID"] = json!(hex::encode(id));
    let deployed = contracts
        .iter()
        .filter(|c| c.r#type == ContractType::CreateSmartContract as i32)
        .filter_map(|c| tron_proto::decode_lenient::<tron_proto::CreateSmartContract>(c.parameter.as_ref()?.value.as_slice()).ok())
        .next_back();
    if let Some(deployed) = deployed {
        let at = tron_tvm::execute::derive_top_level_contract_address(&id, &deployed.owner_address);
        // In hexadecimal with `visible` too.
        out["contract_address"] = json!(hex::encode(at));
    }
    out
}

fn print_contract(contract: &Contract, visible: bool) -> Option<Value> {
    let empty = prost_types::Any::default();
    let parameter = contract.parameter.as_ref().unwrap_or(&empty);
    let kind = ContractType::try_from(contract.r#type).ok();
    let mut inside = json!({"type_url": parameter.type_url});
    if let Some(kind) = kind {
        let message = format!("protocol.{}", kind.as_str_name());
        // `CustomContract` and `GetContract` are types without a message.
        if DEFINITIONS.messages.contains_key(&message) {
            if parameter.type_url.rsplit('/').next() != Some(message.as_str()) {
                return None;
            }
            inside["value"] = print_wire(&message, &parameter.value, visible)?;
        }
    }
    let mut out = json!({
        "parameter": inside,
        "type": kind.map_or("UNRECOGNIZED", |kind| kind.as_str_name()),
    });
    if contract.permission_id > 0 {
        out["Permission_id"] = json!(contract.permission_id);
    }
    Some(out)
}

/// A transaction's result. With `visible` the addresses of its logs, 20 bytes
/// each, are written as the other addresses are (java's
/// `convertLogAddressToTronAddress`).
pub(crate) fn print_transaction_info(info: &TransactionInfo, visible: bool) -> Value {
    if !visible {
        return print(info, false);
    }
    let mut info = info.clone();
    for log in &mut info.log {
        let missing = 20usize.saturating_sub(log.address.len());
        if (1..=20).contains(&log.address.len()) {
            log.address.splice(0..0, std::iter::once(0x41).chain(std::iter::repeat_n(0, missing)));
        }
    }
    print(&info, true)
}

/// [`print_block`] without the transactions, which are not read for it.
pub(crate) fn print_block_header(id: &tron_types::BlockId, stored: &[u8], visible: bool) -> Value {
    /// A `Block` of which only the header is wanted.
    #[derive(prost::Message)]
    struct Header {
        #[prost(message, optional, tag = "2")]
        block_header: Option<BlockHeader>,
    }
    let Ok(block) = Header::decode(stored) else { return json!({}) };
    print_header(id, block.block_header.as_ref(), visible)
}

fn print_header(id: &tron_types::BlockId, header: Option<&BlockHeader>, visible: bool) -> Value {
    let mut out = json!({"blockID": hex::encode(id.as_bytes())});
    if let Some(header) = header {
        out["block_header"] = print(header, visible);
    }
    out
}

/// A stored block as java's `Util.printBlockToJSON` writes it; `{}` for bytes that
/// are none.
pub(crate) fn print_block(id: &tron_types::BlockId, stored: &[u8], visible: bool) -> Value {
    let Ok(block) = tron_types::wire::read_block(stored) else { return json!({}) };
    let wires = tron_types::tx_spans_from_block_bytes(stored).unwrap_or_default();
    let mut out = print_header(id, block.block_header.as_ref(), visible);
    if !block.transactions.is_empty() {
        let wire = |at: usize| wires.get(at).copied().unwrap_or_default();
        let transactions = block.transactions.iter().enumerate();
        out["transactions"] = transactions.map(|(at, tx)| print_transaction_of(tx, wire(at), visible)).collect();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tron_proto::{transaction::result::ContractResult, *};

    const A: [u8; 21] = [0x41; 21];

    #[test]
    fn every_field_java_names_is_defined() {
        for name in ADDRESSES.iter().chain(NAMES) {
            let (message, field) = name.rsplit_once('.').unwrap();
            let shape = DEFINITIONS.messages.get(&format!("protocol.{message}"));
            assert!(
                shape.is_some_and(|s| s.fields.values().any(|f| f.name == field && f.kind == Type::Bytes)),
                "{name}"
            );
        }
        for name in WHOLE {
            assert!(DEFINITIONS.messages.contains_key(*name), "{name}");
        }
    }

    #[test]
    fn unset_fields_are_left_out_and_names_are_the_definitions() {
        let row = DelegatedResource {
            from: A.to_vec(),
            to: A.to_vec(),
            frozen_balance_for_energy: 7,
            ..Default::default()
        };
        let hex = hex::encode(A);
        assert_eq!(
            print(&row, false),
            json!({"from": hex, "to": hex, "frozen_balance_for_energy": 7})
        );
        let base58 = tron_crypto::base58check::encode_check(&A);
        assert_eq!(print(&row, true)["from"], json!(base58));
    }

    #[test]
    fn enums_maps_empty_messages_and_text() {
        let info = TransactionInfo {
            id: vec![1; 32],
            res_message: b"no".to_vec(),
            receipt: Some(ResourceReceipt {
                result: ContractResult::OutOfEnergy as i32,
                ..Default::default()
            }),
            internal_transactions: vec![InternalTransaction {
                call_value_info: vec![Default::default()],
                ..Default::default()
            }],
            cancel_unfreeze_v2_amount: [("BANDWIDTH".to_owned(), 0)].into(),
            ..Default::default()
        };
        assert_eq!(
            print(&info, true),
            json!({
                "id": "01".repeat(32),
                "resMessage": "no",
                "receipt": {"result": "OUT_OF_ENERGY"},
                "internal_transactions": [{"callValueInfo": [{}]}],
                "cancel_unfreezeV2_amount": [{"key": "BANDWIDTH", "value": 0}],
            })
        );
        assert_eq!(print(&info, false)["resMessage"], json!("6e6f"));
        let unknown = ResourceReceipt { result: 99, ..Default::default() };
        assert_eq!(print(&unknown, false)["result"], json!("UNKNOWN_ENUM_VALUE_contractResult_99"));
    }

    #[test]
    fn negative_numbers_and_a_balance_trace_with_its_zeros() {
        let trace = BlockBalanceTrace {
            transaction_balance_trace: vec![TransactionBalanceTrace {
                operation: vec![transaction_balance_trace::Operation {
                    amount: -5,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            print(&trace, false),
            json!({
                "timestamp": 0,
                "transaction_balance_trace": [{
                    "transaction_identifier": "", "type": "", "status": "",
                    "operation": [{"operation_identifier": 0, "address": "", "amount": -5}],
                }],
            })
        );
    }

    /// Printed and read again, a message is the same, zeros of a map too.
    #[test]
    fn what_is_printed_is_read() {
        fn same<M: prost::Message + prost::Name + PartialEq + Default>(message: M) {
            for visible in [false, true] {
                let bytes = read(&M::full_name(), &print(&message, visible), visible).unwrap();
                assert!(M::decode(&bytes[..]).unwrap() == message, "{} {visible}", M::full_name());
            }
        }
        same(TransferAssetContract { asset_name: b"1000001".to_vec(), owner_address: A.to_vec(), to_address: A.to_vec(), amount: -5 });
        same(ProposalCreateContract { owner_address: A.to_vec(), parameters: [(0, 0), (9, 1)].into() });
        let vote = vote_witness_contract::Vote { vote_address: A.to_vec(), vote_count: 3 };
        same(VoteWitnessContract { owner_address: A.to_vec(), votes: vec![vote.clone(), vote], ..Default::default() });
        same(DelegateResourceContract { owner_address: A.to_vec(), resource: 1, lock: true, ..Default::default() });
        let entry = smart_contract::abi::Entry { name: "f".into(), r#type: 2, ..Default::default() };
        let contract = SmartContract {
            abi: Some(smart_contract::Abi { entrys: vec![entry] }),
            bytecode: vec![0x60],
            name: "Coin".into(),
            ..Default::default()
        };
        same(CreateSmartContract { owner_address: A.to_vec(), new_contract: Some(contract), ..Default::default() });
        let read = |value: Value| read("protocol.DelegateResourceContract", &value, false);
        let resource = |value: Value| read(json!({"resource": value, "contractType": "x"})).ok();
        assert_eq!((resource(json!(1)), resource(json!("ENERGY"))), (Some(vec![16, 1]), Some(vec![16, 1])));
        assert_eq!((resource(json!("BANDWIDTH")), resource(json!(null))), (Some(vec![]), Some(vec![])));
        let entry = |kind: &str| super::read("protocol.SmartContract.ABI.Entry", &json!({"type": kind}), false).ok();
        assert_eq!((entry("event"), entry("Event"), entry("eVent")), (Some(vec![48, 3]), Some(vec![48, 3]), None));
        for wrong in [json!({"resource": "GAS"}), json!({"balance": "ten"}), json!({"owner_address": "xyz"}), json!([])] {
            assert!(read(wrong.clone()).is_err(), "{wrong}");
        }
    }

    #[test]
    fn bytes_that_are_no_message_are_refused_and_strange_fields_are_skipped() {
        assert_eq!(print_wire("protocol.TransferContract", &[0x0a, 5, 1], false), None);
        // `amount` as bytes, then as a number.
        let wire = [0x1a, 1, 9, 0x18, 3];
        assert_eq!(
            print_wire("protocol.TransferContract", &wire, false),
            Some(json!({"amount": 3}))
        );
    }

    #[test]
    fn what_a_header_keeps_for_itself_is_not_told() {
        let raw = block_header::Raw { number: 5, unparsed_fields: vec![0x78, 1], ..Default::default() };
        let header = BlockHeader { raw_data: Some(raw), ..Default::default() };
        assert_eq!(print(&header, false), json!({"raw_data": {"number": 5}}));
    }

    #[test]
    fn a_logs_address_is_base58_only_when_visible() {
        let log = |address: Vec<u8>| transaction_info::Log { address, ..Default::default() };
        let info = TransactionInfo {
            log: vec![log(vec![0x41; 20]), log(vec![]), log(vec![9; 32]), log(vec![5])],
            ..Default::default()
        };
        assert_eq!(print_transaction_info(&info, false)["log"][0], json!({"address": "41".repeat(20)}));
        let mut short = [0; 21];
        short[0] = 0x41;
        short[20] = 5;
        let base58 = |bytes: &[u8]| tron_crypto::base58check::encode_check(bytes);
        assert_eq!(
            print_transaction_info(&info, true)["log"],
            json!([{"address": base58(&A)}, {}, {"address": base58(&[9; 32])}, {"address": base58(&short)}])
        );
    }

    fn transaction(kind: ContractType, value: Vec<u8>) -> Transaction {
        let parameter = prost_types::Any {
            type_url: format!("type.googleapis.com/protocol.{}", kind.as_str_name()),
            value,
        };
        Transaction {
            raw_data: Some(transaction::Raw {
                contract: vec![Contract {
                    r#type: kind as i32,
                    parameter: Some(parameter),
                    ..Default::default()
                }],
                timestamp: 1,
                ..Default::default()
            }),
            signature: vec![vec![7]],
            ret: vec![transaction::Result { contract_ret: 1, ..Default::default() }],
            ..Default::default()
        }
    }

    #[test]
    fn a_deployment_has_its_whole_contract_and_the_address_it_makes() {
        use smart_contract::{abi, Abi};
        let entry = abi::Entry { name: "f".into(), r#type: 2, state_mutability: 3, ..Default::default() };
        let create = CreateSmartContract {
            owner_address: A.to_vec(),
            new_contract: Some(SmartContract {
                origin_address: A.to_vec(),
                abi: Some(Abi { entrys: vec![entry] }),
                bytecode: vec![0x60],
                name: "Coin".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let tx = transaction(ContractType::CreateSmartContract, create.encode_to_vec());
        let raw = tx.raw_data.as_ref().unwrap().encode_to_vec();
        let id = tron_crypto::hash::sha256(&raw);
        let at = tron_tvm::execute::derive_top_level_contract_address(&id, &A);
        let base58 = tron_crypto::base58check::encode_check(&A);
        assert_eq!(
            print_transaction(&tx, true),
            json!({
                "ret": [{"contractRet": "SUCCESS"}],
                "signature": ["07"],
                "txID": hex::encode(id),
                "raw_data_hex": hex::encode(&raw),
                "contract_address": hex::encode(at),
                "raw_data": {
                    "timestamp": 1,
                    "contract": [{
                        "type": "CreateSmartContract",
                        "parameter": {
                            "type_url": "type.googleapis.com/protocol.CreateSmartContract",
                            "value": {
                                "owner_address": base58,
                                "new_contract": {
                                    "origin_address": base58,
                                    "abi": {"entrys": [{"name": "f", "type": "Function", "stateMutability": "Nonpayable"}]},
                                    "bytecode": "60",
                                    "name": "Coin",
                                },
                            },
                        },
                    }],
                },
            })
        );
    }

    /// Bytes of a transaction of the main network: `BANDWIDTH` is the unset
    /// value and is left out.
    #[test]
    fn a_contract_of_the_network_is_decoded() {
        let value = "0a1541df4c13530f20bd279f60257ee7db35563155f50c18e3c8bd9603\
                     221541c1ad43b988ed5f2799b715953820e283372ff62b";
        let tx = transaction(ContractType::UnDelegateResourceContract, hex::decode(value).unwrap());
        assert_eq!(
            print_transaction(&tx, false)["raw_data"]["contract"][0]["parameter"]["value"],
            json!({
                "owner_address": "41df4c13530f20bd279f60257ee7db35563155f50c",
                "balance": 852452451,
                "receiver_address": "41c1ad43b988ed5f2799b715953820e283372ff62b",
            })
        );
    }

    #[test]
    fn every_type_of_contract_with_a_message_is_decoded() {
        for number in 0..100 {
            let Ok(kind) = ContractType::try_from(number) else { continue };
            let known = !matches!(kind, ContractType::CustomContract | ContractType::GetContract);
            let printed = print_transaction(&transaction(kind, Vec::new()), false);
            let parameter = &printed["raw_data"]["contract"][0]["parameter"];
            assert_eq!(parameter.get("value"), known.then(|| json!({})).as_ref(), "{kind:?}");
        }
    }

    #[test]
    fn a_contract_whose_bytes_are_not_of_its_type_is_left_out() {
        let mut tx = transaction(ContractType::TransferContract, vec![0x0a, 5, 1]);
        assert_eq!(print_transaction(&tx, false)["raw_data"]["contract"], json!([]));
        let raw = tx.raw_data.as_mut().unwrap();
        raw.contract[0].parameter = Some(prost_types::Any {
            type_url: "type.googleapis.com/protocol.VoteAssetContract".into(),
            value: Vec::new(),
        });
        assert_eq!(print_transaction(&tx, false)["raw_data"]["contract"], json!([]));
    }
}

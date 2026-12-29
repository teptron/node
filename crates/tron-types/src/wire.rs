//! Transactions and blocks in the bytes java-tron gives them.
//!
//! java-tron names a transaction by the hash of `raw_data` as protobuf-java
//! writes it after reading it: fields it knows in the order of their numbers,
//! those with a default value left out, then the fields it does not know, by
//! number, byte for byte. A transaction that comes in this form keeps its bytes
//! and has its own hash for an id; one that comes in another (fields in another
//! order, a zero written out, a field given twice, a number in more bytes than
//! it needs) gets the bytes and the id of this form, and its signature must be
//! over that. The same holds for a block, its header and its `txTrieRoot`.
//! Decoding here loses the unknown fields, so the form is made from the bytes and
//! carried beside the decoded message.

use std::collections::hash_map::{Entry, HashMap};
use std::sync::LazyLock;

use prost::{DecodeError, Message};
use tron_crypto::hash::{sha256, sha256_pair};
use tron_proto::block_header::Raw as BlockHeaderRaw;
use tron_proto::transaction::contract::ContractType;
use tron_proto::wire::{put_bytes, put_varint, read_field, Kind, Shape, Unknown, Value};
use tron_proto::{Block, BlockHeader, Transaction, TransactionRet};

fn message(name: &str) -> &'static Shape {
    Shape::of(name).expect("a message of java's definitions")
}

static TRANSACTION: LazyLock<&Shape> = LazyLock::new(|| message("protocol.Transaction"));
static BLOCK: LazyLock<&Shape> = LazyLock::new(|| message("protocol.Block"));
static HEADER: LazyLock<&Shape> = LazyLock::new(|| message("protocol.BlockHeader"));
static HEADER_RAW: LazyLock<&Shape> = LazyLock::new(|| message("protocol.BlockHeader.raw"));
static TRANSACTION_RAW: LazyLock<&Shape> = LazyLock::new(|| message("protocol.Transaction.raw"));
static SHIELDED_TRANSFER: LazyLock<&Shape> = LazyLock::new(|| message("protocol.ShieldedTransferContract"));
static SPEND: LazyLock<&Shape> = LazyLock::new(|| message("protocol.SpendDescription"));
static PQ_AUTH_SIG: LazyLock<Kind> =
    LazyLock::new(|| Kind::message("protocol.PQAuthSig").expect("a message of java's definitions"));

/// java's `PER_SIGN_LENGTH`.
const SIGNATURE_LENGTH: usize = 65;

/// The number of `Transaction.ret`.
const RESULTS: u32 = 5;

/// `bytes` of a transaction as java keeps and relays it: in its own encoding,
/// without the results its sender wrote (`TransactionCapsule.resetResult`) and
/// without what java does not know beside `raw_data` (`sanitize`). What it does
/// not know inside `raw_data` is signed and stays. `knows_pq`: this chain's java
/// knows `pq_auth_sig`. `None` for bytes that are no protobuf message.
pub fn transaction_as_java_keeps_it(bytes: &[u8], knows_pq: bool) -> Option<Vec<u8>> {
    let form = java_form(&[bytes], &TRANSACTION, knows_pq, 0)?;
    Some(form.known.into_iter().filter(|(number, _)| *number != RESULTS).flat_map(|(_, field)| field).collect())
}

/// A block a peer sent, read, and its bytes as java keeps and relays it
/// (`BlockCapsule.sanitize`): in its own encoding, the transactions with all they
/// carry, without what java does not know beside the transactions and beside the
/// header's `raw_data`, and with no more of the witness's signature than java
/// reads. The bytes are `None` when they are those that came, as from every java
/// node. `None` for what java refuses.
pub fn receive_block(bytes: &[u8], knows_pq: bool) -> Option<(Block, Option<Vec<u8>>)> {
    if let Ok(block) = Block::decode(bytes) {
        let as_java = block.block_header.as_ref().is_none_or(|header| {
            header.witness_signature.len() <= SIGNATURE_LENGTH
                && (knows_pq || header.pq_auth_sig.is_none())
                && header.raw_data.as_ref().is_none_or(|raw| raw.unparsed_fields.is_empty())
        });
        if as_java && block.transactions.iter().all(entries_are_whole) && block.encode_to_vec() == bytes {
            return Some((block, None));
        }
    }
    let kept = block_as_java_keeps_it(bytes, knows_pq)?;
    Some((read_block(&kept).ok()?, (kept != bytes).then_some(kept)))
}

fn block_as_java_keeps_it(bytes: &[u8], knows_pq: bool) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(bytes.len());
    for (number, field) in java_form(&[bytes], &BLOCK, knows_pq, 0)?.known {
        if number == 1 {
            out.extend_from_slice(&field);
            continue;
        }
        let mut header = Vec::new();
        for (number, field) in java_form(&[content(&field)?], &HEADER, knows_pq, 1)?.known {
            match number {
                2 => {
                    let signature = content(&field)?;
                    put_bytes(&mut header, 2, &signature[..signature.len().min(SIGNATURE_LENGTH)]);
                }
                _ => header.extend_from_slice(&field),
            }
        }
        put_bytes(&mut out, number, &header);
    }
    Some(out)
}

/// The content of one length-delimited field.
fn content(mut field: &[u8]) -> Option<&[u8]> {
    match read_field(&mut field, 0)? {
        (_, Value::Bytes(content)) => Some(content),
        _ => None,
    }
}

/// A block of this node's store, of the history file or of a stream, read. What
/// java does not know of the header's `raw_data` is in `unparsed_fields`: it
/// belongs to what the witness signed and to the block's id.
pub fn read_block(bytes: &[u8]) -> Result<Block, DecodeError> {
    let mut block: Block = tron_proto::decode_lenient(bytes)?;
    if let Some(raw) = block.block_header.as_mut().and_then(|header| header.raw_data.as_mut()) {
        raw.unparsed_fields.clear();
        let headers = spans(bytes, 2).unwrap_or_default().concat();
        let signed = spans(&headers, 1).unwrap_or_default().concat();
        if raw.encode_to_vec() != signed {
            raw.unparsed_fields = java_form(&[&signed], &HEADER_RAW, true, 2).map_or(Vec::new(), |form| form.unknown);
        }
    }
    Ok(block)
}

/// The header [`read_block`] gives, or its error. The transactions are not made into messages
/// where it is certain that `read_block` takes them.
pub fn read_header(bytes: &[u8]) -> Result<Option<BlockHeader>, DecodeError> {
    if is_plain(bytes, &BLOCK) {
        if let Some([header]) = spans(bytes, 2).as_deref() {
            return Ok(Some(tron_proto::decode_lenient(header)?));
        }
    }
    Ok(read_block(bytes)?.block_header)
}

/// When a block was made; 0 if its header does not say.
pub fn block_time(block: &Block) -> i64 {
    block.block_header.as_ref().and_then(|header| header.raw_data.as_ref()).map_or(0, |raw| raw.timestamp)
}

/// The time of a block of this node's store and the ids of its transactions, from its
/// bytes alone ([`plain_block`]).
pub fn time_and_tx_ids(row: &[u8]) -> Option<(i64, Vec<[u8; 32]>)> {
    plain_block(row).map(|block| (block.time, block.tx_ids()))
}

/// What the bytes of a block say without being decoded.
pub struct PlainBlock<'a> {
    pub time: i64,
    /// The `raw_data` of each transaction, where it has one.
    raw_data: Vec<Option<&'a [u8]>>,
}

impl PlainBlock<'_> {
    pub fn tx_ids(&self) -> Vec<[u8; 32]> {
        // A transaction without `raw_data` has no id.
        self.raw_data.iter().map(|raw| raw.map_or([0; 32], sha256)).collect()
    }
}

/// A block of this node's store by its bytes alone; [`read_block`] makes a message of
/// everything in it. `None` unless each field is one of the definitions with its own wire
/// type, and each message that is there once at most is written once: only then it is
/// certain that `read_block` takes the bytes and finds the same.
pub fn plain_block(row: &[u8]) -> Option<PlainBlock<'_>> {
    if !is_plain(row, &BLOCK) {
        return None;
    }
    fn once(message: &[u8], number: u32) -> Option<Option<&[u8]>> {
        match spans(message, number)?[..] {
            [] => Some(None),
            [content] => Some(Some(content)),
            _ => None,
        }
    }
    let raw_data = spans(row, 1)?.into_iter().map(|tx| once(tx, 1)).collect::<Option<_>>()?;
    let mut raw = once(once(row, 2)?.unwrap_or_default(), 1)?.unwrap_or_default();
    let mut time = 0;
    while !raw.is_empty() {
        if let (1, Value::Varint(value)) = read_field(&mut raw, 0)? {
            time = value as i64;
        }
    }
    Some(PlainBlock { time, raw_data })
}

/// Whether `bytes` hold nothing but fields of `shape`, each with its own wire type, on
/// every level, and all strings are UTF-8.
fn is_plain(mut bytes: &[u8], shape: &Shape) -> bool {
    while !bytes.is_empty() {
        let Some((number, value)) = read_field(&mut bytes, 0) else { return false };
        let Some(field) = shape.field(number) else { return false };
        let as_defined = match (field.kind, value) {
            (Kind::Bytes, Value::Bytes(content)) => !field.text || std::str::from_utf8(content).is_ok(),
            (Kind::Message(_), Value::Bytes(content)) => {
                field.kind.shape().is_some_and(|inside| is_plain(content, inside))
            }
            (kind, Value::Varint(value)) => kind.number(value).is_some(),
            _ => false,
        };
        if !as_defined {
            return false;
        }
    }
    true
}

/// The `raw_data` of a block's header as java writes it: what the witness signs
/// and what the block's id is made of.
pub fn header_raw_bytes(raw: &BlockHeaderRaw) -> Vec<u8> {
    if raw.unparsed_fields.is_empty() {
        return raw.encode_to_vec();
    }
    let known = BlockHeaderRaw { unparsed_fields: Vec::new(), ..raw.clone() };
    [known.encode_to_vec(), raw.unparsed_fields.clone()].concat()
}

/// The contents of the length-delimited fields with this number, in their order.
/// `None` for bytes that are no message.
pub fn spans(mut bytes: &[u8], number: u32) -> Option<Vec<&[u8]>> {
    let mut found = Vec::new();
    while !bytes.is_empty() {
        if let (at, Value::Bytes(content)) = read_field(&mut bytes, 0)? {
            if at == number {
                found.push(content);
            }
        }
    }
    Some(found)
}

/// A message as protobuf-java writes it after reading it.
struct Form {
    /// The fields it knows, by number; a repeated one is one entry.
    known: Vec<(u32, Vec<u8>)>,
    unknown: Vec<u8>,
}

impl Form {
    fn message(self) -> Vec<u8> {
        let mut out = self.known.into_iter().map(|(_, field)| field).collect::<Vec<_>>().concat();
        out.extend_from_slice(&self.unknown);
        out
    }
}

/// `pieces`: the contents of a message given in one field or, merged by java, in
/// several; each is a message by itself. Every message is written once, after all
/// its pieces are found, so the work grows with the bytes and not with their
/// square.
fn java_form(pieces: &[&[u8]], shape: &Shape, knows_pq: bool, depth: usize) -> Option<Form> {
    // Numbers, bytes and repeated fields, encoded.
    let mut known: Vec<Option<Vec<u8>>> = shape.fields.iter().map(|_| None).collect();
    // The pieces of the messages that may be there once only.
    let mut parts: Vec<Vec<&[u8]>> = vec![Vec::new(); shape.fields.len()];
    // The entries of the maps, and the place of each key: java's maps keep the
    // order the keys came in, and the last value of a key.
    let mut entries: Vec<(usize, Vec<u8>)> = Vec::new();
    let mut places: HashMap<(usize, Vec<u8>), usize> = HashMap::new();
    let mut unknown = Unknown::default();
    for piece in pieces {
        let mut bytes = *piece;
        #[cfg(test)]
        tests::READ.with(|read| read.set(read.get() + bytes.len()));
        while !bytes.is_empty() {
            let (number, value) = read_field(&mut bytes, depth)?;
            let field = shape.fields.iter().position(|field| {
                field.number == number
                    && match value {
                        Value::Varint(_) => field.kind.number(0).is_some(),
                        Value::Bytes(_) => {
                            field.kind == Kind::Bytes
                                || field.kind.shape().is_some() && (knows_pq || field.kind != *PQ_AUTH_SIG)
                        }
                        // None of these messages has a fixed number or a group.
                        _ => false,
                    }
            });
            let Some(at) = field else {
                unknown.add(number, value);
                continue;
            };
            let field = &shape.fields[at];
            match (field.kind.shape(), value) {
                // The last one counts, and a default is not written.
                (_, Value::Varint(value)) => {
                    known[at] = field.kind.number(value).filter(|value| *value != 0).map(|value| {
                        let mut out = Vec::new();
                        put_varint(&mut out, number, value);
                        out
                    });
                }
                (Some(entry), Value::Bytes(content)) if entry.map_entry => {
                    let (key, entry) = map_entry(content, entry, knows_pq, depth + 1)?;
                    match places.entry((at, key)) {
                        Entry::Occupied(place) => entries[*place.get()].1 = entry,
                        Entry::Vacant(place) => {
                            place.insert(entries.len());
                            entries.push((at, entry));
                        }
                    }
                }
                (Some(inside), Value::Bytes(content)) if field.repeated => {
                    let content = java_form(&[content], inside, knows_pq, depth + 1)?.message();
                    put_bytes(known[at].get_or_insert_default(), number, &content);
                }
                (Some(_), Value::Bytes(content)) => parts[at].push(content),
                (None, Value::Bytes(content)) if field.repeated => {
                    put_bytes(known[at].get_or_insert_default(), number, content);
                }
                (None, Value::Bytes(content)) => {
                    known[at] = (!content.is_empty()).then(|| {
                        let mut out = Vec::new();
                        put_bytes(&mut out, number, content);
                        out
                    });
                }
                _ => unreachable!("the wire type was matched above"),
            }
        }
    }
    for (at, entry) in entries {
        put_bytes(known[at].get_or_insert_default(), shape.fields[at].number, &entry);
    }
    for (at, parts) in parts.iter().enumerate().filter(|(_, parts)| !parts.is_empty()) {
        let field = &shape.fields[at];
        let content = java_form(parts, field.kind.shape()?, knows_pq, depth + 1)?.message();
        put_bytes(known[at].get_or_insert_default(), field.number, &content);
    }
    let known = shape.fields.iter().zip(known).filter_map(|(field, encoded)| Some((field.number, encoded?)));
    Some(Form { known: known.collect(), unknown: unknown.encoded() })
}

/// The entry of a map, and its key: java writes the key and the value, defaults
/// too, and drops the rest (`MapEntryLite`).
fn map_entry(bytes: &[u8], shape: &Shape, knows_pq: bool, depth: usize) -> Option<(Vec<u8>, Vec<u8>)> {
    let mut form = java_form(&[bytes], shape, knows_pq, depth)?;
    let mut half = |number: u32| {
        let written = form.known.iter_mut().find(|(at, _)| *at == number).map(|(_, half)| std::mem::take(half));
        written.unwrap_or_else(|| {
            let mut out = Vec::new();
            match shape.field(number).map(|field| field.kind.number(0)) {
                Some(Some(zero)) => put_varint(&mut out, number, zero),
                _ => put_bytes(&mut out, number, &[]),
            }
            out
        })
    };
    let (key, value) = (half(1), half(2));
    let entry = [key.as_slice(), &value].concat();
    Some((key, entry))
}

/// What the proofs and signatures of a shielded transfer are over (java
/// `TransactionCapsule.hashShieldTransaction`): `raw_data` with the transfer as
/// its one contract, without the signatures inside it, behind the hash of the
/// token's id. What java does not know stays where java copies it: in
/// `raw_data`, in the notes spent and received, not in the contract. `None` for
/// any other transaction and for a parameter not named as this contract.
pub fn shielded_hash(raw_data: &[u8]) -> Option<[u8; 32]> {
    const TYPE: [u8; 2] = [0x08, ContractType::ShieldedTransferContract as u8];
    const NAME: &[u8] = b"protocol.ShieldedTransferContract";
    const CONTRACT: u32 = 11;
    let contract = *spans(raw_data, CONTRACT)?.first().filter(|contract| contract.starts_with(&TYPE))?;
    let parameter = *spans(contract, 2)?.first()?;
    let url = *spans(parameter, 1)?.last()?;
    url.strip_suffix(NAME)?.strip_suffix(b"/")?;
    let transfer = spans(parameter, 2)?.last().copied().unwrap_or_default();

    let mut signed = Vec::with_capacity(transfer.len());
    for (number, field) in java_form(&[transfer], &SHIELDED_TRANSFER, true, 0)?.known {
        match number {
            // The notes spent, each without `spend_authority_signature`.
            3 => {
                for spend in spans(&field, number)? {
                    let mut spend = java_form(&[spend], &SPEND, true, 0)?;
                    spend.known.retain(|(number, _)| *number != 6);
                    put_bytes(&mut signed, number, &spend.message());
                }
            }
            // `binding_signature`.
            5 => {}
            _ => signed.extend(field),
        }
    }
    let mut parameter = Vec::with_capacity(signed.len() + 64);
    put_bytes(&mut parameter, 1, &[b"type.googleapis.com/", NAME].concat());
    if !signed.is_empty() {
        put_bytes(&mut parameter, 2, &signed);
    }
    let mut contract = TYPE.to_vec();
    put_bytes(&mut contract, 2, &parameter);
    let mut raw = java_form(&[raw_data], &TRANSACTION_RAW, true, 0)?;
    for (number, field) in &mut raw.known {
        if *number == CONTRACT {
            field.clear();
            put_bytes(field, CONTRACT, &contract);
        }
    }
    Some(sha256_pair(&sha256(crate::chain().zen_token_id().as_bytes()), &raw.message()))
}

/// What java measures of a transaction as it keeps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxSizes {
    /// All of it (`getSerializedSize`, and the length of `getData`).
    pub whole: i64,
    /// The same without its results (`clearRet`).
    pub without_results: i64,
    /// The results by themselves, without the field around each
    /// (`getResultSerializedSize`).
    pub results: i64,
}

impl TxSizes {
    /// Of a transaction's bytes as java writes them: from [`receive_block`], the
    /// node's store or [`transaction_bytes`]. `None` for what is no message.
    pub fn of(bytes: &[u8]) -> Option<Self> {
        let whole = bytes.len() as i64;
        let mut sizes = Self { whole, without_results: whole, results: 0 };
        let mut left = bytes;
        while !left.is_empty() {
            let before = left.len();
            if let (RESULTS, Value::Bytes(result)) = read_field(&mut left, 0)? {
                sizes.without_results -= (before - left.len()) as i64;
                sizes.results += result.len() as i64;
            }
        }
        Some(sizes)
    }

    /// Of a transaction made in memory; decoding one has lost what java does not know.
    pub fn of_message(tx: &Transaction) -> Self {
        Self::of(&encode_transaction(tx)).expect("written here")
    }
}

/// Whether prost writes the maps of `tx` as java does: java writes the key and the
/// value of every entry, prost leaves out what is empty or zero. A block has no
/// other maps.
fn entries_are_whole(tx: &Transaction) -> bool {
    let mut entries = tx.ret.iter().flat_map(|result| &result.cancel_unfreeze_v2_amount);
    entries.all(|(key, value)| !key.is_empty() && *value != 0)
}

/// The bytes java writes for `tx`.
pub fn encode_transaction(tx: &Transaction) -> Vec<u8> {
    let bytes = tx.encode_to_vec();
    if entries_are_whole(tx) {
        return bytes;
    }
    java_form(&[&bytes], &TRANSACTION, true, 0).expect("written here").message()
}

/// The bytes java writes for what the transactions of a block did. The entries of
/// `cancel_unfreezeV2_amount` stand as they come out of the `HashMap` java collects
/// them in (`CancelAllUnfreezeV2Actuator`), those of nothing too.
pub fn encode_results(results: &TransactionRet) -> Vec<u8> {
    const INFOS: u32 = 3;
    const CANCELLED: u32 = 29;
    const ORDER: [&str; 3] = ["ENERGY", "TRON_POWER", "BANDWIDTH"];
    if results.transactioninfo.iter().all(|info| info.cancel_unfreeze_v2_amount.is_empty()) {
        return results.encode_to_vec();
    }
    let TransactionRet { block_number, block_time_stamp, .. } = *results;
    let mut out = TransactionRet { block_number, block_time_stamp, transactioninfo: Vec::new() }.encode_to_vec();
    for info in &results.transactioninfo {
        let mut info = info.clone();
        let amounts = std::mem::take(&mut info.cancel_unfreeze_v2_amount);
        // The map is the last of the fields.
        let mut bytes = info.encode_to_vec();
        let named = ORDER.iter().filter_map(|key| amounts.get_key_value(*key));
        let others = amounts.iter().filter(|(key, _)| !ORDER.contains(&key.as_str()));
        for (key, amount) in named.chain(others) {
            let mut entry = Vec::new();
            put_bytes(&mut entry, 1, key.as_bytes());
            put_varint(&mut entry, 2, *amount as u64);
            put_bytes(&mut bytes, CANCELLED, &entry);
        }
        put_bytes(&mut out, INFOS, &bytes);
    }
    out
}

/// The bytes of `tx` with its signed part as `raw_data` has it.
pub fn transaction_bytes(tx: &mut Transaction, raw_data: &[u8]) -> Vec<u8> {
    let decoded = tx.raw_data.take();
    let mut out = Vec::with_capacity(raw_data.len() + 128);
    put_bytes(&mut out, 1, raw_data);
    out.extend(encode_transaction(tx));
    tx.raw_data = decoded;
    out
}

/// The `txTrieRoot` of a block of these transactions; `None` for none, as
/// [`crate::calc_tx_trie_root`].
pub fn tx_trie_root_of_bytes(transactions: &[Vec<u8>]) -> Option<[u8; 32]> {
    let leaves: Vec<[u8; 32]> = transactions.iter().map(|tx| sha256(tx)).collect();
    tron_crypto::merkle::merkle_root(&leaves)
}

/// The bytes of `block` with its transactions as `transactions` has them.
pub fn block_bytes(block: &Block, transactions: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for tx in transactions {
        put_bytes(&mut out, 1, tx);
    }
    if let Some(header) = &block.block_header {
        put_bytes(&mut out, 2, &header_bytes(header));
    }
    out
}

/// The bytes of a decoded block, with what java does not know of the header's
/// `raw_data` where java writes it. What it did not know of the transactions is
/// lost by decoding: who has the bytes uses them.
pub fn encode_block(block: &Block) -> Vec<u8> {
    let raw = block.block_header.as_ref().and_then(|header| header.raw_data.as_ref());
    if raw.is_none_or(|raw| raw.unparsed_fields.is_empty()) && block.transactions.iter().all(entries_are_whole) {
        return block.encode_to_vec();
    }
    block_bytes(block, &block.transactions.iter().map(encode_transaction).collect::<Vec<_>>())
}

fn header_bytes(header: &BlockHeader) -> Vec<u8> {
    let Some(raw) = header.raw_data.as_ref().filter(|raw| !raw.unparsed_fields.is_empty()) else {
        return header.encode_to_vec();
    };
    let mut out = Vec::new();
    put_bytes(&mut out, 1, &header_raw_bytes(raw));
    out.extend(BlockHeader { raw_data: None, ..header.clone() }.encode_to_vec());
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use hex_literal::hex;

    /// Inside `raw_data`, as java writes it back. The expected bytes are laid
    /// out by hand after protobuf-java's `writeTo` of a generated message and of
    /// an `UnknownFieldSet`.
    #[test]
    fn the_signed_part_gets_the_form_java_writes() {
        let cases: &[(&str, &[u8], &[u8])] = &[
            ("known fields in order, unknown ones after them", &hex!("0a01aa 1805 7007 a00103 aa010155"), &hex!("0a01aa 1805 7007 a00103 aa010155")),
            ("known fields out of order", &hex!("7007 0a01aa 1805"), &hex!("0a01aa 1805 7007")),
            ("an unknown field before a known one", &hex!("a00103 0a01aa"), &hex!("0a01aa a00103")),
            ("unknown fields out of order", &hex!("aa010155 a00103 1002"), &hex!("1002 a00103 aa010155")),
            ("one unknown number in two wire types", &hex!("a201 0155 a00103 a501 01020304 a00104"), &hex!("a00103 a00104 a501 01020304 a2010155")),
            ("defaults written out", &hex!("0a00 1800 7000 5a00"), &hex!("5a00")),
            ("an unknown field that is zero", &hex!("a00100 a20100"), &hex!("a00100 a20100")),
            ("a field given twice", &hex!("1805 1806 0a01aa 0a01bb"), &hex!("0a01bb 1806")),
            ("a default that comes last", &hex!("1805 1800"), &hex!("")),
            ("numbers in more bytes than they need", &hex!("188500 a0018300"), &hex!("1805 a00103")),
            ("a length in more bytes than it needs", &hex!("0a8100aa"), &hex!("0a01aa")),
            ("a known number with another wire type", &hex!("1a01aa 1805"), &hex!("1805 1a01aa")),
            ("a contract's own fields", &hex!("5a07 2802 0801 a00103"), &hex!("5a07 0801 2802 a00103")),
            ("a parameter given twice", &hex!("5a0a 1203 0a0161 1203 120162"), &hex!("5a08 1206 0a0161 120162")),
            ("an enumeration wider than java's int", &hex!("5a07 08 818080808001"), &hex!("5a02 0801")),
            ("a negative enumeration", &hex!("5a06 08 ffffffff0f"), &hex!("5a0b 08 ffffffffffffffffff01")),
            ("a group", &hex!("a301 1802 1001 a401 7007"), &hex!("7007 a301 1001 1802 a401")),
            ("fixed numbers", &hex!("a101 0102030405060708 a501 01020304"), &hex!("a501 01020304 a101 0102030405060708")),
        ];
        for (what, came, kept) in cases {
            let tx = |raw: &[u8]| {
                let mut out = Vec::new();
                put_bytes(&mut out, 1, raw);
                out
            };
            let form = transaction_as_java_keeps_it(&tx(came), false);
            assert_eq!(form.as_deref().map(hex::encode), Some(hex::encode(tx(kept))), "{what}");
            assert_eq!(transaction_as_java_keeps_it(&tx(kept), false), Some(tx(kept)), "{what}: written once more");
        }
    }

    /// Laid out by hand after java's `hashShieldTransaction`.
    #[test]
    fn a_shielded_transfer_is_hashed_without_its_signatures_and_with_what_java_keeps() {
        let named = |name: &str, value: &[u8]| {
            let parameter = [field(1, name.as_bytes()), field(2, value)].concat();
            [hex!("0833").to_vec(), field(2, &parameter)].concat()
        };
        const NAME: &str = "type.googleapis.com/protocol.ShieldedTransferContract";
        let raw = |contract: &[u8], rest: &[u8]| [hex!("0a01aa 1805").to_vec(), field(11, contract), rest.to_vec()].concat();
        // What java does not know: field 15 with a letter to tell where it was.
        let odd = |letter: &[u8]| field(15, letter);
        let spend = |signature: &[u8]| field(3, &[field(1, b"cv"), signature.to_vec(), odd(b"s")].concat());
        let receive = field(4, &[field(1, b"cv"), odd(b"r")].concat());
        let transfer = |signature: &[u8], binding: &[u8]| {
            [&field(1, b"from"), &hex!("1007")[..], &spend(signature), &receive, binding, &field(6, b"to"), &hex!("3808")[..]].concat()
        };

        let bare = transfer(&[], &[]);
        let expected = |signed: &[u8]| Some(sha256_pair(&sha256(b"000000"), signed));
        let hashed = expected(&raw(&named(NAME, &bare), &hex!("7007 a00103")));

        let signed = [transfer(&field(6, b"signed"), &field(5, b"binding")), odd(b"c")].concat();
        let given = [named(NAME, &signed), field(3, b"provider"), hex!("2802").to_vec(), odd(b"k")].concat();
        assert_eq!(shielded_hash(&raw(&given, &hex!("7007 a00103"))), hashed);
        // The name is read after its last slash, and java's own is written.
        let elsewhere = named("elsewhere/protocol.ShieldedTransferContract", &signed);
        assert_eq!(shielded_hash(&raw(&elsewhere, &hex!("7007 a00103"))), hashed);
        // A transfer of nothing has no bytes, and java writes no value for it.
        let nothing = [hex!("0833").to_vec(), field(2, &field(1, NAME.as_bytes()))].concat();
        assert_eq!(shielded_hash(&raw(&nothing, &[])), expected(&raw(&nothing, &[])));

        for name in ["protocol.ShieldedTransferContract", "type.googleapis.com/protocol.TransferContract", ""] {
            assert_eq!(shielded_hash(&raw(&named(name, &signed), &[])), None, "{name}");
        }
        let of_other_type = [hex!("0801").to_vec(), named(NAME, &signed)[2..].to_vec()].concat();
        assert_eq!(shielded_hash(&raw(&of_other_type, &[])), None);
        assert_eq!(shielded_hash(&hex!("0a01aa")), None);
    }

    /// Beside `raw_data` java keeps the signatures, and the post-quantum ones
    /// where it knows them; two `raw_data` are one.
    #[test]
    fn beside_the_signed_part_only_signatures_stay() {
        let came = hex!("2a02 1801 7a0155 1201bb 3203 1a01cc 1201aa 0a02 7007 520100 0a02 1805");
        let mainnet = hex!("0a04 1805 7007 1201bb 1201aa");
        let nile = hex!("0a04 1805 7007 1201bb 1201aa 3203 1a01cc");
        assert_eq!(transaction_as_java_keeps_it(&came, false).unwrap(), mainnet);
        assert_eq!(transaction_as_java_keeps_it(&came, true).unwrap(), nile);
    }

    #[test]
    fn what_is_no_message_has_no_form() {
        let deep = [vec![0x0b; 200], vec![0x0c; 200]].concat();
        let cases: [&[u8]; 9] = [
            &hex!("0a02aa"),
            &hex!("0a0118"),
            &hex!("08"),
            &hex!("0001"),
            &hex!("0f"),
            &hex!("0c"),
            &hex!("a301 1801"),
            &hex!("a301 1801 ac01"),
            &deep,
        ];
        for bytes in cases {
            assert_eq!(transaction_as_java_keeps_it(bytes, true), None, "{}", hex::encode(bytes));
        }
    }

    thread_local! {
        /// How many bytes [`java_form`] has read, a byte on each level it lies on.
        pub(super) static READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    fn field(number: u32, content: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        put_bytes(&mut out, number, content);
        out
    }

    /// A message given in many parts, each adding a field of its own, costs as much
    /// as its bytes, up to java's limits for a transaction and for a block.
    #[test]
    fn the_work_grows_with_the_bytes_and_not_with_their_square() {
        let filled = |part: &[u8], size: usize| part.repeat(size / part.len());
        // Each part leaves something in the message, so it grows with every one.
        let raw_data = field(1, &hex!("a00103 5a020801"));
        let parameter = field(1, &field(11, &hex!("1205 1a03 010203")));
        let result = field(5, &hex!("7a0155"));
        for size in [4_000, 500 * 1024] {
            for part in [&raw_data, &parameter, &result] {
                let bytes = filled(part, size);
                READ.set(0);
                assert!(transaction_as_java_keeps_it(&bytes, true).is_some());
                assert!(READ.get() <= 6 * bytes.len(), "{} of {} bytes", READ.get(), bytes.len());
            }
        }
        for size in [4_000, 2_000_000] {
            for part in [field(2, &raw_data), field(1, &raw_data)] {
                let bytes = filled(&part, size);
                READ.set(0);
                assert!(receive_block(&bytes, true).is_some());
                assert!(READ.get() <= 12 * bytes.len(), "{} of {} bytes", READ.get(), bytes.len());
            }
        }
    }

    /// Whoever asks for the ids of a block has them of its bytes, and nothing else is made of
    /// a shielded transfer for them.
    #[test]
    fn the_ids_of_a_block_take_nothing_but_its_bytes() {
        let name = b"type.googleapis.com/protocol.ShieldedTransferContract";
        let parameter = [field(1, name), field(2, &field(1, b"from"))].concat();
        let raw = field(11, &[&hex!("0833")[..], &field(2, &parameter)].concat());
        let rows = [field(1, &field(1, &raw)), field(1, &field(2, &[0xaa; 65])), field(2, &field(1, &hex!("0801")))].concat();
        let block = read_block(&rows).unwrap();
        READ.set(0);
        let infos = crate::tx_wire_infos_from_block_bytes(&rows).unwrap();
        assert!(infos[0].shielded_hash.is_some() && READ.get() > 0, "or this is no test of anything");
        READ.set(0);
        assert_eq!(crate::tx_ids(&block, Some(&rows)), [sha256(&raw), [0; 32]]);
        assert_eq!(READ.get(), 0);
        assert_eq!(crate::tx_ids(&block, None), [sha256(&raw), [0; 32]], "from the message");
    }

    /// `BlockCapsule.sanitize` and protobuf-java's `writeTo`: what a block that a
    /// peer sent becomes before anything looks at it.
    #[test]
    fn a_block_gets_the_form_java_writes() {
        let block = |header: &[u8]| field(2, header);
        let signed = hex!("0801 1a0177 3803 4a0155");
        let raw = |bytes: &[u8]| field(1, bytes);
        let long = [0x33; 70];
        let cases: [(&str, Vec<u8>, Vec<u8>); 11] = [
            ("as java writes it", block(&raw(&signed)), block(&raw(&signed))),
            ("fields in another order", block(&raw(&hex!("4a0155 3803 1a0177 0801"))), block(&raw(&signed))),
            ("a zero written out", block(&raw(&hex!("0801 1200 1a0177 3803 4a0155 5000"))), block(&raw(&signed))),
            ("a field given twice", block(&raw(&hex!("0802 0801 1a0177 3803 4a0155"))), block(&raw(&signed))),
            ("a long number", block(&raw(&hex!("088100 1a0177 3803 4a0155"))), block(&raw(&signed))),
            ("the header given twice", [block(&raw(&hex!("0801 1a0177"))), block(&raw(&hex!("3803 4a0155")))].concat(), block(&raw(&signed))),
            // Signed, and part of the id.
            ("an unknown field in what is signed", block(&raw(&hex!("a00107 0801"))), block(&raw(&hex!("0801 a00107")))),
            ("one beside what is signed", block(&[raw(&signed), field(15, b"x")].concat()), block(&raw(&signed))),
            ("one beside the transactions", [block(&raw(&signed)), field(9, b"x")].concat(), block(&raw(&signed))),
            ("a signature of more than 65 bytes", block(&[raw(&signed), field(2, &long)].concat()), block(&[raw(&signed), field(2, &long[..65])].concat())),
            // The results stay in a block, and what java does not know beside a
            // transaction's `raw_data`.
            (
                "a transaction before and after",
                field(1, &[field(5, &hex!("1801")), field(15, b"x"), raw(&hex!("7007 1805"))].concat()),
                field(1, &[raw(&hex!("1805 7007")), field(5, &hex!("1801")), field(15, b"x")].concat()),
            ),
        ];
        for (what, came, kept) in cases {
            let (block, bytes) = receive_block(&came, false).expect(what);
            assert_eq!(hex::encode(bytes.as_ref().unwrap_or(&came)), hex::encode(&kept), "{what}");
            assert_eq!(bytes.is_none(), came == kept, "{what}: the bytes that came are not copied");
            assert_eq!(receive_block(&kept, false), Some((block.clone(), None)), "{what}: once more");
            assert_eq!(read_block(&kept).unwrap(), block, "{what}: read from the store");
            if !what.starts_with("a transaction") {
                assert_eq!(hex::encode(encode_block(&block)), hex::encode(&kept), "{what}: written again");
            }
            if let Some(raw) = block.block_header.and_then(|header| header.raw_data) {
                let headers = spans(&kept, 2).unwrap().concat();
                assert_eq!(header_raw_bytes(&raw), spans(&headers, 1).unwrap().concat(), "{what}: what is signed");
            }
        }
    }

    /// The post-quantum signature of the header is a field to Nile's java and
    /// unknown to mainnet's, which drops it.
    #[test]
    fn a_header_keeps_the_post_quantum_signature_where_java_knows_it() {
        let raw = field(1, &hex!("0801"));
        let came = field(2, &[raw.clone(), field(3, &hex!("1a01cc"))].concat());
        assert_eq!(receive_block(&came, true).unwrap().1, None);
        assert_eq!(receive_block(&came, false).unwrap().1, Some(field(2, &raw)));
    }

    /// java's maps keep the order the entries came in, prost's sort them: a result
    /// is stored and hashed in the order it came in.
    #[test]
    fn the_entries_of_a_map_stay_in_their_order() {
        let entry = |key: &[u8], value: u8| field(28, &[field(1, key), vec![0x10, value]].concat());
        let result = [entry(b"b", 1), entry(b"a", 2)].concat();
        let block = |result: &[u8]| field(1, &[field(1, &hex!("7007")), field(5, result)].concat());
        assert_eq!(receive_block(&block(&result), false).unwrap().1, None);
        // Given again, a key stays at its place with the last value.
        let again = [entry(b"b", 9), entry(b"a", 2), entry(b"b", 1)].concat();
        assert_eq!(receive_block(&block(&again), false).unwrap().1, Some(block(&result)));
    }

    /// java writes an entry's key and value also where they are empty or zero; prost
    /// leaves them out. The entry is completed however it came.
    #[test]
    fn an_entry_without_its_key_or_value_is_written_whole() {
        let block = |entry: &[u8]| field(1, &[field(1, &hex!("7007")), field(5, &field(28, entry))].concat());
        let whole = block(&hex!("0a06454e45524759 1000"));
        assert_eq!(receive_block(&whole, false).unwrap().1, None);
        for (came, kept) in [
            (&hex!("0a06454e45524759")[..], &whole),
            (&hex!("1007"), &block(&hex!("0a00 1007"))),
            (&[], &block(&hex!("0a00 1000"))),
        ] {
            let (read, bytes) = receive_block(&block(came), false).unwrap();
            assert_eq!(bytes.map(hex::encode), Some(hex::encode(kept)));
            assert_eq!(hex::encode(encode_block(&read)), hex::encode(kept), "written from the message");
            assert_eq!(crate::calc_tx_trie_root(&read.transactions), crate::tx_trie_root_from_block_bytes(kept));
        }
    }

    /// Only [`entries_are_whole`] looks for entries prost writes in another way: there
    /// is no other map in a block.
    #[test]
    fn the_amounts_of_a_result_are_the_only_map_in_a_block() {
        fn maps(shape: &'static Shape, path: &str, seen: &mut Vec<*const Shape>, found: &mut Vec<String>) {
            if seen.contains(&std::ptr::from_ref(shape)) {
                return;
            }
            seen.push(shape);
            for field in &shape.fields {
                let Some(inside) = field.kind.shape() else { continue };
                let path = format!("{path}.{}", field.number);
                if inside.map_entry {
                    found.push(path.clone());
                }
                maps(inside, &path, seen, found);
            }
        }
        let mut found = Vec::new();
        maps(&BLOCK, "", &mut Vec::new(), &mut found);
        assert_eq!(found, [".1.5.28"]);
    }

    /// Each number is that of the java function named beside it, counted by hand.
    #[test]
    fn a_transaction_is_measured_as_java_measures_it() {
        let sizes = |bytes: &[u8]| TxSizes::of(bytes).map(|sizes| (sizes.whole, sizes.without_results, sizes.results));
        let signed = [field(1, &hex!("7007")), field(2, &[7; 65])].concat();
        assert_eq!(sizes(&signed), Some((71, 71, 0)));
        let result = |content: &[u8]| [signed.clone(), field(5, content)].concat();
        assert_eq!(sizes(&result(&[])), Some((73, 71, 0)));
        assert_eq!(sizes(&result(&hex!("1801 a00601"))), Some((78, 71, 5)));
        // A result of more than 127 bytes has a length of two bytes.
        assert_eq!(sizes(&result(&field(100, &[0; 200]))), Some((71 + 3 + 204, 71, 204)));
        assert_eq!(sizes(&[result(&hex!("1801")), field(5, &hex!("08011801"))].concat()), Some((81, 71, 6)));
        // Not a result to java, and kept.
        assert_eq!(sizes(&[signed.clone(), hex!("2805 7a0155").to_vec()].concat()), Some((76, 76, 0)));
        assert_eq!(sizes(&[]), Some((0, 0, 0)));
        assert_eq!(sizes(&hex!("2a05")), None);

        let mut tx = Transaction::decode(result(&field(28, &hex!("0a06454e45524759 1000"))).as_slice()).unwrap();
        let of_message = TxSizes::of_message(&tx);
        assert_eq!((of_message.whole, of_message.without_results, of_message.results), (86, 71, 13));
        assert_eq!(transaction_bytes(&mut tx, &hex!("7007")), result(&field(28, &hex!("0a06454e45524759 1000"))));
    }

    /// The row of a block with a `CancelAllUnfreezeV2Contract`. The buckets of java's
    /// `HashMap` of 16 are 2 for ENERGY, 3 for TRON_POWER and 13 for BANDWIDTH.
    #[test]
    fn the_amounts_of_a_cancelled_unfreezing_are_written_in_java_s_order_and_whole() {
        let info = |amounts: &[(&str, i64)]| tron_proto::TransactionInfo {
            fee: 7,
            cancel_unfreeze_v2_amount: amounts.iter().map(|(key, amount)| (key.to_string(), *amount)).collect(),
            ..Default::default()
        };
        let results = TransactionRet {
            block_number: 5,
            block_time_stamp: 6,
            transactioninfo: vec![info(&[]), info(&[("BANDWIDTH", 11), ("ENERGY", 0), ("TRON_POWER", 0)])],
        };
        let entry = |key: &[u8], amount: u8| field(29, &[field(1, key), vec![0x10, amount]].concat());
        let amounts = [entry(b"ENERGY", 0), entry(b"TRON_POWER", 0), entry(b"BANDWIDTH", 11)].concat();
        let java = [&hex!("0805 1006")[..], &field(3, &hex!("1007")), &field(3, &[&hex!("1007")[..], &amounts].concat())].concat();
        assert_eq!(hex::encode(encode_results(&results)), hex::encode(java));
        let plain = TransactionRet { transactioninfo: vec![info(&[])], ..results };
        assert_eq!(encode_results(&plain), plain.encode_to_vec());
    }

    /// What a full block costs at the entrance: `cargo test --release -p tron-types
    /// full_block -- --ignored --nocapture`.
    #[test]
    #[ignore = "a measure"]
    fn a_measure_of_a_full_block_at_the_entrance() {
        const SIZE: usize = 2_000_000;
        let framed = |header: Vec<u8>, rest: Vec<u8>| [rest, field(2, &header)].concat();
        let header = field(1, &hex!("0801 3803"));
        let transfer = {
            let parameter = [field(1, &[b'u'; 45]), field(2, &[0x41; 50])].concat();
            let raw = [field(1, b"rb"), field(4, b"refblock"), field(11, &[hex!("0801").to_vec(), field(2, &parameter)].concat()), hex!("708080dfa0df33").to_vec()].concat();
            field(1, &[field(1, &raw), field(2, &[7; 65]), field(5, &hex!("1801"))].concat())
        };
        let transfers = transfer.repeat(SIZE / transfer.len());
        let groups = |levels: usize| {
            [vec![0x4b; levels], field(9, &vec![1; SIZE]), vec![0x4c; levels]].concat()
        };
        // Each message in a transaction, down to a contract's parameter.
        let deep = (0..SIZE / 40).map(|_| field(1, &field(1, &field(11, &field(2, &field(3, &[1; 20])))))).collect::<Vec<_>>().concat();
        let cases = [
            ("transfers, as java writes them", framed(header.clone(), transfers.clone())),
            ("transfers, one field out of order", framed([field(2, &[7; 65]), header.clone()].concat(), transfers)),
            ("an unknown field in the parameter of every contract", framed(header.clone(), deep)),
            ("groups in groups, 98 deep, in the header", framed([groups(98), header.clone()].concat(), Vec::new())),
            ("groups in groups, 97 deep, in a transaction", framed(header, field(1, &groups(97)))),
        ];
        for (what, bytes) in cases {
            READ.set(0);
            let mut times: Vec<_> = (0..5)
                .map(|_| {
                    let started = std::time::Instant::now();
                    std::hint::black_box(receive_block(&bytes, true)).expect(what);
                    started.elapsed()
                })
                .collect();
            times.sort();
            let decoding = std::time::Instant::now();
            let decoded = std::hint::black_box(Block::decode(bytes.as_slice())).is_ok();
            let decoding = decoding.elapsed();
            println!("{what}: {} bytes, {:?} (the longest {:?}), read {:.1} times; prost's own reading {decoding:?} ({decoded})",
                bytes.len(), times[2], times[4], READ.get() as f64 / 5.0 / bytes.len() as f64);
        }
    }
}

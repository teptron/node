//! Protobuf bytes as protobuf-java reads them, and the messages it knows.
//!
//! `CodedInputStream` is less strict than prost: a tag and a length are read with
//! `readRawVarint32`, which drops the bits above 32, and of a varint's tenth byte
//! only the lowest bit counts. `readTag` refuses the field number zero, a
//! negative length is refused, and an end-group tag ends a message only where a
//! group was begun. The generated parsers switch over the whole tag, so a known
//! number with another wire type is an unknown field.

use std::collections::{BTreeMap, HashMap};
use std::sync::LazyLock;

use prost::encoding::{encode_key, encode_varint, WireType};
use prost::Message;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{DescriptorProto, FileDescriptorSet};

/// How deep messages and groups may lie in one another, as for java and prost.
pub const MAX_DEPTH: usize = 100;

/// Fields of ours that keep bytes java has among its unknown fields.
pub const OURS: [&str; 2] = ["unparsed_field10", "unparsed_fields"];

/// A message as java's definitions have it.
pub struct Shape {
    /// By number.
    pub fields: Vec<Field>,
    /// The entry of a map.
    pub map_entry: bool,
}

pub struct Field {
    pub number: u32,
    pub kind: Kind,
    pub repeated: bool,
    /// A string: java refuses one that is not UTF-8.
    pub text: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Int64,
    /// `int32` and enumerations.
    Int32,
    Uint32,
    Bool,
    Fixed32,
    Fixed64,
    /// `bytes` and strings.
    Bytes,
    /// By its place among the definitions, see [`Kind::shape`].
    Message(usize),
}

impl Shape {
    /// The message of this full name (`protocol.Transaction.raw`).
    pub fn of(name: &str) -> Option<&'static Shape> {
        DEFINITIONS.places.get(name).map(|at| &DEFINITIONS.shapes[*at])
    }

    pub fn field(&self, number: u32) -> Option<&Field> {
        self.fields.binary_search_by_key(&number, |field| field.number).ok().map(|at| &self.fields[at])
    }
}

impl Kind {
    /// The kind of a field of this message.
    pub fn message(name: &str) -> Option<Kind> {
        DEFINITIONS.places.get(name).map(|at| Kind::Message(*at))
    }

    pub fn shape(self) -> Option<&'static Shape> {
        match self {
            Kind::Message(at) => Some(&DEFINITIONS.shapes[at]),
            _ => None,
        }
    }

    /// The number java holds after reading `value` for this kind, as it writes
    /// it; `None` for a kind that is no varint.
    pub fn number(self, value: u64) -> Option<u64> {
        match self {
            Kind::Int64 => Some(value),
            Kind::Int32 => Some(value as i32 as i64 as u64),
            Kind::Uint32 => Some(value as u32 as u64),
            Kind::Bool => Some((value != 0) as u64),
            _ => None,
        }
    }
}

struct Definitions {
    shapes: Vec<Shape>,
    places: HashMap<String, usize>,
}

static DEFINITIONS: LazyLock<Definitions> = LazyLock::new(|| {
    let set = FileDescriptorSet::decode(crate::FILE_DESCRIPTOR_SET).expect("the definitions built in");
    let mut messages = Vec::new();
    for file in &set.file {
        list_messages(file.package(), &file.message_type, &mut messages);
    }
    let places: HashMap<String, usize> =
        messages.iter().enumerate().map(|(at, (name, _))| (name.clone(), at)).collect();
    let shapes = messages.iter().map(|(_, message)| shape(message, &places)).collect();
    Definitions { shapes, places }
});

fn list_messages<'a>(within: &str, messages: &'a [DescriptorProto], out: &mut Vec<(String, &'a DescriptorProto)>) {
    for message in messages {
        let name = format!("{within}.{}", message.name());
        list_messages(&name, &message.nested_type, out);
        out.push((name, message));
    }
}

fn shape(message: &DescriptorProto, places: &HashMap<String, usize>) -> Shape {
    let mut fields: Vec<Field> = message
        .field
        .iter()
        .filter(|field| !OURS.contains(&field.name()))
        .map(|field| Field {
            number: field.number() as u32,
            kind: match field.r#type() {
                Type::Int64 | Type::Uint64 | Type::Sint64 => Kind::Int64,
                Type::Int32 | Type::Enum => Kind::Int32,
                Type::Uint32 | Type::Sint32 => Kind::Uint32,
                Type::Bool => Kind::Bool,
                Type::Fixed32 | Type::Sfixed32 | Type::Float => Kind::Fixed32,
                Type::Fixed64 | Type::Sfixed64 | Type::Double => Kind::Fixed64,
                Type::String | Type::Bytes => Kind::Bytes,
                Type::Message | Type::Group => Kind::Message(places[field.type_name().trim_start_matches('.')]),
            },
            repeated: field.label() == Label::Repeated,
            text: field.r#type() == Type::String,
        })
        .collect();
    fields.sort_by_key(|field| field.number);
    Shape { fields, map_entry: message.options.as_ref().is_some_and(|options| options.map_entry()) }
}

/// The fields of `bytes` that java knows, each as prost takes it, in their order;
/// inside the messages it holds too. `None` where java refuses the bytes.
pub fn known_fields(mut bytes: &[u8], shape: &Shape, depth: usize) -> Option<Vec<u8>> {
    if depth > MAX_DEPTH {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len());
    while !bytes.is_empty() {
        let (number, value) = read_field(&mut bytes, depth)?;
        let Some(field) = shape.field(number) else { continue };
        match (field.kind, value) {
            (Kind::Bytes, Value::Bytes(content)) => put_bytes(&mut out, number, content),
            (Kind::Message(_), Value::Bytes(content)) => {
                let inside = known_fields(content, field.kind.shape()?, depth + 1)?;
                put_bytes(&mut out, number, &inside);
            }
            (Kind::Fixed32, Value::Fixed32(value)) => put_fixed32(&mut out, number, value),
            (Kind::Fixed64, Value::Fixed64(value)) => put_fixed64(&mut out, number, value),
            (kind, Value::Varint(value)) => {
                if let Some(value) = kind.number(value) {
                    put_varint(&mut out, number, value);
                }
            }
            // A list of numbers may come packed, whatever the definition says.
            (kind, Value::Bytes(mut packed)) if field.repeated => {
                while !packed.is_empty() {
                    match kind {
                        Kind::Fixed32 => put_fixed32(&mut out, number, take(&mut packed, 4)?),
                        Kind::Fixed64 => put_fixed64(&mut out, number, take(&mut packed, 8)?),
                        _ => put_varint(&mut out, number, kind.number(take_varint(&mut packed)?)?),
                    }
                }
            }
            _ => {}
        }
    }
    Some(out)
}

/// The value of one field.
#[derive(Clone, Copy)]
pub enum Value<'a> {
    Varint(u64),
    Fixed32(&'a [u8]),
    Fixed64(&'a [u8]),
    Bytes(&'a [u8]),
    /// What is between its two tags.
    Group(&'a [u8]),
}

/// protobuf-java's `UnknownFieldSet`: by number, and under one number by wire
/// type in this order.
#[derive(Default)]
pub struct Unknown(BTreeMap<u32, [Vec<u8>; 5]>);

impl Unknown {
    pub fn add(&mut self, number: u32, value: Value<'_>) {
        let of = self.0.entry(number).or_default();
        match value {
            Value::Varint(value) => put_varint(&mut of[0], number, value),
            Value::Fixed32(value) => put_fixed32(&mut of[1], number, value),
            Value::Fixed64(value) => put_fixed64(&mut of[2], number, value),
            Value::Bytes(value) => put_bytes(&mut of[3], number, value),
            Value::Group(mut inside) => {
                let inside = Unknown::of_group(&mut inside).encoded();
                encode_key(number, WireType::StartGroup, &mut of[4]);
                of[4].extend_from_slice(&inside);
                encode_key(number, WireType::EndGroup, &mut of[4]);
            }
        }
    }

    /// The fields of a group already found whole, up to its end; those of the
    /// groups in it are read once, on the way.
    fn of_group(bytes: &mut &[u8]) -> Unknown {
        let mut fields = Unknown::default();
        while let Some((number, wire_type)) = read_tag(bytes).filter(|(_, wire_type)| *wire_type != 4) {
            if wire_type == 3 {
                let inside = Unknown::of_group(bytes).encoded();
                let of = &mut fields.0.entry(number).or_default()[4];
                encode_key(number, WireType::StartGroup, of);
                of.extend_from_slice(&inside);
                encode_key(number, WireType::EndGroup, of);
            } else if let Some(value) = read_value(bytes, wire_type) {
                fields.add(number, value);
            }
        }
        fields
    }

    pub fn encoded(self) -> Vec<u8> {
        self.0.into_values().flatten().collect::<Vec<_>>().concat()
    }
}

pub fn put_varint(out: &mut Vec<u8>, number: u32, value: u64) {
    encode_key(number, WireType::Varint, out);
    encode_varint(value, out);
}

pub fn put_fixed32(out: &mut Vec<u8>, number: u32, value: &[u8]) {
    encode_key(number, WireType::ThirtyTwoBit, out);
    out.extend_from_slice(value);
}

pub fn put_fixed64(out: &mut Vec<u8>, number: u32, value: &[u8]) {
    encode_key(number, WireType::SixtyFourBit, out);
    out.extend_from_slice(value);
}

/// A length-delimited field.
pub fn put_bytes(out: &mut Vec<u8>, number: u32, content: &[u8]) {
    encode_key(number, WireType::LengthDelimited, out);
    encode_varint(content.len() as u64, out);
    out.extend_from_slice(content);
}

/// Takes one field off the front of `bytes`. `depth`: how many messages and
/// groups it lies in.
pub fn read_field<'a>(bytes: &mut &'a [u8], depth: usize) -> Option<(u32, Value<'a>)> {
    let (number, wire_type) = read_tag(bytes)?;
    if wire_type != 3 {
        return Some((number, read_value(bytes, wire_type)?));
    }
    let all = *bytes;
    // The groups begun and not ended.
    let mut open = vec![number];
    loop {
        if depth + open.len() > MAX_DEPTH {
            return None;
        }
        let inside = all.len() - bytes.len();
        match read_tag(bytes)? {
            (number, 3) => open.push(number),
            (number, 4) => {
                if open.pop() != Some(number) {
                    return None;
                }
                if open.is_empty() {
                    return Some((number, Value::Group(&all[..inside])));
                }
            }
            (_, wire_type) => drop(read_value(bytes, wire_type)?),
        }
    }
}

/// The value of a field that is no group.
fn read_value<'a>(bytes: &mut &'a [u8], wire_type: u32) -> Option<Value<'a>> {
    Some(match wire_type {
        0 => Value::Varint(take_varint(bytes)?),
        1 => Value::Fixed64(take(bytes, 8)?),
        2 => {
            let len = take_varint(bytes)? as i32;
            Value::Bytes(take(bytes, usize::try_from(len).ok()?)?)
        }
        5 => Value::Fixed32(take(bytes, 4)?),
        _ => return None,
    })
}

/// The number and the wire type; no field has the number zero.
fn read_tag(bytes: &mut &[u8]) -> Option<(u32, u32)> {
    let tag = take_varint(bytes)? as u32;
    (tag >> 3 != 0).then_some((tag >> 3, tag & 7))
}

/// At most ten bytes; what does not fit into 64 bits is dropped.
fn take_varint(bytes: &mut &[u8]) -> Option<u64> {
    let all = *bytes;
    let mut value = 0;
    for (at, byte) in all.iter().take(10).enumerate() {
        value |= u64::from(byte & 0x7f) << (7 * at);
        if byte & 0x80 == 0 {
            *bytes = &all[at + 1..];
            return Some(value);
        }
    }
    None
}

fn take<'a>(bytes: &mut &'a [u8], len: usize) -> Option<&'a [u8]> {
    let (taken, rest) = bytes.split_at_checked(len)?;
    *bytes = rest;
    Some(taken)
}

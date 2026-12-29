//! ProposalStore — directory name `proposal`.
//!
//! Key:   8-byte big-endian `i64` of the proposal ID
//!        (`ProposalCapsule.calculateDbKey(long)` → `ByteArray.fromLong`).
//! Value: protobuf-encoded `Proposal` message.

use std::collections::BTreeSet;
use std::sync::Arc;

use tron_proto::wire::{put_bytes, put_varint, read_field, Value};
use tron_proto::Proposal;

use crate::backend::KvBackend;
use crate::stores::StoreError;

pub const DB_NAME: &str = "proposal";

/// The ids of the `map<int64, int64>` entries held in field `field` of an
/// encoded message, in the order the bytes list them, each id once (a repeated
/// id keeps its first place, as in java's insertion-ordered map). Works for a
/// stored `Proposal` (field 3) and a `ProposalCreateContract` (field 2). `None`
/// for bytes java refuses.
pub fn parameter_order(mut bytes: &[u8], field: u32) -> Option<Vec<i64>> {
    let mut order = Vec::new();
    while !bytes.is_empty() {
        let (number, Value::Bytes(mut entry)) = read_field(&mut bytes, 0)? else { continue };
        if number != field {
            continue;
        }
        let mut id = 0;
        while !entry.is_empty() {
            if let (1, Value::Varint(key)) = read_field(&mut entry, 1)? {
                id = key as i64;
            }
        }
        if !order.contains(&id) {
            order.push(id);
        }
    }
    Some(order)
}

/// The parameters of `proposal` as `order` lists them. An order that is not one of
/// all of them is an error: java's would be another.
fn parameters_by(proposal: &Proposal, order: &[i64]) -> Result<Vec<(i64, i64)>, StoreError> {
    let distinct: BTreeSet<_> = order.iter().collect();
    if distinct.len() != order.len() || !distinct.into_iter().eq(proposal.parameters.keys()) {
        return Err(StoreError::Decode(format!(
            "proposal {} has the parameters {:?} and the order {order:?}",
            proposal.proposal_id,
            proposal.parameters.keys()
        )));
    }
    Ok(order.iter().map(|id| (*id, proposal.parameters[id])).collect())
}

/// The order of the parameters of a stored row.
fn stored_order(bytes: &[u8]) -> Result<Vec<i64>, StoreError> {
    parameter_order(bytes, 3).ok_or_else(|| StoreError::Decode("a proposal whose row is no message".into()))
}

/// The bytes java-tron stores for a proposal. They differ from the generic
/// protobuf encoding in the parameter map: java writes the key and the value
/// of every entry, zero included, and lists the entries in the order they
/// were inserted, which is the order of the creating transaction.
fn encode_like_java(proposal: &Proposal, order: &[i64]) -> Result<Vec<u8>, StoreError> {
    let parameters = parameters_by(proposal, order)?;
    let mut out = Vec::new();
    let number = |out: &mut Vec<u8>, field: u32, value: i64| {
        if value != 0 {
            put_varint(out, field, value as u64);
        }
    };
    number(&mut out, 1, proposal.proposal_id);
    if !proposal.proposer_address.is_empty() {
        put_bytes(&mut out, 2, &proposal.proposer_address);
    }
    for (id, value) in parameters {
        let mut entry = Vec::new();
        put_varint(&mut entry, 1, id as u64);
        put_varint(&mut entry, 2, value as u64);
        put_bytes(&mut out, 3, &entry);
    }
    number(&mut out, 4, proposal.expiration_time);
    number(&mut out, 5, proposal.create_time);
    for approval in &proposal.approvals {
        put_bytes(&mut out, 6, approval);
    }
    number(&mut out, 7, proposal.state.into());
    Ok(out)
}

pub struct ProposalStore {
    backend: Arc<dyn KvBackend>,
}

impl ProposalStore {
    pub const DB_NAME: &'static str = DB_NAME;

    pub fn new(backend: Arc<dyn KvBackend>) -> Self {
        Self { backend }
    }

    pub fn key_for(id: i64) -> [u8; 8] {
        id.to_be_bytes()
    }

    /// Store a proposal that is already in the store, or one built outside a
    /// transaction. The parameters keep the order of the stored row; a row
    /// that is new lists them by ascending id.
    pub fn put(&self, id: i64, proposal: &Proposal) -> Result<(), StoreError> {
        let key = Self::key_for(id);
        let order = match self.backend.get(&key)? {
            Some(stored) => stored_order(&stored)?,
            None => proposal.parameters.keys().copied().collect(),
        };
        self.backend.put(&key, &encode_like_java(proposal, &order)?)?;
        Ok(())
    }

    /// Store a proposal a transaction has just created. `order` is the order
    /// in which the transaction listed the parameters (see
    /// [`parameter_order`]): java keeps it in the stored row. It names every
    /// parameter once.
    pub fn put_new(&self, id: i64, proposal: &Proposal, order: &[i64]) -> Result<(), StoreError> {
        self.backend.put(&Self::key_for(id), &encode_like_java(proposal, order)?)?;
        Ok(())
    }

    pub fn get(&self, id: i64) -> Result<Option<Proposal>, StoreError> {
        let Some(bytes) = self.backend.get(&Self::key_for(id))? else {
            return Ok(None);
        };
        Ok(Some(tron_proto::decode_lenient::<Proposal>(bytes.as_slice())?))
    }

    /// The parameters of a stored proposal in the order its row lists them:
    /// that of the transaction, in which java puts them in force.
    pub fn parameters_in_order(&self, id: i64) -> Result<Vec<(i64, i64)>, StoreError> {
        let bytes = self.backend.get(&Self::key_for(id))?.ok_or(StoreError::NotFound)?;
        let proposal = tron_proto::decode_lenient::<Proposal>(bytes.as_slice())?;
        parameters_by(&proposal, &stored_order(&bytes)?)
    }

    pub fn delete(&self, id: i64) -> Result<(), StoreError> {
        self.backend.delete(&Self::key_for(id))?;
        Ok(())
    }

    /// Snapshot every proposal in the store. Used by the maintenance
    /// round to find proposals whose `expiration_time` has just passed
    /// and that should transition to `Approved` / `Disapproved`.
    pub fn all(&self) -> Result<Vec<(i64, Proposal)>, StoreError> {
        let mut out = Vec::new();
        for (k, v) in self.backend.scan_all()? {
            if k.len() != 8 {
                continue;
            }
            let mut id_bytes = [0u8; 8];
            id_bytes.copy_from_slice(&k);
            let id = i64::from_be_bytes(id_bytes);
            let proposal = tron_proto::decode_lenient::<Proposal>(v.as_slice())?;
            out.push((id, proposal));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as _;
    use crate::backend::MemBackend;

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len()).step_by(2).map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap()).collect()
    }

    /// Proposal 20861 of the Nile test network as the official snapshot of
    /// 2026-12-17 holds it: its one parameter has id 0, and java writes that
    /// zero key (`08 00`) where the generic encoding leaves it out.
    #[test]
    fn a_parameter_with_id_zero_is_stored_as_java_stores_it() {
        let java = hex(concat!(
            "08fda201121541e98ec1e5d55585f19cd9759d494af777d7041e0e",
            "1a06080010c0ee6d2080b5d790a834289899b78fa8343803"
        ));
        let proposal = Proposal::decode(java.as_slice()).unwrap();
        assert_eq!(proposal.proposal_id, 20861);
        assert_eq!(proposal.parameters.get(&0), Some(&1_800_000));
        assert_ne!(proposal.encode_to_vec(), java, "the generic encoding drops the zero key");

        let store = ProposalStore::new(Arc::new(MemBackend::new()));
        store.put_new(20861, &proposal, &[0]).unwrap();
        assert_eq!(store.backend.get(&ProposalStore::key_for(20861)).unwrap().unwrap(), java);
        assert_eq!(store.get(20861).unwrap().unwrap(), proposal);
    }

    #[test]
    fn a_zero_value_is_written_and_the_order_of_the_transaction_is_kept() {
        let mut proposal = Proposal { proposal_id: 7, ..Default::default() };
        proposal.parameters.insert(1, 0);
        proposal.parameters.insert(5, 9);
        // A ProposalCreateContract listing parameter 5 before parameter 1,
        // then 5 once more: it keeps its first place.
        let contract = hex("0a0141120408051009120408011000120408051009");
        let order = parameter_order(&contract, 2);
        assert_eq!(order, Some(vec![5, 1]));
        let order = order.unwrap();

        let store = ProposalStore::new(Arc::new(MemBackend::new()));
        store.put_new(7, &proposal, &order).unwrap();
        let created = store.backend.get(&ProposalStore::key_for(7)).unwrap().unwrap();
        assert_eq!(created, hex("08071a04080510091a0408011000"));

        // A later update (an approval) keeps the stored order.
        proposal.approvals.push(vec![0x41]);
        store.put(7, &proposal).unwrap();
        let updated = store.backend.get(&ProposalStore::key_for(7)).unwrap().unwrap();
        assert_eq!(updated, hex("08071a04080510091a0408011000320141"));
        assert_eq!(parameter_order(&updated, 3), Some(vec![5, 1]));
        assert_eq!(store.parameters_in_order(7).unwrap(), vec![(5, 9), (1, 0)]);
        assert!(matches!(store.parameters_in_order(8), Err(StoreError::NotFound)));
    }

    /// An order that leaves one out, names one twice or one that is not there is
    /// refused, and the row stays as it was; it is never completed by sorting.
    #[test]
    fn an_order_that_is_not_one_of_all_parameters_is_refused() {
        let mut proposal = Proposal { proposal_id: 7, ..Default::default() };
        proposal.parameters.insert(29, 100);
        proposal.parameters.insert(21, 1);
        let store = ProposalStore::new(Arc::new(MemBackend::new()));
        for order in [&[][..], &[29], &[29, 29], &[29, 21, 29], &[29, 21, 5], &[29, 5]] {
            assert!(matches!(store.put_new(7, &proposal, order), Err(StoreError::Decode(_))), "{order:?}");
            assert_eq!(store.get(7).unwrap(), None);
        }
        store.put_new(7, &proposal, &[29, 21]).unwrap();
        let row = store.backend.get(&ProposalStore::key_for(7)).unwrap();
        // The parameters of a proposal never change.
        proposal.parameters.insert(1, 1);
        assert!(matches!(store.put(7, &proposal), Err(StoreError::Decode(_))));
        assert_eq!(store.backend.get(&ProposalStore::key_for(7)).unwrap(), row);
        store.backend.put(&ProposalStore::key_for(8), &hex("1a05")).unwrap();
        assert!(matches!(store.parameters_in_order(8), Err(StoreError::Decode(_))));
    }

    /// Every order the reader of the bytes gives fits the map decoded from them.
    #[test]
    fn the_order_is_read_by_the_rules_the_map_is_read_by() {
        for (bytes, order) in [
            ("9b069c06 1204081d1064 120408151001", &[29, 21][..]),
            ("1204081d1064 9b069b061201ff9c069c06 120408151001", &[29, 21]),
            ("9906 0102030405060708 9d06 01020304 1204081d1064", &[29]),
            // The value first; the key twice; the key left out; in ten bytes.
            ("12041064081d", &[29]),
            ("12060815081d1064", &[29]),
            ("12021064", &[0]),
            ("120d08ffffffffffffffffff011001", &[-1]),
            // The number of the map in another wire type.
            ("1005 1204081d1064", &[29]),
        ] {
            let bytes = hex(&bytes.replace(' ', ""));
            let map = tron_proto::decode_lenient::<tron_proto::ProposalCreateContract>(&bytes).unwrap().parameters;
            assert_eq!(parameter_order(&bytes, 2).as_deref(), Some(order));
            let proposal = Proposal { parameters: map, ..Default::default() };
            assert_eq!(parameters_by(&proposal, order).unwrap().len(), order.len());
        }
        for bytes in ["9b06", "1205081d", "9c06"] {
            let bytes = hex(bytes);
            assert_eq!(parameter_order(&bytes, 2), None);
            assert!(tron_proto::decode_lenient::<tron_proto::ProposalCreateContract>(&bytes).is_err());
        }
    }

    #[test]
    fn a_proposal_built_outside_a_transaction_lists_parameters_by_id() {
        let mut proposal = Proposal { proposal_id: 1, ..Default::default() };
        proposal.parameters.insert(9, 1);
        proposal.parameters.insert(2, 3);
        let store = ProposalStore::new(Arc::new(MemBackend::new()));
        store.put(1, &proposal).unwrap();
        let stored = store.backend.get(&ProposalStore::key_for(1)).unwrap().unwrap();
        assert_eq!(parameter_order(&stored, 3), Some(vec![2, 9]));
        assert_eq!(store.get(1).unwrap().unwrap(), proposal);
    }
}

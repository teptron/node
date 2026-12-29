//! AccountStore — directory name `account`.
//!
//! Key:   21-byte TRON address (1 prefix byte + 20 hash bytes).
//! Value: protobuf-encoded `Account` message, see [`encode_account`].
//!
//! Source: `org.tron.core.db.AccountStore` + `AccountCapsule.getData()`.

use std::collections::BTreeMap;
use std::sync::Arc;

use prost::Message;
use tron_crypto::address::{Address, ADDRESS_LENGTH};
use tron_proto::wire::{put_bytes, put_varint, read_field, Value};
use tron_proto::Account;

use crate::backend::KvBackend;
use crate::stores::StoreError;

pub const DB_NAME: &str = "account";

/// The maps of an account by the number of their field.
fn maps(account: &Account) -> [(u32, &BTreeMap<String, i64>); 6] {
    [
        (6, &account.asset),
        (18, &account.latest_asset_operation_time),
        (20, &account.free_asset_net_usage),
        (56, &account.asset_v2),
        (58, &account.latest_asset_operation_time_v2),
        (59, &account.free_asset_net_usage_v2),
    ]
}

/// An account as java writes it: the entries of a map in the order their keys came
/// in, each with its key and value even if empty or zero. `before` is the row it
/// takes the place of, which has that order; keys not in it follow, sorted.
pub(crate) fn encode_account(account: &Account, before: Option<&[u8]>) -> Result<Vec<u8>, StoreError> {
    let plain = account.encode_to_vec();
    let maps = maps(account);
    if maps.iter().all(|(_, map)| map.len() < 2 && map.iter().all(|(key, value)| !key.is_empty() && *value != 0)) {
        return Ok(plain);
    }
    let broken = || StoreError::Decode("an account that cannot be read field by field".into());
    // The keys of each map as they stand in the row before.
    let mut order: [Vec<&str>; 6] = Default::default();
    let mut rest = before.unwrap_or_default();
    while !rest.is_empty() {
        let (number, value) = read_field(&mut rest, 0).ok_or_else(broken)?;
        let (Some(at), Value::Bytes(mut entry)) = (maps.iter().position(|(of, _)| *of == number), value) else { continue };
        let mut key = "";
        while !entry.is_empty() {
            if let (1, Value::Bytes(text)) = read_field(&mut entry, 1).ok_or_else(broken)? {
                key = std::str::from_utf8(text).map_err(|_| broken())?;
            }
        }
        order[at].push(key);
    }

    let mut out = Vec::with_capacity(plain.len());
    let mut rest = plain.as_slice();
    while !rest.is_empty() {
        let field = rest;
        let (number, _) = read_field(&mut rest, 0).ok_or_else(broken)?;
        let Some(at) = maps.iter().position(|(of, _)| *of == number) else {
            out.extend_from_slice(&field[..field.len() - rest.len()]);
            continue;
        };
        // The first entry of a map: all of them stand here, sorted as the map is.
        rest = field;
        let mut left = Vec::with_capacity(maps[at].1.len());
        for (key, value) in maps[at].1 {
            let entry = rest;
            read_field(&mut rest, 0).ok_or_else(broken)?;
            left.push(Entry { key, value: *value, plain: &entry[..entry.len() - rest.len()], taken: false });
        }
        put_entries(&mut out, number, &mut left, &order[at]);
    }
    Ok(out)
}

struct Entry<'a> {
    key: &'a str,
    value: i64,
    /// The field as prost writes it, which leaves out an empty key and a zero.
    plain: &'a [u8],
    taken: bool,
}

/// The entries of a map: those of the `known` keys in their order, each once, then the
/// others as they are, sorted.
fn put_entries(out: &mut Vec<u8>, number: u32, left: &mut [Entry<'_>], known: &[&str]) {
    let mut put = |entry: &Entry<'_>| {
        if !entry.key.is_empty() && entry.value != 0 {
            return out.extend_from_slice(entry.plain);
        }
        let mut inside = Vec::new();
        put_bytes(&mut inside, 1, entry.key.as_bytes());
        put_varint(&mut inside, 2, entry.value as u64);
        put_bytes(out, number, &inside);
    };
    // Keys mostly came in rising order: the next one is looked at before the search.
    let mut next = 0;
    for key in known {
        let at = match left.get(next) {
            Some(entry) if entry.key == *key => next,
            _ => match left.binary_search_by_key(key, |entry| entry.key) {
                Ok(at) => at,
                Err(_) => continue,
            },
        };
        if !left[at].taken {
            put(&left[at]);
            left[at].taken = true;
        }
        next = at + 1;
    }
    left.iter().filter(|entry| !entry.taken).for_each(put);
}

pub struct AccountStore {
    backend: Arc<dyn KvBackend>,
}

impl AccountStore {
    pub const DB_NAME: &'static str = DB_NAME;

    pub fn new(backend: Arc<dyn KvBackend>) -> Self {
        Self { backend }
    }

    pub fn put(&self, address: &Address, account: &Account) -> Result<(), StoreError> {
        self.put_heir(address, account, None)
    }

    /// [`put`](Self::put) of an account that took over the tokens of another, whose row
    /// is `left`: those new to it follow in the order they have there, as java moves them.
    pub fn put_heir(&self, address: &Address, account: &Account, left: Option<&[u8]>) -> Result<(), StoreError> {
        // Where the order of its entries can matter, the row says which it was.
        let mut before = match maps(account).iter().any(|(_, map)| map.len() > 1) {
            true => self.backend.get(address.as_bytes())?,
            false => None,
        };
        if let Some(left) = left {
            // Two rows, one behind the other, are read as one.
            before.get_or_insert_default().extend_from_slice(left);
        }
        self.backend.put(address.as_bytes(), &encode_account(account, before.as_deref())?)?;
        Ok(())
    }

    /// Read by `Address`. `None` if absent.
    pub fn get(&self, address: &Address) -> Result<Option<Account>, StoreError> {
        let Some(bytes) = self.backend.get(address.as_bytes())? else {
            return Ok(None);
        };
        Ok(Some(tron_proto::decode_lenient::<Account>(bytes.as_slice())?))
    }

    /// The row as it is stored.
    pub fn row(&self, address: &Address) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(self.backend.get(address.as_bytes())?)
    }

    /// Read by raw 21-byte key. Useful when reading from a real disk store
    /// where keys are just byte slices.
    pub fn get_raw(&self, key: &[u8]) -> Result<Option<Account>, StoreError> {
        if key.len() != ADDRESS_LENGTH {
            return Err(StoreError::InvalidKeyLength {
                got: key.len(),
                expected: ADDRESS_LENGTH,
            });
        }
        let Some(bytes) = self.backend.get(key)? else {
            return Ok(None);
        };
        Ok(Some(tron_proto::decode_lenient::<Account>(bytes.as_slice())?))
    }

    pub fn contains(&self, address: &Address) -> Result<bool, StoreError> {
        Ok(self.backend.contains(address.as_bytes())?)
    }

    /// Every account as `(Address, Account)`. Used by one-shot consensus
    /// migrations that must touch the whole account set (e.g. the
    /// `ALLOW_SAME_TOKEN_NAME` asset_v2 rebuild). Errors on a malformed key or
    /// undecodable value rather than silently skipping a row.
    pub fn all(&self) -> Result<Vec<(Address, Account)>, StoreError> {
        let mut out = Vec::new();
        for (k, v) in self.backend.scan_all()? {
            if k.len() != ADDRESS_LENGTH {
                return Err(StoreError::InvalidKeyLength {
                    got: k.len(),
                    expected: ADDRESS_LENGTH,
                });
            }
            let mut addr = [0u8; ADDRESS_LENGTH];
            addr.copy_from_slice(&k);
            out.push((Address::from_raw(addr), tron_proto::decode_lenient::<Account>(v.as_slice())?));
        }
        Ok(out)
    }

    pub fn delete(&self, address: &Address) -> Result<(), StoreError> {
        self.backend.delete(address.as_bytes())?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::MemBackend;
    use tron_proto::wire::{put_bytes, put_varint};

    fn entry(number: u32, key: &str, value: u64) -> Vec<u8> {
        let mut inside = Vec::new();
        put_bytes(&mut inside, 1, key.as_bytes());
        put_varint(&mut inside, 2, value);
        let mut out = Vec::new();
        put_bytes(&mut out, number, &inside);
        out
    }

    /// A row as java has it: the entries in the order they came in, zeros written out.
    fn java_row(balance: u64, assets: &[(&str, u64)], used: &[(&str, u64)]) -> Vec<u8> {
        let mut out = Vec::new();
        put_bytes(&mut out, 3, &[0x41; 21]);
        put_varint(&mut out, 4, balance);
        out.extend(assets.iter().flat_map(|(key, value)| entry(6, key, *value)));
        // `create_time`, between the maps.
        put_varint(&mut out, 9, 5);
        out.extend(assets.iter().flat_map(|(key, value)| entry(56, key, *value)));
        out.extend(used.iter().flat_map(|(key, value)| entry(59, key, *value)));
        out
    }

    /// java's maps keep the order the keys came in over every later write, and write a
    /// token of which nothing is left with its zero.
    #[test]
    fn the_tokens_of_an_account_stand_as_java_writes_them() {
        let (backend, address) = (Arc::new(MemBackend::new()), Address::from_raw([0x41; 21]));
        let store = AccountStore::new(backend.clone());
        let row = || hex::encode(backend.get(address.as_bytes()).unwrap().unwrap());
        let came = java_row(7, &[("9", 1), ("1", 2), ("5", 3)], &[("5", 0)]);
        backend.put(address.as_bytes(), &came).unwrap();

        let mut account = store.get(&address).unwrap().unwrap();
        store.put(&address, &account).unwrap();
        assert_eq!(row(), hex::encode(&came), "written as it was read");

        // All of one token spent, and two that are new.
        account.balance = 8;
        for map in [&mut account.asset, &mut account.asset_v2] {
            map.insert("9".into(), 0);
            map.insert("3".into(), 4);
        }
        account.free_asset_net_usage_v2.insert("1".into(), 6);
        store.put(&address, &account).unwrap();
        let assets = [("9", 0), ("1", 2), ("5", 3), ("3", 4)];
        assert_eq!(row(), hex::encode(java_row(8, &assets, &[("5", 0), ("1", 6)])));

        // One gone leaves the others in their places.
        account.asset.remove("1");
        account.asset_v2.remove("1");
        store.put(&address, &account).unwrap();
        let assets = [("9", 0), ("5", 3), ("3", 4)];
        assert_eq!(row(), hex::encode(java_row(8, &assets, &[("5", 0), ("1", 6)])));

        // Kept with the votes of a cycle, it is the same row.
        let votes = Arc::new(MemBackend::new());
        let delegation = crate::DelegationStore::new(votes.clone());
        delegation.set_account_vote_of(3, &address, &account, store.row(&address).unwrap().as_deref()).unwrap();
        let kept = votes.get(&crate::DelegationStore::account_vote_key(3, &address)).unwrap().unwrap();
        assert_eq!(hex::encode(kept), row());

        // Taken out of the row, the rest stays as it stands.
        let split = crate::split_account_assets(address.as_bytes(), &hex::decode(row()).unwrap(), false, &MemBackend::new());
        let mut without = java_row(8, &[], &[("5", 0), ("1", 6)]);
        // `asset_optimized`, behind field 59.
        put_varint(&mut without, 60, 1);
        assert_eq!(hex::encode(split.unwrap().unwrap().account), hex::encode(without));

        // A new account, and one with a single token of nothing.
        let other = Address::from_raw([0x42; 21]);
        let one = Account { address: vec![0x42; 21], asset_v2: [("4".to_owned(), 0)].into(), ..Default::default() };
        store.put(&other, &one).unwrap();
        let mut expected = Vec::new();
        put_bytes(&mut expected, 3, &[0x42; 21]);
        expected.extend(entry(56, "4", 0));
        assert_eq!(backend.get(other.as_bytes()).unwrap(), Some(expected));
    }

    /// What the row before may have besides one entry for each key: a key twice, one
    /// that is gone, an empty one, entries of a map apart from one another and out of
    /// their places, a key given twice in one entry, fields nobody knows.
    #[test]
    fn an_odd_row_before_gives_the_order_of_the_keys_and_nothing_else() {
        let assets = [("a", 1), ("b", 0), ("", -1), ("c", 300), ("d", 5)];
        let map: BTreeMap<String, i64> = assets.iter().map(|(key, value)| (key.to_string(), *value)).collect();
        let account = Account { balance: 9, asset_v2: map, create_time: 5, ..Default::default() };
        let hexed = |before: &[u8]| encode_account(&account, Some(before)).map(hex::encode).map_err(|e| e.to_string());

        let mut twice = Vec::new();
        put_bytes(&mut twice, 1, b"a");
        put_varint(&mut twice, 7, 1);
        put_bytes(&mut twice, 1, b"d");
        let mut before = entry(56, "c", 1);
        put_varint(&mut before, 4, 1);
        put_bytes(&mut before, 200, b"unknown");
        before.extend(entry(56, "gone", 1));
        before.extend(entry(6, "a", 1));
        put_varint(&mut before, 56, 3);
        put_bytes(&mut before, 56, &twice);
        before.extend(entry(56, "c", 2));
        // No key at all is the empty one.
        put_bytes(&mut before, 56, &[]);

        // Field 4, field 9, then `asset_v2` (56): c, d, "", and a, b behind them.
        let fields = "20094805";
        let known = "c203060a016310ac02c203050a01641005c2030d0a0010ffffffffffffffffff01";
        assert_eq!(hexed(&before).unwrap(), format!("{fields}{known}c203050a01611001c203050a01621000"));
        // Without a row before all are sorted.
        let sorted = "c2030d0a0010ffffffffffffffffff01c203050a01611001c203050a01621000c203060a016310ac02c203050a01641005";
        assert_eq!(hexed(&[]).unwrap(), format!("{fields}{sorted}"));

        // A row that cannot be read is an error, wherever it breaks.
        let mut not_text = Vec::new();
        put_bytes(&mut not_text, 56, &[0x0a, 1, 0xff]);
        let mut cut_inside = Vec::new();
        put_bytes(&mut cut_inside, 56, &[0x0a, 5, b'a']);
        for bad in [&not_text[..], &cut_inside, &before[..before.len() - 1], &[0x07]] {
            let error = hexed(bad).unwrap_err();
            assert!(error.contains("cannot be read field by field"), "{error}");
        }
    }
}

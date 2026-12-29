//! The rows of the state as two nodes are expected to agree on them.
//!
//! Nodes in the same state still hold a few rows in different bytes, or in
//! another place: that depends on the snapshot a node was raised from. Such a row
//! is compared by what the chain reads from it, and that can take another row of
//! the same state to tell; every other row as it is stored.
use crate::stores::dynamic_properties_keys as keys;
use crate::{KvError, UndoStoreId};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use tron_crypto::address::ADDRESS_LENGTH;

const SLOT_RING: &[u8] = b"BLOCK_FILLED_SLOTS";
const SLOT_RING_POSITION: &[u8] = b"BLOCK_FILLED_SLOTS_INDEX";
/// The end of the keys under which rewards keep a voter's account.
const VOTER: &[u8] = b"-account-vote";

/// The fields of an account that hold its balances of issued assets, and the
/// mark that they have moved to a store of their own.
const ASSET: u64 = 6;
const ASSET_V2: u64 = 56;
const ASSET_OPTIMIZED: u64 = 60;

/// Reads another row of the state that the compared one is of.
pub type OtherRow<'a> = dyn Fn(UndoStoreId, &[u8]) -> Result<Option<Vec<u8>>, KvError> + 'a;

/// Keys and values, as they are read one after the other.
pub type StoredRows<'a> = Box<dyn Iterator<Item = Result<(Vec<u8>, Vec<u8>), KvError>> + 'a>;

/// A state whose rows are compared.
pub trait StateRows {
    fn get(&self, store: UndoStoreId, key: &[u8]) -> Result<Option<Vec<u8>>, KvError>;
    /// Every row of a store in the order of the keys, none if there is no such store.
    fn for_each(
        &self,
        store: UndoStoreId,
        row: &mut dyn FnMut(&[u8], &[u8]) -> Result<(), KvError>,
    ) -> Result<(), KvError>;
    /// The rows of a store from the key `start` on, in the order of the keys.
    fn rows_from<'s>(&'s self, store: UndoStoreId, start: &[u8]) -> StoredRows<'s>;
}

/// Whether a store a block writes to is the chain's state. The index of blocks is
/// not: nodes in one state keep different lengths of it.
pub fn is_state(store: UndoStoreId) -> bool {
    store != UndoStoreId::BlockIndex
}
fn state_stores() -> impl Iterator<Item = UndoStoreId> {
    (0..=u8::MAX).map_while(UndoStoreId::from_u8).filter(|store| is_state(*store))
}

/// Every row of a state in the form two nodes are compared by, each once.
pub fn comparable_rows(
    state: &dyn StateRows,
    row: &mut dyn FnMut(UndoStoreId, &[u8], &[u8]) -> Result<(), KvError>,
) -> Result<(), KvError> {
    comparable_accounts(state, row)?;
    let other = |store, key: &[u8]| state.get(store, key);
    let of_accounts = [UndoStoreId::Accounts, UndoStoreId::AccountAsset];
    for store in state_stores().filter(|store| !of_accounts.contains(store)) {
        state.for_each(store, &mut |key, value| {
            comparable(store, key, value, &other)?.map_or(Ok(()), |form| row(store, key, &form))
        })?;
    }
    Ok(())
}

/// The part of [`comparable_rows`] that is accounts and their balances of issued
/// assets.
///
/// A balance is a row of its own here in any case, but in the database it can lie in
/// two places. The account's mark says where the chain reads it: with the mark inside
/// the account first and then in a row beside it, without the mark inside the account
/// only. What lies in the other place is left over from earlier, and has no part in
/// this. A snapshot made by java-tron's own tool has such accounts: their rows were
/// taken from the last blocks before it, without the mark and with the balances
/// inside, while the rows beside them are there as well.
///
/// The account itself is compared without these balances and the mark, see
/// [`comparable`].
pub fn comparable_accounts(
    state: &dyn StateRows,
    row: &mut dyn FnMut(UndoStoreId, &[u8], &[u8]) -> Result<(), KvError>,
) -> Result<(), KvError> {
    // Both stores are in the order of the accounts, so one way through each will do.
    let mut beside = state.rows_from(UndoStoreId::AccountAsset, &[]).peekable();
    state.for_each(UndoStoreId::Accounts, &mut |key, value| {
        let account = read_account(value);
        row(UndoStoreId::Accounts, key, &account.row)?;
        for id in account.inside.keys() {
            if let Some(balance) = balance_of(Some(&account), id, None) {
                row(UndoStoreId::AccountAsset, &[key, id].concat(), &balance)?;
            }
        }
        // Those before this account have none that would read them.
        while let Some(next) = beside.next_if(|next| next.as_ref().map_or(true, |(asset, _)| owner_of(asset).0 <= key)) {
            let (asset, stored) = next?;
            let (owner, id) = owner_of(&asset);
            if owner == key && !account.inside.contains_key(id) {
                if let Some(balance) = balance_of(Some(&account), id, Some(stored)) {
                    row(UndoStoreId::AccountAsset, &asset, &balance)?;
                }
            }
        }
        Ok(())
    })?;
    beside.try_for_each(|rest| rest.map(drop))
}

/// Whose balance a row beside the accounts is, and of which asset.
fn owner_of(asset: &[u8]) -> (&[u8], &[u8]) {
    asset.split_at(asset.len().min(ADDRESS_LENGTH))
}

/// An account as its balances of issued assets are read from it.
struct ReadAccount<'a> {
    /// The row in the form it is compared by.
    row: Cow<'a, [u8]>,
    /// The balances inside it, by the asset's number.
    inside: BTreeMap<Vec<u8>, i64>,
    /// It has the mark: a balance that is not inside lies in a row beside it.
    marked: bool,
}
fn read_account(row: &[u8]) -> ReadAccount<'_> {
    // One that cannot be read says nothing of its balances. The rows stay to be seen.
    let as_stored = ReadAccount { row: Cow::Borrowed(row), inside: BTreeMap::new(), marked: true };
    let of_balances = |field, wire| matches!((field, wire), (ASSET | ASSET_V2, 2) | (ASSET_OPTIMIZED, 0));
    let Some(Found { cuts, optimized: marked }) = cuts(row, of_balances) else { return as_stored };
    // The mark is one of them.
    let has_balances = cuts.len() > usize::from(marked);
    let mut without = without(row, Some(cuts));
    if !has_balances {
        return ReadAccount { row: without, inside: BTreeMap::new(), marked };
    }
    let Ok(account) = tron_proto::decode_lenient::<tron_proto::Account>(row) else { return as_stored };
    // Balances by the asset's name, of the time before assets had numbers, have no
    // other place than the account.
    let by_name: BTreeMap<_, _> = account.asset.into_iter().filter(|(_, balance)| *balance != 0).collect();
    if !by_name.is_empty() {
        let by_name = tron_proto::Account { asset: by_name.into_iter().collect(), ..Default::default() };
        without.to_mut().extend(prost::Message::encode_to_vec(&by_name));
    }
    let inside = account.asset_v2.into_iter().map(|(id, balance)| (id.into_bytes(), balance)).collect();
    ReadAccount { row: without, inside, marked }
}
/// The balance the chain reads for an asset, if it is not zero: `stored` is the row
/// beside the account.
fn balance_of(account: Option<&ReadAccount<'_>>, id: &[u8], stored: Option<Vec<u8>>) -> Option<Vec<u8>> {
    let account = account?;
    let balance = match account.inside.get(id) {
        Some(balance) => Some(balance.to_be_bytes().to_vec()),
        None => stored.filter(|_| account.marked),
    };
    balance.filter(|balance| balance[..] != [0; 8])
}

/// The rows of [`comparable_rows`] that may be others since this one was written,
/// as they are now: itself, and those whose form follows from it. `before` is the
/// value it had. A row can come more than once.
pub fn rows_changed_by(
    state: &dyn StateRows,
    (store, key): (UndoStoreId, &[u8]),
    before: Option<&[u8]>,
    row: &mut dyn FnMut(UndoStoreId, &[u8], Option<&[u8]>) -> Result<(), KvError>,
) -> Result<(), KvError> {
    if !is_state(store) {
        return Ok(());
    }
    let value = state.get(store, key)?;
    match (store, key) {
        (UndoStoreId::Accounts, _) => {
            let (before, now) = (before.map(read_account), value.as_deref().map(read_account));
            let inside = [&before, &now].into_iter().flatten().flat_map(|account| account.inside.keys());
            let mut assets: BTreeSet<Vec<u8>> = inside.map(|id| [key, id].concat()).collect();
            // The rows beside it count from now on, or do so no longer, and nobody
            // wrote them. This is so once in the life of most accounts.
            let marked = |account: &Option<ReadAccount<'_>>| account.as_ref().is_some_and(|account| account.marked);
            if marked(&before) != marked(&now) {
                for beside in state.rows_from(UndoStoreId::AccountAsset, key) {
                    let (asset, _) = beside?;
                    if !asset.starts_with(key) {
                        break;
                    }
                    assets.insert(asset);
                }
            }
            for asset in assets {
                let stored = state.get(UndoStoreId::AccountAsset, &asset)?;
                let balance = balance_of(now.as_ref(), &asset[key.len()..], stored);
                row(UndoStoreId::AccountAsset, &asset, balance.as_deref())?;
            }
            row(store, key, now.as_ref().map(|account| &account.row[..]))
        }
        (UndoStoreId::AccountAsset, _) => {
            let (owner, id) = owner_of(key);
            let account = state.get(UndoStoreId::Accounts, owner)?;
            row(store, key, balance_of(account.as_deref().map(read_account).as_ref(), id, value).as_deref())
        }
        (UndoStoreId::DynProps, SLOT_RING | SLOT_RING_POSITION) => [SLOT_RING, SLOT_RING_POSITION]
            .into_iter()
            .try_for_each(|key| row(store, key, form_of(state, store, key, state.get(store, key)?)?.as_deref())),
        _ => row(store, key, form_of(state, store, key, value)?.as_deref()),
    }
}

/// The row as [`comparable_rows`] has it, `None` if it is not among them.
fn form_of(
    state: &dyn StateRows,
    store: UndoStoreId,
    key: &[u8],
    value: Option<Vec<u8>>,
) -> Result<Option<Vec<u8>>, KvError> {
    let Some(value) = value else { return Ok(None) };
    let form = comparable(store, key, &value, &|store, key| state.get(store, key))?;
    Ok(form.map(Cow::into_owned))
}

/// The value of a row in the form two nodes are compared by, `None` for a row that
/// is left out.
///
/// - An account: without its balances of issued assets by their numbers and the mark
///   of where they lie. They are rows of their own, see [`comparable_accounts`], which
///   those beside the account are to be read by too. Its balances by the names of
///   assets, but for those of zero, stand at its end in the order of the names.
/// - The ring of the last production slots: where in it the next slot goes
///   depends on where the node's history began. The row of that position is
///   compared by the slots in the order in which they will be overwritten, and
///   the ring's own row, with nothing more to say, is left out.
/// - The number of the final block is left out: it follows from the blocks above
///   and is written beside a block's changes, not with them.
/// - So is the version of the database's format, a mark of the node's own.
/// - A voter's account kept for the rewards: a copy taken from memory, with or
///   without those balances, as the node had it at that moment. The chain reads
///   the votes from it.
pub fn comparable<'a>(
    store: UndoStoreId,
    key: &[u8],
    value: &'a [u8],
    other: &OtherRow<'_>,
) -> Result<Option<Cow<'a, [u8]>>, KvError> {
    let property = |key: &[u8]| other(UndoStoreId::DynProps, key);
    Ok(Some(match store {
        UndoStoreId::Accounts => read_account(value).row,
        UndoStoreId::Delegation if key.ends_with(VOTER) => {
            without(value, cuts(value, |field, _| [ASSET, ASSET_V2, ASSET_OPTIMIZED].contains(&field)).map(|found| found.cuts))
        }
        UndoStoreId::DynProps if key == SLOT_RING_POSITION => {
            match property(SLOT_RING)?.and_then(|ring| from_position(&ring, value)) {
                Some(slots) => Cow::Owned(slots),
                None => Cow::Borrowed(value),
            }
        }
        UndoStoreId::DynProps if key == SLOT_RING => {
            match property(SLOT_RING_POSITION)?.and_then(|position| from_position(value, &position)) {
                Some(_) => return Ok(None),
                None => Cow::Borrowed(value),
            }
        }
        UndoStoreId::DynProps if !is_compared(store, key) => return Ok(None),
        _ => Cow::Borrowed(value),
    }))
}

/// Whether two nodes in one state are compared by this row, in a form of its own or
/// as it is stored.
pub fn is_compared(store: UndoStoreId, key: &[u8]) -> bool {
    store != UndoStoreId::DynProps
        || ![SLOT_RING, keys::LATEST_SOLIDIFIED_BLOCK_NUM, keys::NODE_SCHEMA_VERSION].contains(&key)
}

/// The ring's slots from the one that is overwritten next, as
/// `apply_block_filled_slots` finds it.
fn from_position(ring: &[u8], position: &[u8]) -> Option<Vec<u8>> {
    let position = i32::from_be_bytes(position.try_into().ok()?);
    let at = (position.max(0) as usize).checked_rem(ring.len())?;
    Some([&ring[at..], &ring[..at]].concat())
}

/// The balances of issued assets inside an account that is marked as optimized,
/// by the asset's number. `None` if there are none, or if some are in the older
/// form by name: that one the chain knows of nowhere else.
pub fn balances_inside(row: &[u8]) -> Option<BTreeMap<String, i64>> {
    cuts(row, |field, _| [ASSET, ASSET_V2].contains(&field)).filter(|found| found.optimized && !found.cuts.is_empty())?;
    let account = tron_proto::decode_lenient::<tron_proto::Account>(row).ok()?;
    account.asset.is_empty().then_some(account.asset_v2)
}

/// The bytes of an account, if it is marked as optimized without the balances of
/// issued assets inside it, whether they have rows or not.
pub fn account_without_assets(row: &[u8]) -> Cow<'_, [u8]> {
    let found = cuts(row, |field, _| [ASSET, ASSET_V2].contains(&field));
    without(row, found.filter(|found| found.optimized).map(|found| found.cuts))
}

/// The row without these stretches. Every other byte stays as stored, so nothing
/// else about the encoding is forgiven.
fn without(row: &[u8], cuts: Option<Vec<(usize, usize)>>) -> Cow<'_, [u8]> {
    match cuts {
        Some(cuts) if !cuts.is_empty() => {
            let mut out = Vec::with_capacity(row.len());
            let mut from = 0;
            for (start, end) in cuts {
                out.extend_from_slice(&row[from..start]);
                from = end;
            }
            out.extend_from_slice(&row[from..]);
            Cow::Owned(out)
        }
        _ => Cow::Borrowed(row),
    }
}

/// Where some fields of an account lie in its row.
struct Found {
    cuts: Vec<(usize, usize)>,
    /// The account is marked as optimized.
    optimized: bool,
}

/// Those that `wanted` picks by their number and wire type. `None` for a row that
/// cannot be read.
fn cuts(row: &[u8], wanted: impl Fn(u64, u64) -> bool) -> Option<Found> {
    fn varint(row: &[u8], at: &mut usize) -> Option<u64> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = *row.get(*at)?;
            *at += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(value);
            }
        }
        None
    }
    let mut found = Found { cuts: Vec::new(), optimized: false };
    let mut at = 0;
    while at < row.len() {
        let start = at;
        let tag = varint(row, &mut at)?;
        let field = tag >> 3;
        match tag & 7 {
            0 => {
                let value = varint(row, &mut at)?;
                if field == ASSET_OPTIMIZED {
                    found.optimized = value != 0;
                }
            }
            1 => at = at.checked_add(8)?,
            2 => {
                let len = usize::try_from(varint(row, &mut at)?).ok()?;
                at = at.checked_add(len)?;
            }
            5 => at = at.checked_add(4)?,
            _ => return None,
        }
        if at > row.len() {
            return None;
        }
        if wanted(field, tag & 7) {
            found.cuts.push((start, at));
        }
    }
    Some(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as _;
    use crate::{AccountAssetStore, DynamicPropertiesStore, MemBackend};
    use std::sync::Arc;
    use tron_crypto::address::Address;

    const OWNER: [u8; 21] = [0x41; 21];

    fn account(assets: &[(&str, i64)], optimized: bool) -> tron_proto::Account {
        tron_proto::Account {
            address: OWNER.to_vec(),
            balance: 7,
            asset_v2: assets.iter().map(|(id, n)| (id.to_string(), *n)).collect(),
            asset_optimized: optimized,
            ..Default::default()
        }
    }
    /// The rows of issued assets that stand beside the account.
    fn beside(assets: &[(&str, i64)]) -> Arc<MemBackend> {
        let rows = Arc::new(MemBackend::new());
        for (id, balance) in assets {
            AccountAssetStore::new(rows.clone()).put(&Address::from_raw(OWNER), id.as_bytes(), *balance).unwrap();
        }
        rows
    }
    fn alone(_: UndoStoreId, _: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        Ok(None)
    }

    /// Some rows as a state.
    #[derive(Clone, Default)]
    struct Held(BTreeMap<(u8, Vec<u8>), Vec<u8>>);
    impl Held {
        fn put(&mut self, store: UndoStoreId, key: &[u8], value: Vec<u8>) {
            self.0.insert((store as u8, key.to_vec()), value);
        }
        fn with(account: Option<tron_proto::Account>, rows: Assets) -> Self {
            let mut state = Self::default();
            if let Some(account) = account {
                state.put(UndoStoreId::Accounts, &OWNER, account.encode_to_vec());
            }
            for (id, balance) in rows {
                state.put(UndoStoreId::AccountAsset, &asset(id), balance.to_be_bytes().to_vec());
            }
            state
        }
        fn rows(&self) -> BTreeMap<(u8, Vec<u8>), Vec<u8>> {
            let mut rows = BTreeMap::new();
            comparable_rows(self, &mut |store, key, value| {
                assert_eq!(rows.insert((store as u8, key.to_vec()), value.to_vec()), None, "each once");
                Ok(())
            })
            .unwrap();
            rows
        }
    }
    impl StateRows for Held {
        fn rows_from<'s>(&'s self, store: UndoStoreId, start: &[u8]) -> StoredRows<'s> {
            let rows = self.0.range((store as u8, start.to_vec())..).take_while(move |((id, _), _)| *id == store as u8);
            Box::new(rows.map(|((_, key), value)| Ok((key.clone(), value.clone()))))
        }
        fn get(&self, store: UndoStoreId, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
            Ok(self.0.get(&(store as u8, key.to_vec())).cloned())
        }
        fn for_each(
            &self,
            store: UndoStoreId,
            row: &mut dyn FnMut(&[u8], &[u8]) -> Result<(), KvError>,
        ) -> Result<(), KvError> {
            self.0.iter().filter(|((id, _), _)| *id == store as u8).try_for_each(|((_, key), value)| row(key, value))
        }
    }
    type Assets<'a> = &'a [(&'a str, i64)];
    fn asset(id: &str) -> Vec<u8> {
        [&OWNER[..], id.as_bytes()].concat()
    }

    /// Wherever the balances of issued assets lie, the rows are the balances that the
    /// chain reads and the account without them.
    #[test]
    fn a_balance_is_compared_as_the_chain_reads_it() {
        const ONE: &[(&str, i64)] = &[("1000001", 5)];
        const OTHER: &[(&str, i64)] = &[("1000001", 6)];
        const ZERO: &[(&str, i64)] = &[("1000001", 0)];
        const SECOND: &[(&str, i64)] = &[("1000002", 6)];
        for (marked, inside, beside_it, read) in [
            (true, &[][..], ONE, ONE),
            (true, ONE, ONE, ONE),
            (true, ONE, &[], ONE),
            (true, ONE, OTHER, ONE),
            (true, ONE, SECOND, &[("1000001", 5), ("1000002", 6)][..]),
            // A balance of zero is none.
            (true, ZERO, &[], &[]),
            (true, ZERO, ONE, &[]),
            (true, &[], ZERO, &[]),
            // Not marked, the balances inside are the only ones there are.
            (false, ONE, &[], ONE),
            (false, ONE, ONE, ONE),
            (false, ONE, OTHER, ONE),
            (false, ONE, SECOND, ONE),
            (false, ZERO, ONE, &[]),
            (false, &[], ONE, &[]),
        ] {
            let state = Held::with(Some(account(inside, marked)), beside_it);
            let expected = Held::with(Some(account(&[], false)), read);
            assert_eq!(state.rows(), expected.0, "{inside:?} beside {beside_it:?}, marked: {marked}");
            let mut read_by_the_chain = account(inside, marked);
            AccountAssetStore::new(beside(beside_it)).import_all_asset(&mut read_by_the_chain);
            read_by_the_chain.asset_v2.retain(|_, balance| *balance != 0);
            assert_eq!(read_by_the_chain, account(read, marked));
        }
        // Left over from an account that is no more; the next one of the store has its own.
        let mut gone = Held::with(None, ONE);
        assert!(gone.rows().is_empty());
        let next = [0x42; 21];
        gone.put(UndoStoreId::Accounts, &next, account(&[], true).encode_to_vec());
        let key = [&next[..], b"1000001"].concat();
        gone.put(UndoStoreId::AccountAsset, &key, 5i64.to_be_bytes().to_vec());
        let rows: Vec<_> = gone.rows().into_keys().map(|(_, key)| key).collect();
        assert_eq!(rows, [next.to_vec(), key]);

        // A row that cannot be read does not tell where its balances lie.
        let mut cut = Held::with(Some(account(ONE, true)), &[]);
        cut.0.values_mut().for_each(|row| row.truncate(row.len() - 1));
        cut.put(UndoStoreId::AccountAsset, &asset("1000001"), 6i64.to_be_bytes().to_vec());
        assert_eq!(cut.rows(), cut.0);
        // In another store it is a row like any other.
        let mut elsewhere = Held::default();
        elsewhere.put(UndoStoreId::Witnesses, &OWNER, account(ONE, true).encode_to_vec());
        assert_eq!(elsewhere.rows(), elsewhere.0);
    }

    /// The balances by name lie nowhere but in the account, and are compared in it.
    #[test]
    fn a_balance_by_the_name_of_an_asset_stays_in_the_account() {
        let of = |marked, by_name: Assets| {
            let mut account = account(&[("1000001", 5)], marked);
            account.asset.extend(by_name.iter().map(|(name, balance)| (name.to_string(), *balance)));
            Held::with(Some(account), &[]).rows()
        };
        let one = of(false, &[("Token", 5)]);
        assert_eq!(one, of(true, &[("Token", 5), ("Zero", 0)]));
        assert_eq!(one.len(), 2);
        let others = [of(true, &[("Token", 6)]), of(true, &[("Other", 5)]), of(true, &[("Zero", 0)])];
        assert!(others.iter().all(|other| *other != one));
        assert_eq!(others[2], of(false, &[]));
        // A name can be a number too. It is not the asset of that number.
        assert_ne!(of(true, &[("1000002", 5)]), of(true, &[]));
        // The order the row has them in says nothing.
        let row = |names: [&str; 2]| {
            let account = |name: &str| {
                tron_proto::Account { asset: [(name.to_string(), 5)].into_iter().collect(), ..Default::default() }.encode_to_vec()
            };
            let mut state = Held::default();
            state.put(UndoStoreId::Accounts, &OWNER, names.map(account).concat());
            state.rows()
        };
        assert_eq!(row(["A", "B"]), row(["B", "A"]));
    }

    /// The rows after a change are those before it with the ones that each written
    /// row is said to have changed.
    #[test]
    fn a_change_shows_in_the_written_rows_and_what_depends_on_them() {
        let ring = |state: &mut Held, slots: &[u8], position: i32| {
            state.put(UndoStoreId::DynProps, SLOT_RING, slots.to_vec());
            state.put(UndoStoreId::DynProps, SLOT_RING_POSITION, position.to_be_bytes().to_vec());
        };
        let mut states = Vec::new();
        for (marked, inside, beside_it, position) in [
            (Some(true), &[][..], &[][..], 0),
            (Some(true), &[("1", 5), ("2", 7)], &[("2", 8), ("3", 9)], 0),
            (Some(false), &[("1", 5), ("2", 7)], &[("2", 8), ("3", 9)], 0),
            (Some(true), &[], &[("1", 5), ("2", 7), ("3", 9)], 1),
            (Some(false), &[], &[("1", 5), ("2", 7), ("3", 9)], 1),
            // The rows are left when their account goes.
            (None, &[], &[("1", 5), ("2", 7), ("3", 9)], 1),
            (None, &[], &[("2", 8), ("3", 9)], 1),
            (Some(true), &[("3", 0)], &[("3", 9)], 1),
            (Some(false), &[("3", 0)], &[("3", 9)], 1),
            (Some(true), &[("2", 0)], &[("1", 5), ("2", 7)], 2),
        ] {
            let mut state = Held::with(marked.map(|marked| account(inside, marked)), beside_it);
            ring(&mut state, b"1101", position);
            state.put(UndoStoreId::BlockIndex, &[position as u8], vec![1]);
            states.push(state);
        }
        states.push(Held::default());
        for (before, after) in states.iter().flat_map(|a| states.iter().map(move |b| (a, b))) {
            let mut rows = before.rows();
            for key in before.0.keys().chain(after.0.keys()).filter(|key| before.0.get(key) != after.0.get(key)) {
                let written = (UndoStoreId::from_u8(key.0).unwrap(), &key.1[..]);
                rows_changed_by(after, written, before.0.get(key).map(|value| &value[..]), &mut |store, key, value| {
                    match value {
                        Some(value) => rows.insert((store as u8, key.to_vec()), value.to_vec()),
                        None => rows.remove(&(store as u8, key.to_vec())),
                    };
                    Ok(())
                })
                .unwrap();
            }
            assert_eq!(rows, after.rows());
        }
        assert!(states[0].rows().keys().all(|(id, _)| *id != UndoStoreId::BlockIndex as u8));
    }

    #[test]
    fn a_voters_account_kept_for_rewards_is_compared_without_assets_and_their_mark() {
        let of = |key: &[u8], row: &tron_proto::Account| {
            comparable(UndoStoreId::Delegation, key, &row.encode_to_vec(), &alone).unwrap().unwrap().into_owned()
        };
        let forms = [account(&[], true), account(&[("1000001", 5)], true), account(&[("1000001", 6)], false), account(&[], false)];
        for form in &forms {
            assert_eq!(of(b"77-41aa-account-vote", form), of(b"77-41aa-account-vote", &forms[0]));
        }
        assert_ne!(of(b"77-41aa-reward", &forms[0]), of(b"77-41aa-reward", &forms[1]));
        let richer = tron_proto::Account { balance: 8, ..forms[0].clone() };
        assert_ne!(of(b"77-41aa-account-vote", &richer), of(b"77-41aa-account-vote", &forms[0]));
    }

    /// The two rows of the ring in the form they are compared by.
    fn ring_form(dp: &DynamicPropertiesStore) -> [Option<Vec<u8>>; 2] {
        let other = |_, key: &[u8]| Ok(dp.get_bytes(key));
        [SLOT_RING_POSITION, SLOT_RING].map(|key| {
            comparable(UndoStoreId::DynProps, key, &dp.get_bytes(key).unwrap(), &other).unwrap().map(Cow::into_owned)
        })
    }

    #[test]
    fn the_ring_of_slots_is_compared_from_its_position_on() {
        let ring = |slots: &[u8], position: i32| {
            let dp = DynamicPropertiesStore::new(Arc::new(MemBackend::new()));
            dp.put_bytes(SLOT_RING, slots);
            dp.put_bytes(SLOT_RING_POSITION, &position.to_be_bytes());
            dp
        };
        // The ring and its position turned by the same number of places.
        let one = ring(b"11011111", 3);
        assert_eq!(ring_form(&one), [Some(b"11111110".to_vec()), None]);
        assert_eq!(ring_form(&ring(b"11111101", 7)), ring_form(&one));
        // Either of them alone, or as many slots filled in another order.
        assert_ne!(ring_form(&ring(b"11011111", 4)), ring_form(&one));
        assert_ne!(ring_form(&ring(b"11111101", 3)), ring_form(&one));

        // Rings that are compared as equal stay so whatever comes, and two that
        // differ by the place of an empty slot only do not have the same future.
        let with_empty = |at: usize, turned: usize| {
            let mut slots = vec![b'1'; 128];
            slots[(at + turned) % 128] = b'0';
            ring(&slots, turned as i32)
        };
        let (first, second, turned) = (with_empty(0, 0), with_empty(1, 0), with_empty(0, 77));
        assert_ne!(ring_form(&first), ring_form(&second));
        for missed in [0, 0, 3, 130, 0] {
            assert_eq!(ring_form(&first), ring_form(&turned));
            for dp in [&first, &second, &turned] {
                dp.apply_block_filled_slots(missed);
            }
            let filled = |dp: &DynamicPropertiesStore| dp.get_bytes(SLOT_RING).unwrap().iter().filter(|s| **s == b'1').count();
            assert_eq!(filled(&first), filled(&turned));
        }

        // Half of it, or a position that is none, is compared as it is stored.
        for (key, value) in [(SLOT_RING, &b"1101"[..]), (SLOT_RING_POSITION, &[0, 0, 0, 3])] {
            assert_eq!(comparable(UndoStoreId::DynProps, key, value, &alone).unwrap().unwrap(), value);
        }
        let short = |_, _: &[u8]| Ok(Some(vec![3]));
        assert_eq!(comparable(UndoStoreId::DynProps, SLOT_RING, b"1101", &short).unwrap().unwrap(), &b"1101"[..]);
        let empty = |_, _: &[u8]| Ok(Some(vec![]));
        assert_eq!(comparable(UndoStoreId::DynProps, SLOT_RING_POSITION, &[0; 4], &empty).unwrap().unwrap(), &[0; 4][..]);
    }

    #[test]
    fn a_nodes_own_properties_are_not_compared() {
        for key in [keys::LATEST_SOLIDIFIED_BLOCK_NUM, keys::NODE_SCHEMA_VERSION] {
            assert_eq!(comparable(UndoStoreId::DynProps, key, &[1], &alone), Ok(None));
            assert!(!is_compared(UndoStoreId::DynProps, key));
            assert!(is_compared(UndoStoreId::Accounts, key));
        }
        assert_eq!(comparable(UndoStoreId::DynProps, keys::LATEST_BLOCK_HEADER_NUMBER, &[1], &alone).unwrap().unwrap(), &[1][..]);
        assert!(is_compared(UndoStoreId::DynProps, keys::LATEST_BLOCK_HEADER_NUMBER));
        assert!(is_compared(UndoStoreId::DynProps, SLOT_RING_POSITION) && !is_compared(UndoStoreId::DynProps, SLOT_RING));
    }
}

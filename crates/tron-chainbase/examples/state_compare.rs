//! Order-independent logical digests of a stopped node's state stores, for comparing two
//! databases of different lineage (for example a fresh snapshot against a long-running node).
//!
//! Accounts and their TRC-10 balances are compared as the hash of the state has them
//! (`comparable_accounts`): `account` is the rows of accounts without the balances by token
//! number and the mark of where these lie, `asset-v2` a row for each such balance, by the key
//! it has in `account-asset`. So the physical layout (inline or split) does not matter. With
//! `--journal DIR --after H` the assisted-sync journal is used to read every store as it was
//! right after block H.
//!
//!   state_compare digest --db DIR --out FILE [--journal DIR --after H] [--stores a,b] [--bits 12]
//!   state_compare bucket --db DIR --pick CLASS:N[,CLASS:N] --out FILE [--full MAXLEN] [--journal DIR --after H]
//!   state_compare rows   --db DIR --store NAME --prefix HEX --out FILE [--journal DIR --after H]
//!   state_compare owner  --db DIR --prefix HEX16[,HEX16] --out FILE
use prost::Message;
use rocksdb::{Options, DB};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    io::Write,
    path::{Path, PathBuf},
};
use tron_chainbase::{comparable, comparable_accounts, KvError, StateRows, StoredRows, UndoStoreId};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone, PartialEq, Message)]
struct Delta {
    #[prost(uint32, tag = "1")]
    store: u32,
    #[prost(bytes = "vec", tag = "2")]
    key: Vec<u8>,
    #[prost(bytes = "vec", optional, tag = "3")]
    before: Option<Vec<u8>>,
}
#[derive(Clone, PartialEq, Message)]
struct Bundle {
    #[prost(int64, tag = "4")]
    height: i64,
    #[prost(message, repeated, tag = "8")]
    deltas: Vec<Delta>,
    /// Set in a node's own records: every delta carries the value it replaced.
    #[prost(bool, tag = "16")]
    preimages: bool,
}

/// A journal file: marker, codec byte (0 plain, 1 zlib), then the encoded block.
fn unpack(bytes: &[u8]) -> Result<Bundle> {
    let body = bytes.strip_prefix(b"TAJ2").ok_or("journal record of another format")?;
    let (codec, body) = body.split_first().ok_or("truncated journal record")?;
    let bundle = match codec {
        0 => Bundle::decode(body)?,
        1 => {
            let mut raw = Vec::new();
            std::io::Read::read_to_end(&mut flate2::read::ZlibDecoder::new(body), &mut raw)?;
            Bundle::decode(raw.as_slice())?
        }
        _ => return Err("unknown journal record codec".into()),
    };
    if !bundle.preimages {
        return Err(format!("journal record {} carries no prior values", bundle.height).into());
    }
    Ok(bundle)
}

/// Stores that hold blocks or node-local bookkeeping rather than chain state,
/// beside those this node never reads.
const SKIP: &[&str] = &[
    "block", "block-index", "block-undo", "trans", "transactionRetStore", "transactionHistoryStore",
    "mempool", "balance-trace", "common", "common-database", "account-asset",
];

type Overrides = HashMap<String, HashMap<Vec<u8>, Option<Vec<u8>>>>;

fn open(db: &Path, name: &str) -> Result<DB> {
    let mut opts = Options::default();
    opts.create_if_missing(false);
    opts.set_max_open_files(256);
    if let Some((label, compare)) = tron_chainbase::comparator_for_store(name) {
        opts.set_comparator(label, Box::new(compare));
    }
    Ok(DB::open_for_read_only(&opts, db.join(name), false)?)
}

/// The value each journaled key had right after block `after`: the `before` of its first later delta.
fn overrides(journal: &Path, after: i64) -> Result<Overrides> {
    let mut files: Vec<(i64, PathBuf)> = Vec::new();
    for item in fs::read_dir(journal)? {
        let path = item?.path();
        let height = path
            .file_name()
            .and_then(|n| n.to_str())
            // Records of replaced branches are kept beside the canonical ones.
            .filter(|n| !n.ends_with(".prior.pb"))
            .and_then(|n| n.split('.').next())
            .and_then(|n| n.parse::<i64>().ok());
        if let Some(height) = height.filter(|h| *h > after) {
            files.push((height, path));
        }
    }
    files.sort();
    let first = files.first().map(|f| f.0).ok_or("journal has no blocks after the target height")?;
    if first != after + 1 {
        return Err(format!("journal starts at {first}, need {}", after + 1).into());
    }
    let mut out = Overrides::new();
    let mut expect = first;
    for (height, path) in &files {
        if *height != expect {
            return Err(format!("journal gap at {expect}").into());
        }
        expect += 1;
        let bundle = unpack(&fs::read(path)?)?;
        if bundle.height != *height {
            return Err("journal file height differs from its name".into());
        }
        for delta in bundle.deltas {
            let id = u8::try_from(delta.store).ok().and_then(tron_chainbase::UndoStoreId::from_u8)
                .ok_or("unknown journaled store")?;
            out.entry(id.db_name().to_string()).or_default().entry(delta.key).or_insert(delta.before);
        }
    }
    eprintln!("journal: {} blocks {}..{} reverted", files.len(), first, expect - 1);
    Ok(out)
}

/// The rows of a store from the key `start` on as of the target height, in the order of the
/// keys: one changed or deleted since then is as the journal has it, one made since then is
/// not there.
fn rows_then<'a>(
    store: &'a DB,
    changed: Option<&'a HashMap<Vec<u8>, Option<Vec<u8>>>>,
    start: &[u8],
) -> impl Iterator<Item = Result<(Vec<u8>, Vec<u8>)>> + 'a {
    let mut journaled: Vec<(&[u8], &[u8])> = changed
        .into_iter()
        .flatten()
        .filter(|(key, _)| key.as_slice() >= start)
        .filter_map(|(key, before)| Some((key.as_slice(), before.as_deref()?)))
        .collect();
    journaled.sort();
    let mut journaled = journaled.into_iter().peekable();
    let is_changed = move |key: &[u8]| changed.is_some_and(|changed| changed.contains_key(key));
    let mode = match start {
        [] => rocksdb::IteratorMode::Start,
        _ => rocksdb::IteratorMode::From(start, rocksdb::Direction::Forward),
    };
    let mut stored = store
        .iterator(mode)
        .filter(move |item| !item.as_ref().is_ok_and(|(key, _)| is_changed(key)))
        .peekable();
    std::iter::from_fn(move || {
        let from_journal = match (stored.peek(), journaled.peek()) {
            (Some(Ok((stored, _))), Some((journaled, _))) => *journaled < stored.as_ref(),
            (Some(_), _) => false,
            (None, _) => true,
        };
        if from_journal {
            return journaled.next().map(|(key, value)| Ok((key.to_vec(), value.to_vec())));
        }
        stored.next().map(|item| {
            let (key, value) = item?;
            Ok((key.into_vec(), value.into_vec()))
        })
    })
}

/// Visit every row of `name` as of the target height.
fn scan(db: &Path, name: &str, overrides: &Overrides, mut visit: impl FnMut(&[u8], &[u8]) -> Result<()>) -> Result<()> {
    let store = open(db, name)?;
    for row in rows_then(&store, overrides.get(name), &[]) {
        let (key, value) = row?;
        visit(&key, &value)?;
    }
    Ok(())
}

fn varint(bytes: &[u8], at: &mut usize) -> Result<u64> {
    let (mut value, mut shift) = (0u64, 0);
    loop {
        let byte = *bytes.get(*at).ok_or("truncated varint")?;
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok(value);
        }
        shift += 7;
        if shift > 63 {
            return Err("varint overflow".into());
        }
    }
}
/// Top-level protobuf fields as (number, wire type, whole field range, payload range).
fn fields(bytes: &[u8]) -> Result<Vec<(u64, u8, std::ops::Range<usize>, std::ops::Range<usize>)>> {
    let (mut at, mut out) = (0, Vec::new());
    while at < bytes.len() {
        let start = at;
        let tag = varint(bytes, &mut at)?;
        let wire = (tag & 7) as u8;
        let payload = match wire {
            0 => { let s = at; varint(bytes, &mut at)?; s..at }
            1 => { at += 8; at - 8..at }
            5 => { at += 4; at - 4..at }
            2 => {
                let len = varint(bytes, &mut at)? as usize;
                at = at.checked_add(len).ok_or("length overflow")?;
                at - len..at
            }
            _ => return Err("unsupported wire type".into()),
        };
        if at > bytes.len() {
            return Err("truncated field".into());
        }
        out.push((tag >> 3, wire, start..at, payload));
    }
    Ok(out)
}

struct Sink {
    bits: u32,
    only: Option<HashSet<(String, usize)>>,
    full: usize,
    digests: BTreeMap<String, Vec<(u64, u128)>>,
    detail: Vec<String>,
}
impl Sink {
    fn add(&mut self, class: &str, key: &[u8], value: &[u8]) {
        let bucket = {
            let h = Sha256::digest(key);
            (u32::from_be_bytes([h[0], h[1], h[2], h[3]]) >> (32 - self.bits)) as usize
        };
        if let Some(picks) = &self.only {
            if picks.contains(&(class.to_string(), bucket)) {
                let shown = if value.len() <= self.full { hex::encode(value) } else { hex::encode(&Sha256::digest(value)[..8]) };
                self.detail.push(format!("{class} {} {} {shown}", hex::encode(key), value.len()));
            }
            return;
        }
        let mut hasher = Sha256::new();
        hasher.update((key.len() as u64).to_be_bytes());
        hasher.update(key);
        hasher.update(value);
        let h = hasher.finalize();
        let slots = self.digests.entry(class.to_string()).or_insert_with(|| vec![(0, 0); 1 << self.bits]);
        slots[bucket].0 += 1;
        slots[bucket].1 = slots[bucket].1.wrapping_add(u128::from_be_bytes(h[..16].try_into().unwrap()));
    }
}

/// The accounts and the rows of their balances, as of the target height.
struct Accounts<'a> {
    stores: [DB; 2],
    overrides: &'a Overrides,
}
impl Accounts<'_> {
    fn store(&self, store: UndoStoreId) -> (&DB, Option<&HashMap<Vec<u8>, Option<Vec<u8>>>>) {
        let rows = &self.stores[usize::from(store != UndoStoreId::Accounts)];
        (rows, self.overrides.get(store.db_name()))
    }
}
impl StateRows for Accounts<'_> {
    fn get(&self, store: UndoStoreId, key: &[u8]) -> std::result::Result<Option<Vec<u8>>, KvError> {
        let (rows, changed) = self.store(store);
        match changed.and_then(|changed| changed.get(key)) {
            Some(before) => Ok(before.clone()),
            None => rows.get(key).map_err(|e| KvError::Backend(e.to_string())),
        }
    }
    fn for_each(
        &self,
        store: UndoStoreId,
        row: &mut dyn FnMut(&[u8], &[u8]) -> std::result::Result<(), KvError>,
    ) -> std::result::Result<(), KvError> {
        self.rows_from(store, &[]).try_for_each(|item| item.and_then(|(key, value)| row(&key, &value)))
    }
    fn rows_from<'s>(&'s self, store: UndoStoreId, start: &[u8]) -> StoredRows<'s> {
        let (rows, changed) = self.store(store);
        Box::new(rows_then(rows, changed, start).map(|row| row.map_err(|e| KvError::Backend(e.to_string()))))
    }
}

fn accounts(db: &Path, overrides: &Overrides, sink: &mut Sink) -> Result<()> {
    let stores = [open(db, "account")?, open(db, "account-asset")?];
    Ok(comparable_accounts(&Accounts { stores, overrides }, &mut |store, key, value| {
        sink.add(if store == UndoStoreId::Accounts { "account" } else { "asset-v2" }, key, value);
        Ok(())
    })?)
}

/// The rows of a store, those that nodes in one state keep in different bytes in
/// the form they are compared by ([`comparable`]). One that is not compared, like
/// the number of the final block, is left out whole: the journal does not have it,
/// and a java-tron database has no mark of this node's format.
fn rows(db: &Path, name: &str, overrides: &Overrides, sink: &mut Sink) -> Result<()> {
    let Some(id) = (0..=u8::MAX).map_while(UndoStoreId::from_u8).find(|id| id.db_name() == name) else {
        return scan(db, name, overrides, |key, value| { sink.add(name, key, value); Ok(()) });
    };
    // What it takes to compare a row of these stores lies in the same store.
    let store = open(db, name)?;
    let other = |_, key: &[u8]| match overrides.get(name).and_then(|changed| changed.get(key)) {
        Some(before) => Ok(before.clone()),
        None => store.get(key).map_err(|e| KvError::Backend(e.to_string())),
    };
    scan(db, name, overrides, |key, value| {
        if let Some(form) = comparable(id, key, value, &other)? {
            sink.add(name, key, &form);
        }
        Ok(())
    })
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let flag = |name: &str| args.iter().position(|a| a == name).and_then(|i| args.get(i + 1)).cloned();
    let mode = args.get(1).map(String::as_str).unwrap_or("");
    let db = PathBuf::from(flag("--db").ok_or("--db DIR required")?);
    let out = flag("--out").ok_or("--out FILE required")?;
    let bits: u32 = flag("--bits").map(|b| b.parse()).transpose()?.unwrap_or(12);
    if !(1..=20).contains(&bits) {
        return Err("--bits must be 1..=20".into());
    }
    let overrides = match (flag("--journal"), flag("--after")) {
        (Some(dir), Some(after)) => overrides(Path::new(&dir), after.parse()?)?,
        (None, None) => Overrides::new(),
        _ => return Err("--journal and --after go together".into()),
    };
    if mode == "owner" {
        // Which contracts own storage rows with these 16-byte key prefixes
        // (hex, comma separated)? The prefix is the first half of
        // keccak256(address) or, for a CREATE2 contract, keccak256(address ++ trx_hash).
        let wanted: HashSet<Vec<u8>> = flag("--prefix").ok_or("--prefix HEX[,HEX] required")?
            .split(',').map(hex::decode).collect::<std::result::Result<_, _>>()?;
        let store = open(&db, "contract")?;
        let mut file = std::io::BufWriter::new(fs::File::create(&out)?);
        for item in store.iterator(rocksdb::IteratorMode::Start) {
            let (key, value) = item?;
            let trx_hash = fields(&value)?.into_iter().find(|f| f.0 == 10 && f.1 == 2)
                .map(|f| value[f.3].to_vec()).unwrap_or_default();
            let mut seed = key.to_vec();
            seed.extend_from_slice(&trx_hash);
            let hash = tron_crypto::hash::keccak256(&seed);
            if wanted.contains(&hash[..16]) {
                writeln!(file, "{} {} trx_hash={}", hex::encode(&hash[..16]), hex::encode(&key), hex::encode(&trx_hash))?;
            }
        }
        return Ok(file.flush()?);
    }
    if mode == "rows" {
        // Raw rows of one store under a key prefix, as of the target height.
        let name = flag("--store").ok_or("--store required")?;
        let prefix = hex::decode(flag("--prefix").ok_or("--prefix HEX required")?)?;
        let store = open(&db, &name)?;
        let changed = overrides.get(&name);
        let mut rows: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        for item in store.iterator(rocksdb::IteratorMode::From(&prefix, rocksdb::Direction::Forward)) {
            let (key, value) = item?;
            if !key.starts_with(&prefix) {
                break;
            }
            rows.insert(key.to_vec(), value.to_vec());
        }
        for (key, before) in changed.into_iter().flatten().filter(|(k, _)| k.starts_with(&prefix)) {
            match before {
                Some(value) => rows.insert(key.clone(), value.clone()),
                None => rows.remove(key),
            };
        }
        let mut file = std::io::BufWriter::new(fs::File::create(&out)?);
        for (key, value) in rows {
            writeln!(file, "{name} {} {} {}", hex::encode(&key), value.len(), hex::encode(&value))?;
        }
        return Ok(file.flush()?);
    }
    let only = match mode {
        "digest" => None,
        "bucket" => {
            let mut picks = HashSet::new();
            for pick in flag("--pick").ok_or("--pick class:bucket[,class:bucket] required")?.split(',') {
                let (class, bucket) = pick.rsplit_once(':').ok_or("--pick wants class:bucket")?;
                picks.insert((class.to_string(), bucket.parse()?));
            }
            Some(picks)
        }
        _ => return Err("usage: state_compare digest|bucket --db DIR --out FILE ...".into()),
    };
    let mut stores: Vec<String> = match flag("--stores") {
        Some(list) => list.split(',').map(str::to_string).collect(),
        None => fs::read_dir(&db)?.collect::<std::io::Result<Vec<_>>>()?
            .into_iter()
            .filter(|e| e.path().is_dir())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| !SKIP.contains(&n.as_str()) && !tron_chainbase::UNUSED_STORE_NAMES.contains(&n.as_str()))
            .collect(),
    };
    stores.sort();
    if let Some(picks) = &only {
        let wanted: HashSet<&str> = picks.iter()
            .map(|(class, _)| if class.starts_with("asset-v") { "account" } else { class.as_str() })
            .collect();
        stores.retain(|s| wanted.contains(s.as_str()));
    }
    let full: usize = flag("--full").map(|b| b.parse()).transpose()?.unwrap_or(0);
    let mut sink = Sink { bits, only, full, digests: BTreeMap::new(), detail: Vec::new() };
    for name in &stores {
        let started = std::time::Instant::now();
        if name == "account" {
            accounts(&db, &overrides, &mut sink)?;
        } else {
            rows(&db, name, &overrides, &mut sink)?;
        }
        eprintln!("{name}: {:.0}s", started.elapsed().as_secs_f64());
    }
    let mut file = std::io::BufWriter::new(fs::File::create(&out)?);
    if sink.only.is_some() {
        sink.detail.sort();
        for line in &sink.detail {
            writeln!(file, "{line}")?;
        }
    } else {
        for (class, slots) in &sink.digests {
            let total: u64 = slots.iter().map(|s| s.0).sum();
            let all = slots.iter().fold(0u128, |a, s| a.wrapping_add(s.1));
            println!("{class} rows={total} digest={all:032x}");
            for (index, (count, digest)) in slots.iter().enumerate() {
                writeln!(file, "{class} {index} {count} {digest:032x}")?;
            }
        }
    }
    file.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Store, key, value.
    type Rows = Vec<(&'static str, Vec<u8>, Vec<u8>)>;

    /// The rows of an account that has so much of a token: inside its own row,
    /// in a row of the balance's own, and with the mark that it lies there.
    fn account(owner: u8, balance: i64, inside: bool, apart: bool, marked: bool) -> Rows {
        const TOKEN: &str = "1000001";
        let owner = vec![owner; 21];
        let mut account =
            tron_proto::Account { address: owner.clone(), asset_optimized: marked, ..Default::default() };
        if inside {
            account.asset_v2.insert(TOKEN.into(), balance);
        }
        let mut rows = vec![("account", owner.clone(), account.encode_to_vec())];
        if apart {
            rows.push(("account-asset", [&owner, TOKEN.as_bytes()].concat(), balance.to_be_bytes().to_vec()));
        }
        rows
    }

    fn database(rows: &Rows) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        for name in ["account", "account-asset"] {
            let store = DB::open(&opts, dir.path().join(name)).unwrap();
            for (_, key, value) in rows.iter().filter(|row| row.0 == name) {
                store.put(key, value).unwrap();
            }
            store.flush().unwrap();
        }
        dir
    }

    fn digests(db: &Path, overrides: &Overrides) -> Result<BTreeMap<String, Vec<(u64, u128)>>> {
        let mut sink = Sink { bits: 1, only: None, full: 0, digests: BTreeMap::new(), detail: Vec::new() };
        accounts(db, overrides, &mut sink)?;
        Ok(sink.digests)
    }

    #[test]
    fn a_state_taken_back_by_the_journal_is_the_state_it_was() {
        let split = |owner, balance| account(owner, balance, false, true, true);
        let then = [split(2, 5), split(3, 6), split(4, 7)];
        let direct = digests(database(&then.concat()).path(), &Overrides::new()).unwrap();
        assert_eq!(direct["asset-v2"].iter().map(|bucket| bucket.0).sum::<u64>(), 3);
        // Of the three each is as it was, has another balance since then or is deleted.
        for case in 0..27 {
            let since = [case % 3, case / 3 % 3, case / 9];
            // There is a new account before them all and one after them.
            let mut now = [split(1, 9), split(5, 9)].concat();
            let mut overrides = Overrides::new();
            for (store, key, _) in now.clone() {
                overrides.entry(store.into()).or_default().insert(key, None);
            }
            for (rows, since) in then.iter().zip(since) {
                match since {
                    0 => {
                        now.extend(rows.clone());
                        continue;
                    }
                    1 => now.extend(split(rows[0].1[0], 100)),
                    _ => {}
                }
                for (store, key, value) in rows.clone() {
                    overrides.entry(store.into()).or_default().insert(key, Some(value));
                }
            }
            assert_eq!(digests(database(&now).path(), &overrides).unwrap(), direct, "since then: {since:?}");
        }
    }

    #[test]
    fn a_balance_counts_where_its_account_says_it_lies() {
        // The balance inside the account, the one in a row of its own, the mark.
        let of = |inside: Option<i64>, apart: Option<i64>, marked| {
            let mut rows = account(0x41, inside.unwrap_or(0), inside.is_some(), false, marked);
            rows.extend(apart.map(|balance| account(0x41, balance, false, true, marked).remove(1)));
            digests(database(&rows).path(), &Overrides::new()).unwrap()
        };
        let split = of(None, Some(5), true);
        assert!(split.contains_key("asset-v2"));
        // A row that java-tron's snapshot tool took from the last checkpoint, with the
        // balance's own row of the same time or an earlier one.
        assert_eq!(of(Some(5), Some(5), false), split);
        assert_eq!(of(Some(5), Some(9), false), split);
        // An account not written since balances got rows of their own.
        assert_eq!(of(Some(5), None, false), split);
        assert_eq!(of(Some(5), Some(9), true), split);
        assert_ne!(of(None, Some(9), true), split);
        // Without the mark and without a balance inside there is none, nor is one of zero.
        let none = of(None, Some(5), false);
        assert_eq!(none["account"], split["account"]);
        assert!(!none.contains_key("asset-v2"));
        assert_eq!(of(Some(0), Some(5), true), none);
        assert_eq!(of(None, Some(0), true), none);
    }

    /// The balances by a token's name, of before tokens had numbers.
    #[test]
    fn a_balance_by_the_name_of_its_token_counts_too() {
        let of = |balance: i64| {
            let mut account = tron_proto::Account { address: vec![0x41; 21], ..Default::default() };
            account.asset.insert("Token".into(), balance);
            let rows = vec![("account", vec![0x41; 21], account.encode_to_vec())];
            digests(database(&rows).path(), &Overrides::new()).unwrap()
        };
        assert_ne!(of(5), of(6));
        assert_ne!(of(5), of(0));
    }

    #[test]
    fn a_balance_that_cannot_be_read_ends_the_comparison() {
        let db = database(&account(0x41, 5, false, true, true));
        let table = fs::read_dir(db.path().join("account-asset"))
            .unwrap()
            .map(|file| file.unwrap().path())
            .find(|path| path.extension().is_some_and(|kind| kind == "sst"))
            .unwrap();
        // The rows lie at the start of the file.
        let mut bytes = fs::read(&table).unwrap();
        bytes[3] ^= 1;
        fs::write(&table, bytes).unwrap();
        let error = digests(db.path(), &Overrides::new()).unwrap_err().to_string();
        assert!(error.contains("checksum"), "{error}");
    }
}

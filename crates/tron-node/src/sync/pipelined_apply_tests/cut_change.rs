//! A change of branch that a stop has cut, and the start after it.
//!
//! Three blocks, and above them the old branch: blocks 4 and 5. The other one is longer. All blocks above
//! block 2 are of one witness, so none of them is final.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

use prost::Message as _;
use tron_chainbase::{ChainTransactions, KvError, WriteOp};

use super::*;
use crate::cut_change::{Left, FILE};

type Rows = Vec<(Vec<u8>, Vec<u8>)>;

/// How a process ends at one of its writes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    /// Right after it.
    Stops,
    /// It goes on, and no store takes a write any more.
    CannotWrite,
}

/// What decides when a process ends.
struct Power {
    way: Way,
    /// Asked after each write with its number.
    ends: Box<dyn Fn(usize) -> bool + Send + Sync>,
    counts: AtomicBool,
    written: AtomicUsize,
    gone: AtomicBool,
}

impl Power {
    fn new(way: Way, ends: impl Fn(usize) -> bool + Send + Sync + 'static) -> Arc<Self> {
        let (counts, written, gone) = Default::default();
        Arc::new(Self { way, ends: Box::new(ends), counts, written, gone })
    }
    fn stays() -> Arc<Self> {
        Self::new(Way::Stops, |_| false)
    }
    /// The writes count from here on.
    fn counts(&self) {
        self.counts.store(true, SeqCst);
    }
    fn is_gone(&self) -> bool {
        self.gone.load(SeqCst)
    }
    fn write(&self, write: impl FnOnce() -> Result<(), KvError>) -> Result<(), KvError> {
        if self.is_gone() {
            return Err(a_full_disk());
        }
        write()?;
        if self.counts.load(SeqCst) && (self.ends)(self.written.fetch_add(1, SeqCst) + 1) {
            self.gone.store(true, SeqCst);
            if self.way == Way::Stops {
                std::panic::resume_unwind(Box::new("the process ends"));
            }
        }
        Ok(())
    }
}

/// A store as one process has it.
struct OfProcess(Arc<dyn KvBackend>, Arc<Power>);

impl KvBackend for OfProcess {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        self.0.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.1.write(|| self.0.put(key, value))
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.1.write(|| self.0.delete(key))
    }
    fn write_batch(&self, ops: &[WriteOp]) -> Result<(), KvError> {
        self.1.write(|| self.0.write_batch(ops))
    }
    fn scan_all(&self) -> Result<Rows, KvError> {
        self.0.scan_all()
    }
    fn scan_from(&self, start: &[u8], limit: usize) -> Result<Rows, KvError> {
        self.0.scan_from(start, limit)
    }
    fn sync_wal(&self) -> Result<(), KvError> {
        if self.1.is_gone() { Err(a_full_disk()) } else { self.0.sync_wal() }
    }
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let (path, to) = { let entry = entry.unwrap(); (entry.path(), to.join(entry.file_name())) };
        if path.is_dir() { copy_dir(&path, &to) } else { std::fs::copy(&path, &to).map(drop).unwrap() }
    }
}

/// The disk of one node, which one process after the other uses.
struct Place {
    disk: Disk,
    transactions: Arc<dyn KvBackend>,
}

impl Place {
    fn new() -> Self {
        static MADE: AtomicUsize = AtomicUsize::new(0);
        let disk = Disk::new(&format!("cut-{}-{}", std::process::id(), MADE.fetch_add(1, SeqCst)));
        std::fs::create_dir_all(&disk.root).unwrap();
        let accounts = tron_chainbase::AccountStore::new(disk.state.accounts.clone());
        for (address, balance) in [(ALICE, 1_000_000_000), (bob(), 0)] {
            let account = tron_proto::Account { address: address.to_vec(), balance, ..Default::default() };
            accounts.put(&Address::from_raw(address), &account).unwrap();
        }
        let mut place = Self { disk, transactions: mem() };
        place.join();
        place
    }

    fn join(&mut self) {
        let (blocks, index) = (self.disk.blocks.clone(), self.disk.state.block_index.clone().unwrap());
        self.disk.state.chain = Some(ChainTransactions::new(self.transactions.clone(), blocks, index));
        self.disk.witnesses = self.disk.state.witnesses.clone();
    }

    fn stores(&mut self) -> [(&'static str, &mut Arc<dyn KvBackend>); 11] {
        let state = &mut self.disk.state;
        [
            ("accounts", &mut state.accounts),
            ("witnesses", &mut state.witnesses),
            ("votes", &mut state.votes),
            ("delegation", &mut state.delegation),
            ("settings", &mut state.dyn_props),
            ("names", state.block_index.as_mut().unwrap()),
            ("results", &mut self.disk.results),
            ("undo records", &mut self.disk.undo),
            ("blocks", &mut self.disk.blocks),
            ("archive", &mut self.disk.archive),
            ("transactions", &mut self.transactions),
        ]
    }

    fn copy(&mut self) -> Self {
        let mut copy = Self::new();
        for ((_, to), (_, from)) in copy.stores().into_iter().zip(self.stores()) {
            *to = copy_of(from);
        }
        copy.join();
        copy_dir(self.disk.log.path(), copy.disk.log.path());
        copy_dir(&self.disk.root, &copy.disk.root);
        copy
    }

    /// What `process` returns, or `None` if it ended by `power`.
    fn process<T>(&mut self, power: &Arc<Power>, process: impl FnOnce(&Disk) -> T) -> Option<T> {
        let kept = self.stores().map(|(_, store)| store.clone());
        for (_, store) in self.stores() {
            *store = Arc::new(OfProcess(store.clone(), power.clone()));
        }
        self.join();
        let ended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| process(&self.disk)));
        for ((_, store), kept) in self.stores().into_iter().zip(kept) {
            *store = kept;
        }
        self.join();
        match ended {
            // A thread of the process can end alone.
            _ if power.is_gone() && power.way == Way::Stops => None,
            Ok(returned) => Some(returned),
            Err(why) => std::panic::resume_unwind(why),
        }
    }

    fn rows(&mut self) -> Vec<(&'static str, Rows)> {
        let rows = |(name, store): (&'static str, &mut Arc<dyn KvBackend>)| {
            let mut rows = store.scan_all().unwrap();
            rows.sort();
            if name == "undo records" {
                rows.iter_mut().for_each(|(_, record)| *record = with_its_rows_in_order(record));
            }
            (name, rows)
        };
        self.stores().map(rows).into()
    }

    /// Without what a branch that is not taken leaves: its blocks and where its transactions were, and
    /// above the last block an undo record and the changes of balances, which name their block. Nobody
    /// takes these two for those of the chain, and the next block of that height writes over them. The
    /// archive is compared by what it answers.
    fn rows_of_chain(&mut self) -> Vec<(&'static str, Rows)> {
        let last = self.disk.head();
        let mut rows = self.rows();
        rows.retain(|(name, _)| !["blocks", "archive", "transactions"].contains(name));
        for (name, rows) in &mut rows {
            rows.retain(|(key, _)| {
                let height = || i64::from_be_bytes(key[..8].try_into().unwrap());
                let left = *name == "undo records" || *name == "results" && *key == crate::firehose::balance_key(height());
                !left || height() <= last
            });
        }
        rows
    }

    /// Reads the last block of the state at any time.
    fn head(&self) -> impl Fn() -> BlockId + Send + Sync + 'static {
        let settings = DynamicPropertiesStore::new(self.disk.state.dyn_props.clone());
        move || BlockId::from_raw(settings.latest_block_header_hash().unwrap().unwrap())
    }

    /// What a start does before it opens the archive and the log: the checkpoints, then the repair.
    fn repaired(&self) -> Result<Option<(i64, i64)>, String> {
        repaired(&self.disk, &self.transactions).map(|(repaired, _)| repaired)
    }

    /// The start in its order: the checkpoints, the repair, the archive and the log, the change that was
    /// cut, the transactions of the chain, the driver.
    fn starts(&self) -> Result<Option<(i64, i64)>, String> {
        started(&self.disk, &self.transactions).map(|(repaired, _)| repaired)
    }

    fn name_at(&self, height: i64) -> Option<BlockId> {
        BlockIndexStore::new(self.disk.state.block_index.clone().unwrap()).get(height).ok()
    }

    fn note(&self) -> std::path::PathBuf {
        self.disk.root.join(FILE)
    }
    fn has_a_note(&self) -> bool {
        self.note().symlink_metadata().is_ok()
    }

    fn lose_the_mark_of_the_transactions(&self) {
        self.transactions.delete(b"node-covered").unwrap();
    }

    /// What a start does of the change alone.
    fn ends_the_change(&self) -> Result<(), String> {
        driver_with(self.disk.state.clone(), self.disk.blocks.clone())
            .with_undo_store(tron_chainbase::BlockUndoStore::new(self.disk.undo.clone()))
            .with_checkpoint(tron_chainbase::CheckPointV2::new(&self.disk.root))
            .end_cut_change()
    }
}

/// The stores as a start has them before anything is opened over them.
fn opened(disk: &Disk, transactions: &Arc<dyn KvBackend>) -> crate::storage::OpenedStores {
    let mut stores = crate::storage::OpenedStores::in_memory();
    let state = disk.state.clone();
    for (place, store) in [
        (&mut stores.accounts, Some(state.accounts)),
        (&mut stores.witnesses, Some(state.witnesses)),
        (&mut stores.votes, Some(state.votes)),
        (&mut stores.delegation, Some(state.delegation)),
        (&mut stores.delegated_resources, Some(state.delegated_resources)),
        (&mut stores.dyn_props, Some(state.dyn_props)),
        (&mut stores.contracts, Some(state.contracts)),
        (&mut stores.code, state.code),
        (&mut stores.storage_row, state.storage_row),
        (&mut stores.contract_state, state.contract_state),
        (&mut stores.block_index, state.block_index),
        (&mut stores.witness_schedule, state.witness_schedule),
        (&mut stores.blocks, Some(disk.blocks.clone())),
        (&mut stores.transactions, Some(transactions.clone())),
    ] {
        *place = store.unwrap();
    }
    stores.block_undo = tron_chainbase::BlockUndoStore::new(disk.undo.clone());
    stores
}

fn repaired(
    disk: &Disk,
    transactions: &Arc<dyn KvBackend>,
) -> Result<(Option<(i64, i64)>, crate::storage::OpenedStores), String> {
    let stores = opened(disk, transactions);
    let checkpoints = tron_chainbase::CheckPointV2::new(&disk.root);
    crate::runtime::recover_own_checkpoints(&stores, &checkpoints).map_err(|e| e.to_string())?;
    let repaired = crate::final_blocks::repair(&stores, &disk.root, None).map_err(|e| e.to_string())?;
    Ok((repaired, stores))
}

fn started(disk: &Disk, transactions: &Arc<dyn KvBackend>) -> Result<(Option<(i64, i64)>, Node), String> {
    let (repaired, stores) = repaired(disk, transactions)?;
    let awaited = crate::final_blocks::awaited(&stores, &disk.root).map_err(|e| e.to_string())?;
    Ok((repaired, disk.begins_awaiting(awaited)?))
}

/// The order of the rows in an undo record is no matter, and not the same each time.
fn with_its_rows_in_order(record: &[u8]) -> Vec<u8> {
    let mut record = tron_chainbase::BlockUndoRecord::decode(record).unwrap();
    record.entries.sort_by(|a, b| (a.store as u8, &a.key).cmp(&(b.store as u8, &b.key)));
    record.encode()
}

fn differing(left: &[(&'static str, Rows)], right: &[(&'static str, Rows)]) -> Vec<&'static str> {
    left.iter().zip(right).filter(|(left, right)| left != right).map(|(left, _)| left.0).collect()
}

/// A block as a peer sends it.
struct Sent {
    id: BlockId,
    block: Block,
    bytes: Vec<u8>,
}

fn field(number: u8, content: &[u8]) -> Vec<u8> {
    let mut bytes = vec![number << 3 | 2];
    prost::encoding::encode_varint(content.len() as u64, &mut bytes);
    bytes.extend_from_slice(content);
    bytes
}

/// ALICE sends bob `amount`. The signed part has a field nobody knows, as some wallets make them: written
/// anew it would be another transaction, and not signed.
fn transfer(amount: i64) -> Vec<u8> {
    use tron_proto::transaction::{contract::ContractType, Contract, Raw};
    let transfer = tron_proto::TransferContract { owner_address: ALICE.to_vec(), to_address: bob().to_vec(), amount };
    let contract = Contract {
        r#type: ContractType::TransferContract as i32,
        parameter: Some(prost_types::Any {
            type_url: "type.googleapis.com/protocol.TransferContract".into(),
            value: transfer.encode_to_vec(),
        }),
        ..Default::default()
    };
    let raw = Raw { contract: vec![contract], expiration: SLOT_0 + 3_600_000, ..Default::default() };
    let mut raw = raw.encode_to_vec();
    raw.extend_from_slice(&[0xa0, 0x01, 0x03]);
    let id = tron_crypto::hash::sha256(&raw);
    let signature = tron_crypto::signature::RecoverableSignature::sign_prehash(&ALICE_PRIV, &id).unwrap().to_bytes();
    [field(1, &raw), field(2, &signature)].concat()
}

/// ALICE's block upon `parent` with a transfer of each of `amounts`.
fn sent(parent: &BlockId, later: i64, amounts: &[i64]) -> Sent {
    let mut block = signed_by(&ALICE, &ALICE_PRIV, parent.num() as i64 + 1, *parent.as_bytes());
    let transactions: Vec<u8> = amounts.iter().flat_map(|amount| field(1, &transfer(*amount))).collect();
    block.transactions = Block::decode(&transactions[..]).unwrap().transactions;
    let raw = block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap();
    raw.timestamp += later;
    raw.tx_trie_root = tron_types::tx_trie_root_from_block_bytes(&transactions).unwrap_or_default().to_vec();
    sign_block(&mut block, &ALICE_PRIV).unwrap();
    let header = field(2, &block.block_header.as_ref().unwrap().encode_to_vec());
    Sent { id: block_id_from_block(&block).unwrap(), bytes: [transactions, header].concat(), block }
}

fn offer(node: &mut Node, sent: &Sent) -> AcceptOutcome {
    node.driver.pending_raw_block = Some(Bytes::from(sent.bytes.clone()));
    node.driver.accept_block(&sent.block, None)
}

/// What a node has and tells of its chain.
#[derive(PartialEq)]
struct Told {
    rows: Vec<(&'static str, Rows)>,
    history: Vec<tron_index::AtHeight>,
    /// The blocks of the log that were not taken back.
    log: Vec<(i64, Vec<u8>)>,
}

fn told(place: &mut Place, node: Node) -> Told {
    use tron_grpc::firehose_proto::{entry::Event, Entry};
    let mut log = Vec::new();
    for (_, bytes) in node.log.tail_handle().reader().read_from(1, 10_000).unwrap() {
        match Entry::decode(&bytes[..]).unwrap().event {
            Some(Event::Apply(block)) => log.push((block.height, block.block_id)),
            Some(Event::Unwind(to)) => log.retain(|(height, _)| *height <= to.to_height),
            None => panic!("an entry of nothing"),
        }
    }
    let history = node.history(place.disk.head());
    drop(node);
    Told { rows: place.rows_of_chain(), history, log }
}

struct Branches {
    common: Vec<Block>,
    old: Vec<Sent>,
    new: Vec<Sent>,
}

impl Branches {
    /// The new branch has a transfer that the old one has too, at another height. With `good` false its last
    /// block cannot be applied.
    fn new(old: usize, new: usize, good: bool) -> Self {
        Self::upon("aba", old, new, good)
    }

    /// Upon a block for each letter of `common`.
    fn upon(common: &str, old: usize, new: usize, good: bool) -> Self {
        let common = blocks_of(common, 0, [0; 32], 0);
        let parts_at = block_id_from_block(common.last().unwrap()).unwrap();
        let branch = |later: i64, amounts: Vec<Vec<i64>>| -> Vec<Sent> {
            let mut parent = parts_at;
            let mut blocks = Vec::new();
            for amounts in amounts {
                let block = sent(&parent, later, &amounts);
                parent = block.id;
                blocks.push(block);
            }
            blocks
        };
        let mut of_old = vec![Vec::new(); old];
        of_old[..2].clone_from_slice(&[vec![1], vec![2]]);
        let mut of_new = vec![Vec::new(); new];
        of_new[..2].clone_from_slice(&[vec![3], vec![1]]);
        of_new[new - 1] = vec![if good { 4 } else { 1_000_000_000_000 }];
        Self { old: branch(0, of_old), new: branch(1000, of_new), common }
    }

    fn parts_at(&self) -> BlockId {
        block_id_from_block(self.common.last().unwrap()).unwrap()
    }
    fn last_of_old(&self) -> BlockId {
        self.old.last().unwrap().id
    }
    fn last_of_new(&self) -> BlockId {
        self.new.last().unwrap().id
    }

    /// A node with the old branch.
    fn on_the_old_one(&self) -> Place {
        let place = Place::new();
        let mut node = place.disk.start();
        node.takes(&self.common);
        for block in &self.old {
            let outcome = offer(&mut node, block);
            assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
        }
        drop(node);
        place
    }

    /// The other branch comes, and with its last block the change.
    fn change(&self, place: &mut Place, power: &Arc<Power>) -> Option<AcceptOutcome> {
        place.process(power, |disk| {
            let mut node = disk.start();
            power.counts();
            self.new.iter().map(|block| offer(&mut node, block)).last().unwrap()
        })
    }

    /// The change is cut when `last` is the last block of the state.
    fn cut_at(&self, old: &mut Place, last: BlockId) -> Place {
        let place = self.cut_in_the_commit(old, last);
        // What of the commit was not written yet.
        drop(place.disk.opens());
        assert_eq!(place.head()(), last);
        place
    }

    /// As [`Self::cut_at`], and nothing has been done since: the rest of the commit is in a checkpoint.
    fn cut_in_the_commit(&self, old: &mut Place, last: BlockId) -> Place {
        let mut place = old.copy();
        let head = place.head();
        let ended = self.change(&mut place, &Power::new(Way::Stops, move |_| head() == last));
        assert!(ended.is_none() && place.has_a_note(), "{ended:?}");
        place
    }

    /// A start, the new branch, and `next` upon what the chain is then.
    fn goes_on(&self, place: &mut Place, next: &Sent) -> Result<Told, String> {
        let mut node = place.disk.begins()?;
        self.new.iter().for_each(|block| drop(offer(&mut node, block)));
        let outcome = offer(&mut node, next);
        match outcome {
            AcceptOutcome::Accepted(_) if !place.has_a_note() => Ok(told(place, node)),
            outcome => Err(format!("the next block: {outcome:?}, a note is there: {}", place.has_a_note())),
        }
    }
}

/// The process ends after any write of a change, whether the other branch is good or its last block is
/// refused and there was a way back. The next start stands on the old branch, as if the other had never
/// come, or on the new one if all of it was applied and the note was gone. Then the other branch comes
/// again: state, names, results, history and log are those of a node that was not stopped.
#[test]
fn a_change_cut_anywhere_ends_on_a_whole_branch() {
    let mut wrong = Vec::new();
    for good in [true, false] {
        let branches = Branches::new(2, 3, good);
        let mut before = branches.on_the_old_one();
        let mut old = before.copy();
        drop(old.disk.start());
        let old = old.rows_of_chain();
        let mut new = before.copy();
        let outcome = branches.change(&mut new, &Power::stays()).unwrap();
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)) == good && !new.has_a_note(), "{outcome:?}");
        drop(new.disk.start());
        let next = sent(&if good { branches.last_of_new() } else { branches.last_of_old() }, 2000, &[5]);
        let expected = branches.goes_on(&mut new.copy(), &next).unwrap();
        let new = new.rows_of_chain();
        assert_eq!(differing(&new, &old).is_empty(), !good);

        let (mut between, mut whole_with_a_note) = (0, 0);
        for number in 1.. {
            let mut place = before.copy();
            let ended = branches.change(&mut place, &Power::new(Way::Stops, move |written| written == number));
            if let Some(outcome) = ended {
                assert!(number > 40, "only {number} writes: {outcome:?}");
                break;
            }
            let (head, note) = (place.head()(), place.has_a_note());
            let whole = head == branches.last_of_new();
            between += usize::from(note && !whole && head != branches.last_of_old());
            whole_with_a_note += usize::from(note && whole);
            let case = format!("good {good}, cut after write {number} at block {}, a note {note}", head.num());
            if let Err(why) = place.disk.begins() {
                wrong.push(format!("{case}: {why}"));
                continue;
            }
            let differ = differing(&place.rows_of_chain(), if whole && !note { &new } else { &old });
            if !differ.is_empty() || place.has_a_note() {
                wrong.push(format!("{case}: other {differ:?}, the note is left: {}", place.has_a_note()));
                continue;
            }
            match branches.goes_on(&mut place, &next) {
                Err(why) => wrong.push(format!("{case}: {why}")),
                Ok(told) if told != expected => {
                    let (history, log) = (told.history == expected.history, told.log == expected.log);
                    let differ = differing(&told.rows, &expected.rows);
                    wrong.push(format!("{case}, the end: other {differ:?}, the same history {history}, log {log}"));
                }
                Ok(_) => {}
            }
        }
        assert!(between > 0 && (whole_with_a_note > 0) == good, "{between} between the branches, {whole_with_a_note} at the end");
    }
    assert!(wrong.is_empty(), "{} are wrong: {wrong:#?}", wrong.len());
}

/// The old branch has blocks 4 and 5 of one witness, the new one blocks 4 to 6 of both. After its block 5 block 4 is final,
/// and with its block 6 the schedule changes, by which block 1 alone would be reckoned.
fn a_final_block_in_the_middle() -> (Branches, Place) {
    let as_sent = |block: &Block| Sent { id: block_id_from_block(block).unwrap(), bytes: block.encode_to_vec(), block: block.clone() };
    let common = blocks_of("aba", 0, [0; 32], 0);
    let parts_at = *block_id_from_block(&common[2]).unwrap().as_bytes();
    let branch = |witnesses: &str, later: i64| -> Vec<Sent> { blocks_of(witnesses, 3, parts_at, later).iter().map(as_sent).collect() };
    let branches = Branches { old: branch("aa", 0), new: branch("aba", 1000), common };
    let place = branches.on_the_old_one();
    an_old_witness(&place.disk.state, 1);
    assert_eq!(final_num_of(&place.disk.state), Some(2));
    (branches, place)
}

/// The schedule of `place` changes with block 6. A copy of a place does not have that.
fn turned(mut place: Place) -> Place {
    let schedule = Turned::over(&place.disk.state.dyn_props, 6, bob());
    for (key, value) in place.disk.state.witness_schedule.as_ref().unwrap().scan_all().unwrap() {
        schedule.put(&key, &value).unwrap();
    }
    place.disk.state.witness_schedule = Some(schedule);
    place
}

/// A block in the middle of the new branch has made a block of that branch final, and by its last one a lower height is
/// reckoned. The process ends after any write of the change. If the height was not written, the next start stands on
/// the old branch; if it was and the note is still there, on the new one, and block 4 stays final. The start after
/// that finds the same.
#[test]
fn a_final_height_within_a_branch_outlives_a_cut_anywhere() {
    let (branches, mut before) = a_final_block_in_the_middle();
    let mut old = before.copy();
    drop(old.disk.start());
    let old = old.rows_of_chain();
    let mut new = turned(before.copy());
    let outcome = branches.change(&mut new, &Power::stays()).unwrap();
    assert!(matches!(outcome, AcceptOutcome::Accepted(_)) && !new.has_a_note(), "{outcome:?}");
    assert_eq!(final_num_of(&new.disk.state), Some(4));
    drop(new.disk.start());
    assert_eq!((new.head()(), final_num_of(&new.disk.state)), (branches.last_of_new(), Some(4)));
    let new = new.rows_of_chain();

    let (mut before_the_height, mut between) = (0, 0);
    let mut wrong = Vec::new();
    for number in 1.. {
        let mut place = turned(before.copy());
        let ended = branches.change(&mut place, &Power::new(Way::Stops, move |written| written == number));
        let (head, note, height) = (place.head()(), place.has_a_note(), final_num_of(&place.disk.state));
        let whole = head == branches.last_of_new();
        before_the_height += usize::from(note && whole && height == Some(2));
        between += usize::from(note && whole && height == Some(4));
        let case = format!("cut after write {number} at block {}, a note {note}, final {height:?}", head.num());
        let stays = whole && height == Some(4);
        for time in ["first", "second"] {
            let begun = place.disk.begins().map(drop);
            let differ = differing(&place.rows_of_chain(), if stays { &new } else { &old });
            if begun.is_err() || !differ.is_empty() || place.has_a_note() {
                wrong.push(format!("{case}, the {time} start: {begun:?}, other {differ:?}, a note {}", place.has_a_note()));
            }
        }
        if ended.is_some() {
            assert!(number > 20 && stays && !note, "{case}");
            break;
        }
    }
    assert!(wrong.is_empty(), "{} are wrong: {wrong:#?}", wrong.len());
    assert!(before_the_height > 0 && between > 0, "{before_the_height} before the height, {between} before the end of the note");
}

/// The change of `before` cut between the write of the final height, 4, and the end of the note.
fn cut_before_the_note_goes(branches: &Branches, before: &mut Place) -> Place {
    for number in 1.. {
        let mut place = turned(before.copy());
        let ended = branches.change(&mut place, &Power::new(Way::Stops, move |written| written == number));
        if place.has_a_note() && place.head()() == branches.last_of_new() && final_num_of(&place.disk.state) == Some(4) {
            return place;
        }
        assert!(ended.is_none(), "it is never so");
    }
    unreachable!()
}

/// Block 4 of the new branch is final and the note of the change is still there when the power goes, and with it the name
/// or the body of blocks of that branch. The start takes back what is above the gap and stays on that branch: no other
/// block 4 comes, neither by the way back nor from a peer. If block 4 itself is lost it is awaited. The start may be cut
/// after any of its writes too. Then the network brings the rest.
#[test]
fn a_final_block_of_a_cut_change_is_never_replaced() {
    let (branches, mut before) = a_final_block_in_the_middle();
    let new = &branches.new;
    let id_at = |height: i64| if height == 3 { branches.parts_at() } else { new[height as usize - 4].id };
    let mut wrong = Vec::new();
    let mut cut = cut_before_the_note_goes(&branches, &mut before);
    let mut cases = 0;
    for (lost, to) in [(&[6][..], 5), (&[5], 4), (&[5, 6], 4), (&[4], 3), (&[4, 5, 6], 3)] {
        for name in [true, false] {
            for number in 0.. {
                let mut place = turned(cut.copy());
                for height in lost {
                    match name {
                        true => place.disk.state.block_index.as_ref().unwrap().delete(&i64::to_be_bytes(*height)).unwrap(),
                        false => place.disk.blocks.delete(id_at(*height).as_bytes()).unwrap(),
                    }
                }
                let case = format!("lost {lost:?}, the names {name}, the start is cut after write {number}");
                let mut whole = number == 0;
                if number > 0 {
                    let power = Power::new(Way::Stops, move |written| written == number);
                    power.counts();
                    let ended = place.process(&power, |disk| started(disk, &mem()).map(drop));
                    whole = ended.is_some();
                    if !matches!(ended, None | Some(Ok(()))) {
                        wrong.push(format!("{case}: {ended:?}"));
                        break;
                    }
                }
                for time in ["first", "second"] {
                    let told = place.starts();
                    let stands = (place.head()(), final_num_of(&place.disk.state), place.has_a_note());
                    let names = (4..=6).all(|height| place.name_at(height) == (height <= to).then(|| id_at(height)));
                    let awaits = place.disk.root.join(crate::final_blocks::FILE).exists();
                    let right = if number == 0 && time == "first" { told == Ok(Some((6, to))) } else { told.is_ok() };
                    if !right || stands != (id_at(to), Some(4), false) || !names || awaits != (to < 4) {
                        wrong.push(format!("{case}, the {time} start: {told:?}, {stands:?}, names {names}, awaits {awaits}"));
                    }
                }
                let (_, mut node) = started(&place.disk, &place.transactions).unwrap();
                branches.old.iter().for_each(|block| drop(offer(&mut node, block)));
                if place.head()() != id_at(to) {
                    wrong.push(format!("{case}: the old branch comes, and the last block is {:?}", place.head()()));
                }
                new.iter().for_each(|block| drop(offer(&mut node, block)));
                drop(node);
                let again = place.starts();
                let names = (4..=6).all(|height| place.name_at(height) == Some(id_at(height)));
                let awaits = place.disk.root.join(crate::final_blocks::FILE).exists();
                if again != Ok(None) || !names || awaits || final_num_of(&place.disk.state) != Some(4) {
                    wrong.push(format!("{case}, the end: {again:?}, names {names}, awaits {awaits}"));
                }
                cases += 1;
                if whole && number > 0 {
                    assert!(number > 5, "{case}: so few writes");
                    break;
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} of {cases} are wrong: {:#?}", wrong.len(), &wrong[..wrong.len().min(20)]);
}

/// Block 4 is final and has to be taken back, and the undo record of block 5 says that another block was there. One thing
/// that is left names the right one, or shows that the other one stood elsewhere: every start is refused with all as it
/// was, whether a change of branch was cut or not. With the right record the start ends, and only the right block 4 is
/// awaited and taken.
#[test]
fn a_final_block_is_not_written_down_against_what_else_names_it() {
    let (branches, mut before) = a_final_block_in_the_middle();
    let (old, new) = (&branches.old, &branches.new);
    let right = new[0].id;
    let mut cut = cut_before_the_note_goes(&branches, &mut before);
    // Upon another block 3.
    let elsewhere = BlockId::from_raw([&3i64.to_be_bytes()[..], &[9; 24]].concat().try_into().unwrap());
    let other = sent(&elsewhere, 3000, &[]);
    let hex = |id: &BlockId| hex::encode(id.as_bytes());
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum There {
        /// The block itself is lost, its name and block 5 are there.
        NameAndBlockAbove,
        /// Its name is lost.
        BlockAbove,
        Name,
        /// The branch that was changed to ended with it.
        EndInTheNote,
        /// An earlier repair has written it down.
        File,
        /// The bytes of the other block 4, which name its parent.
        HeaderOfTheOther,
    }
    for (what, a_note) in [
        (There::NameAndBlockAbove, true),
        (There::NameAndBlockAbove, false),
        (There::BlockAbove, true),
        (There::BlockAbove, false),
        (There::Name, true),
        (There::Name, false),
        (There::EndInTheNote, true),
        (There::File, true),
        (There::File, false),
        (There::HeaderOfTheOther, true),
        (There::HeaderOfTheOther, false),
    ] {
        let case = format!("{what:?}, a note {a_note}");
        let mut place = turned(cut.copy());
        let root = place.disk.root.clone();
        crate::runtime::recover_own_checkpoints(&opened(&place.disk, &place.transactions), &tron_chainbase::CheckPointV2::new(&root)).unwrap();
        match a_note {
            true if what == There::EndInTheNote => {
                let mut left = crate::cut_change::left(&root).unwrap().unwrap();
                left.to = Some(right);
                crate::cut_change::write(&root, &left).unwrap();
            }
            true => {}
            false => crate::cut_change::end(&root).unwrap(),
        }
        if what != There::BlockAbove {
            place.disk.blocks.delete(right.as_bytes()).unwrap();
        }
        if !matches!(what, There::NameAndBlockAbove | There::Name) {
            place.disk.state.block_index.as_ref().unwrap().delete(&4i64.to_be_bytes()).unwrap();
        }
        if !matches!(what, There::NameAndBlockAbove | There::BlockAbove) {
            place.disk.blocks.delete(new[1].id.as_bytes()).unwrap();
        }
        let file = root.join(crate::final_blocks::FILE);
        if what == There::File {
            std::fs::write(&file, format!(r#"{{"format":1,"blocks":{{"4":"{}"}}}}"#, hex(&right))).unwrap();
        }
        if what == There::HeaderOfTheOther {
            place.disk.blocks.put(other.id.as_bytes(), &other.bytes).unwrap();
        }
        let says_of_block_4 = |place: &Place, id: &BlockId| {
            let undo = tron_chainbase::BlockUndoStore::new(place.disk.undo.clone());
            let mut record = undo.get(5).unwrap().unwrap();
            let key = tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH;
            let mut named = record.entries.iter_mut().filter(|entry| entry.store == tron_chainbase::UndoStoreId::DynProps && entry.key == key);
            named.next().unwrap().before = Some(id.as_bytes().to_vec());
            assert!(named.next().is_none());
            undo.put(5, &record).unwrap();
        };
        says_of_block_4(&place, &other.id);
        let all = |place: &mut Place| (place.rows(), std::fs::read(place.note()).ok(), std::fs::read(&file).ok());
        let spoilt = all(&mut place);
        let both = if what == There::HeaderOfTheOther { [branches.parts_at(), elsewhere] } else { [right, other.id] };
        for time in ["first", "second"] {
            let told = place.starts();
            let height = both[0].num();
            let refused = |why: &String| why.contains(&format!("block {height} ")) && both.iter().all(|id| why.contains(&hex(id)));
            assert!(told.as_ref().is_err_and(refused), "{case}, the {time} start: {told:?}");
            assert!(all(&mut place) == spoilt, "{case}, the {time} start: something was changed");
        }

        says_of_block_4(&place, &right);
        for told in [Some((6, 3)), None] {
            assert_eq!(place.starts(), Ok(told), "{case}");
            assert_eq!((place.head()(), place.has_a_note()), (branches.parts_at(), false), "{case}");
            let awaited = crate::final_blocks::awaited(&opened(&place.disk, &place.transactions), &root).unwrap();
            assert_eq!(awaited, crate::final_blocks::FinalBlocks::from([(4, right)]), "{case}");
        }
        let (_, mut node) = started(&place.disk, &place.transactions).unwrap();
        old.iter().for_each(|block| drop(offer(&mut node, block)));
        assert_eq!(place.head()(), branches.parts_at(), "{case}");
        new.iter().for_each(|block| drop(offer(&mut node, block)));
        drop(node);
        assert_eq!((place.starts(), place.head()(), place.name_at(4)), (Ok(None), branches.last_of_new(), Some(right)), "{case}");
        assert!(!file.exists(), "{case}");
    }
}

/// Above the final block nothing is written down, and the network brings the right blocks. A name of another branch that is
/// left there, as an earlier version could leave it, holds up no repair.
#[test]
fn a_wrong_name_above_the_final_block_holds_up_no_repair() {
    let (branches, mut before) = a_final_block_in_the_middle();
    let mut cut = cut_before_the_note_goes(&branches, &mut before);
    for a_note in [true, false] {
        let place = turned(cut.copy());
        if !a_note {
            crate::cut_change::end(&place.disk.root).unwrap();
        }
        place.disk.blocks.delete(branches.new[0].id.as_bytes()).unwrap();
        BlockIndexStore::new(place.disk.state.block_index.clone().unwrap()).put(&branches.old[1].id).unwrap();
        assert_eq!(place.starts(), Ok(Some((6, 3))), "a note {a_note}");
        let awaited = crate::final_blocks::awaited(&opened(&place.disk, &place.transactions), &place.disk.root).unwrap();
        assert_eq!(awaited, crate::final_blocks::FinalBlocks::from([(4, branches.new[0].id)]), "a note {a_note}");
        let (_, mut node) = started(&place.disk, &place.transactions).unwrap();
        branches.new.iter().for_each(|block| drop(offer(&mut node, block)));
        assert_eq!(place.head()(), branches.last_of_new(), "a note {a_note}");
    }
}

/// A final height above the common block, and a state that does not go with it, which no change leaves: below the final
/// block, which nobody has kept, on the branch that was being left, or upon a chain that cannot be proven. Every start is
/// refused with all as it was, also before a repair. With the state on the other branch, not below the final block, it
/// stays there.
#[test]
fn a_final_height_above_the_common_block_never_leads_back() {
    let (branches, mut before) = a_final_block_in_the_middle();
    let (old, new) = (&branches.old, &branches.new);
    for block in &new[..2] {
        let place = branches.cut_at(&mut before, block.id);
        DynamicPropertiesStore::new(place.disk.state.dyn_props.clone()).save_latest_solidified_block_num(4);
        for _ in 0..2 {
            assert_eq!(place.starts(), Ok(None));
            assert_eq!((place.head()(), place.has_a_note(), place.name_at(4)), (block.id, false, Some(new[0].id)));
        }
    }
    type Spoil = fn(&Place);
    let nothing: Spoil = |_| {};
    let no_name: Spoil = |place| place.disk.state.block_index.as_ref().unwrap().delete(&4i64.to_be_bytes()).unwrap();
    for (what, last, height, spoil, says) in [
        ("below the final block", new[0].id, 5, nothing, "block 5 was final"),
        ("at the common block", branches.parts_at(), 4, nothing, "block 4 was final"),
        ("on the branch that is left", old[0].id, 4, nothing, "on the branch that was being left"),
        ("on the branch that is left, with a repair", old[0].id, 4, no_name, "on the branch that was being left"),
    ] {
        let mut place = branches.cut_at(&mut before, last);
        DynamicPropertiesStore::new(place.disk.state.dyn_props.clone()).save_latest_solidified_block_num(height);
        spoil(&place);
        let all = |place: &mut Place| (place.rows(), std::fs::read(place.note()).ok());
        let spoilt = all(&mut place);
        for time in ["first", "second"] {
            let told = place.starts();
            assert!(told.as_ref().is_err_and(|why| why.contains(says)), "{what}, the {time} start: {told:?}");
            assert!(all(&mut place) == spoilt, "{what}, the {time} start: something was changed");
            assert!(!place.disk.root.join(crate::final_blocks::FILE).exists(), "{what}, the {time} start");
        }
        // Without the look at the blocks that are awaited, which comes before.
        if what != "on the branch that is left, with a repair" {
            assert!(place.ends_the_change().is_err() && all(&mut place) == spoilt, "{what}");
        }
    }
    // The line down to the common block is not whole: no repair sees that, for block 5 has its name and its bytes.
    let mut place = branches.cut_at(&mut before, new[1].id);
    DynamicPropertiesStore::new(place.disk.state.dyn_props.clone()).save_latest_solidified_block_num(4);
    place.disk.blocks.put(new[0].id.as_bytes(), &old[0].bytes).unwrap();
    let spoilt = (place.rows(), std::fs::read(place.note()).unwrap());
    for _ in 0..2 {
        let told = place.starts();
        assert!(told.as_ref().is_err_and(|why| why.contains("another block")), "{told:?}");
        assert!((place.rows(), std::fs::read(place.note()).unwrap()) == spoilt);
    }
}

/// The height that was final before a change is not on the disk when the change is cut. It is not reckoned on the way
/// back, by a state in the middle, but by the branch the start has gone back to, before its next block: with that one
/// the schedule changes, and a lower one would be reckoned.
#[test]
fn a_height_owed_at_a_cut_is_reckoned_by_the_branch_gone_back_to() {
    let (branches, mut before) = a_final_block_in_the_middle();
    for last in [branches.parts_at(), branches.old[0].id, branches.new[0].id] {
        let place = turned(branches.cut_at(&mut before, last));
        DynamicPropertiesStore::new(place.disk.state.dyn_props.clone()).save_latest_solidified_block_num(1);
        place.ends_the_change().unwrap();
        assert_eq!((place.head()(), final_num_of(&place.disk.state)), (branches.last_of_old(), Some(1)));
        let mut node = place.disk.opens();
        let outcome = offer(&mut node, &sent(&branches.last_of_old(), 2000, &[5]));
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
        assert_eq!((place.head()().num(), final_num_of(&place.disk.state)), (6, Some(2)));
    }
}

/// The final height of the new branch cannot be written, once, or the schedule cannot be read after a block in its middle.
/// The chain goes back to the old branch, nobody hears of the new one, and nothing stays owed. The branch is tried
/// again after the pause, and is told of block by block, each with what was final after it.
#[test]
fn a_branch_whose_final_height_is_not_written_is_tried_again() {
    use tron_eventer::listeners::{ChannelListener, TriggerMessage};
    for unread in [false, true] {
        let (branches, mut place) = a_final_block_in_the_middle();
        let fails = Arc::new(AtomicUsize::new(0));
        let left = fails.clone();
        place.disk.state.dyn_props = Asking::new(place.disk.state.dyn_props.clone(), move |asks| match asks {
            Asks::Write([WriteOp::Put(key, _)])
                if key == tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM
                    && left.fetch_update(SeqCst, SeqCst, |left| left.checked_sub(1)).is_ok() =>
            {
                Err(a_full_disk())
            }
            _ => Ok(()),
        });
        let schedule = Turned::over(&place.disk.state.dyn_props, 6, bob());
        for (key, value) in place.disk.state.witness_schedule.as_ref().unwrap().scan_all().unwrap() {
            schedule.put(&key, &value).unwrap();
        }
        place.disk.state.witness_schedule = Some(schedule.clone());
        let (listener, mut told) = ChannelListener::pair(64);
        let mut node = place.disk.start();
        node.driver = node.driver.with_event_bus(EventBus::builder().add(listener).build());
        branches.new[..2].iter().for_each(|block| drop(offer(&mut node, block)));
        node.told();
        let final_num = || final_num_of(&place.disk.state);
        match unread {
            // With block 5 of the old branch as the last one it is read too, to judge the new one.
            true => {
                schedule.unread_at.store(4, SeqCst);
                schedule.unread.store(1, SeqCst);
            }
            false => fails.store(1, SeqCst),
        }
        let outcome = offer(&mut node, &branches.new[2]);
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "unread {unread}: {outcome:?}");
        assert_eq!((fails.load(SeqCst) + schedule.unread.load(SeqCst), place.head()(), final_num()), (0, branches.last_of_old(), Some(2)), "unread {unread}");
        assert!(!place.has_a_note() && !node.driver.halt.is_set() && !node.driver.halt.final_owed.any(), "unread {unread}");
        assert!(node.told().is_empty() && told.try_recv().is_err(), "unread {unread}: somebody was told");

        node.driver.halt.end_pause(Duration::ZERO);
        node.driver.refeed_alone();
        assert_eq!((place.head()(), final_num()), (branches.last_of_new(), Some(4)), "unread {unread}");
        assert_eq!(node.told(), [4, 5, 6], "unread {unread}");
        let mut heard = Vec::new();
        while let Ok(message) = told.try_recv() {
            if let TriggerMessage::SolidifiedBlock(event) = message {
                heard.push(event.latest_solidified_block_number);
            }
        }
        assert_eq!(heard, [4], "unread {unread}");
    }
}

/// The start that goes back is cut after any of its writes itself, or no store takes one from there on. The
/// note stays until the old branch stands whole, with no name or result above its last block, and the next
/// start ends it. The mark that all transactions of the last day are known may be lost, each time too: the
/// blocks of the old branch have some.
#[test]
fn a_start_that_goes_back_may_be_cut_anywhere() {
    let branches = Branches::new(2, 3, true);
    let mut before = branches.on_the_old_one();
    let mut old = before.copy();
    drop(old.disk.start());
    let old = old.rows_of_chain();
    let mut wrong = Vec::new();
    for (last, mark_is_lost, way) in [
        (branches.new[0].id, false, Way::Stops),
        (branches.new[0].id, false, Way::CannotWrite),
        (branches.last_of_new(), false, Way::Stops),
        (branches.parts_at(), true, Way::Stops),
        (branches.parts_at(), true, Way::CannotWrite),
    ] {
        let mut cut = branches.cut_at(&mut before, last);
        for number in 1.. {
            let case = format!("at block {}, the mark is lost: {mark_is_lost}, {way:?} after write {number}", last.num());
            let mut place = cut.copy();
            if mark_is_lost {
                place.lose_the_mark_of_the_transactions();
            }
            let power = Power::new(way, move |written| written == number);
            let ended = place.process(&power, |disk| {
                let mut node = disk.opens();
                power.counts();
                node.driver.end_cut_change()
            });
            let whole = differing(&place.rows_of_chain(), &old).is_empty();
            if !place.has_a_note() && !whole || matches!(ended, Some(Ok(()))) && place.has_a_note() {
                wrong.push(format!("{case}: {ended:?}, a note {}, whole {whole}", place.has_a_note()));
            }
            if mark_is_lost {
                place.lose_the_mark_of_the_transactions();
            }
            for time in ["first", "second"] {
                let ended = place.disk.begins().map(drop);
                let differ = differing(&place.rows_of_chain(), &old);
                if ended.is_err() || !differ.is_empty() || place.has_a_note() {
                    wrong.push(format!("{case}, the {time} start: {ended:?}, other {differ:?}"));
                }
            }
            if !power.is_gone() {
                assert!(matches!(ended, Some(Ok(()))), "{case}: {ended:?}");
                assert!(number > 10, "{case}: so few writes");
                break;
            }
        }
    }
    assert!(wrong.is_empty(), "{} are wrong: {wrong:#?}", wrong.len());
}

/// A power loss cut a change of branch and lost a block or a name too. The start repairs the state first, and
/// that takes names and blocks away. It leaves those of the branch the node was leaving, to which the same start
/// goes back: its two blocks have transactions, so it is known at both which ones the chain has. The first case
/// is the one that failed: the branches part at block 2, block 4 is taken back, and of block 3 only the name is
/// gone. After a second start and with the other branch again, all is as on a node that did not stop.
#[test]
fn a_repair_leaves_what_the_way_back_to_the_branch_needs() {
    let branches = Branches::upon("ab", 2, 3, true);
    let (old, new) = (&branches.old, &branches.new);
    assert_eq!((branches.parts_at().num(), old[1].id.num()), (2, 4));
    let mut before = branches.on_the_old_one();
    let next = sent(&branches.last_of_new(), 2000, &[5]);
    let expected = branches.goes_on(&mut before.copy(), &next).unwrap();
    let mut whole = before.copy();
    drop(whole.disk.start());
    // The results of the lost chain stay above the last block. Nobody sees them there, and they are written
    // over before a block of that height is the last one, which the end of each case shows.
    let up_to_the_last = |place: &mut Place| {
        let last = place.disk.head();
        let mut rows = place.rows_of_chain();
        let results = rows.iter_mut().find(|(name, _)| *name == "results").unwrap();
        results.1.retain(|(key, _)| i64::from_be_bytes(key[..8].try_into().unwrap()) <= last);
        rows
    };
    let whole = up_to_the_last(&mut whole);
    let mut wrong = Vec::new();
    for (what, last, lost_name, lost_block, to) in [
        ("back on the first old block, its name is lost", old[0].id, Some(3), None, 2),
        ("on the first new block, it is lost", new[0].id, None, Some(new[0].id), 2),
        ("on the first new block, its name is lost", new[0].id, Some(3), None, 2),
        ("on the last new block, the first one is lost", new[2].id, None, Some(new[0].id), 2),
        ("on the last new block, the name of the second one is lost", new[2].id, Some(4), None, 3),
    ] {
        let mut place = branches.cut_in_the_commit(&mut before, last);
        let names = BlockIndexStore::new(place.disk.state.block_index.clone().unwrap());
        if last == old[0].id {
            // The name of a block that is taken back may still be there.
            names.put(&old[1].id).unwrap();
            assert!(tron_chainbase::BlockUndoStore::new(place.disk.undo.clone()).get(3).unwrap().is_some());
        }
        if let Some(height) = lost_name {
            names.delete(height).unwrap();
        }
        if let Some(id) = lost_block {
            place.disk.blocks.delete(id.as_bytes()).unwrap();
        }
        let had_names: Vec<BlockId> = (to + 1..=5).filter_map(|height| names.get(height).ok()).collect();
        let stored = |id: &BlockId| place.disk.blocks.get(id.as_bytes()).unwrap().is_some();
        assert!(old.iter().all(|block| stored(&block.id)), "{what}");

        // The repair alone: no block above has a name, those of the other branch that had one are gone, and
        // the note is there. Without a name a block of a side branch is stored in any node.
        let repaired = place.repaired();
        if repaired != Ok(Some((last.num() as i64, to))) {
            wrong.push(format!("{what}: {repaired:?}"));
            continue;
        }
        let named = (to + 1..=5).any(|height| names.get(height).is_ok());
        let left = new.iter().filter(|block| had_names.contains(&block.id)).any(|block| stored(&block.id));
        if named || left || !place.has_a_note() || !old.iter().all(|block| stored(&block.id)) {
            wrong.push(format!("{what}: names above {named}, new blocks {left}, a note {}", place.has_a_note()));
            continue;
        }
        for time in ["first", "second"] {
            let told = place.starts();
            let differ = differing(&up_to_the_last(&mut place), &whole);
            if told != Ok(None) || !differ.is_empty() || place.has_a_note() {
                wrong.push(format!("{what}, the {time} start: {told:?}, other {differ:?}, a note {}", place.has_a_note()));
            }
        }
        match branches.goes_on(&mut place, &next) {
            Err(why) => wrong.push(format!("{what}: {why}")),
            Ok(told) if told != expected => {
                let (history, log) = (told.history == expected.history, told.log == expected.log);
                wrong.push(format!("{what}, the end: other {:?}, the same history {history}, log {log}", differing(&told.rows, &expected.rows)));
            }
            Ok(_) => {}
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The block to go back to is the one the branches part at, and it is not whole. The start is refused with
/// all as it was, the note too; when the block is whole again the next one ends both.
#[test]
fn a_repair_that_is_refused_leaves_the_cut_change_as_it_was() {
    let branches = Branches::upon("ab", 2, 3, true);
    let mut before = branches.on_the_old_one();
    let mut place = branches.cut_at(&mut before, branches.old[0].id);
    BlockIndexStore::new(place.disk.state.block_index.clone().unwrap()).delete(3).unwrap();
    let key = *branches.parts_at().as_bytes();
    let whole = place.disk.blocks.get(&key).unwrap().unwrap();
    for (what, bytes) in [("cut short", &whole[..whole.len() / 2]), ("another block", &branches.old[0].bytes[..])] {
        place.disk.blocks.put(&key, bytes).unwrap();
        let spoilt = (place.rows(), std::fs::read(place.note()).unwrap());
        for time in ["first", "second"] {
            let told = place.starts();
            assert!(told.as_ref().is_err_and(|why| why.contains("block 2")), "{what}, the {time} start: {told:?}");
            assert!((place.rows(), std::fs::read(place.note()).unwrap()) == spoilt, "{what}: something was changed");
        }
    }
    place.disk.blocks.put(&key, &whole).unwrap();
    assert_eq!(place.starts(), Ok(Some((3, 2))));
    assert_eq!((place.head()(), place.has_a_note()), (branches.last_of_old(), false));
}

/// The fork tree of a node that starts has the last 256 blocks. A cut change that began deeper, in a node
/// that had not stopped since, is ended all the same.
#[test]
fn a_cut_change_of_more_blocks_than_a_start_reads_is_ended() {
    let deep = SEED_WINDOW as usize + 1;
    let branches = Branches::new(deep, deep + 1, true);
    let mut before = branches.on_the_old_one();
    let mut place = Place::new();
    let (head, last) = (place.head(), branches.new[0].id);
    let power = Power::new(Way::Stops, move |_| head() == last);
    let ended = place.process(&power, |disk| {
        let mut node = disk.start();
        node.takes(&branches.common);
        branches.old.iter().for_each(|block| drop(offer(&mut node, block)));
        power.counts();
        branches.new.iter().map(|block| offer(&mut node, block)).last()
    });
    assert!(ended.is_none() && place.has_a_note(), "{ended:?}");
    drop(place.disk.opens());
    assert_eq!(place.head()(), last);
    drop(before.disk.start());
    let old = before.rows_of_chain();
    drop(place.disk.start());
    assert_eq!((place.head()(), place.has_a_note()), (branches.last_of_old(), false));
    assert_eq!(differing(&place.rows_of_chain(), &old), [""; 0]);
}

/// The node took a whole branch, and the note is gone, but that may not be on the disk: the directory could
/// not be synced. No start goes on before that has succeeded, else the note could come back after a loss of
/// power and be taken for one of a later change.
#[test]
fn a_note_that_is_gone_is_so_on_the_disk() {
    use crate::assisted_sync::journal::faults;
    let branches = Branches::new(2, 3, true);
    let place = branches.on_the_old_one();
    let mut node = place.disk.start();
    faults::set("unlink", &place.note());
    let outcome = branches.new.iter().map(|block| offer(&mut node, block)).last().unwrap();
    assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
    drop(node);
    assert_eq!((place.head()(), place.has_a_note()), (branches.last_of_new(), false));
    faults::set("unlink", &place.note());
    assert!(place.ends_the_change().is_err(), "the directory was not synced");
    place.ends_the_change().unwrap();
    drop(place.disk.start());
    assert_eq!(place.head()(), branches.last_of_new());
}

/// All is looked at before anything is changed. If the note, the state or a stored block is not what the
/// change has left, every start is refused, and the rows and the note stay as they are.
#[test]
fn what_does_not_fit_the_change_is_refused_and_left() {
    use tron_chainbase::{dynamic_properties_keys as keys, BlockUndoStore, UndoStoreId};
    type Case = (String, &'static str, Box<dyn Fn(&Place, &Branches)>);
    fn case(what: &str, says: &'static str, spoil: impl Fn(&Place, &Branches) + 'static) -> Case {
        (what.into(), says, Box::new(spoil))
    }
    fn another(id: BlockId) -> BlockId {
        let mut bytes = *id.as_bytes();
        bytes[31] ^= 1;
        BlockId::from_raw(bytes)
    }
    /// It did not name the last block of the new branch.
    fn as_an_earlier_version_wrote_it(place: &Place) {
        let left = crate::cut_change::left(&place.disk.root).unwrap().unwrap();
        crate::cut_change::write(&place.disk.root, &crate::cut_change::Left { to: None, ..left }).unwrap();
    }
    fn put_block(place: &Place, id: BlockId, bytes: &[u8]) {
        place.disk.blocks.put(id.as_bytes(), bytes).unwrap();
    }
    fn put_name(place: &Place, id: BlockId) {
        BlockIndexStore::new(place.disk.state.block_index.clone().unwrap()).put(&id).unwrap();
    }
    fn put_last(place: &Place, id: BlockId) {
        let settings = &place.disk.state.dyn_props;
        settings.put(keys::LATEST_BLOCK_HEADER_NUMBER, &(id.num() as i64).to_be_bytes()).unwrap();
        settings.put(keys::LATEST_BLOCK_HEADER_HASH, id.as_bytes()).unwrap();
    }
    let undo = |place: &Place| BlockUndoStore::new(place.disk.undo.clone());

    // With the first block of the other branch as the last one.
    let mut above = vec![
        case("a transaction more in a block", "its transactions", |place, branches| {
            let block = &branches.old[0];
            put_block(place, block.id, &[field(1, &transfer(9)), block.bytes.clone()].concat());
        }),
        case("another block under the id", "another block", |place, branches| {
            put_block(place, branches.old[0].id, &branches.new[0].bytes);
        }),
        case("no block", "block 5 of the branch", |place, branches| {
            place.disk.blocks.delete(branches.old[1].id.as_bytes()).unwrap();
        }),
        case("a block that is not upon the one before", "another block", |place, branches| {
            put_block(place, branches.new[1].id, &branches.new[1].bytes);
            let left = Left { common: branches.parts_at(), blocks: vec![branches.old[0].id, branches.new[1].id], to: None };
            crate::cut_change::write(&place.disk.root, &left).unwrap();
        }),
        case("no undo record", "no undo record for block 4", move |place, _| undo(place).delete(4).unwrap()),
        case("a state from another block", "was not applied to", move |place, branches| {
            let mut record = undo(place).get(4).unwrap().unwrap();
            for entry in &mut record.entries {
                if entry.store == UndoStoreId::DynProps && entry.key == keys::LATEST_BLOCK_HEADER_HASH {
                    entry.before = Some(another(branches.parts_at()).as_bytes().to_vec());
                }
            }
            undo(place).put(4, &record).unwrap();
        }),
        case("another name where the branches part", "but the chain has", |place, branches| {
            put_name(place, another(branches.parts_at()));
        }),
        case("a note with another bit", "not whole", |place, _| {
            let mut bytes = std::fs::read(place.note()).unwrap();
            bytes[40] ^= 1;
            std::fs::write(place.note(), bytes).unwrap();
        }),
        case("a link that leads nowhere", FILE, |place, _| {
            std::fs::remove_file(place.note()).unwrap();
            std::os::unix::fs::symlink(place.disk.root.join("nowhere"), place.note()).unwrap();
        }),
        case("a directory", FILE, |place, _| {
            std::fs::remove_file(place.note()).unwrap();
            std::fs::create_dir(place.note()).unwrap();
        }),
    ];
    // An id and the sum have 32 bytes each: one that ends between two of them has whole ids too. The note of an
    // earlier version is shorter by the last block of the new branch.
    for (earlier, whole) in [(false, 160), (true, 128)] {
        for length in [0, 1, 32, 64, 96, 127, 128, 159].into_iter().filter(|length| *length < whole) {
            let what = format!("the first {length} bytes of the note of {whole}");
            above.push(case(&what, "not whole", move |place, _| {
                if earlier {
                    as_an_earlier_version_wrote_it(place);
                }
                let bytes = std::fs::read(place.note()).unwrap();
                assert_eq!(bytes.len(), whole);
                std::fs::write(place.note(), &bytes[..length]).unwrap();
            }));
        }
    }
    // With the last common block as the last one.
    let there = vec![
        case("another last block", "but the index has", |place, branches| {
            put_last(place, another(branches.parts_at()));
        }),
        case("another last block, with its name", "but the chain has", |place, branches| {
            put_last(place, another(branches.parts_at()));
            put_name(place, another(branches.parts_at()));
        }),
        case("a last block below", "below block 3", |place, branches| {
            put_last(place, block_id_from_block(&branches.common[1]).unwrap());
        }),
    ];

    let branches = Branches::new(2, 3, true);
    let mut before = branches.on_the_old_one();
    let mut wrong = Vec::new();
    for (last, cases) in [(branches.new[0].id, above), (branches.parts_at(), there)] {
        let mut cut = branches.cut_at(&mut before, last);
        for (what, says, spoil) in cases {
            let mut place = cut.copy();
            spoil(&place, &branches);
            let all = |place: &mut Place| (place.rows(), std::fs::read(place.note()).ok(), place.has_a_note());
            let spoilt = all(&mut place);
            for time in ["first", "second"] {
                let told = place.ends_the_change();
                let same = all(&mut place) == spoilt;
                if !told.as_ref().is_err_and(|why| why.contains(says)) || !same {
                    wrong.push(format!("{what}, the {time} start: {told:?}, all as it was: {same}"));
                }
            }
        }
        // Not spoilt it is ended, that of an earlier version too.
        let earlier = cut.copy();
        as_an_earlier_version_wrote_it(&earlier);
        for cut in [&earlier, &cut] {
            cut.ends_the_change().unwrap();
            assert_eq!((cut.head()(), cut.has_a_note()), (branches.last_of_old(), false));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

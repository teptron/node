//! Shielded transfers of Nile, with the proofs they really carry, executed over the tree of
//! notes java had before their blocks. What must be there afterwards is java's: the trees and
//! their roots come from its database, the receipts from its answers. The chain is the
//! process's, so this file is a process of its own.

use std::sync::Arc;

use tron_chainbase::{
    AccountStore, BlockUndoStore, CheckPointV2, DynamicPropertiesStore, KvBackend, MemBackend, UndoStoreId,
};
use tron_crypto::address::Address;
use tron_executor::select::{select_transactions, BlockDraft, Gate, SelectionLimits};
use tron_executor::{
    execute_block_with_config, execute_block_with_undo_and_config, ApplyPipeline, BlockExecError, ExecConfig,
    StateBackends, TxReceipt, TxResult,
};
use tron_proto::block_header::Raw as BlockHeaderRaw;
use tron_proto::transaction::Raw as TxRaw;
use tron_proto::{decode_lenient, Account, AccountType, Block, BlockHeader, ShieldedTransferContract, Transaction};

/// Nile's `zenTokenId`.
const ZEN: &str = "1000016";
const FEE: i64 = 10_000_000;
const POOL: i64 = 1_000_000_000;
/// What sender and blackhole have of the token beside what the transfer moves.
const SPARE: i64 = 7;

const TO_SHIELDED_2020: &str = include_str!("fixtures/shielded/8993694.txt");
const SHIELDED_TO_TWO: &str = include_str!("fixtures/shielded/9011224.txt");
const TO_TRANSPARENT: &str = include_str!("fixtures/shielded/42120383.txt");
const TO_SHIELDED: &str = include_str!("fixtures/shielded/42121573.txt");

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

/// One block of Nile: its transfer, and java's tree before and after it.
struct Case {
    number: i64,
    timestamp: i64,
    tx_id: Vec<u8>,
    tx: Transaction,
    transfer: ShieldedTransferContract,
    root_before: Vec<u8>,
    tree_before: Vec<u8>,
    root_after: Vec<u8>,
    tree_after: Vec<u8>,
}

impl Case {
    fn read(text: &str) -> Case {
        let all = |name: &str| -> Vec<&str> {
            text.lines().filter_map(|line| line.strip_prefix(name)?.strip_prefix(' ')).collect()
        };
        let bytes = |name: &str| hex::decode(all(name)[0]).unwrap();
        let raw = decode_lenient::<TxRaw>(&bytes("raw_data")).unwrap();
        let transfer = &raw.contract[0].parameter.as_ref().unwrap().value;
        Case {
            number: all("number")[0].parse().unwrap(),
            timestamp: all("timestamp")[0].parse().unwrap(),
            tx_id: bytes("tx_id"),
            transfer: decode_lenient::<ShieldedTransferContract>(transfer).unwrap(),
            tx: Transaction {
                raw_data: Some(raw),
                signature: all("signature").iter().map(|s| hex::decode(s).unwrap()).collect(),
                ..Default::default()
            },
            root_before: bytes("root_before"),
            tree_before: bytes("tree_before"),
            root_after: bytes("root_after"),
            tree_after: bytes("tree_after"),
        }
    }

    /// The chain as it is before the block: the sender can pay, the recipient has no account.
    fn chain(&self) -> Chain {
        let chain = Chain::new(self.timestamp - 3_000);
        let from = &self.transfer.transparent_from_address;
        if !from.is_empty() {
            chain.put(from, self.transfer.from_amount + SPARE);
        }
        for key in [&b"LAST_TREE"[..], b"CURRENT_TREE", &self.root_before] {
            chain.trees().put(key, &self.tree_before).unwrap();
        }
        chain
    }

    fn result(&self, chain: &Chain) -> TxResult {
        chain.apply(self.number, self.timestamp, vec![self.tx.clone()]).remove(0)
    }

    /// Why the block with it is refused.
    fn refusal(&self, chain: &Chain) -> String {
        let block = block(self.number, self.timestamp, vec![self.tx.clone()]);
        match execute_block_with_config(&chain.0, &block, None, &ExecConfig::unsigned()) {
            Err(BlockExecError::NotIncludable { reason, .. }) => reason,
            other => panic!("{:?}", other.map(|report| report.tx_results)),
        }
    }
}

struct Chain(StateBackends);

impl Chain {
    fn new(head_time: i64) -> Chain {
        tron_types::set_chain(tron_types::Chain::Nile);
        let state = StateBackends {
            accounts: mem(),
            witnesses: mem(),
            votes: mem(),
            delegation: mem(),
            delegated_resources: mem(),
            delegated_resource_account_index: None,
            dyn_props: mem(),
            proposals: mem(),
            name_index: mem(),
            id_index: mem(),
            asset_v1: mem(),
            asset_v2: mem(),
            contracts: mem(),
            abi: mem(),
            exchange_v1: mem(),
            exchange_v2: mem(),
            market_orders: mem(),
            market_account: mem(),
            nullifiers: mem(),
            merkle_trees: Some(mem()),
            code: None,
            storage_row: None,
            contract_state: None,
            chain: None,
            block_index: None,
            witness_schedule: None,
            reward_vi: None,
            account_asset: None,
        };
        let chain = Chain(state);
        let properties = chain.properties();
        properties.save_latest_block_header_timestamp(head_time);
        for (key, value) in [
            (&b" ALLOW_SAME_TOKEN_NAME"[..], 1),
            (b"ALLOW_SHIELDED_TRANSACTION", 1),
            (b"ALLOW_MULTI_SIGN", 1),
            (b"SHIELDED_TRANSACTION_FEE", FEE),
            (b"SHIELDED_TRANSACTION_CREATE_ACCOUNT_FEE", FEE),
            (b"TOTAL_SHIELDED_POOL_VALUE", POOL),
        ] {
            properties.put_long(key, value);
        }
        chain.put(&tron_types::blackhole_address(), SPARE);
        chain
    }

    fn properties(&self) -> DynamicPropertiesStore {
        DynamicPropertiesStore::new(self.0.dyn_props.clone())
    }
    fn trees(&self) -> &Arc<dyn KvBackend> {
        self.0.merkle_trees.as_ref().unwrap()
    }
    fn put(&self, address: &[u8], zen: i64) {
        let account = Account {
            address: address.to_vec(),
            asset_v2: [(ZEN.to_string(), zen)].into(),
            ..Default::default()
        };
        AccountStore::new(self.0.accounts.clone()).put(&at(address), &account).unwrap();
    }
    fn account(&self, address: &[u8]) -> Account {
        AccountStore::new(self.0.accounts.clone()).get(&at(address)).unwrap().unwrap()
    }
    fn zen(&self, address: &[u8]) -> i64 {
        self.account(address).asset_v2[ZEN]
    }

    fn apply(&self, number: i64, timestamp: i64, transactions: Vec<Transaction>) -> Vec<TxResult> {
        let block = block(number, timestamp, transactions);
        execute_block_with_config(&self.0, &block, None, &ExecConfig::unsigned()).unwrap().tx_results
    }
}

fn block(number: i64, timestamp: i64, transactions: Vec<Transaction>) -> Block {
    let tx_trie_root = tron_types::calc_tx_trie_root(&transactions).map_or(Vec::new(), |root| root.to_vec());
    let raw = BlockHeaderRaw {
        number,
        timestamp,
        tx_trie_root,
        witness_address: vec![0x41; 21],
        ..Default::default()
    };
    let header = BlockHeader { raw_data: Some(raw), ..Default::default() };
    Block { transactions, block_header: Some(header) }
}

fn at(address: &[u8]) -> Address {
    Address::from_raw(address.try_into().unwrap())
}

#[test]
fn a_transfer_of_nile_leaves_what_it_left_in_java() {
    for text in [TO_SHIELDED_2020, SHIELDED_TO_TWO, TO_TRANSPARENT, TO_SHIELDED] {
        let case = Case::read(text);
        let (number, transfer) = (case.number, &case.transfer);
        let chain = case.chain();
        let result = case.result(&chain);
        assert!(result.outcome.is_success(), "{number}: {:?}", result.outcome);

        // The receipt: `fee` is nothing, the fee of the transfer has its own field.
        assert_eq!(result.tx_id[..], case.tx_id[..], "{number}");
        assert_eq!((result.actuator_fee, &result.receipt), (0, &TxReceipt::default()), "{number}");
        assert_eq!(result.ret_extras.shielded_transaction_fee, FEE, "{number}");

        // The tree, byte for byte, under all its three names; the one before it stays.
        for key in [&b"CURRENT_TREE"[..], b"LAST_TREE", &case.root_after] {
            let row = chain.trees().get(key).unwrap().map(hex::encode);
            assert_eq!(row, Some(hex::encode(&case.tree_after)), "{number}: {}", String::from_utf8_lossy(key));
        }
        assert_eq!(chain.trees().get(&case.root_before).unwrap(), Some(case.tree_before.clone()), "{number}");
        assert_eq!(chain.trees().scan_all().unwrap().len(), 4, "{number}");

        // The notes spent.
        let spent = transfer.spend_description.iter().map(|spend| (spend.nullifier.clone(), spend.nullifier.clone()));
        assert_eq!(chain.0.nullifiers.scan_all().unwrap(), spent.collect::<Vec<_>>(), "{number}");

        // The token: the fee is the blackhole's, whoever sends.
        assert_eq!(chain.zen(&tron_types::blackhole_address()), SPARE + FEE, "{number}");
        if !transfer.transparent_from_address.is_empty() {
            assert_eq!(chain.zen(&transfer.transparent_from_address), SPARE, "{number}");
        }
        if !transfer.transparent_to_address.is_empty() {
            let made = chain.account(&transfer.transparent_to_address);
            let mut expected = Account {
                address: transfer.transparent_to_address.clone(),
                r#type: AccountType::Normal as i32,
                create_time: case.timestamp - 3_000,
                asset_v2: [(ZEN.to_string(), transfer.to_amount)].into(),
                ..Default::default()
            };
            tron_chainbase::permissions::apply_default_account_permissions(&mut expected, &chain.properties());
            assert!(expected.owner_permission.is_some());
            assert_eq!(made, expected, "{number}");
        }
        let pool = chain.properties().get_long(b"TOTAL_SHIELDED_POOL_VALUE");
        assert_eq!(pool, Some(POOL - (transfer.to_amount - transfer.from_amount + FEE)), "{number}");
    }
}

/// A block without a shielded transfer changes none of the trees.
#[test]
fn a_block_without_one_leaves_the_trees_alone() {
    let case = Case::read(TO_SHIELDED);
    let chain = case.chain();
    let before = chain.trees().scan_all().unwrap();
    chain.apply(case.number, case.timestamp, Vec::new());
    assert_eq!(chain.trees().scan_all().unwrap(), before);
}

/// On a chain that has had none java writes the empty tree at the first block: three rows of
/// no bytes, which its reads take for no rows.
#[test]
fn the_first_block_of_a_chain_writes_the_empty_tree() {
    let chain = Chain::new(0);
    chain.apply(1, 3_000, Vec::new());
    let root = tron_tvm::shielded::IncrementalMerkleTree::new().root();
    let mut expected = [b"CURRENT_TREE".to_vec(), b"LAST_TREE".to_vec(), root.to_vec()].map(|key| (key, Vec::new()));
    expected.sort();
    let mut rows = chain.trees().scan_all().unwrap();
    rows.sort();
    assert_eq!(rows, expected);
    let trees = tron_chainbase::IncrementalMerkleTreeStore::new(chain.trees().clone());
    assert!(!trees.contains(&root).unwrap());
}

/// The block begins from the tree of the last one, whatever is in the row of the current one.
#[test]
fn a_block_begins_from_the_last_tree() {
    let case = Case::read(TO_SHIELDED);
    let chain = case.chain();
    chain.trees().put(b"CURRENT_TREE", &case.tree_after).unwrap();
    assert!(case.result(&chain).outcome.is_success());
    assert_eq!(chain.trees().get(b"LAST_TREE").unwrap(), Some(case.tree_after));
}

#[test]
fn a_note_is_spent_once_and_its_tree_must_be_known() {
    let case = Case::read(SHIELDED_TO_TWO);
    let chain = case.chain();
    assert!(case.result(&chain).outcome.is_success());
    let after = chain.trees().scan_all().unwrap();
    let why = case.refusal(&chain);
    assert!(why.contains("note has been spend in this transaction"), "{why}");
    assert_eq!(chain.trees().scan_all().unwrap(), after);

    // The chain is at another tree and has never had the one the proofs are of.
    let chain = case.chain();
    chain.trees().delete(&case.root_before).unwrap();
    chain.trees().put(b"LAST_TREE", &case.tree_after).unwrap();
    let why = case.refusal(&chain);
    assert!(why.contains("Rt is invalid."), "{why}");
}

/// How a block comes into the state: one transaction after another, at the same
/// time, or with its commit beside the next block.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    Serial,
    Parallel,
    Pipeline,
}

/// The rows of the trees and the undo records of `blocks`, by number.
type Left = (Vec<(Vec<u8>, Vec<u8>)>, Vec<Vec<(Vec<u8>, Option<Vec<u8>>)>>);

fn run(chain: &Chain, undo: &BlockUndoStore, blocks: &[Block], way: Way) -> Left {
    let config = ExecConfig { parallel_exec: way != Way::Serial, ..ExecConfig::unsigned() };
    let dir = std::env::temp_dir().join(format!("shielded-nile-{}", std::process::id()));
    let mut pipeline = ApplyPipeline::new(&chain.0, undo.clone(), CheckPointV2::new(&dir));
    for block in blocks {
        let report = if way == Way::Pipeline {
            pipeline.apply(block, None, &config, None).unwrap()
        } else {
            execute_block_with_undo_and_config(&chain.0, block, None, undo, &config, None).unwrap()
        };
        assert!(report.tx_results.iter().all(|r| r.outcome.is_success()), "{way:?}: {:?}", report.tx_results);
    }
    pipeline.flush().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    let records = blocks.iter().map(|block| {
        let number = block.block_header.as_ref().unwrap().raw_data.as_ref().unwrap().number;
        let entries = undo.get(number).unwrap().unwrap().entries.into_iter();
        let mut trees: Vec<_> = entries.filter(|e| e.store == UndoStoreId::MerkleTrees).map(|e| (e.key, e.before)).collect();
        trees.sort();
        trees
    });
    let records = records.collect();
    (rows(chain), records)
}

fn rows(chain: &Chain) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut rows = chain.trees().scan_all().unwrap();
    rows.sort();
    rows
}

/// java writes the last tree by its root after every block. A database that lacks
/// the row has it after the next block, in whatever way that is applied, and is
/// then the same as one that never lacked it.
#[test]
fn the_row_by_the_root_is_there_after_every_block() {
    let case = Case::read(SHIELDED_TO_TWO);
    let empty = block(case.number - 1, case.timestamp - 3_000, Vec::new());
    let transfer = block(case.number, case.timestamp, vec![case.tx.clone()]);
    let row = || (case.root_before.clone(), case.tree_before.clone());
    for way in [Way::Serial, Way::Parallel, Way::Pipeline] {
        // The first block after the start is an empty one, or has the transfer. With
        // empty ones alone the process has just seen the tree in the whole database,
        // which says nothing of the other.
        for blocks in [&[empty.clone(), transfer.clone()][..], &[transfer.clone()], &[empty.clone()]] {
            let what = format!("{way:?}, {} blocks", blocks.len());
            let (whole, lacking) = (case.chain(), case.chain());
            lacking.trees().delete(&case.root_before).unwrap();
            let (whole_undo, lacking_undo) = (BlockUndoStore::new(mem()), BlockUndoStore::new(mem()));
            let (whole_before, lacking_before) = (rows(&whole), rows(&lacking));

            let (at_the_end, whole_records) = run(&whole, &whole_undo, blocks, way);
            let (repaired, mut lacking_records) = run(&lacking, &lacking_undo, blocks, way);
            assert_eq!(repaired, at_the_end, "{what}");
            assert!(at_the_end.contains(&row()), "{what}");

            // The one difference in the undo records: the first block found no row.
            let put = lacking_records[0].iter().position(|entry| *entry == (case.root_before.clone(), None));
            lacking_records[0].remove(put.expect("the row is in the undo record of the block that put it"));
            assert_eq!(lacking_records, whole_records, "{what}");
            if blocks[0].transactions.is_empty() {
                assert_eq!(whole_records[0], [], "{what}: an empty block of a whole database writes no tree");
            }

            // Taken back, each has what it had. The row that was there stays.
            for block in blocks.iter().rev() {
                let number = block.block_header.as_ref().unwrap().raw_data.as_ref().unwrap().number;
                for (chain, undo) in [(&whole, &whole_undo), (&lacking, &lacking_undo)] {
                    tron_executor::rollback_block(&chain.0, number, undo).unwrap();
                }
            }
            assert_eq!(rows(&whole), whole_before, "{what}");
            assert_eq!(rows(&lacking), lacking_before, "{what}");
            // And applied once more the row is there again.
            assert_eq!(run(&lacking, &lacking_undo, blocks, way).0, at_the_end, "{what}");
        }
    }
}

/// A producer that lacks the row takes the transfer into its block as the others
/// will take the block. Its trial writes nothing.
#[test]
fn a_producer_without_the_row_takes_the_transfer() {
    let case = Case::read(SHIELDED_TO_TWO);
    let chain = case.chain();
    chain.trees().delete(&case.root_before).unwrap();
    let before = rows(&chain);
    let draft = BlockDraft {
        parent: tron_types::BlockId::from_raw([0; 32]),
        number: case.number,
        timestamp_ms: case.timestamp,
        witness_address: vec![0x41; 21],
        version: 1,
    };
    let limits =
        SelectionLimits { max_transactions: 1, max_pq_transactions: 0, empty_block_size: 0, deadline: None };
    let config = ExecConfig::unsigned();
    let taken = select_transactions(&chain.0, &draft, &[case.tx.clone()], limits, &config, &|_| Gate::Pass).unwrap();
    assert_eq!((taken.kept, taken.dropped), (vec![0], Vec::new()));
    assert_eq!(rows(&chain), before);
}

/// A transparent sender signs as for any transfer; from a shielded address nobody signs.
#[test]
fn the_signatures_are_java_s() {
    let refused = |case: &Case| {
        let why = case.refusal(&case.chain());
        assert!(why.starts_with("Invalid(PermissionDenied("), "{why}");
        why
    };
    let mut from_transparent = Case::read(TO_SHIELDED);
    let own = std::mem::take(&mut from_transparent.tx.signature);
    refused(&from_transparent);
    from_transparent.tx.signature = Case::read(TO_SHIELDED_2020).tx.signature;
    refused(&from_transparent);
    let mut from_shielded = Case::read(SHIELDED_TO_TWO);
    from_shielded.tx.signature = own;
    let why = "there should be no signatures signed by transparent address when transfer from shielded address";
    assert!(refused(&from_shielded).contains(why));
}

/// The limit of the stored result holds for these transfers too, though they pay
/// for no bytes.
#[test]
fn a_stored_result_of_more_than_64_bytes_is_refused() {
    let mut case = Case::read(SHIELDED_TO_TWO);
    for (letters, refused) in [(62, false), (63, true)] {
        let result = tron_proto::transaction::Result { asset_issue_id: "1".repeat(letters), ..Default::default() };
        case.tx.ret = vec![result];
        if refused {
            let why = case.refusal(&case.chain());
            assert!(why.contains("too big transaction result"), "{why}");
        } else {
            let outcome = case.result(&case.chain()).outcome;
            assert!(outcome.is_success(), "{letters}: {outcome:?}");
        }
    }
}

/// The fees for a memo and for more than one signature: a transparent sender
/// pays them; for a shielded one nobody does, and java's receipt names them.
#[test]
fn the_flat_fees_are_the_transparent_senders() {
    use tron_proto::transaction::contract::ContractType::ShieldedTransferContract as SHIELDED;
    for (text, transparent) in [(TO_SHIELDED, true), (SHIELDED_TO_TWO, false)] {
        let case = Case::read(text);
        let chain = case.chain();
        let accounts = AccountStore::new(chain.0.accounts.clone());
        let contract = &case.tx.raw_data.as_ref().unwrap().contract[0];
        let charge = || tron_executor::charge_flat_fee(&accounts, &chain.properties(), contract, SHIELDED, 5);
        let sender = &case.transfer.transparent_from_address;
        if transparent {
            assert!(charge().is_err(), "it has no TRX");
            let account = Account { balance: 7, ..chain.account(sender) };
            accounts.put(&at(sender), &account).unwrap();
        }
        assert_eq!(charge().unwrap(), 5);
        if transparent {
            assert_eq!(chain.account(sender).balance, 2);
        }
    }
}

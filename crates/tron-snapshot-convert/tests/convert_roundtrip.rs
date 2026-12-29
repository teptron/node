//! End-to-end tests: synthesize a small multi-store java-tron-style
//! LevelDB snapshot, convert it, and verify the result opens as our
//! RocksDB with byte-identical key/value pairs (round-trip). Plus a resume
//! test (a marked store is skipped + its source not re-read) and a
//! `--stream` (tar from a reader) test.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use rusty_leveldb::{Cmp, DefaultCmp, Options, DB};
use tron_chainbase::{KvBackend, RocksDbBackend};
use tron_snapshot_convert::convert::{convert_from_directory, convert_from_stream, ConvertOptions};

fn tmp(label: &str) -> PathBuf {
    let mut p = std::env::temp_dir();
    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    p.push(format!("snapconv-it-{label}-{n}-{}", std::process::id()));
    p
}

/// A comparator reporting java's market name but ordering bytewise — only
/// the NAME matters for writing the test fixture's MANIFEST.
struct NamedBytewise(&'static str);
impl Cmp for NamedBytewise {
    fn cmp(&self, a: &[u8], b: &[u8]) -> std::cmp::Ordering {
        a.cmp(b)
    }
    fn id(&self) -> &'static str {
        self.0
    }
    fn find_shortest_sep(&self, a: &[u8], _b: &[u8]) -> Vec<u8> {
        a.to_vec()
    }
    fn find_short_succ(&self, k: &[u8]) -> Vec<u8> {
        let mut v = k.to_vec();
        v.push(0);
        v
    }
}

/// Write a LevelDB store at `dir` with the given rows. If `cmp_name` is set,
/// the store records that custom comparator name in its MANIFEST (mimicking
/// java-tron's `market_pair_price_to_order`). A small write buffer forces
/// real SSTs so we exercise the on-disk table reader, not just the WAL.
fn write_leveldb_store(dir: &Path, rows: &BTreeMap<Vec<u8>, Vec<u8>>, cmp_name: Option<&'static str>) {
    let mut opt = Options::default();
    opt.create_if_missing = true;
    opt.write_buffer_size = 4 * 1024;
    opt.reuse_logs = false;
    opt.reuse_manifest = false;
    if let Some(name) = cmp_name {
        opt.cmp = Rc::new(Box::new(NamedBytewise(name)));
    } else {
        opt.cmp = Rc::new(Box::new(DefaultCmp));
    }
    let mut db = DB::open(dir, opt).unwrap();
    for (k, v) in rows {
        db.put(k, v).unwrap();
    }
    db.flush().unwrap();
    db.close().unwrap();
}

/// Build a snapshot dir with three stores and return (snapshot_dir, the
/// rows we wrote per store) for later comparison.
fn build_snapshot(label: &str) -> (PathBuf, BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>>) {
    let snap = tmp(label);
    std::fs::create_dir_all(&snap).unwrap();
    let mut all: BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>> = BTreeMap::new();

    // account: 1500 rows (multi-SST), default comparator.
    let mut account = BTreeMap::new();
    for i in 0u32..1500 {
        let mut k = vec![0x41u8];
        k.extend_from_slice(&i.to_be_bytes());
        let v = format!("account-capsule-bytes-{i}").into_bytes();
        account.insert(k, v);
    }
    write_leveldb_store(&snap.join("account"), &account, None);
    all.insert("account".to_string(), account);

    // properties: a handful of rows including binary keys/values.
    let mut props = BTreeMap::new();
    props.insert(b"LATEST_BLOCK_HEADER_NUMBER".to_vec(), 12345i64.to_be_bytes().to_vec());
    props.insert(b"TOTAL_NET_WEIGHT".to_vec(), vec![0xde, 0xad, 0xbe, 0xef]);
    props.insert(vec![0x00, 0xff, 0x7f], vec![1, 2, 3, 4, 5]);
    write_leveldb_store(&snap.join("properties"), &props, None);
    all.insert("properties".to_string(), props);

    // market_pair_price_to_order: custom comparator NAME in the MANIFEST.
    let mut market = BTreeMap::new();
    for i in 0u32..300 {
        let mut k = vec![0u8; 54];
        k[..4].copy_from_slice(&i.to_be_bytes());
        market.insert(k, format!("order-{i}").into_bytes());
    }
    write_leveldb_store(
        &snap.join("market_pair_price_to_order"),
        &market,
        Some("MarketOrderPriceComparator"),
    );
    all.insert("market_pair_price_to_order".to_string(), market);

    (snap, all)
}

/// Assert the converted RocksDB store at `data_dir/database/<store>` holds
/// exactly `expected`, byte-for-byte.
fn assert_store_matches(data_dir: &Path, store: &str, expected: &BTreeMap<Vec<u8>, Vec<u8>>) {
    let path = data_dir.join("database").join(store);
    // Open with the right comparator for the market store.
    let db = match tron_chainbase::comparator_for_store(store) {
        Some((name, f)) => RocksDbBackend::open_with_comparator(&path, None, name, f).unwrap(),
        None => RocksDbBackend::open(&path).unwrap(),
    };
    // Every expected row present + equal.
    for (k, v) in expected {
        let got = db.get(k).unwrap();
        assert_eq!(got.as_deref(), Some(v.as_slice()), "store {store} key {k:02x?}");
    }
    // No extra rows.
    let all = db.scan_all().unwrap();
    assert_eq!(all.len(), expected.len(), "store {store} row count");
}

#[test]
fn directory_convert_round_trips_byte_identical_and_deletes_source() {
    let (snap, rows) = build_snapshot("dir");
    let data_dir = tmp("dir-dest");
    let opts = ConvertOptions {
        data_dir: data_dir.clone(),
        compression_zstd: true, // exercise the Zstd write path (crate links zstd)
        keep_source: false,
    };
    let mut progress = |_l: &str| {};
    let report = convert_from_directory(&snap, &opts, &mut progress).expect("convert");

    assert_eq!(report.converted_count(), 3, "should convert all 3 stores");
    assert_eq!(report.skipped_count(), 0);

    for (store, expected) in &rows {
        assert_store_matches(&data_dir, store, expected);
    }

    // Source stores were deleted (peak-disk goal); only possibly-empty
    // snapshot dir remains.
    for store in rows.keys() {
        assert!(
            !snap.join(store).exists(),
            "source store {store} should have been deleted"
        );
    }

    let _ = std::fs::remove_dir_all(&snap);
    let _ = std::fs::remove_dir_all(&data_dir);
}

/// What java-tron keeps and this node never reads is not converted, and stays
/// at the source.
#[test]
fn stores_this_node_never_reads_are_not_converted() {
    let (snap, rows) = build_snapshot("unused");
    write_leveldb_store(&snap.join("pbft-sign-data"), &rows["properties"], None);
    let mut tar = tar::Builder::new(Vec::new());
    tar.append_dir_all("database", &snap).unwrap();
    let tar = std::io::Cursor::new(tar.into_inner().unwrap());

    for (label, stream) in [("stream", true), ("dir", false)] {
        let data_dir = tmp(&format!("unused-{label}"));
        let opts = ConvertOptions { data_dir: data_dir.clone(), compression_zstd: false, keep_source: false };
        let mut progress = |_l: &str| {};
        let report = if stream {
            convert_from_stream(tar.clone(), false, &opts, &mut progress)
        } else {
            convert_from_directory(&snap, &opts, &mut progress)
        }
        .expect(label);
        assert_eq!(report.converted_count(), 3, "{label}");
        for (store, expected) in &rows {
            assert_store_matches(&data_dir, store, expected);
        }
        assert!(!data_dir.join("database/pbft-sign-data").exists(), "{label}");
        assert!(snap.join("pbft-sign-data").exists(), "{label}");
        let _ = std::fs::remove_dir_all(&data_dir);
    }
    let _ = std::fs::remove_dir_all(&snap);
}

/// The last writes of java-tron are whole only with its checkpoint, so the
/// batches a node would replay at its start go with the stores. One that cannot
/// be placed fails the conversion.
#[test]
fn a_java_checkpoint_is_converted_for_the_start_to_replay() {
    let old = "checkpoint/1700000000000";
    let latest = "checkpoint/1700000200001";
    for (what, stores, replayed) in [
        ("V1", vec!["tmp"], Some("tmp")),
        ("V2", vec!["tmp", old, "checkpoint/1700000200000", latest], Some(latest)),
        ("a name that is no time", vec!["tmp", old, "checkpoint/recent-block"], None),
        ("the name of the wrapper", vec!["tmp", old, "checkpoint/database"], None),
    ] {
        for stream in [true, false] {
            let what = format!("{what}, {}", if stream { "stream" } else { "directory" });
            let (snap, _) = build_snapshot("checkpoint");
            for store in &stores {
                std::fs::create_dir_all(snap.join(store)).unwrap();
                let row = |key: &str| {
                    let key = [&[0, 0, 0, 10][..], b"properties", key.as_bytes()].concat();
                    (key, [&[3][..], store.as_bytes()].concat())
                };
                write_leveldb_store(&snap.join(store), &BTreeMap::from([row("LAST"), row(store)]), None);
            }
            let data_dir = tmp("checkpoint-dest");
            let database = data_dir.join("database");
            let opts = ConvertOptions { data_dir: data_dir.clone(), compression_zstd: false, keep_source: true };
            let mut tar = tar::Builder::new(Vec::new());
            tar.append_dir_all("database", &snap).unwrap();
            let tar = tar.into_inner().unwrap();
            let convert = || {
                let mut progress = |_l: &str| {};
                if stream {
                    convert_from_stream(std::io::Cursor::new(&tar), false, &opts, &mut progress)
                } else {
                    convert_from_directory(&snap, &opts, &mut progress)
                }
            };
            let start = || {
                let store: std::sync::Arc<dyn KvBackend> =
                    std::sync::Arc::new(RocksDbBackend::open(database.join("properties")).unwrap());
                tron_chainbase::merge_java_checkpoint(&database, tron_chainbase::JavaBatches::OfStart, |name| {
                    (name == "properties").then(|| store.clone())
                })
                .unwrap();
                store
            };

            let result = convert();
            if let Some(latest) = replayed {
                result.expect(&what);
                let store = start();
                assert_eq!(store.get(b"LAST").unwrap().as_deref(), Some(latest.as_bytes()), "{what}");
                assert_eq!(store.get(old.as_bytes()).unwrap(), None, "{what}: older than a start takes");
                // The node went on; the same conversion once more leaves that.
                store.put(b"LAST", b"newer").unwrap();
                drop(store);
                convert().expect(&what);
                assert_eq!(start().get(b"LAST").unwrap().as_deref(), Some(&b"newer"[..]), "{what}");
            } else {
                let err = result.expect_err(&what).to_string();
                assert!(err.contains(stores[2]), "{what}: {err}");
                // A directory is looked through before its first store goes.
                assert!(stream || !database.exists(), "{what}: something was converted");
            }
            let _ = std::fs::remove_dir_all(&snap);
            let _ = std::fs::remove_dir_all(&data_dir);
        }
    }
}

/// Of a stream that ended too early nothing is marked as done that it may have
/// had more of, so the whole archive brings the rest to the same place.
#[test]
fn a_cut_stream_fails_and_the_whole_one_after_it_is_complete() {
    use std::io::Write;
    let (snap, rows) = build_snapshot("cut");
    let mut builder = tar::Builder::new(Vec::new());
    for store in rows.keys() {
        builder.append_dir_all(format!("database/{store}"), snap.join(store)).unwrap();
    }
    let mut border = 0;
    for (batch, value) in [("checkpoint/1700000000000", &b"\x03first"[..]), ("checkpoint/1700000000001", &b"\x03last"[..])] {
        std::fs::create_dir_all(snap.join(batch)).unwrap();
        let key = [&[0, 0, 0, 10][..], b"properties", b"LAST"].concat();
        write_leveldb_store(&snap.join(batch), &BTreeMap::from([(key, value.to_vec())]), None);
        border = builder.get_ref().len();
        builder.append_dir_all(format!("database/{batch}"), snap.join(batch)).unwrap();
    }
    let whole = builder.into_inner().unwrap();
    let gzip = |tar: &[u8]| {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(tar).unwrap();
        encoder.finish().unwrap()
    };
    let zipped = gzip(&whole);
    let mut wrong = Vec::new();
    for (what, bytes, zip) in [
        ("cut at an entry", &whole[..border], false),
        ("cut at an entry, gzip", &gzip(&whole[..border])[..], true),
        ("no trailer", &zipped[..zipped.len() - 8], true),
        ("bytes after the end", &[&whole[..], b"more"].concat()[..], false),
        ("a second part", &[&zipped[..], &gzip(b"more")].concat()[..], true),
        ("a second part, cut", &[&zipped[..], &gzip(b"more")[..16]].concat()[..], true),
    ] {
        let data_dir = tmp("cut-dest");
        let database = data_dir.join("database");
        let opts = ConvertOptions { data_dir: data_dir.clone(), compression_zstd: false, keep_source: false };
        let mut progress = |_l: &str| {};
        if convert_from_stream(bytes, zip, &opts, &mut progress).is_ok() {
            wrong.push(format!("{what}: converted"));
        }
        convert_from_stream(&whole[..], false, &opts, &mut progress).expect(what);
        let store: std::sync::Arc<dyn KvBackend> =
            std::sync::Arc::new(RocksDbBackend::open(database.join("properties")).unwrap());
        tron_chainbase::merge_java_checkpoint(&database, tron_chainbase::JavaBatches::OfStart, |name| {
            (name == "properties").then(|| store.clone())
        })
        .unwrap();
        let last = store.get(b"LAST").unwrap();
        if last.as_deref() != Some(b"last") {
            wrong.push(format!("{what}, then the whole: {last:?}"));
        }
        let _ = std::fs::remove_dir_all(&data_dir);
    }
    let _ = std::fs::remove_dir_all(&snap);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Where an import was cut while it replaced a database, the only one may lie
/// aside: nothing is converted into its place.
#[test]
fn nothing_is_converted_over_a_replacement_that_was_cut() {
    let (snap, _) = build_snapshot("over-cut");
    let mut builder = tar::Builder::new(Vec::new());
    builder.append_dir_all("database", &snap).unwrap();
    let tar = builder.into_inner().unwrap();
    let data_dir = tmp("over-cut-dest");
    std::fs::create_dir_all(data_dir.join(".replaced/database")).unwrap();
    let opts = ConvertOptions { data_dir: data_dir.clone(), compression_zstd: false, keep_source: true };
    let mut progress = |_l: &str| {};
    for result in [
        convert_from_directory(&snap, &opts, &mut progress),
        convert_from_stream(&tar[..], false, &opts, &mut progress),
    ] {
        assert!(result.is_err_and(|e| e.to_string().contains(".replaced")));
        assert!(!data_dir.join("database").exists());
    }
    let _ = std::fs::remove_dir_all(&snap);
    let _ = std::fs::remove_dir_all(&data_dir);
}

/// Two never work in one data directory, and the source is not what the
/// conversion writes over.
#[test]
fn nothing_is_converted_where_another_works_or_onto_itself() {
    let (snap, _) = build_snapshot("in-use");
    let data_dir = tmp("in-use-dest");
    std::fs::create_dir_all(&data_dir).unwrap();
    let opts = ConvertOptions { data_dir: data_dir.clone(), compression_zstd: false, keep_source: true };
    let mut progress = |_l: &str| {};
    let lock = std::fs::File::create(data_dir.join(".lock")).unwrap();
    lock.lock().unwrap();
    assert!(convert_from_directory(&snap, &opts, &mut progress).is_err_and(|e| e.to_string().contains("works in")));
    assert!(convert_from_stream(&[][..], false, &opts, &mut progress).is_err_and(|e| e.to_string().contains("works in")));
    drop(lock);

    // One store of the source is a link to where it would go.
    let database = data_dir.join("database");
    std::fs::create_dir_all(&database).unwrap();
    std::fs::rename(snap.join("account"), database.join("account")).unwrap();
    std::os::unix::fs::symlink(database.join("account"), snap.join("account")).unwrap();
    assert!(convert_from_directory(&snap, &opts, &mut progress).is_err());
    assert!(database.join("account/CURRENT").exists());
    assert!(!database.join("account/engine.properties").exists() && !database.join("properties").exists());
    std::fs::remove_file(snap.join("account")).unwrap();
    std::fs::rename(database.join("account"), snap.join("account")).unwrap();
    std::fs::remove_dir_all(&database).unwrap();

    std::fs::rename(&snap, &database).unwrap();
    assert!(convert_from_directory(&database, &opts, &mut progress).is_err());
    assert!(database.join("account/CURRENT").exists());
    assert!(!database.join("account/engine.properties").exists());
    let _ = std::fs::remove_dir_all(&data_dir);
}

/// The stores of the source are deleted one by one, so none of them may be
/// linked to another, unless the source is kept.
#[test]
fn a_source_linked_to_itself_is_converted_only_if_it_is_kept() {
    for case in ["a store", "a table"] {
        let (snap, mut rows) = build_snapshot("itself");
        if case == "a store" {
            std::os::unix::fs::symlink(snap.join("account"), snap.join("witness")).unwrap();
            rows.insert("witness".into(), rows["account"].clone());
        } else {
            let mut files = std::fs::read_dir(snap.join("market_pair_price_to_order")).unwrap().map(|entry| entry.unwrap().path());
            let table = files.find(|path| path.extension().is_some_and(|e| e == "ldb")).unwrap();
            std::fs::rename(&table, snap.join("account/real-table")).unwrap();
            std::os::unix::fs::symlink(snap.join("account/real-table"), &table).unwrap();
        }
        let data_dir = tmp("itself-dest");
        let mut opts = ConvertOptions { data_dir: data_dir.clone(), compression_zstd: false, keep_source: false };
        let mut progress = |_l: &str| {};
        let result = convert_from_directory(&snap, &opts, &mut progress).map(|report| report.converted_count());
        assert!(matches!(&result, Err(e) if e.to_string().contains("--keep-source")), "{case}: {result:?}");
        assert!(!data_dir.join("database").exists(), "{case}");

        opts.keep_source = true;
        convert_from_directory(&snap, &opts, &mut progress).expect(case);
        for (store, expected) in &rows {
            assert!(snap.join(store).join("CURRENT").exists(), "{case}: {store}");
            assert_store_matches(&data_dir, store, expected);
        }
        let _ = std::fs::remove_dir_all(&snap);
        let _ = std::fs::remove_dir_all(&data_dir);
    }
}

#[test]
fn keep_source_preserves_originals() {
    let (snap, rows) = build_snapshot("keep");
    let data_dir = tmp("keep-dest");
    let opts = ConvertOptions {
        data_dir: data_dir.clone(),
        compression_zstd: false, // Snappy path
        keep_source: true,
    };
    let mut progress = |_l: &str| {};
    convert_from_directory(&snap, &opts, &mut progress).expect("convert");
    for store in rows.keys() {
        assert!(snap.join(store).exists(), "--keep-source kept {store}");
    }
    // And the conversion is still correct.
    for (store, expected) in &rows {
        assert_store_matches(&data_dir, store, expected);
    }
    let _ = std::fs::remove_dir_all(&snap);
    let _ = std::fs::remove_dir_all(&data_dir);
}

/// java-tron's LevelDB names its tables `NNNNNN.sst` (seen in the official
/// Nile snapshot of 2026-12-16); the reader used here looks for `.ldb`. A
/// snapshot with `.sst` tables converts, and with `--keep-source` the source
/// directory holds the same files afterwards as before.
#[test]
fn tables_named_sst_as_java_writes_them_convert_and_the_source_is_left_as_found() {
    let (snap, rows) = build_snapshot("sst");
    let mut renamed = 0;
    for store in rows.keys() {
        for entry in std::fs::read_dir(snap.join(store)).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().and_then(|e| e.to_str()) == Some("ldb") {
                std::fs::rename(&path, path.with_extension("sst")).unwrap();
                renamed += 1;
            }
        }
    }
    assert!(renamed > 3, "the fixture must hold real table files, renamed {renamed}");
    let listing = |store: &str| {
        let mut names: Vec<String> = std::fs::read_dir(snap.join(store))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".sst") || n.ends_with(".ldb"))
            .collect();
        names.sort();
        names
    };
    let before: Vec<Vec<String>> = rows.keys().map(|s| listing(s)).collect();

    let data_dir = tmp("sst-dest");
    let opts = ConvertOptions { data_dir: data_dir.clone(), compression_zstd: false, keep_source: true };
    let mut progress = |_l: &str| {};
    let report = convert_from_directory(&snap, &opts, &mut progress).expect("convert");
    assert_eq!(report.converted_count(), 3);
    for (store, expected) in &rows {
        assert_store_matches(&data_dir, store, expected);
    }
    let after: Vec<Vec<String>> = rows.keys().map(|s| listing(s)).collect();
    assert_eq!(before, after, "the tables of the source must be the ones it came with");

    let _ = std::fs::remove_dir_all(&snap);
    let _ = std::fs::remove_dir_all(&data_dir);
}

/// The LevelDB reader ends a level quietly when it cannot open one of its
/// tables, and the copy would "succeed" with rows missing. A
/// table that cannot be read fails the conversion, and the store is neither
/// marked done nor its source deleted.
#[test]
fn a_table_that_cannot_be_read_fails_the_conversion_instead_of_losing_rows() {
    // A missing table is caught when the store is opened, a link to nothing
    // before that; one that is there but is no file only when it is read.
    for (unreadable, says) in [("a link to nothing", "cannot be read"), ("a directory", "not read in full")] {
        let (snap, _rows) = build_snapshot("lost-table");
        let mut tables: Vec<PathBuf> = std::fs::read_dir(snap.join("account"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("ldb"))
            .collect();
        tables.sort();
        assert!(tables.len() > 2, "the fixture must hold several tables, has {}", tables.len());
        let table = &tables[tables.len() / 2];
        std::fs::remove_file(table).unwrap();
        let mut named = "account".to_string();
        if unreadable == "a directory" {
            std::fs::create_dir(table).unwrap();
        } else {
            std::os::unix::fs::symlink(snap.join("nothing"), table).unwrap();
            named = format!("account/{}", table.file_name().unwrap().to_str().unwrap());
        }

        let data_dir = tmp("lost-table-dest");
        let opts = ConvertOptions { data_dir: data_dir.clone(), compression_zstd: false, keep_source: false };
        let mut progress = |_l: &str| {};
        let err = convert_from_directory(&snap, &opts, &mut progress)
            .expect_err("a store with an unreadable table must not convert");
        let msg = format!("{err}");
        assert!(msg.contains(&named) && msg.contains(says), "{unreadable}: {named} is to be named, got: {msg}");
        assert!(snap.join("account").exists(), "the source of a failed store stays");

        let _ = std::fs::remove_dir_all(&snap);
        let _ = std::fs::remove_dir_all(&data_dir);
    }
}

#[test]
fn resume_skips_already_done_stores() {
    let (snap, rows) = build_snapshot("resume");
    let data_dir = tmp("resume-dest");

    // First pass with --keep-source so we can run a second pass over the
    // same source and observe the skip.
    let opts_keep = ConvertOptions {
        data_dir: data_dir.clone(),
        compression_zstd: false,
        keep_source: true,
    };
    let mut progress = |_l: &str| {};
    let first = convert_from_directory(&snap, &opts_keep, &mut progress).expect("first");
    assert_eq!(first.converted_count(), 3);

    // Simulate a crash AFTER `account` was converted (its destination is
    // marked done) but with its SOURCE already gone — e.g. a run that
    // deleted `account`'s source then died. On resume the two remaining
    // sources (`properties`, `market_pair_price_to_order`) are visited and
    // SKIPPED via their done-markers (idempotent), and `account` — absent
    // from the source enumeration — is simply not re-touched, yet its
    // destination is intact.
    std::fs::remove_dir_all(snap.join("account")).unwrap();

    let second = convert_from_directory(&snap, &opts_keep, &mut progress).expect("resume");
    assert_eq!(
        second.skipped_count(),
        2,
        "the two remaining marked sources should be skipped on resume"
    );
    assert_eq!(second.converted_count(), 0, "nothing should be re-converted");

    // The destination is still complete + byte-identical despite the
    // source `account` being gone before the resume (its done-marker +
    // already-converted dest protect it).
    for (store, expected) in &rows {
        assert_store_matches(&data_dir, store, expected);
    }

    let _ = std::fs::remove_dir_all(&snap);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn mid_run_interrupt_skips_only_the_done_store() {
    // Simulate an interrupt: one store (`properties`) finished and was
    // marked done in a prior run; the other two never started. On the next
    // run only the marked store is skipped; the rest convert. All sources
    // are present (so this is the canonical "restart skips done stores").
    let (snap, rows) = build_snapshot("midrun");
    let data_dir = tmp("midrun-dest");

    // Pre-convert ONLY `properties` (writes its dest + done-marker), leaving
    // its source in place. Use a one-store source dir so only it is done.
    {
        let only_props = tmp("midrun-props-only");
        std::fs::create_dir_all(only_props.join("properties")).unwrap();
        // Re-create just the properties LevelDB into the staging source.
        // Easiest: copy the rows directly via a fresh LevelDB write.
        write_leveldb_store(
            &only_props.join("properties"),
            rows.get("properties").unwrap(),
            None,
        );
        let opts = ConvertOptions {
            data_dir: data_dir.clone(),
            compression_zstd: true,
            keep_source: true,
        };
        let mut p = |_l: &str| {};
        let r = convert_from_directory(&only_props, &opts, &mut p).unwrap();
        assert_eq!(r.converted_count(), 1);
        let _ = std::fs::remove_dir_all(&only_props);
    }

    // Now run the full snapshot: properties is already done → skipped;
    // account + market convert.
    let opts = ConvertOptions {
        data_dir: data_dir.clone(),
        compression_zstd: true,
        keep_source: false,
    };
    let mut p = |_l: &str| {};
    let report = convert_from_directory(&snap, &opts, &mut p).unwrap();
    assert_eq!(report.skipped_count(), 1, "only `properties` was done");
    assert_eq!(report.converted_count(), 2, "account + market convert");
    // With keep_source=false, ALL sources are reclaimed — the already-done
    // `properties` source too (its dest is durable, so the leftover source
    // is safe to drop, keeping a resumed run idempotent and space-tight).
    assert!(!snap.join("properties").exists(), "done store's leftover source reclaimed");
    assert!(!snap.join("account").exists());
    assert!(!snap.join("market_pair_price_to_order").exists());

    for (store, expected) in &rows {
        assert_store_matches(&data_dir, store, expected);
    }
    let _ = std::fs::remove_dir_all(&snap);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn partial_destination_without_marker_is_reconverted() {
    let (snap, rows) = build_snapshot("partial");
    let data_dir = tmp("partial-dest");

    // Plant a corrupt/partial destination for `account` with NO done
    // marker — a crashed mid-write. The converter must wipe + redo it.
    let dest_account = data_dir.join("database").join("account");
    std::fs::create_dir_all(&dest_account).unwrap();
    {
        let db = RocksDbBackend::open(&dest_account).unwrap();
        db.put(b"stale-leftover-key", b"garbage").unwrap();
        db.put(b"\x41\x00\x00\x00\x00", b"WRONG-VALUE").unwrap();
    }

    let opts = ConvertOptions {
        data_dir: data_dir.clone(),
        compression_zstd: true,
        keep_source: false,
    };
    let mut progress = |_l: &str| {};
    convert_from_directory(&snap, &opts, &mut progress).expect("convert");

    // The stale row is gone and every real row is present + correct.
    for (store, expected) in &rows {
        assert_store_matches(&data_dir, store, expected);
    }

    let _ = std::fs::remove_dir_all(&snap);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn stream_convert_round_trips_from_tar() {
    let (snap, rows) = build_snapshot("stream");
    // Tar the snapshot to an in-memory buffer (plain tar).
    let mut buf: Vec<u8> = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut buf);
        // append_dir_all preserves the per-store dir structure under a
        // top-level prefix; use "" so entries are account/CURRENT etc.
        for store in rows.keys() {
            builder
                .append_dir_all(store, snap.join(store))
                .unwrap();
        }
        builder.finish().unwrap();
    }
    // Source snapshot dir can go now — the tar is the input.
    let _ = std::fs::remove_dir_all(&snap);

    let data_dir = tmp("stream-dest");
    let opts = ConvertOptions {
        data_dir: data_dir.clone(),
        compression_zstd: true,
        keep_source: false,
    };
    let mut progress = |_l: &str| {};
    let report = convert_from_stream(std::io::Cursor::new(buf), false, &opts, &mut progress)
        .expect("stream convert");
    assert_eq!(report.converted_count(), 3, "all stores from the stream");

    for (store, expected) in &rows {
        assert_store_matches(&data_dir, store, expected);
    }
    // The staging area was cleaned up.
    assert!(!data_dir.join(".snapshot-convert-stage").exists());

    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn stream_convert_handles_database_wrapper_dir() {
    let (snap, rows) = build_snapshot("stream-wrap");
    // Tar with a wrapping `database/` dir: database/account/..., etc.
    let mut buf: Vec<u8> = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut buf);
        for store in rows.keys() {
            builder
                .append_dir_all(format!("database/{store}"), snap.join(store))
                .unwrap();
        }
        builder.finish().unwrap();
    }
    let _ = std::fs::remove_dir_all(&snap);

    let data_dir = tmp("stream-wrap-dest");
    let opts = ConvertOptions {
        data_dir: data_dir.clone(),
        compression_zstd: false,
        keep_source: false,
    };
    let mut progress = |_l: &str| {};
    let report = convert_from_stream(std::io::Cursor::new(buf), false, &opts, &mut progress)
        .expect("wrapped stream convert");
    assert_eq!(report.converted_count(), 3, "wrapper dir stripped, all stores converted");

    for (store, expected) in &rows {
        assert_store_matches(&data_dir, store, expected);
    }
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn stream_rejects_non_contiguous_tar() {
    // account (complete) -> market (complete, which flushes account) ->
    // account AGAIN. A real `tar c account/ market/ ...` is contiguous and
    // never does this; the converter must REFUSE the re-appearance rather
    // than silently drop it (the re-appearing store would hit its done-marker
    // and its data would vanish).
    let (snap, _rows) = build_snapshot("noncontig");
    let mut buf: Vec<u8> = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut buf);
        builder.append_dir_all("account", snap.join("account")).unwrap();
        builder
            .append_dir_all("market_pair_price_to_order", snap.join("market_pair_price_to_order"))
            .unwrap();
        // The non-contiguous re-appearance.
        builder.append_dir_all("account", snap.join("account")).unwrap();
        builder.finish().unwrap();
    }
    let _ = std::fs::remove_dir_all(&snap);

    let data_dir = tmp("noncontig-dest");
    let opts = ConvertOptions {
        data_dir: data_dir.clone(),
        compression_zstd: false,
        keep_source: false,
    };
    let mut progress = |_l: &str| {};
    let err = convert_from_stream(std::io::Cursor::new(buf), false, &opts, &mut progress)
        .expect_err("a non-contiguous tar must be rejected, not silently truncated");
    let msg = format!("{err}");
    assert!(
        msg.contains("non-contiguous") && msg.contains("account"),
        "expected a non-contiguous error for `account`, got: {msg}"
    );
    let _ = std::fs::remove_dir_all(&data_dir);
}

//! The pool on Nile, whose software knows post-quantum signatures. The chain is
//! the process's, so this has a process of its own.
use prost::Message;
use tron_mempool::{MempoolConfig, TxMempool};
use tron_proto::transaction::{Contract, Raw, Result as TxResult};
use tron_proto::{PqAuthSig, Transaction};

/// `pq_auth_sig` is signed content to Nile's java and stays with the
/// transaction, unlike what no java knows; alone it is a signature too.
#[test]
fn post_quantum_signatures_stay_with_a_transaction() {
    tron_types::set_chain(tron_types::Chain::Nile);
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
    let mut signed = Transaction {
        raw_data: Some(Raw { contract: vec![Contract::default()], expiration: now + 600_000, ..Default::default() }),
        ..Default::default()
    };
    tron_types::sign_transaction(&mut signed, &[0x11; 32]).unwrap();
    signed.pq_auth_sig = vec![PqAuthSig { scheme: 1, public_key: vec![0xaa; 4], signature: vec![0xbb; 4] }];
    let post_quantum_alone = Transaction {
        raw_data: signed.raw_data.clone().map(|raw| Raw { timestamp: now, ..raw }),
        signature: Vec::new(),
        ..signed.clone()
    };
    for clean in [signed, post_quantum_alone] {
        let came = Transaction {
            ret: vec![TxResult { fee: 7, ..Default::default() }],
            unparsed_field10: Some(vec![1]),
            ..clean.clone()
        };
        // And the unknown field 15.
        let came = [came.encode_to_vec(), vec![0x78, 0x01]].concat();
        let pool = TxMempool::new(MempoolConfig::default());
        let id = pool.submit(&came).expect("admitted");
        assert_eq!(id, tron_types::tx_id(&clean).unwrap());
        let pending = pool.get(&id).unwrap();
        assert_eq!(pending.tx, clean);
        assert_eq!(pending.raw_bytes, clean.encode_to_vec());
    }
}

/// What Nile's java refuses of post-quantum signatures before it looks into them,
/// in its order and words (`Wallet.broadcastTransaction`), and how many such
/// transactions it lets wait (`Manager.isPqPendingFull`).
#[test]
fn post_quantum_signatures_are_counted_and_measured_as_java_does() {
    use tron_chainbase::DynamicPropertiesStore;
    use tron_crypto::pq::PqScheme;
    tron_types::set_chain(tron_types::Chain::Nile);
    let rows: std::sync::Arc<dyn tron_chainbase::KvBackend> = std::sync::Arc::new(tron_chainbase::MemBackend::new());
    let [properties, of_pool] = [rows.clone(), rows].map(DynamicPropertiesStore::new);
    properties.put_long(b"TOTAL_SIGN_NUM", 2);
    let pool = TxMempool::new(MempoolConfig { max_pq: 2, ..Default::default() }).with_properties(of_pool);
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
    properties.put_long(b"latest_block_header_timestamp", now - 3_000);
    let scheme = PqScheme::MlDsa44;
    let whole = PqAuthSig {
        scheme: scheme.wire(),
        public_key: vec![0xaa; scheme.public_key_len()],
        signature: vec![0xbb; (1..10_000).find(|len| scheme.signature_len_valid(*len)).unwrap()],
    };
    let tx = |n: i64, pq_auth_sig: Vec<PqAuthSig>| {
        let mut tx = Transaction {
            raw_data: Some(Raw {
                contract: vec![Contract::default()],
                timestamp: n,
                expiration: now + 600_000,
                ..Default::default()
            }),
            ..Default::default()
        };
        tron_types::sign_transaction(&mut tx, &[0x11; 32]).unwrap();
        tx.pq_auth_sig = pq_auth_sig;
        tx
    };
    let told = |tx: &[u8]| pool.submit(tx).map(drop).map_err(|e| e.to_string());
    let refused = |why: &str| Err(format!("Validate signature error: {why}"));

    let short = PqAuthSig { public_key: vec![0xaa; 4], ..whole.clone() };
    assert_eq!(told(&tx(1, vec![short.clone(); 2]).encode_to_vec()), refused("total signature count 3 exceeds 2"));
    let not_allowed = refused("pq_auth_sig not allowed: no post-quantum scheme is activated");
    assert_eq!(told(&tx(1, vec![short.clone()]).encode_to_vec()), not_allowed);
    properties.put_long(b"ALLOW_ML_DSA_44", 1);
    let out_of_bounds = refused("pq_auth_sig size is out of bounds");
    assert_eq!(told(&tx(1, vec![short]).encode_to_vec()), out_of_bounds);
    assert_eq!(told(&tx(1, vec![PqAuthSig { scheme: 99, ..whole.clone() }]).encode_to_vec()), out_of_bounds);
    // A field java does not know inside the signature.
    let odd = [whole.encode_to_vec(), vec![0x78, 0x01]].concat();
    let mut bytes = tx(1, Vec::new()).encode_to_vec();
    tron_proto::wire::put_bytes(&mut bytes, 6, &odd);
    assert_eq!(told(&bytes), out_of_bounds);

    assert_eq!(told(&tx(2, vec![whole.clone()]).encode_to_vec()), Ok(()));
    assert_eq!(told(&tx(3, vec![whole.clone()]).encode_to_vec()), Ok(()));
    let full = pool.submit(&tx(4, vec![whole]).encode_to_vec()).unwrap_err();
    assert_eq!((full.to_string().as_str(), full.refusal_code()), ("PQ pending pool is full.", tron_mempool::RefusalCode::Busy));
    // The others go on.
    assert_eq!(told(&tx(4, Vec::new()).encode_to_vec()), Ok(()));
}

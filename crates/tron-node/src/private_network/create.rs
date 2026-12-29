//! A private network made from nothing: a live network's parameters, accounts
//! with TRX and their keys, the settings of its three nodes and their block 0.
use super::{initialize, Asset, Profile, Result, Stake, Witness};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::{
    collections::BTreeMap,
    io::Write,
    path::{Path, PathBuf},
};
use tron_crypto::address::Address;
use tron_rpc::methods::{CHAIN_PARAMETERS, SCALED_PARAMETER};

/// Mainnet's parameters as its own nodes told them.
const MAINNET: &str = include_str!("../../../../memnode/networks/mainnet.json");
const TRX: i64 = 1_000_000;
pub const NODES: [&str; 3] = ["producer", "follower-a", "follower-b"];
/// A node's ports begin this far above those of the node before it.
const NODE_PORTS: u16 = 20;
/// The highest port of the network above its first one.
const LAST_PORT: u16 = 45;
/// Who has the stake behind the network's totals.
const SPONSOR: &str = "resource-sponsor";
/// Accounts for whoever uses the network, with what each has.
const FUNDED: [(&str, i64); 6] = [
    ("treasury", 1_000_000_000 * TRX),
    ("admin", 1_000_000 * TRX),
    ("operator", 1_000_000 * TRX),
    ("keeper", 1_000_000 * TRX),
    ("alice", 1_000_000 * TRX),
    ("bob", 1_000_000 * TRX),
];

/// What the network is to be.
pub struct Options {
    /// Where it is put: a directory that is empty or not there yet.
    pub root: PathBuf,
    /// Its first port; it takes those up to 45 above.
    pub ports: u16,
    /// Its id; one by chance if none is given.
    pub id: Option<u64>,
    /// Another network's parameters, in a file of memnode/networks/capture.py.
    pub parameters: Option<PathBuf>,
}

/// A node of the network and where it answers.
pub struct Node {
    pub name: &'static str,
    pub settings: PathBuf,
    pub http: u16,
}
impl Node {
    fn of(root: &Path, ports: u16, at: usize) -> Self {
        let name = NODES[at];
        Self { name, settings: root.join(format!("{name}.toml")), http: ports + NODE_PORTS * at as u16 }
    }
    pub fn json_rpc(&self) -> u16 {
        self.http + 1
    }
    pub fn grpc(&self) -> u16 {
        self.http + 2
    }
    fn metrics(&self) -> u16 {
        self.http + 3
    }
    fn p2p(&self) -> u16 {
        self.http + 4
    }
    fn status(&self) -> u16 {
        self.http + 5
    }
}
/// What was made.
pub struct Created {
    pub id: u64,
    pub accounts: PathBuf,
    pub nodes: Vec<Node>,
}

#[derive(Deserialize)]
struct Told {
    network: String,
    source: Value,
    asked: String,
    first_block: Value,
    totals: Totals,
    #[serde(rename = "chainParameter")]
    parameters: Vec<Parameter>,
}
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Totals {
    total_net_limit: i64,
    total_net_weight: i64,
    total_energy_limit: i64,
    total_energy_weight: i64,
}
#[derive(Deserialize)]
struct Parameter {
    key: String,
    /// A zero is not told.
    #[serde(default)]
    value: i64,
}
impl Told {
    /// Each parameter under its key in the store. One this node does not know
    /// changes nothing while it is zero; one in force is an error.
    fn stored(&self) -> Result<BTreeMap<String, i64>> {
        let mut stored = BTreeMap::new();
        for told in &self.parameters {
            match CHAIN_PARAMETERS.iter().find(|(name, _, _)| *name == told.key) {
                Some((name, key, _)) => {
                    let scale = if *name == SCALED_PARAMETER.0 { SCALED_PARAMETER.1 } else { 1 };
                    stored.insert(std::str::from_utf8(key)?.to_owned(), told.value * scale);
                }
                None if told.value == 0 => {}
                None => return Err(format!("{} is in force there and unknown to this node", told.key).into()),
            }
        }
        if stored.get("TOTAL_ENERGY_CURRENT_LIMIT") != Some(&self.totals.total_energy_limit) {
            return Err("the network's totals are not of the time of its parameters".into());
        }
        stored.insert("TOTAL_ENERGY_WEIGHT".into(), self.totals.total_energy_weight);
        stored.insert("TOTAL_NET_WEIGHT".into(), self.totals.total_net_weight);
        stored.insert("TOTAL_NET_LIMIT".into(), self.totals.total_net_limit);
        Ok(stored)
    }
}

struct Account {
    name: String,
    address: Address,
    key: [u8; 32],
    balance: i64,
}
impl Account {
    fn new(name: String, balance: i64) -> Result<Self> {
        let key = tron_wallet::generate_private_key()?;
        Ok(Self { name, address: tron_wallet::address_from_private(&key)?, key, balance })
    }
    fn hex(&self) -> String {
        hex::encode(self.address.as_bytes())
    }
}

/// Makes the network. Nothing that exists is changed.
pub fn create(options: &Options) -> Result<Created> {
    let root = std::path::absolute(&options.root)?;
    if root.exists() && std::fs::read_dir(&root)?.next().is_some() {
        return Err(format!("{} is not empty", root.display()).into());
    }
    if options.ports < 1024 || options.ports.checked_add(LAST_PORT).is_none() {
        return Err(format!("the first port is to be 1024..{}", u16::MAX - LAST_PORT).into());
    }
    let told: Told = match &options.parameters {
        Some(file) => serde_json::from_slice(&std::fs::read(file)?)?,
        None => serde_json::from_str(MAINNET)?,
    };
    let parameters = told.stored()?;
    let id = options.id.unwrap_or_else(|| rand::Rng::gen_range(&mut rand::thread_rng(), 1_000_000_000..=i32::MAX as u64));

    let staked = |weight: i64| weight.checked_mul(TRX).ok_or("the network's stake is too large");
    let (energy_sun, bandwidth_sun) = (staked(told.totals.total_energy_weight)?, staked(told.totals.total_net_weight)?);
    let sponsored = energy_sun.checked_add(bandwidth_sun).and_then(|sun| sun.checked_add(1_000_000 * TRX));
    let mut accounts = (0..27).map(|n| Account::new(format!("sr{n:02}"), 1_000 * TRX)).collect::<Result<Vec<_>>>()?;
    let witnesses = accounts
        .iter()
        .enumerate()
        .map(|(n, sr)| Witness { address: sr.hex(), vote_count: 100_000_000 - n as i64 })
        .collect();
    let witness_keys: Vec<_> = accounts.iter().map(|sr| hex::encode(sr.key)).collect();
    let sponsor = Account::new(SPONSOR.into(), sponsored.ok_or("the network's stake is too large")?)?;
    let stakes = vec![Stake { address: sponsor.hex(), energy_sun, bandwidth_sun }];
    accounts.push(sponsor);
    for (name, balance) in FUNDED {
        accounts.push(Account::new(name.into(), balance)?);
    }

    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_millis() as i64;
    let profile = Profile {
        schema: 1,
        name: format!("private-{}", told.network),
        chain_id: id,
        p2p_network_id: i32::try_from(id)?,
        timestamp_ms: now / 3_000 * 3_000 - 6_000,
        native_unfreeze_delay_secs: 300,
        source: json!({"network": told.network, "source": told.source, "asked": told.asked, "block": told.first_block,
            "version": tron_chainbase::BLOCK_VERSION}),
        witnesses,
        assets: accounts.iter().map(|a| Asset { address: a.hex(), name: a.name.clone(), balance: a.balance }).collect(),
        stakes,
        parameters,
    };
    profile.validate()?;

    make_directory(&root)?;
    put(&root, "profile.json", &serde_json::to_string_pretty(&profile)?)?;
    put(&root, "witness-keys.json", &serde_json::to_string_pretty(&witness_keys)?)?;
    let kept: Map<String, Value> = accounts
        .iter()
        .map(|a| {
            let address = tron_wallet::address_to_base58(&a.address);
            (a.name.clone(), json!({"address": address, "hex": a.hex(), "key": hex::encode(a.key)}))
        })
        .collect();
    put(&root, "accounts.json", &serde_json::to_string_pretty(&kept)?)?;
    let nodes: Vec<_> = (0..NODES.len()).map(|at| Node::of(&root, options.ports, at)).collect();
    for node in &nodes {
        put(&root, &format!("{}.toml", node.name), &settings(&root, id, &nodes, node))?;
        initialize(&crate::NodeConfig::from_file(&node.settings)?)?;
    }
    Ok(Created { id, accounts: root.join("accounts.json"), nodes })
}

/// The settings of one node. Everything a program may want of it is on: the
/// stream of blocks, the archive, the history of accounts and simulations.
fn settings(root: &Path, id: u64, nodes: &[Node], node: &Node) -> String {
    let path = |name: &str| toml::Value::String(root.join(name).to_string_lossy().into_owned());
    let peers: Vec<_> =
        nodes.iter().filter(|other| other.name != node.name).map(|other| format!("\"127.0.0.1:{}\"", other.p2p())).collect();
    let (keys, witness) = if node.name == NODES[0] {
        (format!("witness_keys = {}\n", path("witness-keys.json")), "\n[witness]\nmax_txs_per_block = 1000\n")
    } else {
        Default::default()
    };
    format!(
        r#"data_dir = {data}

[private_network]
manifest = {manifest}
{keys}{witness}
[p2p]
peers = [{peers}]
listen = true
listen_host = "127.0.0.1"
advertise_port = {p2p}
max_peers = 4
min_peers = 1
multi_peer_fetch = false
discover_enable = false
discover_tree_urls = []
node_discovery_persist = false
progress_log_interval = 1

[http]
host = "127.0.0.1"
port = {http}

[rpc]
host = "127.0.0.1"
port = {rpc}
chain_id = {id}

[grpc]
host = "127.0.0.1"
port = {grpc}

[metrics]
host = "127.0.0.1"
port = {metrics}

[storage]
write_buffer_size_mb = 2
max_open_files = 32
block_cache_mb = 64

[vm]
support_constant = true
estimate_energy = true
save_internal_tx = true
save_featured_internal_tx = true
parallel_exec = false
pipelined_apply = false

[index]
enable = true
capture_native = true
capture_trc20 = true
capture_logs = true

[index.archive]
enabled = true
mode = "rolling"
retain_blocks = 100000

[index.firehose]
enable = true
retain_mb = 1024

[index.firehose.history]
enable = true
status_port = {status}

[sim]
enabled = true
"#,
        data = path(node.name),
        manifest = path("profile.json"),
        peers = peers.join(", "),
        p2p = node.p2p(),
        http = node.http,
        rpc = node.json_rpc(),
        grpc = node.grpc(),
        metrics = node.metrics(),
        status = node.status(),
    )
}

/// For its owner alone: there are keys in it.
fn make_directory(root: &Path) -> Result<()> {
    let mut directory = std::fs::DirBuilder::new();
    directory.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut directory, 0o700);
    Ok(directory.create(root)?)
}
fn put(root: &Path, name: &str, text: &str) -> Result<()> {
    let mut file = std::fs::OpenOptions::new();
    file.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut file, 0o600);
    Ok(file.open(root.join(name))?.write_all(text.as_bytes())?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(root: &Path) -> Options {
        Options { root: root.join("net"), ports: 19_100, id: None, parameters: None }
    }

    #[test]
    fn a_network_is_made_whole_and_never_over_another() {
        let temp = tempfile::tempdir().unwrap();
        let options = options(temp.path());
        let made = create(&options).unwrap();
        assert!((1_000_000_000..=i32::MAX as u64).contains(&made.id));
        assert_eq!(made.nodes.iter().map(|n| (n.name, n.http)).collect::<Vec<_>>(), [("producer", 19_100), ("follower-a", 19_120), ("follower-b", 19_140)]);

        let accounts: BTreeMap<String, BTreeMap<String, String>> = serde_json::from_slice(&std::fs::read(&made.accounts).unwrap()).unwrap();
        assert_eq!(accounts.len(), 27 + 1 + FUNDED.len());
        for node in &made.nodes {
            let config = crate::NodeConfig::from_file(&node.settings).unwrap();
            // Its own ledger, made of the profile: it would start.
            let profile = super::super::validate_config(&config).unwrap();
            assert_eq!(profile.chain_id, made.id);
            // Mainnet's parameters, and its totals with a real stake behind them.
            assert_eq!(profile.parameters["TOTAL_ENERGY_LIMIT"], 180_000_000_000);
            assert_eq!(profile.parameters["ADAPTIVE_RESOURCE_LIMIT_TARGET_RATIO"], 14_400);
            assert!(profile.parameters["TOTAL_ENERGY_WEIGHT"] > 1_000_000_000);
            assert_eq!(config.witness.is_some(), node.name == "producer");
            let again = initialize(&config).unwrap_err().to_string();
            assert!(again.contains("refusing to overwrite"), "{again}");
            let peers: Vec<_> = made.nodes.iter().filter(|n| n.name != node.name).map(|n| format!("127.0.0.1:{}", n.p2p())).collect();
            assert_eq!(config.p2p.peers, peers);
            if node.name == "producer" {
                assert_eq!(super::super::witness_identities(&config).unwrap().len(), 27);
            }
        }
        let treasury = &accounts["treasury"];
        let key: [u8; 32] = hex::decode(&treasury["key"]).unwrap().try_into().unwrap();
        let address = tron_wallet::address_from_private(&key).unwrap();
        assert_eq!((tron_wallet::address_to_base58(&address), hex::encode(address.as_bytes())), (treasury["address"].clone(), treasury["hex"].clone()));

        #[cfg(unix)]
        for file in ["", "accounts.json", "witness-keys.json"] {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(options.root.join(file)).unwrap().permissions().mode();
            assert_eq!(mode & 0o077, 0, "{file} is for its owner alone");
        }
        let Err(refused) = create(&options) else { panic!("made over another") };
        assert!(refused.to_string().contains("not empty"), "{refused}");
    }

    #[test]
    fn a_rule_this_node_does_not_know_is_an_error_once_it_is_in_force() {
        let mut told: Told = serde_json::from_str(MAINNET).unwrap();
        let known = told.stored().unwrap();
        told.parameters.push(Parameter { key: "getAllowOfAnotherAge".into(), value: 0 });
        assert_eq!(told.stored().unwrap(), known);
        told.parameters.last_mut().unwrap().value = 1;
        assert!(told.stored().unwrap_err().to_string().contains("getAllowOfAnotherAge"));
    }

    #[test]
    fn wrong_ports_and_ids_are_refused_before_anything_is_written() {
        let temp = tempfile::tempdir().unwrap();
        for ports in [80, u16::MAX - LAST_PORT + 1] {
            assert!(create(&Options { ports, ..options(temp.path()) }).is_err(), "{ports}");
        }
        for id in [1, 11_111, 201_910_292, 999_999_999, i32::MAX as u64 + 1] {
            assert!(create(&Options { id: Some(id), ..options(temp.path()) }).is_err(), "{id}");
        }
        assert!(!temp.path().join("net").exists());
    }
}

//! `snapshot.sh` against a server of small archives: what it does when the
//! download breaks off, when a newer snapshot appears meanwhile, when there is
//! nothing to fetch and when what it fetched is no good.
// The private-network build refuses to start without a private profile.
#![cfg(not(feature = "private-network"))]

use std::collections::HashMap;
use std::io::{Read, Seek, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

use tron_chainbase::DynamicPropertiesStore;
use tron_node::storage::OpenedStores;

const NODE: &str = env!("CARGO_BIN_EXE_tron-node");
const FILE: &str = "LiteFullNode_output-directory.tgz";

#[derive(Default)]
struct Served {
    files: HashMap<String, Vec<u8>>,
    /// How many bytes of an archive the next answers give before they break off.
    cuts: Vec<usize>,
    /// An archive that was named with its size is given as an empty one.
    empty: bool,
    /// How many bytes less than there are is an archive named with.
    short: usize,
    /// The ranges archives were asked for: the path and the first byte.
    ranges: Vec<(String, usize)>,
}

#[derive(Clone)]
struct Server {
    address: SocketAddr,
    served: Arc<Mutex<Served>>,
}

impl Server {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let server = Self { address: listener.local_addr().unwrap(), served: Arc::default() };
        let served = server.served.clone();
        std::thread::spawn(move || {
            for connection in listener.incoming() {
                answer(connection.unwrap(), &mut served.lock().unwrap());
            }
        });
        server
    }

    /// An archive with its checksum, `sum` where it is to be a wrong one.
    fn put(&self, day: &str, archive: &[u8], sum: Option<&str>) {
        let sum = sum.map_or_else(|| md5(archive), str::to_owned);
        let mut served = self.served.lock().unwrap();
        served.files.insert(format!("/{day}/{FILE}"), archive.to_vec());
        served.files.insert(format!("/{day}/{FILE}.md5sum"), format!("{sum}  {FILE}\n").into_bytes());
    }

    fn list(&self, days: &[&str]) {
        let rows: String = days.iter().map(|day| format!("<a href=\"{day}/\">{day}/</a>\n")).collect();
        self.served.lock().unwrap().files.insert("/".into(), rows.into_bytes());
    }

    fn cut(&self, after: &[usize]) {
        self.served.lock().unwrap().cuts = after.to_vec();
    }
}

fn answer(mut connection: TcpStream, served: &mut Served) {
    let mut request = Vec::new();
    let mut byte = [0];
    while !request.ends_with(b"\r\n\r\n") {
        if connection.read(&mut byte).unwrap_or(0) == 0 {
            return;
        }
        request.push(byte[0]);
    }
    let request = String::from_utf8(request).unwrap();
    let mut words = request.split(' ');
    let (method, path) = (words.next().unwrap(), words.next().unwrap());
    let range = request.lines().find_map(|line| line.strip_prefix("Range: bytes="));
    let first: usize = range.map_or(0, |range| range.trim_end_matches('-').parse().unwrap());
    let Some(file) = served.files.get(path) else {
        let _ = connection.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 4\r\nConnection: close\r\n\r\ngone");
        return;
    };
    if first > 0 && first >= file.len() {
        let _ = connection.write_all(b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        return;
    }
    let status = if first > 0 {
        format!("206 Partial Content\r\nContent-Range: bytes {first}-{}/{}", file.len() - 1, file.len())
    } else {
        "200 OK".into()
    };
    let mut body = &file[first..];
    let mut size = body.len();
    match (method, path.ends_with(FILE)) {
        ("HEAD", archive) => {
            size -= if archive { served.short } else { 0 };
            body = &[];
        }
        (_, true) => {
            served.ranges.push((path.to_owned(), first));
            if served.empty {
                (body, size) = (&[], 0);
            } else if !served.cuts.is_empty() {
                body = &body[..served.cuts.remove(0).min(body.len())];
            }
        }
        _ => {}
    }
    let head = format!("HTTP/1.1 {status}\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n");
    // The script may have left meanwhile.
    let _ = connection.write_all(&[head.as_bytes(), body].concat());
}

/// What a line of the shell prints, given these bytes to read. Here too the second of
/// two tools is what macOS has.
fn shell(line: &str, input: &[u8]) -> String {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(input).unwrap();
    file.rewind().unwrap();
    let told = Command::new("bash").args(["-c", line]).stdin(file).output().unwrap();
    assert!(told.status.success(), "{line}: {}", String::from_utf8_lossy(&told.stderr));
    String::from_utf8(told.stdout).unwrap().trim().to_owned()
}

fn md5(bytes: &[u8]) -> String {
    shell("md5sum 2>/dev/null || md5", bytes)[..32].to_owned()
}

/// Two snapshots of a chain that has its genesis block alone. The second tells of
/// a head it does not have, as a copy of a running node may.
fn snapshots(at: &Path) -> [Vec<u8>; 2] {
    let run = |arguments: &[&str]| {
        let done = Command::new(NODE).args(arguments).current_dir(at).env("TRON_LOG_FILE", "off").output().unwrap();
        assert!(done.status.success(), "{arguments:?}: {}", String::from_utf8_lossy(&done.stderr));
    };
    run(&["init", "--data-dir", "source"]);
    ["whole.tar.gz", "torn.tar.gz"].map(|name| {
        run(&["export-snapshot", "--data-dir", "source", "--to", name]);
        let stores = OpenedStores::open(&at.join("source")).unwrap();
        DynamicPropertiesStore::new(stores.dyn_props.clone()).save_latest_block_header_number(9);
        std::fs::read(at.join(name)).unwrap()
    })
}

#[test]
fn a_snapshot_is_fetched_whole_checked_and_imported() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path();
    std::fs::copy(concat!(env!("CARGO_MANIFEST_DIR"), "/../../snapshot.sh"), at.join("snapshot.sh")).unwrap();
    std::os::unix::fs::symlink(NODE, at.join("tron-node")).unwrap();
    let server = Server::start();
    let run = |network: &str, data: &str| -> Output {
        Command::new("bash")
            .args(["snapshot.sh", network, data])
            .current_dir(at)
            .env("SNAPSHOT_SOURCE", format!("http://{}", server.address))
            .env("NO_PROXY", "*")
            .env("TRON_LOG_FILE", "off")
            .output()
            .unwrap()
    };
    let refused = |network: &str, data: &str, why: &str| {
        let done = run(network, data);
        let told = String::from_utf8_lossy(&done.stderr);
        assert!(!done.status.success(), "{told}");
        assert!(told.contains(why), "{told}");
        assert!(!at.join(data).join("database").exists(), "nothing to start from");
    };
    let [archive, torn] = snapshots(at);
    let half = archive.len() / 2;

    // Nothing there at all.
    refused("mainnet", "a", "no snapshot found");

    // The newest is still being uploaded: it has no checksum yet.
    let days = ["backup20260101", "backup20260102", "backup20260103"];
    server.put(days[0], b"an old one", None);
    server.put(days[1], &archive, None);
    server.list(&days);
    // The download breaks off, and then the server gives nothing any more.
    server.cut(&[half, 0]);
    refused("mainnet", "a", "the same command goes on with it");
    // Meanwhile the newer one is whole. The one that was begun is finished.
    server.put(days[2], b"a newer one", None);
    let kept = at.join("a/download").join(format!("mainnet-{}", days[1]));
    std::fs::write(kept.join("other.txt"), "somebody else's").unwrap();
    let done = run("mainnet", "a");
    assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));
    let path = format!("/{}/{FILE}", days[1]);
    assert_eq!(server.served.lock().unwrap().ranges, [(path.clone(), 0), (path.clone(), half), (path, half)]);
    assert!(at.join("a/database/account").exists());
    assert!(!kept.join(FILE).exists(), "the archive is not needed any more");
    assert!(kept.join("other.txt").exists(), "nothing but the archive is deleted");
    let again = run("mainnet", "a");
    assert!(String::from_utf8_lossy(&again.stderr).contains("has a database already"));

    // An answer without a fault that brings nothing is not asked for again and again.
    server.put(days[2], &archive, None);
    server.served.lock().unwrap().empty = true;
    refused("mainnet", "b", "the same command goes on with it");
    assert_eq!(server.served.lock().unwrap().ranges.len(), 4);
    server.served.lock().unwrap().empty = false;
    // Not of the size that was named, or not what its checksum says: it is not kept,
    // for it would never become right.
    let kept = format!("b/download/mainnet-{}", days[2]);
    for (short, sum) in [(2, None), (0, Some("00000000000000000000000000000000"))] {
        server.put(days[2], &archive, sum);
        server.served.lock().unwrap().short = short;
        refused("mainnet", "b", "did not agree with its size or checksum");
        assert!(!at.join(&kept).join(FILE).exists());
    }
    // The one that was begun is on the server no more.
    server.served.lock().unwrap().files.remove(&format!("/{}/{FILE}", days[2]));
    refused("mainnet", "b", &format!("delete {kept} and start again"));
    // Whole, but no snapshot: the script ends with the import's failure.
    server.put(days[2], b"no archive", None);
    refused("mainnet", "b", "import failed");
    // A snapshot whose stores disagree is no base to start from either.
    server.put(days[2], &torn, None);
    let done = run("mainnet", "d");
    assert!(!done.status.success());
    assert!(String::from_utf8_lossy(&done.stderr).contains("INCONSISTENCY"));

    // Nile has no list: today's, or else that of the day before.
    let yesterday = shell("date -u -d yesterday +backup%Y%m%d 2>/dev/null || date -u -v-1d +backup%Y%m%d", &[]);
    server.put(&yesterday, &archive, None);
    let done = run("nile", "c");
    assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));
    assert!(at.join("c/database/account").exists());
    assert!(!at.join("c/download").exists());
}

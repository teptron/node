//! A data directory is worked in by one process at a time, and an import never
//! clears what it reads from.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{Error, ErrorKind, Result};
use std::path::{Path, PathBuf};

/// The right to work in a data directory: held by a running node, by a command
/// that opens its stores, by an import and by a conversion. It is a lock on the
/// file `.lock` in it. The file stays, but the lock ends with the process, however
/// that ends. Who only reads the stores needs none.
#[derive(Debug)]
pub struct DataDirLock {
    file: File,
}

impl Drop for DataDirLock {
    /// To close the file is not enough: a child process that is being started by another thread has a copy
    /// of it until it runs its own program, and the lock would stay as long.
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

impl DataDirLock {
    /// Makes `data_dir` if there is none. Does not wait for another process.
    pub fn take(data_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(data_dir)?;
        let file = OpenOptions::new().create(true).truncate(false).write(true).open(data_dir.join(".lock"))?;
        match file.try_lock() {
            Ok(()) => Ok(Self { file }),
            Err(TryLockError::WouldBlock) => {
                Err(Error::new(ErrorKind::WouldBlock, format!("another process works in {data_dir:?}, a node or an import")))
            }
            Err(TryLockError::Error(e)) => Err(e),
        }
    }
}

/// The locks of [`lock_stores`].
#[derive(Debug, Default)]
pub struct StoreLocks(Vec<File>);

impl Drop for StoreLocks {
    /// As that of [`DataDirLock`].
    fn drop(&mut self) {
        for file in &self.0 {
            let _ = lock_as_rocksdb_does(file, libc::F_UNLCK as _);
        }
    }
}

/// Takes the lock RocksDB itself has on each store in `database`, until they are
/// dropped: a node that knows nothing of [`DataDirLock`] has them, and
/// cannot open the stores meanwhile. An error names a store that is open.
///
/// Not for a store this process has open: its own lock would end here.
pub fn lock_stores(database: &Path) -> Result<StoreLocks> {
    let mut held = StoreLocks::default();
    let stores = match std::fs::read_dir(database) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(held),
        stores => stores?,
    };
    for store in stores {
        let store = store?.path();
        let file = match OpenOptions::new().read(true).write(true).open(store.join("LOCK")) {
            // No store, or one never opened.
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => continue,
            file => file?,
        };
        match lock_as_rocksdb_does(&file, libc::F_WRLCK as _) {
            Ok(()) => held.0.push(file),
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::PermissionDenied) => {
                return Err(Error::new(ErrorKind::WouldBlock, format!("{store:?} is open in another process: stop it first")));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(held)
}

fn lock_as_rocksdb_does(file: &File, kind: libc::c_short) -> Result<()> {
    use std::os::fd::AsRawFd;
    // Of the open file where there is such a lock: it does not end when somebody
    // else in this process closes the file.
    #[cfg(target_os = "linux")]
    let command = libc::F_OFD_SETLK;
    #[cfg(not(target_os = "linux"))]
    let command = libc::F_SETLK;
    // SAFETY: `flock` is a plain C struct for which zeros are valid (from the
    // start to the end of the file), and the descriptor is open.
    let locked = unsafe {
        let mut whole: libc::flock = std::mem::zeroed();
        whole.l_type = kind;
        whole.l_whence = libc::SEEK_SET as _;
        libc::fcntl(file.as_raw_fd(), command, &whole)
    };
    if locked == -1 {
        return Err(Error::last_os_error());
    }
    Ok(())
}

/// Why nothing can be read from a source while other places are cleared.
#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    #[error("{entry:?} of the source is {place:?}, lies in it or around it or leads through it, and that is cleared or replaced")]
    Cleared { entry: PathBuf, place: PathBuf },
    #[error("{entry:?} leads into the source itself, which is not left where it is: use {instead}")]
    Itself { entry: PathBuf, instead: &'static str },
    #[error("{0:?} of the source leads in a circle")]
    Circle(PathBuf),
    #[error("{0:?} of the source cannot be read: {1}")]
    Io(PathBuf, Error),
}

/// That nothing `source` is read from is one of `places`, lies in it or lies
/// around it: the source itself, and whatever a link anywhere in it leads to,
/// be it a store or one file. Nor may the way there lead through a place, for
/// it is cut when that is cleared. Gives the links by their names in `source`,
/// each before those behind it; the system can follow them by these names.
/// Reads no file.
///
/// A place that is a link counts with what it leads to, one that is not there
/// with its name.
///
/// If the source is moved or deleted, `instead` names the option that leaves it
/// where it is: without that, no link may lead into the source or through it.
pub fn links_of(
    source: &Path,
    places: &[PathBuf],
    instead: Option<&'static str>,
) -> std::result::Result<Vec<PathBuf>, SourceError> {
    links_and_homes_of(source, places, instead).map(|(links, _)| links)
}

/// The links as [`links_of`] gives them, and every directory in whose `database`
/// the source lies or anything a link in it leads to: whoever reads the stores of a
/// data directory has to know what else is in it.
pub fn links_and_homes_of(
    source: &Path,
    places: &[PathBuf],
    instead: Option<&'static str>,
) -> std::result::Result<(Vec<PathBuf>, BTreeSet<PathBuf>), SourceError> {
    let mut cleared = Vec::new();
    for place in places {
        let named = place.parent().and_then(|dir| dir.canonicalize().ok()).zip(place.file_name());
        cleared.extend(named.map(|(dir, name)| (dir.join(name), place)));
        cleared.extend(place.canonicalize().ok().map(|real| (real, place)));
    }
    let mut walk = Walk { cleared, itself: None, within: Vec::new(), links: Vec::new(), homes: Default::default() };
    match std::fs::metadata(source) {
        // Whoever reads it says so.
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Default::default()),
        found => found.map_err(|e| SourceError::Io(source.to_path_buf(), e))?,
    };
    let path = std::path::absolute(source).map_err(|e| SourceError::Io(source.to_path_buf(), e))?;
    let real = walk.resolve(source, Path::new("/"), &path)?;
    walk.itself = instead.map(|instead| (real.clone(), instead));
    walk.look_at(source, &real)?;
    Ok((walk.links, walk.homes.into_inner()))
}

/// Where following a path ends in any case. How many links are too many is for
/// the system to say.
const MOST_LINKS: usize = 40;

struct Walk<'a> {
    cleared: Vec<(PathBuf, &'a PathBuf)>,
    /// The source and what to use instead, if it does not stay where it is.
    itself: Option<(PathBuf, &'static str)>,
    /// The directories being walked, one for each link that was followed.
    within: Vec<PathBuf>,
    links: Vec<PathBuf>,
    /// Where a `database` was on the way.
    homes: RefCell<BTreeSet<PathBuf>>,
}

impl Walk<'_> {
    /// Where `path` leads from the real directory `at`. Goes name by name, as the
    /// system does, and looks at each on the way: the end alone does not tell
    /// what the way there needs. `entry` is what an error names.
    fn resolve(&self, entry: &Path, at: &Path, path: &Path) -> std::result::Result<PathBuf, SourceError> {
        use std::path::Component;
        let io = |e| SourceError::Io(entry.to_path_buf(), e);
        let names = |path: &Path| -> Vec<PathBuf> {
            path.components().rev().map(|name| PathBuf::from(name.as_os_str())).collect()
        };
        let (mut at, mut ahead, mut links) = (at.to_path_buf(), names(path), 0);
        while let Some(name) = ahead.pop() {
            match name.components().next() {
                Some(Component::Normal(_)) => {}
                Some(Component::ParentDir) => {
                    std::fs::symlink_metadata(at.join(name)).map_err(io)?;
                    at.pop();
                    continue;
                }
                Some(Component::RootDir) => {
                    at = name;
                    continue;
                }
                _ => continue,
            }
            let next = at.join(&name);
            if let Some((_, place)) = self.cleared.iter().find(|(place, _)| next.starts_with(place)) {
                return Err(SourceError::Cleared { entry: entry.to_path_buf(), place: place.to_path_buf() });
            }
            if let Some((_, instead)) = self.itself.as_ref().filter(|(source, _)| next.starts_with(source)) {
                return Err(SourceError::Itself { entry: entry.to_path_buf(), instead });
            }
            if name.as_os_str() == "database" {
                self.homes.borrow_mut().insert(at.clone());
            }
            if !std::fs::symlink_metadata(&next).map_err(io)?.is_symlink() {
                at = next;
                continue;
            }
            links += 1;
            if links > MOST_LINKS {
                return Err(SourceError::Circle(entry.to_path_buf()));
            }
            ahead.extend(names(&std::fs::read_link(&next).map_err(io)?));
        }
        Ok(at)
    }

    /// `entry` leads to `real`.
    fn look_at(&mut self, entry: &Path, real: &Path) -> std::result::Result<(), SourceError> {
        // What lies in a place was seen on the way.
        if let Some((_, place)) = self.cleared.iter().find(|(place, _)| place.starts_with(real)) {
            return Err(SourceError::Cleared { entry: entry.to_path_buf(), place: place.to_path_buf() });
        }
        if self.within.iter().any(|dir| dir.starts_with(real)) {
            return Err(SourceError::Circle(entry.to_path_buf()));
        }
        if real.is_dir() {
            self.within.push(real.to_path_buf());
            self.walk(entry, real)?;
            self.within.pop();
        }
        Ok(())
    }

    /// `dir` is the real path of what is called `named` in the source.
    fn walk(&mut self, named: &Path, dir: &Path) -> std::result::Result<(), SourceError> {
        let io = |path: &Path, e| SourceError::Io(path.to_path_buf(), e);
        for entry in std::fs::read_dir(dir).map_err(|e| io(named, e))? {
            let entry = entry.map_err(|e| io(named, e))?;
            let named = named.join(entry.file_name());
            let kind = entry.file_type().map_err(|e| io(&named, e))?;
            if kind.is_symlink() {
                // That it leads nowhere is said before all else.
                std::fs::metadata(&named).map_err(|e| io(&named, e))?;
                let to = std::fs::read_link(entry.path()).map_err(|e| io(&named, e))?;
                let real = self.resolve(&named, dir, &to)?;
                self.links.push(named.clone());
                // From here on the walk is in `dir`, as far as circles go.
                let before = std::mem::replace(self.within.last_mut().expect("walking"), dir.to_path_buf());
                self.look_at(&named, &real)?;
                *self.within.last_mut().expect("walking") = before;
            } else if kind.is_dir() {
                self.walk(&named, &entry.path())?;
            }
        }
        Ok(())
    }
}

/// Makes a directory for this run alone: `name` in `parent`, with what no other
/// run has.
pub fn own_dir(parent: &Path, name: &str) -> Result<PathBuf> {
    std::fs::create_dir_all(parent)?;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    let dir = parent.join(format!("{name}-{}-{}", std::process::id(), now.as_nanos()));
    std::fs::create_dir(&dir)?;
    Ok(dir)
}

/// Under these names imports and conversions keep in the data directory what
/// they have not finished.
pub const UNFINISHED: [&str; 4] = [".live-import", ".live-import-cache", ".snapshot-extract", ".snapshot-convert-stage"];

/// What runs that were killed left in `data_dir`. It only takes room, but whose
/// it is cannot be told, so it is named and not deleted.
pub fn leftovers(data_dir: &Path) -> Vec<PathBuf> {
    let entries = std::fs::read_dir(data_dir).into_iter().flatten().flatten();
    let unfinished = |path: &PathBuf| {
        let name = path.file_name().and_then(|name| name.to_str()).unwrap_or_default();
        UNFINISHED.iter().any(|start| name.starts_with(start))
    };
    entries.map(|entry| entry.path()).filter(unfinished).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_data_directory_has_one_lock() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        let first = DataDirLock::take(&data_dir).unwrap();
        assert!(DataDirLock::take(&data_dir).unwrap_err().to_string().contains("works in"));
        drop(first);
        assert!(data_dir.join(".lock").exists());
        DataDirLock::take(&data_dir).unwrap();
    }

    /// A child process has such a copy from its fork until it runs its program.
    #[test]
    fn a_data_directory_is_free_though_its_lock_file_is_open_elsewhere() {
        let dir = tempfile::tempdir().unwrap();
        let held = DataDirLock::take(dir.path()).unwrap();
        let _copy = held.file.try_clone().unwrap();
        assert!(DataDirLock::take(dir.path()).is_err());
        drop(held);
        DataDirLock::take(dir.path()).unwrap();
    }

    #[test]
    fn stores_are_free_though_their_lock_files_are_open_elsewhere() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("account");
        drop(crate::RocksDbBackend::open(&path).unwrap());
        let held = lock_stores(dir.path()).unwrap();
        let _copy = held.0[0].try_clone().unwrap();
        assert!(crate::RocksDbBackend::open(&path).is_err());
        drop(held);
        crate::RocksDbBackend::open(&path).unwrap();
    }

    #[test]
    fn a_store_that_is_open_is_named() {
        let dir = tempfile::tempdir().unwrap();
        assert!(lock_stores(&dir.path().join("none")).unwrap().0.is_empty());
        std::fs::write(dir.path().join("a file"), b"").unwrap();
        let open = |name: &str| crate::RocksDbBackend::open(dir.path().join(name)).unwrap();
        drop(open("closed"));
        assert_eq!(lock_stores(dir.path()).unwrap().0.len(), 1);
        let _held = open("account");
        assert!(lock_stores(dir.path()).unwrap_err().to_string().contains("account"));
    }

    #[test]
    fn whoever_only_reads_is_not_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("account");
        drop(crate::RocksDbBackend::open(&path).unwrap());
        let _node = DataDirLock::take(dir.path()).unwrap();
        let _stores = lock_stores(dir.path()).unwrap();
        crate::RocksDbBackend::open_read_only(&path).unwrap();
        crate::RocksDbBackend::open_as_secondary(&path, dir.path().join("secondary")).unwrap();
        assert!(crate::RocksDbBackend::open(&path).is_err());
    }

    #[test]
    fn a_source_is_seen_in_and_around_a_place_and_through_a_link() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name);
        let link = |to: &str, from: &str| std::os::unix::fs::symlink(at(to), at(from)).unwrap();
        for name in ["data/database/account", "data/databases", "other/index", "one/store", "two/store", "three", "four/store", "five", "six", "eight"] {
            std::fs::create_dir_all(at(name)).unwrap();
        }
        link("other/index", "data/index");
        // One link to a place, one through another link, one to somewhere else.
        link("data/database/account", "one/store/link");
        link("one", "two/store/link");
        link("five", "three/link");
        std::os::unix::fs::symlink("../store", at("four/store/link")).unwrap();
        // Through a place to somewhere else: by a link, as the source, by `..`.
        link("five", "data/database/out");
        link("data/database/out", "six/link");
        link("data/database/out", "seven");
        link("data/database/../databases", "eight/link");
        let places = [at("data/database"), at("data/index"), at("data/archive")];
        for (source, place) in [
            ("data/database", Some(0)),
            ("data/database/account", Some(0)),
            ("data", Some(0)),
            ("other", Some(1)),
            ("other/index", Some(1)),
            ("one", Some(0)),
            ("two", Some(0)),
            ("six", Some(0)),
            ("seven", Some(0)),
            ("eight", Some(0)),
            ("three", None),
            ("data/databases", None),
            ("nothing", None),
        ] {
            match (links_of(&at(source), &places, None), place) {
                (Err(SourceError::Cleared { place, .. }), Some(i)) => assert_eq!(place, places[i as usize], "{source}"),
                (Ok(links), None) => assert_eq!(links.len(), usize::from(source == "three"), "{source}"),
                (found, _) => panic!("{source}: {found:?}"),
            }
        }
        // Around a place that is not there yet.
        assert!(matches!(links_of(&at("data"), &places[2..], None), Err(SourceError::Cleared { .. })));
        assert!(matches!(links_of(&at("four"), &places, None), Err(SourceError::Circle(_))));
        link("nowhere", "five/link");
        assert!(matches!(links_of(&at("three"), &places, None), Err(SourceError::Io(path, _)) if path.ends_with("three/link/link")));
    }

    #[test]
    fn what_the_system_does_not_open_is_refused() {
        for (what, links, end, opens) in [
            ("a slash after a file", 1, "/", false),
            ("a dot after a file", 1, "/.", false),
            ("40 links", 40, "", true),
            ("41 links", 41, "", false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let at = |name: &str| dir.path().join(name);
            std::fs::create_dir_all(at("source/store")).unwrap();
            std::fs::write(at("file"), b"").unwrap();
            let mut to = format!("{}{end}", at("file").display());
            for i in 1..links {
                std::os::unix::fs::symlink(&to, at(&format!("link-{i}"))).unwrap();
                to = at(&format!("link-{i}")).display().to_string();
            }
            std::os::unix::fs::symlink(&to, at("source/store/table")).unwrap();
            assert_eq!(std::fs::metadata(at("source/store/table")).is_ok(), opens, "{what}");
            let found = links_of(&at("source"), &[], None);
            assert_eq!(found.is_ok(), opens, "{what}: {found:?}");
            // One link more, in the way to the source.
            std::os::unix::fs::symlink(at("source"), at("by-link")).unwrap();
            assert!(links_of(&at("by-link"), &[], None).is_err(), "{what}, by a link");
        }
    }

    #[test]
    fn a_path_is_followed_as_the_system_does() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let at = |name: &str| root.join(name);
        for name in ["a/deep/er", "b", "source/store", "source/other"] {
            std::fs::create_dir_all(at(name)).unwrap();
        }
        std::fs::write(at("a/file"), b"").unwrap();
        for (to, from) in [
            ("../a/deep/er", "b/relative"),
            // The parent of where the link leads, not of the link.
            ("relative/../../file", "b/behind"),
            ("behind", "b/chain"),
            (".", "b/here"),
            ("two", "b/one"),
            ("one", "b/two"),
            ("nothing", "b/dangling"),
            ("../a/file/../deep", "b/through-a-file"),
        ] {
            std::os::unix::fs::symlink(to, at(from)).unwrap();
        }
        std::os::unix::fs::symlink(at("b/relative"), at("b/absolute")).unwrap();
        let walk = Walk { cleared: Vec::new(), itself: None, within: Vec::new(), links: Vec::new(), homes: Default::default() };
        let follow = |path: &str| walk.resolve(Path::new("entry"), &at("b"), Path::new(path));
        for (path, real) in [
            ("relative", "a/deep/er"),
            ("absolute", "a/deep/er"),
            ("absolute/..", "a/deep"),
            ("behind", "a/file"),
            ("chain", "a/file"),
            ("here/here/relative/", "a/deep/er"),
            ("../b/./behind", "a/file"),
        ] {
            assert_eq!(follow(path).unwrap(), at(real), "{path}");
            assert_eq!(at("b").join(path).canonicalize().unwrap(), at(real), "{path}");
        }
        assert_eq!(follow("/..").unwrap(), Path::new("/"));
        assert!(matches!(follow("one"), Err(SourceError::Circle(_))));
        assert!(matches!(follow("dangling"), Err(SourceError::Io(_, e)) if e.kind() == ErrorKind::NotFound));
        assert!(matches!(follow("through-a-file"), Err(SourceError::Io(_, e)) if e.kind() == ErrorKind::NotADirectory));

        // One that leads into the source is good only while the source stays.
        std::os::unix::fs::symlink("../../b", at("source/store/out")).unwrap();
        for name in ["relative", "absolute", "behind", "chain", "here", "one", "two", "dangling", "through-a-file"] {
            std::fs::remove_file(at("b").join(name)).unwrap();
        }
        assert_eq!(links_of(&at("source"), &[], Some("another way")).unwrap(), [at("source/store/out")]);
        std::os::unix::fs::symlink(at("source/other"), at("b/back")).unwrap();
        assert_eq!(links_of(&at("source"), &[], None).unwrap().len(), 2);
        let refused = links_of(&at("source"), &[], Some("another way")).unwrap_err().to_string();
        assert!(refused.contains("store/out/back") && refused.contains("use another way"), "{refused}");
    }
}

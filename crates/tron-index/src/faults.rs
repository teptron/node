//! Errors of the disk on order, for tests. A build that is no test has nothing to order them with.

use crate::db::IndexError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Half of an entry is written.
    Append,
    Sync,
    /// The next file is begun and is empty.
    Rotate,
    /// The names of the files are not on the disk.
    Directory,
    /// Nor is that of the directory they are in.
    Parent,
}

/// For the next opens of a log: there is no writer yet that could be told.
#[cfg(any(test, feature = "faults"))]
static AT_OPEN: std::sync::Mutex<Vec<(std::path::PathBuf, Fault)>> = std::sync::Mutex::new(Vec::new());

#[derive(Default)]
pub(crate) struct Faults {
    #[cfg(any(test, feature = "faults"))]
    due: Vec<(Fault, u32)>,
}

impl Faults {
    #[cfg(any(test, feature = "faults"))]
    pub fn add_at_open(dir: &std::path::Path, fault: Fault) {
        AT_OPEN.lock().unwrap().push((dir.into(), fault));
    }

    /// One of those told for the open of this log.
    #[cfg(any(test, feature = "faults"))]
    pub fn at_open(dir: &std::path::Path) -> Self {
        let mut told = AT_OPEN.lock().unwrap();
        let at = told.iter().position(|(of, _)| of == dir);
        Self { due: at.map(|at| (told.remove(at).1, 0)).into_iter().collect() }
    }

    #[cfg(not(any(test, feature = "faults")))]
    pub fn at_open(_: &std::path::Path) -> Self {
        Self::default()
    }

    /// `fault` comes after it could have come `after` times.
    #[cfg(any(test, feature = "faults"))]
    pub fn add(&mut self, fault: Fault, after: u32) {
        self.due.push((fault, after));
    }

    #[cfg(any(test, feature = "faults"))]
    pub fn hit(&mut self, fault: Fault) -> bool {
        let Some(at) = self.due.iter().position(|(due, _)| *due == fault) else { return false };
        if self.due[at].1 > 0 {
            self.due[at].1 -= 1;
            return false;
        }
        self.due.remove(at);
        true
    }

    #[cfg(not(any(test, feature = "faults")))]
    pub fn hit(&mut self, _: Fault) -> bool {
        false
    }

    pub fn error() -> IndexError {
        IndexError::Io("the disk was told to fail".into())
    }
}

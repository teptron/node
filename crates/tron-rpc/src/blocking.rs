//! Keeps reads of the stores off the async workers, and the answers to clients
//! from taking all threads.
//!
//! Every read of a store is a synchronous RocksDB `get`, which may wait for the
//! disk for hundreds of milliseconds while blocks are applied. Inside an
//! `async fn` it would hold a tokio worker that long: the runtime could not poll
//! the accept loop or other connections, and clients with a short timeout would
//! see an empty body. [`tokio::task::block_in_place`] gives the worker's other
//! tasks to another thread for that time.
//!
//! That thread comes from the runtime's blocking pool, which the node's own work
//! uses as well. So only so many answers are worked on at once; the others wait
//! without a thread ([`run_blocking`]). The node's own work asks for no such room
//! ([`run_in_place`]).

use std::sync::OnceLock;

use tokio::sync::Semaphore;

/// Answers worked on at once where no node has set it.
const ANSWERS: usize = 32;

/// Scans worked on at once. One reads up to thousands of blocks and may keep its
/// thread for seconds.
const SCANS: usize = 4;

static ANSWER_ROOM: OnceLock<(usize, Semaphore)> = OnceLock::new();
static SCAN_ROOM: Semaphore = Semaphore::const_new(SCANS);

/// Leaves half of the runtime's blocking threads to the node. To be called before
/// the first answer; the limit is one for the process and does not change later.
pub fn limit_answers(max_blocking_threads: usize) {
    let answers = (max_blocking_threads / 2).max(1);
    let _ = ANSWER_ROOM.set((answers, Semaphore::new(answers)));
}

fn answer_room() -> &'static (usize, Semaphore) {
    ANSWER_ROOM.get_or_init(|| (ANSWERS, Semaphore::new(ANSWERS)))
}

/// How many answers are worked on at once.
pub(crate) fn answers() -> usize {
    answer_room().0
}

/// Work on an answer: waits until there is room for one more, then runs `f` here.
///
/// It always gives way once before that. Only then does the server look at the
/// connection, and drops a chain of calls whose client has left.
pub async fn run_blocking<F, T>(f: F) -> T
where
    F: FnOnce() -> T,
{
    tokio::task::yield_now().await;
    let _place = answer_room().1.acquire().await.expect("never closed");
    run_in_place(f)
}

/// [`run_blocking`] for an answer that may read hundreds of blocks.
pub async fn run_scan<F, T>(f: F) -> T
where
    F: FnOnce() -> T,
{
    // The place among the answers comes second: scans that wait take none.
    let _place = SCAN_ROOM.acquire().await.expect("never closed");
    run_blocking(f).await
}

/// Runs `f` at once, whatever the answers do. For the node's own work.
pub fn run_in_place<F, T>(f: F) -> T
where
    F: FnOnce() -> T,
{
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(f),
        // `block_in_place` panics on a current-thread runtime (tests), which has
        // no other thread to give the tasks to; without a runtime there are none.
        _ => f(),
    }
}

#[cfg(test)]
mod tests {
    use super::{run_blocking, run_in_place};

    #[test]
    fn runs_inline_without_a_runtime() {
        // No tokio runtime active: must not panic, just runs the closure.
        assert_eq!(run_in_place(|| 41 + 1), 42);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn runs_inline_on_current_thread_runtime() {
        // `block_in_place` would panic here; the helper must fall back.
        assert_eq!(run_blocking(|| "ok").await, "ok");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn offloads_on_multi_thread_runtime() {
        // On a multi-threaded runtime the closure still returns its
        // value; the offload is transparent to the caller.
        assert_eq!(run_blocking(|| 7).await, 7);
    }
}

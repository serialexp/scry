//! Asking again when the object store is slow to answer.
//!
//! Now and then an S3-compatible store leaves one request without an answer
//! for tens of seconds, while it answers others for the same object in some
//! 100 ms. A query makes hundreds of reads and is as slow as the slowest of
//! them. [`Hedge::read`] therefore repeats a read that takes much longer than
//! usual, and returns whichever answer comes first.
//!
//! A store that is slow as a whole must not get much more work for it, nor
//! may this process hold much more memory:
//!
//! - Every read earns a fraction of a repeat ([`READS_PER_REPEAT`]). At most
//!   [`SAVED_REPEATS`] can be saved up, for when several reads stall at once.
//! - The repeats under way at a time are for [`REPEATED_KIB`] at most. Larger
//!   reads are never repeated.
//!
//! Only reads are repeated. Writes are not: which of two would win matters.

use std::future::Future;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use object_store::{path::Path, Error, Result};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;

/// How many reads pay for one repeat, so that repeats add 20% at the most.
const READS_PER_REPEAT: u32 = 5;

/// Repeats that can be saved up.
const SAVED_REPEATS: u32 = 50;

/// How often one read is repeated. A repeat can stall as well.
const MAX_REPEATS: u32 = 2;

/// Data that all repeats under way may be asking for together.
const REPEATED_KIB: usize = 16 * 1024;

/// A read is allowed this much more time per MiB it asks for.
const PER_MIB: Duration = Duration::from_millis(500);

pub(crate) struct Hedge {
    after: Duration,
    /// Reads that have not paid for a repeat yet.
    credit: Mutex<u32>,
    memory: Semaphore,
}

impl Hedge {
    /// Repeat small reads that have no answer `after` this time.
    pub(crate) fn new(after: Duration) -> Self {
        Self {
            after,
            credit: Mutex::new(SAVED_REPEATS * READS_PER_REPEAT),
            memory: Semaphore::new(REPEATED_KIB),
        }
    }

    /// The result of `attempt`, which reads `bytes` of `path` and may be
    /// called more than once.
    pub(crate) async fn read<T, F, Fut>(&self, path: &Path, bytes: u64, attempt: F) -> Result<T>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        self.earn();
        let started = Instant::now();
        let mut attempts = FuturesUnordered::new();
        attempts.push(numbered(0, attempt(), None));

        let mut wait = self.after + PER_MIB.mul_f64(bytes as f64 / (1 << 20) as f64);
        let mut chances = 0;
        let late = tokio::time::sleep(wait);
        tokio::pin!(late);
        loop {
            tokio::select! {
                biased;
                Some((number, result)) = attempts.next() => match result {
                    // The others will not fare better, or there are none.
                    Err(error) if is_answer(&error) || attempts.is_empty() => return Err(error),
                    Err(_) => {}
                    Ok(value) => {
                        if chances > 0 {
                            tracing::info!(
                                %path,
                                bytes,
                                repeat = number,
                                elapsed_ms = started.elapsed().as_millis() as u64,
                                "slow object store read"
                            );
                        }
                        return Ok(value);
                    }
                },
                () = &mut late, if chances < MAX_REPEATS => {
                    chances += 1;
                    if let Some(permit) = self.allow(bytes) {
                        attempts.push(numbered(chances, attempt(), Some(permit)));
                    }
                    wait *= 2;
                    late.as_mut().reset(Instant::now() + wait);
                }
            }
        }
    }

    fn earn(&self) {
        let mut credit = self.credit.lock().unwrap_or_else(PoisonError::into_inner);
        *credit = (*credit + 1).min(SAVED_REPEATS * READS_PER_REPEAT);
    }

    /// Pay for a repeat, if there is enough credit and memory.
    fn allow(&self, bytes: u64) -> Option<SemaphorePermit<'_>> {
        let kib = u32::try_from(bytes.div_ceil(1024)).ok()?;
        let permit = self.memory.try_acquire_many(kib).ok()?;
        let mut credit = self.credit.lock().unwrap_or_else(PoisonError::into_inner);
        *credit = credit.checked_sub(READS_PER_REPEAT)?;
        Some(permit)
    }
}

/// Say which attempt this is, and hold its permit until it is over.
async fn numbered<T>(
    number: u32,
    attempt: impl Future<Output = T>,
    _permit: Option<SemaphorePermit<'_>>,
) -> (u32, T) {
    (number, attempt.await)
}

/// Whether the store has answered, only not with data.
fn is_answer(error: &Error) -> bool {
    !matches!(error, Error::Generic { .. } | Error::JoinError { .. })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    const AFTER: Duration = Duration::from_secs(1);

    fn failure() -> Error {
        Error::Generic {
            store: "test",
            source: "broken".into(),
        }
    }

    fn missing() -> Error {
        Error::NotFound {
            path: "k".into(),
            source: "gone".into(),
        }
    }

    /// Read with attempts that take the given seconds, one after the other,
    /// and say how many were made. An attempt returns its number.
    async fn read(
        hedge: &Hedge,
        bytes: u64,
        attempts: &[(u64, fn(usize) -> Result<usize>)],
    ) -> (Result<usize>, usize) {
        let made = Cell::new(0);
        let result = hedge
            .read(&Path::from("k"), bytes, || {
                let number = made.replace(made.get() + 1);
                let (seconds, result) = attempts[number];
                async move {
                    tokio::time::sleep(Duration::from_secs(seconds)).await;
                    result(number)
                }
            })
            .await;
        (result, made.get())
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_is_repeated_only_when_it_stalls() {
        let hedge = Hedge::new(AFTER);
        let (result, made) = read(&hedge, 1024, &[(0, Ok)]).await;
        assert_eq!((result.unwrap(), made), (0, 1));

        let (result, made) = read(&hedge, 1024, &[(30, Ok), (0, Ok)]).await;
        assert_eq!((result.unwrap(), made), (1, 2));

        // The repeat stalls too.
        let (result, made) = read(&hedge, 1024, &[(30, Ok), (30, Ok), (0, Ok)]).await;
        assert_eq!((result.unwrap(), made), (2, 3));

        // It was slow, but still the first.
        let (result, made) = read(&hedge, 1024, &[(2, Ok), (30, Ok)]).await;
        assert_eq!((result.unwrap(), made), (0, 2));

        // Never more than this, however long it takes.
        let (result, made) = read(&hedge, 1024, &[(300, Ok), (300, Ok), (300, Ok)]).await;
        assert_eq!((result.unwrap(), made), (0, 3));
    }

    #[tokio::test(start_paused = true)]
    async fn large_reads_get_more_time() {
        let hedge = Hedge::new(AFTER);
        let (result, made) = read(&hedge, 8 << 20, &[(4, Ok)]).await;
        assert_eq!((result.unwrap(), made), (0, 1));
        let (result, made) = read(&hedge, 8 << 20, &[(30, Ok), (1, Ok)]).await;
        assert_eq!((result.unwrap(), made), (1, 2));
        // Too much to hold twice.
        let (result, made) = read(&hedge, 17 << 20, &[(300, Ok)]).await;
        assert_eq!((result.unwrap(), made), (0, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_ends_the_read_but_a_failure_waits_for_the_others() {
        let hedge = Hedge::new(AFTER);
        let (result, made) = read(&hedge, 0, &[(0, |_| Err(failure()))]).await;
        assert!(matches!(result, Err(Error::Generic { .. })));
        assert_eq!(made, 1);

        let (result, made) = read(&hedge, 0, &[(30, Ok), (0, |_| Err(missing()))]).await;
        assert!(matches!(result, Err(Error::NotFound { .. })));
        assert_eq!(made, 2);

        let (result, _) = read(&hedge, 0, &[(2, |_| Err(failure())), (2, Ok)]).await;
        assert_eq!(result.unwrap(), 1);

        let fail: fn(usize) -> Result<usize> = |_| Err(failure());
        let (result, made) = read(&hedge, 0, &[(30, fail), (30, fail), (30, fail)]).await;
        assert!(matches!(result, Err(Error::Generic { .. })));
        assert_eq!(made, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn repeats_stay_a_fraction_of_the_reads() {
        let hedge = Hedge::new(AFTER);
        let reads = 1_000;
        let mut repeats = 0;
        for _ in 0..reads {
            let (_, made) = read(&hedge, 1024, &[(300, Ok), (300, Ok), (300, Ok)]).await;
            repeats += made - 1;
        }
        let most = SAVED_REPEATS + reads / READS_PER_REPEAT;
        assert!(repeats > reads as usize / 10, "{repeats}");
        assert!(repeats <= most as usize, "{repeats}");
    }

    #[tokio::test(start_paused = true)]
    async fn repeats_under_way_hold_little_memory() {
        let hedge = Hedge::new(AFTER);
        let stalled = [(30, Ok as fn(usize) -> Result<usize>); 3];
        let reads = (0..10).map(|_| read(&hedge, 4 << 20, &stalled));
        let made: usize = futures::future::join_all(reads)
            .await
            .iter()
            .map(|(_, made)| made - 1)
            .sum();
        assert_eq!(made, 4);

        // Nothing is held on to.
        let (_, made) = read(&hedge, 16 << 20, &[(60, Ok), (0, Ok)]).await;
        assert_eq!(made, 2);
        assert_eq!(hedge.memory.available_permits(), REPEATED_KIB);
    }
}

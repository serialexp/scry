//! Process-wide allocator support for the `scry` multicall binary.
//!
//! The allocator remains owned by the final binary, while this crate provides
//! the allocator type and safe, typed access to jemalloc's pressure controls.

use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

use tikv_jemalloc_ctl::{arenas, epoch, stats, Access, AsName, Mib};

pub use tikv_jemallocator::Jemalloc;

const ARENA_INITIALIZED: &[u8] = b"arena.0.initialized\0";
const ARENA_DIRTY_DECAY: &[u8] = b"arena.0.dirty_decay_ms\0";
const ARENA_MUZZY_DECAY: &[u8] = b"arena.0.muzzy_decay_ms\0";
const THREAD_TCACHE_ENABLED: &[u8] = b"thread.tcache.enabled\0";
const THREAD_ARENA: &[u8] = b"thread.arena\0";

/// The phase in which one jemalloc decay control failed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PurgePhase {
    /// Resolving jemalloc's arena table or MIBs before iterating arenas.
    Setup,
    /// Reading the decay setting before triggering a purge.
    Read,
    /// Writing the setting back, or temporarily enabling immediate decay.
    Trigger,
    /// Restoring a disabled (`-1`) decay setting after a temporary purge.
    Restore,
}

/// Failure from one jemalloc decay control.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DecayControlError {
    /// The jemalloc control name, without its terminating NUL.
    pub control: &'static str,
    /// The operation which failed.
    pub phase: PurgePhase,
    /// The error returned by jemalloc's typed control API.
    pub source: tikv_jemalloc_ctl::Error,
}

impl fmt::Display for DecayControlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "jemalloc {} {:?} failed: {}",
            self.control, self.phase, self.source
        )
    }
}

impl Error for DecayControlError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.source)
    }
}

/// Failures observed while purging dirty and muzzy pages.
///
/// Both controls are attempted across every initialized arena even if one
/// fails, so callers receive the diagnostic from one pressure-purge attempt
/// without skipping later arenas.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PurgeError {
    /// Dirty-page control failure, if any.
    pub dirty: Option<DecayControlError>,
    /// Muzzy-page control failure, if any.
    pub muzzy: Option<DecayControlError>,
}

impl fmt::Display for PurgeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.dirty, self.muzzy) {
            (Some(dirty), Some(muzzy)) => write!(f, "{dirty}; {muzzy}"),
            (Some(error), None) | (None, Some(error)) => error.fmt(f),
            (None, None) => f.write_str("jemalloc purge failed without a control error"),
        }
    }
}

impl Error for PurgeError {}

/// Put the calling thread on one of a few shared arenas, one for each CPU this
/// process may use.
///
/// Left alone, jemalloc gives every new thread its own arena, up to four times
/// the machine's CPU count; it does not see a container's CPU limit. Freed
/// pages go back to the system only while their arena stays in use, so a pool
/// of mostly idle threads that take turns at large jobs ends up holding the
/// peak of nearly every arena: gigabytes for a process using a few megabytes.
/// Shared arenas stay busy, and return what they free. No more threads can run
/// at once than there are CPUs, so this adds little contention.
///
/// Call it at the start of every runtime thread. On failure the thread keeps
/// the arena jemalloc chose, which is safe.
pub fn share_arenas() -> Result<(), tikv_jemalloc_ctl::Error> {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let arena = NEXT.fetch_add(1, Ordering::Relaxed) % shared_arenas()?;
    THREAD_ARENA.name().write(arena as u32)
}

/// How many arenas [`share_arenas`] spreads threads over.
fn shared_arenas() -> Result<usize, tikv_jemalloc_ctl::Error> {
    static ARENAS: OnceLock<usize> = OnceLock::new();
    if let Some(arenas) = ARENAS.get() {
        return Ok(*arenas);
    }
    // Follows the container's CPU limit, unlike jemalloc's own count.
    let cpus = std::thread::available_parallelism().map_or(1, |cpus| cpus.get());
    let existing = arenas::narenas::read()? as usize;
    Ok(*ARENAS.get_or_init(|| cpus.min(existing).max(1)))
}

/// Bytes the program has allocated and not freed. What the process holds beyond
/// this is mostly freed memory that has not been returned to the system.
///
/// Meaningful only where [`Jemalloc`] is the global allocator.
pub fn allocated_bytes() -> Result<u64, tikv_jemalloc_ctl::Error> {
    epoch::advance()?;
    Ok(stats::allocated::read()? as u64)
}

/// Ask jemalloc to purge all currently unused dirty and muzzy pages across
/// every initialized arena.
///
/// Note that jemalloc's `arena.<i>.{dirty,muzzy}_decay_ms` controls do **not**
/// accept `MALLCTL_ARENAS_ALL` (`4096`): passing `4096` indexes past
/// `arenas[MALLOCX_ARENA_LIMIT]`. Instead we advance jemalloc's stats epoch,
/// read `arenas.narenas`, and iterate `0..narenas` over initialized arenas via
/// safe typed MIBs. Writing each arena's current decay value back restarts its
/// decay backlog and purges unused pages; `-1` (decay disabled) is temporarily
/// set to `0` and restored.
pub fn purge_all_arenas() -> Result<(), PurgeError> {
    // Flush the calling thread's tcache back into its arena first so objects
    // dropped immediately before this purge (e.g. cache eviction) are eligible
    // for decay. Ignore errors if tcache is compiled out.
    flush_current_tcache();

    let setup_err = |control: &'static str, source: tikv_jemalloc_ctl::Error| PurgeError {
        dirty: Some(DecayControlError {
            control,
            phase: PurgePhase::Setup,
            source,
        }),
        muzzy: None,
    };

    epoch::advance().map_err(|source| setup_err("epoch", source))?;
    let narenas = arenas::narenas::read().map_err(|source| setup_err("arenas.narenas", source))?;

    let mut init_mib: Mib<[usize; 3]> = ARENA_INITIALIZED
        .name()
        .mib()
        .map_err(|source| setup_err("arena.<i>.initialized", source))?;
    let mut dirty_mib: Mib<[usize; 3]> = ARENA_DIRTY_DECAY
        .name()
        .mib()
        .map_err(|source| setup_err("arena.<i>.dirty_decay_ms", source))?;
    let mut muzzy_mib: Mib<[usize; 3]> = ARENA_MUZZY_DECAY
        .name()
        .mib()
        .map_err(|source| setup_err("arena.<i>.muzzy_decay_ms", source))?;

    let mut first_dirty: Option<DecayControlError> = None;
    let mut first_muzzy: Option<DecayControlError> = None;

    for arena_ind in 0..(narenas as usize) {
        init_mib[1] = arena_ind;
        let initialized: Result<bool, _> = init_mib.read();
        match initialized {
            Ok(false) => continue,
            Ok(true) => {}
            Err(source) => {
                if first_dirty.is_none() {
                    first_dirty = Some(DecayControlError {
                        control: "arena.<i>.initialized",
                        phase: PurgePhase::Read,
                        source,
                    });
                }
                continue;
            }
        }

        dirty_mib[1] = arena_ind;
        if let Err(err) = purge_decay_mib(&dirty_mib, "arena.<i>.dirty_decay_ms") {
            if first_dirty.is_none() {
                first_dirty = Some(err);
            }
        }

        muzzy_mib[1] = arena_ind;
        if let Err(err) = purge_decay_mib(&muzzy_mib, "arena.<i>.muzzy_decay_ms") {
            if first_muzzy.is_none() {
                first_muzzy = Some(err);
            }
        }
    }

    if first_dirty.is_none() && first_muzzy.is_none() {
        Ok(())
    } else {
        Err(PurgeError {
            dirty: first_dirty,
            muzzy: first_muzzy,
        })
    }
}

fn flush_current_tcache() {
    let control = THREAD_TCACHE_ENABLED.name();
    if matches!(control.read(), Ok(true)) && control.write(false).is_ok() {
        let _ = control.write(true);
    }
}

fn purge_decay_mib(
    mib: &Mib<[usize; 3]>,
    display_name: &'static str,
) -> Result<(), DecayControlError> {
    let decay_ms: isize = mib.read().map_err(|source| DecayControlError {
        control: display_name,
        phase: PurgePhase::Read,
        source,
    })?;

    trigger_decay(decay_ms, |value| mib.write(value)).map_err(|(phase, source)| DecayControlError {
        control: display_name,
        phase,
        source,
    })
}

fn trigger_decay<E>(
    decay_ms: isize,
    mut write: impl FnMut(isize) -> Result<(), E>,
) -> Result<(), (PurgePhase, E)> {
    if decay_ms == -1 {
        write(0).map_err(|error| (PurgePhase::Trigger, error))?;
        write(-1).map_err(|error| (PurgePhase::Restore, error))
    } else {
        write(decay_ms).map_err(|error| (PurgePhase::Trigger, error))
    }
}

#[cfg(test)]
#[global_allocator]
static TEST_ALLOCATOR: Jemalloc = Jemalloc;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pressure_purge_preserves_decay_settings_across_arenas() {
        // Touch allocations from worker threads so multiple arenas are initialized.
        let handles: Vec<_> = (0..4)
            .map(|_| {
                std::thread::spawn(|| {
                    let mut buf: Vec<u8> = vec![0xA5; 256 * 1024];
                    std::hint::black_box(&mut buf);
                    drop(buf);
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }

        epoch::advance().unwrap();
        let narenas = arenas::narenas::read().unwrap() as usize;
        assert!(narenas > 0 && narenas < 4096);

        let mut init_mib: Mib<[usize; 3]> = ARENA_INITIALIZED.name().mib().unwrap();
        let mut dirty_mib: Mib<[usize; 3]> = ARENA_DIRTY_DECAY.name().mib().unwrap();
        let mut muzzy_mib: Mib<[usize; 3]> = ARENA_MUZZY_DECAY.name().mib().unwrap();

        let mut before = Vec::new();
        for i in 0..narenas {
            init_mib[1] = i;
            let initialized: bool = init_mib.read().unwrap();
            if initialized {
                dirty_mib[1] = i;
                muzzy_mib[1] = i;
                before.push((
                    i,
                    Access::<isize>::read(&dirty_mib).unwrap(),
                    Access::<isize>::read(&muzzy_mib).unwrap(),
                ));
            }
        }
        assert!(!before.is_empty());

        purge_all_arenas().expect("purge all jemalloc arenas");

        for (i, dirty, muzzy) in before {
            dirty_mib[1] = i;
            muzzy_mib[1] = i;
            assert_eq!(Access::<isize>::read(&dirty_mib).unwrap(), dirty);
            assert_eq!(Access::<isize>::read(&muzzy_mib).unwrap(), muzzy);
        }
    }

    #[test]
    fn many_threads_share_one_arena_per_cpu() {
        let cpus = std::thread::available_parallelism().unwrap().get();
        let threads = cpus * 3;
        // All alive at once, so that jemalloc cannot reuse a finished one's arena.
        let started = std::sync::Barrier::new(threads);
        let used: std::collections::HashSet<u32> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|_| {
                    scope.spawn(|| {
                        share_arenas().unwrap();
                        started.wait();
                        std::hint::black_box(vec![0xA5_u8; 256 * 1024]);
                        THREAD_ARENA.name().read().unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(used.len(), cpus);
        assert!(used.iter().all(|arena| (*arena as usize) < cpus));
    }

    #[test]
    fn allocated_bytes_counts_live_memory() {
        const SIZE: usize = 64 * 1024 * 1024;
        let held = std::hint::black_box(vec![0xA5_u8; SIZE]);
        assert!(allocated_bytes().unwrap() >= SIZE as u64);
        drop(held);
        assert!(allocated_bytes().unwrap() < SIZE as u64);
    }

    #[test]
    fn enabled_decay_is_written_back_once() {
        let mut writes = Vec::new();
        trigger_decay(10_000, |value| {
            writes.push(value);
            Ok::<_, ()>(())
        })
        .unwrap();
        assert_eq!(writes, [10_000]);
    }

    #[test]
    fn disabled_decay_is_temporarily_enabled_and_restored() {
        let mut writes = Vec::new();
        trigger_decay(-1, |value| {
            writes.push(value);
            Ok::<_, ()>(())
        })
        .unwrap();
        assert_eq!(writes, [0, -1]);
    }

    #[test]
    fn restore_failure_is_identified() {
        let mut calls = 0;
        let error = trigger_decay(-1, |_| {
            calls += 1;
            if calls == 2 {
                Err("restore")
            } else {
                Ok(())
            }
        })
        .unwrap_err();
        assert_eq!(error, (PurgePhase::Restore, "restore"));
    }
}

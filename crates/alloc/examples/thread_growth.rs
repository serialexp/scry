//! How much freed memory the process keeps once many threads have allocated.
//!
//! Encodes metrics blocks the way `scry ingest` does, one after another on
//! tokio's blocking pool. Partway through, a burst of blocking tasks grows the
//! pool, as a merge does when it opens many object-store connections (each one
//! resolves its host on a blocking thread). A trickle of small tasks then keeps
//! those threads alive, so later blocks are encoded all over the pool.
//!
//! ```text
//! cargo run --release -p scry-alloc --example thread_growth -- shared
//! cargo run --release -p scry-alloc --example thread_growth -- own
//! ```
//!
//! `shared` assigns threads to arenas as the `scry` binary does, `own` leaves
//! that to jemalloc. A second argument sets how many blocks are encoded at once
//! (default 1); compare the block counts to see what sharing costs. Run under
//! `taskset -c 0,1` for a small container, with `_RJEM_MALLOC_CONF=narenas:48`
//! since jemalloc would count a container's whole machine but not `taskset`'s.
//!
//! `resident` staying far above `allocated` after the burst is memory jemalloc
//! holds without anyone using it.

use std::time::{Duration, Instant};

use object_store::memory::InMemory;
use scry_block::{BlockBuilder, BlockBuilderConfig, MetricsBlockBuilder};
use scry_proto::streaming::MetricsAppender;
use tikv_jemalloc_ctl::{arenas, epoch, stats};
use uuid::Uuid;

#[global_allocator]
static GLOBAL: scry_alloc::Jemalloc = scry_alloc::Jemalloc;

const SERIES: u64 = 60_000;
const SAMPLES: u64 = 6;
const BURST: usize = 60;
const BEFORE: Duration = Duration::from_secs(20);
const AFTER: Duration = Duration::from_secs(60);

fn threads() -> usize {
    std::fs::read_dir("/proc/self/task").map_or(0, Iterator::count)
}

fn report(phase: &str, started: Instant, blocks: u64) {
    epoch::advance().expect("advance jemalloc epoch");
    let mib = |bytes: usize| bytes / (1024 * 1024);
    println!(
        "{:>4}s  {phase:<6}  blocks {blocks:>4}  threads {:>3}  allocated {:>5} MiB  resident {:>5} MiB",
        started.elapsed().as_secs(),
        threads(),
        mib(stats::allocated::read().expect("read allocated")),
        mib(stats::resident::read().expect("read resident")),
    );
}

async fn encode_block(round: u64) {
    let mut block = MetricsBlockBuilder::new(Uuid::nil(), BlockBuilderConfig::default());
    for series in 0..SERIES {
        let fingerprint = series.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let labels = [
            ("__name__", format!("metric_{}", series % 500)),
            ("pod", format!("pod-{}", series % 97)),
            ("instance", format!("10.0.0.{}:9090", series % 250)),
            ("le", format!("{series}")),
        ];
        block.observe_series(
            fingerprint,
            1,
            labels
                .into_iter()
                .map(|(key, value)| (key.as_bytes().to_vec(), value.into_bytes()))
                .collect(),
        );
        for sample in 0..SAMPLES {
            block.append_sample(
                fingerprint,
                (round * SAMPLES + sample) * 1_000_000_000,
                (series ^ round) as f64,
            );
        }
    }
    // A store per block, so that uploaded blocks don't add up.
    block
        .finish_and_upload(&InMemory::new())
        .await
        .expect("encode block");
}

fn main() {
    let mut args = std::env::args().skip(1);
    let shared = match args.next().as_deref() {
        Some("shared") => true,
        Some("own") => false,
        _ => panic!("usage: thread_growth shared|own [blocks at once]"),
    };
    let at_once = args.next().map_or(1, |n| n.parse().expect("a number"));
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    if shared {
        runtime.on_thread_start(|| scry_alloc::share_arenas().expect("share arenas"));
    }
    runtime
        .enable_all()
        .build()
        .expect("build runtime")
        .block_on(run(at_once));
}

async fn run(at_once: u64) {
    println!(
        "jemalloc allows {} arenas",
        arenas::narenas::read().expect("read narenas")
    );
    tokio::spawn(async {
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        loop {
            tick.tick().await;
            let _ = tokio::task::spawn_blocking(|| std::hint::black_box(vec![0u8; 4096])).await;
        }
    });

    let started = Instant::now();
    let mut blocks = 0;
    let mut reported = Instant::now();
    for (phase, length) in [("before", BEFORE), ("after", AFTER)] {
        if phase == "after" {
            for _ in 0..BURST {
                tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_millis(200)));
            }
        }
        let phase_started = Instant::now();
        while phase_started.elapsed() < length {
            let encoding: Vec<_> = (0..at_once)
                .map(|n| tokio::spawn(encode_block(blocks + n)))
                .collect();
            for block in encoding {
                block.await.expect("encode");
            }
            blocks += at_once;
            if reported.elapsed() >= Duration::from_secs(5) {
                report(phase, started, blocks);
                reported = Instant::now();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

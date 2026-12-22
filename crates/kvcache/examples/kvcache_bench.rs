// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Store-core benchmark on local drives.
//!
//! cargo run --release -p rustfs-kvcache --example kvcache_bench -- \
//!     --dirs /mnt/d1,/mnt/d2 --value-bytes 901120 --count 20000 --threads 16 [--direct] [--segment-mib 1024]
//!     [--punch-secs 20 [--punch-segments 2] [--punch-per-pass 8]]
//!
//! Phases: write (threads spread over drives), seal, random reads (checksum
//! verified), index lookups, prefix queries, reopen (index rebuild), and
//! dropping every sealed segment (eviction). Each phase prints one line.
//!
//! With `--punch-secs N`, a phase before the final eviction measures what
//! hole punching costs readers: readers read half the keys (the hot half)
//! for N seconds, first alone, then while eviction, under constant capacity
//! pressure, evicts the cold half and punches it out of the same segments.
//! It prints read latency percentiles for both runs. `--punch-segments N`
//! confines the hot keys to the N oldest segments, which eviction punches
//! first, so readers and punches meet in the same files; `--punch-per-pass
//! K` makes each pass evict about K entries, for a steady punch rate instead
//! of bursts of the per-pass maximum.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rustfs_kvcache::{CapacityPolicy, DiskUsage, FsStats, KvStore, PutOutcome, StoreOptions};

struct Args {
    dirs: Vec<PathBuf>,
    value_bytes: usize,
    count: u64,
    threads: u64,
    direct: bool,
    segment_bytes: u64,
    chain: usize,
    punch_secs: u64,
    punch_segments: usize,
    punch_per_pass: u64,
}

fn parse_args() -> Args {
    let mut args = Args {
        dirs: Vec::new(),
        value_bytes: 901_120,
        count: 10_000,
        threads: 16,
        direct: false,
        segment_bytes: 1 << 30,
        chain: 1_000,
        punch_secs: 0,
        punch_segments: 0,
        punch_per_pass: 0,
    };
    let mut iter = std::env::args().skip(1);
    while let Some(flag) = iter.next() {
        let mut value = || iter.next().unwrap_or_else(|| panic!("{flag} needs a value"));
        match flag.as_str() {
            "--dirs" => args.dirs = value().split(',').map(PathBuf::from).collect(),
            "--value-bytes" => args.value_bytes = value().parse().expect("--value-bytes"),
            "--count" => args.count = value().parse().expect("--count"),
            "--threads" => args.threads = value().parse().expect("--threads"),
            "--segment-mib" => args.segment_bytes = value().parse::<u64>().expect("--segment-mib") << 20,
            "--chain" => args.chain = value().parse().expect("--chain"),
            "--direct" => args.direct = true,
            "--punch-secs" => args.punch_secs = value().parse().expect("--punch-secs"),
            "--punch-segments" => args.punch_segments = value().parse().expect("--punch-segments"),
            "--punch-per-pass" => args.punch_per_pass = value().parse().expect("--punch-per-pass"),
            other => panic!("unknown flag {other}"),
        }
    }
    assert!(!args.dirs.is_empty(), "--dirs is required");
    args
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

fn key(i: u64) -> String {
    format!(
        "hicache/kimi-k3/{:064x}",
        (i as u128).wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c834)
    )
}

fn report(phase: &str, items: u64, bytes: u64, started: Instant) {
    let secs = started.elapsed().as_secs_f64();
    println!(
        "{phase:<10} items={items:<10} secs={secs:>8.3} items/s={:>12.0} GB/s={:>7.2}",
        items as f64 / secs,
        bytes as f64 / secs / 1e9
    );
}

fn run_threads(threads: u64, work: impl Fn(u64) + Sync) {
    std::thread::scope(|scope| {
        let work = &work;
        let mut handles = Vec::new();
        for thread in 0..threads {
            handles.push(scope.spawn(move || work(thread)));
        }
        for handle in handles {
            handle.join().expect("worker panicked");
        }
    });
}

fn main() {
    let args = parse_args();
    let options = StoreOptions {
        segment_bytes: args.segment_bytes,
        direct_io: args.direct,
        sync_on_seal: false,
    };
    println!(
        "dirs={:?} value_bytes={} count={} threads={} direct={} segment_mib={}",
        args.dirs,
        args.value_bytes,
        args.count,
        args.threads,
        args.direct,
        args.segment_bytes >> 20
    );
    let (store, _) = KvStore::open(options, args.dirs.clone(), now_ms()).expect("open");
    let store = Arc::new(store);
    let drives = store.drive_count() as u64;
    store.replenish_spares(2, now_ms()).expect("spares");

    // Write: each thread owns keys i ≡ thread (mod threads) and one drive.
    let value: Vec<u8> = (0..args.value_bytes).map(|i| (i % 251) as u8).collect();
    let written = AtomicU64::new(0);
    let started = Instant::now();
    run_threads(args.threads, |thread| {
        let drive = (thread % drives) as u16;
        let mut i = thread;
        while i < args.count {
            if store.put(drive, &key(i), &value, now_ms()).expect("put") == PutOutcome::Written {
                written.fetch_add(1, Ordering::Relaxed);
            }
            i += args.threads;
        }
    });
    let written = written.load(Ordering::Relaxed);
    report("write", written, written * args.value_bytes as u64, started);

    let started = Instant::now();
    store.seal_open_segments(now_ms()).expect("seal");
    report("seal", drives, 0, started);

    // Random reads, checksums verified by the store.
    let reads = args.count.min(20_000);
    let started = Instant::now();
    run_threads(args.threads, |thread| {
        let mut state = thread.wrapping_mul(0x2545_f491_4f6c_dd1d) | 1;
        let mut i = thread;
        while i < reads {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let value = store
                .get(&key(state % args.count), now_ms())
                .expect("get")
                .expect("stored key");
            assert_eq!(value.len(), args.value_bytes);
            i += args.threads;
        }
    });
    report("read", reads, reads * args.value_bytes as u64, started);

    // Index lookups (no I/O), single thread and all threads.
    let lookups = 2_000_000u64;
    let keys: Vec<String> = (0..args.count.min(100_000)).map(key).collect();
    let started = Instant::now();
    let mut hits = 0u64;
    for i in 0..lookups {
        hits += u64::from(store.contains(&keys[(i as usize) % keys.len()]));
    }
    assert_eq!(hits, lookups);
    report("lookup1", lookups, 0, started);
    let started = Instant::now();
    run_threads(args.threads, |thread| {
        let mut i = thread;
        while i < lookups {
            assert!(store.head(&keys[(i as usize) % keys.len()]).is_some());
            i += args.threads;
        }
    });
    report("lookupN", lookups, 0, started);

    // Prefix queries: chains of stored keys ending in a miss.
    let chain: Vec<String> = (0..args.chain as u64)
        .map(|i| key(i % args.count))
        .chain(std::iter::once("missing".to_owned()))
        .collect();
    let queries = 2_000u64;
    let started = Instant::now();
    for _ in 0..queries {
        assert_eq!(store.prefix_query(chain.iter().map(String::as_str)), args.chain);
    }
    report("prefix", queries, 0, started);
    println!(
        "prefix     keys_per_query={} keys/s={:>12.0}",
        args.chain,
        (queries as usize * args.chain) as f64 / started.elapsed().as_secs_f64()
    );

    // Reopen: rebuild the index from footers.
    if Arc::try_unwrap(store).is_err() {
        panic!("no other store references");
    }
    let started = Instant::now();
    let (store, recovery) = KvStore::open(options, args.dirs.clone(), now_ms()).expect("reopen");
    report("rebuild", recovery.entries as u64, 0, started);
    println!(
        "rebuild    segments={} entries={} resealed={} empty_removed={}",
        recovery.segments, recovery.entries, recovery.resealed, recovery.empty_removed
    );

    if args.punch_secs > 0 {
        punch_phase(&store, &args);
    }

    // Evict everything: drop every sealed segment.
    let started = Instant::now();
    let mut dropped = 0u64;
    let mut segments = 0u64;
    for drive in 0..drives as u16 {
        for segment in store.segments(drive) {
            if segment.sealed {
                dropped += store.drop_segment(drive, segment.id).expect("drop") as u64;
                segments += 1;
            }
        }
    }
    report("drop", segments, segments * args.segment_bytes, started);
    println!("drop       keys_removed={dropped} remaining={}", store.len());
}

/// Reports every drive 85% full of `total` bytes: above the high watermark,
/// so each pass evicts until its estimate drops below 70%, which takes
/// about `0.15 * total` bytes of entries (or the per-pass maximum).
struct Pressure {
    total: u64,
}

impl FsStats for Pressure {
    fn usage(&self, _dir: &Path) -> std::io::Result<DiskUsage> {
        Ok(DiskUsage {
            total_bytes: self.total,
            available_bytes: self.total / 100 * 15,
        })
    }
}

/// Reads hot keys on `threads` threads for `secs`, optionally while another
/// thread runs eviction passes; returns read latencies in microseconds and,
/// with eviction, the entries evicted and bytes punched.
fn timed_reads(store: &KvStore, args: &Args, hot: &[String], pressure: Option<&Pressure>) -> (Vec<u64>, usize, u64) {
    let stop = AtomicBool::new(false);
    let (mut evicted, mut punched) = (0usize, 0u64);
    let mut latencies = Vec::new();
    std::thread::scope(|scope| {
        let readers: Vec<_> = (0..args.threads)
            .map(|thread| {
                let stop = &stop;
                scope.spawn(move || {
                    let mut state = thread.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
                    let mut samples = Vec::new();
                    while !stop.load(Ordering::Relaxed) {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        let started = Instant::now();
                        let read = store.get(&hot[(state % hot.len() as u64) as usize], now_ms()).expect("get");
                        if read.is_some() {
                            samples.push(started.elapsed().as_micros() as u64);
                        }
                    }
                    samples
                })
            })
            .collect();
        let deadline = Instant::now() + Duration::from_secs(args.punch_secs);
        let policy = CapacityPolicy::default();
        while Instant::now() < deadline {
            if let Some(pressure) = pressure {
                let report = store.evict(pressure, &policy, now_ms()).expect("evict");
                evicted += report.keys_removed;
                punched += report.punched_bytes;
            }
            std::thread::sleep(Duration::from_millis(500));
        }
        stop.store(true, Ordering::Relaxed);
        for reader in readers {
            latencies.extend(reader.join().expect("reader"));
        }
    });
    latencies.sort_unstable();
    (latencies, evicted, punched)
}

fn punch_phase(store: &KvStore, args: &Args) {
    // Half the keys, picked by a hash so writer threads and segments mix
    // both halves, are hot: reading them first makes eviction take the cold
    // keys in between, inside the segments the readers keep reading. With
    // `--punch-segments`, only keys in the oldest segments are hot.
    let oldest: Vec<_> = (0..store.drive_count() as u16)
        .flat_map(|drive| store.segments(drive))
        .filter(|segment| segment.sealed)
        .map(|segment| (segment.drive, segment.id))
        .take(if args.punch_segments == 0 {
            usize::MAX
        } else {
            args.punch_segments
        })
        .collect();
    let hot: Vec<String> = (0..args.count)
        .filter(|i| i.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 63 == 0)
        .map(key)
        .filter(|key| {
            store
                .head(key)
                .is_some_and(|info| oldest.contains(&(info.drive, info.segment)))
        })
        .collect();
    for key in &hot {
        store.get(key, now_ms()).expect("get");
    }
    std::thread::sleep(Duration::from_millis(1_100));
    for key in &hot {
        store.get(key, now_ms()).expect("get");
    }
    let footprint = (args.value_bytes as u64).div_ceil(4096) * 4096 + 4096;
    let pressure = Pressure {
        total: if args.punch_per_pass == 0 {
            1 << 40
        } else {
            // Just under K entries' worth for 15%, so a pass evicts K.
            args.punch_per_pass * footprint * 100 / 15 - 1
        },
    };
    println!(
        "punch      hot_keys={} hot_segments={} per_pass={}",
        hot.len(),
        oldest.len(),
        if args.punch_per_pass == 0 {
            "max".to_owned()
        } else {
            args.punch_per_pass.to_string()
        }
    );
    let percentile = |latencies: &[u64], p: f64| latencies[((latencies.len() as f64 - 1.0) * p) as usize];
    let (baseline, _, _) = timed_reads(store, args, &hot, None);
    let (punched_run, evicted, punched) = timed_reads(store, args, &hot, Some(&pressure));
    let baseline_p99 = percentile(&baseline, 0.99);
    for (phase, latencies, evicted, punched) in [("read", &baseline, 0, 0), ("read+punch", &punched_run, evicted, punched)] {
        println!(
            "{phase:<10} reads={} p50_us={} p99_us={} p999_us={} max_us={} over_baseline_p99={} evicted={evicted} punched_mib={}",
            latencies.len(),
            percentile(latencies, 0.5),
            percentile(latencies, 0.99),
            percentile(latencies, 0.999),
            latencies.last().copied().unwrap_or(0),
            latencies.iter().filter(|latency| **latency > baseline_p99).count(),
            punched >> 20
        );
    }
}

// our microbenchmarks use pprof, but it doesn't work on windows
#![cfg(not(windows))]

//! Measures batch reads when every SST block is already in the block cache.
//!
//! The data is one L0 SST of 4 KiB blocks, for three value sizes: 8 bytes
//! (about 100 rows in a block), 400 bytes (about 9) and 6,000 bytes (1). Each
//! batch reads eight blocks and asks for the same number of keys in each: 1, 8,
//! 64, or every key. Blocks with fewer rows skip the larger counts.
//!
//! Run: cargo bench -p slatedb --bench multi_get_bench

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use object_store::memory::InMemory;
use pprof::criterion::{Output, PProfProfiler};
use slatedb::config::{
    FlushOptions, FlushType, PutOptions, ReadOptions, ScanOptions, Settings, WriteOptions,
};
use slatedb::db_cache::foyer::{FoyerCache, FoyerCacheOptions};
use slatedb::db_cache::SplitCache;
use slatedb::Db;
use tokio::runtime::Runtime;

const BLOCKS: usize = 64;
const BLOCKS_PER_BATCH: usize = 8;

/// A 32-byte key: a shared prefix, then bytes that differ from row to row.
fn key(row: usize) -> Vec<u8> {
    let row = row as u64;
    let mut key = b"tenant01vectors/".to_vec();
    key.extend_from_slice(&(row * 0x1234_5678_9abc).to_be_bytes());
    key.extend_from_slice(&row.to_be_bytes());
    key
}

fn cache(capacity: u64) -> Arc<FoyerCache> {
    Arc::new(FoyerCache::new_with_opts(FoyerCacheOptions {
        max_capacity: capacity,
        ..Default::default()
    }))
}

/// Builds a DB whose rows are all in one L0 SST with every block cached.
async fn build_db(rows: usize, value_len: usize) -> Db {
    let db = Db::builder("/bench/multi_get", Arc::new(InMemory::new()))
        .with_settings(Settings {
            compactor_options: None,
            ..Settings::default()
        })
        .with_db_cache(
            Arc::new(
                SplitCache::new()
                    .with_block_cache(Some(cache(256 * 1024 * 1024)))
                    .with_meta_cache(Some(cache(64 * 1024 * 1024)))
                    .build(),
            ),
            0,
        )
        .build()
        .await
        .expect("failed to build db");
    let value = vec![b'v'; value_len];
    for row in 0..rows {
        db.put_with_options(
            key(row),
            &value,
            &PutOptions::default(),
            &WriteOptions {
                await_durable: false,
                ..WriteOptions::default()
            },
        )
        .await
        .expect("put failed");
    }
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .expect("flush failed");
    let mut iter = db
        .scan_with_options(
            ..,
            &ScanOptions {
                cache_blocks: true,
                ..ScanOptions::default()
            },
        )
        .await
        .expect("scan failed");
    let mut count = 0;
    while iter.next().await.expect("next failed").is_some() {
        count += 1;
    }
    assert_eq!(count, rows);
    db
}

fn bench_multi_get(c: &mut Criterion) {
    let runtime = Runtime::new().expect("failed to create runtime");
    let mut group = c.benchmark_group("multi_get");
    for (value_len, rows_per_block) in [(8, 100), (400, 9), (6_000, 1)] {
        let rows = BLOCKS * rows_per_block;
        let db = runtime.block_on(build_db(rows, value_len));
        let counts = [1, 8, 64]
            .into_iter()
            .filter(|keys| *keys < rows_per_block)
            .chain([rows_per_block]);
        for keys_per_block in counts {
            // Batches start at different rows and ask for keys out of order.
            let batches: Vec<Vec<Vec<u8>>> = (0..BLOCKS)
                .map(|batch| {
                    let mut keys: Vec<_> = (0..BLOCKS_PER_BATCH * keys_per_block)
                        .map(|i| batch * 37 + i * rows_per_block / keys_per_block)
                        .map(|row| key(row % rows))
                        .collect();
                    let half = keys.len() / 2;
                    keys.rotate_left(half);
                    keys.reverse();
                    keys
                })
                .collect();
            let next_batch = AtomicUsize::new(0);
            group.throughput(Throughput::Elements(
                (BLOCKS_PER_BATCH * keys_per_block) as u64,
            ));
            group.bench_function(
                BenchmarkId::new(
                    format!("{value_len}_byte_values"),
                    format!("{keys_per_block}_of_{rows_per_block}_keys"),
                ),
                |b| {
                    b.to_async(&runtime).iter(|| async {
                        let batch = next_batch.fetch_add(1, Ordering::Relaxed) % BLOCKS;
                        let values = db
                            .multi_get_with_options(&batches[batch], &ReadOptions::default())
                            .await
                            .expect("multi_get failed");
                        assert!(values.iter().all(Option::is_some));
                    });
                },
            );
        }
        runtime.block_on(db.close()).expect("close failed");
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .with_profiler(PProfProfiler::new(100, Output::Protobuf));
    targets = bench_multi_get
}

criterion_main!(benches);

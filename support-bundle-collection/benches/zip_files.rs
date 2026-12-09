// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Benchmarks copying staged files into a support bundle zip archive via
//! [`bundle_to_writer`].
//!
//! Setup stages an incompressible file, mimicking a zstd archive. Each
//! iteration zips that directory into a fresh temporary file.
//!
//! The staged file is 100 MiB by default; use `ZIP_FILES_BENCH_MIB` to tune
//! it. Temporary files are placed in `TMPDIR` (on illumos, set `TMPDIR` to a
//! ZFS-backed directory to avoid benchmarking `tmpfs`).

use criterion::{Criterion, SamplingMode, criterion_group, criterion_main};
use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use std::io::Write;
use std::time::{Duration, Instant};
use support_bundle_collection::zip::bundle_to_writer;

const DEFAULT_TOTAL_MIB: usize = 100;

/// Writes `total_bytes` of seeded, pseudorandom (and so incompressible) data
/// to `path`.
fn write_incompressible_file(path: &camino::Utf8Path, total_bytes: usize) {
    let mut file =
        std::io::BufWriter::new(std::fs::File::create(path).unwrap());
    let mut chunk = vec![0u8; 128 * 1024];
    let mut rng = StdRng::seed_from_u64(0);
    let mut remaining = total_bytes;
    while remaining > 0 {
        let n = remaining.min(chunk.len());
        rng.fill_bytes(&mut chunk[..n]);
        file.write_all(&chunk[..n]).unwrap();
        remaining -= n;
    }
    file.flush().unwrap();
}

fn zip_files(c: &mut Criterion) {
    let total_mib = std::env::var("ZIP_FILES_BENCH_MIB")
        .map(|mib| mib.parse().expect("ZIP_FILES_BENCH_MIB is a number"))
        .unwrap_or(DEFAULT_TOTAL_MIB);
    let total_bytes = total_mib * (1 << 20);

    let dir = camino_tempfile::tempdir().unwrap();
    write_incompressible_file(&dir.path().join("dump.zst"), total_bytes);

    let mut group = c.benchmark_group("zip_files");
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(10));
    group.sampling_mode(SamplingMode::Flat);
    group.bench_function(format!("stored_{total_mib}MiB"), |b| {
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let mut bundle = camino_tempfile::tempfile().unwrap();
                let start = Instant::now();
                bundle_to_writer(&dir, &mut bundle).unwrap();
                total += start.elapsed();
            }
            total
        });
    });
    group.finish();
}

criterion_group!(benches, zip_files);
criterion_main!(benches);

// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Benchmarks streaming a temporary file with [`tokio_util::io::ReaderStream`]
//! across buffer sizes (default 4 KiB, 64 KiB, and 128 KiB), writing each chunk
//! over loopback TCP to a client that saves it to a file.
//!
//! The client saves data the way `BundleOutput::write_stream` in
//! support-bundle-collection does: it reads into a 64 KiB buffer and writes
//! each read to its output file as soon as it returns.
//!
//! Each stream reads 100 MiB by default; set `READER_STREAM_BENCH_MIB` to
//! change that. Temporary files follow `TMPDIR` (on illumos, set `TMPDIR` to a
//! ZFS-backed directory such as `/var/tmp` to avoid benchmarking `tmpfs`).

use criterion::{
    Criterion, SamplingMode, Throughput, criterion_group, criterion_main,
};
use futures::StreamExt;
use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use std::io::Write;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::io::ReaderStream;

const DEFAULT_TOTAL_MIB: usize = 100;

/// Size of the client's read buffer, matching `BundleOutput::write_stream`.
const CLIENT_BUF_BYTES: usize = 64 * 1024;

fn make_tempfile(total_bytes: usize) -> std::fs::File {
    let mut file = camino_tempfile::tempfile().unwrap();
    let mut pattern = vec![0u8; 128 * 1024];
    StdRng::seed_from_u64(0).fill_bytes(&mut pattern);
    let mut remaining = total_bytes;
    while remaining > 0 {
        let take = remaining.min(pattern.len());
        file.write_all(&pattern[..take]).unwrap();
        remaining -= take;
    }
    file.flush().unwrap();
    file
}

/// Reads `sock` to EOF, writing each read to `out`, and returns the number of
/// bytes received.
async fn receive(mut sock: TcpStream, mut out: tokio::fs::File) -> usize {
    let mut buf = vec![0u8; CLIENT_BUF_BYTES];
    let mut n = 0usize;
    loop {
        let r = sock.read(&mut buf).await.unwrap();
        if r == 0 {
            break;
        }
        n += r;
        out.write_all(&buf[..r]).await.unwrap();
    }
    out.flush().await.unwrap();
    n
}

fn reader_stream_bench(c: &mut Criterion) {
    let total_mib = std::env::var("READER_STREAM_BENCH_MIB")
        .map(|s| s.parse().expect("READER_STREAM_BENCH_MIB is a number"))
        .unwrap_or(DEFAULT_TOTAL_MIB);
    let total_bytes = total_mib * (1 << 20);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();

    // Create one temporary file and reuse it across iterations (seeking back
    // to 0 each time, matching sled-agent streaming an unlinked tempfile).
    let std_file = make_tempfile(total_bytes);

    let variants: [(&str, Option<usize>); 3] = [
        ("4KiB", None),
        ("64KiB", Some(64 * 1024)),
        ("128KiB", Some(128 * 1024)),
    ];

    let mut group = c.benchmark_group("reader_stream_tcp");
    group.sample_size(20);
    group.measurement_time(Duration::from_secs(10));
    group.sampling_mode(SamplingMode::Flat);
    group.throughput(Throughput::Bytes(total_bytes as u64));

    for (label, cap) in variants {
        group.bench_function(format!("{label}_{total_mib}MiB"), |b| {
            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    let dup = std_file.try_clone().unwrap();
                    // Create the client's output file outside the timed
                    // section.
                    let out = tokio::fs::File::from_std(
                        camino_tempfile::tempfile().unwrap(),
                    );
                    let start = Instant::now();
                    let got = rt.block_on(async move {
                        let listener =
                            TcpListener::bind("127.0.0.1:0").await.unwrap();
                        let addr = listener.local_addr().unwrap();

                        let server = tokio::spawn(async move {
                            let (mut sock, _) =
                                listener.accept().await.unwrap();
                            let mut f = tokio::fs::File::from_std(dup);
                            f.seek(std::io::SeekFrom::Start(0)).await.unwrap();
                            let mut stream = match cap {
                                None => ReaderStream::new(f),
                                Some(c) => ReaderStream::with_capacity(f, c),
                            };
                            while let Some(chunk) = stream.next().await {
                                let bytes = chunk.unwrap();
                                sock.write_all(&bytes).await.unwrap();
                            }
                            sock.shutdown().await.unwrap();
                        });

                        let sock = TcpStream::connect(addr).await.unwrap();
                        let n = receive(sock, out).await;
                        server.await.unwrap();
                        n
                    });
                    total += start.elapsed();
                    assert_eq!(got, total_bytes);
                }
                total
            });
        });
    }
}

criterion_group!(benches, reader_stream_bench);
criterion_main!(benches);

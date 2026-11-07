// Parser micro-benchmark: measures RESP decoding cost on its own, without
// sockets or locks. Run with `cargo bench --bench resp_parser`.
use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use mini_redis::resp::{FrameParseResult, parse_frame};

fn command(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn benchmark_parser(c: &mut Criterion) {
    let set = command(&[b"SET", b"key:000000012345", b"xxx"]);
    let mut group = c.benchmark_group("parse_frame");
    group.throughput(Throughput::Elements(1));
    group.bench_function("single SET", |b| {
        b.iter(|| parse_frame(black_box(&set), 0).unwrap())
    });

    let pipeline: Vec<u8> = set.repeat(100);
    group.throughput(Throughput::Elements(100));
    group.bench_function("100 pipelined SETs", |b| {
        b.iter(|| {
            let mut position = 0;
            while let FrameParseResult::Complete { next_position, .. } =
                parse_frame(black_box(&pipeline), position).unwrap()
            {
                position = next_position;
            }
            position
        })
    });
    group.finish();
}

criterion_group!(benches, benchmark_parser);
criterion_main!(benches);

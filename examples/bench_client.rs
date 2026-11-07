//! A small redis-benchmark-style load generator.
//!
//! It opens `--clients` TCP connections, splits `--requests` operations between
//! them, and keeps `--pipeline` requests in flight per connection. Every reply
//! is read and checked (an error reply aborts the run), so the reported number
//! is completed round trips, not bytes written.
//!
//! It is self-contained (it does not use the server's parser) so it can also be
//! pointed at real Redis or at an older build of this server.
//!
//! Example:
//!   cargo run --release --example bench_client -- --port 6380 -c 50 -n 200000 -P 1 -t set,get
//!
//! Like redis-benchmark, this measures client + loopback + server together, so
//! run the server pinned to one core and the client on the other cores.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use clap::Parser;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Debug, Parser, Clone)]
#[command(about = "Load generator for mini-redis (redis-benchmark-like)")]
struct Args {
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    #[arg(short = 'p', long, default_value_t = 6380)]
    port: u16,
    /// Concurrent connections.
    #[arg(short = 'c', long, default_value_t = 50)]
    clients: usize,
    /// Total requests per test.
    #[arg(short = 'n', long, default_value_t = 100_000)]
    requests: u64,
    /// Requests in flight per connection (1 = no pipelining).
    #[arg(short = 'P', long, default_value_t = 1)]
    pipeline: u64,
    /// Comma-separated tests: ping, set, get.
    #[arg(short = 't', long, default_value = "ping,set,get")]
    tests: String,
    /// Number of distinct keys (random key per request).
    #[arg(short = 'r', long, default_value_t = 100_000)]
    keyspace: u64,
    /// Value size in bytes for SET.
    #[arg(short = 'd', long, default_value_t = 3)]
    data_size: usize,
}

#[derive(Clone, Copy, Debug)]
enum Test {
    Ping,
    Set,
    Get,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let address = format!("{}:{}", args.host, args.port);
    println!(
        "target={address} clients={} requests={} pipeline={} keyspace={} value={}B",
        args.clients, args.requests, args.pipeline, args.keyspace, args.data_size
    );
    for name in args.tests.split(',') {
        let test = match name.trim().to_ascii_lowercase().as_str() {
            "ping" => Test::Ping,
            "set" => Test::Set,
            "get" => Test::Get,
            other => {
                eprintln!("unknown test {other}");
                continue;
            }
        };
        run_test(test, &address, &args).await?;
    }
    Ok(())
}

async fn run_test(test: Test, address: &str, args: &Args) -> std::io::Result<()> {
    // Open every connection before starting the clock.
    let mut streams = Vec::with_capacity(args.clients);
    for _ in 0..args.clients {
        let stream = TcpStream::connect(address).await?;
        stream.set_nodelay(true)?;
        streams.push(stream);
    }

    let remaining = Arc::new(AtomicU64::new(args.requests));
    let started = Instant::now();
    let mut handles = Vec::with_capacity(args.clients);
    for (index, stream) in streams.into_iter().enumerate() {
        let remaining = Arc::clone(&remaining);
        let args = args.clone();
        handles.push(tokio::spawn(async move {
            client_loop(test, stream, remaining, args, index as u64).await
        }));
    }

    let mut latencies = Vec::new();
    let mut completed = 0u64;
    for handle in handles {
        let (done, mut batch_latencies) = handle.await.expect("client task panicked")?;
        completed += done;
        latencies.append(&mut batch_latencies);
    }
    let elapsed = started.elapsed();

    latencies.sort_unstable();
    let percentile = |p: f64| -> Duration {
        if latencies.is_empty() {
            return Duration::ZERO;
        }
        let index = ((latencies.len() as f64 - 1.0) * p).round() as usize;
        latencies[index]
    };
    println!(
        "{:<5} {:>10.0} ops/sec  ({} ops in {:.3}s)  batch latency p50={:.3}ms p99={:.3}ms",
        format!("{test:?}").to_uppercase(),
        completed as f64 / elapsed.as_secs_f64(),
        completed,
        elapsed.as_secs_f64(),
        percentile(0.50).as_secs_f64() * 1000.0,
        percentile(0.99).as_secs_f64() * 1000.0,
    );
    Ok(())
}

async fn client_loop(
    test: Test,
    mut stream: TcpStream,
    remaining: Arc<AtomicU64>,
    args: Args,
    seed: u64,
) -> std::io::Result<(u64, Vec<Duration>)> {
    let value = vec![b'x'; args.data_size];
    let mut rng = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    let mut request = Vec::with_capacity(64 * args.pipeline as usize);
    let mut read_buffer = Vec::with_capacity(64 * 1024);
    let mut completed = 0u64;
    let mut latencies = Vec::new();

    loop {
        // Claim up to `pipeline` requests from the shared budget.
        let claimed = remaining
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                if left == 0 {
                    None
                } else {
                    Some(left - left.min(args.pipeline))
                }
            })
            .map(|left| left.min(args.pipeline))
            .unwrap_or(0);
        if claimed == 0 {
            return Ok((completed, latencies));
        }

        request.clear();
        for _ in 0..claimed {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let key = format!("key:{:012}", (rng >> 33) % args.keyspace.max(1));
            match test {
                Test::Ping => request.extend_from_slice(b"*1\r\n$4\r\nPING\r\n"),
                Test::Set => {
                    push_command(&mut request, &[b"SET", key.as_bytes(), &value]);
                }
                Test::Get => push_command(&mut request, &[b"GET", key.as_bytes()]),
            }
        }

        let batch_started = Instant::now();
        stream.write_all(&request).await?;

        let mut replies = 0u64;
        let mut position = 0usize;
        read_buffer.clear();
        while replies < claimed {
            match reply_length(&read_buffer[position..])? {
                Some(length) => {
                    position += length;
                    replies += 1;
                }
                None => {
                    let read = stream.read_buf(&mut read_buffer).await?;
                    if read == 0 {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "server closed the connection",
                        ));
                    }
                }
            }
        }
        latencies.push(batch_started.elapsed());
        completed += claimed;
    }
}

fn push_command(buffer: &mut Vec<u8>, parts: &[&[u8]]) {
    buffer.extend_from_slice(format!("*{}\r\n", parts.len()).as_bytes());
    for part in parts {
        buffer.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        buffer.extend_from_slice(part);
        buffer.extend_from_slice(b"\r\n");
    }
}

/// Length of the first complete reply in `input`, `None` if incomplete.
/// Error replies are turned into an I/O error so a broken server cannot
/// produce a good-looking number.
fn reply_length(input: &[u8]) -> std::io::Result<Option<usize>> {
    let Some(line_end) = input.windows(2).position(|pair| pair == b"\r\n") else {
        return Ok(None);
    };
    let line = &input[1..line_end];
    match input[0] {
        b'+' | b':' => Ok(Some(line_end + 2)),
        b'-' => Err(std::io::Error::other(format!(
            "server error reply: {}",
            String::from_utf8_lossy(line)
        ))),
        b'$' => {
            let length: i64 = std::str::from_utf8(line)
                .ok()
                .and_then(|text| text.parse().ok())
                .ok_or_else(|| std::io::Error::other("bad bulk length"))?;
            if length < 0 {
                return Ok(Some(line_end + 2));
            }
            let total = line_end + 2 + length as usize + 2;
            Ok((input.len() >= total).then_some(total))
        }
        other => Err(std::io::Error::other(format!(
            "unexpected reply prefix {:?}",
            other as char
        ))),
    }
}

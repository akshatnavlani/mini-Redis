# mini-Redis

An educational, asynchronous in-memory key-value server written from scratch
in Rust. mini-Redis speaks a practical RESP2 subset over raw TCP, so the goal
is compatibility with real Redis tooling rather than another custom demo
protocol.

The project is deliberately small enough to understand end to end, but serious
enough to expose the systems concepts that matter in production services:
incremental byte parsing, TCP message boundaries, pipelining, shared ownership,
async locking, TTL expiration, and LRU eviction.

> **Project status:** core RESP, command, store, and server layers are in place,
> with unit, TCP integration, and multi-client stress tests (`cargo test`) and a
> measured single-core benchmark (see [Benchmark](#benchmark)). This is a
> learning project, not a drop-in replacement for Redis.

## Contents

- [What it demonstrates](#what-it-demonstrates)
- [Supported commands](#supported-commands)
- [Tech stack](#tech-stack)
- [Setup guide](#setup-guide)
- [Run guide](#run-guide)
- [Architecture](#architecture)
- [Storage design](#storage-design)
- [Tests](#tests)
- [Benchmark](#benchmark)
- [Roadmap](#roadmap)

## What It Demonstrates

- Rust ownership, borrowing, lifetimes, and error propagation.
- Tokio-based asynchronous TCP networking.
- One lightweight task per client connection.
- RESP2 parsing and encoding without assuming TCP read boundaries.
- Pipelined request handling.
- A shared `Arc<RwLock<...>>` store.
- LRU eviction with the `lru` crate.
- Lazy expiration on reads and active background expiration sweeps.
- A clean separation between protocol frames, typed commands, storage, and
	network orchestration.

## Supported Commands

| Command | Example | Response |
| --- | --- | --- |
| `PING` | `PING` / `PING hello` | `PONG` / the message |
| `GET` | `GET name` | Value or null bulk string |
| `SET` | `SET name Alice` | `OK` (clears any previous TTL) |
| `SET` with TTL | `SET name Alice EX 30` / `PX 1500` | `OK`; TTL must be positive |
| `DEL` | `DEL name other` | Number of deleted keys |
| `EXISTS` | `EXISTS name other` | Number of keys that exist |
| `EXPIRE` | `EXPIRE name 30` | `1` if set, `0` if missing; `<= 0` deletes |
| `TTL` | `TTL name` | Remaining seconds (rounded), `-1`, or `-2` |

Errors use Redis wording, e.g. `ERR wrong number of arguments for 'get'
command`, `ERR unknown command 'foo'`, `ERR syntax error`. Malformed RESP gets
`-ERR Protocol error: ...` and the connection is closed.

The implementation targets RESP2, which is the protocol mode used by the Redis
CLI and benchmark workflows in this project.

## Tech Stack

| Part | Tool |
|---|---|
| Language | Rust (edition 2024, stable toolchain 1.85+) |
| Async runtime and TCP | `tokio` (tasks, `TcpListener`, timers, `RwLock`) |
| Buffers and binary-safe values | `bytes` (`BytesMut`, `Bytes`) |
| Eviction | `lru` (LRU cache) |
| Configuration | `clap` (typed CLI flags) |
| Logging | `tracing`, `tracing-subscriber` |
| Testing and benchmarks | `cargo test`, `tokio-test`, `criterion`, a custom load generator, `redis-py` compatibility script |

`dashmap` is intentionally reserved for a V2 comparison: the global-lock
implementation is measured first, before the concurrency model is changed.

## Setup Guide

### Requirements

- Rust stable toolchain (1.85 or newer) with Cargo: install from https://rustup.rs.
- Optional: `redis-cli` for manual compatibility checks.
- Optional: `redis-benchmark` for throughput measurements.

### Get the code and build

```bash
git clone https://github.com/akshatnavlani/mini-Redis.git
cd mini-Redis
cargo build --release
```

## Run Guide

### Start the server

The default server address is `127.0.0.1:6380`.

```bash
cargo run --release
```

Configuration is available through command-line options:

```bash
cargo run --release -- \
	--bind-address 127.0.0.1:6380 \
	--max-keys 10000 \
	--sweep-interval-ms 100
```

The available options are:

| Option | Default | Purpose |
| --- | --- | --- |
| `--bind-address` | `127.0.0.1:6380` | TCP address to listen on |
| `--max-keys` | `10000` | Maximum number of cached keys |
| `--sweep-interval-ms` | `100` | Active expiration sweep interval |
| `--threads` | `0` | Tokio workers: `1` = single-threaded runtime, `0` = one per CPU |

### Connect with Redis CLI

With the server running in another terminal:

```bash
redis-cli -p 6380 PING
redis-cli -p 6380 SET name Alice
redis-cli -p 6380 GET name
redis-cli -p 6380 SET session active EX 30
redis-cli -p 6380 TTL session
```

Expected responses include:

```text
PONG
OK
Alice
30
```

### Run the tests

```bash
cargo test
```

### Check compatibility with a real Redis client

```bash
cargo run --release -- --max-keys 200        # terminal 1
pip install redis                             # terminal 2
python scripts/redis_py_check.py 6380
```

## Architecture

```mermaid
flowchart LR
		C1[Redis client] --> L[TCP listener]
		C2[Redis client] --> L
		L --> T1[Connection task]
		L --> T2[Connection task]
		T1 --> P[RESP parser]
		T2 --> P
		P --> V[Typed command]
		V --> D[Command dispatcher]
		D --> S[(Shared LRU store)]
		S --> R[Owned response]
		R --> E[RESP encoder]
		E --> T1
		E --> T2
		W[Expiry sweeper] --> S
```

### Request lifecycle

```text
TCP bytes
		-> incremental buffer
		-> RESP frame
		-> validated Command
		-> store operation
		-> owned Response
		-> RESP bytes
```

The connection loop keeps unread bytes in a `BytesMut`. It repeatedly parses
complete frames until the buffer contains an incomplete frame. This is required
because one TCP read may contain half a request, exactly one request, or many
pipelined requests.

## Storage Design

The first store implementation is correctness-first:

```text
Arc
└── Tokio RwLock
		└── Store
				└── LruCache<Vec<u8>, Entry>
```

Each entry contains:

```text
value: Bytes
expires_at: Option<Instant>
```

Expiration has two layers:

- **Lazy expiration:** `GET`, `EXISTS`, `EXPIRE`, and `TTL` check the requested
	key before using it.
- **Active expiration:** a background Tokio task periodically scans the cache
	and removes expired entries even when clients are not reading them.

The current LRU implementation updates recency on lookups. This means cache
reads require mutable cache access and therefore use the store's write lock.
That tradeoff preserves correct LRU behavior in the V1 implementation.

## RESP2 Example

The command:

```text
SET name Alice
```

is transmitted as:

```text
*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$5\r\nAlice\r\n
```

The parser turns this into an array of bulk-string frames. The command layer
validates the array and creates a typed `SET` command. The dispatcher updates
the store, and the encoder returns:

```text
+OK\r\n
```

The parser distinguishes incomplete network input from malformed protocol data:

```text
Ok(Complete(...))  valid complete frame
Ok(Incomplete)     more TCP bytes are needed
Err(...)           invalid RESP data
```

## Repository Layout

```text
mini-Redis/
├── src/
│   ├── main.rs              CLI configuration and runtime startup
│   ├── lib.rs               library crate used by tests and benches
│   ├── commands.rs          command validation and dispatch
│   ├── server.rs            TCP listener and connection loop
│   ├── resp/
│   │   ├── mod.rs           public RESP API and response types
│   │   ├── parser.rs        incremental RESP2 parser
│   │   └── encoder.rs       RESP2 response encoder
│   └── store/
│       ├── mod.rs           shared store and operations
│       └── entry.rs         values and expiration metadata
├── tests/
│   ├── common/mod.rs        in-process server on port 0 + tiny RESP client
│   ├── protocol_tests.rs    end-to-end command/protocol tests over TCP
│   └── concurrency_stress_test.rs  multi-client consistency tests
├── examples/bench_client.rs redis-benchmark-style load generator
├── scripts/bench.ps1        single-core benchmark harness (Windows)
├── benches/resp_parser.rs   criterion parser micro-benchmark
├── rust-mini-redis-prd.md   original project requirements
└── Cargo.toml               dependencies and build metadata
```

## Development Workflow

Format and check the project before committing:

```bash
cargo fmt -- --check
cargo check
cargo test
```

### Tests

`cargo test` runs three layers:

1. **Unit tests** next to the code (`src/`): every RESP type, every strict
   prefix of a frame reported as incomplete, pipelined frames, malformed input,
   hostile lengths, binary-safe payloads, exact encoder bytes, command
   grammar/arity/errors, and deterministic store tests for LRU order and lazy
   and active expiry (time is passed in, so no sleeping).
2. **Protocol integration tests** (`tests/protocol_tests.rs`): a real server
   on an ephemeral port driven over TCP: all commands, `EX`/`PX` keys that
   really expire (with the sweeper disabled, and with only the sweeper),
   LRU eviction, Redis error wording, protocol errors, byte-by-byte partial
   frames, 1000-command pipelines, and binary keys/values.
3. **Concurrency stress tests** (`tests/concurrency_stress_test.rs`): 64
   clients on an 8-thread runtime doing mixed SET/GET/DEL/expiring writes on
   private and shared keys. Every reply is validated (no lost updates, no torn
   or cross-key values) along with the final state; plus pipelined clients, LRU
   capacity under concurrent writers, and 200 short-lived connections.

## Roadmap

### Core completion

- [x] Add parser and encoder unit tests.
- [x] Add protocol integration tests.
- [x] Add concurrent-client stress coverage.
- [x] Document measured benchmark output rather than estimates.
- [x] Verify with a real Redis client: `scripts/redis_py_check.py` drives the
  release binary with the official `redis-py` client (12/12 checks pass with
  redis-py 8.2.1: commands, binary values, 5 MB values, TTL elapsing, error
  replies, 1000-command pipeline, LRU eviction, 20 threads, connection
  handshake). Run: start the server with `--max-keys 200`, then
  `python scripts/redis_py_check.py 6380`.
- [ ] Verify with the `redis-cli` / `redis-benchmark` binaries (not installed
  on the development machine yet).

### Performance comparison

- Capture a V1 baseline using the global `RwLock` and LRU cache.
- Add a DashMap-based experimental implementation.
- Run the same workload and record the throughput delta.
- Keep the V1 baseline available for comparison.

### Deliberate non-goals

Persistence, replication, clustering, Pub/Sub, transactions, Lua scripting,
and full RESP3 support are intentionally outside the first version. The goal is
to finish a small, understandable, measurable server before adding Redis-wide
feature breadth.

## Benchmark

**Method.** `redis-benchmark` is not installed on the development machine, so
`examples/bench_client.rs` reproduces its knobs (`-c` clients, `-n` requests,
`-P` pipeline depth, `-r` random keyspace, `-d` value size). It checks every
reply and aborts on any error reply. `scripts/bench.ps1` starts the release
server with `--threads 1` (single-threaded Tokio runtime) and pins it to
**one CPU** with Windows processor affinity. The client runs on the other
CPUs, also kept off the server core's hyperthread sibling.

Workload: 50 connections, 200,000 requests per test, random keys from a
100,000-key space, 3-byte values. Machine: Intel i5-12500H laptop (4 P-cores
+ 8 E-cores), Windows 11, TCP loopback. Other workloads were running on the
machine, so the runs were noisy. Below are **medians of 4 interleaved old/new
rounds** (range in brackets), with the server on P-core 0:

| Build | SET, no pipeline | GET, no pipeline | SET, pipeline 16 | GET, pipeline 16 |
|---|---|---|---|---|
| Before (original code, default runtime) | 61.7k ops/s (32.9k–65.5k) | 57.0k (43.8k–61.2k) | 103.4k (49.3k–106.9k) | 102.8k (53.5k–111.6k) |
| After (`--threads 1`) | **74.7k ops/s** (48.2k–75.3k) | **70.6k** (47.6k–74.2k) | **483.6k** (92.3k–516.7k) | **552.5k** (469.8k–627.5k) |

The server process used 80–90% of its one core during non-pipelined runs, so
the server is the bottleneck. Its cost is mostly one socket read plus one write
syscall per request. Pipelining amortizes those syscalls, which is why replying
to a whole batch with a single write gave the ~5x pipelined gain.

Caveats, stated plainly: when the server was pinned to an **E-core** (CPU 15)
under the same background load, non-pipelined throughput was only ~35k ops/s
(median of 5; old code ~32–34k). One earlier run on CPU 0, without excluding
its hyperthread sibling, also dipped to 24.6k SET/s. These are loopback
numbers from a custom client, not `redis-benchmark`.

Raw output of every run: [benchmarks/results-2026-11-07.txt](benchmarks/results-2026-11-07.txt).

Reproduce:

```powershell
cargo build --release --bins --examples
powershell -File scripts/bench.ps1 -ServerCore 0 -ClientExcludeMask 2 -Pipelines 1,16 -Tests set,get
```

## Design Notes

The original requirements and design tradeoffs are documented in
[rust-mini-redis-prd.md](rust-mini-redis-prd.md).

## License

No license has been selected for this repository yet. Add a license before
distributing the project publicly.
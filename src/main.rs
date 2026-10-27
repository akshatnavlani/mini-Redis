// Entry point: parse CLI options, build the Tokio runtime, start the server.
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use mini_redis::{server, store};

#[derive(Debug, Parser)]
#[command(name = "mini-redis")]
#[command(about = "A small Redis-compatible server")]
struct Config {
    #[arg(long, default_value = "127.0.0.1:6380")]
    bind_address: SocketAddr,
    #[arg(long, default_value_t = 10_000)]
    max_keys: usize,
    #[arg(long, default_value_t = 100)]
    sweep_interval_ms: u64,
    /// Tokio worker threads. 1 = single-threaded (current_thread) runtime,
    /// 0 = Tokio's default (one worker per CPU).
    #[arg(long, default_value_t = 0)]
    threads: usize,
}

// Function reference: MAIN-001
// Description: Parse configuration, initialize logging, create the Tokio
// runtime, and hand control to the server module.
fn main() -> io::Result<()> {
    let config = Config::parse();
    tracing_subscriber::fmt::init();
    if config.sweep_interval_ms == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "sweep-interval-ms must be greater than zero",
        ));
    }
    let store_handle = store::new_store(config.max_keys).map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid store configuration: {error:?}"),
        )
    })?;
    let sweep_interval = Duration::from_millis(config.sweep_interval_ms);

    let runtime = match config.threads {
        1 => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?,
        0 => tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?,
        n => tokio::runtime::Builder::new_multi_thread()
            .worker_threads(n)
            .enable_all()
            .build()?,
    };
    runtime.block_on(server::run(
        config.bind_address,
        store_handle,
        sweep_interval,
    ))
}

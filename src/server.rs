// TCP server.
//
// One Tokio task per client connection plus one background expiry sweeper.
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::commands::{dispatch, parse_command};
use crate::resp::{FrameParseResult, Response, encode_into, parse_frame};
use crate::store::{self, StoreHandle};

// Function reference: SERVER-001
// Function name: run
// Input: bind address, store, sweep interval.
// Output: never returns unless the listener fails.
// Description: Bind the listener and hand it to `serve`.
pub async fn run(
    bind_address: SocketAddr,
    store_handle: StoreHandle,
    sweep_interval: Duration,
) -> io::Result<()> {
    let listener = TcpListener::bind(bind_address).await?;
    tracing::info!(address = %listener.local_addr()?, "mini-redis listening");
    serve(listener, store_handle, sweep_interval).await
}

// Function reference: SERVER-001b
// Function name: serve
// Input: an already-bound listener (tests bind 127.0.0.1:0 to get a free port).
// Description: Start the expiry sweeper, accept clients forever, and spawn one
// lightweight task per connection.
pub async fn serve(
    listener: TcpListener,
    store_handle: StoreHandle,
    sweep_interval: Duration,
) -> io::Result<()> {
    tokio::spawn(run_expiry_sweeper(
        Arc::clone(&store_handle),
        sweep_interval,
    ));
    loop {
        let (stream, peer) = listener.accept().await?;
        let client_store = Arc::clone(&store_handle);
        tokio::spawn(async move {
            if let Err(error) = handle_connection(stream, client_store).await {
                tracing::debug!(%peer, %error, "client connection closed with error");
            }
        });
    }
}

// Function reference: SERVER-002
// Function name: handle_connection
// Input: accepted TCP stream and shared store.
// Output: Ok(()) when the client disconnects cleanly.
// Description: Read into a buffer, drain every complete (possibly pipelined)
// frame, encode all replies into one output buffer, then write that buffer
// with a single write. Unconsumed bytes (a partial frame) stay in the buffer
// until the next read completes them.
// Why it exists: TCP reads are not command boundaries, and replying to a
// pipeline with one write instead of N is what makes pipelining fast.
pub async fn handle_connection(mut stream: TcpStream, store_handle: StoreHandle) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut read_buffer = BytesMut::with_capacity(16 * 1024);
    let mut write_buffer = BytesMut::with_capacity(16 * 1024);
    loop {
        if stream.read_buf(&mut read_buffer).await? == 0 {
            // EOF. Any half-received frame is simply discarded.
            return Ok(());
        }

        let mut consumed = 0;
        let mut protocol_error = None;
        loop {
            let command = match parse_frame(&read_buffer, consumed) {
                Ok(FrameParseResult::Incomplete) => break,
                Ok(FrameParseResult::Complete {
                    frame,
                    next_position,
                }) => {
                    consumed = next_position;
                    // `parse_command` copies what it needs, so the borrow of
                    // `read_buffer` ends here, before any `.await`.
                    parse_command(frame)
                }
                Err(error) => {
                    protocol_error = Some(error);
                    break;
                }
            };
            let response = match command {
                Ok(command) => dispatch(command, &store_handle).await,
                Err(error) => error.to_response(),
            };
            encode_into(&response, &mut write_buffer);
        }
        read_buffer.advance(consumed);

        if let Some(error) = protocol_error {
            // Like Redis: report the protocol error, then drop the client,
            // because we can no longer find the next frame boundary.
            let message = format!("ERR Protocol error: {error}");
            encode_into(&Response::Error(message.into()), &mut write_buffer);
            stream.write_all(&write_buffer).await?;
            stream.shutdown().await?;
            return Err(io::Error::new(io::ErrorKind::InvalidData, error));
        }

        if !write_buffer.is_empty() {
            stream.write_all(&write_buffer).await?;
            write_buffer.clear();
        }
    }
}

// Function reference: SERVER-003
// Function name: run_expiry_sweeper
// Input: shared store and configured interval.
// Description: Periodically invoke active expiry cleanup.
// Why it exists: Memory must be reclaimed even when no client reads the keys.
pub async fn run_expiry_sweeper(store_handle: StoreHandle, sweep_interval: Duration) {
    let mut interval = tokio::time::interval(sweep_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let removed_count = store::remove_expired(&store_handle, Instant::now()).await;
        if removed_count > 0 {
            tracing::debug!(removed_count, "removed expired keys");
        }
    }
}

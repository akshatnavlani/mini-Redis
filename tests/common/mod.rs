// Shared helpers for integration tests: start an in-process server on an
// ephemeral port and talk to it with a minimal RESP client.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::time::Duration;

use bytes::{Buf, BytesMut};
use mini_redis::resp::{Frame, FrameParseResult, parse_frame};
use mini_redis::server;
use mini_redis::store::{self, StoreHandle};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Owned copy of a RESP reply, so tests can keep it after the buffer moves on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Vec<u8>),
    Nil,
    Array(Vec<Reply>),
    NilArray,
}

impl Reply {
    pub fn ok() -> Self {
        Reply::Simple("OK".into())
    }
    pub fn bulk(value: impl AsRef<[u8]>) -> Self {
        Reply::Bulk(value.as_ref().to_vec())
    }
    pub fn err(message: &str) -> Self {
        Reply::Error(message.into())
    }
}

fn to_reply(frame: Frame<'_>) -> Reply {
    match frame {
        Frame::SimpleString(s) => Reply::Simple(String::from_utf8_lossy(s).into_owned()),
        Frame::Error(s) => Reply::Error(String::from_utf8_lossy(s).into_owned()),
        Frame::Integer(n) => Reply::Integer(n),
        Frame::BulkString(Some(b)) => Reply::Bulk(b.to_vec()),
        Frame::BulkString(None) => Reply::Nil,
        Frame::Array(items) => Reply::Array(items.into_iter().map(to_reply).collect()),
        Frame::NullArray => Reply::NilArray,
    }
}

pub struct TestServer {
    pub addr: SocketAddr,
    pub store: StoreHandle,
}

/// Starts a server on 127.0.0.1:0 (the OS picks a free port) inside the
/// current test's Tokio runtime. It dies with the runtime at test end.
pub async fn start_server(max_keys: usize, sweep_interval: Duration) -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let store = store::new_store(max_keys).unwrap();
    let server_store = store.clone();
    tokio::spawn(async move {
        let _ = server::serve(listener, server_store, sweep_interval).await;
    });
    TestServer { addr, store }
}

/// Default server: plenty of room, fast sweeper.
pub async fn start_default() -> TestServer {
    start_server(100_000, Duration::from_millis(50)).await
}

pub fn encode_command(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
    out
}

pub struct Client {
    pub stream: TcpStream,
    buffer: BytesMut,
}

impl Client {
    pub async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.expect("connect");
        stream.set_nodelay(true).unwrap();
        Client {
            stream,
            buffer: BytesMut::with_capacity(4096),
        }
    }

    pub async fn send_raw(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.expect("write");
    }

    /// Reads exactly one reply. Panics on EOF or after 5 s.
    pub async fn read_reply(&mut self) -> Reply {
        tokio::time::timeout(Duration::from_secs(5), self.try_read_reply())
            .await
            .expect("timed out waiting for reply")
            .expect("connection closed before a full reply")
    }

    /// `None` if the server closed the connection.
    pub async fn try_read_reply(&mut self) -> Option<Reply> {
        loop {
            if let FrameParseResult::Complete {
                frame,
                next_position,
            } = parse_frame(&self.buffer, 0).expect("server sent invalid RESP")
            {
                let reply = to_reply(frame);
                self.buffer.advance(next_position);
                return Some(reply);
            }
            if self.stream.read_buf(&mut self.buffer).await.ok()? == 0 {
                return None;
            }
        }
    }

    /// True if no bytes arrive within `wait`.
    pub async fn nothing_pending(&mut self, wait: Duration) -> bool {
        if !self.buffer.is_empty() {
            return false;
        }
        let mut byte = [0u8; 1];
        tokio::time::timeout(wait, self.stream.peek(&mut byte))
            .await
            .is_err()
    }

    pub async fn cmd(&mut self, parts: &[&[u8]]) -> Reply {
        self.send_raw(&encode_command(parts)).await;
        self.read_reply().await
    }

    /// Convenience for whitespace-separated, text-only commands.
    pub async fn cmd_str(&mut self, line: &str) -> Reply {
        let parts: Vec<&[u8]> = line.split_whitespace().map(str::as_bytes).collect();
        self.cmd(&parts).await
    }
}

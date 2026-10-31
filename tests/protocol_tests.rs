// End-to-end protocol tests: a real server on an ephemeral port, driven over
// raw TCP. Parser/encoder/store unit tests live next to the code in `src/`;
// these prove the layers work together on the wire.
mod common;

use std::time::Duration;

use common::{Client, Reply, encode_command, start_default, start_server};

const NO_SWEEP: Duration = Duration::from_secs(3600);

#[tokio::test]
async fn ping() {
    let server = start_default().await;
    let mut client = Client::connect(server.addr).await;
    // Exact bytes, not just the parsed value.
    client.send_raw(b"*1\r\n$4\r\nPING\r\n").await;
    let mut raw = [0u8; 7];
    tokio::io::AsyncReadExt::read_exact(&mut client.stream, &mut raw)
        .await
        .unwrap();
    assert_eq!(&raw, b"+PONG\r\n");
    assert_eq!(client.cmd_str("ping hello").await, Reply::bulk("hello"));
}

#[tokio::test]
async fn set_get_overwrite_and_missing() {
    let server = start_default().await;
    let mut c = Client::connect(server.addr).await;
    assert_eq!(c.cmd_str("GET name").await, Reply::Nil);
    assert_eq!(c.cmd_str("SET name Alice").await, Reply::ok());
    assert_eq!(c.cmd_str("GET name").await, Reply::bulk("Alice"));
    assert_eq!(c.cmd_str("SET name Bob").await, Reply::ok());
    assert_eq!(c.cmd_str("GET name").await, Reply::bulk("Bob"));
    // Empty value is present, not nil.
    assert_eq!(c.cmd(&[b"SET", b"empty", b""]).await, Reply::ok());
    assert_eq!(c.cmd_str("GET empty").await, Reply::bulk(""));
    // Command names are case-insensitive, keys are not.
    assert_eq!(c.cmd_str("get NAME").await, Reply::Nil);
    assert_eq!(c.cmd_str("gEt name").await, Reply::bulk("Bob"));
}

#[tokio::test]
async fn keys_and_values_are_binary_safe() {
    let server = start_default().await;
    let mut c = Client::connect(server.addr).await;
    let key: &[u8] = b"k\r\n\0\xff";
    let value: Vec<u8> = (0u8..=255)
        .chain(b"\r\n*1\r\n$4\r\nPING\r\n".iter().copied())
        .collect();
    assert_eq!(c.cmd(&[b"SET", key, &value]).await, Reply::ok());
    assert_eq!(c.cmd(&[b"GET", key]).await, Reply::Bulk(value));
    // The embedded "PING" inside the value must not have been executed.
    assert!(c.nothing_pending(Duration::from_millis(100)).await);
}

#[tokio::test]
async fn large_value_round_trip() {
    let server = start_default().await;
    let mut c = Client::connect(server.addr).await;
    let value: Vec<u8> = (0..2 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    assert_eq!(c.cmd(&[b"SET", b"big", &value]).await, Reply::ok());
    assert_eq!(c.cmd(&[b"GET", b"big"]).await, Reply::Bulk(value));
}

#[tokio::test]
async fn del_and_exists_count_keys() {
    let server = start_default().await;
    let mut c = Client::connect(server.addr).await;
    c.cmd_str("SET a 1").await;
    c.cmd_str("SET b 2").await;
    assert_eq!(c.cmd_str("EXISTS a").await, Reply::Integer(1));
    assert_eq!(c.cmd_str("EXISTS a b missing a").await, Reply::Integer(3));
    assert_eq!(c.cmd_str("DEL a missing").await, Reply::Integer(1));
    assert_eq!(c.cmd_str("DEL a").await, Reply::Integer(0));
    assert_eq!(c.cmd_str("EXISTS a").await, Reply::Integer(0));
    assert_eq!(c.cmd_str("GET a").await, Reply::Nil);
    assert_eq!(c.cmd_str("DEL b b").await, Reply::Integer(1));
}

#[tokio::test]
async fn expire_and_ttl_states() {
    let server = start_default().await;
    let mut c = Client::connect(server.addr).await;
    assert_eq!(c.cmd_str("TTL missing").await, Reply::Integer(-2));
    assert_eq!(c.cmd_str("EXPIRE missing 10").await, Reply::Integer(0));
    c.cmd_str("SET k v").await;
    assert_eq!(c.cmd_str("TTL k").await, Reply::Integer(-1));
    assert_eq!(c.cmd_str("EXPIRE k 100").await, Reply::Integer(1));
    assert_eq!(c.cmd_str("TTL k").await, Reply::Integer(100));
    assert_eq!(c.cmd_str("SET s v EX 30").await, Reply::ok());
    assert_eq!(c.cmd_str("TTL s").await, Reply::Integer(30));
    assert_eq!(c.cmd_str("SET p v PX 5000").await, Reply::ok());
    assert_eq!(c.cmd_str("TTL p").await, Reply::Integer(5));
    // A plain SET removes the TTL.
    c.cmd_str("SET s v2").await;
    assert_eq!(c.cmd_str("TTL s").await, Reply::Integer(-1));
    // EXPIRE with a non-positive TTL deletes the key.
    assert_eq!(c.cmd_str("EXPIRE k 0").await, Reply::Integer(1));
    assert_eq!(c.cmd_str("GET k").await, Reply::Nil);
    assert_eq!(c.cmd_str("TTL k").await, Reply::Integer(-2));
    assert_eq!(c.cmd_str("EXPIRE s -1").await, Reply::Integer(1));
    assert_eq!(c.cmd_str("EXISTS s").await, Reply::Integer(0));
}

#[tokio::test]
async fn set_ex_really_expires_lazily() {
    // Sweeper effectively off: only lazy expiry can hide the key.
    let server = start_server(1000, NO_SWEEP).await;
    let mut c = Client::connect(server.addr).await;
    assert_eq!(c.cmd_str("SET temp v EX 1").await, Reply::ok());
    assert_eq!(c.cmd_str("SET fast v PX 150").await, Reply::ok());
    assert_eq!(c.cmd_str("GET temp").await, Reply::bulk("v"));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(c.cmd_str("GET fast").await, Reply::Nil);
    assert_eq!(c.cmd_str("GET temp").await, Reply::bulk("v"));
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(
        server.store.read().await.len(),
        1,
        "still physically present"
    );
    assert_eq!(c.cmd_str("GET temp").await, Reply::Nil);
    assert_eq!(c.cmd_str("TTL temp").await, Reply::Integer(-2));
    assert_eq!(server.store.read().await.len(), 0, "removed by the read");
}

#[tokio::test]
async fn expire_command_really_expires() {
    let server = start_server(1000, NO_SWEEP).await;
    let mut c = Client::connect(server.addr).await;
    c.cmd_str("SET k v").await;
    assert_eq!(c.cmd_str("EXPIRE k 1").await, Reply::Integer(1));
    assert_eq!(c.cmd_str("EXISTS k").await, Reply::Integer(1));
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(c.cmd_str("EXISTS k").await, Reply::Integer(0));
}

#[tokio::test]
async fn background_sweeper_removes_keys_nobody_reads() {
    let server = start_server(1000, Duration::from_millis(25)).await;
    let mut c = Client::connect(server.addr).await;
    for i in 0..50 {
        c.cmd(&[b"SET", format!("tmp{i}").as_bytes(), b"v", b"PX", b"100"])
            .await;
    }
    c.cmd_str("SET keep v").await;
    assert_eq!(server.store.read().await.len(), 51);
    // No client touches the keys; only the active sweeper can remove them.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while server.store.read().await.len() > 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "sweeper did not run"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(c.cmd_str("GET keep").await, Reply::bulk("v"));
}

#[tokio::test]
async fn lru_eviction_over_the_wire() {
    let server = start_server(3, NO_SWEEP).await;
    let mut c = Client::connect(server.addr).await;
    c.cmd_str("SET a 1").await;
    c.cmd_str("SET b 2").await;
    c.cmd_str("SET c 3").await;
    assert_eq!(c.cmd_str("GET a").await, Reply::bulk("1")); // a is now most recent
    c.cmd_str("SET d 4").await; // evicts b, the least recently used
    assert_eq!(c.cmd_str("GET b").await, Reply::Nil);
    assert_eq!(c.cmd_str("EXISTS a c d").await, Reply::Integer(3));
    assert_eq!(server.store.read().await.len(), 3);
}

#[tokio::test]
async fn wrong_arity_errors_use_redis_wording() {
    let server = start_default().await;
    let mut c = Client::connect(server.addr).await;
    for (line, name) in [
        ("GET", "get"),
        ("GET a b", "get"),
        ("SET k", "set"),
        ("DEL", "del"),
        ("EXISTS", "exists"),
        ("EXPIRE k", "expire"),
        ("EXPIRE k 1 2", "expire"),
        ("TTL", "ttl"),
        ("PING a b", "ping"),
    ] {
        assert_eq!(
            c.cmd_str(line).await,
            Reply::err(&format!(
                "ERR wrong number of arguments for '{name}' command"
            )),
            "{line}"
        );
    }
    // The connection is still healthy afterwards.
    assert_eq!(c.cmd_str("PING").await, Reply::Simple("PONG".into()));
}

#[tokio::test]
async fn unknown_commands_and_bad_arguments() {
    let server = start_default().await;
    let mut c = Client::connect(server.addr).await;
    assert_eq!(
        c.cmd_str("FLUSHALL").await,
        Reply::err("ERR unknown command 'FLUSHALL'")
    );
    assert_eq!(
        c.cmd_str("SET k v EX").await,
        Reply::err("ERR syntax error")
    );
    assert_eq!(
        c.cmd_str("SET k v NX").await,
        Reply::err("ERR syntax error")
    );
    assert_eq!(
        c.cmd_str("SET k v EX 0").await,
        Reply::err("ERR invalid expire time in 'set' command")
    );
    assert_eq!(
        c.cmd_str("SET k v EX abc").await,
        Reply::err("ERR value is not an integer or out of range")
    );
    assert_eq!(
        c.cmd_str("EXPIRE k soon").await,
        Reply::err("ERR value is not an integer or out of range")
    );
    // None of the rejected SETs created the key.
    assert_eq!(c.cmd_str("EXISTS k").await, Reply::Integer(0));
    // A well-formed RESP value that is not a command array.
    c.send_raw(b"+PING\r\n").await;
    assert!(matches!(c.read_reply().await, Reply::Error(e) if e.starts_with("ERR Protocol error")));
    c.send_raw(b"*0\r\n").await;
    assert_eq!(c.read_reply().await, Reply::err("ERR empty command"));
    assert_eq!(c.cmd_str("PING").await, Reply::Simple("PONG".into()));
}

#[tokio::test]
async fn malformed_resp_gets_error_then_disconnect() {
    let server = start_default().await;
    let mut c = Client::connect(server.addr).await;
    assert_eq!(c.cmd_str("SET survivor yes").await, Reply::ok());
    // Payload longer than its declared length: framing is lost.
    c.send_raw(b"*1\r\n$4\r\nPINGXX\r\n").await;
    match c.read_reply().await {
        Reply::Error(message) => assert!(message.starts_with("ERR Protocol error"), "{message}"),
        other => panic!("expected protocol error, got {other:?}"),
    }
    assert_eq!(
        c.try_read_reply().await,
        None,
        "server should close the connection"
    );
    // The server itself is fine.
    let mut other = Client::connect(server.addr).await;
    assert_eq!(other.cmd_str("GET survivor").await, Reply::bulk("yes"));

    for garbage in [&b"hello\r\n"[..], b"$-5\r\n", b"*abc\r\n", b"$3\r\nabc\n"] {
        let mut c = Client::connect(server.addr).await;
        c.send_raw(garbage).await;
        assert!(
            matches!(c.read_reply().await, Reply::Error(e) if e.starts_with("ERR Protocol error")),
            "{garbage:?}"
        );
        assert_eq!(c.try_read_reply().await, None);
    }
}

#[tokio::test]
async fn partial_frames_are_buffered_until_complete() {
    let server = start_default().await;
    let mut c = Client::connect(server.addr).await;
    let request = encode_command(&[b"SET", b"split", b"value-across-reads"]);
    // Deliver one byte at a time with pauses so each arrives in its own read.
    for (index, byte) in request.iter().enumerate() {
        c.send_raw(&[*byte]).await;
        if index % 7 == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
    assert_eq!(c.read_reply().await, Reply::ok());

    // Half a command produces no reply at all...
    let get = encode_command(&[b"GET", b"split"]);
    let (first, second) = get.split_at(get.len() / 2);
    c.send_raw(first).await;
    assert!(c.nothing_pending(Duration::from_millis(150)).await);
    // ...until the rest arrives.
    c.send_raw(second).await;
    assert_eq!(c.read_reply().await, Reply::bulk("value-across-reads"));

    // Split exactly between "\r" and "\n".
    c.send_raw(b"*1\r\n$4\r\nPING\r").await;
    assert!(c.nothing_pending(Duration::from_millis(100)).await);
    c.send_raw(b"\n").await;
    assert_eq!(c.read_reply().await, Reply::Simple("PONG".into()));
}

#[tokio::test]
async fn pipelined_commands_get_ordered_replies() {
    let server = start_default().await;
    let mut c = Client::connect(server.addr).await;
    let mut batch = Vec::new();
    for i in 0..500 {
        let key = format!("k{i}");
        batch.extend(encode_command(&[
            b"SET",
            key.as_bytes(),
            i.to_string().as_bytes(),
        ]));
        batch.extend(encode_command(&[b"GET", key.as_bytes()]));
    }
    batch.extend(encode_command(&[b"DEL", b"k0", b"k1", b"nope"]));
    batch.extend(encode_command(&[b"NOPE"]));
    batch.extend(encode_command(&[b"PING"]));
    // One write for all 1003 commands.
    c.send_raw(&batch).await;
    for i in 0..500 {
        assert_eq!(c.read_reply().await, Reply::ok());
        assert_eq!(c.read_reply().await, Reply::bulk(i.to_string()));
    }
    assert_eq!(c.read_reply().await, Reply::Integer(2));
    assert_eq!(
        c.read_reply().await,
        Reply::err("ERR unknown command 'NOPE'")
    );
    assert_eq!(c.read_reply().await, Reply::Simple("PONG".into()));
    assert!(c.nothing_pending(Duration::from_millis(100)).await);
}

#[tokio::test]
async fn pipeline_ending_in_a_partial_frame() {
    let server = start_default().await;
    let mut c = Client::connect(server.addr).await;
    let mut bytes = encode_command(&[b"SET", b"a", b"1"]);
    bytes.extend(encode_command(&[b"GET", b"a"]));
    let tail = encode_command(&[b"GET", b"a"]);
    bytes.extend_from_slice(&tail[..5]);
    c.send_raw(&bytes).await;
    assert_eq!(c.read_reply().await, Reply::ok());
    assert_eq!(c.read_reply().await, Reply::bulk("1"));
    assert!(c.nothing_pending(Duration::from_millis(100)).await);
    c.send_raw(&tail[5..]).await;
    assert_eq!(c.read_reply().await, Reply::bulk("1"));
}

#[tokio::test]
async fn clients_share_one_keyspace() {
    let server = start_default().await;
    let mut writer = Client::connect(server.addr).await;
    let mut reader = Client::connect(server.addr).await;
    writer.cmd_str("SET shared hello").await;
    assert_eq!(reader.cmd_str("GET shared").await, Reply::bulk("hello"));
    reader.cmd_str("DEL shared").await;
    assert_eq!(writer.cmd_str("GET shared").await, Reply::Nil);
}

#[tokio::test]
async fn client_disconnect_mid_frame_does_not_affect_server() {
    let server = start_default().await;
    {
        let mut c = Client::connect(server.addr).await;
        c.send_raw(b"*3\r\n$3\r\nSET\r\n$1\r\nx").await;
    } // dropped mid-frame
    let mut c = Client::connect(server.addr).await;
    assert_eq!(c.cmd_str("EXISTS x").await, Reply::Integer(0));
    assert_eq!(c.cmd_str("PING").await, Reply::Simple("PONG".into()));
}

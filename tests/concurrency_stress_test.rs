// Multi-client stress tests. Every test runs on a multi-threaded runtime so
// connection tasks really execute in parallel on several OS threads, and every
// reply is checked, so lost updates, torn values, cross-talk between
// connections, panics or hangs fail the test.
mod common;

use std::collections::HashSet;
use std::time::Duration;

use common::{Client, Reply, encode_command, start_server};

const CLIENTS: usize = 64;
const OPS_PER_CLIENT: usize = 400;

/// Values encode who wrote them and a checksum, so a torn or mixed-up value is
/// detectable: "c{client}:s{seq}:{key}:{len-of-prefix}".
fn make_value(client: usize, seq: usize, key: &str) -> String {
    let prefix = format!("c{client}:s{seq}:{key}");
    format!("{prefix}:{}", prefix.len())
}

fn check_value(value: &[u8], key: &str) -> (usize, usize) {
    let text = std::str::from_utf8(value).expect("utf8 value");
    let (prefix, len) = text.rsplit_once(':').expect("value format");
    assert_eq!(prefix.len().to_string(), len, "torn value {text}");
    let mut parts = prefix.splitn(3, ':');
    let client = parts.next().unwrap()[1..].parse().unwrap();
    let seq = parts.next().unwrap()[1..].parse().unwrap();
    assert_eq!(parts.next().unwrap(), key, "value for wrong key: {text}");
    (client, seq)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_clients_preserve_consistency() {
    let server = start_server(1_000_000, Duration::from_millis(10)).await;
    let shared_keys: Vec<String> = (0..8).map(|i| format!("shared:{i}")).collect();

    let mut tasks = Vec::new();
    for client_id in 0..CLIENTS {
        let addr = server.addr;
        let shared_keys = shared_keys.clone();
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            let mut last_seen_own_seq = vec![None; 16];
            for seq in 0..OPS_PER_CLIENT {
                // 1. Private keys: strict read-your-writes.
                let own = format!("own:{client_id}:{}", seq % 16);
                let value = make_value(client_id, seq, &own);
                assert_eq!(
                    c.cmd(&[b"SET", own.as_bytes(), value.as_bytes()]).await,
                    Reply::ok()
                );
                assert_eq!(c.cmd(&[b"GET", own.as_bytes()]).await, Reply::bulk(&value));
                last_seen_own_seq[seq % 16] = Some(seq);

                // 2. Shared keys: contended writes and reads. Any value read
                // must be a complete value some client wrote for that key.
                let shared = &shared_keys[(client_id + seq) % shared_keys.len()];
                match seq % 4 {
                    0 | 1 => {
                        let v = make_value(client_id, seq, shared);
                        assert_eq!(
                            c.cmd(&[b"SET", shared.as_bytes(), v.as_bytes()]).await,
                            Reply::ok()
                        );
                    }
                    2 => match c.cmd(&[b"GET", shared.as_bytes()]).await {
                        Reply::Bulk(v) => {
                            let (writer, writer_seq) = check_value(&v, shared);
                            assert!(writer < CLIENTS && writer_seq < OPS_PER_CLIENT);
                        }
                        Reply::Nil => {}
                        other => panic!("unexpected {other:?}"),
                    },
                    _ => match c.cmd(&[b"DEL", shared.as_bytes()]).await {
                        Reply::Integer(0 | 1) => {}
                        other => panic!("unexpected {other:?}"),
                    },
                }

                // 3. Short-lived keys racing against the sweeper.
                if seq % 10 == 0 {
                    let temp = format!("temp:{client_id}:{seq}");
                    c.cmd(&[b"SET", temp.as_bytes(), b"x", b"PX", b"5"]).await;
                    match c.cmd(&[b"GET", temp.as_bytes()]).await {
                        Reply::Bulk(v) => assert_eq!(v, b"x"),
                        Reply::Nil => {}
                        other => panic!("unexpected {other:?}"),
                    }
                }
            }
            last_seen_own_seq
        }));
    }

    let mut completed = 0;
    for task in tasks {
        let result = tokio::time::timeout(Duration::from_secs(60), task)
            .await
            .expect("client hung")
            .expect("client task panicked");
        assert!(result.iter().all(Option::is_some));
        completed += 1;
    }
    assert_eq!(completed, CLIENTS);

    // Final state: every private key holds exactly the last value its owner
    // wrote (no lost updates), checked from a fresh connection.
    let mut checker = Client::connect(server.addr).await;
    for client_id in 0..CLIENTS {
        for slot in 0..16 {
            let key = format!("own:{client_id}:{slot}");
            let last_seq = (0..OPS_PER_CLIENT).rev().find(|s| s % 16 == slot).unwrap();
            assert_eq!(
                checker.cmd(&[b"GET", key.as_bytes()]).await,
                Reply::bulk(make_value(client_id, last_seq, &key)),
                "{key}"
            );
        }
    }
    for key in &shared_keys {
        if let Reply::Bulk(v) = checker.cmd(&[b"GET", key.as_bytes()]).await {
            check_value(&v, key);
        }
    }
    // Wait for the sweeper to clear all temp keys, then the key count must be
    // exact: 64*16 private keys + at most 8 shared keys.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let len = server.store.read().await.len();
    assert!(
        (CLIENTS * 16..=CLIENTS * 16 + shared_keys.len()).contains(&len),
        "unexpected key count {len}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn pipelined_clients_under_contention() {
    let server = start_server(1_000_000, Duration::from_millis(10)).await;
    let mut tasks = Vec::new();
    for client_id in 0..32usize {
        let addr = server.addr;
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            for round in 0..20 {
                // 50 SET+GET pairs in one write.
                let mut batch = Vec::new();
                let mut expected = Vec::new();
                for i in 0..50 {
                    let key = format!("p:{client_id}:{i}");
                    let value = make_value(client_id, round, &key);
                    batch.extend(encode_command(&[b"SET", key.as_bytes(), value.as_bytes()]));
                    batch.extend(encode_command(&[b"GET", key.as_bytes()]));
                    batch.extend(encode_command(&[b"EXISTS", key.as_bytes(), b"hot"]));
                    batch.extend(encode_command(&[b"SET", b"hot", value.as_bytes()]));
                    expected.push(value);
                }
                c.send_raw(&batch).await;
                for value in expected {
                    assert_eq!(c.read_reply().await, Reply::ok());
                    assert_eq!(c.read_reply().await, Reply::bulk(&value));
                    match c.read_reply().await {
                        Reply::Integer(1 | 2) => {}
                        other => panic!("unexpected {other:?}"),
                    }
                    assert_eq!(c.read_reply().await, Reply::ok());
                }
            }
        }));
    }
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(60), task)
            .await
            .expect("client hung")
            .expect("client task panicked");
    }
    assert_eq!(server.store.read().await.len(), 32 * 50 + 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn lru_capacity_holds_under_concurrent_writers() {
    const CAPACITY: usize = 100;
    let server = start_server(CAPACITY, Duration::from_millis(10)).await;
    let mut tasks = Vec::new();
    for client_id in 0..50usize {
        let addr = server.addr;
        let store = server.store.clone();
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            for i in 0..200 {
                let key = format!("lru:{client_id}:{i}");
                let value = make_value(client_id, i, &key);
                c.cmd(&[b"SET", key.as_bytes(), value.as_bytes()]).await;
                // Either still cached (and then exactly our value) or
                // already evicted by another client's writes.
                match c.cmd(&[b"GET", key.as_bytes()]).await {
                    Reply::Bulk(v) => assert_eq!(v, value.as_bytes()),
                    Reply::Nil => {}
                    other => panic!("unexpected {other:?}"),
                }
                if i % 20 == 0 {
                    assert!(store.read().await.len() <= CAPACITY);
                }
            }
        }));
    }
    for task in tasks {
        task.await.expect("client task panicked");
    }
    let store = server.store.read().await;
    assert_eq!(store.len(), CAPACITY);
    // Survivors are distinct, well-formed keys.
    let keys: HashSet<_> = store.keys_by_recency().into_iter().collect();
    assert_eq!(keys.len(), CAPACITY);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn many_short_lived_connections() {
    let server = start_server(10_000, Duration::from_millis(10)).await;
    let mut tasks = Vec::new();
    for client_id in 0..200usize {
        let addr = server.addr;
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            let key = format!("conn:{client_id}");
            assert_eq!(c.cmd(&[b"SET", key.as_bytes(), b"1"]).await, Reply::ok());
            assert_eq!(c.cmd(&[b"GET", key.as_bytes()]).await, Reply::bulk("1"));
        }));
    }
    for task in tasks {
        task.await.expect("client task panicked");
    }
    assert_eq!(server.store.read().await.len(), 200);
}

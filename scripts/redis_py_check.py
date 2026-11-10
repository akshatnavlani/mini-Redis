"""Compatibility check: drive the mini-redis release binary with the official redis-py client."""
import sys
import threading
import time

import redis

PORT = int(sys.argv[1])
results = []


def check(name, fn):
    try:
        fn()
        results.append((name, True, ""))
    except Exception as exc:  # noqa: BLE001
        results.append((name, False, f"{type(exc).__name__}: {exc}"))


r = redis.Redis(host="127.0.0.1", port=PORT, protocol=2, socket_timeout=5)
rb = redis.Redis(host="127.0.0.1", port=PORT, protocol=2, socket_timeout=5)  # raw bytes


def t_ping():
    assert r.ping() is True
    # redis-py maps every PING reply to a bool (== "PONG"); read it raw.
    raw = redis.Redis(host="127.0.0.1", port=PORT, protocol=2)
    raw.set_response_callback("PING", lambda response, **kwargs: response)
    assert raw.execute_command("PING", "hello") == b"hello"


def t_set_get():
    assert r.set("name", "Alice") is True
    assert r.get("name") == b"Alice"
    assert r.set("name", "Bob") is True
    assert r.get("name") == b"Bob"
    assert r.get("missing") is None
    assert r.set("empty", "") is True
    assert r.get("empty") == b""


def t_binary():
    key = b"k\r\n\x00\xff"
    value = bytes(range(256)) + b"\r\n*1\r\n$4\r\nPING\r\n"
    assert rb.set(key, value) is True
    assert rb.get(key) == value
    utf8 = "héllo wörld ✓"
    r.set("utf8", utf8)
    assert r.get("utf8").decode() == utf8


def t_large():
    value = b"x" * (5 * 1024 * 1024)
    assert rb.set("big", value)
    assert rb.get("big") == value


def t_del_exists():
    r.set("a", 1)
    r.set("b", 2)
    assert r.exists("a") == 1
    assert r.exists("a", "b", "nope", "a") == 3
    assert r.delete("a", "nope") == 1
    assert r.delete("a") == 0
    assert r.exists("a") == 0


def t_ttl_expire():
    r.set("k", "v")
    assert r.ttl("k") == -1
    assert r.ttl("nope") == -2
    assert r.expire("k", 100) is True
    assert r.ttl("k") == 100
    assert r.expire("nope", 100) is False
    assert r.set("s", "v", ex=30) is True
    assert r.ttl("s") == 30
    assert r.set("p", "v", px=5000) is True
    assert r.ttl("p") == 5
    r.set("s", "v2")
    assert r.ttl("s") == -1


def t_expiry_elapses():
    r.set("short", "v", px=200)
    r.set("sec", "v", ex=1)
    assert r.get("short") == b"v"
    time.sleep(0.4)
    assert r.get("short") is None
    assert r.get("sec") == b"v"
    time.sleep(0.8)
    assert r.get("sec") is None
    assert r.ttl("sec") == -2


def t_errors():
    for args, fragment in [
        (("GET",), "wrong number of arguments for 'get'"),
        (("FLUSHALL",), "unknown command"),
        (("SET", "k", "v", "EX", "0"), "invalid expire time"),
        (("SET", "k", "v", "EX", "abc"), "not an integer"),
        (("SET", "k", "v", "NX"), "syntax error"),
    ]:
        try:
            r.execute_command(*args)
        except redis.ResponseError as exc:
            assert fragment in str(exc), (args, str(exc))
        else:
            raise AssertionError(f"no error for {args}")
    assert r.ping() is True  # connection still usable


def t_pipeline():
    pipe = r.pipeline(transaction=False)
    for i in range(1000):
        pipe.set(f"p{i}", i)
        pipe.get(f"p{i}")
    # max-keys is 200, so only the newest keys survive the 1000 SETs.
    pipe.delete("p998", "p999", "nope")
    out = pipe.execute()
    for i in range(1000):
        assert out[2 * i] is True
        assert out[2 * i + 1] == str(i).encode()
    assert out[-1] == 2


def t_lru():
    # Server runs with --max-keys 200; write 300 fresh keys, only 200 survive.
    for i in range(300):
        r.set(f"lru{i}", i)
    survivors = sum(r.exists(f"lru{i}") for i in range(300))
    assert survivors <= 200, survivors
    assert r.exists("lru299") == 1  # most recent key is kept
    assert r.exists("lru0") == 0  # oldest was evicted


def t_threads():
    errors = []

    def worker(n):
        c = redis.Redis(host="127.0.0.1", port=PORT, protocol=2, socket_timeout=10)
        try:
            for j in range(200):
                key = f"t{n}:{j % 5}"
                val = f"{n}-{j}"
                c.set(key, val)
                got = c.get(key)
                if got is not None and got.decode() != val:
                    errors.append((key, val, got))
        except Exception as exc:  # noqa: BLE001
            errors.append(repr(exc))
        finally:
            c.close()

    threads = [threading.Thread(target=worker, args=(n,)) for n in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, errors[:3]


def t_connection_pool_handshake():
    # redis-py sends CLIENT SETINFO on connect; the server answers "unknown
    # command", which redis-py is expected to ignore. Fresh pools prove it.
    for _ in range(5):
        c = redis.Redis(host="127.0.0.1", port=PORT, protocol=2)
        assert c.ping()
        c.close()


for name, fn in list(globals().items()):
    if name.startswith("t_") and callable(fn):
        check(name[2:], fn)

width = max(len(n) for n, _, _ in results)
for name, ok, detail in results:
    print(f"{'PASS' if ok else 'FAIL'}  {name:<{width}}  {detail}")
passed = sum(ok for _, ok, _ in results)
print(f"\nredis-py {redis.__version__}: {passed}/{len(results)} checks passed")
sys.exit(0 if passed == len(results) else 1)

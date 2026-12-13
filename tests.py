"""Correctness and robustness checks. Each test starts its own server subprocess.

Run:  python tests.py
"""
import json
import socket
import threading
import time

from loadgen import connect, start_server
from protocol import recv_msg, send_msg


def rpc(sock, msg):
    """Send one request and return its reply, skipping live notifications in between."""
    send_msg(sock, msg)
    while True:
        reply = recv_msg(sock)
        if reply["op"] not in ("UPDATE", "CLOSED"):
            return reply


def is_closed(sock, wait=5):
    """True if the server closes (or resets) this connection within `wait` seconds."""
    sock.settimeout(wait)
    try:
        while sock.recv(4096):
            pass   # drain anything still buffered
        return True
    except ConnectionError:
        return True
    except socket.timeout:
        return False


def check_audit(path):
    """Seller's guarantee: accepted amounts strictly rise, seq has no gaps, and the winner is the highest bid."""
    last = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            rec = json.loads(line)
            prev = last.get(rec["item"])
            if rec["ev"] == "BID":
                assert prev is None or (rec["amount"] > prev["amount"] and rec["seq"] == prev["seq"] + 1), rec
                last[rec["item"]] = rec
            else:   # CLOSED
                assert prev is not None and rec["winner"] == prev["bidder"] and rec["amount"] == prev["amount"], rec


def test_race(lock, rounds=10, clients=100):
    """100 clients bid the same amount at the same instant: exactly one may win. Each round uses a new item."""
    proc, port, audit = start_server(lock=lock, items=rounds)
    try:
        socks = [connect(port, f"c{i}") for i in range(clients)]
        for item in range(1, rounds + 1):
            barrier = threading.Barrier(clients)
            replies = [None] * clients

            def go(i):
                barrier.wait()
                replies[i] = rpc(socks[i], {"op": "BID", "item": item, "amount": 500})

            threads = [threading.Thread(target=go, args=(i,)) for i in range(clients)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            ops = [r["op"] for r in replies]
            assert ops.count("BID_OK") == 1 and ops.count("BID_REJECT") == clients - 1, ops
        for s in socks:
            s.close()
    finally:
        proc.kill()
        proc.wait()
    check_audit(audit)


def test_close():
    """The winner is announced exactly once, and bids after the deadline are refused."""
    proc, port, audit = start_server(items=1, duration=1.5)
    try:
        watcher, a, b = connect(port, "watcher"), connect(port, "alice"), connect(port, "bob")
        assert rpc(watcher, {"op": "WATCH", "item": 1})["op"] == "OK"
        assert rpc(a, {"op": "BID", "item": 1, "amount": 150})["op"] == "BID_OK"
        assert rpc(b, {"op": "BID", "item": 1, "amount": 200})["op"] == "BID_OK"
        assert rpc(a, {"op": "BID", "item": 1, "amount": 200})["reason"] == "too low"   # tie: first one keeps it

        watcher.settimeout(5)
        seen = []
        while not seen or seen[-1]["op"] != "CLOSED":
            seen.append(recv_msg(watcher))
        assert [m["op"] for m in seen] == ["UPDATE", "UPDATE", "CLOSED"], seen
        assert seen[-1]["winner"] == "bob" and seen[-1]["amount"] == 200
        watcher.settimeout(0.5)
        try:
            extra = recv_msg(watcher)
            raise AssertionError(f"second message after CLOSED: {extra}")
        except socket.timeout:
            pass
        late = rpc(a, {"op": "BID", "item": 1, "amount": 999})
        assert late["op"] == "BID_REJECT" and late["reason"] == "closed", late
    finally:
        proc.kill()
        proc.wait()
    check_audit(audit)


def test_malformed():
    proc, port, _ = start_server(items=2)
    try:
        # Broken framing: ERROR, then the server closes the connection.
        for raw in (b"abcde", b"99999"):
            s = connect(port)
            s.sendall(raw)
            assert recv_msg(s)["op"] == "ERROR"
            assert is_closed(s)
            s.close()

        # Broken content in a good frame: ERROR, and the connection stays usable.
        s = connect(port)
        s.sendall(b"00005{oops")
        assert recv_msg(s)["op"] == "ERROR"
        s.sendall(b"00003[1]")
        assert recv_msg(s)["op"] == "ERROR"
        assert rpc(s, {"op": "BID", "item": 1, "amount": 500})["reason"] == "login first"
        assert rpc(s, {"op": "LOGIN", "name": ""})["op"] == "ERROR"
        assert rpc(s, {"op": "LOGIN", "name": "eve"})["op"] == "OK"
        assert rpc(s, {"op": "DANCE"})["op"] == "ERROR"
        for amount in (-5, 0, 10.5, "500", True, None):
            r = rpc(s, {"op": "BID", "item": 1, "amount": amount})
            assert r["op"] == "BID_REJECT" and "positive integer" in r["reason"], (amount, r)
        for item in (99, "1", [1], None):
            assert rpc(s, {"op": "BID", "item": item, "amount": 500})["reason"] == "no such item"
        assert rpc(s, {"op": "WATCH", "item": 99})["op"] == "ERROR"
        assert rpc(s, {"op": "PING"})["op"] == "PONG"
        s.close()

        # The server still serves new clients after all that.
        assert rpc(connect(port, "after"), {"op": "LIST"})["op"] == "ITEMS"
    finally:
        proc.kill()
        proc.wait()


def test_partial_reads():
    proc, port, _ = start_server(items=1)
    try:
        s = connect(port)
        frame = b'00031{"op": "LOGIN", "name": "slow"}'
        for byte in frame:   # one byte per send
            s.sendall(bytes([byte]))
            time.sleep(0.002)
        assert recv_msg(s)["op"] == "OK"
        s.close()

        s = connect(port)
        s.sendall(b'00050{"op"')   # disconnect halfway through a message
        s.close()
        time.sleep(0.2)
        assert rpc(connect(port, "next"), {"op": "PING"})["op"] == "PONG"
    finally:
        proc.kill()
        proc.wait()


def test_frozen_watcher(bids=5000):
    """A watcher that never reads must not delay anyone else, and must get dropped."""
    proc, port, _ = start_server(items=1)
    try:
        frozen = socket.socket()
        frozen.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        frozen.connect(("127.0.0.1", port))
        send_msg(frozen, {"op": "LOGIN", "name": "frozen"})
        send_msg(frozen, {"op": "WATCH", "item": 1})
        time.sleep(0.2)

        s = connect(port, "busy")
        worst = 0
        for amount in range(101, 101 + bids):
            t0 = time.perf_counter()
            assert rpc(s, {"op": "BID", "item": 1, "amount": amount})["op"] == "BID_OK"
            worst = max(worst, time.perf_counter() - t0)
        assert worst < 1.0, f"a bid took {worst:.3f}s"
        assert is_closed(frozen, wait=10), "frozen watcher was never dropped"
        print(f"    worst bid latency with a frozen watcher: {worst * 1000:.1f} ms")
    finally:
        proc.kill()
        proc.wait()


def test_silent_client():
    """A client that sends nothing is dropped after the idle timeout."""
    proc, port, _ = start_server(items=1, timeout=1)
    try:
        s = connect(port, "sleepy")
        t0 = time.perf_counter()
        assert is_closed(s, wait=5)
        assert time.perf_counter() - t0 < 3
    finally:
        proc.kill()
        proc.wait()


if __name__ == "__main__":
    tests = [("race, global lock", lambda: test_race("global")),
             ("race, per-item lock", lambda: test_race("item")),
             ("close: one winner, late bid refused", test_close),
             ("malformed input", test_malformed),
             ("partial reads and mid-message disconnect", test_partial_reads),
             ("frozen watcher", test_frozen_watcher),
             ("silent client timeout", test_silent_client)]
    failed = 0
    for name, fn in tests:
        t0 = time.perf_counter()
        try:
            fn()
            print(f"PASS  {name} ({time.perf_counter() - t0:.1f}s)")
        except Exception as e:
            failed += 1
            print(f"FAIL  {name}: {e!r}")
    print("ALL PASS" if not failed else f"{failed} FAILED")
    raise SystemExit(1 if failed else 0)

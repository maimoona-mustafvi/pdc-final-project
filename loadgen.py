"""Load generator: starts a server, runs N simulated bidders against it, reports throughput and latency.

One run:   python loadgen.py --clients 100 --lock item --work-ms 1
Full grid: python loadgen.py --sweep          (writes results.csv, 5 repeats per configuration)
"""
import argparse
import csv
import os
import platform
import random
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time

from protocol import recv_msg, send_msg

HERE = os.path.dirname(os.path.abspath(__file__))


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_server(lock="item", items=20, duration=600, work_ms=0, timeout=30, audit=None):
    """Start server.py as a subprocess on a free port and wait until it accepts connections."""
    port = free_port()
    audit = audit or os.path.join(tempfile.mkdtemp(prefix="auction_"), "audit.log")
    cmd = [sys.executable, os.path.join(HERE, "server.py"), "--port", str(port), "--lock", lock,
           "--items", str(items), "--duration", str(duration), "--work-ms", str(work_ms),
           "--timeout", str(timeout), "--audit", audit]
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return proc, port, audit
        except OSError:
            time.sleep(0.05)
    proc.kill()
    raise RuntimeError("server did not start")


def connect(port, name=None):
    s = socket.create_connection(("127.0.0.1", port), timeout=30)
    if name:
        send_msg(s, {"op": "LOGIN", "name": name})
        assert recv_msg(s)["op"] == "OK"
    return s


def bidder(i, port, n_bids, n_items, seed, barrier, results):
    rng = random.Random(seed * 100003 + i)   # each bidder has its own reproducible script
    s = connect(port, f"bidder{i}")
    known_high = {}
    latencies, accepted = [], 0
    barrier.wait()
    for _ in range(n_bids):
        item = rng.randint(1, n_items)
        # Bid around the last high we heard of: some bids win, some lose (a realistic mix).
        amount = max(1, known_high.get(item, 100) + rng.randint(-5, 20))
        t0 = time.perf_counter()
        send_msg(s, {"op": "BID", "item": item, "amount": amount})
        reply = recv_msg(s)
        latencies.append(time.perf_counter() - t0)
        if reply["op"] == "BID_OK":
            accepted += 1
            known_high[item] = amount
        elif reply.get("high") is not None:
            known_high[item] = reply["high"]
    s.close()
    results[i] = (latencies, accepted)


def frozen_watcher(port, n_items, done):
    """Logs in, watches every item, then never reads: the server must not slow down for it."""
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)   # small buffer, so it fills up quickly
    s.connect(("127.0.0.1", port))
    send_msg(s, {"op": "LOGIN", "name": "frozen"})
    for item in range(1, n_items + 1):
        send_msg(s, {"op": "WATCH", "item": item})
    done.wait()
    s.close()


def run_once(clients, lock, work_ms, bids, items, frozen, seed):
    proc, port, _ = start_server(lock=lock, items=items, work_ms=work_ms)
    try:
        done = threading.Event()
        for _ in range(frozen):
            threading.Thread(target=frozen_watcher, args=(port, items, done), daemon=True).start()
        barrier = threading.Barrier(clients + 1)
        results = [None] * clients
        threads = [threading.Thread(target=bidder, args=(i, port, bids, items, seed, barrier, results))
                   for i in range(clients)]
        for t in threads:
            t.start()
        barrier.wait()   # every bidder is connected and logged in; start the clock
        t0 = time.perf_counter()
        for t in threads:
            t.join()
        elapsed = time.perf_counter() - t0
        done.set()
    finally:
        proc.kill()
        proc.wait()

    if any(r is None for r in results):
        raise RuntimeError("a bidder thread failed")
    lat = sorted(x for r in results for x in r[0])
    total = len(lat)
    accepted = sum(r[1] for r in results)
    return {"clients": clients, "lock": lock, "work_ms": work_ms, "frozen": frozen, "bids": total,
            "accepted": accepted, "rejected": total - accepted, "seconds": round(elapsed, 4),
            "throughput": round(total / elapsed, 1),
            "p50_ms": round(statistics.median(lat) * 1000, 3),
            "p95_ms": round(statistics.quantiles(lat, n=20)[18] * 1000, 3)}


def hardware():
    return f"{platform.platform()} | {platform.processor()} | {os.cpu_count()} logical CPUs | Python {platform.python_version()}"


def main():
    ap = argparse.ArgumentParser(description="Auction load generator")
    ap.add_argument("--clients", type=int, default=50)
    ap.add_argument("--lock", choices=["global", "item"], default="item")
    ap.add_argument("--work-ms", type=float, default=0)
    ap.add_argument("--bids", type=int, default=20, help="bids per client")
    ap.add_argument("--items", type=int, default=20)
    ap.add_argument("--frozen", type=int, default=0, help="watchers that never read")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--sweep", action="store_true", help="run the whole grid, 5 repeats, write results.csv")
    ap.add_argument("--out", default="results.csv")
    args = ap.parse_args()

    print(hardware())
    if not args.sweep:
        print(run_once(args.clients, args.lock, args.work_ms, args.bids, args.items, args.frozen, args.seed))
        return

    rows = []
    for work_ms in (0, 1):
        for lock in ("global", "item"):
            for clients in (10, 50, 100, 200):
                for rep in range(5):
                    row = run_once(clients, lock, work_ms, args.bids, args.items, args.frozen, args.seed + rep)
                    row["rep"] = rep
                    rows.append(row)
                    print(row, flush=True)
    with open(args.out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {len(rows)} rows to {args.out}")


if __name__ == "__main__":
    main()

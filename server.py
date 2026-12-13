"""Live auction server: one thread per connection (Lab 5) speaking the length-prefixed protocol (Lab 4).

Run:  python server.py --lock item --items 5 --duration 300
"""
import argparse
import json
import queue
import socket
import threading
import time

from protocol import BadMessage, ProtocolError, recv_msg, send_msg

MAX_CLIENTS = 500   # bound on handler threads (Lab 5 pitfall: unbounded thread-per-connection)
OUTBOX_SIZE = 64    # messages queued for one client before we call it too slow and drop it

print_lock = threading.Lock()


def log(*args):
    with print_lock:
        print(*args, flush=True)


class Item:
    def __init__(self, item_id, name, start_price, deadline):
        self.id = item_id
        self.name = name
        self.lock = threading.Lock()
        self.high = start_price     # a bid must be strictly greater than this
        self.bidder = None          # None until the first accepted bid
        self.seq = 0                # accepted-bid counter = the order bids took the lock
        self.deadline = deadline    # time.monotonic() value
        self.closed = False
        self.watchers = set()


class Client:
    def __init__(self, conn, addr):
        self.conn = conn
        self.addr = addr
        self.name = None
        self.outbox = queue.Queue(OUTBOX_SIZE)

    def push(self, msg):
        """Queue a message for the writer thread. Never blocks, so it is safe while holding a lock."""
        try:
            self.outbox.put_nowait(msg)
            return True
        except queue.Full:
            return False

    def kick(self):
        """Force-disconnect. The reader thread then sees an error and cleans up."""
        try:
            self.conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


class AuctionServer:
    def __init__(self, items, lock_mode, work_ms, idle_timeout, audit_path):
        self.items = {it.id: it for it in items}
        self.lock_mode = lock_mode
        self.global_lock = threading.Lock()
        self.work = work_ms / 1000
        self.idle_timeout = idle_timeout
        self.audit = open(audit_path, "w", buffering=1, encoding="utf-8")
        self.audit_lock = threading.Lock()   # lock order: item lock -> audit_lock, never the reverse
        self.clients_lock = threading.Lock()
        self.active_clients = 0

    def lock_for(self, item):
        # The only difference between the two locking strategies being compared.
        return self.global_lock if self.lock_mode == "global" else item.lock

    def write_audit(self, record):
        with self.audit_lock:
            self.audit.write(json.dumps(record) + "\n")

    # ---------- per-connection threads ----------

    def handle_client(self, conn, addr):
        with self.clients_lock:
            full = self.active_clients >= MAX_CLIENTS
            if not full:
                self.active_clients += 1
                count = self.active_clients
        if full:
            try:
                send_msg(conn, {"op": "ERROR", "reason": "server full"})
            finally:
                conn.close()
            return

        log(f"[+] {addr} connected ({count} active)")
        client = Client(conn, addr)
        conn.settimeout(self.idle_timeout)   # applies to recv and send: silent or frozen clients get dropped
        threading.Thread(target=self.writer, args=(client,), daemon=True).start()
        try:
            while True:
                try:
                    msg = recv_msg(conn)
                except BadMessage as e:
                    client.push({"op": "ERROR", "reason": str(e)})
                    continue
                if not self.dispatch(client, msg):
                    break
        except ProtocolError as e:
            client.push({"op": "ERROR", "reason": str(e)})
        except (OSError, EOFError):   # disconnect, reset, timeout (socket.timeout is an OSError)
            pass
        except Exception as e:        # a bug must never take the whole server down
            log(f"[!] {addr} handler error: {e!r}")
        finally:
            self.drop(client)

    def writer(self, client):
        """The only thread that writes to this client's socket, so messages never interleave."""
        try:
            while True:
                msg = client.outbox.get()
                if msg is None:
                    break
                send_msg(client.conn, msg)
        except OSError:
            pass
        finally:
            client.kick()
            client.conn.close()

    def drop(self, client):
        for item in self.items.values():
            with self.lock_for(item):
                item.watchers.discard(client)
        with self.clients_lock:
            self.active_clients -= 1
            count = self.active_clients
        try:
            client.outbox.put_nowait(None)   # writer sends what is queued, then closes
        except queue.Full:
            client.kick()                    # writer is stuck or slow: its next send fails and it exits
        log(f"[-] {client.addr} ({client.name}) disconnected ({count} active)")

    # ---------- message handling ----------

    def dispatch(self, client, msg):
        """Handle one message. Returns False when the client should be disconnected."""
        op = msg["op"]
        if op == "PING":
            client.push({"op": "PONG"})
        elif op == "QUIT":
            client.push({"op": "OK", "for": "QUIT"})
            return False
        elif op == "LOGIN":
            name = msg.get("name")
            if not isinstance(name, str) or not 1 <= len(name.strip()) <= 32:
                client.push({"op": "ERROR", "reason": "name must be 1-32 characters"})
            else:
                client.name = name.strip()
                client.push({"op": "OK", "for": "LOGIN"})
        elif client.name is None:
            client.push({"op": "ERROR", "reason": "login first"})
        elif op == "LIST":
            client.push({"op": "ITEMS", "items": [self.describe(it) for it in self.items.values()]})
        elif op == "WATCH":
            item = self.find_item(msg.get("item"))
            if item is None:
                client.push({"op": "ERROR", "reason": "no such item"})
            else:
                with self.lock_for(item):
                    item.watchers.add(client)
                client.push({"op": "OK", "for": "WATCH", "item": item.id})
        elif op == "BID":
            self.bid(client, msg)
        else:
            client.push({"op": "ERROR", "reason": f"unknown op {op!r}"})
        return True

    def find_item(self, item_id):
        if type(item_id) is not int:   # rejects bool, float, str, list (unhashable)
            return None
        return self.items.get(item_id)

    def describe(self, item):
        with self.lock_for(item):
            left = max(0.0, item.deadline - time.monotonic())
            return {"item": item.id, "name": item.name, "high": item.high, "bidder": item.bidder,
                    "closed": item.closed, "seconds_left": round(left, 1)}

    def bid(self, client, msg):
        item = self.find_item(msg.get("item"))
        amount = msg.get("amount")
        if item is None:
            client.push({"op": "BID_REJECT", "item": msg.get("item"), "reason": "no such item", "high": None})
            return
        if type(amount) is not int or amount <= 0:
            client.push({"op": "BID_REJECT", "item": item.id, "reason": "amount must be a positive integer",
                         "high": None})
            return

        with self.lock_for(item):
            if self.work:
                time.sleep(self.work)   # simulated storage access inside the critical section (--work-ms)
            # Deadline is checked under the same lock as the closer thread uses, so there is one order.
            if item.closed or time.monotonic() >= item.deadline:
                reply = {"op": "BID_REJECT", "item": item.id, "reason": "closed", "high": item.high}
            elif amount <= item.high:
                # Strictly greater: of two equal bids, the one that took the lock first wins.
                reply = {"op": "BID_REJECT", "item": item.id, "reason": "too low", "high": item.high}
            else:
                item.high, item.bidder = amount, client.name
                item.seq += 1
                self.write_audit({"ev": "BID", "item": item.id, "amount": amount,
                                  "bidder": client.name, "seq": item.seq})
                reply = {"op": "BID_OK", "item": item.id, "amount": amount, "seq": item.seq}
                update = {"op": "UPDATE", "item": item.id, "amount": amount,
                          "bidder": client.name, "seq": item.seq}
                for w in item.watchers:
                    if not w.push(update):
                        w.kick()   # too slow to keep up; never wait for it while holding the lock
        if not client.push(reply):
            client.kick()

    # ---------- deadlines ----------

    def closer(self):
        while True:
            time.sleep(0.05)
            now = time.monotonic()
            for item in self.items.values():
                if item.closed or now < item.deadline:   # cheap pre-check; re-checked under the lock
                    continue
                with self.lock_for(item):
                    if item.closed:
                        continue
                    item.closed = True   # the flag makes the announcement happen exactly once
                    amount = item.high if item.bidder else None
                    self.write_audit({"ev": "CLOSED", "item": item.id, "winner": item.bidder, "amount": amount})
                    msg = {"op": "CLOSED", "item": item.id, "winner": item.bidder, "amount": amount}
                    for w in item.watchers:
                        if not w.push(msg):
                            w.kick()
                log(f"[*] item {item.id} closed, winner {item.bidder} at {amount}")


def main():
    ap = argparse.ArgumentParser(description="Live auction server")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=2022)
    ap.add_argument("--lock", choices=["global", "item"], default="item")
    ap.add_argument("--items", type=int, default=5)
    ap.add_argument("--start-price", type=int, default=100)
    ap.add_argument("--duration", type=float, default=300, help="seconds until every item closes")
    ap.add_argument("--work-ms", type=float, default=0, help="simulated work inside the bid critical section")
    ap.add_argument("--timeout", type=float, default=30, help="drop a client silent for this many seconds")
    ap.add_argument("--audit", default="audit.log")
    args = ap.parse_args()

    deadline = time.monotonic() + args.duration
    items = [Item(i, f"Item {i}", args.start_price, deadline) for i in range(1, args.items + 1)]
    server = AuctionServer(items, args.lock, args.work_ms, args.timeout, args.audit)
    threading.Thread(target=server.closer, daemon=True).start()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((args.host, args.port))
        s.listen(512)
        s.settimeout(1.0)   # lets Ctrl+C through on Windows, where a blocking accept() ignores it
        log(f"Server listening on {args.host}:{args.port} (lock={args.lock}, items={args.items}, "
            f"closes in {args.duration}s)")
        try:
            while True:
                try:
                    conn, addr = s.accept()
                except socket.timeout:
                    continue
                threading.Thread(target=server.handle_client, args=(conn, addr), daemon=True).start()
        except KeyboardInterrupt:
            log("Shutting down")


if __name__ == "__main__":
    main()

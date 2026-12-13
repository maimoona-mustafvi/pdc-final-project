# Design Note: Live Auction Server

**Design.**
- **Server structure.** The server keeps Lab 5's structure: the main thread only calls `accept()`, and each client gets its own handler thread. Each client also gets a **writer thread** and a bounded outbox (`queue.Queue(64)`). The writer is the only code that writes to that socket.
- **Shared state.** The shared state is a dict of `Item` objects. Each item has its own lock, current high, bidder, `seq`, deadline, `closed` flag and set of watchers.
- **Bids.** A bid is checked and applied in one critical section: closed or past the deadline → too low → accept. Inside that section the server only does non-blocking `put_nowait` calls to watchers, so no lock holder ever waits on the network.
- **Deadlines.** A closer thread takes the same item lock, sets `closed` once and sends `CLOSED`. Bids check the deadline under that lock with the same monotonic clock. So "a bid at the same instant as the close" has one answer: whichever takes the lock first.
- **Audit log.** Every accepted bid goes to `audit.log`, which gives the seller something to check.

**Lock order.** The order is item lock → audit lock, and it is never reversed, so there is no deadlock. Slow watchers are only *kicked* (`socket.shutdown`) while a lock is held. They are removed from the watcher sets later by their own reader thread, so a thread never tries to take a lock it already holds.

**Alternatives rejected.**
- *A blocking `sendall` to watchers inside the lock.* One frozen client would stall every bidder on that item.
- *An unbounded outbox.* A frozen client would use more and more memory.
- *A thread pool (Lab 5 Task 3) instead of thread-per-connection.* The handout asks for thread-per-connection. We cap it at `MAX_CLIENTS = 500` instead.
- *`asyncio`.* It is outside Labs 1–10.
- *Letting a later equal bid win.* That would make the result depend on network timing in a way nobody can check.

**Ties and "first".** A bid must be strictly greater than the current high. The order of "first" is the order in which bids take the item lock, and `seq` records it. The race test puts 100 clients behind a `threading.Barrier`, all bidding the same amount. It gives exactly 1 `BID_OK` and 99 `BID_REJECT` in all 10 rounds, under both locking modes.

**Results.** Hardware: i5-1235U (10 cores / 12 threads), 7.7 GB RAM, Windows 11, Python 3.13. There were 20 items and 20 bids per client, each configuration ran 5 times, and the table shows medians. All of it is in `results.csv` and `chart.png`.

| Critical section | Clients | Global lock (bids/s, p95) | Per-item lock (bids/s, p95) | Speed-up |
|---|---|---|---|---|
| 0 ms extra | 10 / 200 | 7226, 2.3 ms / 8818, 26.7 ms | 5542, 4.0 ms / 8220, 49.1 ms | 0.77 / 0.93 |
| 1 ms simulated storage | 10 / 200 | 611, 17.2 ms / 614, 336 ms | 3783, 4.0 ms / 7259, 59.3 ms | **6.2 / 11.8** |

**Analysis: why speed-up stops growing.**
- **When the critical section is tiny, the lock is not the bottleneck.** Both strategies reach about 8–9k bids/s. The limit is Python itself: JSON encoding, the per-message system calls and the GIL, shared with a load generator on the same laptop. Per-item locking even shows a slightly worse p95, because more runnable threads compete for the GIL.
- **When the critical section does real work, granularity decides throughput.**
  - The global lock is flat at about 613 bids/s. That is about 1/1.6 ms, and on Windows `sleep(0.001)` actually takes about 1.6 ms.
  - Its median latency grows linearly with clients: 200 clients × 1.6 ms ≈ 324 ms, which is a pure queue.
  - Per-item locking lets bids on different items overlap, giving up to 11.8×.
  - It stops short of the ideal 20 × 613 ≈ 12k for three reasons: only 20 items exist, random bidders often collide on the same item, and the work outside the sleep is still serialised by the GIL.
- **Why threads despite the GIL?** The server is I/O-bound. The GIL is released inside `recv`, `send` and `sleep`, so threads overlap while waiting. That is exactly why throughput rises with clients under per-item locking.

**Robustness evidence** (`tests.py`, all PASS):
- Bad header or oversized frame → `ERROR` + close. Bad JSON or an unknown op → `ERROR`, and the connection stays open. Bad amounts or items → `BID_REJECT`.
- A message sent 1 byte at a time is parsed correctly. A disconnect in the middle of a message does not affect the server.
- A watcher that never reads is dropped, and the worst latency for another bidder stays at about 4 ms.
- A silent client is dropped after `--timeout`.
- The winner is announced exactly once, and a late bid is refused with `closed`.
- The audit log shows strictly rising amounts with no gaps in `seq`, and the winner equals the last accepted bid.

**Trade-offs accepted and requirements given up.**
- Per-item locking is a little more code, and `LIST` takes each item's lock separately, so it is not one global snapshot.
- A slow client is dropped rather than waited for: robustness wins over guaranteed delivery to that client.
- There is no persistence across restarts (only the audit log), no authentication, and an equal bid never beats an earlier one.
- Every extra message type is another path for bad input, so the protocol is kept to the 6 requests the handout needs.

**Recommendation.** Use per-item locks: they cost nothing when bids are cheap and give about 10× when each bid touches storage.

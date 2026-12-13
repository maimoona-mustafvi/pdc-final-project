# Live Auction Server: Many Bidders, One Truth
CSC-334 PDC Lab, term project 2. It uses TCP sockets with a length-prefixed protocol (Lab 4) and a multithreaded server with locks (Lab 5).

## Requirements
- Python 3.10 or later. Only the standard library is needed.
- `matplotlib`, for `plot.py` only: `pip install matplotlib`.

## Files
| File | What it is |
|---|---|
| `protocol.py` | Framing: a 5-digit length header + a JSON payload. `recv_all` comes from Lab 4. |
| `server.py` | Thread-per-connection auction server. It has per-item or global locking, a writer thread per client, timeouts, a deadline closer and an audit log. |
| `client.py` | Interactive client. A reader thread prints live notifications. |
| `loadgen.py` | Starts a server and runs N simulated bidders. `--sweep` runs the whole benchmark grid and writes `results.csv`. |
| `tests.py` | The race test plus robustness tests. |
| `plot.py` | Turns `results.csv` into a median table and `chart.png`. |
| `transcript.txt` | A recorded client session that includes error cases. |
| `design_note.md` | One-page design note. |

## How to run
```
python tests.py                                  # correctness: prints PASS per test, then ALL PASS
python server.py --lock item --items 5 --duration 300
python client.py                                 # in another terminal; start several to bid against each other
python loadgen.py --clients 100 --lock item --work-ms 1     # one load run
python loadgen.py --sweep                        # full grid, 5 repeats each -> results.csv  (about 2 minutes)
python plot.py                                   # median table + chart.png
```
Server flags:
- `--lock global|item`: the locking strategy.
- `--items N`, `--start-price P`, `--duration S`: the auction set-up. All items close S seconds after start.
- `--work-ms W`: simulated storage access inside the bid critical section.
- `--timeout T`: idle timeout in seconds.
- `--audit FILE`: where the audit log goes.

Client commands: `login <name>`, `list`, `watch <item>`, `bid <item> <amount>`, `ping`, `raw <json>` (sends any JSON, to show error handling), `quit`.

## Protocol
Every message is one frame: **5 ASCII digits** giving the payload length, followed by a **UTF-8 JSON object** with an `"op"` field.
- The payload may be at most 4096 bytes.
- Amounts are positive integers, so no floating point is involved.

| Direction | op | Fields | Meaning |
|---|---|---|---|
| C → S | `LOGIN` | `name` (1–32 chars) | Identify the bidder. Required before LIST, WATCH and BID. |
| C → S | `LIST` | none | Ask for all items. |
| C → S | `WATCH` | `item` | Subscribe to live updates for an item. |
| C → S | `BID` | `item`, `amount` | Place a bid. It must be strictly greater than the current high. |
| C → S | `PING` | none | Heartbeat, which keeps an idle client from timing out. |
| C → S | `QUIT` | none | Leave. |
| S → C | `OK` | `for`, (`item`) | LOGIN, WATCH or QUIT succeeded. |
| S → C | `ITEMS` | `items[]`: `item, name, high, bidder, closed, seconds_left` | Reply to LIST. |
| S → C | `BID_OK` | `item, amount, seq` | Bid accepted. `seq` is its position in the item's accepted-bid order. |
| S → C | `BID_REJECT` | `item, reason, high` | Reason is `too low`, `closed`, `no such item` or `amount must be a positive integer`. |
| S → C | `UPDATE` | `item, amount, bidder, seq` | **Notification** to watchers: a new high bid. |
| S → C | `CLOSED` | `item, winner, amount` | **Notification** to watchers: the auction ended. Sent exactly once per item. |
| S → C | `ERROR` | `reason` | Bad request: not logged in, unknown op, bad JSON, bad header, server full. |
| S → C | `PONG` | none | Reply to PING. |

What the server does with bad input:
- Bad JSON, an unknown op or bad fields: it replies `ERROR` or `BID_REJECT` and keeps the connection, because the framing is still intact.
- A non-digit header or a length over 4096: it replies `ERROR` and **closes** the connection, because the byte stream can no longer be trusted.

## Hardware used for the measurements
- CPU: 12th Gen Intel Core i5-1235U, 10 cores / 12 threads
- RAM: 7.7 GB
- Windows 11, Python 3.13.3
- Client and server ran on the same machine, over loopback (127.0.0.1).

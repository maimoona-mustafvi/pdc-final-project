"""Interactive auction client (in the style of Lab 5 Activity 2).

A reader thread prints whatever the server sends (replies and live notifications),
while the main thread reads commands from the keyboard.

Commands:  login <name> | list | watch <item> | bid <item> <amount> | ping | raw <json> | quit
`raw` sends any JSON as-is: use it to demonstrate the server's error handling.
"""
import argparse
import json
import socket
import threading
import time

from protocol import encode, recv_msg

HEARTBEAT = 10   # seconds between PINGs, well below the server's idle timeout


def reader(sock, stop, show_pong):
    try:
        while True:
            msg = recv_msg(sock)
            op = msg.pop("op")
            if op == "PONG" and not show_pong.is_set():
                continue   # reply to a background heartbeat, not to the user
            show_pong.clear()
            print(f"\n<< {op} {json.dumps(msg) if msg else ''}\n> ", end="", flush=True)
    except (OSError, EOFError):
        pass
    if not stop.is_set():
        print("\n[connection closed by server]")
    stop.set()


def main():
    ap = argparse.ArgumentParser(description="Interactive auction client")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=2022)
    args = ap.parse_args()

    sock = socket.create_connection((args.host, args.port))
    send_lock = threading.Lock()   # the main and heartbeat threads both send; frames must not interleave
    stop = threading.Event()
    show_pong = threading.Event()

    def send(msg):
        with send_lock:
            sock.sendall(encode(msg))

    def heartbeat():
        while not stop.wait(HEARTBEAT):
            try:
                send({"op": "PING"})
            except OSError:
                return

    threading.Thread(target=reader, args=(sock, stop, show_pong), daemon=True).start()
    threading.Thread(target=heartbeat, daemon=True).start()
    print(__doc__.split("Commands:")[1].split("`raw`")[0].strip())

    try:
        while not stop.is_set():
            parts = input("> ").split()
            if not parts:
                continue
            cmd, rest = parts[0].lower(), parts[1:]
            try:
                if cmd == "login" and rest:
                    send({"op": "LOGIN", "name": " ".join(rest)})
                elif cmd == "list":
                    send({"op": "LIST"})
                elif cmd == "watch" and len(rest) == 1:
                    send({"op": "WATCH", "item": int(rest[0])})
                elif cmd == "bid" and len(rest) == 2:
                    send({"op": "BID", "item": int(rest[0]), "amount": int(rest[1])})
                elif cmd == "ping":
                    show_pong.set()
                    send({"op": "PING"})
                elif cmd == "raw" and rest:
                    send(json.loads(" ".join(rest)))
                elif cmd == "quit":
                    stop.set()   # the server closing the socket is expected now
                    send({"op": "QUIT"})
                    time.sleep(0.3)   # let the reader print the server's OK
                    break
                else:
                    print("commands: login <name> | list | watch <item> | bid <item> <amount> | ping | raw <json> | quit")
            except ValueError as e:
                print(f"bad input: {e}")
    except (KeyboardInterrupt, EOFError):
        pass
    finally:
        stop.set()
        sock.close()


if __name__ == "__main__":
    main()

"""Length-prefixed JSON messages over TCP.

Frame = 5 ASCII digits (payload length, zero-padded) + UTF-8 JSON object with an "op" field.
Same idea as Lab 4 Activity 4, with the header widened from 3 to 5 digits.
"""
import json

HEADER = 5
MAX_MSG = 4096


class ProtocolError(Exception):
    """The framing is broken (bad header, oversized). The stream can't be trusted: close it."""


class BadMessage(Exception):
    """The frame was fine but its content is not a valid message. Reply ERROR and carry on."""


def recv_all(sock, length):
    # Adapted from Lab 4 Activity 4: one recv() may return fewer bytes than asked.
    chunks = []
    received = 0
    while received < length:
        chunk = sock.recv(length - received)
        if not chunk:
            raise EOFError(f"socket closed after {received} of {length} bytes")
        chunks.append(chunk)
        received += len(chunk)
    return b"".join(chunks)


def encode(msg):
    payload = json.dumps(msg).encode("utf-8")
    if len(payload) > MAX_MSG:
        raise ValueError(f"message is {len(payload)} bytes, limit is {MAX_MSG}")
    return str(len(payload)).zfill(HEADER).encode("ascii") + payload


def send_msg(sock, msg):
    sock.sendall(encode(msg))


def recv_msg(sock):
    header = recv_all(sock, HEADER)
    if not header.isdigit():
        raise ProtocolError("bad header")
    length = int(header)
    if length > MAX_MSG:
        raise ProtocolError(f"message too large ({length} > {MAX_MSG})")
    payload = recv_all(sock, length)
    try:
        msg = json.loads(payload)
    except ValueError:  # covers bad JSON and bad UTF-8
        raise BadMessage("payload is not valid JSON")
    if not isinstance(msg, dict) or not isinstance(msg.get("op"), str):
        raise BadMessage("message must be a JSON object with an 'op' string")
    return msg

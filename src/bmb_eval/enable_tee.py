"""One custom Confidential Space statement for the independent intake verifier.

Transport and format checks only. Never authorize from these unverified bytes.
https://docs.cloud.google.com/confidential-computing/confidential-space/docs/connect-external-resources
"""
import base64
import io
import json
import re
import socket
from time import monotonic

AUDIENCE = "https://eval.biomodelbench.org/enable-intake/v1"
_SOCKET = "/run/container_launcher/teeserver.sock"
_MAX_TOKEN = 12_288
_MAX_WIRE = _MAX_TOKEN + 8192  # includes headers and all chunk framing


def _require(ok):
    if not ok:
        raise ValueError


def _left(deadline):
    remaining = deadline - monotonic()
    _require(0 < remaining <= 4)
    return remaining


def _exchange(challenge, binding, deadline):
    for value in (challenge, binding):
        _require(type(value) is str and re.fullmatch("[0-9a-f]{64}", value) and value != "0" * 64)
    _require(challenge != binding)
    body = json.dumps({"audience": AUDIENCE, "token_type": "OIDC",
                       "nonces": [challenge, binding]}, separators=(",", ":")).encode("ascii")
    request = (b"POST /v1/token HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
               b"Connection: close\r\nContent-Length: %d\r\n\r\n" % len(body)) + body
    # A single connection, no redirects, proxy, token-file fallback or retry.
    # Require EOF as well as exact framing; never accept a second response.
    reply = bytearray()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
        peer.settimeout(_left(deadline))
        peer.connect(_SOCKET)
        peer.settimeout(_left(deadline))
        peer.sendall(request)
        while True:
            peer.settimeout(_left(deadline))
            data = peer.recv(_MAX_WIRE + 1 - len(reply))
            if not data:
                break
            reply.extend(data)
            _require(len(reply) <= _MAX_WIRE)
    return bytes(reply)


def _body(reply):
    head, separator, body = reply.partition(b"\r\n\r\n")
    _require(separator and len(head) <= 4096)
    status, *lines = head.split(b"\r\n")
    _require(status == b"HTTP/1.1 200 OK")
    headers = {}
    for line in lines:
        _require(re.fullmatch(rb"[a-zA-Z0-9-]+:[\t -~]*", line))
        name, value = line.split(b":", 1)
        name = name.lower()
        _require(name not in headers and name not in (b"trailer", b"content-encoding"))
        headers[name] = value.strip().lower()
    if b"transfer-encoding" not in headers:
        _require(headers.get(b"content-length") == str(len(body)).encode("ascii"))
        _require(0 < len(body) <= _MAX_TOKEN)
        return body

    # Go's HTTP/1.1 server can chunk larger statements. No other coding,
    # length, extensions, trailers or unframed payloads are accepted.
    _require(headers[b"transfer-encoding"] == b"chunked" and b"content-length" not in headers)
    stream, result = io.BytesIO(body), bytearray()
    while True:
        line = stream.readline(7)
        _require(re.fullmatch(rb"[0-9a-fA-F]{1,4}\r\n", line))
        size = int(line, 16)
        if not size:
            _require(result and stream.read() == b"\r\n")
            return bytes(result)
        _require(len(result) + size <= _MAX_TOKEN)
        result.extend(stream.read(size))
        _require(stream.read(2) == b"\r\n")


def _decode(part):
    _require(re.fullmatch(rb"[a-zA-Z0-9_-]+", part))
    raw = base64.urlsafe_b64decode(part + b"=" * (-len(part) % 4))
    _require(base64.urlsafe_b64encode(raw).rstrip(b"=") == part)
    return raw


def _unique(pairs):
    result = dict(pairs)
    _require(len(pairs) == len(result))
    return result


def _object(raw):
    # Also reject non-standard NaN/Infinity and numbers overflowing to infinity.
    doc = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
    _require(type(doc) is dict)
    json.dumps(doc, allow_nan=False)
    return doc


def _request(challenge, binding):
    deadline = monotonic() + 4
    token = _body(_exchange(challenge, binding, deadline))
    header, payload, signature = map(_decode, token.split(b"."))
    jose, claims = _object(header), _object(payload)
    _require(signature and jose["alg"] == "RS256" and not {"crit", "b64", "x5c"}.intersection(jose))
    _require(claims["aud"] == AUDIENCE and claims["eat_nonce"] == [challenge, binding])
    _left(deadline)
    return token


def statement(challenge: str, binding: str) -> bytes:
    """Return only for immediate confidential verification; never retain or log."""
    try:
        return _request(challenge, binding)
    except Exception:
        # Even decoding and socket errors can carry statement/request data.
        # Raise outside the handler so no original exception is attached.
        del challenge, binding
    raise ValueError("Enable intake statement unavailable.")

"""One-shot Compute v1 transport for the BMB Hub's supervised Enable placement.

The trusted supervisor supplies an already authorized, unshared credential,
the reviewed template and the original, durably journaled requestId. This
connector is not an approval, a journal or a retry policy. An ambiguous POST
consumes the attempt even if no response was received. Reconcile separately.
"""
from concurrent.futures import Future
from contextlib import suppress
from datetime import datetime, timezone
from http.client import HTTPSConnection
import io
import json
import math
import re
import ssl
import threading
import time
from urllib.parse import urlencode

from tools import enable_compute_instance as instance, enable_compute_receipt as receipt

PRINCIPAL = "bmb-hub@biomodelbench.iam.gserviceaccount.com"  # deploy/gcp/hub-setup.sh
_HOST = "compute.googleapis.com"
_BASE = "/compute/v1/projects/biomodelbench"
_ZONE = r"/zones/(?:us-central1-a|us-east5-a)"
_NAME = r"bmb-enable-v7-(?!0{32}-)[a-f0-9]{32}-[0-4]"
_COMMON = "kind,nextPageToken,unreachables,warning/code,items/*(warning/code,"
_LIST = {
    "/aggregated/instances": _COMMON + "instances(id,name,status,zone,labels/bmb-pilot-node))",
    "/aggregated/operations": _COMMON + "operations(id,name,status,zone,region,targetLink,"
                             "targetId,operationType,error/errors/code,httpErrorStatusCode,"
                             "warnings/code))",
}
_LIMIT = 1 << 20
_TIMEOUT = 12
_STOP = "Enable Compute unconfirmed. Hold and reconcile; never replay."


def _require(ok):
    if not ok:
        raise ValueError


def _types():
    # Import only on the Hub. No ADC, metadata lookup, refresh or impersonation.
    from google.auth.compute_engine.credentials import Credentials as Attached
    from google.oauth2.service_account import Credentials as Service
    return Attached, Service


def _identity(credentials, principal):
    _require(type(principal) is str and principal == PRINCIPAL)
    attached, service = _types()
    _require(type(credentials) is attached or type(credentials) is service)
    email = credentials.service_account_email
    _require(type(email) is str and email == principal and credentials.valid is True)
    quota = credentials.quota_project_id
    _require(quota is None or (type(quota) is str and quota == "biomodelbench"))
    # GCE's public universe_domain property can perform a metadata request.
    _require(credentials._universe_domain == "googleapis.com")
    if type(credentials) is service:
        _require(credentials.project_id == "biomodelbench" and credentials._subject is None
                 and not credentials._additional_claims)
    expiry = credentials.expiry
    _require(type(expiry) is datetime)
    if expiry.tzinfo is None:
        expiry = expiry.replace(tzinfo=timezone.utc)
    _require(expiry.timestamp() > time.time() + _TIMEOUT)
    return expiry.timestamp()


def _object(raw):
    def unique(pairs):
        obj = dict(pairs)
        _require(len(obj) == len(pairs))
        return obj

    obj = json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
    _require(type(obj) is dict)
    # Reject unpaired surrogates, non-JSON numbers and overflowing exponents.
    json.dumps(obj, allow_nan=False, ensure_ascii=False).encode("utf-8")
    return obj


def _target(method, path, params, body):
    _require(type(method) is str and type(path) is str and type(params) is dict)
    query = params.copy()
    _require(all(type(k) is str and type(v) is str for k, v in query.items()))
    if method == "POST":
        _require(re.fullmatch(_ZONE + "/instances", path))
        _require(query.keys() == {"fields", "requestId"} and query["fields"] == receipt.FIELDS
                 and re.fullmatch(receipt._UUID4, query["requestId"]))
        _require(type(body) is bytes and 0 < len(body) <= 65536)
        spec = _object(body)
        _require(re.fullmatch(_NAME, spec["name"]))
        _require(body == json.dumps(spec, sort_keys=True, separators=(",", ":")).encode())
    else:
        _require(method == "GET" and body is None)
        if path in _LIST:
            expected = dict(fields=_LIST[path], maxResults="500", includeAllScopes="true",
                            returnPartialSuccess="false")
            if path == "/aggregated/operations":
                expected["filter"] = "status != DONE"
            if "pageToken" in query:
                _require(re.fullmatch("[!-~]{1,2048}", query["pageToken"]))
                expected["pageToken"] = query["pageToken"]
            _require(query == expected)
        elif re.fullmatch(_ZONE + "/instances/" + _NAME, path):
            _require(query == {"fields": instance.FIELDS})
        else:
            _require(re.fullmatch(_ZONE + "/operations/[a-zA-Z0-9_-]{1,128}", path))
            _require(query == {"fields": receipt.FIELDS})
    return _BASE + path + "?" + urlencode(sorted(query.items()))


def _left(deadline):
    delay = deadline - time.monotonic()
    _require(0 < delay <= _TIMEOUT)
    return delay


class _Connection(HTTPSConnection):
    auto_open = False
    debuglevel = 0

    def send(self, data):
        # http.client writes headers and POST bytes separately. Guard BOTH
        # actual writes, on the supervisor's thread, after TLS establishment.
        self.guard()
        self.sock.settimeout(_left(self.deadline))
        self.sock.sendall(data)


def _connect(deadline):
    # Socket timeouts alone do not bound DNS. Only the unauthenticated dial
    # can outlive a timeout; it never receives headers, a body or a callback.
    result = Future()

    def dial():
        conn = None
        try:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            context.load_default_certs()
            context.set_alpn_protocols(["http/1.1"])
            conn = _Connection(_HOST, timeout=_left(deadline), context=context)
            conn.connect()
        except Exception:
            if conn is not None:
                with suppress(Exception):
                    conn.close()
            conn = None
        result.set_result(conn)

    def discard(done):
        with suppress(Exception):
            done.result().close()

    threading.Thread(target=dial, daemon=True).start()
    try:
        conn = result.result(timeout=_left(deadline))
    except Exception:
        result.add_done_callback(discard)
        raise
    _require(conn is not None)
    return conn


def _response(sock, deadline):
    # Connection: close. Bound the entire wire image including headers, chunk
    # overhead and EOF; never renew the deadline for a slow trickle of bytes.
    wire = bytearray()
    cap = _LIMIT + 65536
    while True:
        sock.settimeout(_left(deadline))
        block = sock.recv(min(cap + 1 - len(wire), 65536))
        if not block:
            break
        wire.extend(block)
        _require(len(wire) <= cap)
    head, sep, raw = bytes(wire).partition(b"\r\n\r\n")
    _require(sep and len(head) <= 32768)
    status, *lines = head.split(b"\r\n")
    _require(status == b"HTTP/1.1 200 OK")
    headers = {}
    for line in lines:
        _require(re.fullmatch(rb"[A-Za-z0-9-]+:[\t -~]*", line))
        key, value = line.lower().split(b":", 1)
        _require(key not in (b"content-encoding", b"trailer", b"content-range"))
        if key in (b"transfer-encoding", b"content-length", b"content-type"):
            _require(key not in headers)
            headers[key] = value.strip()
    _require(re.fullmatch(rb'application/json(?:; *charset=(?:utf-8|"utf-8"))?',
                          headers[b"content-type"]))
    if b"transfer-encoding" in headers:
        _require(headers[b"transfer-encoding"] == b"chunked" and b"content-length" not in headers)
        stream, content = io.BytesIO(raw), bytearray()
        while True:
            line = stream.readline(9)
            _require(re.fullmatch(rb"[a-fA-F0-9]{1,6}\r\n", line))
            size = int(line, 16)
            if size == 0:
                _require(stream.read() == b"\r\n")
                break
            _require(len(content) + size <= _LIMIT)
            content.extend(stream.read(size))
            _require(stream.read(2) == b"\r\n")
        raw = bytes(content)
    else:
        _require(headers.get(b"content-length") == str(len(raw)).encode())
    _require(0 < len(raw) <= _LIMIT)
    obj = _object(raw)
    _require(not obj.keys() & {"error", "httpErrorStatusCode", "httpErrorMessage"})
    return obj


class Compute:
    """One credential owner. Never store requests, response bodies or headers."""

    __slots__ = ("_credentials",)

    def __init__(self, credentials, *, principal):
        try:
            _identity(credentials, principal)
            self._credentials = credentials
            return
        except Exception:
            del credentials, principal
        raise ValueError(_STOP)

    def __reduce__(self):
        raise TypeError("Compute is process-local.")

    def covers(self, ready_by):
        """Local-only. Reserve five minutes for early expiry and clock margin."""
        try:
            return (type(ready_by) is int and time.time() < ready_by
                    and _identity(self._credentials, PRINCIPAL) > ready_by + 300)
        except Exception:
            return False

    def request(self, method, path, params, body, *, deadline, current):
        """Use an absolute monotonic deadline and a synchronous local veto."""
        try:
            return self._once(method, path, params, body, deadline, current)
        except Exception:
            # Even a chained exception or an HTTP diagnostic can contain secrets.
            del method, path, params, body, deadline, current
        raise ValueError(_STOP)

    def _once(self, method, path, params, body, deadline, current):
        _require(type(deadline) in (float, int) and math.isfinite(deadline))
        until = min(deadline, time.monotonic() + _TIMEOUT)
        target = _target(method, path, params, body)
        credentials = self._credentials

        def guard():
            _left(until)
            _require(current() is True)
            _identity(credentials, PRINCIPAL)
            _left(until)

        guard()
        conn = _connect(until)
        try:
            conn.guard, conn.deadline = guard, until
            guard()
            headers = {}
            credentials.apply(headers)  # apply only; before_request could refresh
            _require(headers.keys() <= {"authorization", "x-goog-user-project"}
                     and headers.get("x-goog-user-project") == credentials.quota_project_id
                     and all(type(v) is str for v in headers.values())
                     and re.fullmatch(r"Bearer [a-zA-Z0-9._~+/-]{1,8192}={0,2}",
                                      headers["authorization"]))
            headers.update({"Accept": "application/json", "Connection": "close"})
            if body is not None:
                headers["Content-Type"] = "application/json"
            conn.request(method, target, body=body, headers=headers)
            guard()
            result = _response(conn.sock, until)
        finally:
            conn.guard = None
            conn.close()
        guard()
        return result

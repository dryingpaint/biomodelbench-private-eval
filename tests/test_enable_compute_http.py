"""In-memory wire and Google Auth doubles. No SDK, real identity, DNS or socket."""
from datetime import datetime, timezone
import json
from pathlib import Path
import threading
from types import SimpleNamespace
from urllib.parse import parse_qsl

import pytest

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from tools import enable_compute_http as http, enable_compute_read as inventory
    from tools import enable_compute_instance as instance, enable_compute_receipt as receipt


HUB = "bmb-hub@biomodelbench.iam.gserviceaccount.com"
WORKER = "bmb-cs-workload@biomodelbench.iam.gserviceaccount.com"
NAME = "bmb-enable-v7-" + "a" * 32 + "-1"
ZONE = "/zones/us-central1-a"
POST = ZONE + "/instances"
OP = ZONE + "/operations/operation-test_1"
UUID = "814afd48-ae70-4d3c-952c-917f7bd422ce"
FIELDS = dict(fields=receipt.FIELDS)
INSERT = dict(FIELDS, requestId=UUID)
BODY = json.dumps({"name": NAME, "test": True}, separators=(",", ":")).encode()
HEAD = b"HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=UTF-8\r\n"


def fixed(body):
    return HEAD + b"Content-Length: %d\r\n\r\n" % len(body) + body


def chunked(body):
    return (HEAD + b"Transfer-Encoding: chunked\r\n\r\n1\r\n" + body[:1]
            + b"\r\n%X\r\n" % (len(body)-1) + body[1:] + b"\r\n0\r\n\r\n")


class Attached:
    service_account_email = HUB
    quota_project_id = None
    _universe_domain = "googleapis.com"
    expiry = datetime(2050, 1, 1, tzinfo=timezone.utc)
    valid = True

    def apply(self, headers):
        headers["authorization"] = "Bearer synthetic"
        if self.quota_project_id:
            headers["x-goog-user-project"] = self.quota_project_id

    def __getattr__(self, name):
        pytest.fail("unexpected credential lookup: " + name)


class Service(Attached):
    project_id = "biomodelbench"
    _subject = None
    _additional_claims = {}


class Wire:
    def __init__(self):
        self.dials, self.writes, self.timeouts = [], [], []
        self.closes, self.clock = 0, 100.
        self.raw = fixed(b'{"ok":true}')

    def connect(self, conn):
        self.dials.append((conn.host, conn.port, conn.timeout, conn._context.check_hostname,
                           conn._context.verify_mode, conn.auto_open, conn.debuglevel))
        conn.sock = self

    def settimeout(self, timeout):
        self.timeouts.append(timeout)

    def sendall(self, data):
        self.writes.append(data)

    def recv(self, amount):
        n = min(amount, 8192)
        result, self.raw = self.raw[:n], self.raw[n:]
        return result

    def close(self):
        self.closes += 1


@pytest.fixture(autouse=True)
def wire(monkeypatch):
    w = Wire()
    monkeypatch.setattr(http, "_types", lambda: (Attached, Service))
    monkeypatch.setattr(http, "time", SimpleNamespace(monotonic=lambda: w.clock, time=lambda: 1000))
    monkeypatch.setattr(http.ssl.SSLContext, "load_default_certs", lambda context: None)
    monkeypatch.setattr(http._Connection, "connect", lambda conn: w.connect(conn))
    return w


def call(method="POST", path=POST, params=INSERT, body=BODY, *, current=lambda: True,
         deadline=200., credentials=None, principal=HUB):
    client = http.Compute(Attached() if credentials is None else credentials, principal=principal)
    return client.request(method, path, params, body, deadline=deadline, current=current)


def denied(*args, **kwargs):
    with pytest.raises(ValueError) as exc:
        call(*args, **kwargs)
    assert str(exc.value) == http._STOP
    assert exc.value.__cause__ is exc.value.__context__ is None


def sent(wire, method, path, params):
    assert wire.dials == [
        ("compute.googleapis.com", 443, 12., True, http.ssl.CERT_REQUIRED, False, 0),
    ]
    assert wire.closes == 1 and all(0 < timeout <= 12 for timeout in wire.timeouts)
    request, *headers = wire.writes[0].decode().split("\r\n")
    verb, url, version = request.split()
    route, query = url.split("?")
    assert (verb, version) == (method, "HTTP/1.1")
    assert route == "/compute/v1/projects/biomodelbench" + path
    assert parse_qsl(query, strict_parsing=True) == sorted(params.items())
    assert headers.count("Host: compute.googleapis.com") == 1
    assert headers.count("authorization: Bearer synthetic") == 1
    assert "Connection: close" in headers and "Accept-Encoding: identity" in headers
    return headers


@pytest.mark.parametrize("zone", ["us-central1-a", "us-east5-a"])
@pytest.mark.parametrize("kind", [Attached, Service])
def test_zonal_insert_once(wire, zone, kind):
    path = "/zones/" + zone + "/instances"
    auth = kind()
    auth.quota_project_id = "biomodelbench"
    assert call(path=path, credentials=auth) == {"ok": True}
    headers = sent(wire, "POST", path, INSERT)
    assert "Content-Type: application/json" in headers
    assert "x-goog-user-project: biomodelbench" in headers
    assert "Content-Length: " + str(len(BODY)) in headers and wire.writes[1:] == [BODY]


@pytest.mark.parametrize("path,params", [
    (POST + "/" + NAME, {"fields": instance.FIELDS}), (OP, FIELDS),
    (OP.replace("us-central1-a", "us-east5-a"), FIELDS),
])
def test_direct_reads(wire, path, params):
    assert call("GET", path, params, None) == {"ok": True}
    sent(wire, "GET", path, params)
    assert len(wire.writes) == 1


def query(resource):
    params = dict(fields=inventory.FIELDS[resource], includeAllScopes="true",
                  returnPartialSuccess="false", maxResults="500")
    return params if resource == "instances" else dict(params, filter="status != DONE")


@pytest.mark.parametrize("resource", ["instances", "operations"])
@pytest.mark.parametrize("page", [None, "a+/?:&fields=other#x", "A" * 2048])
def test_aggregate_query(wire, resource, page):
    path, params = "/aggregated/" + resource, query(resource)
    if page:
        params["pageToken"] = page
    assert call("GET", path, params, None) == {"ok": True}
    sent(wire, "GET", path, params)


@pytest.mark.parametrize("principal", [None, "", "default", WORKER, HUB.upper(), HUB + "\n"])
def test_principal_must_match_hub(wire, principal):
    denied(principal=principal)
    assert not wire.dials


@pytest.mark.parametrize("delta", [
    {"valid": False}, {"valid": 1}, {"service_account_email": WORKER},
    {"quota_project_id": "foreign"}, {"project_id": "foreign"}, {"_subject": "user"},
    {"_additional_claims": {"sub": "user"}}, {"_universe_domain": "elsewhere"},
    {"expiry": None}, {"expiry": datetime.fromtimestamp(1010, timezone.utc)},
])
def test_already_valid_nondelegated_credentials_only(wire, delta):
    auth = Service()
    vars(auth).update(delta)
    denied(credentials=auth)
    assert not wire.dials


def test_reject_unrecognized_credentials_before_any_lookup(wire):
    class Unapproved(Attached):
        def __getattribute__(self, key):
            pytest.fail("unapproved credential accessed")

    denied(credentials=Unapproved())
    assert not wire.dials


@pytest.mark.parametrize("args", [
    ("DELETE", POST, INSERT, BODY), ("POST", OP, INSERT, BODY), ("POST", POST, FIELDS, BODY),
    ("POST", POST, dict(INSERT, requestId=UUID.upper()), BODY),
    ("POST", POST, dict(INSERT, requestId=UUID.replace("-4d3c-", "-1d3c-")), BODY),
    ("POST", POST, dict(INSERT, requestId=UUID.replace("-952c-", "-152c-")), BODY),
    ("POST", POST, dict(INSERT, sourceInstanceTemplate="other"), BODY),
    ("POST", POST, dict(INSERT, fields="name"), BODY),
    ("GET", OP, FIELDS, b""), ("GET", OP, INSERT, None), ("GET", OP, {}, None),
    ("GET", POST + "/" + NAME, FIELDS, None), ("GET", OP + "/wait", FIELDS, None),
    ("GET", OP + "?x=1", FIELDS, None), ("GET", OP + "%2f", FIELDS, None),
    ("GET", ZONE + "/operations/" + "a" * 129, FIELDS, None),
    ("GET", ZONE + "/operations/..", FIELDS, None),
    ("GET", "https://other.invalid" + OP, FIELDS, None),
    ("GET", "/aggregated/instances", query("operations"), None),
    ("GET", "/aggregated/operations", dict(query("operations"), filter=""), None),
    ("GET", "/aggregated/operations", dict(query("operations"), maxResults=500), None),
    ("GET", "/aggregated/instances", dict(query("instances"), pageToken=""), None),
    ("GET", "/aggregated/instances", dict(query("instances"), pageToken="a" * 2049), None),
    ("GET", "/aggregated/instances", dict(query("instances"), pageToken="a b"), None),
    ("GET", "/aggregated/instances", dict(query("instances"), returnPartialSuccess="true"), None),
    ("GET", "/aggregated/instances", dict(query("instances"), access_token="test"), None),
])
def test_no_other_operations_paths_or_queries(wire, args):
    denied(*args)
    assert not wire.dials


@pytest.mark.parametrize("zone", ["europe-west4-c", "us-west1-a", "us-central1-a/..", "US-east5-a"])
def test_restricted_zones(wire, zone):
    denied(path=POST.replace("us-central1-a", zone))
    denied("GET", OP.replace("us-central1-a", zone), FIELDS, None)
    assert not wire.dials


@pytest.mark.parametrize("name", [
    NAME + "/x", NAME.upper(), NAME[:-1] + "5", NAME.replace("a" * 32, "0" * 32),
    NAME.replace("a" * 32, "a" * 31), NAME.replace("a" * 32, "g" * 32),
])
def test_restricted_instance_names(wire, name):
    denied("GET", POST + "/" + name, {"fields": instance.FIELDS}, None)
    denied(body=BODY.replace(NAME.encode(), name.encode()))
    assert not wire.dials


@pytest.mark.parametrize("body", [
    BODY + b"\n", b"{}", b"[]", b"", None, BODY.decode(), bytearray(BODY),
    b'{"test":true,"name":"' + NAME.encode() + b'"}', b'{"name":"wrong",' + BODY[1:],
    BODY.replace(b"true", b"NaN"), BODY.replace(b"true", b'{"a":1,"a":2}'),
    BODY.replace(b"true", b'"' + b"x" * 65536 + b'"'),
])
def test_exact_canonical_body_required(wire, body):
    denied(body=body)
    assert not wire.dials


@pytest.mark.parametrize("frame", [fixed, chunked])
def test_response_byte_limit_and_strict_object(wire, frame):
    wire.raw = frame(b'{"a":"' + b"b" * ((1 << 20) - 8) + b'"}')
    assert len(call()["a"]) == (1 << 20) - 8
    wire.raw = frame(b'{"a":"' + b"b" * ((1 << 20) - 7) + b'"}')
    denied()
    assert len(wire.dials) == wire.closes == 2


@pytest.mark.parametrize("body", [
    b"", b"[]", b"null", b"\xff", b'{"a":NaN}', b'{"a":1e999}', b'{"a":"\\ud800"}',
    b'{"a":1,"a":2}', b'{"a":{"b":1,"b":2}}', b'{"error":{"message":"diagnostic"}}',
    b'{"httpErrorStatusCode":400}', b'{"httpErrorMessage":"diagnostic"}', b"{}{}",
])
def test_bad_json_or_api_error(wire, body):
    wire.raw = fixed(body)
    denied()
    assert len(wire.dials) == wire.closes == 1


@pytest.mark.parametrize("raw", [
    fixed(b"{}").replace(b"200 OK", b"302 Found"), fixed(b"{}").replace(b"200", b"409"),
    fixed(b"{}").replace(b"200", b"429"), fixed(b"{}").replace(b"200", b"503"),
    fixed(b"{}").replace(b"application/json", b"text/html"), fixed(b"{}")[:-1],
    fixed(b"{}") + b"x", fixed(b"{}") * 2, HEAD + b"\r\n{}",
    fixed(b"{}").replace(b"Content-Length", b"content-length: 2\r\nContent-Length"),
    fixed(b"{}").replace(b"Content-Length", b"Content-Encoding: gzip\r\nContent-Length"),
    fixed(b"{}").replace(b"Content-Length", b" Content-Length"),
    chunked(b"{}").replace(b"chunked", b"chunked\r\ncontent-length: 2"),
    chunked(b"{}")[:-2], chunked(b"{}") + b"x",
    chunked(b"{}").replace(b"chunked", b"gzip"), HEAD + b"X: " + b"x" * 32768 + b"\r\n\r\n",
    HEAD + b"\r\n" + b"x" * ((1 << 20) + 65536),
])
def test_no_redirect_retry_or_ambiguous_wire(wire, raw, capsys):
    wire.raw = raw
    denied()
    assert len(wire.dials) == wire.closes == 1
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("stop,writes", [(1, 0), (2, 0), (3, 0), (4, 1), (5, 2), (6, 2)])
def test_veto_each_side_of_post(wire, stop, writes):
    calls = []
    owner = threading.get_ident()

    def current():
        calls.append(threading.get_ident())
        return len(calls) != stop

    denied(current=current)
    assert calls == [owner] * stop
    assert len(wire.writes) == writes
    assert len(wire.dials) == wire.closes == int(stop > 1)


@pytest.mark.parametrize("invalid", [1, None, "yes", [], False])
def test_only_literal_current_true(wire, invalid):
    denied(current=lambda: invalid)
    assert not wire.dials


@pytest.mark.parametrize("bad", [
    None, "now", True, 100, 99., float("nan"), float("inf"), -float("inf"),
])
def test_deadline_is_required_exclusive_and_finite(wire, bad):
    denied(deadline=bad)
    assert not wire.dials


@pytest.mark.parametrize("step,writes", [
    ("connect", 0), ("apply", 0), ("header", 1), ("body", 2), ("read", 2), ("eof", 2),
])
def test_no_new_timeout_per_operation(wire, step, writes):
    auth = Attached()
    dial, apply, write, read = wire.connect, auth.apply, wire.sendall, wire.recv

    def expire(at):
        if step == at:
            wire.clock += 2.

    def connect(conn):
        dial(conn)
        expire("connect")

    def permit(headers):
        apply(headers)
        expire("apply")

    def send(data):
        write(data)
        expire("header" if len(wire.writes) == 1 else "body")

    def receive(n):
        data = read(n)
        expire("read" if data else "eof")
        return data

    wire.connect, auth.apply, wire.sendall, wire.recv = connect, permit, send, receive
    denied(deadline=102., credentials=auth)
    assert len(wire.writes) == writes and wire.closes == 1
    assert wire.dials[0][2] == 2. and all(t <= 2. for t in wire.timeouts)


def test_slow_trickle_cannot_reset_deadline(wire):
    def one_byte(n):
        wire.clock += .25
        return b"a"

    wire.recv = one_byte
    denied(deadline=101.)
    assert wire.timeouts == [1., 1., 1., .75, .50, .25] and wire.closes == 1


def test_timed_out_dial_never_writes_even_when_it_returns(wire):
    arrived, finish, closed = (threading.Event() for _ in range(3))
    dial = wire.connect

    def late(conn):
        arrived.set()
        finish.wait(1)
        dial(conn)

    wire.connect, wire.close = late, closed.set
    try:
        denied(deadline=100.05)
        assert arrived.wait(1)
        assert not wire.writes
    finally:
        finish.set()
    assert closed.wait(1) and not wire.writes and len(wire.dials) == 1


def test_withdrawal_between_header_and_post_body(wire):
    auth = Attached()
    write = wire.sendall

    def withdraw(data):
        write(data)
        auth.service_account_email = WORKER

    wire.sendall = withdraw
    denied(credentials=auth)
    assert len(wire.writes) == 1 and wire.closes == 1


@pytest.mark.parametrize("policy", [
    {}, {"proxy-authorization": "Bearer synthetic"}, {"host": "wrong"},
    {"authorization": "Bearer \r\nX: other"}, {"authorization": "Basic untrusted"},
    {"authorization": "Bearer " + "x" * 8193}, {"authorization": "Bearer "},
    {"authorization": "Bearer test", "x-goog-user-project": "foreign"},
    {"authorization": "Bearer test", "Cookie": "no"},
])
def test_restricted_applied_headers(wire, policy):
    auth = Attached()
    auth.apply = lambda headers: headers.update(policy)
    denied(credentials=auth)
    assert not wire.writes and wire.closes == 1


@pytest.mark.parametrize("where", ["connect", "apply", "sendall", "recv", "close"])
def test_exceptions_are_opaque_and_never_replayed(wire, where, capsys, caplog):
    def fail(*args):
        raise OSError("fixture-diagnostic-not-for-logging")

    auth = Attached()
    setattr(auth if where == "apply" else wire, where, fail)
    denied(credentials=auth)
    assert len(wire.dials) <= 1 and len(wire.writes) <= 2
    if where in ("recv", "close"):
        assert wire.writes[1:] == [BODY]  # lost reply after one complete send
    assert capsys.readouterr() == ("", "") and not caplog.records


def test_query_snapshot_and_fresh_connections(wire):
    params = dict(INSERT)
    client = http.Compute(Attached(), principal=HUB)

    def change():
        params["requestId"] = "mutated-after-validation"
        return True

    for request_id in (UUID, UUID[:-1] + "f"):
        wire.raw = fixed(b'{"ok":true}')
        params["requestId"] = request_id
        assert client.request("POST", POST, params, BODY, deadline=102., current=change)["ok"]
    assert wire.closes == len(wire.dials) == 2
    assert UUID.encode() in wire.writes[0] and request_id.encode() in wire.writes[2]
    assert wire.writes[1::2] == [BODY, BODY]
    with pytest.raises(TypeError):
        client.__reduce__()


def test_synthetic_rendered_plans_and_all_three_decoders(wire, monkeypatch):
    from test_enable_compute_instance import response as machine
    from test_enable_compute_receipt import response as operation
    from bmb_eval import enable_placement as placement
    from tools import enable_place_once as plan

    monkeypatch.setattr(placement.vm, "_enable_idle_exit_s", lambda: 2700)
    config = dict(generation="a"*32, slots=5, boots=[f"{n+1:032x}" for n in range(5)],
                  digest=plan.IMAGE, source=plan.SOURCE, seed_generation="42", seed_sha256="b"*64)
    zones = ("us-central1-a", "us-east5-a", "us-central1-a", "us-east5-a", "us-central1-a")
    client = http.Compute(Attached(), principal=HUB)

    def request(data, method, route, query, body=None):
        wire.raw = chunked(json.dumps(data).encode())
        return client.request(method, route, query, body, deadline=110., current=lambda: True)

    def get(path, params):
        kind = "instance" if path.endswith("instances") else "operation"
        page = dict(kind=f"compute#{kind}AggregatedList", warning={"code": "NO_RESULTS_ON_PAGE"})
        if "pageToken" not in params:
            page["nextPageToken"] = "a&+=/%"
        return request(page, "GET", path, params)

    assert inventory.scan(get) == ({}, {})
    for spec in placement._specifications(config, zones):
        zone = "/zones/" + spec["zone"]
        body = json.dumps(spec["body"], sort_keys=True, separators=(",", ":")).encode()
        rid = UUID[:-1] + str(spec["lane"])
        target = str(1000 + spec["lane"])
        op = operation(spec) | dict(clientOperationId=rid, targetId=target)
        first = request(op, "POST", zone + "/instances", dict(FIELDS, requestId=rid), body)
        assert receipt.operation(first, spec, rid)["status"] == "PENDING"
        done = request(op | {"status": "DONE"}, "GET", zone + "/operations/" + op["name"], FIELDS)
        assert receipt.operation(done, spec, rid)["targetId"] == target
        path = zone + "/instances/" + spec["body"]["name"]
        row = request(machine(spec, target=target), "GET", path, {"fields": instance.FIELDS})
        assert instance.instance(row, spec, target)["id"] == target
    assert len(wire.dials) == wire.closes == 19


@pytest.mark.parametrize("seconds", [-1, 0, 1])
@pytest.mark.parametrize("kind", [Attached, Service])
def test_coverage_must_outlast_complete_wave_and_margin(wire, seconds, kind):
    auth = kind()
    auth.expiry = datetime.fromtimestamp(2500 + seconds, timezone.utc)
    client = http.Compute(auth, principal=HUB)
    assert client.covers(2200) is (seconds == 1)
    assert not client.covers(1000)
    auth.service_account_email = WORKER
    assert not client.covers(1100)
    assert not wire.writes and not wire.dials

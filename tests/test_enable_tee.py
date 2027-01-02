"""Fake local launcher only. No credentials, signing keys or real TEE needed."""
import base64
from concurrent.futures import ThreadPoolExecutor
import json
import socket
import tempfile
import threading

import pytest

from bmb_eval import enable_tee as tee

CHALLENGE = "01" * 32
BINDING = "f0" * 32
AUDIENCE = "https://eval.biomodelbench.org/enable-intake/v1"
STATUS = b"HTTP/1.1 200 OK\r\n"
CHUNKED = STATUS + b"Transfer-Encoding: chunked\r\n\r\n"
HEADER = b'{"alg":"RS256","typ":"JWT","kid":"fixture"}'
CLAIMS = json.dumps({"aud": AUDIENCE, "eat_nonce": [CHALLENGE, BINDING]}).encode()


def token(header=HEADER, claims=CLAIMS, signature=b"synthetic"):
    return b".".join(base64.urlsafe_b64encode(part).rstrip(b"=")
                     for part in (header, claims, signature))


def fixed(body):
    return (STATUS + b"Content-Type: text/plain; charset=utf-8\r\n"
            + b"Content-Length: %d\r\n\r\n" % len(body) + body)


def chunked(body):
    chunks = [body[i:i + 125] for i in range(0, len(body), 125)]
    return CHUNKED + b"".join(b"%X\r\n" % len(c) + c + b"\r\n" for c in chunks) + b"0\r\n\r\n"


@pytest.fixture(autouse=True)
def local(monkeypatch):
    assert tee._SOCKET == "/run/container_launcher/teeserver.sock"
    # Keep the Unix address short on macOS. A missing fake socket is safe too.
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="tee-") as directory:
        monkeypatch.setattr(tee, "_SOCKET", directory + "/fake.sock")
        yield


def exchange(response, *, stall=False):
    done = threading.Event()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
        server.bind(tee._SOCKET)
        server.listen()
        server.settimeout(1)

        def serve():
            with server.accept()[0] as peer:
                peer.settimeout(1)
                with peer.makefile("rb") as stream:
                    assert stream.readline() == b"POST /v1/token HTTP/1.1\r\n"
                    headers = []
                    while (line := stream.readline()) != b"\r\n":
                        assert line
                        headers.append(line.rstrip(b"\r\n"))
                    assert headers[:3] == [b"Host: localhost", b"Content-Type: application/json",
                                           b"Connection: close"]
                    length, = headers[3:]
                    assert length.startswith(b"Content-Length: ")
                    body = stream.read(int(length.split(b": ")[1]))
                    assert json.loads(body) == {"token_type": "OIDC", "audience": AUDIENCE,
                                                "nonces": [CHALLENGE, BINDING]}
                peer.sendall(response[:11])
                peer.sendall(response[11:])
                if stall:
                    assert done.wait(1), "deadline was reset between reads"

        with ThreadPoolExecutor(1) as pool:
            result = pool.submit(serve)
            try:
                return tee.statement(CHALLENGE, BINDING)
            finally:
                done.set()
                result.result()
                server.setblocking(False)
                with pytest.raises(BlockingIOError):
                    server.accept()  # no retry


def refused(action):
    with pytest.raises(ValueError) as error:
        action()
    assert str(error.value) == "Enable intake statement unavailable."
    assert error.value.__cause__ is error.value.__context__ is None


@pytest.mark.parametrize("frame", [fixed, chunked])
def test_launcher_contract_and_exact_limit(frame):
    assert tee.AUDIENCE == AUDIENCE
    raw = token(signature=b"z" * 256)
    assert exchange(frame(raw)) == raw


def sized(size):
    # Growing the signature alone can skip one encoded length out of four.
    for pad in range(3):
        header = HEADER + b" " * pad
        n = (size - len(token(header=header, signature=b""))) * 3 // 4
        raw = token(header=header, signature=b"z" * n)
        if len(raw) == size:
            return raw
    raise AssertionError


@pytest.mark.parametrize("frame", [fixed, chunked])
@pytest.mark.parametrize("size", [12288, 12289])
def test_token_budget(frame, size):
    raw = sized(size)
    if size == 12288:
        assert exchange(frame(raw)) == raw
    else:
        refused(lambda: exchange(frame(raw)))


@pytest.mark.parametrize("bad", [
    "0" * 64, "a" * 63, "a" * 65, "F" * 64, "0" * 63 + "\n", "z" * 64, "０" * 64,
    b"a" * 64, None, True, 42, {}, type("Nonce", (str,), {})("a" * 64),
])
def test_invalid_nonce_never_connects(monkeypatch, bad):
    def unexpected(*args):
        pytest.fail("unexpected socket")

    monkeypatch.setattr(tee.socket, "socket", unexpected)
    for pair in [(CHALLENGE, bad), (bad, BINDING), (CHALLENGE, CHALLENGE)]:
        refused(lambda: tee.statement(*pair))


@pytest.mark.parametrize("body", [
    b"", b"not-a-token", token() + b"\n", b" " + token(), token() + b".extra", token() + b"=",
    token(signature=b""), token(header=b'{"alg":"none"}'), token(header=b"[]"),
    token(header=b'{"alg":"HS256","alg":"RS256"}'), token(header=b'{"alg":"RS256","x5c":[]}'),
    token(header=b'{"alg":"RS256","crit":[]}'), token(header=b'{"alg":"RS256","b64":false}'),
    token(claims=b"\xff"), token(claims=b"{}"), token(claims=b'{"aud":"bad",' + CLAIMS[1:]),
    token(claims=b'{"iat":NaN,' + CLAIMS[1:]), token(claims=b'{"iat":1e999,' + CLAIMS[1:]),
    token(signature=b"a")[:-1] + b"R",  # noncanonical base64url terminal bits
    token(claims=CLAIMS.replace(AUDIENCE.encode(), b"https://sts.googleapis.com")),
    token(claims=CLAIMS.replace(CHALLENGE.encode(), BINDING.encode())),
    token(claims=CLAIMS.replace(BINDING.encode(), CHALLENGE.encode())),
    token(claims=json.dumps({"aud": AUDIENCE, "eat_nonce": [BINDING, CHALLENGE]}).encode()),
])
def test_invalid_compact_or_misbound(body, capsys):
    refused(lambda: exchange(fixed(body)))
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("response", [
    fixed(token()).replace(b"200 OK", b"302 Found"), fixed(token()).replace(b"200", b"201"),
    fixed(token()).replace(b"200 OK", b"500 diagnostic"), fixed(token()).replace(b"\r\n", b"\n"),
    fixed(token())[:-1], fixed(token()) + b"x", fixed(token()) * 2, STATUS + b"\r\n" + token(),
    STATUS + b"Content-Length: 0\r\n" + fixed(token())[len(STATUS):],
    STATUS + b"content-length: 123\r\n" + chunked(token())[len(STATUS):],
    fixed(token()).replace(b"Content-Length", b" Content-Length"),
    fixed(token()).replace(b"Content-Type", b"Content-Encoding"),
    fixed(token()).replace(b"text/plain", b"a" * 4100),
    chunked(token()).replace(b"chunked", b"gzip, chunked"),
    chunked(token())[:-2], chunked(token()) + b"x", chunked(token())[:-2] + b"X: 123\r\n\r\n",
    CHUNKED + b"ffff\r\n", CHUNKED + b"4;x\r\nabcd\r\n0\r\n\r\n", CHUNKED + b"1\r\na\n",
    CHUNKED + b"1\r\nx\r\n" * 3500 + b"0\r\n\r\n",
])
def test_bad_framing_and_errors(response, capsys):
    refused(lambda: exchange(response))
    assert capsys.readouterr() == ("", "")


def test_only_one_deadline_including_eof(monkeypatch):
    # Connect and send take 3.95 synthetic seconds; no new budget for a slow tail.
    readings = iter([10., 10., 11.])
    monkeypatch.setattr(tee, "monotonic", lambda: next(readings, 13.95))
    refused(lambda: exchange(chunked(token()), stall=True))


def test_socket_missing_no_fallback(capsys):
    refused(lambda: tee.statement(CHALLENGE, BINDING))
    assert capsys.readouterr() == ("", "")

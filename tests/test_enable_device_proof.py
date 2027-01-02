"""Only synthetic, in-memory tokens, public keys, clocks and HTTPS responses."""

import base64
import json
from pathlib import Path
import threading

import pytest

from bmb_eval import enable_placement as placement

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from tools import enable_device_proof as proof
    from tools import enable_handoff as handoff

rsa = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.rsa")
padding = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.padding")
hashes = pytest.importorskip("cryptography.hazmat.primitives.hashes")

T = 1_800_000_000
HEADER = {"typ": "JWT", "kid": "synthetic", "alg": "RS256"}
ACCOUNT = "bmb-cs-workload@biomodelbench.iam.gserviceaccount.com"
URL = "/service_accounts/v1/metadata/jwk/signer@confidentialspace-sign.iam.gserviceaccount.com"
GPU = {"hwmodel": "GCP_NVIDIA_H100", "ueid": "ab01" * 12}
PLAN = dict(generation="d"*32, slots=5, boots=[str(i)*32 for i in range(1, 6)],
            seed_generation="1", seed_sha256="6"*64, digest=handoff.DIGEST,
            source=handoff.SOURCE)
EXPECTED = dict(challenge="a"*64, binding="b"*64, digest=handoff.DIGEST,
                manifest=proof.lanes.digest(PLAN),
                instance="1234567890", name="bmb-enable-v7-" + "d"*32 + "-1", zone="us-central1-a",
                issued_after=T+0.125, now=T+0.25)


@pytest.fixture(scope="module")
def secret():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setattr(proof, "HTTPSConnection", lambda *a, **kw: pytest.fail("unexpected I/O"))


def _encode(raw):
    if not isinstance(raw, bytes):
        raw = json.dumps(raw, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).rstrip(b"=")


def _signed(secret, claims, header=HEADER):
    fields = _encode(header) + b"." + _encode(claims)
    sig = secret.sign(fields, padding.PKCS1v15(), hashes.SHA256())
    return fields + b"." + _encode(sig)


def _claims(**expected):
    x = EXPECTED | expected
    return {
        "iss": "https://confidentialcomputing.googleapis.com",
        "aud": "https://eval.biomodelbench.org/enable-intake/v1",
        "iat": T, "nbf": T, "exp": T+3600, "eat_nonce": [x["challenge"], x["binding"]],
        "sub": ("https://www.googleapis.com/compute/v1/projects/biomodelbench/zones/"
                + x["zone"] + "/instances/" + x["instance"]),
        "swname": "CONFIDENTIAL_SPACE", "secboot": True, "dbgstat": "disabled-since-boot",
        "google_service_accounts": [ACCOUNT], "hwmodel": "GCP_INTEL_TDX", "attester_tcb": ["INTEL"],
        "submods": {
            "confidential_space": {"support_attributes": ["LATEST", "STABLE", "USABLE"]},
            "container": {"image_digest": x["digest"]},
            "gce": {"project_id": "biomodelbench", "instance_id": x["instance"],
                    "instance_name": x["name"], "zone": x["zone"]},
            "nvidia_gpu": {"cc_feature": "SPT", "cc_mode": "ON", "gpus": [GPU.copy()]},
        },
    }


def _verify(secret, raw, **expected):
    args = EXPECTED | {"keys": {"synthetic": secret.public_key()}} | expected
    return proof.verify(raw, **args)


def _held(call, *args, **kwargs):
    with pytest.raises(ValueError) as exc:
        call(*args, **kwargs)
    assert str(exc.value) == "Enable device attestation unconfirmed. Keep assignments held."
    assert exc.value.__context__ is None


def test_five_unique_or_repeated_devices(secret):
    fingerprints = []
    for lane in range(5):
        opts = dict(name=EXPECTED["name"][:-1] + str(lane), instance=str(lane+1),
                    challenge=f"{lane+1:064x}", binding=f"{lane+11:064x}",
                    zone=("us-central1-a", "us-east5-a", "europe-west4-c")[lane % 3])
        claims = _claims(**opts)
        if lane % 2:
            claims["sub"] = claims["sub"].rsplit("/", 1)[0] + "/" + opts["name"]
        gpu = claims["submods"]["nvidia_gpu"]["gpus"][0]
        gpu["ueid"] = "cd" * 20 + str(lane)
        value = _verify(secret, _signed(secret, claims), **opts)
        assert len(value) == 64 and value == f"{int(value, 16):064x}" and gpu["ueid"] not in value
        fingerprints.append(value)
        gpu["ueid"] = "00" + ("CD" * 20) + "0"
        assert _verify(secret, _signed(secret, claims), **opts) == fingerprints[0]
    assert len(set(fingerprints)) == 5


@pytest.mark.parametrize("field", ["env", "env_override"])
def test_conflicting_release_facts_never_override_identity(secret, field, monkeypatch):
    # Render only: no VM, network, credentials or environment-dependent inputs.
    monkeypatch.setattr(placement.vm, "_enable_idle_exit_s", lambda: 2700)
    plan = PLAN
    spec = placement._specifications(plan, ("us-central1-a",)*5)[1]
    metadata = {m["key"]: m["value"] for m in spec["body"]["metadata"]["items"]}
    env = {k.removeprefix("tee-env-"): v for k, v in metadata.items() if k.startswith("tee-env-")}
    claims = _claims()
    container = claims["submods"]["container"]
    container.update(image_reference=metadata["tee-image-reference"],
                     restart_policy=metadata["tee-restart-policy"])
    container[field] = env
    _verify(secret, _signed(secret, claims))
    for key in ("BMB_NODE_ID", "BMB_SCORER_GENERATION", "BMB_ENABLE_LANE", "POOL",
                "BMB_IDLE_EXIT_S", "PROVIDER_PROJECT_NUMBER", "PROVIDER_ID", "KEY", "BUCKET",
                "BMB_ENABLE_POOL"):
        container[field] = env | {key: "other"}
        _held(_verify, secret, _signed(secret, claims))
    for delta in (dict(generation="a"*32), dict(digest="sha256:"+"b"*64),
                  dict(seed_generation="99"), dict(seed_sha256="a"*64), dict(source="1"*40),
                  dict(boots=plan["boots"][::-1]), dict(parent_sha256="f"*64)):
        container[field] = env | {"BMB_ENABLE_POOL": placement.pool.canonical(plan | delta)}
        _held(_verify, secret, _signed(secret, claims))
        if field == "env":
            container["env_override"] = container[field]
            _held(_verify, secret, _signed(secret, claims))
            del container["env_override"]
    container[field] = env
    for changes in (dict(image_reference="other@" + handoff.DIGEST), dict(image_reference=None),
                    dict(image_reference=placement.e.RELEASE["image"]),
                    dict(restart_policy="Always"), dict(cmd_override=["alternate"]),
                    dict(env_override={"UNREVIEWED": "yes"}),
                    dict(env=None), dict(env_override=["BMB_ENABLE_LANE=1"])):
        claims["submods"]["container"] = container | changes
        _held(_verify, secret, _signed(secret, claims))
    other = {"BMB_ENABLE_POOL": placement.pool.canonical(plan | dict(seed_generation="99"))}
    alt = "env" if field == "env_override" else "env_override"
    claims["submods"]["container"] = container | {alt: other}
    _held(_verify, secret, _signed(secret, claims))


def test_exact_token_limit_and_optional_oem(secret):
    # Signed JSON padding counts toward the byte cap. Compact-JWT whitespace is illegal.
    data = json.dumps(_claims() | {"oemid": 11129}).encode()
    size = 12288 - len(_encode(HEADER)) - len(_encode(b"x"*256)) - 2
    raw = data.ljust(size*3//4)
    encoded = _signed(secret, raw)
    assert len(encoded) == proof.MAX_TOKEN_BYTES == 12288
    _verify(secret, encoded)
    _held(_verify, secret, _signed(secret, raw+b" "))
    for bad in (11129.0, "11129", 0, None):
        _held(_verify, secret, _signed(secret, _claims() | {"oemid": bad}))


@pytest.mark.parametrize("path,bad", [
    ("iss", "https://accounts.google.com"), ("iss", proof.ISSUER + "/"),
    ("aud", "https://sts.googleapis.com"), ("aud", [proof.AUDIENCE]),
    ("eat_nonce", "a"*64), ("eat_nonce", ["a"*64]), ("eat_nonce", ["b"*64, "a"*64]),
    ("eat_nonce", ["a"*64, "b"*64, "c"*64]), ("eat_nonce", ["a"*64, "d"*64]),
    ("iat", T-1), ("iat", T+1), ("iat", T+0.0), ("iat", True),
    ("nbf", T+1), ("nbf", "0"), ("nbf", False),
    ("exp", T), ("exp", T+30), ("exp", T+3601), ("exp", str(T+3600)),
    ("secboot", 1), ("secboot", False), ("dbgstat", "enabled"), ("swname", "GCE"),
    ("hwmodel", "GCP_AMD_SEV"), ("attester_tcb", "INTEL"), ("attester_tcb", ["GOOGLE"]),
    ("google_service_accounts", ACCOUNT), ("google_service_accounts", ["someone", ACCOUNT]),
    ("google_service_accounts", ["another@example.com"]), ("sub", "//wrong"),
    ("submods.gce.project_id", "enable-biomodelbench"), ("submods.gce.instance_id", 1234567890),
    ("submods.gce.instance_id", "1234567891"), ("submods.gce.instance_name", "other"),
    ("submods.gce.zone", "us-east5-a"), ("submods.container.image_digest", "sha256:" + "d"*64),
    ("submods.confidential_space.support_attributes", "STABLE"),
    ("submods.confidential_space.support_attributes", ["USABLE", "EXPERIMENTAL"]),
    ("submods.confidential_space.support_attributes", ["STABLE", "EXPERIMENTAL"]),
    ("submods.confidential_space.support_attributes", ["STABLE", "STABLE"]),
    ("submods.nvidia_gpu.cc_mode", "DEVTOOLS"), ("submods.nvidia_gpu.cc_mode", "OFF"),
    ("submods.nvidia_gpu.cc_feature", "OTHER"), ("submods.nvidia_gpu.gpus", [GPU, GPU]),
    ("submods.nvidia_gpu.gpus", []), ("submods.nvidia_gpu.gpus", GPU),
    ("submods.nvidia_gpu.gpus", [{**GPU, "hwmodel": "GCP_NVIDIA_H200"}]),
    ("submods.nvidia_gpu.gpus", [{"hwmodel": "GCP_NVIDIA_H100"}]),
    *[("submods.nvidia_gpu.gpus", [{**GPU, "ueid": x}])
      for x in ("", "0"*48, "z"*48, "f"*67, 12345, None)],
])
def test_wrong_or_absent_signed_claim(secret, path, bad):
    claims = _claims()
    obj = claims
    *parents, key = path.split(".")
    for field in parents:
        obj = obj[field]
    obj[key] = bad
    _held(_verify, secret, _signed(secret, claims))
    del obj[key]
    _held(_verify, secret, _signed(secret, claims))


@pytest.mark.parametrize("options", [
    dict(now=T+30), dict(now=T), dict(now=float("nan")), dict(issued_after=float("inf")),
    dict(issued_after=True), dict(issued_after=T+1, now=T+2), dict(issued_after=0),
    dict(challenge="0"*64), dict(challenge="A"*64), dict(binding="a"*64),
    dict(binding="b"*63), dict(instance="01234567890"), dict(instance="0"),
    dict(instance=str(2**64)), dict(instance="１２３"), dict(zone="us-west1-a"),
    dict(name="other"), dict(name=EXPECTED["name"][:-1]+"5"), dict(digest="c"*64),
    dict(name="bmb-enable-v7-" + "0"*32 + "-4"), dict(digest="sha256:"+"0"*64),
])
def test_invalid_even_if_echoed(secret, options):
    _held(_verify, secret, _signed(secret, _claims(**options)), **options)


@pytest.mark.parametrize("change", [
    {"alg": "none"}, {"alg": "HS256"}, {"alg": "PS256"}, {"kid": None}, {"typ": "PKI"},
    {"kid": "unknown"}, {"kid": "../bad"}, {"jwk": {}}, {"x5c": []}, {"crit": []},
    {"jku": "https://example.invalid"}, {"b64": False},
])
def test_only_fixed_rs256_header(secret, change):
    _held(_verify, secret, _signed(secret, _claims(), HEADER | change))


def test_bad_signatures_encoding_and_ambiguous_json(secret):
    raw = _signed(secret, _claims())
    h, _, s = raw.split(b".")
    valid = _verify(secret, raw)
    assert _verify(secret, raw, now=T + 29.99) == valid
    _held(_verify, secret, raw, keys={})
    _held(_verify, secret, raw, keys={"synthetic": rsa.generate_private_key(
        public_exponent=65537, key_size=2048).public_key()})
    encoded = json.dumps(_claims()).encode()
    for bad in (
        b".".join((h, _encode(_claims() | {"other": 1}), s)), raw + b"=", raw[:-1], raw+b".",
        raw + b"\n", b"", raw.decode(), bytearray(raw), raw + b"a"*12289, h + b".." + s,
        _signed(secret, b"null"), _signed(secret, b"\xff"),
        _signed(secret, b'{"iat":1800000000,' + encoded[1:]),
        _signed(secret, encoded.replace(b'"gce": {', b'"gce": {"zone":"us-central1-a",')),
        _signed(secret, b'{"bad":NaN,' + encoded[1:]),
        _signed(secret, b'{"bad":1e9999,' + encoded[1:]),
        _signed(secret, _claims(), b'{"kid":"synthetic","kid":"synthetic","alg":"RS256"}'),
    ):
        _held(_verify, secret, bad)


def _jwk(secret):
    n = secret.public_key().public_numbers().n.to_bytes(256, "big")
    return dict(kty="RSA", e="AQAB", n=_encode(n).decode(), kid="synthetic", use="sig", alg="RS256")


def _https(monkeypatch, raw, *, status=200, headers=None):
    calls = []

    class Fake:
        def __init__(self, host, timeout):
            calls.append((host, timeout))
            self.status = status

        def request(self, *args, **kwargs):
            calls.append((args, kwargs))

        def getresponse(self):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def getheader(self, key, default=None):
            return (headers or {}).get(key, default)

        def read(self, count):
            calls.append(count)
            return raw[:count]

        def close(self):
            calls.append("closed")

    monkeypatch.setattr(proof, "HTTPSConnection", Fake)
    return calls


def test_only_fixed_bounded_key_endpoint(monkeypatch, secret):
    row = _jwk(secret)
    raw = json.dumps({"keys": [row, row | {"kid": "other"}]}).encode()
    calls = _https(monkeypatch, raw, headers={"Content-Length": str(len(raw))})
    keys = proof.public_keys()
    assert calls == [("www.googleapis.com", 5),
                     (("GET", URL), {"headers": {"Accept": "application/json"}}), 32769, "closed"]
    assert keys.keys() == {"synthetic", "other"}
    _verify(secret, _signed(secret, _claims()), keys=keys)
    for options in (dict(status=302, headers={"Location": "https://example.invalid"}),
                    dict(status=404), dict(headers={"Content-Length": "5"}),
                    dict(headers={"Content-Encoding": "gzip"})):
        calls = _https(monkeypatch, raw, **options)
        _held(proof.public_keys)
        assert calls[0] == ("www.googleapis.com", 5) and calls.count("closed") == 1


def test_no_ambiguous_or_unfit_keys(monkeypatch, secret):
    row = _jwk(secret)
    for rows in ([], [row, row], [row | {"kid": str(i)} for i in range(17)],
                 *([row | change] for change in (
                     {"e": "Aw"}, {"n": "AA"}, {"n": row["n"]+"="}, {"kty": "EC"},
                     {"alg": "ES256"}, {"use": "enc"}, {"kid": ""}, {"key_ops": ["encrypt"]}))):
        _https(monkeypatch, json.dumps({"keys": rows}).encode())
        _held(proof.public_keys)
    for raw in (b"not JSON", b'{"keys":[],"keys":[]}', b" " * 32769):
        _https(monkeypatch, raw)
        _held(proof.public_keys)


def test_total_deadline_and_redacted_fetch_error(monkeypatch):
    stop = threading.Event()
    monkeypatch.setattr(proof, "_TIMEOUT", 0.025)
    monkeypatch.setattr(proof, "_fetch", lambda: stop.wait(1))
    try:
        _held(proof.public_keys)
        assert not stop.is_set()
    finally:
        stop.set()

    def broken():
        raise OSError("never forward diagnostics")

    monkeypatch.setattr(proof, "_fetch", broken)
    _held(proof.public_keys)

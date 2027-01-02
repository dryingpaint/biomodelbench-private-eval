"""Operator-only, fail-closed verification of Google Confidential Space OIDC evidence.

The caller supplies the approved placement and *fresh*, single-use challenge
and binding, never values taken from the token. Fetch keys once independently
before the wave. Compare all five returned fingerprints for distinctness in
memory. Never log or persist tokens, claims, device IDs or fingerprints.

Google's Confidential Space docs: reference/token-validation-endpoint-fields,
reference/token-claims, and connect-external-resources. Only public_keys()
does I/O. No discovery, token-specified keys, IAM credentials or retries.
"""

import base64
from concurrent.futures import Future
import hashlib
from http.client import HTTPSConnection
import math
import re
import threading
import time

from bmb_eval import enable_lanes as lanes, enable_shared as enable, sealed_launcher as vm
from bmb_eval import enable_pool_config as pool

AUDIENCE = "https://eval.biomodelbench.org/enable-intake/v1"
ISSUER = "https://confidentialcomputing.googleapis.com"
MAX_TOKEN_BYTES = 12288
_HOST = "www.googleapis.com"
_PATH = "/service_accounts/v1/metadata/jwk/signer@confidentialspace-sign.iam.gserviceaccount.com"
_JWKS_BYTES = 32768
_TIMEOUT = 5
_HOLD = "Enable device attestation unconfirmed. Keep assignments held."


def _require(ok):
    if not ok:
        raise ValueError(_HOLD)


def _decode(part):
    """Unpadded, canonical base64url only, for both JWS and JWK components."""
    data = base64.b64decode(part + b"=" * (-len(part) % 4), altchars=b"-_", validate=True)
    _require(data and base64.urlsafe_b64encode(data).rstrip(b"=") == part)
    return data


def _object(raw):
    value = lanes._loads(raw.decode("utf-8"))  # duplicate keys and nonfinite numbers refused
    _require(type(value) is dict)
    return value


def _kid(value):
    _require(type(value) is str and re.fullmatch("[a-zA-Z0-9_-]{1,128}", value))
    return value


def _keys(raw):
    from cryptography.hazmat.primitives.asymmetric import rsa

    rows = _object(raw)["keys"]
    _require(type(rows) is list and 1 <= len(rows) <= 16)
    result = {}
    for row in rows:
        _require(type(row) is dict and row.keys() == {"kid", "alg", "use", "kty", "n", "e"})
        kid = _kid(row["kid"])
        _require(kid not in result and row["kty"] == "RSA"
                 and row["use"] == "sig" and row["alg"] == "RS256")
        modulus = _decode(row["n"].encode("ascii"))
        _require(row["e"] == "AQAB" and 256 <= len(modulus) <= 512 and modulus[0])
        key = rsa.RSAPublicNumbers(65537, int.from_bytes(modulus, "big")).public_key()
        _require(key.key_size >= 2048)
        result[kid] = key
    return result


def _fetch():
    # HTTPSConnection verifies TLS and does not follow redirects or load .netrc.
    conn = HTTPSConnection(_HOST, timeout=_TIMEOUT)
    try:
        conn.request("GET", _PATH, headers={"Accept": "application/json"})
        with conn.getresponse() as response:
            _require(response.status == 200 and not response.getheader("Content-Encoding"))
            raw = response.read(_JWKS_BYTES + 1)
            _require(0 < len(raw) <= _JWKS_BYTES)
            _require(response.getheader("Content-Length", str(len(raw))) == str(len(raw)))
            return raw
    finally:
        conn.close()


def public_keys():
    """Get the Google signing keys by kid, with a total deadline including DNS."""
    deadline = time.monotonic() + _TIMEOUT
    result = Future()

    def fetch():
        try:
            result.set_result(_fetch())
        except Exception:
            result.set_result(None)

    # A socket timeout alone doesn't cap name resolution or slow trickles.
    try:
        threading.Thread(target=fetch, daemon=True).start()
        keys = _keys(result.result(timeout=deadline - time.monotonic()))
        _require(time.monotonic() < deadline)
        return keys
    except Exception:
        pass
    raise ValueError(_HOLD)


def _authenticated(raw, keys):
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import padding, rsa

    _require(type(raw) is bytes and 0 < len(raw) <= MAX_TOKEN_BYTES)
    header, payload, signature = raw.split(b".")
    fields = _object(_decode(header))
    _require(fields.keys() <= {"alg", "kid", "typ"} and fields["alg"] == "RS256"
             and fields.get("typ", "JWT") == "JWT")
    _require(type(keys) is dict)
    key = keys[_kid(fields["kid"])]
    _require(isinstance(key, rsa.RSAPublicKey) and 2048 <= key.key_size <= 4096)
    key.verify(_decode(signature), header + b"." + payload, padding.PKCS1v15(), hashes.SHA256())
    return _object(_decode(payload))


def _container(container, name, digest, manifest):
    # Same immutable repository and per-lane overrides as enable_placement.
    # An image reference is NOT a substitute for the signed digest.
    image = enable.RELEASE["image"].rsplit("@", 1)[0] + "@" + digest
    _require(container["image_digest"] == digest
             and container.get("image_reference", image) == image
             and container.get("cmd_override", []) == []
             and container.get("restart_policy", "Never") == "Never")
    generation, lane = name.rsplit("-", 2)[1:]
    pinned = {"BMB_NODE_ID": enable.NODE, "BMB_SCORER_GENERATION": generation,
              "BMB_ENABLE_LANE": lane, "BMB_IDLE_EXIT_S": str(vm.STREAM_IDLE_EXIT_S),
              **{k: v for k, v in enable.POINTERS.items() if k != "digest"}}
    for field in ("env", "env_override"):
        env = container.get(field, {})
        _require(type(env) is dict and all(env.get(k, v) == v for k, v in pinned.items()))
        if field == "env_override":
            # The reviewed VM has no additional launcher-supplied overrides.
            _require(env.keys() <= pinned.keys() | {"BMB_ENABLE_POOL"})
        if "BMB_ENABLE_POOL" in env:
            raw = env["BMB_ENABLE_POOL"]
            config = lanes._loads(raw)
            _require(raw == pool.canonical(config) and config["generation"] == generation
                     and config["digest"] == digest and config["slots"] == 5
                     and "parent_sha256" not in config and lanes.digest(config) == manifest)
            pinned["BMB_ENABLE_POOL"] = raw  # both signed views, if present, must agree


def _platform(claims, instance, name, zone, digest, manifest):
    if "oemid" in claims:
        _require(type(claims["oemid"]) is int and claims["oemid"] == 11129)
    _require(claims["swname"] == "CONFIDENTIAL_SPACE" and claims["secboot"] is True
             and claims["dbgstat"] == "disabled-since-boot"
             and claims["hwmodel"] == "GCP_INTEL_TDX" and claims["attester_tcb"] == ["INTEL"])
    modules = claims["submods"]
    attrs = modules["confidential_space"]["support_attributes"]
    _require(type(attrs) is list and "STABLE" in attrs and len(set(attrs)) == len(attrs)
             and set(attrs) <= {"STABLE", "USABLE", "LATEST"})
    _require(claims["google_service_accounts"] == [enable.RELEASE["workload_sa"]])
    _container(modules["container"], name, digest, manifest)
    gce = modules["gce"]
    _require(gce["project_id"] == enable.PROJECT and gce["zone"] == zone
             and gce["instance_id"] == instance and gce["instance_name"] == name)
    # Google's token-claims reference uses the ID; the custom-token example
    # uses the instance name. Both independent GCE identity fields are required.
    prefix = (f"https://www.googleapis.com/compute/v1/projects/{enable.PROJECT}"
              f"/zones/{zone}/instances/")
    _require(claims["sub"] in (prefix + instance, prefix + name))

    gpu = modules["nvidia_gpu"]
    devices = gpu["gpus"]
    _require(gpu["cc_mode"] == "ON" and gpu["cc_feature"] == "SPT"
             and type(devices) is list and len(devices) == 1
             and devices[0]["hwmodel"] == "GCP_NVIDIA_H100")
    ueid = devices[0]["ueid"]
    _require(type(ueid) is str and re.fullmatch("[a-fA-F0-9]{16,66}", ueid))
    # One device cannot count twice via case, padding, different VM or nonce.
    canonical = ueid.lower().lstrip("0")
    _require(canonical)
    return hashlib.sha256(b"enable-intake/v1:gpu:" + canonical.encode("ascii")).hexdigest()


def verify(raw: bytes, *, challenge: str, binding: str, instance: str, name: str,
           zone: str, digest: str, manifest: str, issued_after: float, now: float, keys) -> str:
    """Return a GPU fingerprint, never an authorization. No clock-skew allowance.

    Issuance is integer UTC seconds. The proof must cover the full subsequent
    30-second intake window; the operator separately enforces the wave expiry.
    """
    try:
        _require(all(type(x) is str for x in (challenge, binding, instance, name, zone, digest, manifest)))
        _require(re.fullmatch("[a-f0-9]{64}", manifest) and manifest != "0"*64)
        _require(challenge != binding and all(re.fullmatch("[0-9a-f]{64}", x) and x != "0"*64
                                             for x in (challenge, binding)))
        _require(vm._enable_id(instance) and re.fullmatch("bmb-enable-v7-[a-f0-9]{32}-[0-4]", name)
                 and name.split("-")[-2] != "0"*32 and (zone, "FLEX_START") in vm.PLACES)
        _require(re.fullmatch("sha256:[0-9a-f]{64}", digest) and digest != "sha256:" + "0"*64)
        _require(all(type(t) in (float, int) and math.isfinite(t) for t in (issued_after, now))
                 and 0 < issued_after <= now)
        claims = _authenticated(raw, keys)
        _require(claims["iss"] == ISSUER and claims["aud"] == AUDIENCE
                 and claims["eat_nonce"] == [challenge, binding])
        iat, nbf, exp = claims["iat"], claims["nbf"], claims["exp"]
        _require(all(type(t) is int for t in (iat, nbf, exp))
                 and 0 < nbf <= iat <= now and iat >= math.floor(issued_after)
                 and now - iat < 30 and now + 30 < exp <= iat + 3600)
        return _platform(claims, instance, name, zone, digest, manifest)
    except Exception:
        # Do not propagate untrusted values or parser/signature diagnostics.
        pass
    raise ValueError(_HOLD)

"""One release only. Each role supplies its own independently authenticated session.

Use a dedicated, initially empty control bucket, never the data bucket. Enforce
the same per-object roles in IAM, with no deletion of immutable objects,
metadata edits or competing writers. Only the two leases permit replacement.
The role limits mistakes; neither a role nor a file authenticates an operator.
No policy, bucket or permissions are created here.
"""
import base64
import hashlib
import json
import threading

from deploy.confidential.enable import approve, start


BUCKET = "enable-biomodelbench-handoff-87bc4b94"
_WRITE = {
    "owner": {"owner/approval.json", "owner/bound.json", "owner/created.json",
              "owner/started.json", "owner/completion.json"},
    "bmb": {"bmb/ack.json", "bmb/lease.json", *("bmb/" + k for k in start.DATA)},
    "reviewer": {"reviewer/policy.json", "reviewer/lease.json",
                 "reviewer/ready.json", "reviewer/withdrawn.json"},
}
_ALL = set.union(*_WRITE.values())
_READ = {
    "owner": _ALL,
    "reviewer": _ALL,
    "bmb": _WRITE["bmb"] | {"owner/approval.json", "owner/completion.json",
                            "reviewer/withdrawn.json", "reviewer/lease.json"},
}
_LEASES = {"bmb/lease.json", "reviewer/lease.json"}
_LIMITS = {"bmb/" + k: v for k, v in start.DATA.items()}
_STOP = "Enable handoff mail not confirmed. Preserve records and reconcile."
_RPC = dict(retry=None, timeout=2)


def _require(ok):
    if not ok:
        raise ValueError(_STOP)


def dedicated_client(*, project, identity, session):
    """Create one private client per role, with no telemetry-driven storage reads."""
    from google.cloud import storage
    from google.cloud.storage._bucket_metadata_cache import BucketMetadataCache

    endpoint = "https://storage.googleapis.com"
    _require(storage.__version__ == "3.17.1" and identity is not None
             and getattr(session, "credentials", None) is identity and type(project) is str and project)
    client = storage.Client(project=project, credentials=identity, _http=session,
                            client_options={"api_endpoint": endpoint})
    _require(client._connection.API_BASE_URL == endpoint and client._http is session
             and type(client._bucket_metadata_cache) is BucketMetadataCache)
    # This pinned SDK queues background GETs on first access and on object
    # 404s, outside our deadlines and retry policy. The tracing opt-out alone
    # does not cover eviction. Never mutate an existing or shared client.
    client._bucket_metadata_cache = None
    return client


def _check(name, raw):
    _require(type(raw) is bytes and 0 < len(raw) <= _LIMITS.get(name, 4096))
    doc = json.loads(raw.decode("utf-8"), object_pairs_hook=approve.unique)
    _require(type(doc) is dict)
    approve.canonical(doc)  # Refuse nonfinite numbers; deliver the original bytes.


class ReleaseMail:
    """Use one instance per writer throughout. A new writer cannot adopt a lease."""

    def __init__(self, client, role):
        _require(type(role) is str and role in _WRITE)
        _require(getattr(client, "_bucket_metadata_cache", ...) is None)
        self._role = role
        self._client = client
        self._written = {}
        self._seen = {}
        self._failed = False
        self._lock = threading.Lock()
        try:
            self._bucket()
        except Exception:
            raise ValueError(_STOP) from None

    def _bucket(self):
        bucket = self._client.get_bucket(BUCKET, **_RPC)
        _require(bucket.name == BUCKET and bucket.project_number == int(approve.NUMBER)
                 and bucket.versioning_enabled is True
                 and bucket.iam_configuration.public_access_prevention == "enforced"
                 and bucket.iam_configuration.uniform_bucket_level_access_enabled is True)
        return bucket

    def _read(self, bucket, name, *, optional=False, expected=None):
        # get_blob returns None only for NotFound. Use a fresh unversioned blob
        # for the body: an archived generation must never pass a live readback.
        limit = _LIMITS.get(name, 4096)
        raced = None
        for attempt in range(2):
            meta = bucket.get_blob(name, **_RPC)
            if meta is None:
                _require(optional and attempt == 0 and name not in self._seen)
                self._bucket()  # Missing bucket must not look like a missing withdrawal.
                return None
            gen = meta.generation
            _require(type(gen) is int and 0 < gen < 2**63 and meta.name == name
                     and gen != raced and (name in _LEASES or self._seen.get(name, gen) == gen)
                     and type(meta.metageneration) is int and meta.metageneration == 1
                     and (expected is None or gen == expected)
                     and type(meta.size) is int and 0 < meta.size <= limit
                     and meta.content_type == "application/json" and meta.content_encoding is None)
            try:
                raw = bucket.blob(name).download_as_bytes(
                    if_generation_match=gen, if_metageneration_match=1,
                    raw_download=True, start=0, end=limit, **_RPC)
            except Exception as error:
                from google.api_core.exceptions import PreconditionFailed

                # Only a read racing a rotating heartbeat may sample once more.
                _require(isinstance(error, PreconditionFailed) and name in _LEASES
                         and expected is None and attempt == 0)
                raced = gen
                continue
            _check(name, raw)
            digest = base64.b64encode(hashlib.md5(raw, usedforsecurity=False).digest()).decode()
            _require(len(raw) == meta.size and meta.md5_hash == digest)
            self._seen[name] = gen
            return raw

    def read(self, name, *, optional=False):
        _require(type(name) is str and name in _READ[self._role] and type(optional) is bool)
        try:
            with self._lock:
                return self._read(self._bucket(), name, optional=optional)
        except Exception:
            raise ValueError(_STOP) from None

    def create(self, name, raw):
        return self._publish(name, raw, lease=False)

    def pulse(self, name, raw):
        return self._publish(name, raw, lease=True)

    def _publish(self, name, raw, *, lease):
        _require(type(name) is str and name in _WRITE[self._role] and (name in _LEASES) == lease)
        with self._lock:
            old = self._written.get(name, 0)
            _require(not self._failed and (lease or not old) and self._seen.get(name, 0) == old)
            try:
                _check(name, raw)
                bucket = self._bucket()
                blob = bucket.blob(name)
                self._failed = True  # Even a lost response consumes this attempt.
                blob.upload_from_string(raw, content_type="application/json", checksum="md5",
                                        if_generation_match=old, **_RPC)
                gen = blob.generation
                _require(type(gen) is int and 0 < gen < 2**63 and gen != old)
                _require(self._read(bucket, name, expected=gen) == raw)
                self._written[name] = gen
                self._failed = False
                return True
            except Exception:
                raise ValueError(_STOP) from None

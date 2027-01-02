"""Fixed Google adapter for the Enable-owned one-time job only.

No user credential handling, identity changes, dataset reads or CLI. The owner
must supply the trusted Cloud Run identity and an exclusive change freeze.
Storage and session calls may not retry writes, including ambiguous timeouts.
"""
import json
import time
from urllib.parse import quote

from . import approve as kit, cloud_observe, invocation, request

_RUN = "https://run.googleapis.com/v2/"
_PROVIDER = kit.POOL + "/providers/attestation"
_IAM = "https://iam.googleapis.com/v1/"
_OBJECTS = "https://storage.googleapis.com/storage/v1/b/" + kit.BUCKET
_METADATA = {_IAM + kit.POOL, _IAM + kit.POOL + "/providers", _OBJECTS, _OBJECTS + "/o"}
_METADATA.update(_OBJECTS + "/o/" + quote(k, safe="")
                 for k in (kit.SEED, kit.OBJECT, kit.SHARDS, kit.WRAPPED))
_FIELDS = {"fields": "name,done,error,response"}
_STOP = "Owner operation unconfirmed. Keep the hold and reconcile."
_TIMEOUT = 5


def _check(value):
    kit.require(value, _STOP)


class Provider:
    """Single-task instance; use only with the prepared, dedicated runtime."""

    def __init__(self, session, client, env):
        _check(getattr(client, "_bucket_metadata_cache", ...) is None
               and session is not None and getattr(client, "_http", None) is session)
        self._http = session
        self._bucket = client.bucket(kit.BUCKET)
        self._env = env
        self._phase = "upload"
        self._packet = self._generation = self._prior = self._op = None

    def _json(self, method, url, params, data=None):
        if method == "GET":
            _check(data is None and type(params) is dict and (
                (url in _METADATA and params.keys() <= {
                    "fields", "showDeleted", "pageSize", "prefix", "maxResults", "softDeleted", "versions"
                } and "fields" in params)
                or (url in {_RUN + invocation.job_path(), _RUN + invocation.execution_path(self._env)}
                    and not params)
                or (self._op is not None and url == self._op and params == _FIELDS)))
        else:
            _check(method == "PATCH" and url == _IAM + _PROVIDER
                   and params == dict(_FIELDS, updateMask="attributeCondition")
                   and data == {"name": _PROVIDER, "attributeCondition": kit.condition(request.DIGEST)})
        with self._http.request(method, url, params=params, json=data, timeout=_TIMEOUT,
                                allow_redirects=False, stream=True) as resp:
            _check(resp.status_code == 200)
            raw = resp.raw.read(65537, decode_content=True)
            _check(0 < len(raw) <= 65536)
            obj = json.loads(raw.decode("utf-8"), object_pairs_hook=kit.unique)
            _check(type(obj) is dict)
            kit.canonical(obj)
            return obj

    def get(self, url, params):
        return self._json("GET", url, params)

    def observe_start(self, policy):
        path = invocation.execution_path(self._env)
        execution = self.get(_RUN + path, {})
        job = self.get(_RUN + invocation.job_path(), {})
        return invocation.observe_start(policy, job, execution, self._env, now=int(time.time()))

    def invocation(self, policy):
        identity, running = self.observe_start(policy)
        _check(running is True)
        return identity

    def _read(self, name, generation, limit):
        _check(kit.generation(generation) and name in (kit.SEED, kit.OBJECT))
        gen = int(generation)
        meta = self._bucket.get_blob(name, if_generation_match=gen, timeout=_TIMEOUT, retry=None)
        _check(meta is not None and meta.generation == gen and meta.name == name
               and type(meta.metageneration) is int and meta.metageneration > 0
               and type(meta.size) is int and 0 < meta.size <= limit and not meta.content_encoding)
        # Download by current name, not a previous generation's archived mediaLink.
        data = self._bucket.blob(name).download_as_bytes(
            raw_download=True, if_generation_match=gen, if_metageneration_match=meta.metageneration,
            checksum="auto", timeout=_TIMEOUT, retry=None)
        _check(type(data) is bytes and len(data) == meta.size)
        return data

    def inspect(self, cfg, raw, review, generation, stage):
        phase, self._phase = self._phase, "stopped"
        _check(stage in ("upload", "condition", "verify") and stage == phase
               and generation == self._generation and kit.canonical(cfg) == raw
               and cfg["source"] == request.SOURCE and cfg["digest"] == request.DIGEST)
        packet = (raw, kit.canonical(review))
        _check(self._packet is None or self._packet == packet)
        # Only the encrypted accounting snapshot is hashed, locally at Enable.
        # Never open a key, shard, model, submission or unencrypted record.
        seed = self._read(kit.SEED, cfg["seed_generation"], 64 * 1024 * 1024)
        _check(kit.sha(seed) == cfg["seed_sha256"])
        if generation is not None:
            _check(self._read(kit.OBJECT, generation, 1024) == raw)
        seen = cloud_observe.observe(self.get, cfg, raw, review, generation, stage,
                                     now=lambda: int(time.time()))["providers"]
        if stage == "upload":
            self._packet, self._prior = packet, kit.canonical(seen)
            self._phase = "create"
        elif stage == "condition":
            _check(self._prior == kit.canonical(seen))
            self._phase = "replace"
        else:
            old = json.loads(self._prior)
            old[0]["attributeCondition"] = kit.condition(request.DIGEST)
            _check(kit.canonical(seen) == kit.canonical(old))
            self._phase = "done"
        return seen

    def create(self, manifest, review, expected, guard):
        phase, self._phase = self._phase, "stopped"
        _check(phase == "create" and self._prior == kit.canonical(expected)
               and self._packet == (manifest, kit.canonical(review)) and type(manifest) is bytes
               and 0 < len(manifest) <= 1024 and kit.sha(manifest) == review["manifest_sha256"])
        target = self._bucket.blob(kit.OBJECT)
        target.metadata = {"v7-generation": review["v7_generation"],
                           "wrapped-generation": review["wrapped_generation"]}
        _check(cloud_observe.current_provider(self.get, expected) is True)
        _check(guard() is True)
        target.upload_from_string(manifest, content_type="application/json",
                                  if_generation_match=0, checksum="md5",
                                  timeout=_TIMEOUT, retry=None)
        gen = str(target.generation)
        _check(kit.generation(gen) and self._read(kit.OBJECT, gen, 1024) == manifest)
        self._generation, self._phase = gen, "condition"
        return gen

    def replace(self, expected, guard):
        """Change one condition, never both digests. No IAM CAS: require the freeze."""
        phase, self._phase = self._phase, "stopped"
        _check(phase == "replace" and self._prior == kit.canonical(expected) and len(expected) == 1
               and expected[0]["attributeCondition"] == kit.condition(kit.OLD))
        _check(cloud_observe.current_provider(self.get, expected) is True)
        body = {"name": _PROVIDER, "attributeCondition": kit.condition(request.DIGEST)}
        _check(guard() is True)
        op = self._json("PATCH", _IAM + _PROVIDER, dict(_FIELDS, updateMask="attributeCondition"), body)
        prefix = _PROVIDER + "/operations/"
        name = op["name"]
        _check(type(name) is str and name.startswith(prefix)
               and kit.matches(name[len(prefix):], r"[A-Za-z0-9][A-Za-z0-9_-]{0,255}"))
        self._op = _IAM + name
        for attempt in range(11):
            _check(guard() is True)
            _check(op["name"] == name and op.keys() <= {"name", "done", "response"})
            if op.get("done") is True:
                response = op["response"]
                _check(type(response) is dict and (
                    response == {"@type": "type.googleapis.com/google.protobuf.Empty"}
                    or (response["@type"] == "type.googleapis.com/google.iam.v1.WorkloadIdentityPoolProvider"
                        and response["name"] == _PROVIDER
                        and response["attributeCondition"] == body["attributeCondition"])))
                self._op, self._phase = None, "verify"
                return True
            _check(op.get("done", False) is False and "response" not in op and attempt < 10)
            time.sleep(2)
            _check(guard() is True)
            op = self.get(self._op, _FIELDS)

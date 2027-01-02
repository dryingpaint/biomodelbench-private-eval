"""Enable-only metadata observations for a single supervised v7 transition.

get(url, params) must supply an authenticated, bounded, strict-JSON GET, failing
on redirects, errors or duplicate keys. No object bodies are read here. The
caller independently verifies the frozen seed and, after creation, the exact
generation-pinned manifest bytes. Metadata is NOT that readback or an approval.
"""
import base64
from copy import deepcopy
import hashlib
from urllib.parse import quote

from deploy.confidential.enable import approve as kit


_POOL = "https://iam.googleapis.com/v1/" + kit.POOL
_BUCKET = "https://storage.googleapis.com/storage/v1/b/" + kit.BUCKET
_OBJECTS = _BUCKET + "/o"
_PROVIDERS = "workloadIdentityPoolProviders"
_BASIC = "bucket,name,generation"
_STOP = "Enable metadata incomplete or changed; keep the hold and reconcile."


def _require(ok):
    kit.require(ok, _STOP)


def _decimal(value):
    if type(value) is int:
        value = str(value)
    _require(kit.generation(value))
    return value


def _get(get, url, **params):
    response = get(url, params)
    _require(type(response) is dict and "error" not in response
             and len(kit.canonical(response)) <= 65536)
    return deepcopy(response)  # The transport cannot later edit our comparison snapshot.


def _providers(get):
    fields = (f"nextPageToken,{_PROVIDERS}(name,state,disabled,actorProviders,"
              "attributeMapping,attributeCondition,oidc)")
    result = _get(get, _POOL + "/providers", fields=fields, showDeleted="true", pageSize=2)
    _require(result.keys() == {_PROVIDERS})  # No continuation, even an empty first page.
    providers = result[_PROVIDERS]
    _require(type(providers) is list and len(providers) == 1 and type(providers[0]) is dict)
    return providers


def current_provider(get, expected_providers):
    """Fresh equality check against the previous verified observation, not a CAS."""
    try:
        expected = kit.canonical(expected_providers)
        _require(kit.canonical(_providers(get)) == expected)
        return True
    except Exception:
        raise kit.Refusal(_STOP) from None


def _versions(get, *, deleted):
    # These are different API views, not interchangeable, even on an empty bucket.
    mode = {"softDeleted": "true"} if deleted else {"versions": "true"}
    page = _get(get, _OBJECTS, prefix="bmb/enable-pool-", maxResults=2,
                fields=f"kind,nextPageToken,prefixes,items({_BASIC})", **mode)
    _require(page.keys() <= {"kind", "items", "prefixes"}
             and page["kind"] == "storage#objects" and page.get("prefixes", []) == [])
    rows = page.get("items", [])
    _require(type(rows) is list and len(rows) <= 1)
    if rows:
        _require(type(rows[0]) is dict)
        return [dict(rows[0], generation=_decimal(rows[0]["generation"]))]
    return []


def _object(get, name):
    _require(name in (kit.OBJECT, kit.SHARDS, kit.SEED, kit.WRAPPED))
    fields = _BASIC
    if name == kit.OBJECT:
        fields += ",metageneration,metadata,timeCreated,size,md5Hash,contentEncoding"
    row = _get(get, _OBJECTS + "/" + quote(name, safe=""), fields=fields)
    # Read the CURRENT generation independently of the earlier version listing.
    _require(row["name"] == name and row["bucket"] == kit.BUCKET)
    return dict(row, generation=_decimal(row["generation"]))


def _carrier(get, raw):
    row = _object(get, kit.OBJECT)
    checksum = base64.b64encode(hashlib.md5(raw, usedforsecurity=False).digest()).decode()
    _require(row.pop("md5Hash") == checksum and _decimal(row.pop("size")) == str(len(raw))
             and "contentEncoding" not in row and "sha256" not in row)
    row["metageneration"] = _decimal(row["metageneration"])
    if kit.matches(row["timeCreated"], r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:"
                                      r"[0-9]{2}(?:\.[0-9]{1,6})?\+00:00"):
        row["timeCreated"] = row["timeCreated"].removesuffix("+00:00") + "Z"
    return dict(row, sha256=kit.sha(raw))


def _identity(get, expected, checked):
    pool = _get(get, _POOL, fields="name,state,disabled")
    providers = _providers(get)
    bucket = _get(get, _BUCKET, fields=(
        "name,projectNumber,versioning(enabled),iamConfiguration("
        "publicAccessPrevention,uniformBucketLevelAccess(enabled))"))
    o = dict(checked_at=checked, project=kit.PROJECT, pool=pool, providers=providers,
             bucket=dict(bucket, projectNumber=_decimal(bucket["projectNumber"])))
    kit.check_identity(o, expected)
    return o


def initial(get):
    """Before even announcing approval: require a readable, unused original route.

    Read only metadata, not the current worker's evolving state. The complete
    review and pinned state readback must wait for retirement.
    """
    try:
        _identity(get, kit.OLD, None)
        _require(not _versions(get, deleted=True) and not _versions(get, deleted=False))
        for name in (kit.SEED, kit.WRAPPED, kit.SHARDS):
            _require(_object(get, name).keys() == {"name", "bucket", "generation"})
        return True
    except Exception:
        raise kit.Refusal(_STOP) from None


def observe(get, cfg, raw, review, generation, stage, *, now):
    """Return checked observations only. Supply a live UTC seconds clock for slow I/O."""
    def clock():
        value = now() if callable(now) else now
        _require(type(value) is int)
        return value

    try:
        checked = clock()
        original = kit.canonical(review)
        _require(review["issued_at"] <= checked < review["expires_at"])
        _require((stage == "upload" and generation is None)
                 or (stage in ("condition", "verify") and kit.generation(generation)))
        _require(type(raw) is bytes and 0 < len(raw) <= 1024 and kit.canonical(cfg) == raw
                 and kit.sha(raw) == review["manifest_sha256"])
        o = _identity(get, cfg["digest"] if stage == "verify" else kit.OLD, checked)
        _require(not _versions(get, deleted=True))
        expected = [] if generation is None else [
            dict(bucket=kit.BUCKET, name=kit.OBJECT, generation=generation)]
        _require(_versions(get, deleted=False) == expected)
        o["ledger_versions"] = []
        o["versions"] = [] if generation is None else [_carrier(get, raw)]
        o["shards"] = _object(get, kit.SHARDS)
        o["wrapped"] = _object(get, kit.WRAPPED)
        state = _object(get, kit.SEED)
        _require("sha256" not in state)
        o["state"] = dict(state, sha256=cfg["seed_sha256"])
        current = clock()
        _require(kit.canonical(review) == original and kit.canonical(cfg) == raw)
        kit.check_observations(o, review, cfg, stage, generation, current)
        _require(len(kit.canonical(o)) <= 16384)
        return o
    except Exception:
        raise kit.Refusal(_STOP) from None

"""Reduce one authenticated Compute v1 zonal insert Operation. No I/O or retries.

The transport must enforce successful HTTP, strict JSON and the exact endpoint.
It supplies a previously reviewed spec and the original journaled requestId.
Both insert and get return clientOperationId when requestId was supplied:
https://docs.cloud.google.com/compute/docs/reference/rest/v1/instances/insert
https://docs.cloud.google.com/compute/docs/reference/rest/v1/zoneOperations/get
"""

import re

from bmb_eval import enable_shared as e, sealed_launcher as vm
from tools.enable_place_once import ZONES, _operation, _require

_CORE = ("id", "name", "selfLink", "zone", "operationType", "targetLink", "status")
_REQUIRED = (*_CORE, "kind", "clientOperationId")
# Do not project away error signals, warnings or contradictory scope on either read.
# Include, but never accept, metadata specific to other operation types.
FIELDS = ",".join((
    *_REQUIRED, "targetId", "endTime", "error", "httpErrorStatusCode", "httpErrorMessage",
    "warnings", "region", "operationGroupId", "instancesBulkInsertOperationMetadata",
    "setCommonInstanceMetadataOperationMetadata", "getVersionOperationMetadata",
    "getHealthOperationMetadata",
))
_TIMES = {"creationTimestamp", "insertTime", "startTime", "endTime"}
_TEXT = {"user", "description", "statusMessage"}
_ALLOWED = set(_REQUIRED) | {"targetId", "warnings", "progress"} | _TIMES | _TEXT
_API = "https://compute.googleapis.com/compute/v1"
_ALIAS = "https://www.googleapis.com/compute/v1"
_UUID4 = r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"


def operation(raw, spec, request_id):
    """Normalize a parsed insert or zoneOperations.get response for _operation.

    Request IDs are mandatory here and restricted to our canonical UUIDv4s.
    Prior-receipt continuity, full plan review and VM readiness remain separate.
    """
    _require(type(spec) is dict and spec.keys() == {"project", "zone", "lane", "body"}
             and type(spec["project"]) is str and spec["project"] == e.PROJECT == "biomodelbench"
             and vm.API == _API
             and type(spec["zone"]) is str and spec["zone"] in ZONES
             and type(spec["lane"]) is int and 0 <= spec["lane"] < 5
             and type(spec["body"]) is dict)
    name = spec["body"].get("name")
    _require(type(name) is str and re.fullmatch(r"bmb-enable-v7-[a-f0-9]{32}-[0-4]", name)
             and name.split("-")[-2] != "0" * 32 and name.endswith(f"-{spec['lane']}"))

    _require(type(request_id) is str and re.fullmatch(_UUID4, request_id))
    _require(type(raw) is dict and raw.keys() <= _ALLOWED
             and all(type(raw.get(k)) is str for k in _REQUIRED)
             and raw["kind"] == "compute#operation" and raw["clientOperationId"] == request_id)
    # Accept incidental fields on a full response, but never propagate the
    # caller, infer completion from progress, or silently discard a warning.
    _require(all(type(raw[k]) is str for k in raw.keys() & (_TEXT | _TIMES | {"targetId"}))
             and raw.get("warnings", []) == []
             and ("endTime" not in raw or raw["status"] == "DONE"))
    if "progress" in raw:
        _require(type(raw["progress"]) is int and 0 <= raw["progress"] <= 100)

    result = {key: raw[key] for key in _CORE}
    if "targetId" in raw:
        result["targetId"] = raw["targetId"]
    # Rebuild from trusted components. Do not parse, follow or rewrite a URL
    # supplied by a caller. The operation name is also validated by _operation.
    zone = f"/projects/{e.PROJECT}/zones/{spec['zone']}"
    for key, path in (("zone", zone), ("selfLink", zone + "/operations/" + raw["name"]),
                      ("targetLink", zone + "/instances/" + name)):
        _require(raw[key] in (_API + path, _ALIAS + path))
        result[key] = _API + path
    return _operation(result, spec)

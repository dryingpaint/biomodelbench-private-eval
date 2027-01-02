"""Read the project-wide Enable footprint, never an authorization to place.

get(path, params) must enforce the fixed BMB Compute v1 project, successful
authenticated GET, a shared deadline, bounded replies and strict JSON (no
duplicates). The two paginated views are NOT an atomic snapshot. Independently
fence changes and reconcile the placement journal: pending operations have no
VM labels and a new name may be invisible until its instance becomes visible.

https://docs.cloud.google.com/compute/docs/reference/rest/v1/instances/aggregatedList
https://docs.cloud.google.com/compute/docs/reference/rest/v1/globalOperations/aggregatedList
"""
import re

from bmb_eval import enable_shared as e, sealed_launcher as vm


_MAX_PAGES = 32
_PILOT = "bmb-pilot-node"
_LEGACY = vm.instance_name(e.NODE)
_BASES = tuple(f"https://{host}.googleapis.com/compute/v1/projects/biomodelbench/"
               for host in ("compute", "www"))
_REGION = r"[a-z][a-z0-9]*(?:-[a-z0-9]+)*[0-9]"
# Global views include AI zones such as us-south1-ai1b. Include those
# even when empty. This does not enlarge the US-only insert allowlist.
_SCOPE = rf"global|regions/{_REGION}|zones/{_REGION}-(?:ai[1-9][0-9]*)?[a-z]"
_NAME = r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?"
_EMPTY = {"code": "NO_RESULTS_ON_PAGE"}
_POWER = {"PENDING", "PROVISIONING", "STAGING", "RUNNING", "PENDING_STOP",
          "STOPPING", "SUSPENDING", "SUSPENDED", "REPAIRING", "TERMINATED"}
_COMMON = "kind,nextPageToken,unreachables,warning/code,items/*(warning/code,"
FIELDS = {
    "instances": _COMMON + "instances(id,name,status,zone,labels/bmb-pilot-node))",
    "operations": _COMMON + "operations(id,name,status,zone,region,targetLink,targetId,"
                            "operationType,error/errors/code,httpErrorStatusCode,warnings/code))",
}


def _require(ok):
    if not ok:
        raise ValueError


def _rows(get, resource):
    params = dict(fields=FIELDS[resource], maxResults="500", includeAllScopes="true",
                  returnPartialSuccess="false")
    if resource == "operations":
        params["filter"] = "status != DONE"
    tokens, ids, names = set(), set(), set()
    for _ in range(_MAX_PAGES):
        page = get("/aggregated/" + resource, dict(params))
        _require(type(page) is dict
                 and page.keys() <= {"kind", "nextPageToken", "items", "warning", "unreachables"}
                 and page["kind"] == f"compute#{resource[:-1]}AggregatedList"
                 and page.get("unreachables", []) == [])
        scopes = page.get("items", {})
        _require(type(scopes) is dict and len(scopes) <= 2048
                 and (scopes or page.get("warning") == _EMPTY))
        count = 0
        for scope, group in scopes.items():
            _require(type(scope) is str and len(scope) <= 71 and re.fullmatch(_SCOPE, scope)
                     and type(group) is dict and group.keys() <= {resource, "warning"})
            rows = group.get(resource, [])
            _require(type(rows) is list)
            if not rows:
                _require(group.get("warning") == _EMPTY)
                continue
            _require("warning" not in group and "warning" not in page)
            count += len(rows)
            _require(count <= 500)
            for row in rows:
                _require(type(row) is dict and vm._enable_id(row["id"])
                         and type(row["name"]) is str and type(row["status"]) is str)
                key = scope, row["name"]
                _require(key not in names and row["id"] not in ids)
                names.add(key)
                ids.add(row["id"])
                for field in ("zone", "region"):
                    if scope.startswith(field + "s/"):
                        _require(row[field] in (base + scope for base in _BASES))
                    else:
                        _require(field not in row)
                yield scope, row
        _require("warning" not in page or (count == 0 and page["warning"] == _EMPTY))
        if "nextPageToken" not in page:
            return
        token = page["nextPageToken"]
        _require(type(token) is str and re.fullmatch(r"[!-~]{1,2048}", token)
                 and token not in tokens)
        tokens.add(token)
        params["pageToken"] = token
    raise ValueError  # Never return a prefix if a continuation is still outstanding.


def _named(name):
    return name.startswith("bmb-enable-") or name == _LEGACY


def _target(scope, op):
    _require(op.keys() <= {"name", "id", "status", "zone", "region", "targetLink", "targetId",
                           "operationType", "warnings"}
             and op.get("warnings", []) == []
             and op["status"] in ("PENDING", "RUNNING", "DONE")
             and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", op["name"])
             and type(op["operationType"]) is str
             and re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,127}", op["operationType"])
             and ("targetId" not in op or vm._enable_id(op["targetId"])))
    if op["status"] == "DONE":
        return None
    link = op["targetLink"]
    _require(type(link) is str and len(link) <= 512 and link.startswith(_BASES))
    base, = (b for b in _BASES if link.startswith(b))
    # Do not follow a response URL, accept a suffix match or silently drop
    # unresolvable multi-instance requests.
    path = link[len(base):]
    _require(path.startswith(scope + "/") and "bulkinsert" not in op["operationType"].lower())
    collection, name = path[len(scope)+1:].split("/")
    _require(re.fullmatch(r"[A-Za-z][A-Za-z0-9]{0,62}", collection)
             and re.fullmatch(_NAME, name))
    if collection == "instances":
        _require(scope.startswith("zones/"))
        return scope[6:], name
    _require(collection.lower() != "instances" and
             "instances" not in op["operationType"].lower().split("."))
    return None


def _scan(get, identities):
    _require(type(identities) is bool and e.PROJECT == "biomodelbench")
    instances, pending, visible, by_id = {}, {}, {}, {}
    for scope, row in _rows(get, "instances"):
        labels = row.get("labels", {})
        _require(scope.startswith("zones/") and re.fullmatch(_NAME, row["name"])
                 and row.keys() <= {"id", "name", "status", "zone", "labels"}
                 and row["status"] in _POWER and type(labels) is dict
                 and labels.keys() <= {_PILOT}
                 and (_PILOT not in labels or (type(labels[_PILOT]) is str and
                                               re.fullmatch("[a-z0-9_-]{1,63}", labels[_PILOT]))))
        key = scope[6:], row["name"]
        visible[key] = row["id"]
        by_id[row["id"]] = key
        if _named(row["name"]) or labels.get(_PILOT) == e.NODE:
            instances[key] = {"id": row["id"], "status": row["status"]}
    for scope, op in _rows(get, "operations"):
        key = _target(scope, op)
        if key is None:
            continue
        if "targetId" in op:
            target = op["targetId"]
            _require(visible.get(key, target) == target and by_id.get(target, key) == key)
            by_id[target] = key
        if _named(key[1]) or key in instances:
            _require(key not in pending)
            pending[key] = ((op["name"], op["id"], op.get("targetId"), op["operationType"],
                             op["status"]) if identities else op["name"])
        else:
            # An unseen VM might carry (or have carried) the pilot label
            # despite an unfamiliar name. Never infer absence from a pending delete.
            _require(key in visible)
    return instances, pending


def scan(get, *, identities=False):
    """Return (instances, pending), each keyed by (zone, name).

    Instances expose only id and status. Pending values are operation names,
    or (name, id, targetId or None, operationType, status) for identity checks.
    """
    try:
        return _scan(get, identities)
    except Exception:
        pass  # Transport/decoder exceptions may include private response text.
    raise ValueError("Enable inventory incomplete or inconsistent; keep the hold.")

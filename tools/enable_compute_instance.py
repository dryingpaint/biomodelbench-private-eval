"""Reduce an authenticated Compute v1 instances.get result to one wave row.

Pure comparison only. The caller binds the reviewed INSERT body and its operation
independently and parses JSON with duplicate-key rejection. An attachment is not
disk lineage: the disk class and image family below bind the INSERT only. GET
cannot establish the disk origin, insertion deadline, effective firewall or
running code. Even RUNNING requires independent image, TDX and intake proofs.

https://docs.cloud.google.com/compute/docs/reference/rest/v1/instances/get
https://docs.cloud.google.com/confidential-computing/confidential-vm/docs/supported-configurations
"""
from bmb_eval import enable_lanes as lanes, enable_once, enable_pool_config as pool
from bmb_eval import enable_shared as e, sealed_launcher as vm
from tools.enable_place_once import ZONES, _require
from tools.enable_place_wave import _POWER


# The fields parameter for a single instance, not an instances.list envelope.
# Omit primary IPs, fingerprints, disk keys, licenses and runtime logs.
FIELDS = (
    "kind,id,name,selfLink,zone,status,machineType,labels,metadata(items(key,value)),"
    "confidentialInstanceConfig(confidentialInstanceType,enableConfidentialCompute),"
    "shieldedInstanceConfig(enableSecureBoot,enableVtpm,enableIntegrityMonitoring),"
    "serviceAccounts(email,scopes),canIpForward,tags(items),deletionProtection,"
    "disks(kind,index,type,mode,boot,autoDelete,diskSizeGb,interface,source),"
    "networkInterfaces(network,subnetwork,stackType,ipv6AccessType,networkAttachment,"
    "accessConfigs(type),ipv6AccessConfigs(type),aliasIpRanges,aliasIpv6Ranges),"
    "scheduling(provisioningModel,onHostMaintenance,automaticRestart,preemptible,"
    "instanceTerminationAction,maxRunDuration(seconds,nanos),terminationTime)"
)
_BASES = ("https://compute.googleapis.com/compute/v1", "https://www.googleapis.com/compute/v1")


def _resource(url, path):
    # Compare complete strings, never follow links or match a path suffix.
    return any(url == f"{base}/{path}" for base in _BASES)


def _metadata(obj):
    items = obj["metadata"]["items"]
    _require(type(items) is list)
    result = {}
    for item in items:
        _require(type(item) is dict and item.keys() == {"key", "value"})
        key, value = item["key"], item["value"]
        _require(type(key) is str and key not in result and type(value) is str)
        result[key] = value
    return result


def _boot_disk(raw, body, zone):
    # Intel TDX on this A3 requires NVMe; no additional scratch attachments.
    init = dict(diskType=f"zones/{zone}/diskTypes/pd-balanced", diskSizeGb="300",
                sourceImage="projects/confidential-space-images/global/images/family/confidential-space")
    requested = body["disks"]
    _require(requested == [dict(boot=True, autoDelete=True, initializeParams=init)]
             and requested[0]["boot"] is True and requested[0]["autoDelete"] is True)
    disks = raw["disks"]
    _require(type(disks) is list and len(disks) == 1)
    disk = disks[0]
    _require(disk["kind"] == "compute#attachedDisk" and "initializeParams" not in disk
             and type(disk["index"]) is int and disk["index"] == 0
             and disk["type"] == "PERSISTENT" and disk["mode"] == "READ_WRITE"
             and disk["boot"] is True and disk["autoDelete"] is True
             and disk["diskSizeGb"] == init["diskSizeGb"] and disk["interface"] == "NVME")
    # No diskName is requested: Compute defaults to the instance name. This
    # identifies the attachment path, not whether an existing disk was reused.
    path = f"projects/{e.PROJECT}/zones/{zone}/disks/{body['name']}"
    _require(disk["source"] == path or _resource(disk["source"], path))


def _network(raw, body, zone):
    expected = vm.network_interface(e.PROJECT, zone, enable_once.NETWORK)
    _require(body["networkInterfaces"] == [expected])
    interfaces = raw["networkInterfaces"]
    _require(type(interfaces) is list and len(interfaces) == 1)
    nic = interfaces[0]
    for key, path in expected.items():
        _require(nic[key] == path or _resource(nic[key], path))
    _require(nic.get("stackType", "IPV4_ONLY") == "IPV4_ONLY" and not (
        {"ipv6AccessType", "networkAttachment", "ipv6Address"} & nic.keys()))
    for key in ("accessConfigs", "ipv6AccessConfigs", "aliasIpRanges", "aliasIpv6Ranges"):
        _require(nic.get(key, []) == [])
    _require(raw.get("canIpForward", False) is False and raw.get("tags", {}).get("items", []) == [])


def _schedule(actual, expected):
    for key, value in (("provisioningModel", "FLEX_START"), ("onHostMaintenance", "TERMINATE"),
                       ("instanceTerminationAction", "DELETE")):
        _require(actual[key] == expected[key] == value)
    _require(actual["automaticRestart"] is expected["automaticRestart"] is False
             and actual.get("preemptible", False) is False and "terminationTime" not in actual)
    duration = actual["maxRunDuration"]
    _require(duration["seconds"] == expected["maxRunDuration"]["seconds"] == str(vm.MAX_RUN_S))
    nanos = duration.get("nanos", 0)
    _require(type(nanos) is int and nanos == 0)


def _identity(spec, raw):
    _require(type(spec) is dict and spec.keys() == {"project", "zone", "lane", "body"})
    zone, lane, body = spec["zone"], spec["lane"], spec["body"]
    _require(spec["project"] == e.PROJECT == "biomodelbench" and zone in ZONES
             and type(lane) is int and 0 <= lane < 5)
    meta = _metadata(body)
    _require(_metadata(raw) == meta and meta["tee-env-BMB_ENABLE_LANE"] == str(lane)
             and meta["tee-env-BMB_NODE_ID"] == e.NODE)
    plan = meta["tee-env-BMB_ENABLE_POOL"]
    cfg = lanes._loads(plan)
    _require(pool.canonical(cfg) == plan and cfg["slots"] == 5 and "parent_sha256" not in cfg
             and cfg["generation"] == meta["tee-env-BMB_SCORER_GENERATION"]
             and "0"*32 not in [cfg["generation"], *cfg["boots"]]
             and cfg["generation"] not in cfg["boots"])
    image = e.RELEASE["image"].rsplit("@", 1)[0] + "@" + cfg["digest"]
    _require(meta["tee-image-reference"] == image)
    name = f"bmb-enable-v7-{cfg['generation']}-{lane}"
    area = f"projects/{e.PROJECT}/zones/{zone}"
    _require(raw["name"] == body["name"] == name and _resource(raw["zone"], area)
             and _resource(raw["selfLink"], f"{area}/instances/{name}"))
    return name, zone


def _verified(raw, spec, target_id):
    _require(type(raw) is dict and raw["kind"] == "compute#instance"
             and not ({"error", "httpErrorStatusCode", "httpErrorMessage"} & raw.keys())
             and raw.get("project", e.PROJECT) == e.PROJECT)
    _require(vm._enable_id(target_id) and raw["id"] == target_id and raw["status"] in _POWER)
    name, zone = _identity(spec, raw)
    body = spec["body"]
    machine = f"zones/{zone}/machineTypes/a3-highgpu-1g"
    _require(body["machineType"] == machine)
    _require(raw["machineType"] == machine
             or _resource(raw["machineType"], f"projects/{e.PROJECT}/{machine}"))
    labels = {"bmb-role": "sealed-node", "bmb-pilot-node": e.NODE}
    _require(raw["labels"] == body["labels"] == labels)
    _require(raw.get("deletionProtection", False) is False)
    account = dict(email=e.RELEASE["workload_sa"],
                   scopes=["https://www.googleapis.com/auth/cloud-platform"])
    _require(raw["serviceAccounts"] == body["serviceAccounts"] == [account])
    conf = raw["confidentialInstanceConfig"]
    _require(body["confidentialInstanceConfig"] == {"confidentialInstanceType": "TDX"})
    _require(conf["confidentialInstanceType"] == "TDX"
             and conf.get("enableConfidentialCompute", True) is True)
    shield = raw["shieldedInstanceConfig"]
    _require(body["shieldedInstanceConfig"]["enableSecureBoot"] is True)
    _require(shield["enableSecureBoot"] is True and shield.get("enableVtpm", True) is True
             and shield.get("enableIntegrityMonitoring", True) is True)
    _boot_disk(raw, body, zone)
    _network(raw, body, zone)
    _schedule(raw["scheduling"], body["scheduling"])
    return dict(name=name, id=target_id, status=raw["status"], zone=zone)


def instance(raw, spec, target_id):
    """Require an identified VM and all selected bindings, even during Flex-start."""
    try:
        return _verified(raw, spec, target_id)
    except (KeyError, TypeError, ValueError, AttributeError, RecursionError):
        # Never forward metadata, malformed JSON or identifiers in diagnostics.
        pass
    raise ValueError("Enable instance unconfirmed. Keep assignments held; reconcile.")

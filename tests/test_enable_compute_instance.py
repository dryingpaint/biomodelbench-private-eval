"""Generated placement plans and v1 resource projections only. No SDK or cloud."""
from copy import deepcopy
import json
from pathlib import Path

import pytest

from bmb_eval import enable_lanes as lanes, enable_placement, enable_shared as e
from bmb_eval import sealed_launcher as vm

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from tools import enable_compute_instance as check, enable_place_once as place
    from tools import enable_place_wave as wave


TARGET = "18446744073709551615"
LEGACY = "https://www.googleapis.com/compute/v1"


@pytest.fixture
def plan(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("Unexpected provider access")

    for name in ("_token", "_call", "_project", "_wait", "launch"):
        monkeypatch.setattr(vm, name, forbidden)
    for key in ("BMB_ENABLE_IDLE_EXIT_S", "BMB_STREAM_IDLE_EXIT_S"):
        monkeypatch.delenv(key, raising=False)
    config = dict(generation="a"*32, slots=5, boots=[f"{n+1:032x}" for n in range(5)],
                  digest=place.IMAGE, source=place.SOURCE, seed_generation="42", seed_sha256="b"*64)
    return enable_placement._specifications(config, (*place.ZONES, *place.ZONES[:2]))


def response(spec, status="RUNNING", *, base=LEGACY, target=TARGET):
    body = deepcopy(spec["body"])
    area = f"{base}/projects/{e.PROJECT}/zones/{spec['zone']}"
    # No assertion of insert-only fields or disk lineage via this projection.
    del body["params"]
    body["disks"] = [dict(kind="compute#attachedDisk", index=0, type="PERSISTENT",
                          mode="READ_WRITE", boot=True, autoDelete=True, diskSizeGb="300",
                          interface="NVME", source=f"{area}/disks/{body['name']}")]
    body.update(kind="compute#instance", id=target, status=status, zone=area,
                selfLink=f"{area}/instances/{body['name']}",
                machineType=f"{base}/projects/{e.PROJECT}/" + body["machineType"])
    interface = body["networkInterfaces"][0]
    for key in ("network", "subnetwork"):
        interface[key] = f"{base}/" + interface[key]
    return body


@pytest.mark.parametrize("base", [LEGACY, vm.API])
@pytest.mark.parametrize("status", ["PENDING", "PROVISIONING", "STAGING", "RUNNING"])
@pytest.mark.parametrize("defaults", [False, True])
def test_projected_instance_round_trip_without_mutation(plan, base, status, defaults):
    for spec in plan:
        raw = response(spec, status, base=base)
        if defaults:
            raw.update(canIpForward=False, deletionProtection=False, tags={"fingerprint": "opaque"})
            raw["disks"][0].update(deviceName="persistent-disk-0")
            raw["networkInterfaces"][0].update(
                stackType="IPV4_ONLY", name="nic0", accessConfigs=[], ipv6AccessConfigs=[],
                nicType="GVNIC")
            raw["scheduling"].update(preemptible=False, localSsdRecoveryTimeout={"seconds": "3600"})
            raw["scheduling"]["maxRunDuration"]["nanos"] = 0
            raw["shieldedInstanceConfig"].update(enableVtpm=True, enableIntegrityMonitoring=True)
            raw["confidentialInstanceConfig"]["enableConfidentialCompute"] = True
            raw["metadata"].update(fingerprint="synthetic", kind="compute#metadata")
            raw["metadata"]["items"].reverse()
        original = deepcopy((spec, raw))
        assert check.instance(raw, spec, TARGET) == dict(
            name=spec["body"]["name"], id=TARGET, status=status, zone=spec["zone"])
        assert (spec, raw) == original


def test_reduced_rows_work_in_real_prefix(plan):
    accepted, prior, seen = [], [], []
    for i, spec in enumerate(plan):
        area = f"{vm.API}/projects/{e.PROJECT}/zones/{spec['zone']}"
        name = f"insert-{i}"
        op = dict(id=str(10+i), name=name, targetId=str(90+i), status="RUNNING",
                  selfLink=f"{area}/operations/{name}", zone=area, operationType="insert",
                  targetLink=f"{area}/instances/{spec['body']['name']}")
        raw = response(spec, "PENDING", target=op["targetId"])
        reduced = check.instance(raw, spec, op["targetId"])
        accepted.append(dict(operation=op, body_sha256=lanes.digest(spec["body"]),
                             instance=reduced))
        prior.append(dict(op))
        seen.append(None)
    snapshot = dict(project=e.PROJECT, anchor=e.NODE, complete=True, zones=list(place.ZONES),
                    accepted=accepted)
    assert wave._prefix(snapshot, plan, prior, seen) == lanes.digest(snapshot)
    assert seen == ["PENDING"]*5
    for spec, item in zip(plan, accepted, strict=True):
        item["operation"]["status"] = "DONE"
        target = item["operation"]["targetId"]
        item["instance"] = check.instance(response(spec, target=target), spec, target)
    assert wave._prefix(snapshot, plan, prior, seen) == lanes.digest(snapshot)
    assert seen == ["RUNNING"]*5


@pytest.mark.parametrize("key", [
    "kind", "id", "name", "status", "selfLink", "zone", "machineType", "labels", "metadata",
    "networkInterfaces", "serviceAccounts", "scheduling", "confidentialInstanceConfig",
    "shieldedInstanceConfig", "disks",
])
def test_partial_instance_cannot_stand_in_for_identified_pending(plan, key):
    raw = response(plan[0], "PENDING")
    del raw[key]
    with pytest.raises(ValueError, match="reconcile"):
        check.instance(raw, plan[0], TARGET)


@pytest.mark.parametrize("target", [None, 0, True, 123, "0", "01", "１２", str(2**64)])
def test_target_must_be_exact_positive_uint64_text(plan, target):
    with pytest.raises(ValueError):
        check.instance(response(plan[0], target=target), plan[0], target)


@pytest.mark.parametrize("key", [
    "kind", "index", "type", "mode", "boot", "autoDelete", "diskSizeGb", "interface", "source",
])
def test_incomplete_disk_is_not_identified_even_while_pending(plan, key):
    spec = plan[0]
    raw = response(spec, "PENDING")
    del raw["disks"][0][key]
    with pytest.raises(ValueError, match="reconcile"):
        check.instance(raw, spec, TARGET)


@pytest.mark.parametrize("change", [
    dict(kind="compute#disk"), dict(index=1), dict(index=False), dict(index=0.0),
    dict(type="SCRATCH"), dict(mode="READ_ONLY"), dict(boot=False), dict(boot=1),
    dict(autoDelete=False), dict(autoDelete=1), dict(diskSizeGb=300), dict(diskSizeGb="301"),
    dict(diskSizeGb="0300"), dict(interface="SCSI"), dict(initializeParams={}),
])
def test_only_the_declared_persistent_nvme_boot_attachment_is_accepted(plan, change):
    spec = plan[0]
    raw = response(spec)
    raw["disks"][0].update(change)
    with pytest.raises(ValueError, match="reconcile"):
        check.instance(raw, spec, TARGET)


def test_one_boot_disk_no_scratch_or_data_disks_and_no_substitute_sources(plan):
    spec = plan[0]
    raw = response(spec)
    disk, = raw["disks"]
    for disks in (None, [], [None], disk, [disk, disk], [disk, dict(disk, boot=False, index=1)],
                  [disk, dict(type="SCRATCH", boot=False), dict(type="SCRATCH", boot=False)]):
        with pytest.raises(ValueError):
            check.instance(dict(raw, disks=disks), spec, TARGET)
    source = disk["source"]
    relative = source.removeprefix(LEGACY+"/")
    assert check.instance(dict(raw, disks=[dict(disk, source=relative)]), spec, TARGET)["id"] == TARGET
    for path in (None, "", source+"?extra", source+"-another", relative+"-another",
                 source.replace(e.PROJECT, "other"), source.replace(spec["zone"], "other"),
                 source.replace("/disks/", "/images/"), source.replace("www.", "other."),
                 response(plan[1])["disks"][0]["source"]):
        with pytest.raises(ValueError):
            check.instance(dict(raw, disks=[dict(disk, source=path)]), spec, TARGET)


@pytest.mark.parametrize("path, value", [
    ("diskType", "zones/other/diskTypes/pd-balanced"), ("diskType", "zones/us-central1-a/diskTypes/pd-ssd"),
    ("sourceImage", "other"), ("diskSizeGb", "301"), ("diskName", "other"),
])
def test_attachment_cannot_justify_unreviewed_creation_parameters(plan, path, value):
    spec = plan[0]
    raw = response(spec)
    spec["body"]["disks"][0]["initializeParams"][path] = value
    with pytest.raises(ValueError):
        check.instance(raw, spec, TARGET)


@pytest.mark.parametrize("edit", [
    lambda r: r.update(error={}),
    lambda r: r.update(httpErrorStatusCode=500),
    lambda r: r.update(project="other"),
    lambda r: r.update(kind="compute#operation"),
    lambda r: r.update(status="TERMINATED"),
    lambda r: r.update(status="REPAIRING"),
    lambda r: r.update(name=r["name"]+"-other"),
    lambda r: r.update(id="99"),
    lambda r: r.update(selfLink=r["selfLink"].replace(e.PROJECT, "other")),
    lambda r: r.update(selfLink=r["selfLink"].replace("www.", "elsewhere.")),
    lambda r: r.update(selfLink=r["selfLink"]+"?extra"),
    lambda r: r.update(zone=r["zone"].replace("us-central1-a", "us-east5-a")),
    lambda r: r.update(zone=r["zone"].replace(e.PROJECT, "other")),
    lambda r: r.update(machineType=r["machineType"].replace(e.PROJECT, "other")),
    lambda r: r.update(machineType=r["machineType"].replace("-1g", "-8g")),
    lambda r: r.update(deletionProtection=True),
    lambda r: r.update(tags={"items": ["extra"]}),
    lambda r: r.update(canIpForward=0),
    lambda r: r["labels"].update(extra="label"),
    lambda r: r["labels"].pop("bmb-pilot-node"),
    lambda r: r["metadata"]["items"].pop(),
    lambda r: r["metadata"]["items"].append(r["metadata"]["items"][0]),
    lambda r: r["metadata"]["items"].append(dict(key="extra", value="synthetic")),
    lambda r: r["metadata"]["items"][0].update(extra=True),
    lambda r: r["confidentialInstanceConfig"].update(confidentialInstanceType="SEV"),
    lambda r: r["confidentialInstanceConfig"].update(enableConfidentialCompute=False),
    lambda r: r["shieldedInstanceConfig"].update(enableSecureBoot=1),
    lambda r: r["shieldedInstanceConfig"].update(enableIntegrityMonitoring=False),
    lambda r: r["shieldedInstanceConfig"].update(enableVtpm=False),
    lambda r: r["networkInterfaces"].append(r["networkInterfaces"][0]),
    lambda r: r["networkInterfaces"][0].update(network="global/networks/default"),
    lambda r: r["networkInterfaces"][0].update(subnetwork="wrong"),
    lambda r: r["networkInterfaces"][0].update(accessConfigs=[{}]),
    lambda r: r["networkInterfaces"][0].update(ipv6AccessConfigs=[{}]),
    lambda r: r["networkInterfaces"][0].update(stackType="IPV4_IPV6"),
    lambda r: r["networkInterfaces"][0].update(ipv6AccessType="EXTERNAL"),
    lambda r: r["networkInterfaces"][0].update(ipv6Address="::1"),
    lambda r: r["networkInterfaces"][0].update(aliasIpRanges=[{}]),
    lambda r: r["networkInterfaces"][0].update(aliasIpv6Ranges=[{}]),
    lambda r: r["networkInterfaces"][0].update(networkAttachment="extra"),
    lambda r: r["serviceAccounts"].append(r["serviceAccounts"][0]),
    lambda r: r["serviceAccounts"][0].update(email="other"),
    lambda r: r["serviceAccounts"][0]["scopes"].append("other"),
    lambda r: r["scheduling"].update(automaticRestart=0),
    lambda r: r["scheduling"].pop("automaticRestart"),
    lambda r: r["scheduling"].update(onHostMaintenance="MIGRATE"),
    lambda r: r["scheduling"].update(provisioningModel="SPOT"),
    lambda r: r["scheduling"].update(instanceTerminationAction="STOP"),
    lambda r: r["scheduling"].update(terminationTime="2027-01-01T00:00:00Z"),
    lambda r: r["scheduling"].update(preemptible=True),
    lambda r: r["scheduling"]["maxRunDuration"].update(seconds="259201"),
    lambda r: r["scheduling"]["maxRunDuration"].update(nanos=1),
    lambda r: r["scheduling"]["maxRunDuration"].update(nanos=False),
])
def test_drift_is_never_normalized_away(plan, edit):
    raw = response(plan[0])
    edit(raw)
    with pytest.raises(ValueError, match="reconcile"):
        check.instance(raw, plan[0], TARGET)


def test_all_declared_metadata_values_are_bound_and_not_printed(plan):
    raw = response(plan[0])
    for item in raw["metadata"]["items"]:
        original = item["value"]
        item["value"] = "synthetic-mutated-value"
        with pytest.raises(ValueError) as failure:
            check.instance(raw, plan[0], TARGET)
        assert item["value"] not in str(failure.value) and failure.value.__context__ is None
        item["value"] = original


@pytest.mark.parametrize("change", [
    dict(project="other"), dict(zone="unknown"), dict(lane=1), dict(lane=False),
])
def test_other_placement_does_not_match(plan, change):
    with pytest.raises(ValueError):
        check.instance(response(plan[0]), dict(plan[0], **change), TARGET)


@pytest.mark.parametrize("change", [
    lambda p: p.update(generation="c"*32),
    lambda p: p.update(boots=["1"*32]*5),
    lambda p: p["boots"].__setitem__(0, "0"*32),
    lambda p: p["boots"].__setitem__(0, p["generation"]),
    lambda p: p.update(parent_sha256="a"*64),
    lambda p: p.update(digest="sha256:"+"e"*64),
])
def test_both_copies_must_still_describe_the_initial_five_lane_plan(plan, change):
    spec = plan[0]
    item = next(i for i in spec["body"]["metadata"]["items"]
                if i["key"] == "tee-env-BMB_ENABLE_POOL")
    cfg = json.loads(item["value"])
    change(cfg)
    item["value"] = json.dumps(cfg, sort_keys=True, separators=(",", ":"))
    with pytest.raises(ValueError):
        check.instance(response(spec), spec, TARGET)


def test_instance_urls_are_scoped_even_with_relative_machine_and_network_fields(plan):
    spec = plan[0]
    raw = response(spec)
    for key in ("machineType", "networkInterfaces"):
        raw[key] = deepcopy(spec["body"][key])
    assert check.instance(raw, spec, TARGET)["zone"] == spec["zone"]
    raw["selfLink"] = raw["selfLink"].replace(e.PROJECT, "unrelated")
    with pytest.raises(ValueError):
        check.instance(raw, spec, TARGET)


def test_projection_does_not_require_or_advertise_unobserved_fields():
    for field in ("selfLink", "zone", "status", "enableSecureBoot", "confidentialInstanceType",
                  "disks(kind,index,type,mode,boot,autoDelete,diskSizeGb,interface,source)",
                  "aliasIpRanges,aliasIpv6Ranges",
                  "maxRunDuration(seconds,nanos)", "serviceAccounts(email,scopes)",
                  "metadata(items(key,value))", "accessConfigs(type)", "ipv6AccessConfigs(type)"):
        assert field in check.FIELDS
    for field in ("networkIP", "natIP", "params", "fingerprint", "resourceStatus", "licenses",
                  "diskEncryptionKey", "initializeParams", "sourceImage", "diskType"):
        assert field not in check.FIELDS

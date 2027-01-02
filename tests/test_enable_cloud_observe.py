"""Fictional REST views of the existing owner metadata fixtures. No provider I/O."""
import base64
from copy import deepcopy
import hashlib
from pathlib import Path
import socket
import subprocess
from types import SimpleNamespace
from urllib.parse import quote

import pytest

import test_enable_partner as prior

evidence = prior.evidence
record = prior.record
kit, raw, cfg, now, gen = prior.kit, prior.MANIFEST, prior.PLAN, prior.NOW, prior.GEN
POOL = "https://iam.googleapis.com/v1/" + kit.POOL
BUCKET = "https://storage.googleapis.com/storage/v1/b/" + kit.BUCKET
OBJECTS = BUCKET + "/o"
PROVIDERS = "workloadIdentityPoolProviders"


@pytest.fixture
def api(record, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("unexpected I/O")

    monkeypatch.setattr(socket, "socket", forbidden)
    monkeypatch.setattr(subprocess, "Popen", forbidden)
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import cloud_observe as cloud

    review, o = record
    prior.uploaded(o)
    target, = o["versions"]
    listing = {k: target[k] for k in ("name", "bucket", "generation")}
    rows = dict(pool=o["pool"], providers={PROVIDERS: o["providers"]}, bucket=o["bucket"],
                history={"kind": "storage#objects", "items": [listing]},
                deleted={"kind": "storage#objects"}, state=dict(o["state"]),
                shards=o["shards"], wrapped=o["wrapped"],
                carrier=dict(target, size=str(len(raw)), md5Hash=base64.b64encode(
                    hashlib.md5(raw, usedforsecurity=False).digest()).decode()))
    # Neither SHA is trusted to object metadata.
    del rows["state"]["sha256"], rows["carrier"]["sha256"]
    paths = {POOL: "pool", POOL + "/providers": "providers", BUCKET: "bucket"}
    for field in ("state", "shards", "wrapped", "carrier"):
        paths[OBJECTS + "/" + quote(rows[field]["name"], safe="")] = field
    calls = []

    def get(url, params):
        params = dict(params)
        fields = params.pop("fields")
        assert "alt" not in fields
        if url == OBJECTS:
            assert fields == "kind,nextPageToken,prefixes,items(bucket,name,generation)"
            name, option = ("history", "versions") if "versions" in params else (
                "deleted", "softDeleted")
            assert params == {"prefix": "bmb/enable-pool-", "maxResults": 2, option: "true"}
        else:
            name = paths[url]
            if name == "providers":
                assert params == {"showDeleted": "true", "pageSize": 2}
                assert "nextPageToken" in fields and "actorProviders" in fields
            else:
                assert params == {}
        calls.append(name)
        return deepcopy(rows[name])

    def read(stage="condition", generation=gen, clock=now):
        return cloud.observe(get, cfg, raw, review, generation, stage, now=clock)

    return SimpleNamespace(read=read, calls=calls, rows=rows, get=get, expected=o,
                           cloud=cloud, review=review)


@pytest.mark.parametrize("stage", ["upload", "condition", "verify"])
def test_equivalent_observations(api, stage):
    if stage == "upload":
        del api.rows["history"]["items"]
        api.expected["versions"] = []
    elif stage == "verify":
        api.expected["providers"][0]["attributeCondition"] = kit.condition(cfg["digest"])
    generation = None if stage == "upload" else gen
    checked = api.read(stage, generation, lambda: now)
    assert checked == dict(api.expected, checked_at=now)
    assert sorted(api.calls) == sorted(set(api.rows) - ({"carrier"} if stage == "upload" else set()))
    assert api.cloud.current_provider(api.get, checked["providers"]) is True
    assert api.calls[-1] == "providers"
    kit.check_observations(checked, api.review, cfg, stage, generation, now)


def test_lossless_metadata_conversion(api):
    for name in ("carrier", "state", "shards", "wrapped"):
        row = api.rows[name]
        row["generation"] = int(row["generation"])
    api.rows["history"]["items"][0]["generation"] = int(gen)
    api.rows["bucket"]["projectNumber"] = int(kit.NUMBER)
    api.rows["carrier"].update(size=len(raw), metageneration=1,
                               timeCreated="2027-01-01T01:44:30.123+00:00")
    target, = api.read()["versions"]
    assert target["timeCreated"] == "2027-01-01T01:44:30.123Z"
    assert target["generation"] == gen


@pytest.mark.parametrize("section,change", [
    ("pool", {"disabled": True}), ("pool", {"state": "DELETED"}),
    ("bucket", {"projectNumber": "456"}), ("bucket", {"versioning": {"enabled": False}}),
    ("bucket", {"iamConfiguration": {"publicAccessPrevention": "inherited"}}),
    ("providers", {PROVIDERS: []}), ("providers", {"nextPageToken": "other"}),
    ("history", {"nextPageToken": ""}), ("history", {"items": []}),
    ("history", {"prefixes": ["extra"]}), ("history", {"kind": "unavailable"}),
    ("deleted", {"nextPageToken": "other"}), ("deleted", {"items": [{}]}),
    ("state", {"generation": "111"}), ("state", {"generation": float(prior.CURRENT)}),
    ("shards", {"generation": "111"}), ("wrapped", {"name": "not-authorized"}),
    ("carrier", {"generation": "9007199254740998"}), ("carrier", {"size": len(raw) + 1}),
    ("carrier", {"metadata": {}}), ("carrier", {"metageneration": True}),
    ("carrier", {"md5Hash": "NEVER PRINT"}), ("carrier", {"contentEncoding": "gzip"}),
    ("carrier", {"timeCreated": "2027-01-01T01:44:30.1-00:00"}),
    ("carrier", {"timeCreated": "2027-01-01T01:44:30+01:00"}),
    ("carrier", {"bucket": "elsewhere"}),
])
def test_changed_or_incomplete_metadata(api, section, change):
    api.rows[section].update(change)
    with pytest.raises(api.cloud.kit.Refusal, match="hold"):
        api.read()


@pytest.mark.parametrize("name", ["history", "deleted", "providers"])
def test_never_assume_empty_or_ignore_duplicate(api, name):
    key = PROVIDERS if name == "providers" else "items"
    api.rows[name][key] = [api.rows["history"]["items"][0]] * 2
    with pytest.raises(api.cloud.kit.Refusal):
        api.read()
    api.rows[name] = {}
    with pytest.raises(api.cloud.kit.Refusal):
        api.read()


@pytest.mark.parametrize("fault", ["actorProviders", "attributeCondition", "oidc", "disabled"])
def test_fresh_provider_before_write(api, fault):
    prior_providers = api.read()["providers"]
    api.rows["providers"][PROVIDERS][0][fault] = ["drift"]
    with pytest.raises(api.cloud.kit.Refusal):
        api.cloud.current_provider(api.get, prior_providers)
    with pytest.raises(api.cloud.kit.Refusal):
        api.read()


@pytest.mark.parametrize("stage,value", [("upload", gen), ("verify", None), ("other", gen)])
def test_no_calls_for_wrong_stage_or_mismatched_generation(api, stage, value):
    with pytest.raises(api.cloud.kit.Refusal):
        api.read(stage, value)
    assert not api.calls


def test_preexisting_ledger_and_changed_version_view(api):
    with pytest.raises(api.cloud.kit.Refusal):
        api.read("upload", None)
    api.rows["history"]["items"][0]["name"] = "bmb/enable-pool-ledger/other"
    with pytest.raises(api.cloud.kit.Refusal):
        api.read()
    assert "carrier" not in api.calls


def test_stale_after_reads_and_missing_metadata(api):
    with pytest.raises(api.cloud.kit.Refusal):
        api.read(clock=iter((now, api.review["expires_at"])).__next__)
    api.calls.clear()

    def unavailable(url, params):
        if "softDeleted" in params:
            raise ValueError("NEVER PRINT")
        return api.get(url, params)

    with pytest.raises(api.cloud.kit.Refusal) as failure:
        api.cloud.observe(unavailable, cfg, raw, api.review, gen, "condition", now=now)
    assert "NEVER PRINT" not in str(failure.value)
    assert "history" not in api.calls


def test_reused_response_cannot_rewrite_a_provider_snapshot(api):
    def shared(url, params):
        if url == POOL + "/providers":
            return api.rows["providers"]
        return api.get(url, params)

    first = api.cloud.observe(shared, cfg, raw, api.review, gen, "condition", now=now)
    api.rows["providers"][PROVIDERS][0]["disabled"] = True
    with pytest.raises(api.cloud.kit.Refusal):
        api.cloud.current_provider(shared, first["providers"])


def test_review_changes_while_observing(api):
    def changed(url, params):
        api.review["expires_at"] += 1
        return api.get(url, params)

    with pytest.raises(api.cloud.kit.Refusal):
        api.cloud.observe(changed, cfg, raw, api.review, gen, "condition", now=now)

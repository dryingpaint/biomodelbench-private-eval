"""Loopback only. Force scope changes at storage boundaries, without timing sleeps."""
from unittest.mock import Mock

import pytest
from test_finish_reuse import MIB, PATH, SOURCE, TARGET, _file, _register, hub as _hub
from test_hub_store import _req, _serve_tasks

hub = _hub
CHANGES = ["target", "source", "remap", "family_remap", "same_tasks"]


def _submit(hub, body, route="extra"):
    return _req(hub.url, f"/v1/tasks/{route}/submissions", hub.target,
                {"manifest": body["manifest"], "final_candidate": True})


def _commit(hub, sid):
    return _req(hub.url, f"/v1/submissions/{sid}/commit", hub.target, {})


def _rows(hub):
    return hub.store.q("SELECT id, task, status FROM submissions WHERE agent=? ORDER BY id",
                       (TARGET,))


def _files(body):
    return {f["sha256"]: f["size"] for f in body["manifest"]["files"]}


def _puts(plan):
    uploads = plan["uploads"]
    assert all(u["method"] == "PUT" for u in uploads)
    assert len(uploads) == len({u["sha256"] for u in uploads})
    return {u["sha256"]: u["size"] for u in uploads}


def _change(hub, change):
    if change == "target":
        hub.target = hub.store.add_agent(TARGET, 1)
    elif change == "source":
        hub.source = hub.store.add_agent(SOURCE, 1)
    elif change == "remap":
        _serve_tasks(hub.store, "changed")
        hub.store.set_family("extra", ["changed"])
    elif change == "family_remap":
        # Keep both family shape and cardinality. Only the resolved task ids differ.
        _serve_tasks(hub.store, "e", "f")
        hub.store.set_family("extra", ["e", "f"])
    elif change == "same_tasks":
        # Still resolves to exactly [extra], but now as a group with a child id.
        hub.store.set_family("extra", ["extra"])
    else:
        raise AssertionError(change)


def _watch_storage(hub, monkeypatch):
    for name in ("held", "upload"):
        monkeypatch.setattr(hub.blobs, name, Mock(wraps=getattr(hub.blobs, name)))


def _scope(hub):
    [(source, owner, copied)] = hub.blobs.calls
    assert source == SOURCE and len(copied) == 3
    assert not isinstance(owner, str) and owner is not None
    assert not hub.blobs.objects.get(TARGET)
    return owner


def _stage(hub, *, family=False):
    # The fixture's family flag refers to the primary, not the destination.
    body = _register(hub, family=not family)
    assert _req(hub.url, PATH, hub.operator, body) == (200, {"copied": 3})
    owner = _scope(hub)
    assert hub.blobs.held(owner) == {k: v for k, v in _files(body).items() if v >= MIB}
    return body, owner


def _plan(hub, body, owner):
    status, plan = _submit(hub, body)
    assert status == 201
    assert _puts(plan) == {k: v for k, v in _files(body).items() if v < MIB}
    hub.blobs.held(owner).update(_puts(plan))
    return plan["submission_id"]


@pytest.mark.parametrize("change", CHANGES)
@pytest.mark.parametrize("when", ["before_write", "after_write"])
def test_copy_without_binding_is_invisible_to_ordinary_plans(hub, monkeypatch, change, when):
    body = _register(hub, family=change != "family_remap")
    seed = hub.blobs.seed

    def racing_seed(source, dest, files):
        if when == "before_write":
            _change(hub, change)
        result = seed(source, dest, files)
        if when == "after_write":
            _change(hub, change)
        return result

    monkeypatch.setattr(hub.blobs, "seed", racing_seed)
    status, error = _req(hub.url, PATH, hub.operator, body)
    assert status == 409 and error["error"]["code"] == "reuse_refused"
    assert not _rows(hub)
    _watch_storage(hub, monkeypatch)
    status, plan = _submit(hub, body)
    assert status == 201
    expected = {"remap": ["changed"], "family_remap": ["e", "f"]}
    assert plan["tasks"] == expected.get(change, ["extra"])
    assert _puts(plan) == _files(body)  # includes every distinct large PUT again
    _scope(hub)
    hub.blobs.held.assert_called_once_with(TARGET)
    assert {call.args[0] for call in hub.blobs.upload.call_args_list} == {TARGET}


def test_ordinary_plan_winning_during_copy_cannot_use_inflight_objects(hub, monkeypatch):
    body = _register(hub)
    seed, plans = hub.blobs.seed, []

    def racing_seed(source, dest, files):
        result = seed(source, dest, files)
        plans.append(_submit(hub, body))
        return result

    monkeypatch.setattr(hub.blobs, "seed", racing_seed)
    assert _req(hub.url, PATH, hub.operator, body)[0] == 409
    [(status, plan)] = plans
    assert status == 201 and _puts(plan) == _files(body)
    _scope(hub)
    assert _commit(hub, plan["submission_id"])[0] == 409
    assert hub.store.budget(TARGET) == (1, 0)


def test_lost_storage_receipt_after_writes_does_not_publish_scope(hub, monkeypatch):
    body = _register(hub)
    seed = hub.blobs.seed

    def lose_receipt(source, dest, files):
        seed(source, dest, files)
        raise TimeoutError(f"private-copy-detail: {dest}")

    monkeypatch.setattr(hub.blobs, "seed", lose_receipt)
    status, error = _req(hub.url, PATH, hub.operator, body)
    assert status == 503 and error["error"]["code"] == "reuse_unavailable"
    owner = _scope(hub)
    assert "private-copy-detail" not in str(error) and str(owner) not in str(error)
    assert not _rows(hub)
    _watch_storage(hub, monkeypatch)
    status, plan = _submit(hub, body)
    assert status == 201 and _puts(plan) == _files(body)
    sid = plan["submission_id"]
    # Supplying only the small files must not silently pick up the stranded large ones.
    normal = hub.blobs.objects.setdefault(TARGET, {})
    normal.update({k: v for k, v in _puts(plan).items() if v < MIB})
    assert _commit(hub, sid)[0] == 409
    normal.update(_puts(plan))
    assert _commit(hub, sid) == (202, {"submission_id": sid, "status": "registered"})
    for method in (hub.blobs.held, hub.blobs.upload):
        assert {call.args[0] for call in method.call_args_list} == {TARGET}


@pytest.mark.parametrize("change", CHANGES)
@pytest.mark.parametrize("retry", [False, True], ids=["first_plan", "retry_and_commit"])
def test_stale_binding_refuses_submit_and_commit_before_storage(hub, monkeypatch, change, retry):
    body, owner = _stage(hub, family=change == "family_remap")
    if retry:
        sid = _plan(hub, body, owner)
    before = _rows(hub)
    _change(hub, change)
    _watch_storage(hub, monkeypatch)
    assert _submit(hub, body)[0] == 409
    if retry:
        assert _commit(hub, sid)[0] == 409
    hub.blobs.held.assert_not_called()
    hub.blobs.upload.assert_not_called()
    assert _rows(hub) == before
    assert hub.store.budget(TARGET) == (1, 0)


def test_same_member_union_does_not_authorize_an_alias_child_or_other_manifest(hub, monkeypatch):
    body, owner = _stage(hub, family=True)
    hub.store.set_family("alias", ["c", "d"])
    sid = _plan(hub, body, owner)
    before = _rows(hub)
    assert before == [(f"{sid}-{t}", t, "uploading_final") for t in ("c", "d")]
    _watch_storage(hub, monkeypatch)
    assert _submit(hub, body, "alias")[0] == 409
    assert _submit(hub, body, "c")[0] == 409
    changed = {"files": [*body["manifest"]["files"], _file("wheels/another.whl", 7)]}
    assert _submit(hub, {"manifest": changed})[0] == 409
    for child, _, _ in before:
        assert _commit(hub, child)[0] == 409
    hub.blobs.held.assert_not_called()
    hub.blobs.upload.assert_not_called()
    assert _rows(hub) == before
    # The original full-family commit still works; neither child was changed in isolation.
    assert _commit(hub, sid) == (202, {"submission_id": sid, "status": "registered"})
    hub.blobs.held.assert_called_once_with(owner)
    assert _rows(hub) == [(rid, task, "registered") for rid, task, _ in before]


def test_group_commit_rechecks_every_child_manifest_before_listing(hub, monkeypatch):
    body, owner = _stage(hub, family=True)
    sid = _plan(hub, body, owner)
    # Same object hashes and sizes; a check of only the first child or filenames would pass.
    body["manifest"]["files"][0]["executable"] = True
    hub.store.add_agent("other", 1)
    mid = hub.store.add_submission("other-id", ["c"], "other", body["manifest"],
                                   family=False, final=True)
    hub.store.q("UPDATE submissions SET manifest_id=? WHERE id=?", (mid, f"{sid}-d"))
    before = _rows(hub)
    _watch_storage(hub, monkeypatch)
    assert _commit(hub, sid)[0] == 409
    hub.blobs.held.assert_not_called()
    assert _rows(hub) == before


@pytest.mark.parametrize("step", ["plan", "commit"])
@pytest.mark.parametrize("change", ["remap", "target"])
def test_scope_is_rechecked_after_storage_listing(hub, monkeypatch, step, change):
    body, owner = _stage(hub)
    if step == "commit":
        sid = _plan(hub, body, owner)
    before = _rows(hub)
    held, listed = hub.blobs.held, []

    def racing_held(agent):
        result = held(agent)
        if not listed:
            _change(hub, change)
        listed.append(agent)
        return result

    monkeypatch.setattr(hub.blobs, "held", racing_held)
    status, error = _submit(hub, body) if step == "plan" else _commit(hub, sid)
    assert listed == [owner]
    assert status == 409 and "uploads" not in error and "submission_id" not in error
    assert _rows(hub) == before
    assert hub.store.budget(TARGET) == (1, 0)


def test_matching_plan_puts_and_commit_use_only_the_bound_owner(hub, monkeypatch):
    body, owner = _stage(hub)
    _watch_storage(hub, monkeypatch)
    status, plan = _submit(hub, body)
    assert status == 201 and plan["tasks"] == ["extra"]
    missing = _puts(plan)
    assert missing == {k: v for k, v in _files(body).items() if v < MIB}
    assert {call.args for call in hub.blobs.upload.call_args_list} == {
        (owner, sha, size) for sha, size in missing.items()}
    sid = plan["submission_id"]
    assert _commit(hub, sid)[0] == 409
    hub.blobs.objects[owner].update(missing)
    assert _commit(hub, sid) == (202, {"submission_id": sid, "status": "registered"})
    assert {call.args[0] for call in hub.blobs.held.call_args_list} == {owner}
    assert not hub.blobs.objects.get(TARGET)
    assert hub.store.budget(TARGET) == (1, 0)

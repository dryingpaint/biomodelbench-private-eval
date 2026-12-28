"""Synthetic Hub and fake storage only. A task ID can outlive its enrollment."""
from unittest.mock import Mock

import pytest
import test_finish_reuse as reuse
from test_finish_scopes import _commit, _files, _plan, _puts, _scope, _submit
from test_hub_store import _req

from bmb_eval import scaffold

hub = reuse.hub


@pytest.fixture
def enrolled(hub, tmp_path, monkeypatch):
    # Use the real enrollment lifecycle instead of the fixture's bare node_tasks rows.
    def serve(store, *tasks):
        for task in tasks:
            directory = scaffold.write_task(
                task, tmp_path, [("id", "string", False), ("x", "float", False)],
                [("id", "string", False), ("y", "float", False)], ["id"], "regression", "y")
            code, _ = store.add_enrollment(directory)
            store.activate(code, "node_1", "original")

    monkeypatch.setattr(reuse, "_serve_tasks", serve)
    return hub


def _replace(store, directory):
    task = directory.name
    families = store.families()
    original = store.code_for(task)
    assert original is not None
    store.retire(task, apply=True)
    assert store.code_for(task) is None
    fresh, _ = store.add_enrollment(directory)
    assert fresh != original
    assert store.activate(fresh, None, "replacement")["node_id"] != "node_1"
    # Restore the exact same family mappings: comparing task strings alone would pass.
    for family, tasks in families.items():
        if task in tasks:
            store.set_family(family, tasks)


def _during_copy(hub, monkeypatch, change):
    seed = hub.blobs.seed

    def race(*args):
        count = seed(*args)
        change()
        return count

    monkeypatch.setattr(hub.blobs, "seed", race)


def _no_staged_access(hub, body, monkeypatch, *, unbound=False):
    held = Mock(wraps=hub.blobs.held)
    monkeypatch.setattr(hub.blobs, "held", held)
    status, reply = _submit(hub, body)
    if status == 409 and not unbound:
        assert reply["error"]["code"] == "reuse_refused"
        held.assert_not_called()
    else:
        # A failed initial grant leaves the ordinary name-scoped path usable.
        assert status == 201 and _puts(reply) == _files(body)
        held.assert_called_once_with(reuse.TARGET)
        assert _commit(hub, reply["submission_id"])[0] == 409
    assert hub.store.budget(reuse.TARGET) == (1, 0)


@pytest.mark.parametrize("task", ["primary", "a", "extra", "c"],
                         ids=["source", "source_member", "target", "target_member"])
@pytest.mark.parametrize("when", ["copy", "published", "uploading"])
def test_retire_then_reenroll_same_id_cannot_inherit_staging(enrolled, tmp_path, monkeypatch,
                                                           task, when):
    hub = enrolled
    body = reuse._register(hub, family=task in ("a", "extra"))
    if when == "copy":
        _during_copy(hub, monkeypatch, lambda: _replace(hub.store, tmp_path / task))
    status, result = _req(hub.url, reuse.PATH, hub.operator, body)
    owner = _scope(hub)
    if when == "copy":
        assert status == 409 and result["error"]["code"] == "reuse_refused"
    else:
        assert (status, result) == (200, {"copied": 3})
        if when == "uploading":
            sid = _plan(hub, body, owner)
        _replace(hub.store, tmp_path / task)
        if when == "uploading":
            # Retiring one sibling may leave the other child of the plan in the DB.
            assert _commit(hub, sid)[0] in (404, 409)
    _no_staged_access(hub, body, monkeypatch, unbound=when == "copy")


def test_operator_rotation_during_copy_cannot_publish(enrolled, monkeypatch):
    hub = enrolled
    body = reuse._register(hub)
    _during_copy(hub, monkeypatch, hub.store.set_operator)
    status, reply = _req(hub.url, reuse.PATH, hub.operator, body)
    assert not hub.store.is_operator(hub.operator)
    assert status in (401, 409) and "copied" not in reply
    _scope(hub)  # The synthetic writes did occur.
    _no_staged_access(hub, body, monkeypatch, unbound=True)


def test_historical_validation_cannot_create_a_final_on_a_replacement_provider(enrolled, tmp_path):
    hub = enrolled
    body = reuse._register(hub)
    assert _req(hub.url, reuse.PATH, hub.operator, body) == (200, {"copied": 3})
    code, plan = _req(hub.url, "/v1/tasks/extra/submissions", hub.target, {"manifest": body["manifest"]})
    assert code == 201
    hub.blobs.held(_scope(hub)).update(_puts(plan))
    sid = plan["submission_id"]
    assert _commit(hub, sid)[0] == 202
    hub.store.q("UPDATE submissions SET status='done' WHERE id=?", (sid,))
    _replace(hub.store, tmp_path / "extra")
    with pytest.raises(KeyError):
        hub.store.request_final(sid)
    assert not hub.store.q("SELECT id FROM submissions WHERE split='test'")


def test_secondary_nodes_keep_same_enrollment_and_grant(enrolled, monkeypatch):
    hub = enrolled
    body = reuse._register(hub)

    def add_node(task):
        original = hub.store.code_for(task)
        secondary, _ = hub.store.add_node_code(task)
        assert hub.store.activate(secondary, None, "secondary")["node_id"] != "node_1"
        assert hub.store.code_for(task) == original

    _during_copy(hub, monkeypatch, lambda: add_node("extra"))
    assert _req(hub.url, reuse.PATH, hub.operator, body) == (200, {"copied": 3})
    sid = _plan(hub, body, _scope(hub))
    add_node("a")
    assert _commit(hub, sid) == (202, {"submission_id": sid, "status": "registered"})

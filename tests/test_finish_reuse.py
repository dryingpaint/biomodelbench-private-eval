"""Operator-only finish reuse through the real loopback Hub, with isolated fake buckets."""
import hashlib
from types import SimpleNamespace

import pytest
from test_hub_store import NODE_SECRET, _req, _serve, _serve_tasks


PATH = "/v1/operator/finish-reuse"
SOURCE = "primary/run:score"
TARGET = "primary/run/extra:score"
MIB = 1 << 20


def _key(value):
    return hashlib.sha256(value.encode()).hexdigest()


def _file(path, size, label=None):
    return {"path": path, "sha256": _key(label or path), "size": size}


class Buckets:
    """No data transfer. Only the operator's seed can move a hash between accounts."""

    def __init__(self, root, url):
        self.objects = {}
        self.calls = []

    def held(self, agent):
        return self.objects.setdefault(agent, {})

    def upload(self, agent, sha, size):
        return {"method": "PUT"}

    def seed(self, source: str, target: str, files: dict[str, int]) -> int:
        self.calls.append((source, target, dict(files)))
        todo = {sha: size for sha, size in files.items()
                if self.held(source).get(sha) == size and sha not in self.held(target)}
        self.held(target).update(todo)
        return len(todo)


@pytest.fixture
def hub(tmp_path, monkeypatch):
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    store, url, blobs, _, server = _serve(tmp_path, Buckets)
    try:
        yield SimpleNamespace(store=store, url=url, blobs=blobs, operator=store.set_operator())
    finally:
        server.shutdown()
        server.server_close()


def _register(hub, *, family=True, kind="agent", source=SOURCE, target=TARGET, files=None):
    """Create the primary candidate via the ordinary submit and commit endpoints."""
    store = hub.store
    if family:
        store.set_family("primary", ["a", "b"])
        _serve_tasks(store, "a", "b", "extra")
    else:
        store.set_family("extra", ["c", "d"])
        _serve_tasks(store, "primary", "c", "d")
    hub.source = store.add_agent(source, 1, kind)
    hub.target = store.add_agent(target, 1, kind)
    manifest = {"files": files or [
        _file("predict.py", 12), _file("weights/config", MIB - 1),
        _file("weights/model", MIB), _file("weights/alias", MIB, "weights/model"),
        _file("wheels/shared.whl", 2 * MIB), _file("wheels/old.whl", 3 * MIB),
    ]}
    status, plan = _req(hub.url, "/v1/tasks/primary/submissions", hub.source,
                        {"manifest": manifest, "final_candidate": True})
    assert status == 201
    sid = plan["submission_id"]
    hub.blobs.held(source).update({u["sha256"]: u["size"] for u in plan["uploads"]})
    assert _req(hub.url, f"/v1/submissions/{sid}/commit", hub.source, {}) == (
        202, {"submission_id": sid, "status": "registered"})
    return {"source_id": sid, "route": "extra", "source_key": _key(hub.source),
            "target_key": _key(hub.target), "manifest": manifest}


def _reuse(hub, body, *, token=None, copied=None):
    # Includes credential hashes, budgets, assignments, finals and node configuration.
    def snapshot():
        return [hub.store.q(f"SELECT * FROM {table} ORDER BY rowid") for table in (
            "agents", "submissions", "manifests", "nodes", "node_tasks", "families")] + [
                hub.store.q("SELECT * FROM settings WHERE key NOT LIKE 'finish-scope:%' ORDER BY rowid")]

    before, calls = snapshot(), list(hub.blobs.calls)
    code, response = _req(hub.url, PATH, hub.operator if token is None else token, body)
    assert snapshot() == before
    if copied is not None:
        assert (code, response) == (200, {"copied": copied})
    else:
        assert code == (409 if token is None else 401) and "error" in response
        assert hub.blobs.calls == calls


@pytest.mark.parametrize("family,kind", [(True, "agent"), (False, "baseline")])
def test_only_common_large_objects_skip_the_normal_target_upload(hub, family, kind):
    body = _register(hub, family=family, kind=kind)
    old = _key("wheels/old.whl")
    shared = {_key("weights/model"): MIB, _key("wheels/shared.whl"): 2 * MIB}
    if family:
        # A route may need a different set of wheels, never a different model.
        body["manifest"]["files"][-1] = _file("wheels/new.whl", 4 * MIB)
    else:
        shared[old] = 3 * MIB
    _reuse(hub, body, copied=len(shared))
    scope = hub.blobs.calls[0][1]
    assert scope != TARGET and hub.blobs.calls == [(SOURCE, scope, shared)]
    assert hub.blobs.held(scope) == shared and not hub.blobs.held(TARGET)
    _reuse(hub, body, copied=0)

    # Reuse doesn't submit or authorize a commit. The target still has its own receipt,
    # plan and missing-blob check, including the 1 MiB - 1 byte file.
    status, plan = _req(hub.url, "/v1/tasks/extra/submissions", hub.target,
                        {"manifest": body["manifest"], "final_candidate": True})
    assert status == 201 and plan["submission_id"] != body["source_id"]
    expected = {_key("predict.py"), _key("weights/config")}
    if family:
        expected.add(_key("wheels/new.whl"))
    assert {u["sha256"] for u in plan["uploads"]} == expected
    path = f"/v1/submissions/{plan['submission_id']}/commit"
    assert _req(hub.url, path, hub.source, {})[0] == 404
    assert _req(hub.url, path, hub.target, {})[0] == 409
    _reuse(hub, body)  # Even an uncommitted target is no longer fresh.
    hub.blobs.held(scope).update({u["sha256"]: u["size"] for u in plan["uploads"]})
    assert _req(hub.url, path, hub.target, {})[0] == 202
    _reuse(hub, body)
    assert hub.store.budget(SOURCE) == hub.store.budget(TARGET) == (1, 0)


def test_interrupted_matching_validation_plan_can_retry_without_restaging(hub):
    body = _register(hub)
    _reuse(hub, body, copied=3)
    status, _ = _req(hub.url, "/v1/tasks/extra/submissions", hub.target,
                     {"manifest": body["manifest"]})
    assert status == 201
    count = len(hub.blobs.calls)
    _reuse(hub, body, copied=0)
    assert len(hub.blobs.calls) == count
    assert hub.store.budget(TARGET) == (1, 0)
    body["manifest"]["files"][-1] = _file("wheels/different.whl", 4 * MIB)
    _reuse(hub, body)


def test_only_the_largest_128_distinct_files_are_staged(hub):
    shards = [_file(f"weights/{i}", MIB + i) for i in range(130)]
    files = [_file("predict.py", 1), *shards, {**shards[-1], "path": "weights/alias"}]
    body = _register(hub, files=files)
    _reuse(hub, body, copied=128)
    [(source, owner, staged)] = hub.blobs.calls
    assert source == SOURCE and owner != TARGET
    assert staged == {f["sha256"]: f["size"] for f in shards[2:]}
    status, plan = _req(hub.url, "/v1/tasks/extra/submissions", hub.target,
                        {"manifest": body["manifest"], "final_candidate": True})
    assert status == 201
    assert {u["sha256"] for u in plan["uploads"]} == {f["sha256"] for f in files[:3]}


def test_only_small_files_do_not_touch_storage(hub):
    body = _register(hub, files=[_file("predict.py", 1), _file("weights/model", MIB - 1)])
    _reuse(hub, body, copied=0)
    assert not hub.blobs.calls


def test_operator_and_both_current_scorer_keys_are_required(hub):
    body = _register(hub)
    for token in ("", NODE_SECRET, hub.source, hub.target):
        _reuse(hub, body, token=token)
    for field in body:
        _reuse(hub, {k: v for k, v in body.items() if k != field})
    _reuse(hub, {**body, "target": "different/run/extra:score"})
    for field in ("source_key", "target_key"):
        for key in (hub.source, hub.target, "0" * 64, body[field].upper(), body[field] + "\n"):
            _reuse(hub, {**body, field: key})
    _reuse(hub, {**body, "source_key": body["target_key"], "target_key": body["source_key"]})
    hub.store.add_agent(TARGET, 1)
    _reuse(hub, body)  # A stale key must not seed a newly rotated account.


def test_rotation_during_storage_does_not_report_success(hub, monkeypatch):
    body = _register(hub)
    seed, rotations = hub.blobs.seed, []

    def rotate_during_seed(source, target, files):
        copied = seed(source, target, files)
        rotations.append(hub.store.add_agent(TARGET, 1))
        return copied

    monkeypatch.setattr(hub.blobs, "seed", rotate_during_seed)
    code, response = _req(hub.url, PATH, hub.operator, body)
    assert code == 409 and response["error"]["code"] == "reuse_refused"
    assert len(rotations) == 1 and hub.store.agent(rotations[0]) == TARGET
    assert hub.store.agent(hub.target) is None
    assert not hub.store.q("SELECT id FROM submissions WHERE agent=?", (TARGET,))
    _reuse(hub, body)  # The original keys are no longer valid for a retry.


def test_storage_failure_is_private_and_does_not_block_a_normal_upload(hub, monkeypatch):
    body = _register(hub)

    def failed_seed(source, target, files):
        raise OSError("private-storage-detail")

    monkeypatch.setattr(hub.blobs, "seed", failed_seed)
    code, response = _req(hub.url, PATH, hub.operator, body)
    assert code == 503 and response["error"]["code"] == "reuse_unavailable"
    assert "private-storage-detail" not in str(response)
    status, plan = _req(hub.url, "/v1/tasks/extra/submissions", hub.target,
                        {"manifest": body["manifest"], "final_candidate": True})
    assert status == 201
    assert {u["sha256"] for u in plan["uploads"]} == set(hub.blobs.held(SOURCE))


@pytest.mark.parametrize("source,target", [
    ("primary/run", TARGET), ("primary/run/other:score", "primary/run/other/extra:score"),
    ("run:score", "run/extra:score"),
    (SOURCE, "primary/other/extra:score"), (SOURCE, "primary/run/different:score"),
])
def test_only_exact_primary_to_same_run_route_accounts(hub, source, target):
    body = _register(hub, source=source, target=target)
    if source == SOURCE:
        hub.store.add_agent(TARGET, 1)  # A real destination exists, but the key is for another.
    _reuse(hub, body)


def test_both_accounts_need_one_evaluation_and_the_original_kind(hub):
    body = _register(hub)
    for account in (SOURCE, TARGET):
        for cap in (0, 2, None):
            hub.store.q("UPDATE agents SET eval_budget=? WHERE name=?", (cap, account))
            _reuse(hub, body)
        hub.store.q("UPDATE agents SET eval_budget=1, kind='baseline' WHERE name=?", (account,))
        _reuse(hub, body)
        hub.store.q("UPDATE agents SET kind='agent' WHERE name=?", (account,))
    hub.store.q("UPDATE agents SET kind='baseline'")
    _reuse(hub, body)  # Matching each other isn't enough if the candidate's kind changed.


def test_route_must_be_enrolled_and_disjoint_even_for_family_members(hub):
    body = _register(hub)
    hub.store.set_family("overlap", ["extra", "b"])
    hub.store.set_family("empty", ["not_enrolled"])
    for route in ("primary", "b", "overlap", "empty", "unknown"):
        target = hub.store.add_agent(f"primary/run/{route}:score", 1)
        _reuse(hub, {**body, "route": route, "target_key": _key(target)})


def test_registered_group_only_not_a_child_partial_group_validation_or_test(hub):
    body = _register(hub)
    child = body["source_id"] + "-a"
    _reuse(hub, {**body, "source_id": child})
    _reuse(hub, {**body, "source_id": "missing"})
    for status in ("uploading_final", "uploading", "queued", "assigned", "done"):
        hub.store.q("UPDATE submissions SET status=? WHERE task='b'", (status,))
        _reuse(hub, body)
    hub.store.q("UPDATE submissions SET status='registered', split='test' WHERE task='b'")
    _reuse(hub, body)
    hub.store.q("UPDATE submissions SET split='validation', manifest_id=? WHERE task='b'",
                ("0" * 64,))
    _reuse(hub, body)


def test_reject_ambiguous_group_and_standalone_identity(hub):
    body = _register(hub)
    sid = body["source_id"]
    _serve_tasks(hub.store, "other")
    hub.store.add_submission(sid, ["other"], SOURCE, body["manifest"], family=False, final=True)
    hub.store.q("UPDATE submissions SET status='registered' WHERE id=?", (sid,))
    _reuse(hub, body)  # Even identical owners, kinds, manifests and statuses are ambiguous.


def test_reject_repeated_task_in_group(hub):
    body = _register(hub)
    hub.store.q("UPDATE submissions SET task='a' WHERE task='b'")
    _reuse(hub, body)


def test_standalone_validation_and_held_out_rows_are_not_sources(hub):
    body = _register(hub, family=False)
    sid = body["source_id"]
    # Synthetic rows only. No worker is started or asked to claim the queued final.
    final_id = hub.store.request_final(sid)
    _reuse(hub, {**body, "source_id": final_id})
    hub.store.q("UPDATE submissions SET status='assigned', node_id='node_1', assigned=1 "
                "WHERE id=?", (final_id,))
    _reuse(hub, body, copied=3)  # Staging the primary leaves the existing claim untouched.
    hub.store.q("UPDATE submissions SET status='registered' WHERE id=?", (final_id,))
    _reuse(hub, {**body, "source_id": final_id})
    for status in ("uploading_final", "uploading", "queued", "assigned", "done"):
        hub.store.q("UPDATE submissions SET status=? WHERE id=?", (status, sid))
        _reuse(hub, body)


def test_non_wheel_manifest_must_be_identical_and_wheel_paths_safe(hub):
    body = _register(hub)
    files = body["manifest"]["files"]
    for index, change in [(0, {"sha256": _key("new code")}), (1, {"size": MIB}),
                          (2, {"path": "weights/new"}), (3, {"executable": True})]:
        altered = files.copy()
        altered[index] = {**files[index], **change}
        _reuse(hub, {**body, "manifest": {"files": altered}})
    _reuse(hub, {**body, "manifest": {"files": files[:3] + files[4:]}})
    for name in ("extra.py", "weights/not.whl", "wheels/data", "wheels/../bad.whl",
                 "wheels/shared.whl", "wheels/subdir/other.whl"):
        _reuse(hub, {**body, "manifest": {"files": [*files, _file(name, MIB)]}})

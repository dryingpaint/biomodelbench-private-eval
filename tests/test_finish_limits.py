"""Synthetic loopback Hub only: the identity and budget of a staged finish."""
import pytest
from test_finish_reuse import PATH, SOURCE, TARGET, _key, _register, hub as _hub
from test_hub_store import _req

from bmb_eval.hub import Presigner

hub = _hub


@pytest.mark.parametrize("family", [False, True], ids=["direct_source", "grouped_source"])
def test_new_source_token_cannot_stage_an_old_registration(hub, family):
    body = _register(hub, family=family)
    # Both supplied keys are current. The candidate belongs to the previous key.
    replacement = hub.store.add_agent(SOURCE, 1)
    assert hub.store.agent(replacement) == SOURCE and hub.store.agent(hub.source) is None
    body["source_key"] = _key(replacement)
    status, reply = _req(hub.url, PATH, hub.operator, body)
    assert status == 409 and reply["error"]["code"] == "reuse_refused"
    assert not hub.blobs.calls
    assert not hub.store.q("SELECT id FROM submissions WHERE agent=?", (TARGET,))
    assert not hub.store.q("SELECT key FROM settings WHERE key LIKE 'finish-scope:%'")


@pytest.mark.parametrize("grouped", [False, True], ids=["direct_target", "grouped_target"])
def test_overlapping_validation_commits_consume_only_one_budget_slot(hub, monkeypatch, grouped):
    body = _register(hub, family=not grouped)
    assert _req(hub.url, PATH, hub.operator, body) == (200, {"copied": 3})
    owner = hub.blobs.calls[0][1]
    tasks = ["c", "d"] if grouped else ["extra"]
    monkeypatch.setattr(Presigner, "warm", lambda *args: None)

    def plan(*, final=False):
        code, reply = _req(hub.url, "/v1/tasks/extra/submissions", hub.target,
                           {"manifest": body["manifest"], "final_candidate": final})
        assert code == 201 and reply["tasks"] == tasks
        hub.blobs.held(owner).update({u["sha256"]: u["size"] for u in reply["uploads"]})
        return reply["submission_id"]

    def commit(sid):
        return _req(hub.url, f"/v1/submissions/{sid}/commit", hub.target, {})

    first, second = plan(), plan()
    assert first != second and hub.store.budget(TARGET) == (1, 0)
    held, winner = hub.blobs.held, []

    def overlap(agent):
        # The second plan passed its initial budget check, then waited on storage.
        # Commit the first within that window, without a timing-dependent sleep.
        monkeypatch.setattr(hub.blobs, "held", held)
        winner.append(commit(first))
        return held(agent)

    monkeypatch.setattr(hub.blobs, "held", overlap)
    status, reply = commit(second)
    assert winner == [(202, {"submission_id": first, "status": "pending"})]
    assert status == 429 and reply["error"]["code"] == "budget_exhausted"
    assert hub.store.budget(TARGET) == (1, 1)
    rows = hub.store.q("SELECT COALESCE(group_id,id), task, status FROM submissions WHERE agent=?",
                       (TARGET,))
    assert sorted(rows) == sorted((sid, task, state) for task in tasks
                                  for sid, state in [(first, "queued"), (second, "uploading")])
    assert commit(first) == (200, {"submission_id": first, "status": "pending"})
    # An exhausted validation budget must not prevent registering the candidate.
    candidate = plan(final=True)
    assert commit(candidate) == (202, {"submission_id": candidate, "status": "registered"})
    assert hub.store.budget(TARGET) == (1, 1)

"""Force overlapping commits against a synthetic Hub, without timing sleeps."""
import pytest
from test_finish_reuse import TARGET, hub as _hub
from test_finish_scopes import _commit, _puts, _rows, _stage
from test_hub_store import _req

from bmb_eval.hub import Presigner

hub = _hub


@pytest.mark.parametrize("grouped", [False, True], ids=["direct", "family"])
@pytest.mark.parametrize("final, distinct, boundary", [
    pytest.param(False, False, "budget", id="validation-retry-before-budget"),
    pytest.param(False, False, "held", id="validation-retry-during-list"),
    pytest.param(True, False, "held", id="candidate-retry-during-list"),
    pytest.param(False, True, "budget", id="competing-validation-before-budget"),
    pytest.param(False, True, "held", id="competing-validation-during-list"),
])
def test_overlapping_scoped_commit(hub, monkeypatch, grouped, final, distinct, boundary):
    body, owner = _stage(hub, family=grouped)
    tasks = ["c", "d"] if grouped else ["extra"]
    warmed = []
    monkeypatch.setattr(Presigner, "warm", lambda self, agent, mid: warmed.append(agent))

    def plan():
        code, reply = _req(hub.url, "/v1/tasks/extra/submissions", hub.target,
                           {"manifest": body["manifest"], "final_candidate": final})
        assert code == 201 and reply["tasks"] == tasks
        hub.blobs.held(owner).update(_puts(reply))
        return reply["submission_id"]

    first = plan()
    second = plan() if distinct else first
    assert (first != second) == distinct
    target = hub.store if boundary == "budget" else hub.blobs
    original = getattr(target, boundary)
    winner = []

    def overlap(agent):
        # The outer request already saw an uploading row. Let the inner request
        # win before the outer reads the budget or finishes listing its files.
        monkeypatch.setattr(target, boundary, original)
        winner.append(_commit(hub, first))
        return original(agent)

    monkeypatch.setattr(target, boundary, overlap)
    code, reply = _commit(hub, second)
    receipt = {"submission_id": first, "status": "registered" if final else "pending"}
    assert winner == [(202, receipt)]
    if distinct:
        assert code == 429 and reply["error"]["code"] == "budget_exhausted"
    else:
        assert (code, reply) == (200, receipt)
    assert _commit(hub, first) == (200, receipt)
    assert hub.store.budget(TARGET) == (1, 0 if final else 1)
    assert warmed == ([] if final else [TARGET])
    states = {first: "registered" if final else "queued"}
    if distinct:
        states[second] = "uploading"
    assert _rows(hub) == sorted((f"{sid}-{task}" if grouped else sid, task, state)
                                for sid, state in states.items() for task in tasks)

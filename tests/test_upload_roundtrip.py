"""Real client → loopback Hub → local blobs. No worker or evaluation runs."""
from bmb_eval.blobs import manifest_for, manifest_id
from bmb_eval.client import Client, UploadSession
from test_hub_store import _serve_tasks, hub  # noqa: F401 (shared fixture)


def test_shared_uploads_keep_receipts_and_budgets_separate(hub, tmp_path, monkeypatch):
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    store, url, blobs, _ = hub
    _serve_tasks(store, "task")
    alice = Client(url, store.add_agent("alice", evaluations=1))
    bob = Client(url, store.add_agent("bob", evaluations=1))
    bundle = tmp_path / "bundle"
    (bundle / "weights").mkdir(parents=True)
    (bundle / "predict.py").write_bytes(b"# local fixture")
    for name in ("left", "right"):
        (bundle / "weights" / name).write_bytes(b"shared")
    (bundle / "weights" / "left").chmod(0o755)
    expected = manifest_for(bundle)
    mid = manifest_id(expected)

    with UploadSession() as uploads:
        first = alice.submit_async("task", bundle, uploads=uploads)
        refused = alice.submit_async("task", bundle, uploads=uploads)
        assert refused["error"]["code"] == "budget_exhausted"
        assert bob.tasks()["budget"] == {"evaluations": 1, "used": 0}
        candidate = alice.submit_async("task", bundle, final_candidate=True, uploads=uploads)
        second = bob.submit_async("task", bundle, uploads=uploads)
        other = bob.register_final("task", bundle, uploads=uploads)

    receipts = [(alice, bob, first, "pending"), (alice, bob, candidate, "registered"),
                (bob, alice, second, "pending"), (bob, alice, other, "registered")]
    assert len({r["submission_id"] for _, _, r, _ in receipts}) == 4
    for owner, stranger, receipt, status in receipts:
        sid = receipt["submission_id"]
        assert receipt == {"submission_id": sid, "status": status}
        assert owner.status(sid) == {**receipt, "task": "task"}
        assert owner._req("POST", f"/v1/submissions/{sid}/commit") == receipt
        missing = stranger.status("absent")
        assert missing["error"]["code"] == "not_found"
        assert stranger.status(sid) == missing
        assert stranger._req("POST", f"/v1/submissions/{sid}/commit") == missing
    for client in (alice, bob):
        assert client.tasks()["budget"] == {"evaluations": 1, "used": 1}
    assert store.q("SELECT split, manifest_id FROM submissions") == [("validation", mid)] * 4
    saved = store.manifest(mid)
    assert saved == expected
    restored = blobs.cache.assemble(saved["files"], tmp_path / "restored")
    assert manifest_for(restored) == expected  # duplicate bytes, distinct paths and modes

    # Re-entering a closed session must not retain the earlier bundle snapshot.
    (bundle / "predict.py").write_bytes(b"# revised")
    with uploads:
        revised = bob.register_final("task", bundle, uploads=uploads)
    assert revised["status"] == "registered"
    new_mid = manifest_id(manifest_for(bundle))
    assert new_mid != mid
    assert store.q("SELECT manifest_id, status, split FROM submissions WHERE id=?",
                   (revised["submission_id"],)) == [(new_mid, "registered", "validation")]

"""Offline Enable provider ledger. Fake versioned CAS; real SQLite and sealed-state codec."""
import hashlib
import json
import sqlite3
from contextlib import contextmanager
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from bmb_eval import confidential, enable_shared as e
from bmb_eval.blobs import manifest_id
from bmb_eval.enable_ledger import Ledger, LedgerError
from bmb_eval.errors import EvalError
from bmb_eval.store import Store

pytest.importorskip("cryptography")


class Conflict(Exception):
    code = 412


class Bucket:
    name = e.POINTERS["BUCKET"].removeprefix("gs://")

    def __init__(self):
        self.lock = threading.RLock()
        self.live = {}
        self.history = []
        self.before = self.after = None

    def put(self, name, data):
        with self.lock:
            gen = len(self.history) + 101
            self.history.append((name, gen, data))
            self.live[name] = gen, data
            return gen

    def blob(self, name):
        return Blob(self, name)

    def get_blob(self, name, **kwargs):
        with self.lock:
            if name in self.live:
                blob = self.blob(name)
                blob.generation = self.live[name][0]
                return blob

    def list_blobs(self, *, prefix, versions, max_results, **kwargs):
        assert versions is True
        with self.lock:
            return [SimpleNamespace(name=n, generation=g) for n, g, _ in self.history
                    if n.startswith(prefix)][:max_results]


class Blob:
    def __init__(self, bucket, name):
        self.bucket, self.name, self.generation = bucket, name, None

    def download_as_bytes(self, *, if_generation_match, **kw):
        with self.bucket.lock:
            g, data = self.bucket.live[self.name]
            if g != if_generation_match:
                raise Conflict
            return data

    def upload_from_string(self, data, *, if_generation_match, retry, **kw):
        assert retry is None and type(if_generation_match) is int
        assert self.name not in (f"bmb/state-{e.NODE}.enc", "bmb/state.enc", "bmb/state.dek.enc")
        assert not data.startswith(b"SQLite format") and b"predict.py" not in data
        b = self.bucket
        if b.before:
            b.before(self.name)
        with b.lock:
            if b.live.get(self.name, (0,))[0] != if_generation_match:
                raise Conflict
            self.generation = b.put(self.name, data)
        if b.after:
            b.after(self.name)


class KMS:
    def decrypt(self, *, name, ciphertext):
        assert name == e.POINTERS["KEY"] and ciphertext == b"wrapped-key"
        return SimpleNamespace(plaintext=b"X" * 32)


def seeded(tmp_path, submitter="agent", used=1, *, prepare=None):
    """Build a detached legacy Store. No Hub, private submissions, network or credentials."""
    bucket = Bucket()
    sealed = confidential.SealedState(bucket, KMS(), e.POINTERS["KEY"], e.NODE)
    bucket.put("bmb/state.dek.enc", b"wrapped-key")
    store = Store(tmp_path)
    try:
        for i in range(used):
            sid = f"old-{i}"
            store.add(sid, e.TASK, submitter, 0)
            store.finish(sid, {"run_id": sid, "status": "error",
                               "error": EvalError("predict_timeout").public()})
            store.mark_posted(sid)
        if prepare:
            prepare(store)
        raw = store.db.serialize()
    finally:
        store.db.close()
    wire = confidential.encrypt(b"X" * 32, raw, aad=sealed.aad)
    gen = bucket.put(sealed.name, wire)
    return sealed, dict(generation="a" * 32, slots=5, boots=[f"{i + 1:032x}" for i in range(5)],
                        source="b" * 40, digest="sha256:" + "f" * 64,
                        seed_generation=str(gen), seed_sha256=hashlib.sha256(wire).hexdigest())


def lanes(sealed, config):
    items = [Ledger(sealed, config, i, boot) for i, boot in enumerate(config["boots"])]
    items[0].initialize()
    for item in items:
        item.check()
    return items


def job(sid, **kw):
    manifest = {"files": [{"path": "predict.py", "sha256": "b" * 64, "size": 31}]}
    return dict(dict(submission_id=sid, task=e.TASK, submitter="agent", split="validation",
                     bundle_id=manifest_id(manifest), kind="agent", manifest=manifest,
                     downloads={"unused": "never-persist-this-url"}), **kw)


def result(j, code=None):
    common = dict(run_id=j["submission_id"], task=e.TASK)
    if code:
        return dict(common, status="error", error=EvalError(code).public())
    return dict(common, node="sealed", split=j["split"], contract_version=7, status="ok",
                bundle_sha256=j["bundle_id"], headline="cell_rank_r",
                metrics={"cell_rank_r": 0.25, "cell_mae": 9.0})



@contextmanager
def read_db(instance):
    from bmb_eval.enable_ledger import STATE

    db = sqlite3.connect(":memory:")
    try:
        wire = instance._bucket.live[STATE][1]
        db.deserialize(confidential.decrypt(b"X" * 32, wire, aad=instance.aad))
        db.execute("PRAGMA query_only = ON")
        yield db
    finally:
        db.close()



def _race(items, fn):
    gate = threading.Barrier(len(items), timeout=10)

    def run(i):
        gate.wait()
        return fn(i, items[i])

    with ThreadPoolExecutor(max_workers=len(items)) as pool:
        return list(pool.map(run, range(len(items))))


def test_last_of_thirty_five_concurrent_claimants(tmp_path):
    s, c = seeded(tmp_path, used=29)
    workers = lanes(s, c)
    jobs = [job(f"new-{i}") for i in range(5)]
    entries = _race(workers, lambda i, w: w.reserve(jobs[i]))
    assert sorted(entries) == ["quota"] * 4 + ["start"]
    assert workers[0].held() == sorted(j["submission_id"] for j in jobs)
    for i, w in enumerate(workers):
        assert w.reserve(jobs[i]) == "duplicate"
        assert w.reserve(job("extra")) == "busy"
        assert not w.pending()
        with pytest.raises(LedgerError):
            w.close()
    bodies = [result(j, "quota_exceeded" if x == "quota" else None)
              for j, x in zip(jobs, entries)]
    assert _race(workers, lambda i, w: w.authorized(jobs[i])) == [v == "start" for v in entries]
    assert not any(_race(workers, lambda i, w: w.authorized(jobs[i])))
    _race(workers, lambda i, w: w.finish(jobs[i], bodies[i], counted=entries[i] == "start"))
    assert workers[3].held() == sorted(j["submission_id"] for j in jobs)
    for i, w in enumerate(workers):
        assert w.pending() == [(jobs[i]["submission_id"], bodies[i])]
        assert w.reserve(job("extra")) == "busy"
    _race(workers, lambda i, w: w.posted(jobs[i], bodies[i]))
    assert not workers[0].held()
    with read_db(workers[0]) as db:
        assert db.execute("SELECT split,COUNT(*) FROM submissions GROUP BY split").fetchall() == [
            ("validation", 30), ("validation_refused", 4)]
        assert db.execute("SELECT COUNT(*) FROM submissions WHERE posted=1").fetchone() == (34,)
        assert b"never-persist-this-url" not in db.serialize()
    assert workers[1].reserve(job("next", submitter="another")) == "start"


def test_repeated_assignment_one_ever_and_single_owner(tmp_path):
    s, c = seeded(tmp_path)
    workers = lanes(s, c)
    j = job("same")
    grants = _race(workers, lambda i, w: w.reserve(dict(j, downloads={"temp": i})))
    assert sorted(grants) == ["duplicate"] * 4 + ["start"]
    i = grants.index("start")
    owner, wrong = workers[i], workers[(i + 1) % 5]
    body = result(j)
    for change in (dict(submitter="other"), dict(group_id="new"), dict(bundle_id="0" * 64)):
        with pytest.raises(LedgerError):
            owner.reserve(dict(j, **change))
        with pytest.raises(LedgerError):
            owner.finish(dict(j, **change), body, counted=True)
    with pytest.raises(LedgerError):
        wrong.finish(j, body, counted=True)
    with pytest.raises(LedgerError):
        owner.posted(j, body)
    with pytest.raises(LedgerError):
        owner.finish(j, body, counted=True)
    assert not wrong.authorized(j)
    assert not owner.authorized(dict(j, group_id="changed"))
    assert owner.authorized(j)
    owner.finish(j, body, counted=True)
    owner.finish(j, dict(reversed(list(body.items()))), counted=True)
    assert wrong.pending() == []
    for w, v in ((wrong, body), (owner, dict(body, run_id="other"))):
        with pytest.raises(LedgerError):
            w.posted("same", v)
    with pytest.raises(LedgerError):
        owner.finish(j, result(j, "predict_runtime_error"), counted=True)
    owner.posted(j, body)
    owner.posted("same", body)
    owner.finish(j, body, counted=True)
    assert not owner.pending()
    assert all(w.reserve(j) == "duplicate" for w in workers)
    assert owner.reserve(job("old-0")) == "duplicate"
    assert owner.reserve(job("second")) == "start"
    owner.posted("same", body)
    assert owner.held() == ["second"]


def test_boot_fenced_across_processes_and_recovery(tmp_path):
    s, c = seeded(tmp_path)
    owner = lanes(s, c)[0]
    clone = Ledger(s, c, 0, c["boots"][0])
    owner.check()
    with pytest.raises(LedgerError):
        clone.check()
    with pytest.raises(LedgerError):
        clone.reserve(job("other"))
    j, b = job("held"), result(job("held"))
    assert owner.reserve(j) == "start"
    for call in (clone.check, clone.close, owner.close, lambda: clone.finish(j, b, counted=True)):
        with pytest.raises(LedgerError):
            call()
    assert not clone.pending() and clone.held() == ["held"]
    assert not clone.authorized(j)
    assert owner.authorized(j)
    owner.finish(j, b, counted=True)
    assert clone.pending() == [("held", b)]
    clone.posted("held", b)
    with pytest.raises(LedgerError):
        clone.check()
    owner.close()
    clone.check()
    assert clone.reserve(j) == "duplicate"
    assert clone.reserve(job("new")) == "start"
    for call in (owner.check, owner.close, lambda: owner.reserve(job("stale"))):
        with pytest.raises(LedgerError):
            call()


def test_concurrent_boot_has_one_winner(tmp_path):
    s, c = seeded(tmp_path)
    entrants = [Ledger(s, c, 0, c["boots"][0]) for _ in range(5)]
    entrants[0].initialize()

    def enter(i, ledger):
        try:
            ledger.check()
        except LedgerError:
            return "refused"
        return ledger.reserve(job(f"own-{i}"))

    assert sorted(_race(entrants, enter)) == ["refused"] * 4 + ["start"]
    assert len(entrants[0].held()) == 1


@pytest.mark.parametrize("used", ["today", "total"])
def test_peer_counts_preserved_and_daily_rollover_keeps_lifetime(tmp_path, monkeypatch, used):
    from bmb_eval import enable_ledger as m

    now = 1798675199.0
    monkeypatch.setattr(m.time, "time", lambda: now)
    gmtime = m.time.gmtime
    monkeypatch.setattr(m.time, "gmtime", lambda t=None: gmtime(now if t is None else t))
    s, c = seeded(tmp_path, used=29)
    w = lanes(s, c)[0]
    j = job("denied", used_elsewhere={used: 1})
    assert w.reserve(j) == "quota"
    b = result(j, "quota_exceeded")
    w.finish(j, b, counted=False)
    w.posted(j, b)
    last = job("last")
    assert w.reserve(last) == "start"
    assert w.authorized(last)
    w.finish(last, result(last), counted=True)
    w.posted(last, result(last))
    now += 1
    assert w.reserve(job("tomorrow")) == "quota"


def _seed_finish(store, sid, split, kind="agent"):
    store.add(sid, e.TASK, "agent", 0, split=split, kind=kind)
    store.finish(sid, {"run_id": sid, "status": "error", "error": EvalError("infra_error").public()})
    store.mark_posted(sid)


def test_split_refusals_finals_and_legacy_data_preserved(tmp_path):
    def old(store):
        for n in range(20):
            _seed_finish(store, f"final-{n}", "test")
        for n in range(5):
            _seed_finish(store, f"baseline-{n}", "test", "baseline")
        _seed_finish(store, "f1", "test_refused")
        _seed_finish(store, "v1", "validation_refused")
        store.bump("counter")
        store.ladder_set("agent", e.TASK, 6, 1, {"f": 1})

    s, c = seeded(tmp_path, used=29, prepare=old)
    original = dict(s.bucket.live)
    w = lanes(s, c)[0]
    for kind in ("agent", "baseline"):
        j = job(kind, split="test", kind=kind)
        b = result(j, "final_quota_exceeded")
        assert w.reserve(j) == "quota"
        w.finish(j, b, counted=False)
        assert w.pending() == [(kind, b)]
        w.posted(kind, b)
    assert w.reserve(job("f1", split="test")) == "duplicate"
    assert w.reserve(job("v1")) == "duplicate"
    assert w.reserve(job("new")) == "start"
    with read_db(w) as db:
        assert db.execute("SELECT COUNT(*) FROM submissions WHERE split='test'").fetchone() == (25,)
        assert db.execute("SELECT COUNT(*) FROM submissions WHERE split='test_refused'").fetchone() == (3,)
        assert db.execute("SELECT * FROM counters").fetchall() == [("counter", 1)]
        assert db.execute("SELECT score FROM ladder").fetchall() == [(1,)]
    assert all(s.bucket.live[name] == row for name, row in original.items())


@pytest.mark.parametrize("params", [{"submitter": "a:score"}, {"kind": "baseline"}])
def test_non_ordinary_admission_is_exclusive_across_entire_pool(tmp_path, params):
    leader, worker, *_ = lanes(*seeded(tmp_path))
    special, ordinary = job("special", **params), job("a")
    with pytest.raises(LedgerError):
        worker.reserve(special)
    with pytest.raises(LedgerError):
        worker.reserve(job("final", split="test"))
    with pytest.raises(LedgerError):
        leader.reserve(job("once", submitter="enable-once-b"))
    assert worker.reserve(ordinary) == "start"
    assert worker.authorized(ordinary)
    worker.finish(ordinary, result(ordinary), counted=True)
    assert leader.reserve(special) == "busy"
    worker.posted(ordinary, result(ordinary))
    assert leader.reserve(special) == "start"
    assert leader.authorized(special)
    assert worker.reserve(job("b")) == "busy"
    leader.finish(special, result(special), counted=True)
    assert worker.reserve(job("b")) == "busy"
    leader.posted(special, result(special))
    assert worker.reserve(job("b")) == "start"



@pytest.mark.parametrize("fault", ["missing-key", "missing-seed", "empty", "corrupt", "digest",
                                   "generation", "queued", "unposted", "other-task",
                                   "unknown-split", "missing-kind", "trigger", "invalid-day",
                                   "invalid-owner", "invalid-seed-format"])
def test_first_start_never_invents_or_weakens_history(tmp_path, fault):
    from bmb_eval.enable_ledger import FENCE, STATE

    def prepare(store):
        if fault == "queued":
            store.add("other", e.TASK, "agent", 0)
        if fault == "unposted":
            store.add("other", e.TASK, "agent", 0)
            store.finish("other", result(job("other")))
        sql = {
            "other-task": "UPDATE submissions SET task='other'",
            "invalid-day": "UPDATE submissions SET day='not-a-day'",
            "unknown-split": "UPDATE submissions SET split='skip'",
            "missing-kind": "ALTER TABLE submissions DROP COLUMN kind",
            "trigger": "CREATE TRIGGER side AFTER UPDATE ON submissions BEGIN SELECT 1; END",
            "invalid-owner": "UPDATE submissions SET submitter=''",
        }
        if fault in sql:
            with store.db:
                store.db.execute(sql[fault])

    s, c = seeded(tmp_path, used=0 if fault == "empty" else 1, prepare=prepare)
    if fault == "missing-key":
        del s.bucket.live["bmb/state.dek.enc"]
    elif fault == "missing-seed":
        del s.bucket.live[s.name]
    elif fault == "digest":
        c["seed_sha256"] = "0" * 64
    elif fault == "generation":
        c["seed_generation"] = "1"
    elif fault in ("corrupt", "invalid-seed-format"):
        wire = b"junk" if fault == "corrupt" else confidential.encrypt(b"X" * 32, b"junk", s.aad)
        c["seed_generation"] = str(s.bucket.put(s.name, wire))
        c["seed_sha256"] = hashlib.sha256(wire).hexdigest()
    original = dict(s.bucket.live)
    ledger = Ledger(s, c, 0, c["boots"][0])
    for op in (ledger.check, ledger.initialize):
        with pytest.raises(LedgerError):
            op()
    assert s.bucket.live == original and STATE not in original and FENCE not in original


@pytest.mark.parametrize("fault", ["missing-state", "missing-fence", "missing-both", "old-state",
                                   "restore-pair", "copy-fence", "new-key", "new-seed"])
def test_missing_or_rewound_pool_never_rebootstraps(tmp_path, fault, monkeypatch):
    from bmb_eval import enable_ledger as m

    monkeypatch.setattr(m.time, "sleep", lambda _: None)
    s, c = seeded(tmp_path)
    w = lanes(s, c)[0]
    old = dict(s.bucket.live)
    assert w.reserve(job("held")) == "start"
    if fault in ("missing-state", "missing-both"):
        del s.bucket.live[m.STATE]
    if fault in ("missing-fence", "missing-both"):
        del s.bucket.live[m.FENCE]
    if fault in ("old-state", "restore-pair"):
        s.bucket.put(m.STATE, old[m.STATE][1])
    if fault in ("copy-fence", "restore-pair"):
        s.bucket.put(m.FENCE, old[m.FENCE][1])
    if fault == "new-key":
        s.bucket.put("bmb/state.dek.enc", b"wrapped-key")
    if fault == "new-seed":
        s.bucket.put(s.name, old[s.name][1])
    frozen = dict(s.bucket.live)
    fresh = Ledger(s, c, 0, c["boots"][0])
    for op in (w.check, w.initialize, w.held, fresh.check, fresh.initialize, fresh.pending):
        with pytest.raises(LedgerError):
            op()
    assert s.bucket.live == frozen


def test_explicit_first_start_only_and_repeated_init_preserves_state(tmp_path):
    s, c = seeded(tmp_path)
    other = Ledger(s, c, 1, c["boots"][1])
    leader = Ledger(s, c, 0, c["boots"][0])
    for fn in (leader.check, other.initialize, other.check, leader.pending):
        with pytest.raises(LedgerError):
            fn()
    leader.initialize()
    leader.check()
    assert leader.reserve(job("held")) == "start"
    saved = dict(s.bucket.live)
    leader.initialize()
    assert s.bucket.live == saved
    assert leader.held() == ["held"]
    for cfg in (dict(c, digest="sha256:" + "7" * 64), dict(c, source="f" * 40),
                dict(c, generation="2" * 32), dict(c, boots=c["boots"][::-1])):
        fresh = Ledger(s, cfg, 0, cfg["boots"][0])
        for fn in (fresh.check, fresh.initialize, fresh.held):
            with pytest.raises(LedgerError):
                fn()
    assert s.bucket.live == saved


def test_only_clean_drain_allows_five_to_one_migration(tmp_path):
    s, c = seeded(tmp_path, used=29)
    old = lanes(s, c)
    j = job("last")
    assert old[1].reserve(j) == "start"
    single = dict(c, slots=1, boots=["d" * 32], generation="9" * 32)
    v = Ledger(s, single, 0, single["boots"][0])
    with pytest.raises(LedgerError):
        v.initialize()
    assert old[1].authorized(j)
    old[1].finish(j, result(j), counted=True)
    with pytest.raises(LedgerError):
        v.initialize()
    old[1].posted(j, result(j))
    for lane in reversed(old):
        with pytest.raises(LedgerError):
            v.initialize()
        lane.close()
    with pytest.raises(LedgerError):
        v.check()
    for cfg in (dict(single, generation=c["generation"]), dict(single, boots=c["boots"][:1])):
        with pytest.raises(LedgerError):
            Ledger(s, cfg, 0, cfg["boots"][0]).initialize()
    v.initialize()
    v.check()
    assert v.reserve(j) == "duplicate"
    assert v.reserve(job("31st")) == "quota"
    retired = Ledger(s, c, 0, c["boots"][0])
    for fn in (retired.initialize, retired.check, retired.pending):
        with pytest.raises(LedgerError):
            fn()


@pytest.mark.parametrize("which", ["ledger", "fence"])
def test_lost_upload_ack_exact_readback_only(tmp_path, which):
    from bmb_eval import enable_ledger as m

    s, c = seeded(tmp_path)
    w = lanes(s, c)[0]
    target = m.STATE if which == "ledger" else m.FENCE

    def lost_ack(name):
        if name == target:
            raise OSError("not for export")

    s.bucket.after = lost_ack
    j = job("first")
    assert w.reserve(j) == "start"
    assert w.reserve(j) == "duplicate"
    assert w.authorized(j)
    w.finish(j, result(j), counted=True)
    assert w.pending() == [("first", result(j))]
    w.posted(j, result(j))
    assert not w.pending()
    assert w.reserve(j) == "duplicate"


def test_interrupted_encrypted_commit_never_reissues_or_reports_success(tmp_path, monkeypatch):
    from bmb_eval import enable_ledger as m

    s, c = seeded(tmp_path)
    w = lanes(s, c)[0]
    monkeypatch.setattr(m.time, "sleep", lambda _: None)

    def fail(name):
        if name == m.FENCE:
            raise OSError("not for export")

    s.bucket.before = fail
    with pytest.raises(LedgerError) as exc:
        w.reserve(job("lost"))
    assert "not for export" not in str(exc.value)
    s.bucket.before = None
    fresh = Ledger(s, c, 0, c["boots"][0])
    for op in (w.check, w.initialize, w.held, fresh.check, fresh.initialize,
               lambda: w.reserve(job("lost"))):
        with pytest.raises(LedgerError):
            op()
    with read_db(w) as db:
        assert db.execute("SELECT id,status,posted FROM submissions WHERE id='lost'").fetchone() == (
            "lost", "running", 0)



def test_legacy_seed_without_local_owner_and_previous_refusal_charges(tmp_path):
    def old(store):
        store.refuse_new("old-denial", e.TASK, "agent", "validation", "agent",
                         result(job("old-denial"), "quota_exceeded"))
        store.mark_posted("old-denial")
        with store.db:
            store.db.execute("ALTER TABLE submissions DROP COLUMN owner")

    s, c = seeded(tmp_path, used=29, prepare=old)
    w = lanes(s, c)[0]
    assert w.reserve(job("new")) == "quota"
    assert w.reserve(job("old-denial")) == "duplicate"
    with read_db(w) as db:
        assert db.execute("SELECT COUNT(*) FROM submissions WHERE split='validation'").fetchone() == (30,)


def test_ledger_restores_only_explicit_uncounted_infrastructure_failure(tmp_path):
    w = lanes(*seeded(tmp_path, used=29))[0]
    first = job("before-download")
    assert w.reserve(first) == "start"
    body = dict(result(first, "infra_error"), counted=False)
    w.finish(first, body, counted=False)
    w.posted(first, body)
    assert w.reserve(first) == "duplicate"
    assert w.reserve(job("next")) == "start"
    with read_db(w) as db:
        assert db.execute("SELECT split FROM submissions WHERE id='before-download'").fetchone() == (
            "validation_refused",)


@pytest.mark.parametrize("update", [
    {"task": "other"}, {"kind": "neither"}, {"split": "unknown"}, {"submission_id": "../invalid"},
    {"submission_id": "é"}, {"submission_id": None}, {"submitter": " "}, {"submitter": "a\\b" + chr(0) + ":score"},
    {"manifest": {}}, {"bundle_id": "0" * 64}, {"used_elsewhere": {"today": -1}},
    {"used_elsewhere": {"total": True}}, {"used_elsewhere": {"finals": 1.0}},
    {"used_elsewhere": {"total": 0, "surplus": 1}},
])
def test_malformed_admission_cannot_consume_a_reservation(tmp_path, update):
    w = lanes(*seeded(tmp_path))[0]
    with pytest.raises(LedgerError):
        w.reserve(dict(job("candidate"), **update))
    assert not w.held()
    assert w.reserve(job("candidate")) == "start"


def test_only_identical_gated_receipts_survive(tmp_path):
    w = lanes(*seeded(tmp_path))[0]
    j = job("a")
    b = result(j)
    assert w.reserve(j) == "start"
    assert w.authorized(j)
    bad = [dict(b, run_id="wrong"), dict(b, node="other"), dict(b, split="test"),
           dict(b, bundle_sha256="1" * 64), dict(b, contract_version=True), dict(b, counted=False),
           dict(b, metrics={"cell_mae": 0, "cell_rank_r": 1.1}), dict(b, metrics={"cell_mae": 0}),
           dict(b, metrics=dict(b["metrics"], secret=1)), dict(b, status="error"),
           dict(b, metrics=dict(b["metrics"], cell_rank_r=True)),
           dict(b, metrics=dict(b["metrics"], cell_rank_r=0.0001)),
           dict(b, metrics=dict(b["metrics"], cell_rank_r=float("nan"))),
           dict(b, raw="not for export"), dict(result(j, "predict_timeout"), counted=False),
           dict(result(j, "infra_error"), error={"code": "infra_error", "message": "not for export"})]
    for body in bad:
        with pytest.raises(LedgerError):
            w.finish(j, body, counted=True)
    for payload in (b, result(j, "predict_runtime_error")):
        with pytest.raises(LedgerError):
            w.finish(j, payload, counted=False)
    with pytest.raises(LedgerError):
        w.finish(j, b, counted=1)
    assert w.held() == ["a"] and not w.pending()
    w.finish(j, b, counted=True)
    for body in bad:
        with pytest.raises(LedgerError):
            w.posted(j, body)
    assert w.pending() == [("a", b)]


def test_quota_no_success_or_extra_charge(tmp_path):
    w = lanes(*seeded(tmp_path, used=30))[0]
    j = job("denied")
    assert w.reserve(j) == "quota"
    refusal = result(j, "quota_exceeded")
    for payload, counted in [(result(j), True), (result(j), False),
                              (result(j, "infra_error"), False), (refusal, True)]:
        with pytest.raises(LedgerError):
            w.finish(j, payload, counted=counted)
    w.finish(j, refusal, counted=False)
    w.posted(j, refusal)
    assert w.reserve(j) == "duplicate"
    assert w.reserve(job("still-limited")) == "quota"


def _contract():
    # Small generated split contract with an extra final-only metric.
    from bmb_eval.contract import Contract

    cfg = dict(id=e.TASK, version=7, key=["cell_key"], inputs=[dict(name="cell_key", type="string")],
               split=dict(by_column="partition", final_evaluations=20, baseline_final_evaluations=5),
               outputs=[dict(name="expression", type="vector", length=59)],
               metrics=[dict(name="cell_rank_r"), dict(name="cell_mae"),
                        dict(name="extra", final_only=True, type="int", min=1, max=5)],
               headline="cell_rank_r")
    return Contract.from_dict(cfg, public=True)


@pytest.mark.parametrize("kind,cap", [("baseline", 5), ("agent", 20)])
def test_last_final_including_additional_metrics_only_on_test(tmp_path, monkeypatch, kind, cap):
    from bmb_eval import enable_once

    def prepare(store):
        for n in range(cap - 1):
            _seed_finish(store, f"prior-{n}", "test", kind)
        _seed_finish(store, "early", "test_refused", kind)

    s, c = seeded(tmp_path, prepare=prepare)
    leader, worker, *_ = lanes(s, c)
    contract = _contract()
    final = job("final", split="test", kind=kind)
    with pytest.raises(LedgerError):
        leader.reserve(final)
    with pytest.raises(LedgerError):
        leader.bind_contract(contract)
    public = json.dumps(contract.public(), sort_keys=True, separators=(",", ":"))
    monkeypatch.setattr(enable_once, "CONTRACT", hashlib.sha256(public.encode()).hexdigest())
    leader.bind_contract(contract)
    assert leader.reserve(final) == "start"
    assert leader.authorized(final)
    assert worker.reserve(job("ordinary")) == "busy"
    contract.metrics[-1].max = 100
    bare = result(final)
    happy = dict(bare, metrics=dict(bare["metrics"], extra=4))
    for bad in (bare, dict(happy, split="validation"),
                dict(happy, metrics=dict(bare["metrics"], extra=90))):
        with pytest.raises(LedgerError):
            leader.finish(final, bad, counted=True)
    leader.finish(final, happy, counted=True)
    delivery = Ledger(s, c, 0, c["boots"][0])
    with pytest.raises(LedgerError):
        delivery.pending()
    delivery.bind_contract(_contract())
    assert delivery.pending() == [("final", happy)]
    delivery.posted("final", happy)
    assert leader.reserve(job("extra", split="test", kind=kind)) == "quota"


def test_requested_cas_conflicts_retry_only_after_rechecking_fence(tmp_path):
    from bmb_eval import enable_ledger as m

    s, c = seeded(tmp_path, used=29)
    first, second, *_ = lanes(s, c)

    def delayed(name):
        if name == m.STATE:
            s.bucket.before = None
            assert second.reserve(job("last")) == "start"

    s.bucket.before = delayed
    assert first.reserve(job("second")) == "quota"
    assert first.held() == ["last", "second"]


def test_duplicate_same_process_on_fork_has_no_authority(tmp_path, monkeypatch):
    from bmb_eval import enable_ledger as m

    w = lanes(*seeded(tmp_path))[0]
    monkeypatch.setattr(m.os, "getpid", lambda: -1)
    with pytest.raises(LedgerError):
        w.reserve(job("first"))


def test_stale_seed_changes_after_precheck_prevent_dispatch(tmp_path):
    from bmb_eval import enable_ledger as m

    s, c = seeded(tmp_path)
    w = lanes(s, c)[0]

    def mutate(name):
        if name == m.STATE:
            s.bucket.put(s.name, s.bucket.live[s.name][1])

    s.bucket.before = mutate
    with pytest.raises(LedgerError):
        w.reserve(job("unsafe"))
    with pytest.raises(LedgerError):
        Ledger(s, c, 0, c["boots"][0]).check()



def test_plan_binding_strict_and_immutable(tmp_path):
    s, c = seeded(tmp_path)
    worker = Ledger(s, c, 0, c["boots"][0])
    previous = json.loads(json.dumps(c))
    assert worker.bound_to(c, 0, c["boots"][0])
    assert not worker.bound_to(c, False, c["boots"][0])
    assert not worker.bound_to(c, 1, c["boots"][1])
    assert not worker.bound_to(c, 0, c["boots"][1])
    assert not worker.bound_to(dict(c, extra=True), 0, c["boots"][0])
    for key, value in (("generation", "7" * 32), ("source", "1" * 40),
                       ("digest", "sha256:" + "b" * 64), ("seed_generation", "109"),
                       ("seed_sha256", "a" * 64)):
        assert not worker.bound_to(dict(c, **{key: value}), 0, c["boots"][0])
    c["boots"][0] = "9" * 32
    assert worker.bound_to(previous, 0, previous["boots"][0])
    assert not worker.bound_to(c, 0, c["boots"][0])
    with pytest.raises(LedgerError):
        Ledger(s, c, 0, c["boots"][1])


def test_a_running_claim_has_one_prediction_permit(tmp_path):
    s, c = seeded(tmp_path)
    w = lanes(s, c)[0]
    j = job("permit")
    assert w.reserve(j) == "start"
    assert not w.authorized(job("second"))
    assert not w.authorized(dict(j, submitter="other"))
    assert not w.authorized(dict(j, split="test"))
    assert sum(_race([w] * 5, lambda _, book: book.authorized(j))) == 1
    assert not Ledger(s, c, 0, c["boots"][0]).authorized(j)
    assert not w.authorized(j)
    w.finish(j, result(j), counted=True)
    assert not w.authorized(j)
    w.posted(j, result(j))
    assert not w.authorized(j)
    w.close()
    successor = Ledger(s, c, 0, c["boots"][0])
    successor.check()
    assert not successor.authorized(j)
    assert successor.reserve(j) == "duplicate"
    assert not w.authorized(j)


def test_first_write_interruption_consumes_init_even_without_history(tmp_path):
    from bmb_eval import enable_ledger as m

    s, c = seeded(tmp_path)
    creator = Ledger(s, c, 0, c["boots"][0])

    def fail(name):
        if name == m.STATE:
            raise OSError("interrupted after bootstrap")

    s.bucket.before = fail
    with pytest.raises(LedgerError):
        creator.initialize()
    assert m.BOOTSTRAP in s.bucket.live and m.STATE not in s.bucket.live and m.FENCE not in s.bucket.live
    s.bucket.before = None
    s.bucket.history.clear()  # even if bucket history is unexpectedly inaccessible
    fresh = Ledger(s, c, 0, c["boots"][0])
    for op in (creator.check, creator.initialize, fresh.check, fresh.initialize):
        with pytest.raises(LedgerError):
            op()
    assert not s.bucket.history


@pytest.mark.parametrize("fault", ["delete", "copy", "erase"])
def test_required_marker_cannot_be_replaced_or_reinitialized(tmp_path, fault):
    from bmb_eval import enable_ledger as m

    s, c = seeded(tmp_path)
    w = lanes(s, c)[0]
    if fault == "delete":
        del s.bucket.live[m.BOOTSTRAP]
    elif fault == "copy":
        s.bucket.put(m.BOOTSTRAP, s.bucket.live[m.BOOTSTRAP][1])
    else:
        for key in (m.STATE, m.FENCE, m.BOOTSTRAP):
            del s.bucket.live[key]  # retained predecessor generations must still block a new seed
    other = Ledger(s, c, 0, c["boots"][0])
    for op in (w.check, other.check, other.initialize, lambda: w.reserve(job("unsafe"))):
        with pytest.raises(LedgerError):
            op()


def test_rate_limits_retain_original_precondition_and_charge_once(tmp_path, monkeypatch):
    from bmb_eval import enable_ledger as m

    class Throttled(Exception):
        code = 429

    attempts = {}
    sleeps = []
    s, c = seeded(tmp_path)
    w = lanes(s, c)[0]
    upload = Blob.upload_from_string

    def limited(self, data, *, if_generation_match, retry, **kw):
        entries = attempts.setdefault(self.name, [])
        entries.append((data, if_generation_match))
        if len(entries) < 5:
            raise Throttled
        return upload(self, data, if_generation_match=if_generation_match, retry=retry, **kw)

    monkeypatch.setattr(m.time, "sleep", sleeps.append)
    monkeypatch.setattr(Blob, "upload_from_string", limited)
    j = job("waiting")
    assert w.reserve(j) == "start"
    assert set(attempts) == {m.STATE, m.FENCE}
    assert all(len(values) == 5 and len(set(values)) == 1 for values in attempts.values())
    assert len(sleeps) == 8 and all(0 < t < 1.5 for t in sleeps)
    assert w.reserve(j) == "duplicate"
    assert w.held() == ["waiting"]


def test_exhausted_rate_limit_has_no_start_permit(tmp_path, monkeypatch):
    from bmb_eval import enable_ledger as m

    class Throttled(Exception):
        code = 429

    s, c = seeded(tmp_path)
    w = lanes(s, c)[0]
    attempts = []

    def fail(name):
        attempts.append(name)
        raise Throttled

    monkeypatch.setattr(m.time, "sleep", lambda _: None)
    s.bucket.before = fail
    with pytest.raises(LedgerError):
        w.reserve(job("never-started"))
    assert attempts == [m.STATE] * 7
    assert not w.held()
    assert not w.authorized(job("never-started"))


def test_unsettled_membership_blocks_replacement_and_orphan_regrant(tmp_path):
    s, c = seeded(tmp_path)
    owner = lanes(s, c)[0]
    assert owner.reserve(job("old")) == "start"
    assert owner.authorized(job("old"))
    recovery = Ledger(s, c, 0, c["boots"][0])
    assert recovery.held() == ["old"] and recovery.pending() == []
    assert not recovery.authorized(job("old"))
    with pytest.raises(LedgerError):
        recovery.check()
    with pytest.raises(LedgerError):
        recovery.reserve(job("new"))



@pytest.mark.parametrize("during", ["bootstrap", "reserve", "authorize", "finish", "ack"])
def test_every_provider_publication_is_generation_conditioned(tmp_path, during, monkeypatch):
    from bmb_eval import enable_ledger as m

    s, c = seeded(tmp_path)
    w = Ledger(s, c, 0, c["boots"][0])
    j = job("a")
    calls = []
    original = Blob.upload_from_string

    def verify(self, data, *, if_generation_match, retry, **kwargs):
        current = self.bucket.live.get(self.name, (0,))[0]
        calls.append((self.name, current, if_generation_match))
        assert current == if_generation_match and retry is None
        return original(self, data, if_generation_match=if_generation_match, retry=retry, **kwargs)

    monkeypatch.setattr(Blob, "upload_from_string", verify)
    phases = [("bootstrap", w.initialize), ("open", w.check), ("reserve", lambda: w.reserve(j)),
              ("authorize", lambda: w.authorized(j)),
              ("finish", lambda: w.finish(j, result(j), counted=True)),
              ("ack", lambda: w.posted(j, result(j)))]
    for key, step in phases:
        step()
        if key == during:
            break
    assert [name for name, _, _ in calls[:3]] == [m.BOOTSTRAP, m.STATE, m.FENCE]
    assert all(current == expected == 0 for _, current, expected in calls[:3])
    assert all(current == expected > 0 for _, current, expected in calls[3:])
    assert [n for n, _, _ in calls[3:]] == [m.STATE, m.FENCE] * (len(calls[3:]) // 2)
    assert len(calls) == 3 + 2 * [k for k, _ in phases].index(during)


@pytest.mark.parametrize("corrupt", [False, True])
def test_large_snapshot_has_server_checksum_and_pinned_readback(tmp_path, monkeypatch, corrupt):
    import base64
    from bmb_eval import enable_ledger as m

    crc32c = pytest.importorskip("google_crc32c")
    s, c = seeded(tmp_path)
    w = lanes(s, c)[0]
    before = s.bucket.live[m.FENCE]
    calls = []
    original = Blob.upload_from_string

    def inspect(self, data, **kwargs):
        if self.name == m.STATE:
            assert kwargs["if_generation_match"] == self.bucket.live[m.STATE][0]
            assert kwargs["checksum"] is None
            got = base64.b64decode(kwargs["crc32c_checksum_value"])
            assert got == crc32c.Checksum(data).digest()
            calls.append(len(data))
            if corrupt:
                data = data[:-1] + bytes([data[-1] ^ 1])
        return original(self, data, **kwargs)

    # Force the resumable path without allocating an 8 MiB fixture per assertion.
    assert m._MULTIPART_LIMIT == 8 << 20
    monkeypatch.setattr(m, "_MULTIPART_LIMIT", 8192)
    monkeypatch.setattr(Blob, "upload_from_string", inspect)
    if corrupt:
        with pytest.raises(LedgerError):
            w.reserve(job("a"))
        assert s.bucket.live[m.FENCE] == before
    else:
        assert w.reserve(job("a")) == "start"
        assert w.held() == ["a"]
    assert len(calls) == 1 and calls[0] > 8192

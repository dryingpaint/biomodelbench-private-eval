"""Ticket-bound intake for the optional deferred initial Enable handoff.

In a verified empty window, observe Hub inserts and the one normal commit
transition. Never rewrite client rows. Keep only IDs, states and fingerprints
inside the same Hub DB; do not export any arrival details. A mismatch stops
the handoff, not the client's write. Ordinary drains do not install this.
"""

import json
import re

from . import enable_lanes, enable_once, enable_shared as e, finish_reuse
from .blobs import manifest_id

_NAME = "enable_intake_v1"
_CLIENT = _NAME + "_client"
_CARRIED = "enable_pending_uploads_v2"
POLICY = "preserve-client-uploads-v2"
_PENDING = ("uploading", "uploading_final")
_NEXT = {"uploading": "queued", "uploading_final": "registered"}


def _require(ok):
    if not ok:
        raise ValueError("Enable intake changed; retain the hold and reconcile.")


def _schema(ticket):
    _require(type(ticket) is str and re.fullmatch("[0-9a-f]{32}", ticket))
    # Only a status change is expected. Even a transient rebind, withdrawal
    # or replacement with identical values must not count as a normal commit.
    same = " AND ".join(f"OLD.{name} IS NEW.{name}" for name in (
        "id", "task", "manifest_id", "agent", "split", "kind", "group_id", "created",
        "node_id", "assigned", "result", "rowid",
    ))
    edge = f"NEW.task='{e.TASK}'"
    old = f"OLD.task='{e.TASK}'"
    clean = "NEW.node_id IS NULL AND NEW.assigned IS NULL AND NEW.result IS NULL"
    commit = ("((OLD.status='uploading' AND NEW.status='queued') OR "
              "(OLD.status='uploading_final' AND NEW.status='registered'))")
    return {
        _NAME: f"CREATE TABLE {_NAME} (sid TEXT, state TEXT /* {ticket} */)",
        _CLIENT: f"CREATE TABLE {_CLIENT} (sid TEXT PRIMARY KEY, proof TEXT NOT NULL /* {ticket} */)",
        _NAME + "_new": (
            f"CREATE TRIGGER {_NAME}_new AFTER INSERT ON submissions WHEN {edge} BEGIN "
            f"INSERT INTO {_NAME} VALUES(NEW.id,CASE WHEN {clean} AND "
            "NEW.status IN ('uploading','uploading_final') THEN NEW.status END); END"
        ),
        _NAME + "_change": (
            f"CREATE TRIGGER {_NAME}_change AFTER UPDATE ON submissions WHEN {old} OR {edge} BEGIN "
            f"INSERT INTO {_NAME} VALUES(NEW.id,CASE WHEN {same} AND {commit} AND {clean} "
            "THEN NEW.status END); END"
        ),
        _NAME + "_drop": (
            f"CREATE TRIGGER {_NAME}_drop AFTER DELETE ON submissions WHEN {old} BEGIN "
            f"INSERT INTO {_NAME} VALUES(OLD.id,NULL); END"
        ),
    }


def policy(ticket):
    return enable_lanes.digest([POLICY, _schema(ticket)])


def install(db, ticket):
    _require(not db.execute(
        "SELECT 1 FROM submissions WHERE (task=? OR node_id=?) "
        "AND status NOT IN ('done','cancelled','registered')", (e.TASK, e.NODE),
    ).fetchone())
    for sql in _schema(ticket).values():
        db.execute(sql)
    _require(not observe(db, ticket))


def observe(db, ticket):
    """Return only validated post-boundary rows; clocks are not proof of arrival."""
    expected = _schema(ticket)
    _require(dict(db.execute(
        "SELECT name,sql FROM sqlite_master WHERE name IN (?,?,?,?,?)", tuple(expected),
    )) == expected)
    states = {}
    for sid, state in db.execute(f"SELECT sid,state FROM {_NAME} ORDER BY rowid"):
        _require(type(sid) is str and re.fullmatch(r"[\w-]{1,128}", sid, re.ASCII)
                 and state is not None)
        if sid not in states:
            _require(state in _PENDING)
        else:
            _require(_NEXT.get(states[sid]) == state)
        states[sid] = state
    outstanding = set(states)
    for row in db.execute(
        "SELECT id,status,task,agent,manifest_id,kind,split,assigned,node_id,result FROM submissions "
        f"WHERE id IN (SELECT sid FROM {_NAME}) OR (task=? "
        "AND status IN ('uploading','uploading_final','queued','assigned'))", (e.TASK,),
    ):
        sid, state, task, agent, mid, kind, split, *claims = row
        _require(sid in outstanding and state == states[sid] and task == e.TASK
                 and claims == [None, None, None] and (kind, split) == ("agent", "validation")
                 and type(mid) is str and re.fullmatch("[0-9a-f]{64}", mid) and int(mid, 16)
                 and type(agent) is str and agent.strip() and "\x00" not in agent
                 and not agent.startswith(enable_once.PREFIX))
        # Keep the original principal, including :score. The installed
        # dispatcher's exclusive lane-zero rule still owns final scoring.
        outstanding.remove(sid)
    _require(not outstanding)
    return states


def _client_proof(db, sid, *, settled=False, peers=False, legacy_group=False):
    """Bind all children of one Hub plan, never file contents or upload links."""
    row = db.execute(
        "SELECT s.group_id,s.agent,s.manifest_id,s.created,s.status,m.manifest "
        "FROM submissions s JOIN agents a ON s.agent=a.name JOIN manifests m ON m.id=s.manifest_id "
        "WHERE s.id=? AND s.task=? AND s.kind='agent' AND a.kind=s.kind",
        (sid, e.TASK),
    ).fetchone()
    _require(row and row[4] in (_NEXT.values() if settled else _PENDING))
    group, agent, mid, created, state, manifest = row
    _require(manifest_id(json.loads(manifest)) == mid)
    root = sid if group is None else group
    if legacy_group:
        _require(settled and type(group) is str and re.fullmatch(r"[\w-]{1,128}", group, re.ASCII))
    else:
        _require(type(root) is str and re.fullmatch(r"[0-9]{8}T[0-9]{6}Z-[a-f0-9]{8}", root))
    children = db.execute(
        "SELECT id,task,group_id,agent,manifest_id,created,status,kind,split,node_id,assigned,result "
        "FROM submissions WHERE id=? OR group_id=? ORDER BY id", (root, root),
    ).fetchall()
    _require(children and any(r[0] == sid for r in children))
    bindings = []
    for rid, task, gid, name, bundle, at, status, kind, split, node, assigned, result in children:
        _require(rid == (root if group is None else f"{root}-{task}"))
        _require((gid, name, bundle, at, kind, split) ==
                 (group, agent, mid, created, "agent", "validation"))
        if peers and task != e.TASK and state == "queued" and assigned is not None:
            # Other providers can recover a committed child while Enable is
            # held. A requeue clears the owner, not its last assignment time.
            _require(type(assigned) in (float, int) and 0 < assigned < float("inf"))
            _require(status in ("queued", "assigned", "done") and (node is None) == (status == "queued")
                     and (result is not None) == (status == "done"))
        else:
            _require(status == state and node is None and assigned is None and result is None)
        bindings.append((rid, task, gid, name, bundle, at, kind, split))
    _require(not db.execute("SELECT 1 FROM enable_lane_claims WHERE sid=?", (sid,)).fetchone())
    return enable_lanes.digest([state in ("uploading_final", "registered"), bindings])


def _plans(db, root):
    for table in (_CLIENT, _CARRIED):
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
            continue
        for sid, proof in db.execute(f"SELECT sid,proof FROM {table} WHERE sid IN (?,?)",
                                     (root, root + "-" + e.TASK)):
            yield table, sid, proof


def tracked(db, root):
    """A remaining sibling must not be treated as an unrelated upload."""
    return next(_plans(db, root), None) is not None


def _verify_commit(db, root, *, settled):
    """Across the cut, recheck the same complete client group under the commit writer lock."""
    try:
        rows = list(_plans(db, root))
        _require(len(rows) <= 1)
        for table, sid, proof in rows:
            _require(_client_proof(db, sid, settled=settled) == proof)
            if settled and table == _CARRIED:
                _require(db.execute(f"DELETE FROM {_CARRIED} WHERE sid=?", (sid,)).rowcount == 1)
    except (ValueError, TypeError, RecursionError):
        raise finish_reuse.Refused() from None


def check_commit(db, root):
    _verify_commit(db, root, settled=False)


def committed(db, root):
    _verify_commit(db, root, settled=True)


def remember_client(db, sid):
    """Called after all children of a checked upload plan were inserted, in the same transaction."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (_CLIENT,)).fetchone():
        return
    try:
        proof = _client_proof(db, sid)
    except (ValueError, TypeError, RecursionError):
        # Do not reject a client on the observer's behalf. Without the proof,
        # dispatch will still require a fully settled transfer.
        return
    db.execute(f"INSERT INTO {_CLIENT} VALUES (?,?)", (sid, proof))


def pending(db, states):
    """Only the client can commit a new upload. An intact plan needs no worker.

    A request sent before the cut, a manually inserted row, or another writer
    lacking the plan hook never counts as a verified continuing client.
    """
    unresolved = False
    pins = dict(db.execute(f"SELECT sid,proof FROM {_CLIENT}"))
    _require(pins.keys() <= states.keys())
    for sid, state in states.items():
        if sid in pins:
            _require(pins[sid] == _client_proof(db, sid, settled=state not in _PENDING, peers=True))
        elif state in _PENDING:
            unresolved = True
        elif db.execute("SELECT 1 FROM submissions WHERE id=? AND group_id IS NOT NULL", (sid,)).fetchone():
            # A legacy writer could have committed only the Enable child.
            # Never count an unverified family as a continuing client upload.
            _client_proof(db, sid, settled=True, peers=True, legacy_group=True)
    return unresolved


def finish(db, ticket):
    """Clear only the verified scratch journal, atomically with opening dispatch."""
    states = observe(db, ticket)
    _require(not pending(db, states))
    for name in _schema(ticket):
        if name not in (_NAME, _CLIENT):
            db.execute("DROP TRIGGER " + name)
    if any(state in _PENDING for state in states.values()):
        db.execute(f"DELETE FROM {_CLIENT} WHERE sid NOT IN "
                   "(SELECT id FROM submissions WHERE status IN ('uploading','uploading_final'))")
        db.execute(f"ALTER TABLE {_CLIENT} RENAME TO {_CARRIED}")
        _require({row[0] for row in db.execute(f"SELECT sid FROM {_CARRIED}")} ==
                 {sid for sid, state in states.items() if state in _PENDING})
        # A normal abandonment removes every child. If only one disappears,
        # retain the pin and refuse a partial commit of the remaining family.
        db.execute(f"CREATE TRIGGER {_CARRIED}_cleanup AFTER DELETE ON submissions "
                   "WHEN OLD.status IN ('uploading','uploading_final') BEGIN "
                   f"DELETE FROM {_CARRIED} WHERE sid=CASE WHEN OLD.group_id IS NULL THEN OLD.id "
                   f"ELSE OLD.group_id||'-{e.TASK}' END AND NOT EXISTS "
                   "(SELECT 1 FROM submissions WHERE group_id=OLD.group_id); END")
    else:
        db.execute("DROP TABLE " + _CLIENT)
    db.execute("DROP TABLE " + _NAME)

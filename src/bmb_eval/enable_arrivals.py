"""Ticket-bound intake for the optional deferred initial Enable handoff.

In a verified empty window, observe Hub inserts and the one normal commit
transition. Never rewrite client rows. Keep only submission ids and states
inside the same Hub DB; do not export any arrival details. A mismatch stops
the handoff, not the client's write. Ordinary drains do not install this.
"""

import re

from . import enable_lanes, enable_once, enable_shared as e

_NAME = "enable_intake_v1"
POLICY = "observe-validation-and-registration-v1"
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
        "SELECT name,sql FROM sqlite_master WHERE name IN (?,?,?,?)", tuple(expected),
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


def pending(states):
    return any(status in _PENDING for status in states.values())


def finish(db, ticket):
    """Clear only the verified scratch journal, atomically with opening dispatch."""
    _require(not pending(observe(db, ticket)))
    for name in _schema(ticket):
        if name != _NAME:
            db.execute("DROP TRIGGER " + name)
    db.execute("DROP TABLE " + _NAME)

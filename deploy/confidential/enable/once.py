"""The one-time Enable v7 decision format, not a bearer grant.

Only the independently verified execution of the reviewed owner job may
publish this record. Neither this encoding nor a handoff request is proof.
Do not put a person's name, Google identity or private payload in it.
"""
import json

from . import approve as kit, request

TTL = 86400
SCHEMA = "enable-conditional-approval/v1"


def encode(executor_sha256, issued_at):
    kit.require(kit.matches(executor_sha256, r"[a-f0-9]{64}")
                and int(executor_sha256[:32], 16) != 0
                and type(issued_at) is int and 0 < issued_at < 2**63 - TTL,
                "Invalid decision identity or clock")
    return kit.canonical(dict(
        schema=SCHEMA, action="approve-initial-once", nonce=executor_sha256[:32],
        executor_sha256=executor_sha256, issued_at=issued_at, expires_at=issued_at + TTL,
        project=kit.PROJECT, provider=kit.POOL + "/providers/attestation",
        node=request.NODE, task=request.TASK, v7_package_sha256=kit.V7,
        mode="initial-renewable-capable-validation", intake="standard-drain", slots=5,
        from_digest=kit.OLD, source=request.SOURCE, digest=request.DIGEST,
        provenance_sha256=request.PROOF,
    ))


def parse(raw):
    try:
        if type(raw) is bytes and 0 < len(raw) <= 1024:
            doc = json.loads(raw.decode("ascii"))
            if type(doc) is dict and raw == encode(doc.get("executor_sha256"), doc.get("issued_at")):
                return doc
    except (ValueError, RecursionError):
        pass
    raise ValueError("Unrecognized Enable decision.")

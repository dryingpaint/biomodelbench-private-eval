"""The exact non-secret Enable plan shared by the Hub and sealed workers.

This is a wire format, not evidence of authorization or attestation. In
particular a VM must not use a syntactically valid plan as an admission.
"""

import hashlib
import json
import re

from . import enable_shared as e

SETTING = "enable_pool:v1"
HISTORY = "enable_pool_history:v1"
# The first reviewed image can drain to one lane but cannot renew five.
# A matching, independently qualified successor build is also mandatory.
INITIAL_SOURCE = "0c476047594679963d8639f250d5460c294c11cc"
INITIAL_IMAGE = "sha256:b329369fd9952af94bc91c31886da3fb2c44c8744440e198bdf045b8fbe1a1ac"
# A missing marker cannot undo a witnessed transition. Use exactly the same
# predicate for release, legacy placement and legacy claim recovery.
PRESENT_SQL = (
    f"SELECT 1 FROM settings WHERE key IN ('{SETTING}','{HISTORY}') UNION ALL "
    "SELECT 1 FROM enable_lane_claims UNION ALL SELECT 1 FROM enable_lane_hello LIMIT 1"
)
_FIELDS = frozenset({
    "generation", "slots", "boots", "digest", "seed_generation", "seed_sha256", "source",
})


def _matches(value, pattern):
    return type(value) is str and re.fullmatch(pattern, value) is not None


def validate(obj):
    """Validate without coercion. One lane is a new pool release, never a legacy VM."""
    if not (
        type(obj) is dict
        and all(type(key) is str for key in obj)
        and (obj.keys() == _FIELDS or (
            obj.keys() == _FIELDS | {"parent_sha256"}
            and obj["slots"] == 5
            and _matches(obj["parent_sha256"], r"[0-9a-f]{64}")
            and obj["source"] != INITIAL_SOURCE and obj["digest"] != INITIAL_IMAGE
        ))
        and _matches(obj["generation"], r"[0-9a-f]{32}")
        and type(obj["slots"]) is int
        and obj["slots"] in (1, 5)
        and type(obj["boots"]) is list
        and len(obj["boots"]) == obj["slots"]
        and all(_matches(boot, r"[0-9a-f]{32}") for boot in obj["boots"])
        and len(set(obj["boots"])) == obj["slots"]
        and _matches(obj["digest"], r"sha256:[0-9a-f]{64}")
        and obj["digest"] != e.DIGEST
        # Match the partner kit's canonical positive signed 64-bit GCS generation.
        and _matches(obj["seed_generation"], r"[1-9][0-9]{0,18}")
        and int(obj["seed_generation"]) < 2**63
        and _matches(obj["seed_sha256"], r"[0-9a-f]{64}")
        and _matches(obj["source"], r"[0-9a-f]{40}")
        and obj["source"] != e.RELEASE["source"].rsplit("@", 1)[1]
    ):
        raise ValueError("Invalid Enable pool configuration.")
    return obj


def canonical(obj):
    return json.dumps(validate(obj), sort_keys=True, separators=(",", ":"))


def lineage(plans):
    """Check a complete, ordered chain, including generations with no jobs.

    This does not approve a release. Hub and provider each maintain their own
    record. A renewal is distinct from a fallback: same image and source, a
    commitment to the exact previous plan, and no reuse of any boot or ticket.
    """
    if not plans:
        raise ValueError("Missing Enable history.")
    seen = set()
    parent = None
    fingerprint = None
    for plan in plans:
        raw = canonical(plan)
        identities = [plan["generation"], *plan["boots"]]
        if len(set(identities)) != len(identities) or not seen.isdisjoint(identities):
            raise ValueError("Reused Enable identity.")
        seen.update(identities)
        if parent is None:
            if "parent_sha256" in plan:
                raise ValueError("Cannot bootstrap a renewal.")
        else:
            if parent["slots"] != 5 or any(
                parent[k] != plan[k] for k in ("seed_generation", "seed_sha256")
            ):
                raise ValueError("Inconsistent Enable history.")
            if plan["slots"] == 5 and (
                plan.get("parent_sha256") != fingerprint
                or plan["source"] != parent["source"]
                or plan["digest"] != parent["digest"]
            ):
                raise ValueError("Unbound Enable renewal.")
        parent = plan
        fingerprint = hashlib.sha256(raw.encode()).hexdigest()


def active(store):
    """Any marker (even null/malformed), claim or check-in fences legacy placement."""
    return bool(store.q(PRESENT_SQL, one=True))

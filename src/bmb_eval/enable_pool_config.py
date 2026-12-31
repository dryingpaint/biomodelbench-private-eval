"""The exact non-secret Enable plan shared by the Hub and sealed workers.

This is a wire format, not evidence of authorization or attestation. In
particular a VM must not use a syntactically valid plan as an admission.
"""

import json
import re

from . import enable_shared as e

SETTING = "enable_pool:v1"
# A missing marker cannot undo a witnessed transition. Use exactly the same
# predicate for release, legacy placement and legacy claim recovery.
PRESENT_SQL = (
    f"SELECT 1 FROM settings WHERE key='{SETTING}' UNION ALL "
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
        and obj.keys() == _FIELDS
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


def active(store):
    """Any marker (even null/malformed), claim or check-in fences legacy placement."""
    return bool(store.q(PRESENT_SQL, one=True))

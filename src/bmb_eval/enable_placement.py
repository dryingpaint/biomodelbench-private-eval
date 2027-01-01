"""Build, but never submit, an isolated Enable v7 placement after a verified cut.

The plan is a snapshot, not a launch permit. The operator must separately
qualify the physical VMs, approval, capacity and retirement of the entire
predecessor generation. Neither a silent heartbeat nor a missing name suffices.
"""

from . import enable_arrivals, enable_lanes, enable_once, enable_pool_config as pool, enable_shared as e
from . import scorer_drain as cut, sealed_launcher as vm

_ZONES = tuple(zone for zone, model in vm.PLACES if model == "FLEX_START")


def _configuration(store, db, *, intake=None):
    # The placement lock excludes admission and a new cut. BEGIN IMMEDIATE
    # also keeps the settings snapshot fixed while the independent Hub reads
    # check the current binding, gates and generation.
    _, config = cut._pool_origin(db)
    row = db.execute("SELECT value FROM settings WHERE key='confidential'").fetchone()
    sealed = enable_lanes._loads(row[0]) if row else None
    if (not config or not isinstance(sealed, dict) or not sealed
            or config["generation"] != cut.generation(store, e.NODE)
            or cut.placement_blocked(store, e.NODE)
            or db.execute("SELECT 1 FROM settings WHERE key=?",
                          (cut.CUT + config["generation"],)).fetchone()):
        raise ValueError("Unreleased Enable pool generation.")
    tasks, nodes = [e.TASK], [e.NODE]
    cut._scope(db, tasks, nodes)  # original edge only, no transfer or one-shot lease
    cut._binding(db, tasks, nodes)  # exact contract, v7 package, pointers, history, VPC
    arrivals = None
    if intake is not None:
        if intake != config["generation"]:
            raise ValueError("Unexpected intake generation.")
        arrivals = enable_arrivals.observe(db, intake)
    cut._pool_obligations(db, arrivals=arrivals)
    active, _ = cut._claims(db, tasks, nodes)
    if active or enable_lanes.reconciled(db) is not True:
        raise ValueError("Unresolved Enable handoff.")
    # A late plan must never re-create any lane of a fleet that already
    # checked in or claimed work, even if every receipt is now complete.
    if db.execute(
        "SELECT 1 FROM enable_lane_claims WHERE generation=? "
        "OR boot IN (SELECT value FROM json_each(?, '$.boots')) UNION ALL "
        "SELECT 1 FROM enable_lane_hello WHERE config_sha256=? LIMIT 1",
        (config["generation"], pool.canonical(config), enable_lanes.digest(config)),
    ).fetchone():
        raise ValueError("This Enable pool generation has already been used.")
    cut._retired_launch(db)
    return config


def plan(store, *, zones=None, _intake=None):
    """Return one non-executable VM specification per lane, in lane order.

    An explicit zone list must cover all lanes. No retry, Spot fallback, worker
    substitution, credential lookup, cloud operation or Hub mutation occurs.
    A one-lane rollback requires a fresh released configuration too.
    """
    with cut.placement_lock(store, e.NODE), store.tx() as db:
        try:
            config = _configuration(store, db, intake=_intake)
        except (ValueError, KeyError, AttributeError, TypeError, RecursionError):
            raise ValueError("Enable pool placement blocked; verify release and binding.") from None
        return _specifications(config, zones)


def _specifications(config, zones):
    """Render only; independent template review never grants placement."""
    slots = config["slots"]
    if zones is None:
        zones = tuple(_ZONES[i % len(_ZONES)] for i in range(slots))
    elif type(zones) is list:
        zones = tuple(zones)  # Do not allow a later edit to rebind a checked lane.
    if (type(zones) is not tuple or len(zones) != slots
            or any(type(z) is not str or z not in _ZONES for z in zones)):
        raise ValueError("Expected one approved Enable Flex-start zone per lane.")
    generation = config["generation"]
    successor = {
        **e.ACTIVE,
        "digest": config["digest"],
        "image": e.RELEASE["image"].rsplit("@", 1)[0] + "@" + config["digest"],
        "source": e.RELEASE["source"].rsplit("@", 1)[0] + "@" + config["source"],
    }
    pointers = {
        **e.POINTERS,
        "digest": config["digest"],
        "BMB_NODE_ID": e.NODE,
        "BMB_ENABLE_POOL": pool.canonical(config),
        "BMB_SCORER_GENERATION": generation,
    }
    result = []
    for lane, zone in enumerate(zones):
        body = vm.instance_body(
            f"bmb-enable-v7-{generation}-{lane}", zone, "FLEX_START", e.PROJECT,
            successor, {**pointers, "BMB_ENABLE_LANE": str(lane)},
            enable_once.NETWORK, enable_queue=True,
        )
        result.append({"project": e.PROJECT, "zone": zone, "lane": lane, "body": body})
    return result

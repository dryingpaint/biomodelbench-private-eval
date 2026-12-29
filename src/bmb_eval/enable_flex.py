"""One bounded Flex-start insert after the caller has consumed the unique launch slot."""
import re
from collections.abc import Callable

from . import enable_shared as e

RUN_SECONDS = 10_800


def start_once(network: str | None, zone: str, authorize: Callable[[], bool]) -> dict:
    from . import sealed_launcher as vm

    model = "FLEX_START"
    if type(zone) is not str or (zone, model) not in vm.PLACES:
        raise ValueError("Unapproved Flex-start placement.")
    if not callable(authorize):
        raise ValueError("Missing Flex-start authorization check.")
    if network is not None and (type(network) is not str
                                or not re.fullmatch(r"[a-z]([-a-z0-9]{0,61}[a-z0-9])?", network)):
        raise ValueError("Invalid network setting.")

    name = vm.instance_name(e.NODE)
    base = f"{vm.API}/projects/{e.PROJECT}/zones"
    endpoint = f"{base}/{zone}/instances"
    failure = "Flex-start preflight failed; no insert attempted."
    try:
        body = vm.instance_body(name, zone, model, e.PROJECT, e.ACTIVE,
                                {**e.POINTERS, "BMB_NODE_ID": e.NODE}, network)
        body["scheduling"].update(maxRunDuration={"seconds": str(RUN_SECONDS)},
                                  instanceTerminationAction="DELETE")
        if vm._project() != e.PROJECT:
            raise ValueError
        for candidate in dict.fromkeys(z for z, _ in vm.PLACES):
            probe = vm._enable_probe(f"{base}/{candidate}/instances/{name}")
            if not probe or probe.get("error", {}).get("code") != 404:
                raise ValueError

        if authorize() is not True:
            raise ValueError
        failure = "Flex-start insert unconfirmed; do not retry."
        initial = vm._call("POST", endpoint, body)
        # One reservation can use the whole capacity window. Poll that operation
        # for two minutes beyond it, without submitting a replacement.
        done = vm._enable_wait(initial, zone, timeout=vm.FLEX_WAIT_S + 120)
        if (not vm._enable_operation(initial, done, "insert", f"{endpoint}/{name}")
                or any(k in part for part in (initial, done)
                       for k in ("error", "httpErrorStatusCode", "httpErrorMessage"))):
            raise ValueError
        target = vm._target({"zone": zone, "id": done.get("targetId")})
        if target:
            return {"zone": zone, "name": name, "model": model,
                    "place": vm.PLACES.index((zone, model)), **target}
    except Exception:
        # Cloud failures can include provider details. Never propagate their text.
        pass
    raise ValueError(failure)

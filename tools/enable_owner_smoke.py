"""Run on stdin in the offline, unprivileged CPU image. No production entrypoint."""
import os
from pathlib import Path
import platform
import sys


def _offline(event, args):
    if event.startswith("socket."):
        raise RuntimeError("The offline packaging check must not access the network.")


def check():
    if not (__debug__ and sys.flags.isolated and sys.dont_write_bytecode
            and sys.platform == "linux" and platform.machine() == "x86_64"
            and os.geteuid() == os.getegid() == 65532):
        raise RuntimeError("Expected the isolated non-root Linux owner image.")
    sys.addaudithook(_offline)
    from deploy.confidential.enable import invocation, once, owner_job, provider_io, release_mail

    root = Path("/usr/local/lib/python3.12/site-packages/deploy/confidential/enable")
    for folder in (root.parent.parent, root.parent, root):
        assert folder.stat().st_mode & 0o777 == 0o555
        assert os.access(folder, os.R_OK | os.X_OK)
    files = list(root.glob("*.py"))
    assert len(files) == 10
    assert all(p.stat().st_mode & 0o777 == 0o444 for p in files)
    for module in (invocation, once, owner_job, provider_io, release_mail, owner_job.kit):
        path = Path(module.__file__)
        assert path.resolve().parent == root and path.stat().st_mode & 0o777 == 0o444
    assert callable(owner_job.kit.build_verifier())
    assert callable(provider_io.Provider) and callable(release_mail.ReleaseMail)
    # These deliberately expired, fabricated bytes never leave the process.
    decision = once.parse(once.encode("a" * 64, 1))
    assert decision["slots"] == 5 and decision["expires_at"] == 86401
    # The owner must not be runnable as a bare container or on a retry.
    for environment in ({}, dict(CLOUD_RUN_JOB=invocation.JOB,
                                  CLOUD_RUN_EXECUTION=invocation.JOB + "-fixture",
                                  CLOUD_RUN_TASK_COUNT="1", CLOUD_RUN_TASK_INDEX="0",
                                  CLOUD_RUN_TASK_ATTEMPT="1")):
        try:
            owner_job._environment(environment)
        except ValueError:
            continue
        raise AssertionError("Unexpected owner environment admitted.")
    print("PASS: CPU package, imports, five-slot format and refusal checks; no cloud execution.")


if __name__ == "__main__":
    check()

# Separate Enable-owned executor, never the worker or a release instruction.
# Authorized operator only: clean reviewed repository root, Linux/amd64.
# The base pins Debian's system OpenSSL too; check it below, do not fetch a fallback.
FROM docker.io/library/python:3.12-slim@sha256:a6e34c598f2467ed0e9a8d349809fcd8b5c603269512df273a0bb1784edc11b1

COPY deploy/confidential/enable/owner-requirements.lock /tmp/owner-requirements.lock
RUN python -I -B -m pip --isolated --disable-pip-version-check install \
        --no-cache-dir --no-compile --require-hashes --only-binary=:all: \
        -r /tmp/owner-requirements.lock \
 && python -I -B -m pip --isolated --disable-pip-version-check check

# -I ignores PYTHONPATH and the working directory. Install the reviewed namespace
# and the adjacent signature verifier in system site-packages. No other sources.
COPY --chmod=0444 deploy/confidential/enable/approve.py \
    deploy/confidential/enable/cloud_observe.py \
    deploy/confidential/enable/invocation.py \
    deploy/confidential/enable/once.py \
    deploy/confidential/enable/owner_job.py \
    deploy/confidential/enable/provider_io.py \
    deploy/confidential/enable/release_mail.py \
    deploy/confidential/enable/request.py \
    deploy/confidential/enable/start.py \
    deploy/confidential/enable/verify_build.py \
    /usr/local/lib/python3.12/site-packages/deploy/confidential/enable/

# COPY --chmod can also strip traversal from directories that BuildKit
# creates for the namespace. Restore read/search on just these directories;
# keep all Python sources read-only and non-executable for the job.
RUN chmod 0555 /usr/local/lib/python3.12/site-packages/deploy \
    /usr/local/lib/python3.12/site-packages/deploy/confidential \
    /usr/local/lib/python3.12/site-packages/deploy/confidential/enable

USER 65532:65532
# Import only. No credentials, API calls or execution during build.
RUN /usr/bin/openssl version \
 && python -I -B -c "import os, platform, shutil; \
from google.auth import compute_engine; \
from google.auth.transport.requests import AuthorizedSession; \
from google.cloud.storage import Client; \
from deploy.confidential.enable import owner_job, provider_io, release_mail; \
assert platform.machine() == 'x86_64' and os.geteuid() != 0; \
assert shutil.which('openssl', path=os.defpath) and callable(owner_job.kit.build_verifier())"

ENTRYPOINT ["python", "-I", "-B", "-m", "deploy.confidential.enable.owner_job"]

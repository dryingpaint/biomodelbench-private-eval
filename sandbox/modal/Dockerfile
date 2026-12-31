# Sandbox image for the Modal backend (sandbox.backend: modal, src/bmb_eval/modal_backend.py).
#
# sandbox/Dockerfile's base image, entrypoints and package versions, plus tabix, samtools and
# the genomics packages of sandbox/modal/requirements.txt. A separate image, so changing
# those doesn't change the providers' image and its stamp.
#
# Built in the evaluation Modal environment by `bmb-eval modal-deploy`. The id
# Modal gives the built image is part of the Modal node's approved fingerprint.
#
# No USER line: on Modal the trusted launcher (bmb_eval.modal_entry) starts as
# root, then runs each stage as uid 65534 with no capabilities, no new privileges,
# and process, file and memory limits.
FROM docker.io/library/python:3.12-slim@sha256:a6e34c598f2467ed0e9a8d349809fcd8b5c603269512df273a0bb1784edc11b1

ARG DEBIAN_SNAPSHOT=20261015T000000Z
RUN printf 'Types: deb\nURIs: http://snapshot.debian.org/archive/debian/%s\nSuites: trixie trixie-updates\nComponents: main\nSigned-By: /usr/share/keyrings/debian-archive-keyring.pgp\n\nTypes: deb\nURIs: http://snapshot.debian.org/archive/debian-security/%s\nSuites: trixie-security\nComponents: main\nSigned-By: /usr/share/keyrings/debian-archive-keyring.pgp\n' \
      "$DEBIAN_SNAPSHOT" "$DEBIAN_SNAPSHOT" > /etc/apt/sources.list.d/debian.sources \
 && apt-get -o Acquire::Check-Valid-Until=false update \
 && apt-get install -y --no-install-recommends libgomp1 libxrender1 libxext6 g++ tabix samtools \
 && rm -rf /var/lib/apt/lists/*
COPY sandbox/modal/requirements.lock /tmp/requirements.lock
RUN pip install --no-cache-dir --require-hashes --no-deps -r /tmp/requirements.lock \
 && rm /tmp/requirements.lock

COPY src/bmb_eval /opt/bmb/bmb_eval
RUN python -I -B /opt/bmb/bmb_eval/compiler_smoke.py cpu
ENV PYTHONPATH=/opt/bmb PYTHONDONTWRITEBYTECODE=1 PIP_NO_INDEX=1 \
    HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1
WORKDIR /tmp

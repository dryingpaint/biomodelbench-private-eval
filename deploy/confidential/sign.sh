#!/usr/bin/env bash
# Sign a sealed-node release with BioModelBench's release key (Cloud KMS, never exported).
#   deploy/confidential/sign.sh <image@sha256:digest>
# Providers whose key rule trusts this key (the rule connect-confidential writes when the hub
# publishes --signing-key) accept a signed release without a new approval. Sign only images
# that build.sh built from a public commit and that passed precheck.py.
# Needs cosign v2 (v3 writes a format Confidential Space doesn't read):
#   go install github.com/sigstore/cosign/v2/cmd/cosign@v2.4.3
set -euo pipefail
IMG="${1:?image@sha256:digest}"
case "$IMG" in *@sha256:*) ;; *) echo "give the image by digest" >&2; exit 2 ;; esac
PROJECT="${PROJECT:-biomodelbench}"
COSIGN="${COSIGN:-cosign}"
"$COSIGN" version 2>/dev/null | grep -q 'GitVersion: *v2\.' || { echo "needs cosign v2 (see above)" >&2; exit 2; }
PEM="$(mktemp)"
gcloud kms keys versions get-public-key 1 --key sealed-node --keyring bmb-release --location global \
  --project "$PROJECT" --output-file "$PEM"
# Confidential Space reads the algorithm and public key from these annotations.
PUB="$(openssl base64 < "$PEM" | tr -d '[:space:]' | sed 's/[=]*$//')"
FP="$(openssl pkey -pubin -in "$PEM" -outform DER | openssl sha256 | awk '{print $NF}')"
# The payload is cosign's (simple signing, with the annotations); the signature is made by Cloud
# KMS through gcloud (the operator's own login), then attached where cosign keeps signatures.
WORK="$(mktemp -d)"
"$COSIGN" generate "$IMG" -a dev.cosignproject.cosign/sigalg=ECDSA_P256_SHA256 \
  -a "dev.cosignproject.cosign/pub=$PUB" > "$WORK/payload.json"
gcloud kms asymmetric-sign --version 1 --key sealed-node --keyring bmb-release --location global \
  --project "$PROJECT" --digest-algorithm sha256 --input-file "$WORK/payload.json" --signature-file "$WORK/sig"
openssl base64 -A < "$WORK/sig" > "$WORK/sig.b64"
# Check before attaching: the signature verifies with the release public key.
openssl dgst -sha256 -verify "$PEM" -signature "$WORK/sig" "$WORK/payload.json" >/dev/null
"$COSIGN" attach signature --payload "$WORK/payload.json" --signature "$WORK/sig.b64" "$IMG"
echo "signed $IMG"
echo "publish with: --signing-key ECDSA_P256_SHA256:$FP --signed-repo ${IMG%@*}"

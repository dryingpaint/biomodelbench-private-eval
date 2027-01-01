# Sealed node (confidential computing)

The provider keeps the key, and BioModelBench runs the machine. The
provider's data is encrypted with their own Cloud KMS key in their own
bucket. Google releases that key only to a Confidential Space VM that proves,
through hardware attestation, that it runs the exact image the provider
approved, in production mode (debugging off). We own the VM but can't read
its memory or log into it.

```
provider project                         biomodelbench
  encrypted task + data  ◄── read ─────  Confidential Space VM, 1x H100 (TDX, GPU CC mode)
  KMS key  ◄── attested token ─────────    sealed-node image sha256:X
  rule: digest X, debug off, our SA        unseals into tmpfs, sandboxes every stage,
  quotas/finals, encrypted  ◄── write ──    posts only gated scores to the hub
```

## Pieces

| | |
|---|---|
| Provider command | `curl -fsSL https://eval.biomodelbench.org/confidential.sh \| sh -s -- CODE --data FILE --project PROJECT` (`bmb-eval connect-confidential`). It checks and splits the data locally, shows the approval screen (with the image digest and its source commit), creates the key, bucket and attestation rule, and uploads only ciphertext. |
| Sealed node | `src/bmb_eval/confidential.py` (`confidential-node`) |
| Sandbox | `BwrapSandbox` in `src/bmb_eval/sandbox.py`: bubblewrap as an unprivileged user, no network, minimal filesystem, read-only root, plus a seccomp filter blocking escape-prone kernel interfaces (user namespaces, mount, ptrace, bpf, io_uring, userfaultfd, keyrings, modules). gVisor isn't used here because it can't reach the GPU inside Confidential Space. |
| Image | `Dockerfile`, built from a public commit by `build.sh` with Cloud Build's signed SLSA provenance. Base image pinned by digest, Debian by snapshot, Python by hash (`requirements.lock`). |
| Provider check | `curl -fsSL https://eval.biomodelbench.org/verify-image.sh \| sh`: checks Google Cloud Build's signature on the SLSA v1 provenance (with Google's published key), and that it binds the approved digest to the published commit |
| Start on demand | The hub (`bmb-hub serve --launch-sealed`, `src/bmb_eval/sealed_launcher.py`) creates the node's VM when its tasks have queued jobs and it's offline. Confidential a3-highgpu-1g comes only as **Flex-start** or **Spot**, so the hub tries Flex-start first: the request waits for capacity (20 min), and once running the VM isn't preempted (up to 3 days). Spot is the fallback. It rotates through us-central1-a, us-east5-a and europe-west4-c. If a Spot VM is reclaimed mid-job, the hub re-queues the job and the restarted node drops what it lost (no quota or final used). The node exits when idle (`BMB_IDLE_EXIT_S`), and the VM stops. Manual start: `bmb-hub confidential-launch <node>`. |
| Network | `network.sh` makes the VPC sealed VMs start on (`bmb-hub confidential-network bmb-sealed`): no public address, no inbound connections, outbound HTTPS only to the hub and Google's APIs, denied connections logged. Models have no network at all (the sandbox). This limits what a sandbox escape or a bug in the node could reach; it is ours to configure, not part of what a provider's key attests. Google's APIs include every Cloud Storage bucket: narrowing that takes VPC Service Controls (an organization). A dedicated pilot project keeps its own network. |
| Status | No logs in production (`log_redirect=debugonly`). The node reports fixed status fields to the hub (`bmb-hub status`). |
| Final limits | Tasks set `final_limits_sealed` (e.g. `gpus: 1, max_bundle_gb: 80`) for this node; providers' own machines keep `final_limits`. |
| Self-test | `ENV_FILE=none ./launch.sh h100` runs every sandbox attack on synthetic data, on the debug image with logs. |

## Operator

```bash
deploy/confidential/build.sh <commit>                  # build + provenance (commit must be pushed)
# Before publishing: the self-test on every connected provider's task folder (contract.yaml +
# score.py in a tasks/ folder), in the new image, on any Linux machine with docker:
#   docker run --rm --privileged -v <dir with precheck.py and tasks/>:/precheck --entrypoint python3 \
#     <image@digest> /precheck/precheck.py
# Publishing makes every provider on the shared image re-approve, so a failure found after it
# costs them another round (2026-12-04: the synthetic self-test passed, RedQueenBio's 8-CPU task didn't).
deploy/confidential/sign.sh <image@digest>             # sign with the release key (Cloud KMS; cosign v2)
bmb-hub confidential-image <image@digest> --workload-sa bmb-cs-workload@biomodelbench.iam.gserviceaccount.com \
    --gpu-preview --source <repo@commit> --provenance provenance.json \
    --signing-key ECDSA_P256_SHA256:<fingerprint printed by sign.sh>
# Providers approve one digest by default and keep running the image they approved until they
# re-run their connect command. Providers whose rule trusts the release key (connected with
# --auto-update, or between 2026-12-06 and the change of default) run it with no new approval.
bmb-hub status                                         # node status, launches
```

## Limits

### Large provider cohorts

The pilot is opt-in at both ends. After verifying the new image and its
provenance, the operator uses `confidential-image --for-task TASK --stream-bundles
--pilot-project DEDICATED_PROJECT`. Streaming defaults to Format v2. Add
`--bundle-format 3` to select sharded uploads on a v3-capable image.
Once scoped, old clients cannot claim the enrollment.
If only receiving data, use `--upload-only` instead of `--pilot-project`. This
still requires an official digest and provenance, a fresh isolated enrollment
namespace, and the provider's approval. Manual and automatic evaluation launches
are disabled. Enable dedicated compute separately after testing the scoring path.

For an enrolled, reviewed Atlas export adapter, the provider adds
`--atlas-mapping /path/to/mapping.csv` to the usual sealed command and passes the
unmodified export directory as `--data`. The installer creates an enrollment-specific
local directory, checks signed image provenance, validates and converts the export
in private local scratch, and asks for approval. Only normalized encrypted data
is uploaded. No separate script, manual file conversion or second connect code.
Global streaming publication is refused. The pilot's scoped
`/v1/confidential?task=TASK` must advertise bundle format 2 or 3 and the matching
task. The default configuration and provenance are not overwritten. Keep the
existing images available. No bucket migration, provider reapproval or worker
restart is required for existing connections to keep their default configuration.

The pilot provider uses a fresh installation directory and `--require-streaming`
on its unclaimed connect code. The hub refuses to repurpose a bound node or
bind other tasks to the dedicated node. The provider provisions its own
enrollment-specific bucket, KMS key ring and workload-identity pool, distinct
from all legacy resources even within the same project. The dedicated bucket
retains prior object generations. Never point this rollout at an existing
provider bucket, rebind another provider's IAM, or move old data.

To run pilot jobs also specify an operator-approved, **separate**
`--pilot-project` with its own H100 quota, networking and workload service
account. Neither manual nor automatic pilot launches fall back to the default
hub project's GPU. Without dedicated compute the pilot cannot run evaluations.

**Legacy single-worker instructions only.** For the separate five-worker
candidate see the [supervised v7 procedure](../../docs/enable-guided-swap.md).
Do not combine it with the v6 switch or idle override below.

**Existing Enable v6 enrollment only:** once this launcher is deployed, run
`PROJECT=biomodelbench deploy/gcp/hub enable-shared-scoring check` to check the
registered binding without changing it. After the synthetic H100 scoring test
passes, replace `check` with `activate` to enable dispatch on the shared H100.
`pause` prevents a running worker from claiming another job (including a family
sibling); work claimed before pause may finish and report its result. No reconnect,
upload, IAM edit or change to the sealed image is part of this switch.
The hub verifies the original task, node, image, workload account, provider key,
bucket, namespace and v6 enrollment. Its VM starts whether or not other
providers' work is waiting: the project has H100 quota for several. Other enrollments retain their existing compute rules.

Format v2 uses libsodium secretstream (XChaCha20-Poly1305)
with 4 MiB records, the task as associated data and a required authenticated
final record. One GCS object contains the KMS-wrapped data key and ciphertext;
an incomplete replacement is not published as a new object. Readers pin
the object generation, unpack into fresh enclave tmpfs, check completion,
and only then expose task/data paths to the worker. The new reader also
accepts existing AES-GCM bundles. The client needs local temporary disk for
one encrypted copy (`TMPDIR` may be set); use the same **prepared** folder on
retry. A new invocation may reseal/retransfer; no cross-invocation resume guarantee.

Format v3 packs each split into shards of up to 64 MiB before zstd compression
and XChaCha20-Poly1305 encryption. The client uploads a bounded number of shards
concurrently and publishes the encrypted manifest after every shard succeeds.
The worker pins that manifest generation, verifies the shards and extracted file
hashes in tmpfs, and loads held-out inputs when it claims the first test job.
An interrupted upload can leave unreferenced ciphertext in the provider bucket.

Stream-enabled H100 workers get a 96 GiB tmpfs ceiling and a 45-minute idle
window. The hub operator can override the window with a positive number of seconds
in `BMB_STREAM_IDLE_EXIT_S`. The client declines
cohorts above 88 GiB of uncompressed task/data files (leaving reserve for
the node), or fixed-vector outputs guaranteed to exceed the task budget.
Confirm inference, compressor scratch, memory, scorer timeout and prediction
limits separately: a successful upload is not a successful evaluation.

**Single-worker idle setting only.** The reviewed five-worker templates
require 2,700 seconds. Do not change them using this override.
For repeated submissions to the approved shared Enable worker, an operator can
opt in to a longer idle window on the Hub service with `BMB_ENABLE_IDLE_EXIT_S`
(whole seconds, e.g. `28800` for 8 hours). Leave it unset unless extra idle GPU
time and retention have been approved. Values no larger than the normal streaming
window, malformed values, or values above 8 hours use the ordinary window.
It affects future automatic placements for that exact enrollment (including
finals) while configured, not a running worker, a manual launch, the one-shot
baseline, or any other provider. It never shortens a longer streaming default.
Decrypted data already loaded in the protected worker stays in memory for its
lifetime. Each completed job resets the idle timer; this is **not** a total
spending or data-retention cap.
Remove the setting for future placements to revert. An idle worker can still
be preempted. This avoids another cold start for nearby submissions; it neither
accelerates inference nor increases concurrency.

Offline load probe (synthetic only, needs about 56 GiB free):
`python deploy/confidential/probe/large_bundle.py --gib 24`.
Before rollout, run the same workflow against the simulator provider in GCP
on the **production attested** digest, with a fresh key, a validation run and
a held-out final. Check an existing connection still launches its approved digest.

- **GPU Confidential Space is a Google preview** (`EXPERIMENTAL` image).
  Providers opt in, and their rule then also requires the H100 to attest
  confidential mode.
- **One H100 per sealed node.** Finals go up to ~70B parameters at 8-bit.
- **Quota.** Preemptible (Spot/Flex-start) H100 quota is approved
  in us-central1, us-east5 and europe-west4: 16 per region since 2026-12-30, so
  every provider's node can run at once. On-demand doesn't exist for this
  machine type.
- **Trust.** Providers trust Intel TDX, NVIDIA H100 CC, Google's Confidential
  Space image, and the code at the commit they verify.

Test history: the probe (`probe/`) and an end-to-end run on a sealed H100
with a simulated provider (`bmb-provider-sim-1014`).
- Key release was refused for an unapproved digest, the debug image, and a
  GPU preview image without the provider's opt-in.
- 13/13 sandbox attacks were contained.
- Validation and a GPU final were scored without the data ever leaving
  sealed memory.

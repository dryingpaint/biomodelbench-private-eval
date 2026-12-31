# Enable v7: one owner action, one supervised cutover

**Release candidate, not a live switch.** This is only for the initial transition
from the original Enable worker to five isolated workers. Use it *instead of*
the two manual edits, not alongside them. No enrollment, data upload, client
change, score change or new permissions. The existing validation limit is
shared; finals, tests and baselines are exclusive. The worker still has a finite
lifetime. There is no claim of a fivefold speedup.

## Enable administrator

Wait for the agreed window and a **live confirmation from the BMB operator**
that active work has finished, new claims are paused, and the authenticated
private relay and independent checks are current. Use only the independently
reviewed one-line command supplied for that window. No installer, archive,
folder management, copy of the dataset or new enrollment is required.

Use a trusted local Python 3.11+, system OpenSSL and Google Cloud CLI on
macOS or Linux, your own signed-in administrator account and a normal
interactive terminal. Do not use impersonation, configuration overrides or
a forwarded command from a third party. Confirm the release independently.
Enter the independently verified review and frozen encrypted-state hashes,
check the displayed account, project and image change, then type the displayed
challenge only while the exclusive change freeze and both approvals are
in force. Never share credentials, keys, data or logs.

This creates a small configuration file, checks the stored bytes, replaces the
single approved image digest, checks Google's operation and reads back the
result. IAM has no conditional edit here: **no concurrent changes**. It does
not upload the dataset or start workers. Only the final nonsecret
`swap-completion.json` is for the agreed authenticated relay to BMB. Do not
send the folder. Wait for BMB to confirm all five are ready before lifting the
freeze. On any error or silence, keep all files and the freeze; do not rerun,
delete, revert or restart anything. Both operators must reconcile.

## BMB operator: prerequisites, not defaults

1. Complete the independent approvals and checks in the
   [release protocol](enable-pool-release.md). Qualify the exact signed build,
   confidential capacity, placement, parity, existing limits and one-lane
   recovery before draining. The worker source stays at
   `0c476047594679963d8639f250d5460c294c11cc`; the reviewed admin helper is
   from `e07e97afc83a5cb72d5f941bdb7547287b010a68`. The new tools are not
   part of that image and are not loaded in the normal Hub or worker.
2. Provide an approved, independently authenticated delivery channel for
   just the final receipt, a revocable change authority, and the one-use
   placement transport described below. Prove exact readiness and failure
   handling first. **None is configured by this PR.** An unsigned file,
   shared folder, hash, permissive callback, cloud upload or worker ping is
   never authority. Do not mount provider storage or add a public endpoint.
3. Under the separate change grant, use the existing targeted drain. Let
   assignments finish, retire the old writers and reconcile charge history,
   incomplete deliveries and pending launches. Keep queued work and all agent
   IDs intact. Freeze the three original object generations. Only Enable
   checks the frozen ciphertext locally. Only the nonsecret pins are needed.
4. Create the exact window packet specified by `approve.py --instructions`.
   Include the unmodified reviewed `approve.py`, `observe.py`, `verify_build.py`,
   this `swap.py`, the pinned public `provenance.json` and the **fresh** four
   files `enable-pool-v1.json`, `review.json`, `retirement.json`,
   `readiness.json`. Authenticate retirement and readiness against the actual
   Hub fingerprint and plan. Confirm the release and review hashes through
   the trusted channel, never from an unverified download.
5. The approved operator service invokes `tools.enable_handoff.arm` on the
   actual drained store with the reviewed fingerprint, ticket, configuration,
   hashes, explicit zones and expiry no later than either approval or review.
   It calls `tools.enable_exchange.watch` once with that request, the private
   absolute inbox path, authority and transport. Provision an empty 0700
   ticket directory before starting. Check status is `polling` and the
   channel is ready before inviting the owner. Require synchronized clocks.
   Begin promptly: the receipt has 120 seconds to admission, the start window
   is at most 15 minutes, and total approval at most one hour including boot.
6. The delivery service must automatically mirror exactly the completed
   receipt, via an atomic private file (0600) at
   `<inbox>/<ticket>/swap-completion.json`. It must independently attest
   origin and bytes. Never copy local start/create checkpoints. No operator
   clicks after the owner swap are needed **when these integrations are armed**.
   The change authority must validate the actual provider readback and
   withdrawal status on each phase and hold a continuous lease through commit.
7. Verify the generation, five attested identities, actual routing on
   authorized ordinary validations, original result acknowledgments and
   shared quota. Check service lifetime and an approved successor path.
   Do not start jobs to test the handoff. Never lift a separate H&E launch
   hold. A client can continue submitting during the cut; scoring can pause.

## Failure boundary

The operator service supplies the interfaces in `tools/enable_exchange.py`,
`tools/enable_handoff.py` and `tools/enable_place_once.py`. No default authority,
launcher, credentials or relay are included. The real transport must bind all
zones, worker and operation identities, the exact VM bodies and expiry; make a
durable one-use reservation before placement; verify physical attestation and
readiness; and respect the same fence on every action. The tests use fakes.

Before release, the original drain holds. In the same transaction that commits
the reviewed generation, a persistent Enable-only assignment barrier replaces
those holds. It stays closed through placement, including after process loss.
Only a verified five-worker handoff with five fresh matching Hub check-ins
and current authority can remove it. Inspect `enable_handoff.status` for the
last durable stage, not permission to retry. If the installation is partial
or uncertain, freeze and reconcile; do not remove the barrier manually.
The separate five-to-one recovery requires a new cut, ledger reconciliation
and grant. It is not a generic rollback for abandoned installation.

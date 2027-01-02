# Enable v7: one owner action, one supervised cutover

**Release candidate, not a live switch.** This is only for the initial transition
from the original Enable worker to five isolated workers. Use it *instead of*
the two manual edits, not alongside them. No enrollment, data upload, client
change, score change or new permissions. The existing validation limit is
shared; finals, tests and baselines are exclusive. The worker still has a finite
lifetime. Any later generation requires a separate supervised renewal.
Five workers can evaluate separate validation jobs, not speed up inference
inside one job. No throughput improvement is claimed from the signature.

## Enable administrator

This section starts **after** a window opens. For one terminal that
requests a window and waits for it, see the [foreground route](enable-foreground.md).
Do not combine the two entrypoints or mix their pins.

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
   `ad0b6ae7c88a56b55a466f44d3130f17354aa13e`. The only candidate image is
   `us-central1-docker.pkg.dev/biomodelbench/bmb/sealed-node@sha256:87bc4b94b95056c86a2d54145210c95847560c148252a8dfef8327bee25f62fc`.
   Verify the four administrator helpers at `fe8bfe5cedc474f4a7bfa69058c21b7553b723e6`.
   The entrypoint uses that immutable revision, not a branch. Preserve both
   commits. Do not launch from the intermediate helpers-only commit.
2. Provide an approved, independently authenticated delivery channel for
   window records, receipt and acknowledgment, a revocable change authority, and the one-use
   placement transport described below. Prove exact readiness and failure
   handling first. **None is configured by this PR.** An unsigned file,
   shared folder, hash, permissive callback, cloud upload or worker ping is
   never authority. Do not mount provider storage or add a public endpoint.
3. Under the separate change grant, use the existing targeted drain. Let
   assignments finish, retire the old writers and reconcile charge history,
   incomplete deliveries and pending launches. Keep queued work and all agent
   IDs intact. Freeze the three original object generations. Only Enable
   checks the frozen ciphertext locally. Only the nonsecret pins are needed.
4. Generate the fresh manifest and review records as specified by
   the record definitions in `approve.py --instructions`. Ignore its manual
   provider-edit procedure: do not combine it with this flow.
   Use sorted compact ASCII JSON without a
   trailing newline for the release, retirement and readiness wrappers.
   Use the exact signed build record, SHA-256
   `bc0721ed0c1d01ea1e88e89bffd24458696f0ab5c8040cca9478593ee296f492`.
   Bind the signed invocation to build `3d39d888-9d92-46c9-b9b7-a1d1f1c9177c`
   in `biomodelbench/us-central1`. Preserve the exact reviewed proof file
   (65,536 bytes maximum); do not reformat or substitute a registry listing.
   The independently supplied review digest and frozen ciphertext digest
   must not come from the downloaded code or its delivery channel.
5. Arm `tools.enable_handoff.arm` against the drained Hub with the reviewed
   fingerprint, ticket, manifest and review hashes, zones and the **same**
   expiry as the approvals and review. Start `tools.enable_exchange.watch`
   once with the request, authority, transport and private absolute inbox
   (an empty 0700 ticket directory already provisioned). Confirm `polling`
   before inviting the administrator. The completion must reach admission
   within 120 seconds of verification; the start window is at most 15 minutes
   and total approval at most one hour including boot. The five placements
   share one 20-minute ready deadline, never five separate waits.
6. Use the private relay contract below. Verify the actual provider readback,
   withdrawal status, one-shot reservations and empty initial worker
   inventories at source. Do not copy a working directory or accept a reply
   based only on a matching hash. After permission, the operator can supervise
   from receipt to verified readiness without a second user command.
   A heartbeat alone is insufficient: a worker can still be unable to
   accept work after its disk, GPU or policy check.
7. Verify the generation, five attested identities, actual routing on
   authorized ordinary validations, original result acknowledgments and
   shared quota. Check service lifetime and an approved successor path.
   Do not start jobs to test the handoff. Never lift a separate H&E launch
   hold. A client can continue submitting during the cut; scoring can pause.
   Start in a quiet window: active uploads or changed registrations can block
   the cut. Keep this guided window clear of uploads through approval
   and placement. Do not poll under the retired worker identity, even if
   no work is available: that would invalidate retirement evidence. At the
   final gate allow at most 60 seconds for a new ordinary upload to settle
   under the same ID. A timeout keeps the queue held.
   Only the separate [deferred v2 path](enable-deferred.md) may preserve
   verified, uncommitted client plans; never commit them for the client.
   A stop is not proof nothing changed; a CLI may retry internally even
   though no write is reissued by this tool.

## Optional group start (separate clearance, not the default)

The ordinary watcher still waits for one placement to finish before the next
request. `tools.enable_exchange.watch_wave` is a separate, operator-only entry
point. It issues up to five individually acknowledged requests **in order**
before waiting for the machines to finish provisioning. It does not parallelize
one model or alter the owner command. No transport is selected by default.
The [optional Compute adapter](enable-approve-once.md#supervised-compute-adapter)
is only for the supervised one-use flow, not a CLI, deployment or automatic
fallback. Do not switch methods after an attempt starts.

In addition to all the requirements above:

* Before invitation, `authority.wave_approved(request)` must independently
  confirm the whole group, fault recovery, capacity and cost limits. Continue
  checking that authorization for the entire cut. Begin independent intake
  observation before the first request; reconcile all early events to the
  final attested boot, instance and operation IDs. No gaps or late attachment.
* `authority.reserve_wave(scope)` must exclusively and durably reserve all
  five reviewed bodies, the observer, and any outstanding or late capacity
  requests, across both modes and restarts. The single fence covers all five.
  No replanning or second reservation. Never infer budget from the timeout.
* Along with the normal complete inventory before and after the wave, provide
  `transport.wave_snapshot(scope, fence)` before every request and after the
  last. Require one consistent, complete observation of **all** Enable
  instances, pending operations and the protected journal across all approved
  zones. Reject foreign, failed, ambiguous or extra resources before reduction.
  The record has exactly `project`, `anchor`, `complete: true`, `zones` (ordered
  zone list) and `accepted` (each earlier request in lane order).
  Sort the regular inventory within each zone by issued lane, not completion
  time. Any change between snapshot and insertion, including ordinary
  provisioning progress, requires stopping if the prefix no longer matches.
  A row has `operation` (the original normalized insert receipt with fresh
  status), `body_sha256` and `instance` (name, zone, id and status). An
  independently confirmed pending request may have no visible instance yet:
  use null only then. A visible Flex-start instance may be
  [PENDING](https://docs.cloud.google.com/compute/docs/instances/instance-lifecycle)
  only while its insert is unfinished and its name, zone and target ID
  already match. Never accept a disappearing or regressing instance.
  Neither a pending request nor a pending VM counts toward readiness:
  verify five RUNNING instances both before and after the intake check.
  Bind the digest to the protected authorized operation,
  then verify effective settings independently as soon as visible. Do not
  echo submitted bytes or infer success from local request history.
* `transport.insert_wave(scope, fence, lane, zone, body, prefix_sha256)`
  must atomically recheck the exact prefix digest, plan, live authorization,
  unused target, capacity, deadlines and durable single-use journal before
  submitting. Recheck at physical dispatch. No automatic retries. Every
  acceptance must return within 120 seconds of permission verification,
  strictly before 15 minutes from arming, with the same overall deadline.
  Stop on uncertainty even if some requests have been accepted.
* Use `observe` for bounded read-only completion of outstanding operations.
  The same single 20-minute limit covers all five, including attestation.
  No admission on partial capacity. The operator must reconcile even a late
  machine after a timeout; this code cannot cancel, clean up or authorize it.

## Readiness proof for the initial five workers

Before inviting the administrator, require a trusted, independent intake
observer. While assignments are blocked, `authority.ready` waits within the
same deadline for each attested boot's latest accepted HELLO **followed by**
its normal authenticated `GET /v1/node/next` and an empty HTTP 204 response.
Require a usable response with exactly one `X-BMB-Enable-Busy` header
(`0` or `1`), preserving duplicates for rejection. Verify the approved
route, exact inventory and worker readiness at source;
an empty queue is fine. Do not issue probes, trust client clocks, persist
request bodies, or treat an inventory or heartbeat as a successful poll.

`authority.initial_polls(request, completion)` returns a tuple of five
`tools.enable_handoff.Intake` records in lane order. Bind the current ticket,
manifest, approval receipt, lane, boot and unique nonzero poll identifier.
Use the Hub clock for the accepted HELLO timestamp and request/response
times. Verify actual event ordering independently even within one clock tick.
The observed HELLO must match the most recent stored value at commit.
The HELLO must be under 120 seconds old; the inventory and request must each
be under 30 seconds old when checked **and** at release. Maintain the observation and revocation
checks through the final local guard. Missing or ambiguous evidence leaves
assignments blocked for operator reconciliation. This is a readiness check,
not a performance measurement or permission to reuse an approval.

## Private relay contract (operator integration, not a public server)

* Use a pre-approved channel under an exclusive authenticated session.
  `tools.enable_relay.stage` verifies the exact approved packet under current
  authority before publishing an immutable ticket directory for that
  service. Deliver **only** its five files, no code, as the local
  `~/.bmb-enable-handoff/incoming`. The service must already have provided
  this private root and its `outgoing` and `replies` directories. All are
  local, owner-only 0700, ordinary files 0600. Never synchronize an entire
  home directory, local journal, credentials, tokens or a provider bucket.
* The approved service must independently authenticate both peers and verify
  the exact release, retirement, readiness, authority, revocation and freeze
  for every `approve_export(request, packet)`. The Hub side supplies
  `lease` bytes approximately every five seconds, only during that session.
  Atomically replace `authorized.json` under the private root. A lease
  15 seconds old is invalid. Stop renewal and withdraw the lease immediately
  on any ambiguity. File freshness does not eliminate propagation delay or
  the need for a continuously enforced change freeze.
* The administrator's single command verifies the pinned entry and immutable
  helpers. Its one-use local journal is separate (`~/.bmb-enable-records`).
  Under `outgoing/<ticket>`, wait for the atomic `READY` link. Require
  precisely `.pending`, `READY` (the same regular 0600 owner inode,
  two links, digest only) and `swap-completion.json` (0600, one link,
  ≤1 KiB). Match the receipt SHA-256 against both marker names. Recheck
  authority, approved sender and body independently before forwarding **only**
  the exact receipt bytes to `tools.enable_relay.deliver`. The service must
  attest the origin of those bytes continuously through worker readiness.
* Return only the authenticated delivery acknowledgment bytes, atomically
  at `replies/<ticket>.json` without replacing an existing file. The
  command waits 30 seconds. This is not approval or confirmation of workers.
  The service must still verify all five before allowing dispatch. No retry
  on silence. The relay library implements the endpoints of this contract,
  not the authenticated transport itself.
* Independently verify the [entrypoint](https://github.com/dryingpaint/biomodelbench-private-eval/blob/dfff2ac1078a5470815d4e1c623ac875c6bece86/deploy/confidential/enable/start.py)
  with SHA-256 `ab4c291e5fa4e354b074cac8c8baff43c618ca699c93ed59daeb1365e8abaa81`.
  Fetch it by pinned commit over HTTPS, require HTTP 200 and exact hash
  **before** execution, using isolated Python (`-ISB`) and a foreground
  terminal. Never pipe a download into a shell. No standalone swap command.

## Failure boundary

The operator service supplies the interfaces in `tools/enable_exchange.py`,
`tools/enable_handoff.py` and `tools/enable_place_once.py`. No default authority,
launcher, credentials or relay are included. The real transport must bind all
zones, worker and operation identities, the exact VM bodies and expiry; make a
durable one-use reservation before placement; verify physical attestation and
readiness; and respect the same fence on every action. The tests use fakes.

Before release, the original drain holds. Arming records the original request
and manifest separately from mutable progress. If either record is missing or
inconsistent, stop and reconcile. These two local records protect against
selective loss, not a database rollback, and never confer permission.
Do not resume a ticket from an earlier release without the matching records.
The generic pool-release routine cannot substitute for the guided exchange.
In the same transaction that commits
the reviewed generation, a persistent Enable-only assignment barrier replaces
those holds. It stays closed through placement, including after process loss.
Only a verified five-worker handoff with five fresh matching Hub check-ins,
five proven intake polls and current authority can remove it. Inspect
`enable_handoff.status` for the
last durable stage, not permission to retry. If the installation is partial
or uncertain, freeze and reconcile; do not remove the barrier manually.
The separate five-to-one recovery requires a new cut, ledger reconciliation
and grant. It is not a generic rollback for abandoned installation.

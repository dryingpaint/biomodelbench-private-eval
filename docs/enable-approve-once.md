# Enable v7: approve once, then disconnect

**Review only. Not installed, not an invitation.** This is an alternative to
the [foreground session](enable-foreground.md), not a second step. The data is
already v7. The one authorized change replaces the original scorer with the
[signed five-worker candidate](enable-guided-swap.md). No dataset upload, change
to validation size, larger submission allowance or automatic future renewal.

The operator hands the enrolled administrator **one line**, returned only by
`tools.enable_once_review.stage` in an authorized window. Run it once in an
already signed-in Google Cloud terminal before the stated cutoff. After Google
accepts the request the administrator may close the terminal; BMB confirms
readiness separately. The [asynchronous command](https://docs.cloud.google.com/sdk/gcloud/reference/run/jobs/execute)
does not confirm completion. On an error or lost response, contact the
operator; **do not repeat it**. There is no local helper or second confirmation.

## What happens

1. Before distributing an invitation, prepare a one-use job in **Enable's**
   project and start supervised standby on the BMB side. No submissions are
   paused while waiting for the administrator. The independent reviewer's
   last invitation time is enrollment expiry minus one day and five minutes.
   Open the watch with at least an hour left and no more than a day through
   startup. Publish the actual UTC cutoff privately; this is not a permanent
   command.
2. Only an authenticated first execution of that exact job is eligible.
   Pending startup is not approval. Enable's job checks its own runtime and
   the current release; the independent supervisor corroborates the Cloud Run
   record. The job publishes one release-specific decision valid for at most
   24 hours from creation. A decision file alone cannot authorize a change.
3. After independent preflight and reservation, BMB holds **new assignments
   for this scorer only**. The old scorer finishes its assigned work normally
   with its existing permission. New submissions retain their identities and
   may wait. Verify final save, delivered results, ledger, retirement and
   absence of competing writers. No worker termination, requeue or resubmission.
   A missing heartbeat, idle queue or elapsed timer is not retirement.
4. Enable's verifier checks the final encrypted accounting snapshot in place.
   Only generation and digest commitments cross the supervisory channel.
   The reviewer binds the final state to the same decision and five-worker
   plan before BMB publishes any of the five reviewed files. Both sides
   maintain their own short-lived approvals until delivery.
5. The owner job verifies the signed build and approved plan, creates **one**
   new manifest, reads it back, changes **only** the expected provider's
   image condition, and verifies the new state. One durable delivery receipt
   ends the owner's action. It is **not** proof of capacity or activation.
6. BMB verifies the original queue and shared accounting, supervised placement,
   five distinct attestations, empty inventories and five fresh intake polls
   before opening new assignments. Only ordinary validations can run in
   parallel. Tests, finals, baselines and `:score` are exclusive. This does
   not lift a hold on any H&E run, retry or resume. Five slots are a capacity
   target, not a prediction of single-job time or measured throughput.

## Prerequisites before sharing a command

These are separate administrative decisions, **not** effects of installing
this code. No service, monitor, access grant, credentials, signer, reservation
or budget is supplied. No authority defaults to yes.

* **Enable installer:** review the separate CPU-only
  [owner job recipe](../deploy/confidential/enable/OwnerJob.Dockerfile) from a
  clean approved checkout. Build only the pinned Linux/amd64 inputs; verify
  its provenance and immutable digest independently. This is not the GPU
  image. Use the corrected recipe that preserves non-root traversal of the
  three package directories, with the ten Python sources remaining read-only.
  The [PR build check](../.github/workflows/enable-owner-check.yml) builds
  and exercises a disposable image offline after dependency installation.
  It does not publish or deploy the image, or invoke the owner job.
  `invocation.validate_only(image, account)` describes a
  [v2 validation request](https://docs.cloud.google.com/run/docs/reference/rest/v2/projects.locations.jobs/create):
  put the parent in the path, jobId and validateOnly in the query and only
  job in the body. Validation is not installation. Under separate approval
  provision one job with one task, parallelism one, explicit **zero retries**,
  no overrides or extra containers, and a 24-hour timeout. Verify the full
  resulting Job, not a creation operation or a configuration file. Confirm
  one exact running execution on an isolated rehearsal using inert records;
  never spend the production invitation to test it.
* **Separate identities:** installer, enrolled invoker, runtime service account,
  independent reviewer and BMB operator. The invoker needs only execution of
  this job, never execution with overrides, impersonation or edits. Check
  effective access, including inherited access. The Enable runtime needs
  current Job and Execution reads, the provider/pool and change-operation
  reads, and permission for the one reviewed condition change. Google's
  [provider update](https://docs.cloud.google.com/iam/docs/reference/rest/v1/projects.locations.workloadIdentityPools.providers/patch)
  is not a field-specific permission or compare-and-swap. Require a real
  exclusive provider freeze and independent veto through verified completion.
  Do not delegate this authority to BMB.
* **Existing data bucket:** confirm versions and
  [soft-deleted history](https://docs.cloud.google.com/storage/docs/json_api/v1/objects/list)
  are inspectable (no soft-delete policy means the latter request can fail).
  Check read scope for the exact objects and create-only access for the new
  manifest. A metadata GET can require object read permission, and list
  permissions can cover the bucket. Review these scopes with Enable first.
  Never treat an inaccessible listing as empty or grant access to BMB.
* **Independent handoff:** provision the dedicated empty, private, versioned
  control bucket specified in
  [release_mail.py](../deploy/confidential/enable/release_mail.py), with public
  access prevention enforced and uniform bucket access. Apply its exact
  per-object read/write matrix in IAM, including bucket metadata reads.
  Immutable objects must have one writer and no deletion, replacement or
  metadata edits. Only the two designated lease writers may replace their
  respective leases (replacement requires delete permission). Do not mix this
  bucket with protected inputs. Use separately authorized, bounded channels
  for independent observations and decisions, never chat or pasted keys.
  Use a fresh `release_mail.dedicated_client` per role with its own authorized
  session and the pinned storage library. The default client can issue
  background bucket requests on first access and on normal missing objects;
  these reads would be outside the operator's time and retry limits.
* **BMB:** qualify the matching Hub and worker versions, complete inventory,
  budget and capacity for five isolated workers, fallback and reconciliation
  with the partner, no competing launch or one-shot, and sufficient time to
  finish existing work. Use a single durable reservation and cancellation
  authority, shared database/locks, and privately controlled inbox/outbox.
  All external operations need bounded, authenticated clients and independent
  authorization at the time of action. The optional [Compute adapter](#supervised-compute-adapter)
  is source only. It does not provide access, a deployment or a reservation.

## Operator integration and stop rules

* The reviewer privately pins exact job UID/generation, approved operator and
  invoker, executor identity and digest, window, and an independent clearance.
  Check the same values before and after staging. Give BMB only the matching
  watch scope, not the private enrollment. An independent Enable-side
  `enable_once_control.Control` reads current v2 records, returning bounded
  observations to `enable_once_flow.wait_once`. Authenticate these crossing
  the boundary. The supplied observation callback is not an identity service.
* Use `enable_cutover.prepare` and `complete` only via that supervised flow.
  During drain, maintain the exclusive local veto and retirement check.
  Stop if there is not enough time left, including the final hour plus
  preparation margin. After retirement use `enable_once_snapshot.observe` on
  Enable's side, then `consume` against the independently approved receipt on
  BMB's side. Use those four pins for the plan and review. Keep the actual
  accounting snapshot, keys and inputs in the original protected environment.
* The reviewer must independently approve the exact decision, frozen state,
  plan and review, then run `enable_once_review.Window.maintain` synchronously
  on the independent side with bounded first-lease and durable-receipt checks.
  This is not a scheduler. Refresh both approvals through the ACK within
  15 seconds per sample (target four seconds).
  Budget all RPC and readback time; a lapse is terminal. Never auto-approve
  by echoing BMB's packet. Use `withdraw` only after a durable local veto.
  The freeze and BMB authorizations continue through placement and admission.
* Apply the [placement and intake checks](enable-guided-swap.md) and
  [release requirements](enable-pool-release.md). Active uploads or a changed
  registration can block the cut. Do not bypass an existing hold, drop an
  upload, infer readiness from a receipt, or assume the switch has zero
  queue delay.
* On missing evidence, duplicate invocation, withdrawal or ambiguity, **stop**.
  Preserve the ticket, holds, provider generations, charge history and receipts.
  Reconcile the actual last durable operation with Enable before any recovery.
  Never replay the job, replace a manifest, accept both images or force a release.
  Operators own expiry, cleanup and retirement of temporary permissions after
  reconciliation. Later generations require a separate review.

## Observing five workers without submitting a job

For the initial switch on a **single Hub process with a threaded server**,
[`SupervisedHub`](../tools/enable_supervised_hub.py) connects the normal
server to [`Observation`](../tools/enable_intake.py) **before** accepting
requests. This is an operator integration, not an HTTP route. The standard
`bmb-hub serve` command does not enable it. Do not inject it into a running
service or start a second server. Review and coordinate a matching Hub
release first.

* Construct the service with the Hub's own store. Call its blocking `serve`
  with the reviewed, unchanged server settings. The ordinary sealed launcher
  must be selected explicitly by a Boolean. Do not start any second launcher.
  From a trusted thread in that same process, `wait_serving` checks only the
  HTTP loop. It does **not** signal permission, worker health or standby.
* Only in a cleared window call `watch_once` once. Use five explicit US
  placements, two unrelated empty operator-owned local directories (0700),
  and all the independently authenticated adapters above. Supply a durable
  `supervisor.consume(window, zones)` for the exact reservation and a local,
  nonblocking `supervisor.current(window, zones)` maintained through commit.
  Both must return literal True. Keep all real decisions outside the process.
* Only after the release checks and a fresh idle reading does the local
  `supervisor.standby(window, cutoff)` signal become eligible. It must be
  nonblocking, return literal True and is **not** itself an invitation. The
  reviewer must independently confirm continuing standby when releasing the
  one-use command. A missed window, rejection or ambiguous delivery consumes
  the attempt. Preserve the local `enable_supervised_hub:v1` marker; it is a
  restart guard, not a substitute for the independent reservation.
* No new assignments are stopped during standby. The supervisor checks the
  same predecessor and marker again in the transaction that begins a drain.
  It stops collecting transient intake evidence after the attempt, without
  stopping ordinary HTTP service or removing any unresolved hold. Server
  shutdown asks background loops to stop taking new work; operations already
  in progress can finish. Returning from `serve` is **not** proof of a quiet
  system. Reconcile active requests, worker ownership, any pending operations
  and the original process exit before considering any restart.

The observer starts at the exclusive reservation. It requires the current
accepted empty inventory and two successful ordinary polls by each boot
while dispatch is blocked. The signed client retains its poll ID on a lost
reply: a second, **different** poll corroborates the previous reply. The
observer never makes requests as a worker. It retains reduced timing and
identity evidence in process memory, not payloads, authorization headers or
client addresses. A new inventory invalidates that boot's earlier proof.

**The earlier signed candidate is not enough by itself.** Its client clears
the poll ID on success and retains only the current busy bit. It does not
export the preceding pair to a verifier. Do not interpret the second GET
as worker-side evidence as well as Hub evidence. The optional
[delivery check](#worker-delivery-review) below rejects that image.
It requires a new reviewed and signed build, matching release pins and approval.

These receipts establish Hub activity, **not five physical GPUs**.
The independent verifier supplies a bounded, zero-argument `read_verified_wave()`
over its own previously enrolled, authenticated channel. It receives **no**
Hub rows, poll IDs or placement receipts to copy. Return one immutable
`Wave` with these independently established facts:

* `wave_id(scope, fence)` from the verifier's authorized reservation,
  covering the plan, signed build proof, ticket, owner receipt and deadline.
  This identifier matches records; it does not authenticate the source.
* `observed_at` from a fresh complete read, between call and return on the
  trusted supervisor's UTC clock, and an exclusive `expires_at` no later
  than 30 seconds after the observation or the placement cutoff, whichever
  is earlier. Never restamp cached evidence.
* Five ordered `Worker` records. Verify each live lane, boot, zone, VM and
  insertion operation, the exact running image and public contract, and
  the delivered poll ID and busy bit of the preceding confirmed 204. Require
  a current empty inventory, readiness, independent physical attestation
  and a positive validation GPU check for each distinct machine. A generic
  self-test exit code or a VM's RUNNING state alone does not establish this.

Keep the independent veto in force through commit. No installed verifier,
approval or standing authority is included. Missing evidence, a stale read,
loss of oversight, a short lease expiring during the final check or an
ambiguous response must leave assignments held. Never construct verifier
evidence from the Hub's own tracker or use the loopback fixture as authority.

## Worker delivery review

This is **source for review, not a release**. Never bypass the predecessor
check in [Reviewer](../tools/enable_delivery_review.py). Before standby:

* Independently review the new worker, build proof, release and placement
  pins, owner job and fallback. Confirm the actual quota and budget. Use a
  reviewed operator environment including the Hub, seal and stream extras
  (the ordinary Hub installer alone is insufficient). The operator handling
  the encrypted evidence must be explicitly cleared for that role. Disable
  header collection, debug traces and dumps on this path, including proxies.
* Verify [Google's public signer](https://docs.cloud.google.com/confidential-computing/confidential-space/docs/reference/token-validation-endpoint-fields)
  independently with `tools.enable_device_proof.public_keys()`. Supply the
  resulting trusted key set and a continuously maintained, nonblocking local
  `current()` veto to one `Reviewer` on the operator thread. Stop on stale
  keys, lost oversight or incompatible device evidence. The active reservation
  must still independently verify the five physical instances and corresponding
  insertion operations. A workload statement does not prove a reservation.
* Pass that instance itself as `read_wave` to `watch_once`. In the authorized
  `change.frozen_plan` callback, use `reviewer.boots(ticket)` as the five
  boot labels **before** fingerprinting the plan. These fresh per-ticket
  labels commit the authorized manifest to the verifier's ephemeral public
  key without adding permissions, secrets or fields. Check both the
  independently reviewed plan and those labels before any placement. The
  recipient cannot be changed in transit. Keep its private key in memory only.

After the original job is safely retired and the five held clients have
all checked in and polled twice, one early idle HELLO aligns their next
observations. No regular heartbeat is deferred. Each fresh read uses one
challenge per lane on a normal empty response. The client checks the live
GPU self-test binding, approved contract, permit and empty ledger, then uses
the [local Confidential Space launcher](https://docs.cloud.google.com/confidential-computing/confidential-space/docs/connect-external-resources)
for a custom, non-IAM audience and two nonces. The resulting statement
binds the exact poll, busy bit, next poll, plan, lane and release. Only a
sealed envelope travels on that next normal request. No new endpoint,
job, dataset, result, IAM token or extra poll is needed.

Independently qualify the launcher and delivery route, including the
proxy header budget (up to six 3,072-character parts plus normal headers),
real [Google device claims](https://docs.cloud.google.com/confidential-computing/confidential-space/docs/reference/token-claims),
attestation rates and the 30-second total evidence deadline. The four-second
launcher timeout is **not** a bound on storage latency. Only exact delivery,
five distinct attested H100s and the existing live authority through commit
can clear intake. A missing part, lost reply or later HELLO invalidating
the evidence holds dispatch. Never replay an uncertain operation. The
ordinary single-machine fallback and renewals do not use this mechanism.

## Offline acceptance

`tests/test_enable_one_command.py` uses the real Hub store and protocol with
generated records and simulated Google, time, consent, capacity and workers.
It covers waiting for a later invocation, a pending execution, finishing an
old assignment, preserving arrivals during the cut, independent final-state
checks, one delivery, five intake checks and refusal on uncertainty. It does
not install anything or establish real permissions, GPU availability or speed.

[`test_enable_process_flow.py`](../tests/test_enable_process_flow.py) starts
five separate local worker processes behind a loopback Hub with generated
jobs, a simulated bucket, no GPU and a stand-in scorer. It exercises five
concurrent reservations, a sixth waiting, loss of a committed reply and
recovery without a second charge. [`test_enable_intake.py`](../tests/test_enable_intake.py)
also exercises the actual HTTP handshake, an in-flight old job, new arrivals,
and refusal on missing independent evidence.
[`test_enable_worker_switch.py`](../tests/test_enable_worker_switch.py)
joins the approval, original worker's last result, submissions during
the hold, five new processes and settlement, including through the opt-in
service. [Supervisor checks](../tests/test_enable_supervised_hub.py) exercise
declined and stale decisions, predecessor drift, directory replacement, loss
of supervision, ordinary CLI service and cooperative shutdown. None of these
is a production trial. [Delivery tests](../tests/test_enable_delivery_switch.py)
use synthetic device claims and an in-memory test recipient to exercise the
normal request path and five-way settlement, including through the staffed Hub.
They cannot qualify a physical machine, the provider job, or a deployment.


## Supervised Compute adapter

**Operator review only. No stand-alone launcher. No automatic activation.**
This path requires the revised signed worker, matching pins, independently
approved project quota and spend (including late arrivals), and a verified,
exclusive multi-system reservation. None are provided by this module.
The old signed image cannot satisfy the delivery check. Keep the existing
scorer and every run hold until a separately cleared switch.

* Only in the supervised flow above, use the exact
  [ComputeWave](../tools/enable_compute_wave.py) transport and the actual
  delivery Reviewer. Neither an anonymous callable nor the local test
  substitutes are approved for this path. Its local_client callback must
  return a ready [Compute](../tools/enable_compute_http.py) owned by the
  enrolled BMB Hub service. Supply a nonblocking, I/O-free local snapshot.
  The host is responsible for keeping a fresh one available during standby
  and drain. No credential lookup, minting, renewal, impersonation or change
  of identity is performed here. The wave fixes one client from its first
  inventory through the last check. Its lifetime must cover readiness plus
  at least five minutes. Keep the local veto current on each physical send.
* The authority must fence all competing writes, including competing launch
  and cleanup paths. Google list and insert operations are **not atomic**.
  The operator must reconcile the full project against trusted records.
  The [reader](../tools/enable_compute_read.py) scans every returned scope,
  including AI zones. Only Iowa (us-central1-a) and Ohio (us-east5-a) are
  eligible for **requests**. No zone selection or fall-through is performed.
  Before offering a prefix, allow matching inserts to cross between
  independently sampled lists. After the offer, one exact recheck; missing
  or changed evidence stops the attempt, even ordinary progress.
* Every intent has a distinct request ID committed before dispatch and a
  separately checked [operation](../tools/enable_compute_receipt.py). Keep
  the Hub setting with prefix `enable_compute_attempt:v1:` for reconciliation.
  A journal is not a rollback-proof fence. Uncertain acceptance or even an
  incomplete journaled intent requires reconciliation, not a retry. Monitor
  pending requests and late resources through cleanup under independent
  authority. The 120-second admission and 20-minute shared readiness limits
  are **not** billing or machine lifetime limits. Do not use the production
  VM template as a short hardware trial.
* The [VM check](../tools/enable_compute_instance.py) compares the visible
  effective settings and boot attachment with each exact reviewed request.
  The body commitment associates that check with a specific operation; it
  cannot prove insert-only parameters, disk lineage, effective network
  restrictions or code execution. Require independent proof of those, live
  hardware and GPU readiness, initial empty state and a tested single-worker
  recovery. Qualify the real API responses during provisioning, restrictive
  networking, lease timing and simultaneous five-device startup separately.
  Stop on partial results or unsupported fields. Passing the offline tests
  does not authorize sharing an invitation.

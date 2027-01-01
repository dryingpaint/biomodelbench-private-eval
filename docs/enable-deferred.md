# Enable: request now, switch only on verified readiness

**Review only. This is not installed or running.** A request is not a Google
approval. No daemon, job, endpoint, signer, service account, cloud adapter,
budget or default authority is added. Do not run the existing interactive swap
early: the original worker can still need its old approval to finish and save.

This request is bound to the [signed candidate](enable-guided-swap.md)
for the first installation only (`initial-renewable-capable-validation`).
The old build cannot be renewed. Do not reuse earlier approvals, commands or
receipts. A signature proves the build's origin, not production readiness,
permission for the switch or permission for a later generation.

## What the requester sees

If the requesting administrator will personally confirm the change later
in the same terminal, use the separate [foreground route](enable-foreground.md).
The close-after-recording instructions below are **only** for request-only mode.

This is an alternative to the live administrator window, not an additional
command to run. First provision the authenticated channel described below
and independently verify `deploy/confidential/enable/request.py` at
`fe8bfe5cedc474f4a7bfa69058c21b7553b723e6`, SHA-256
`920a5f5d324345a7ce166d90a5cf234b3cee0d2b377043078ce145528446b217`.
Without both, do not issue a request. A request always requires interactive
confirmation; it never changes access.

Use the foreground terminal and confirm the displayed scope. Close it after
**Request recorded**. The request expires in 24 hours; keep the last hour
for completing a switch and the preceding 120 seconds for delivery.
No ZIP, data copy or cloud login is sent to BMB. If confirmation is
missing, the service might already have accepted
the request. **Do not rerun it.** Reconcile using the original record.

This workflow is for a *single* initial transition on Google Cloud. It does
not authorize a new run, a validation, a retry, a recurring pool or a renewal.
If Enable has no separately authorized operator or service to perform the
actual provider decision when the requester is offline, use the existing
[coordinated window](enable-guided-swap.md) instead. This code does not
remove its interactive confirmation or delegate its authority.

## Required integration (not provided by local files)

1. **Owner side.** Enable pins an independently reviewed copy of
   `deploy/confidential/enable/request.py` in a trusted owner-controlled
   location separate from the request mailbox
   (Python 3.11+, ordinary non-root macOS/Linux user). Provision a dedicated
   private 0700 `~/.bmb-enable-request` containing only a 0600
   `channel.json` in the exact format of `request._session`. Supply a
   new authenticated session via the independent channel. Refresh the same
   session every five seconds while authorized; stop on withdrawal. Never
   infer the expected identity or session from local files.
2. On publication of `request.json`, the service calls
   `tools.enable_request_receiver.receive(directory, session=..., service=...)`.
   The service must authenticate the foreground requester and exact bytes
   independently, atomically record a unique session and nonce, and read
   back the committed request. Only then is a receipt published (five-second
   budget including transport). A file, nonce, receipt, or matching digest
   does not itself establish authority. Leave the original session intact.
   Keep one authoritative revocable record across failures and restarts.
3. **Readiness event.** An independently approved operator system retains
   the exact request and emits a readiness event only after the original
   worker has finished, made its final save and retired. The sender and BMB
   must agree on the exact stored request. No active drain or forced shutdown.
   On an idle opportunity the BMB operator calls
   `tools.enable_deferred.on_ready(store, raw, change=..., authority=...,
   transport=..., inbox=..., outbox=...)`. No default listener or polling
   service. Do not schedule a retry on failure.
4. **Before arming**, a read-only snapshot and a rolled-back rehearsal use
   the existing placement, request and Hub transaction locks. A new job
   takes precedence. Release all locks before any external review. Repeat
   the same checks for the same ticket in a fresh transaction; set the
   holds, bounded intake observer, armed request and one-use marker together
   or not at all. The preparation budget is 30 seconds; have all independent
   evidence ready first. Local `current` checks must not wait or do I/O.
5. **After the watcher enters polling**, the approved channel stages only
   the five existing public records. An authorized Enable operator or
   executor must independently enforce the live gates and exact change.
   BMB verifies the actual authenticated completion and readback, not the
   request or a chat message. The existing five-worker gate requires fresh,
   distinct attested identities, empty inventories and observed successful
   intake on every worker, not merely five submitted requests.

## Callback contract

Use [the release protocol](enable-pool-release.md) and the
[group start](enable-guided-swap.md) requirements without exception.
Hold an exclusive revocable change authorization on both sides. The Hub
and provider are different authorities, not interchangeable credentials.

- `change.verify(raw, binding)` verifies sender and scope, clocks, nonce,
  retirement and final ledger save, no conflicting launches, old and new
  identity, capacity, budget, parity, recovery, approved owner executor
  and transport. Return literal true only on independent proof.
  `current(raw, binding)` locally confirms this lease through commit.
- `frozen_plan(raw, binding, ticket)` returns the canonical five-worker
  manifest. `review(raw, binding, ticket, fingerprint)` returns the five
  reviewed records and approved zones. Require a fresh review issued no
  earlier than this request, expiring no later than the request. Include
  the deferred intake policy in review. Provision an empty private per-ticket inbox
  and a separate private outbox. Bind the exact plans and the fresh checks
  with `bind(raw, binding, request)`. This is provisional only: no cloud
  operations. `abandon(raw, binding, ticket)` must disarm a superseded
  provisional ticket and confirm no provider operation or claim occurred.
- The ordinary exchange authority and group placement transport are required.
  `monitoring`, `wave_approved` and `approve_export` must also be able to
  check readiness **before** the hold. They cannot treat this as permission
  to send anything. Every authority and transport operation must enforce
  the very same lease at the point of action, including the durable group
  reservation and any late operation. Local checks do not replace that.
- `transport.forward(request, folder, pulse, accept)` is called once while
  polling. Privately deliver just the verified packet, refresh the existing
  owner lease via `pulse()` every five seconds while authorized and stop
  on any uncertainty. Return only the independent completion to `accept`
  once, deliver its exact acknowledgment, then return literal true.
  Call both callbacks serially on the forwarding thread, only during this
  invocation. A fresh, uninterrupted pulse is mandatory before delivery.
  An error invalidates the offer even if the transport catches it. Never
  forward data, keys, logs, CLI output or a user directory. Bound every
  callback by the original deadlines. No unattended owner execution is
  implemented here.

## Queue and failure boundaries

- A busy/no-shutdown snapshot returns `None` without a Hub hold. A lost race
  during preparation returns `None` only after positive disarm. The operator
  may retain the same **unconsumed** request for a later readiness event,
  subject to fresh evidence and expiry. No busy-wait or deadline extension.
- The explicitly reviewed ticket includes the intake policy and exact
  observer schema. The new `preserve-client-uploads-v2` request is not
  interchangeable with v1. Transactional observers retain only IDs,
  states and fingerprints in the same Hub DB. Ordinary arrivals can go from uploading to queued;
  a final registration can go from uploading-final to registered, never
  queued. No resubmission, model edits, quota reset, copied result or new
  evaluation. A finishing validation keeps its original `:score` account
  and exclusive lane-zero reservation. Tests remain exclusive. Existing records stay
  pinned. An unsupported arrival or mutation requires reconciliation.
  Only the scratch observers are removed on successful dispatch.
- Before the cut, any upload or other active work still wins the window.
  During the cut, a **new, uncommitted client upload** can stay an upload
  while other jobs start. The checked API records its entire standalone
  or family membership in the insert transaction. It has no worker, result,
  assignment or charge. Recheck identity, manifest, role, state and all
  siblings at release. Keep the pending fingerprint until the same client
  commits the complete group or the Hub's existing abandonment process
  removes the last uncommitted row. Never run, rescue, delete or auto-commit
  a pending upload as part of switching. A missing file still needs the
  original client; normal abandonment and quota limits still apply.
- Use the original **parent submission ID** to commit a family. Do not
  post individual child IDs. Recount the shared allowance inside the
  commit transaction. A losing contender is still over budget; it cannot
  hold up other validations or silently gain a new attempt. Subsequent
  supervised renewals and standard drains still require settled uploads.
- The originals, submissions and launch settings are preserved, but
  **there is no guarantee of zero scoring delay**. New assignments wait
  between the verified quiet cut and five-way readiness (15 minutes for
  admission; one shared 20-minute readiness deadline). An upload without
  a verified client plan gets up to 60 seconds to settle at the final gate.
  A timeout, authority
  failure, missing delivery, crash or partial deployment can keep dispatch
  held. Preserve evidence and reconcile both sides; never clear holds,
  replay the command or fall back automatically.
- A completion means the release gates passed. Confirm subsequent live
  service, actual routing and receipts independently. Five isolated
  workers are capacity, not a measured fivefold improvement. Their lifetime
  is finite; any successor or rollback needs its own approved plan.

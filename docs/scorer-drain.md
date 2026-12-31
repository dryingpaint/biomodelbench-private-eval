# Scorer handoff: review-only safety contract

This library does not authorize or perform a rollout. In particular, the currently
approved Enable image predates generation-aware node requests. Do **not** use it
as the successor or put it back after a switch. A compatible forward image,
a compatible fallback image, independent evidence of approval and retirement,
a tested recovery path, and a controlled change window are required first.
A generation label orders traffic; it does not establish trust or identify a
particular evaluation. All participating Hub processes must share the same
transaction and file-lock domain. Mixing old Hub code with this protocol is unsafe.
Reconcile existing transitions on their original code before upgrading: this
version refuses an unfinished Enable ticket without a parked-record inventory.

## What the Hub protects

- The operator must identify the complete set of affected nodes and tasks.
  During a drain, clients can continue submitting and polling. New worker claims
  and placements wait. Existing handouts must finish on their original owner.
- For Enable, cancelled validations and registered final candidates remain parked
  only if they have no result, assignment time or owner. The ticket binds their
  identities, statuses and routing fields, not just counts. They are not new
  requests, available capacity, or proof that a model was scored.
- Release requires the same historical results, original waiting work and parked
  records, all original receipts, unchanged protected bindings and a separate
  verifier. Changed parked records during verification stop release. Never edit
  a ticket or clear a generation to force progress.
- After an Enable switch, the Hub will not automatically recycle a handout on
  an empty worker inventory or a silent heartbeat. A normal result or exact
  retry can still arrive. A conflicting receipt is not acknowledged. A new
  placement must wait for unresolved work, including a handout whose response
  may have been lost. During placement new requests for work wait, while intake,
  polling by clients and result delivery remain open.
- First results for switched Enable validation jobs must match the submitted
  identity and v7 release format, including the nullable rank and the two
  validation-only fields. Worker errors can arrive before bundle loading.
  Compact typed errors and uncounted refusals are preserved, not scores.
  This check does not reinterpret prior receipts or provide worker attestation.

## If a handout is uncertain

Signing failure, disk deferral, a download failure or a lost response may leave
an assignment even if prediction never began. Preserve the original submission,
worker state, quota record and receipt history. The operator must establish the
worker's disposition and reconcile service, ownership and charge evidence before
any recovery. Stale timestamps, a missing item in an inventory, or an empty queue
are not evidence that nothing started. No unverified replay or automatic release
is provided here. One Hub guard alone cannot guarantee exactly-once execution
in a restored worker, reverse a provider-ledger rewind, or enable parallel VMs.

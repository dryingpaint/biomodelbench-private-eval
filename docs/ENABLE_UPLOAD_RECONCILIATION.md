# Enable v7 upload: operator reconciliation

For the isolated, interactive, upload-only rehearsal. This is not authorization to
upload, change access, publish a release, spend compute, or resume scoring. Keep
all jobs drained and every competing uploader (including older clients) held
through independent reconciliation. Use the original installation. Never share
its journal, enrollment code, keys, private paths, or data in a support message.

- **Before the handoff:** verify the approved installer and installed source,
  provider, task package, image, project, region and dedicated binding. Retain
  prior approvals, storage generations, rollback evidence and the agreed cost
  ceiling. A first install needs a fresh binding and a create-only manifest.
  An existing v6→v7 or v7→v7 install must keep its original node and secret.
- **Pending or uncertain:** stop. Do not repeat activation, upload, notification,
  or a work claim. Preserve `enable-v7.pending`, the journal, all confirmation
  records and prior encrypted objects. The marker contains only the previous
  manifest generation (zero for a new install); it cannot identify the last
  completed step. A missing first activation response can mean the one-time
  secret was issued but not saved. Escalate to the authorized enrollment owner.
- **Reconcile independently:** the operator and provider should compare the
  approved release with the actual binding, resource journal, previous/current
  manifest generations and encrypted-object checksum, and the Hub's recorded
  pointer and image. Check for conflicting writers and partial updates. A Hub
  HTTP 200 with exactly `{"ok":true}` acknowledges the notification only; it
  does not attest the generation or prove that any worker loaded the release.
  Never poll the work-claim endpoint as a status check.
- **Confirmed or blocked:** `enable-v7-<generation>.confirmed` records the
  local checks and predecessor, not scoring readiness. A remaining pending
  marker takes precedence even if a confirmation exists. Keep the hold on
  any mismatch or uncertainty. The operator must separately approve and record
  a reconciled recovery or rollback plan, preserving existing evidence. There
  is no automatic retry, marker override, permission repair, or job launch.

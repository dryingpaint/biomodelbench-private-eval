# Bounded Enable validation (operator only)

This release adds an **inactive** admin path for one frozen ROSIE validation.
Merging or starting the Hub does not authorize a run. No provider contract,
upload, worker image or test allowance is changed. The dedicated job cannot be
converted to a test. This is not how ordinary submissions should be launched.

## Release gates

Coordinate a quiet window with the Hub owner. Record the previous and intended
commits. Check there are no transfers, live or pending sealed jobs, staged
finishes (including awaiting final), existing reserved account, unresolved
cleanup or concurrent releases. Run the existing deployment checks and confirm
the exact serving commit on /release. Do not roll back across any pending stage,
uncommitted one-shot upload, outstanding lease or staged finish. Keep the
one-shot-aware service until all are resolved; do not manually edit the database.

## Before a separate authorization

- Confirm fresh operator authorization, noncommercial model rights, remaining
  validation allowance and available project budget including storage, staging
  and overhead. This is **not a dollar cap**. Stop if any are unknown.
- The Hub must use the existing restricted network, shared project and model
  bucket in enable_once.py. Check the exact v7 contract and package, healthy
  enrollment, offline worker and verified previous removal. No other coordinator
  may launch, roll back or reconfigure the service during the window.
- One placement can delay subsequent Enable work until cleanup. Other Enable
  requests stay in their normal queue. Do not run in a busy window.
- Use the reviewed upload client with the exact model manifest pinned in
  enable_once.py. Provision only the new reserved identity (PREFIX + MANIFEST),
  kind baseline, one evaluation, no rotation. Post a single validation manifest
  to the task, not a family, transfer only its own model files and stop **before**
  commit. The standard commit path intentionally refuses this identity. A prior
  attempt, missing blob or unexpected response is a stop; never try another name.

## What an approved operator can do

Within 15 minutes of staging, the local Hub admin command is
`bmb-hub --state STATE enable-validation-once SID --manifest SHA --bucket MODEL_BUCKET --zone ZONE`.
Reuse the actual serving state directory. Use a reviewed Flex zone; do not loop.
The command consumes one slot before cloud placement and does not print a
result. An authorized insert has a 20-minute capacity request, a three-hour VM
runtime limit with deletion, and no Hub fallback placement or repeat handout.
The worker's internal execution policy is unchanged. No claim is allowed more
than an hour after authorization. A delayed result for a claimed job may arrive
until three hours after confirmed placement or until verified removal, whichever
comes first. Read only the matching validation receipt. Never substitute a
different revision or an agent result. A failed or absent result is not zero.

## Failure and recovery

A fully confirmed target uses normal exact-ID cleanup. Wait for verified
removal and lease retirement, then check normal service. A crash or uncertain
insert without a target holds new Enable placements; do not retry, adopt, or
delete by VM name. If the operator process is gone and no target was recorded,
inspect the original operation first. For an authorized attempt, wait at least
3 h 50 min after authorization. Then an admin may use
`bmb-hub --state STATE enable-validation-reconcile SID` to check the same
reservation, the old removal record, an offline node and explicit absence across
all allowed zones. An unresolved check leaves the fence up for investigation.
This command never launches or deletes a VM. It closes only a stranded
reservation as an infrastructure error, without scoring or authorizing a retry.

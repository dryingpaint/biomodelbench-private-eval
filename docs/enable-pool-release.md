# Enable v7: releasing a drained pool

> **Build boundary.** The original guided five-worker image is a finite
> deployment. It does NOT support five-to-five renewal. The protocol
> below requires the [separately signed candidate](enable-guided-swap.md)
> from the first five-worker generation. Never migrate a finite pool ledger.
> Updating source pins does not change the live route, grant approval, create
> capacity or start any workers. Independent qualification is still required.

**Review-only operator library. No rollout permission, default verifier, HTTP
switch, VM operation, provider write or automatic recovery.** Preparation
pauses new scorer assignments, so even preparation on a real Hub requires an
approved change window. It does not stop a worker or an agent. Clients can
continue submitting and checking results; feedback can wait during the drain.
Do not use this procedure as evidence of capacity, throughput or model parity.

## Scope

Keep the one reviewed Enable enrollment, task, node secret, VPC, encrypted
data pointers, active pilot setting and original intake history. Never create
five provider identities or five quota stores. Only ordinary validation can
fan out. A final/test, baseline or `:score` stays serial and exclusive on lane
zero. A registered final candidate is not a request to run a test. A cancelled
job stays cancelled. No one-shot pilot may overlap the switch or run in the
pool. All Hub processes must share one database and file-lock domain and
understand the pool protocol before an operator starts.

| From | Permitted target |
| --- | --- |
| Original enrollment, no pool | Five or one lane |
| Five lanes | One lane, same seed generation **and** SHA-256 |
| Five lanes, renewal-capable build only | Five fresh lanes with the same seed, source and digest, explicitly bound to the retired plan |
| One lane | None in this protocol |

There is no automatic restart, one-to-one replacement, one-to-five expansion
or replay of an old placement plan. Every change must preserve the
entire shared charge and result history, not initialize from the old seed again.
The one-lane target is a pool-aware fallback, not the original worker.

## Order of operations

1. Obtain independent change, scope, isolation, spend and capacity clearance
   first. Qualify the exact replacement image and a pool-aware **one-lane**
   fallback. Confirm all routes, including the launcher, signer, legacy
   reconnect and result handlers, use this release. Keep the original worker
   available. Do not start a cut for an upload-only, refused or blocked node.
2. The operator calls `scorer_drain.prepare_enable_pool(store)` once. It uses
   the standard [scorer drain](scorer-drain.md) on exactly the Enable edge,
   records the predecessor and returns a fresh 32-hex ticket. Preserve it.
   Already handed jobs can report through their original route. A poll
   reserved but not handed needs reconciliation **before** a cut. Never
   clear an assignment, drop a submission, cancel a client or synthesize a
   receipt to make a drain pass.
3. Wait for original results and matching lane receipts. Resolve all uploads,
   one-shot state, uncertain responses and pending cleanup. Have the authorized
   owner independently confirm retirement of every old worker and absence of
   pending transfers or outstanding delivery. An offline clock, empty hello,
   missing VM name, or zero queued jobs is not retirement evidence. Preserve
   the existing launcher record with confirmed removal if it existed.
   During a five-to-one drain, `pool_parked(db)` lets an idle worker leave
   untouched queued jobs for its successor only after matching both holds,
   the exact cut, predecessor and every outstanding receipt. A pause, any
   lane's refusal or an uncertain handout is not a clean drain. A placement
   lock returns a retry, not an idle signal. Neither the idle hint nor a
   successful poll grants approval to release the replacement.
4. Independently reconcile the provider's original charges, reservations,
   receipts and all prior writers. Freeze one shared ledger in the original
   Enable-only bucket under generation preconditions. Bind its exact generation
   and SHA-256 to the plan. Resolve any unknown ownership or lost commit
   before proceeding. The Hub does not examine private data, reseed the
   ledger, re-upload the export or confer attestation rights.
   For fallback or renewal the verifier must independently confirm all five prior
   sessions are closed, all five slots have no job, every prior submission
   is terminal and posted, and the latest shared ledger and its commit
   confirmation agree. Neither a Hub receipt nor a worker hello proves this.
5. Build the exact nonsecret configuration below. Obtain
   `scorer_drain.enable_pool_fingerprint(store, ticket, config)`. It returns a
   commitment, **not** an approval. Have the independent authority bind this
   fingerprint, ticket and canonical configuration to the retirement,
   readiness, provenance and provider approval evidence. The approved provider
   configuration must be the same canonical bytes, not a renamed or reordered
   lane list.
6. The authorized operator supplies
   `release_enable_pool(store, ticket, config, verify_retirement_and_readiness=verifier)`
   from `scorer_drain`. The verifier is called as
   `verifier(ticket, fingerprint, config_copy)` outside Hub locks. It must
   validate the independent evidence against **all three** arguments,
   including scope, current authority, expiry, revocation, actual retired
   identities, protected provider ledger and successor eligibility. Require
   authorization to stay valid through commit. Only literal `True` passes;
   a test verifier or a check of field shapes is not authorization.
7. The Hub excludes placement and in-flight worker requests, recomputes the
   proof under its write lock, and atomically commits `enable_pool:v1`, the
   original node's scorer generation and removal of this cut's holds. No
   enrollment, submission, receipt, charge, pointer or approval is rewritten.
   Independently confirm both settings before any separately authorized
   placement. A placement plan is not a launch approval.

## Exact configuration

Use `enable_pool_config.canonical(config)` (sorted keys, compact JSON,
UTF-8, no trailing newline), with exactly these members:

| Member | Meaning |
| --- | --- |
| `generation` | Exact ticket, 32 lowercase hex digits |
| `slots` | Integer 5 or 1; never a boolean |
| `boots` | Ordered, distinct, fresh 32-lowercase-hex identities, one per lane |
| `digest` | New approved pool-aware image, `sha256:` plus 64 lowercase hex digits |
| `source` | Exact reviewed 40-lowercase-hex source revision |
| `seed_generation` | Pinned provider ledger generation, canonical positive decimal string |
| `seed_sha256` | Ledger seed SHA-256, 64 lowercase hex digits |
| `parent_sha256` | **Only** on an explicit five-to-five renewal: SHA-256 of the exact previous canonical plan, 64 lowercase hex digits. Omit on initial install and fallback. |

The ticket and lane identifiers are not credentials. Keep independent proof
files and approvals outside Hub settings. A retry must not use a new job ID or
reset a principal's daily or lifetime allowance.

## Renewing a retired five-lane generation (new build only)

This operator library supplies no default transport, authorization or cloud
access. It is not a drop-in update for the original image. Independent operator
approval, a matching reviewed worker, authenticated partner-side conditional
manifest replacement, independently verified teardown and a fresh one-use
placement procedure are prerequisites. The original guided setup is for
**initial installation only**. Do not reuse that setup to refresh a manifest.

1. Fully drain as above. Preserve the prior dispatches and the original
   encrypted seed. Verify all five earlier sessions closed and all results
   are posted at both ends. No cancellation, recreation or charging on retry.
   An unstarted, missing or unconfirmed lane is not a clean retirement.
2. Review the exact successor with a fresh ticket and five fresh boots.
   No identity can recur, even after an idle period with no submissions.
   Approve the exact previous manifest and its generation before replacement;
   a missing parent or a stale writer is a stop condition.
3. Use the same approved drain and proof interface as above. The Hub archives
   the old check-ins and binds all historical claims, including empty waves.
   Installing a renewal **does not admit work**. Only lane zero may advance
   the shared ledger. The others can wait up to 20 minutes for this exact
   transition, not initialize, reseed or take a different reservation.
4. The independent operator must verify all five distinct, attested machines,
   the authoritative ledger position, readiness, current approvals, exact
   configuration, and empty local inventories. Hold authority through commit.
   Both the renewal installation and readiness confirmation require
   `still_authorized=...`, a nonblocking local check of the continuing lease,
   held through commit. Never call the provider under the Hub writer lock.
   The Hub pins the existing queue, parked entries, completed results and
   binding across placement. Additional untouched queued work is allowed.
   Call `scorer_drain.confirm_enable_renewal(store, config, verify_ready=..., still_authorized=..., observe_polls=...)`
   once. Its verifier accepts the ticket, evidence fingerprint and exact
   plan copy, and must independently return literal `True` within 30 seconds.
   Within that same deadline, `observe_polls(ticket, proof, plan)` must return
   five ordered `scorer_drain.RenewalPoll` observations. Bind the current
   generation and proof, empty inventory and each distinct approved boot to
   the exact latest accepted Hub HELLO, followed by the worker's actual
   successful GET for work. Require an empty 204 and **one** busy header
   with value `1` (held during renewal even if empty). Check the task and
   request route independently at source, including event order for ties.
   Do not start probes, log bodies or infer polls from five check-ins.
   Use Hub time. Both the fresh inventory and request must be less than 30
   seconds old through commit. Independently check the current inventory for
   each active boot. Do not use the time of reading an old HELLO as a new
   inventory check: HELLOs are staggered and use a different freshness limit.
   An observer is required; none is built in.
   The Hub checks five matching accepting check-ins less than 120 seconds old
   before and after. Missing authority or a changed binding keeps work queued.
   Confirmation expires 20 minutes after installation. Confirm capacity first.
   Expiry removes the pending-start busy hint; it does **not** terminate
   a VM or cap costs. Normal idle shutdown (default 45 minutes) and independent
   operator supervision still apply. Reconcile before taking further action.
   A follower may deliver its own previously committed result on restart;
   it cannot replace an unretired session or repeat the evaluation.
   Heartbeats by themselves never release work. A fresh release after a drain
   needs fresh approval. An uncertain response requires reconciliation.
5. Verify queue continuity, completed results and a single shared allowance
   independently. This proposal does not change billing, the scoring
   contract, the set of cells, batch order, model calls or exclusive finals.
   It improves availability for subsequent waves, not single-job execution time.

## If anything changes

An exception, stale proof, in-flight request, changed binding, mutated queue
entry, missing poll or disputed receipt blocks release. Recheck the exact
state; keep the hold and original evidence. Fresh queued validations may arrive
during verification. A new upload in progress, changed parked candidate,
late heartbeat or changed launch record requires a fresh check. After an
ambiguous operator response read both settings and the cut before deciding
anything; never assume the commit failed. No stock generation-only release
can replace an installed pool. The original image supports only the five-to-one
fallback. A new generation requires a fresh drain, independent approval,
ticket and boot identities. A generic emergency hold cannot override this rule.
Never delete the overlay, reactivate the legacy
image or clone a local worker database.

See `tests/test_enable_pool_release.py` for isolated, synthetic Hub transactions.
They are not cloud, attestation, cost or live-worker tests.

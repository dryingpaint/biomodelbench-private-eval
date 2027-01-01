# Enable v7: request and confirm in the same terminal

**Draft for review. Not installed.** This is the option for an authorized
Enable administrator who will be present for the provider decision. Do not
send an execution command until the approved channel is provisioned, both
operators have verified the prerequisites below and the administrator can
receive independent review and frozen-state hashes. No account delegation,
dataset transfer, background approval, recurring renewal or launch is added.

## Administrator experience

1. Start the verified foreground entry once, in a private terminal. Check
   the project, task and exact old and new images. Confirm **REQUEST** to
   ask for one window. This step cannot change access or pause scoring.
2. **Keep this terminal open.** The current worker must finish normally.
   A durable request can wait here for up to 23 hours. Remain available for
   the decision. Closing the terminal does not undo a recorded request or
   a provider action. Do not repeat the command.
3. When the operator offers a verified quiet window, compare the two
   independently obtained hashes and check the account, image and scope.
   Only then confirm **SWAP** if authorized. The only changes requested of
   Google are the original guided flow's one new manifest object and
   replacement of the approved image condition. No new permissions.
4. Acknowledgment means that BMB received the exact completion record.
   It does **not** mean five workers are live. The administrator may close
   the terminal on that message. Keep the change freeze until BMB verifies
   readiness. If interrupted or uncertain, preserve the records and any
   holds for both operators to reconcile. Do not retry.

This differs from [request only](enable-deferred.md), which needs an
independent executor after the requester leaves, and the
[already-open window](enable-guided-swap.md), which cannot start early.
Use exactly one route. No option is an unattended switch.

## Operator provisioning (required before invitation)

Supply these three files together from the same reviewed revision in a
trusted, owner-controlled directory separate from all mailboxes. Verify
SHA-256 independently before use. Do not mix in older standalone versions.

| File under `deploy/confidential/enable/` | SHA-256 |
| --- | --- |
| `foreground.py` | `900505a5f755fe80821ae4e4445a2572419f8160f17b1f87a50f58666f528c77` |
| `request.py` | `5ff762071a023c1fd98db75f7f37654693056b30a7d6048c90ac1d0011085030` |
| `start.py` | `4f2f7394ff69e59e42405aa666bbbcb42c649f95c1657e7a01fb43da03900c98` |

Use a trusted non-root macOS/Linux terminal running Python 3.11+ in
isolated, no-site, no-bytecode mode (`-ISB`). The signed build, four helper
pins, Google CLI, OpenSSL and independent checks in the guided procedure
are unchanged. Verify operator-side compatibility, authority, capacity,
ledger reconciliation, recovery and scoring parity before proceeding.
A signed image does not demonstrate any of those.

The following is a contract for a **separately approved private transport**;
neither this entry nor the files establish sender identity, operator
attendance or authority. No service, watcher deployment or credentials are
included. Use owner-only real directories (0700), regular files (0600),
canonical sorted compact ASCII JSON with no trailing newline and a fresh
session. Never share a home directory, journal, raw data, login or keys.

* Alongside the [request channel](enable-deferred.md#required-integration-not-provided-by-local-files)
  provide `~/.bmb-enable-handoff/` with empty `outgoing/`, `replies/` and a
  fixed `standby.json` containing exactly `schema=enable-foreground-standby/v1`,
  `session` (independently established request session) and `digest` (the
  full signed image digest). A lock on this file prevents a concurrent
  local command; it cannot prove that an administrator is present.
* Use the existing authenticated receiver, durable once-only recording
  and exact acknowledgment within five seconds. Refresh `channel.json`
  about every five seconds **through completion acknowledgment**. Stage
  replacements outside the request directory on the same filesystem;
  atomically replace only the heartbeat. Retain both linked names of the
  original request and its receipt. The first offer is the only offer.
* Keep scoring live while busy. Before calling `enable_deferred.on_ready`,
  independently confirm attendance, both operator leases, old worker
  retirement and every deferred prerequisite. Confirm again through
  arming. The review cannot predate the request. Reserve the last hour
  of request validity for handoff and another 120 seconds before that for
  staging and delivery. No arming at or after 22 h 58 min. Do not arm if
  the remaining delivery budget cannot be met.
* **Only while polling**, forward the original five verified records to
  `incoming/` and publish the independent short lease as `authorized.json`
  per the [relay contract](enable-guided-swap.md#private-relay-contract-operator-integration-not-a-public-server).
  Publish immutable `offer.json` last, before hour 23. Bind exactly:
  `schema=enable-foreground-window/v1`, `session`, `nonce`, `request_sha256`
  (exact recorded request), `generation` (ticket) and `review_sha256` (exact
  review). Supply the review and seed digests separately to the administrator.
  Do not derive independent confirmations from this packet.
* Continue the five-second authenticated lease updates through delivery.
  Human input can block; enforce expiry, revocation and availability
  independently even when the terminal is idle. A missing or expired lease
  cannot authorize a write. Once the terminal publishes READY and the
  receiver accepts it, return the original durable ACK within 30 seconds;
  never renew the lease after acceptance. Keep the last matching lease in
  place for this readback only. Aged data cannot authorize another action.
* Treat loss of the terminal before confirmed delivery as uncertain. After
  confirmed delivery, independent operator supervision, authority and the
  freeze must outlive the terminal through all five verified intake polls.
  No work is admitted on a partial rollout. Keep finals, tests and baseline
  jobs exclusive. No speedup or capacity is established by this command.

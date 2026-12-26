# Threat model

## Who we defend against

1. **The agent.** We assume its submitted code is hostile. This could come
   from reward hacking, misalignment, or a compromised training environment.
   It can do anything Python can do inside the sandbox, sees the private
   inputs, and can submit as often as its quota allows.
2. **Anyone else who reaches the hub**, or compromises it.
3. **Accidental misconfiguration by the provider.** This is the most likely
   real-world failure.

What is protected: the provider's private inputs and answers. What also
matters: the integrity of the benchmark numbers.

## Verdict on the proposal

The architecture is the right one. Shipping code to the data, running it in
an isolated container, and returning only gated metrics beats every
alternative we considered (see the last section). But three claims in the
proposal do not hold as written. The implementation is built around fixing
them.

**1. "The container can only export what the scorer outputs" is not a privacy guarantee.**
The submitted code sees the private inputs and chooses the predictions. The
scorer computes metrics from those predictions. So the code can make the
metrics depend on the data on purpose. For example: "if row 17's sequence
starts with M, predict all zeros; otherwise predict the true model." The
Spearman correlation then reveals one bit about row 17. A 3-decimal metric
can carry about 11 bits per submission. The same works for answers: varying
one row's prediction and watching the RMSE reveals that row's label (a
classic leaderboard attack). Output formats cannot close this channel, because
the metric is a function of the data by definition. It can only be
**narrowed and counted.** `bmb-eval check` prints that count.

**2. "Approved error formats" are a second channel.** The code chooses whether
to crash, time out, run out of memory, or emit a malformed column, and each
choice selects a different error code. The proposal treats errors as safe
because their *format* is fixed. Their *choice* still carries information. It
is counted in the budget too (about 6 bits).

**3. Timing is a third channel.** If results appear as soon as a run finishes,
the code can sleep for a data-dependent number of seconds. That is about 11
bits per submission over a 30-minute timeout. Setting `release_after_s` to at
least the total timeout closes it. Results are then hidden as `pending` until
a fixed time after submission.

Two further points the proposal does not address:

- **The export check has to sit outside the container that runs the agent's
  code.** If the gate runs in the same container, the code can bypass it. Here
  the gate runs in the controller process, which never runs submitted code.
- **Adaptive overfitting.** Even an honest agent that evaluates many times
  against one private set will overfit to it, and its score will be
  optimistic. The first Capable test showed this: the agent ran ablations
  against the private set. The optional `split` in the contract (off by default) addresses this:
  - The provider's node randomly splits the rows, with a secret seed, into
    validation and test sets.
  - Agents are only ever shown, and scored on, the validation rows.
  - BioModelBench requests final evaluations on the test rows
    (`bmb-hub final`). The node runs at most `final_evaluations` of them,
    enforced on the provider's machine. BioModelBench's own reference
    models have a separate cap, `baseline_final_evaluations` (default 0).
    A hub that mislabels agents' finals as baselines gets at most both
    caps together, which is the budget the provider approved.
  - Final scores are visible to BioModelBench only. Only the final score
    counts.

## The worst-case leakage budget

For each task, `leakage.py` computes an upper bound on what one submission
can carry:

```
bits ≤ log2(distinguishable metric outcomes + distinguishable error outcomes) + timing bits
```

For the example task (3 metrics at 3 decimals, 30-minute timeout,
results released on finish, 200 lifetime submissions) the bound is **47
bits per submission and about 9,300 bits over the lifetime**. That is roughly
1.2 KB: enough for about a hundred short sequences, or the labels of a few
thousand rows at one bit each. Honest submissions reveal far less. This is
the limit for a hostile one.

Providers see this bound as rows, not bits: `leakage.rows_recoverable` divides
the lifetime bits by the bits needed to recover one row's hidden answers
(about 10 per number, for 3 significant digits; 1 per yes/no;
log2(choices) per category). For the example task that is about 940 rows'
values. Tasks whose answers live in private files fall back to an amount of
information (KB).

How to shrink it, from most to least effective:

| Lever | Effect |
|---|---|
| `submissions_total` | Lifetime bits per submitter scale linearly with it. The main control for one agent run; the number of runs multiplies it. |
| `release_after_s` ≥ total timeout | Removes about 11 bits per submission. |
| Fewer metrics / fewer `decimals` / tighter metric bounds | Each 3-decimal correlation costs about 11 bits; each decimal dropped saves about 3.3 bits per metric. |
| `ladder_step` (the Ladder mechanism) | Most submissions return only "not improved"; information grows roughly logarithmically, not linearly, with submissions. |
| Larger test set | Each row's influence on an aggregate shrinks, so targeted single-row probing needs more submissions. |

**Metric design matters too.** Avoid metrics that expose a single row:
max/min error, per-row or per-class counts on rare classes, anything defined
on a tiny subset. A "max absolute error" metric with constant predictions
returns your most extreme label directly.

## Attacks and defenses

| Attack | Defense | Where | Residual risk |
|---|---|---|---|
| Send data out over the network | `--network none`. No interfaces except loopback. | `sandbox.py` | Container escape (see below) |
| Read the answers | Predict sandbox never mounts answers; each file is mounted individually, never its directory | `runner.py` | None known |
| Write private data somewhere it is later exported | Read-only root, read-only mounts, no writable host path; output only via a byte-capped pipe | `sandbox.py` | None known |
| Smuggle data in error messages or stdout | Fixed list of error codes; stderr stays in the provider-only run log | `errors.py`, `runner.py` | Choice of code: counted in the budget |
| Encode data in the metric | Gate: exact names, numeric, bounded, rounded | `contract.py:gate_metrics` | **Inherent; bounded by the budget** |
| Encode data in timing | `release_after_s` hides results until a fixed time | `store.py` | Open unless configured; counted in the budget |
| Exploit the predictions parser next to the answers | Untrusted parquet is parsed in a separate validate sandbox **without answers**; the scorer only loads plain numpy arrays (`allow_pickle=False`) | `sandbox_entry/validate.py` | Exploiting the validator gains nothing it could not already do |
| Fill the provider's disk or memory | tmpfs and memory caps, pid limit, capped stdout, `--log-driver none` (Docker's default would copy stdout, possibly containing private data, to `/var/lib/docker`) | `sandbox.py` | None known |
| Malicious bundle manifest (paths like `../`, absolute paths, huge sizes) | Manifests are validated before any download; only regular files at safe relative paths; size cap per task | `blobs.py` | None known |
| Tampered model files (in storage or in transit) | Every file is checked against its sha256 before entering the node's cache; a mismatch rejects the submission | `blobs.py` | None known |
| One agent planting a bad file under another's hash | Hub storage is per agent; nodes verify hashes anyway | `hub.py` | None known |
| Tar tricks (symlinks, `..`, devices, decompression bombs) | Rejected before extraction; "data" extraction filter | `bundle.py` | None known |
| Fork bomb, CPU exhaustion | `--pids-limit`, `--cpus`, timeouts | `sandbox.py` | None known |
| Covert channel between concurrent runs | One run at a time (container nodes, `max_parallel: 1`) | `node.py` | A Modal node runs up to `modal.max_jobs` at once, possibly on shared hosts (below) |
| Container or kernel escape | Capabilities dropped, no-new-privileges, non-root; **gVisor recommended** | `sandbox.py` | Without gVisor, a host-kernel bug = escape. This is the largest remaining technical risk. |
| Silently swapped scorer, contract, data or image | Fingerprint lock; node refuses until re-approved and alerts | `approval.py` | Someone with root can re-approve |
| Tampering with run history | Hash-chained audit log | `audit.py` | Root can rewrite the whole chain; copy the latest hash off the machine periodically |
| Spamming alerts (deliberately crashing the parser) | Infra alerts fire only at the N-th *consecutive* failure | `runner.py` | Mild nuisance |
| Stolen agent token | Hashed at rest on the hub; per-agent daily quota and global lifetime cap enforced **on the node** | `hub.py`, `node.py` | Rotate tokens |
| Attack on the provider's network | The node opens no ports; it only makes outbound HTTPS calls to the hub | `node.py` | None known |
| Compromised hub | The hub never holds provider data. It can send hostile bundles, which every bundle is assumed to be anyway. It cannot change a task's contract or scorer after the provider approves: the node keeps its own copy under the approval lock, and quotas, release timing and the output gate all run on the node | `node.py`, `approval.py` | Where several nodes serve a task, what the others used of its caps is the hub's word. It is only ever added to the node's own count, so a hub that lies allows at most each node its full caps: N nodes, N times the budget. A hub could hand a *new* provider a hostile scorer at connect time. That scorer still runs sandboxed and gated, so it can leak no more than the budget shown at approval |
| Per-group metrics multiply leakage | Each group is a separately bounded metric, and the budget counts every one | `contract.py`, `leakage.py` | Operators must keep group counts small |
| A file column pointing at the answers | File paths must stay inside the data folder and may not name the samples table; only listed columns and files are linked into the model's folder | `prepare.py` | A provider could put answers inside a pass-through file themselves; the approval summary lists every file the model will see |
| Node running on the provider's main data server | Same sandbox; only the task's two files are mounted | `sandbox.py` | A container escape would reach everything that account can read. Use gVisor, or a dedicated account or VM |
| Modal node: read the answers or the other half | One read-only Modal Volume per task and kind (validation inputs, test inputs, answers, task folder); each stage's mounts are checked against an allowlist before it starts, so predict never gets answers, the scorer or the other half. Model files reach predict only through a read-only volume of that bundle's files alone, staged by a trusted sandbox and shared only by jobs of the byte-identical bundle | `modal_backend.py` | None known |
| Modal node: data on Modal changed after approval | `modal-sync` records what it uploaded (tree hashes as in the approval fingerprint, and every file's size and sha256); the fingerprint holds the manifest's hash; the node accepts no work while the manifest on Modal differs, or (checked hourly) a volume's files differ from it | `modal_sync.py`, `node.py` | Someone in the `bmb-eval` environment could change a file without changing its size between hourly checks |
| Modal node: answers readable outside the node | The data lives in the restricted `bmb-eval` Modal environment; agent runs execute in `main` and can't open it (`deploy/modal/isolation_probe.py` checks) | Modal RBAC | **Members of the `bmb-eval` environment and workspace admins can read the labels. Modal (and its cloud providers) process the data as a sub-processor.** Use it for public-data tasks, or with the provider's consent |
| Modal node: concurrent jobs on shared hosts | Each stage is its own gVisor sandbox with its own GPUs; jobs never share a container | Modal | Concurrent jobs (this node's and other Modal customers') may share a physical host: cache-timing or GPU-contention covert channels between two submissions are not closed. Set `modal.max_jobs: 1` to remove the ones between our own jobs |
| Family batching: one model sees several tasks' inputs (`batch_families`, off by default) | Only on a node that opted in (in its approval fingerprint; refused on the sealed node), only for that node's tasks, one half, GPU or CPU tasks apart. Batched predict still never mounts answers, a task folder or the other half; validate and score stay one sandbox per task | `sandbox.py:check_mounts`, `modal_backend.py`, `runner.py`, `node.py` | See "Family batching" below: inputs cross between the batched tasks. For public data only |
| Modal node: faking an infrastructure failure for free retries | Only Modal's own errors and a sandbox that vanished without its launcher's report count as infrastructure; a sandbox killed for memory (exit 137) is the model's `predict_resource_limit`, and a launcher that doesn't report in time is the model's timeout. A job is handed back uncounted at most twice by each node | `modal_backend.py`, `node.py` | A model that could make its sandbox vanish gets at most two extra, unreported runs per submission and node serving the task |

`bmb-eval selftest` runs the first half of this table as real attack bundles
against the live sandbox. A configuration error, such as forgetting
`--network none` or using an image with a writable root, shows up as `FAIL`
before any private data is exposed.

### What a Modal sandbox doesn't have

ContainerSandbox's engine flags have no Modal equivalent. The trusted launcher
(`modal_entry.py`, root inside the sandbox) restores most of them for the stage
it runs as uid 65534:

| Container node | Modal node |
|---|---|
| `--network none` | `block_network=True` |
| gVisor optional (`runtime: runsc`) | gVisor always |
| `--read-only` root | Not configurable. The root filesystem is writable by root, but the stage runs as uid 65534, which owns nothing, so it can write only `/tmp` (the sandbox's own disk, discarded with it) |
| `--cap-drop ALL`, `no-new-privileges` | Not configurable for the container; the launcher's switch to uid 65534 drops every capability, and it sets `no_new_privs` |
| `--pids-limit` | Not configurable; `RLIMIT_NPROC` on uid 65534 (which runs nothing else) |
| `--memory` | The container's memory limit (contract + 2 GB for the launcher; a kill there is exit 137, `predict_resource_limit`), plus a data limit (CPU stages) or a watchdog on the stage's memory (GPU stages) at the contract's limit |
| `--tmpfs /tmp` size cap | Not configurable: `/tmp` is the container's disk, as big as Modal makes it |
| `--log-driver none` | Stage output goes to files in the sandbox and to the controller, never to Modal's logs |
| Files bind-mounted one by one | Whole volumes, one per task and kind: validate and score also see the rest of their half's inputs folder (predict sees it anyway) |
| Image built and pinned per release, its stamp checked | A separate image (`sandbox/modal/`), its Modal id in the approval fingerprint; the node refuses work when the image is older than its code |

### Family batching

A family submission scores one model on many datasets, one job per dataset. On a
node with `batch_families: true` the jobs of one bundle, split and agent share one
predict sandbox: the model loads once and predicts each dataset in turn (its own
inputs folder at `/data/inputs/<i>`). What changes:

- **The model sees every batched task's inputs together.** It can carry what it read
  in one task's inputs into another task's predictions, and so out through that
  task's metrics; each task's leakage budget then bounds what leaves about the
  batched tasks together, not about itself alone. It never sees any task's answers,
  the scorer, or the other half. This is why batching is for our own public-data
  nodes and never a provider's: a provider approved its task's budget, not the
  family's. Turning it on changes the approval fingerprint.
- **Timing across tasks.** A batched task's result is ready when the batch is, which
  depends on how long the model took on the tasks before it. Results are still
  released no earlier than each task's own `release_after_s`; a batch that runs past
  that releases results at a time other tasks' data could influence.
- **Per-task outcomes come from inside the sandbox.** Each task's status (ok, its
  error code, too large, out of time) is a frame the batched process writes, not the
  process's exit code. The model chooses those as it chooses an exit code, from the
  same fixed list; the controller parses frames without parsing any parquet, and caps
  each at its task's output limit. Each task's time limit is a timer in that process
  the model could defeat, gaining at most the batch's whole limit (the sum of its
  tasks' limits, at most `batch_max_predict_s`).
- **No extra runs.** If the batch dies, the tasks it hadn't finished run again, each
  alone, as they would have without batching; each job is evaluated and counted once.

## What this design does not protect

- **Benchmark integrity against the provider.** The provider runs the scorer
  and could report whatever it likes. To address this: have the node sign
  results with a key registered with BioModelBench and include the approved
  fingerprint in the signature. For hard guarantees, use a confidential VM
  with remote attestation (see below).
- **The agent's weights against the provider.** Bundles are deleted after each
  run by default (`retain_bundles: false`), but the provider has root on the
  machine.
- **Membership inference** within the budget. A hostile submission can test
  whether a specific known sequence is in the private set: one targeted bit.
  If cohort membership itself is sensitive (for example, patient data), use a
  very small `submissions_total` or add noise to the metrics.

## Alternatives considered

| Approach | What it fixes | What it doesn't | Use it? |
|---|---|---|---|
| **This design** (code to data, sandbox, gated metrics, budget) | Direct data access, free-text leaks, misconfiguration | Metric channel (bounded) | Yes: the baseline |
| **Constrained model format** (ONNX or safetensors, run by trusted code) | Removes arbitrary code execution, so the error, timing and escape channels mostly disappear | Metric channel; limits which models agents can build | **Recommended high-assurance tier** for sensitive providers |
| **Differential privacy on metrics** (add noise at the gate) | Formal per-row privacy guarantee | Noise reduces the training signal; the privacy budget runs out | Optional add-on for clinical data |
| **Confidential VMs / TEEs** (SEV-SNP, TDX, H100 confidential compute) | Proves to BioModelBench which scorer ran (integrity); protects weights from the provider | Nothing about the metric channel | Later, if result integrity is disputed |
| **Federated learning** | Training on private data | Wrong problem: we only need evaluation | No |
| **Synthetic data only** | Everything | Doesn't measure real performance | No, but agents should use `bmb-eval dryrun` on synthetic data to avoid wasting private submissions |

**Bottom line:** no design avoids the metric channel. Any evaluation that
returns a useful number reveals something about the data it was computed on.
The robust approach is to make that leakage explicit, bounded, and part of
what the provider agrees to: here, `bmb-eval check` plus quotas. Next upgrades,
in order:

1. Make gVisor mandatory.
2. Turn on `split` (a held-out test set, off by default) for tasks with many evaluations.
3. Add an ONNX-only tier.
4. Make the hub's scorer and contract delivery verifiable (signed task packages).
5. Sign results with the node's key so BioModelBench can verify their origin.

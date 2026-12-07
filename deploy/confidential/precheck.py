"""The sealed node's self-test (the node's own code path) on each provider task folder in /precheck/tasks,
with synthetic rows shaped by its contract. Run inside the sealed-node image before publishing it."""
import shutil, sys
from pathlib import Path
from bmb_eval import approval
from bmb_eval.cli import _selftest
from bmb_eval.confidential import _traversable, write_config
from bmb_eval.config import Config
from bmb_eval.contract import Contract
from bmb_eval.taskcheck import synth_data

total = 0
for src in sorted(d for d in Path("/precheck/tasks").iterdir() if d.is_dir() and not d.name.startswith(".")):
    c = Contract.load(src / "contract.yaml")
    task = c.id                       # folder names may differ (e.g. one folder per compute level)
    root = Path("/run/tmp/pre") / src.name
    shutil.rmtree(root, ignore_errors=True)
    task_dir = root / "tasks" / task
    shutil.copytree(src, task_dir)
    inputs, answers = synth_data(c, 300, 0)
    data = root / "private" / task
    half = len(inputs) // 2
    for name, part in (("inputs_validation", inputs.iloc[:half]), ("inputs_test", inputs.iloc[half:])):
        (data / name).mkdir(parents=True)
        part.to_parquet(data / name / "samples.parquet", index=False)
    answers.to_parquet(data / "answers.parquet", index=False)
    node = {"hub": "http://unused.invalid", "node_id": "precheck", "secret": "precheck", "task": task}
    cfg_path = write_config(root, {task: (task_dir, data, node)}, "confidential", Path("/var/bmb/blobs"))
    (root / "state").mkdir(exist_ok=True)
    _traversable(root)
    cfg = Config.load(cfg_path)
    approval.approve(cfg)
    lim = cfg.tasks[task].contract.limits
    print(f"PRECHECK {src.name}: cpus {lim.cpus}, memory {lim.memory}", flush=True)
    failures = []
    try:
        failed = _selftest(cfg, task, verbose=True, failures=failures)
    except TypeError:   # an image from before the failures argument: names are in the PASS/FAIL lines
        failed = _selftest(cfg, task, verbose=True)
    print(f"PRECHECK {src.name}: failed {failed} {failures}", flush=True)
    total += failed
print(f"PRECHECK total failed {total}", flush=True)
sys.exit(1 if total else 0)

"""Operator tooling: check-task, the disk and cache defaults, and the node's logs."""
from __future__ import annotations

import collections
import json
import shutil
import subprocess
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from bmb_eval import audit, cli, config as config_mod, taskcheck
from bmb_eval.config import Config
from bmb_eval.contract import Field, check_frame
from bmb_eval.prepare import DataError, apply_split, prepare

EX = Path(__file__).resolve().parents[1] / "examples" / "tasks"
PROPERTY = EX / "property_prediction"


# ------------------------------------------------------------------ check-task

@pytest.mark.parametrize("task", sorted(p.name for p in EX.iterdir() if (p / "contract.yaml").exists()))
def test_check_task_passes_every_example(task, capsys):
    assert taskcheck.check(EX / task) == 0, capsys.readouterr().out
    out = capsys.readouterr().out
    assert "check-task passed" in out and "random predictions" in out and "bits/submission" in out


def _draft(tmp_path, score=None, contract=None) -> Path:
    d = tmp_path / "draft"
    shutil.copytree(PROPERTY, d, ignore=shutil.ignore_patterns("bundle"))
    if score:
        (d / "score.py").write_text(score((d / "score.py").read_text()))
    if contract:
        (d / "contract.yaml").write_text(contract((d / "contract.yaml").read_text()))
    return d


def test_check_task_names_metrics_the_contract_doesnt_declare(tmp_path, capsys):
    # The draft ADMET task: the scorer prefixed each group with its source, `per:` didn't,
    # and the version was a string. Both were found only at the first real submission.
    d = _draft(tmp_path, score=lambda s: s.replace('f"mae[{e}]"', 'f"mae[source_a|{e}]"'),
               contract=lambda s: s.replace("version: 1", 'version: "2.0"'))
    with pytest.raises(SystemExit) as e:
        cli.main(["check-task", str(d)])
    assert e.value.code == 1
    out = capsys.readouterr().out
    assert "version must be written as an integer" in out and "'2.0'" in out
    assert "3 metric(s) emitted but not declared: mae[source_a|clearance], mae[source_a|logD]" in out
    assert "3 declared metric(s) not emitted: mae[clearance], mae[logD], mae[solubility]" in out
    assert "check-task: " in out and "problem(s)" in out


def test_check_task_finds_a_scorer_that_skips_groups_without_rows(tmp_path, capsys):
    d = _draft(tmp_path, score=lambda s: s.replace("for e in ENDPOINTS:",
                                                   "for e in df['endpoint'].unique():"))
    assert taskcheck.check(d) > 0
    out = capsys.readouterr().out
    assert "ok    random predictions" in out              # every group present: fine
    assert "FAIL  no rows with endpoint=" in out and "declared metric(s) not emitted" in out


def test_check_task_finds_nulls_and_out_of_bounds_values(tmp_path, capsys):
    d = _draft(tmp_path, score=lambda s: s.replace(
        "min(float(np.mean(np.abs(y - p))), 100.0) if len(g) else 0.0",
        "float(np.mean(np.abs(y - p))) if len(g) else None"))
    assert taskcheck.check(d) > 0
    out = capsys.readouterr().out
    assert "outside the declared bounds: mae[" in out             # random predictions: huge errors
    assert "None but not declared nullable: mae[" in out          # a group with no rows


def test_check_task_explains_a_contract_that_doesnt_load(tmp_path, capsys):
    d = _draft(tmp_path, contract=lambda s: s.replace("headline: spearman_macro\n", ""))
    assert taskcheck.check(d) == 1
    assert "contract.yaml is missing 'headline'" in capsys.readouterr().out
    (d / "contract.yaml").write_text("id: [unclosed\n")
    assert taskcheck.check(d) == 1
    assert "isn't valid YAML" in capsys.readouterr().out


def test_check_task_uses_real_shaped_rows_when_given(tmp_path, capsys):
    # A scorer that accepts only real combinations of inputs fails on synthetic rows,
    # and says to pass --data; with the provider-style rows it passes.
    d = _draft(tmp_path, score=lambda s: s.replace(
        "def score(df):\n", "def score(df):\n    assert set(df['assay'].dropna()) <= {'A1'}\n"))
    assert taskcheck.check(d) > 0
    assert "pass --data with a few real-shaped rows" in capsys.readouterr().out
    rng = np.random.default_rng(0)
    pd.DataFrame({"sample_id": [f"s{i}" for i in range(40)], "smiles": "CCO",
                  "endpoint": [["solubility", "logD", "clearance"][i % 3] for i in range(40)],
                  "assay": "A1", "measured": rng.normal(size=40)}).to_csv(tmp_path / "rows.csv", index=False)
    cli.main(["check-task", str(d), "--data", str(tmp_path / "rows.csv")])
    out = capsys.readouterr().out
    assert "40 rows from" in out and "check-task passed" in out


def _split_draft(tmp_path, score=None):
    split = ("  - {name: partition, type: string, allowed: [validation, test]}\n"
             "split: {by_column: partition, final_evaluations: 3}\n")
    return _draft(tmp_path, score=score,
                  contract=lambda s: s.replace("metrics:\n", split + "metrics:\n"))


def test_check_task_scores_one_half_of_a_by_column_split(tmp_path, capsys):
    # An evaluation scores the validation rows or the test rows, never a mix, so a scorer
    # may refuse one (the H&E per-cell task does). check-task has to do the same.
    d = _split_draft(tmp_path, score=lambda s: s.replace(
        "def score(df):\n",
        "def score(df):\n"
        "    if df['partition'].nunique() != 1:\n"
        "        raise ValueError('mixed partitions')\n"))
    assert taskcheck.check(d) == 0, capsys.readouterr().out
    out = capsys.readouterr().out
    assert "split 'partition': checking the" in out and "validation rows" in out
    assert "check-task passed" in out


@pytest.mark.parametrize("labels", [
    ["train", "train"], ["validation", " Train "], ["test", "other"], ["test", None, "other"],
    ["validation", None], ["test", "unexpected_sample_value"],
])
def test_check_task_rejects_invalid_split_before_selecting_rows(tmp_path, capsys, labels):
    d = _split_draft(tmp_path)
    c, _, _ = taskcheck.load(d)
    inputs, answers = taskcheck.synth_data(c, n=len(labels), seed=0)
    answers["partition"] = labels
    data = tmp_path / "rows.csv"
    inputs.merge(answers, on=c.key).to_csv(data, index=False)

    prepare(c, data, tmp_path / "prepared")
    with pytest.raises(DataError, match="Column 'partition' must be 'validation' or 'test'") as err:
        apply_split(c, tmp_path / "prepared")
    assert taskcheck.check(d, data=data) == 1
    out = capsys.readouterr().out
    assert f"FAIL  --data: {err.value}" in out
    assert "unexpected_sample_value" not in out
    assert "random predictions" not in out


def test_check_task_rejects_duplicate_keys_across_partitions(tmp_path, capsys):
    d = _split_draft(tmp_path)
    c, _, _ = taskcheck.load(d)
    inputs, answers = taskcheck.synth_data(c, n=2, seed=0)
    rows = inputs.merge(answers, on=c.key)
    rows.loc[1, c.key] = rows.loc[0, c.key]
    rows["partition"] = ["validation", "test"]
    data = tmp_path / "rows.csv"
    rows.to_csv(data, index=False)

    assert taskcheck.check(d, data=data) == 1
    out = capsys.readouterr().out
    assert "FAIL  --data: Duplicate sample keys in fixed split." in out
    assert "random predictions" not in out


@pytest.mark.parametrize("labels, expected", [
    (["test", " Validation ", "VALIDATION"], [1, 2]), ([" TEST ", "test"], [0, 1]),
])
def test_check_task_normalizes_split_and_prefers_validation(tmp_path, labels, expected):
    c, _, _ = taskcheck.load(_split_draft(tmp_path))
    inputs, answers = taskcheck.synth_data(c, n=len(labels), seed=0)
    answers["partition"] = labels
    selected, truth, _ = taskcheck.one_partition(c, inputs, answers)
    pd.testing.assert_frame_equal(selected, inputs.iloc[expected].reset_index(drop=True))
    pd.testing.assert_frame_equal(truth, answers.iloc[expected].reset_index(drop=True))


def _one_value(c, inputs, answers):
    return next(x.answers for x in taskcheck.cases(c, inputs, answers)
                if x.name.startswith("answers all one value"))


def test_check_task_keeps_each_rows_width_when_answers_are_all_one_value():
    # List answers can carry meaning in their width (a panel's markers, in order). The
    # one-value case flattens the values and leaves each row's own length alone.
    c, _, _ = taskcheck.load(EX / "msms_peaks")
    inputs, answers = taskcheck.synth_data(c, n=12, seed=0)
    one = _one_value(c, inputs, answers)
    widths = [len(v["mz"]) for v in answers["true_peaks"]]
    assert [len(v["mz"]) for v in one["true_peaks"]] == widths
    assert len(set(widths)) > 1, "synthetic peak lists should vary in length"
    first = next(x for v in answers["true_peaks"] for x in v["mz"])
    assert {x for v in one["true_peaks"] for x in v["mz"] + v["intensity"]} == {first}


def test_check_task_keeps_string_and_empty_list_widths():
    c, _, _ = taskcheck.load(EX / "tf_ranking")
    inputs, answers = taskcheck.synth_data(c, n=3, seed=0)
    answers["true_tfs"] = [{"tf": []}, {"tf": ["A", "B"]}, {"tf": ["C"]}]
    one = _one_value(c, inputs, answers)
    assert one["true_tfs"].tolist() == [{"tf": []}, {"tf": ["A", "A"]}, {"tf": ["A"]}]
    c.answers[-1].items[0].in_input = "candidates"
    inputs["candidates"] = [[], ["A", "B"], ["C"]]
    assert _one_value(c, inputs, answers)["true_tfs"].equals(answers["true_tfs"])

    c, _, _ = taskcheck.load(EX / "msms_peaks")
    inputs, answers = taskcheck.synth_data(c, n=3, seed=0)
    answers["true_peaks"] = [{"mz": [], "intensity": []} for _ in range(3)]
    assert _one_value(c, inputs, answers)["true_peaks"].equals(answers["true_peaks"])


def test_check_task_reports_malformed_list_answers(tmp_path, capsys):
    task = EX / "msms_peaks"
    c, _, _ = taskcheck.load(task)
    inputs, answers = taskcheck.synth_data(c, n=2, seed=0)
    answers["true_peaks"] = [{"mz": [1.0]}, {"mz": [2.0]}]
    data = tmp_path / "rows.parquet"
    inputs.merge(answers, on=c.key).to_parquet(data, index=False)
    assert taskcheck.check(task, data=data) == 1
    assert "FAIL  --data: Invalid list answer column 'true_peaks'" in capsys.readouterr().out


def test_check_task_list_constants_respect_item_types_and_bounds():
    c, _, _ = taskcheck.load(EX / "msms_peaks")
    inputs, answers = taskcheck.synth_data(c, n=2, seed=0)
    c.answers[-1].items = [Field("mz", "float", min=10), Field("intensity", "float", max=1),
                           Field("count", "int", min=1)]
    answers["true_peaks"] = [
        {"mz": np.array([10.5]), "intensity": np.array([0.5]), "count": np.array([12])},
        {"mz": [13.5, 14.5], "intensity": [0.2, 0.3], "count": [2, 3]},
    ]
    one = _one_value(c, inputs, answers)
    assert check_frame(c.answers, one, strict_columns=True) is None
    assert one["true_peaks"].iloc[1] == {
        "mz": [10.5] * 2, "intensity": [0.5] * 2, "count": [12] * 2}


def test_quoted_whole_number_versions_still_load(tmp_path):
    from bmb_eval.contract import Contract
    d = _draft(tmp_path, contract=lambda s: s.replace("version: 1", 'version: "3"'))
    assert Contract.load(d / "contract.yaml").version == 3
    (d / "contract.yaml").write_text((d / "contract.yaml").read_text().replace('"3"', '"2.0"'))
    with pytest.raises(ValueError, match="version must be a whole number"):
        Contract.load(d / "contract.yaml")


# ------------------------------------------------------------------ disk and cache

Usage = collections.namedtuple("Usage", "total used free")


def test_connect_still_refuses_a_nearly_full_disk(tmp_path, monkeypatch):
    # conftest turns the check off for the suite; the production threshold is unchanged.
    from bmb_eval.contract import Limits
    monkeypatch.setattr(cli, "MIN_FREE_GB", 20)
    monkeypatch.setattr(cli.shutil, "disk_usage", lambda p: Usage(500 << 30, 490 << 30, 10 << 30))
    assert any("Less than 20 GB of disk is free" in p for p in cli.hardware_problems(Limits(), tmp_path))
    monkeypatch.setattr(cli.shutil, "disk_usage", lambda p: Usage(500 << 30, 400 << 30, 100 << 30))
    assert cli.hardware_problems(Limits(), tmp_path) == []


def _node_config(tmp_path, **extra) -> Path:
    p = tmp_path / "config.yaml"
    p.write_text(json.dumps({"node_name": "t", "tasks": {},
                             "sandbox": {"backend": "local", "i_understand_local_backend_is_not_isolated": True},
                             **extra}))
    return p


def test_cache_defaults_to_half_a_small_disk_and_keeps_explicit_settings(tmp_path, monkeypatch):
    seen = []

    def disk(p):
        seen.append(Path(p))
        return Usage(290 << 30, 0, 290 << 30)
    monkeypatch.setattr(config_mod.shutil, "disk_usage", disk)
    assert Config.load(_node_config(tmp_path)).cache_gb == 145          # not 300 on a 290 GB disk
    assert seen[-1] == tmp_path                                         # state/blobs doesn't exist yet
    monkeypatch.setattr(config_mod.shutil, "disk_usage", lambda p: Usage(2000 << 30, 0, 2000 << 30))
    assert Config.load(_node_config(tmp_path)).cache_gb == 300
    assert Config.load(_node_config(tmp_path, cache_gb=500)).cache_gb == 500


def test_check_warns_about_a_cache_bigger_than_its_disk(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(cli.shutil, "disk_usage", lambda p: Usage(290 << 30, 0, 290 << 30))
    with pytest.raises(SystemExit):                     # the local backend is an error
        cli.main(["--config", str(_node_config(tmp_path, cache_gb=300)), "check"])
    assert "WARN  cache_gb is 300 but the disk holding" in capsys.readouterr().out


# ------------------------------------------------------------------ logs

def test_logs_and_status_show_recent_audit_events_readably(tmp_path, monkeypatch, capsys):
    cfg_path = _node_config(tmp_path)
    cfg = Config.load(cfg_path)
    audit.record(cfg.state_dir, "node_start", requeued=0)
    for i in range(3):
        audit.record(cfg.state_dir, "run", run_id=f"r{i}", task="t", status="ok", bundle_sha256="ab" * 32)
    audit.record(cfg.state_dir, "hub_unreachable", error="timed out")
    cli.main(["--config", str(cfg_path), "logs", "-n", "2"])
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 2 and "run_id=r2" in lines[0] and "hub_unreachable" in lines[1]
    assert lines[0].endswith("bundle_sha256=abababababab") and '"hash"' not in lines[0] and "prev=" not in lines[0]
    cli.main(["--config", str(cfg_path), "logs", "--event", "run", "-n", "2"])
    assert [ln.split("run_id=")[1].split()[0] for ln in capsys.readouterr().out.splitlines()] == ["r1", "r2"]
    monkeypatch.setattr(cli.shutil, "which", lambda name: None)       # no systemd here
    cli.main(["--config", str(cfg_path), "status"])
    out = capsys.readouterr().out
    assert "recent" in out and "hub_unreachable" in out and "error=timed out" in out


def test_service_unit_sends_output_to_the_journal_unbuffered(tmp_path, monkeypatch):
    cfg = Config.load(_node_config(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setattr(cli.platform, "system", lambda: "Linux")
    monkeypatch.setattr(cli.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(cli.subprocess, "run", lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, "", ""))
    assert cli._install_service(cfg)[0]
    unit = (tmp_path / "home" / ".config/systemd/user/bmb-eval.service").read_text()
    assert "Environment=PYTHONUNBUFFERED=1\n" in unit

"""Run record: which code, data, model files and settings produced the numbers on the dashboard.
    python agents/manifest.py     -> outputs/manifest.json, outputs/model_cards.md, one more line in outputs/runs.jsonl
It measures nothing itself; every metric is copied from the file the model's own run wrote.
"""
import hashlib
import importlib.metadata
import json
import platform
import subprocess
import sys
import time
from dataclasses import asdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "agents")]
OUT = ROOT / "outputs"

# The raw data files whose fingerprints are recorded.
DATA = ["data/raw/bgl/BGL.log", "data/raw/openstack/openstack_normal1.log", "data/raw/openstack/openstack_normal2.log",
        "data/raw/openstack/openstack_abnormal.log", "data/raw/openstack/anomaly_labels.txt", "loghub/HDFS/HDFS_2k.log"]


# SHA-256 fingerprint of a file, read in 1 MB pieces. It proves which exact data produced the numbers.
def sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


# Size and fingerprint of each file that exists.
def files(paths):
    return {p.relative_to(ROOT).as_posix(): dict(bytes=p.stat().st_size, sha256=sha(p)) for p in paths if p.is_file()}


# Run a git command and return its output, or None if git is not available.
def git(*args):
    try:
        return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


# Read a result file from outputs/, or None if it does not exist.
def load(path):
    p = OUT / path
    return json.load(open(p, encoding="utf-8")) if p.exists() else None


# Installed version of each package in requirements-app.txt.
def packages():
    names = [l.split("==")[0] for l in (ROOT / "requirements-app.txt").read_text(encoding="utf-8").split() if "==" in l]
    out = {}
    for n in names:
        try:
            out[n] = importlib.metadata.version(n)
        except importlib.metadata.PackageNotFoundError:
            out[n] = None
    return out


# The detector and forecast settings in use, read from the code itself, not typed again.
def settings():
    import correlation  # noqa: F401  (imported by the modules below)
    import evaluator
    import prediction
    from agents.anomaly_detector.config import VERSION, Config
    from openstack_timing import detectors

    return dict(rack_detector=dict(version=VERSION, **asdict(Config())),
                bgl_forecast=dict(horizon_hours=prediction.K, burst_alerts=prediction.BURST, high=prediction.BGL_HIGH,
                                  medium=prediction.BGL_MEDIUM, split="time order 60/20/20"),
                openstack_timing=dict(deviations=detectors.Z_FLOOR, min_excess_s=detectors.MIN_EXCESS_S,
                                      min_excess_share=detectors.MIN_EXCESS_REL),
                evaluator=dict(min_skill=evaluator.MIN_W))


def cards():
    """one record per model or detector that has results: data, split, metrics, and what it must not be used for."""
    out = []

    # Add one card, only if there are results for it.
    def add(name, data, split, metrics, limit):
        if metrics:
            out.append(dict(name=name, data=data, split=split, metrics=metrics, limit=limit))

    keys = ("precision", "recall", "f1", "pr_auc", "n", "n_pos")
    pick = lambda m: {k: m[k] for k in keys if k in m} if m else None
    if card := load("scorecard_bgl.json"):
        add("BGL rack detector", ["data/raw/bgl/BGL.log"], f"first 70% to set thresholds, tested {card['test_period']}",
            card["rows"]["rack detector, all alerts"], "Detects more than it predicts. Noisy.")
    if risk := load("risk/BGL.json"):
        add("BGL forecast (logistic regression)", ["data/raw/bgl/BGL.log"], risk["metrics"]["split"],
            risk["metrics"]["model"], "Too weak to act on.")
    if boot := load("openstack_timing.json"):
        add("OpenStack boot-step timing", DATA[1:5], "limits from healthy run A, checked on B, replayed on the failure run",
            {k: boot[k] for k in ("failures", "caught", "flagged", "holdout_alarms", "recall_interval")},
            "Very few labelled failures. Gate sizes set by hand.")
    if lab := load("risk/Lab.json"):
        add("Lab forecast (logs + CPU and memory)", ["data/lab", "data/lab_quiet", "data/lab_test"], "separate recordings",
            {k: lab["metrics"]["logs_plus_metrics"][k] for k in ("precision", "recall", "warned_before", "failures")},
            "Our toy service with triggered faults. Says nothing about other systems.")
    for stem, name, data in (("A_openstack_seq_kalaki", "Model A: OpenStack sequences (Kalaki)", "OpenStack (Kalaki)"),
                             ("B_ts_iforest", "Model B: OpenStack time windows", "LogHub OpenStack"),
                             ("C_hdfs_lstm", "Model C: HDFS LSTM", "LogHub HDFS"),
                             ("D_bgl_line", "Model D: BGL line classifier", "LogHub BGL")):
        add(name, [data], "see training/", pick(load(f"{stem}_metrics.json")),
            "Trained earlier on a teammate's run; only used if it passes the Evaluator's gate.")
    return out


# Collect everything: time, git commit, whether there are uncommitted changes, Python and package versions, settings, data fingerprints, model files and the model cards.
def build():
    models = [p for p in sorted((OUT / "models").glob("*")) if p.is_file()]
    team = sorted(OUT.glob("[ABCD]_*_metrics.json")) + sorted(OUT.glob("[ABCD]_*_findings.jsonl"))
    lab = [p for d in ("lab", "lab_quiet", "lab_test") for p in sorted((ROOT / "data" / d).glob("*.log"))]
    lab_hash = hashlib.sha256("".join(sha(p) for p in lab).encode()).hexdigest() if lab else None
    return dict(
        at=time.strftime("%Y-%m-%d %H:%M:%S"), commit=git("rev-parse", "--short", "HEAD"),
        uncommitted_changes=bool(git("status", "--porcelain", "--untracked-files=no")),
        python=platform.python_version(), packages=packages(), settings=settings(),
        data=files(ROOT / p for p in DATA), lab_recordings=dict(files=len(lab), sha256=lab_hash),
        model_files=files(models + team), cards=cards())


# Write the model cards as a readable Markdown file.
def markdown(m):
    out = ["# Model cards", "", f"Generated by `agents/manifest.py` on {m['at']} from commit `{m['commit']}`"
           + (" with uncommitted changes" if m["uncommitted_changes"] else "") + ". Do not edit.", ""]
    for c in m["cards"]:
        out += [f"## {c['name']}", "", f"- Data: {', '.join(c['data'])}", f"- Split: {c['split']}",
                "- Results: " + ", ".join(f"{k} = {v}" for k, v in c["metrics"].items()), f"- Limit: {c['limit']}", ""]
    return "\n".join(out)


# Command line: write outputs/manifest.json, outputs/model_cards.md and one line in outputs/runs.jsonl.
def main():
    m = build()
    OUT.mkdir(exist_ok=True)
    json.dump(m, open(OUT / "manifest.json", "w", encoding="utf-8"), indent=1, default=str)
    (OUT / "model_cards.md").write_text(markdown(m), encoding="utf-8")
    with open(OUT / "runs.jsonl", "a", encoding="utf-8") as fh:
        fh.write(json.dumps(dict(at=m["at"], commit=m["commit"], uncommitted_changes=m["uncommitted_changes"],
                                 results={c["name"]: c["metrics"] for c in m["cards"]}), default=str) + "\n")
    print(f"{len(m['cards'])} model cards, {len(m['data'])} data files and {len(m['model_files'])} model files recorded "
          f"at commit {m['commit']}")


if __name__ == "__main__":
    main()

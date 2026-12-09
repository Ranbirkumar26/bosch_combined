"""What each workflow step needs, checked before it runs, with the command that provides it.
    python agents/preflight.py        # lists everything missing; exit code 1 if anything is
"""
# Exit code for the command line.
import sys
# File paths.
from pathlib import Path

# Repository root.
ROOT = Path(__file__).resolve().parents[1]

# Message for missing raw data: download it.
FETCH = "run `python scripts/fetch_data.py`"
# Message for missing lab recordings: record them (about 2 hours).
LAB = "record the lab runs with `python lab/run_lab.py` (about 2 hours, see README)"
# Message for missing trained models: train them or copy a teammate's outputs.
MODELS = "train them with the scripts in training/, or copy a teammate's outputs/ folder"
# Message for results that an earlier workflow step should have made.
EARLIER = "an earlier workflow step makes it: fix that step first"

# The BGL log file and how to get it.
BGL = ("data/raw/bgl/BGL.log", FETCH)
# The four OpenStack files.
OPENSTACK = [(f"data/raw/openstack/{n}", FETCH) for n in
             # Normal run 1, normal run 2, the run with failures, and the answer file.
             ("openstack_normal1.log", "openstack_normal2.log", "openstack_abnormal.log", "anomaly_labels.txt")]
# The HDFS sample file.
HDFS = ("loghub/HDFS/HDFS_2k.log", FETCH)
# The Log Agent's summaries, made by an earlier step.
SUMMARIES = [(f"outputs/log_agent/{d}.json", EARLIER) for d in ("BGL", "OpenStack", "HDFS")]

# step name in agents/run_demo.py -> [(path or glob, how to get it)]
# For each workflow step in agents/run_demo.py: the files it needs and how to get each.
NEEDS = {
    # The Log Agent needs the raw logs.
    "Log Analysis Agent": [BGL, HDFS, *OPENSTACK[:3]],
    # The BGL rack detector needs the BGL log.
    "BGL Rack Detector": [BGL],
    # The OpenStack timing agent needs the OpenStack files.
    "OpenStack Timing Agent": OPENSTACK,
    # The Evaluator needs the teammates' finding files.
    "Evaluator Agent": [("outputs/*_findings.jsonl", MODELS)],
    # The Correlation agent needs the summaries and the BGL log.
    "Correlation Agent": [*SUMMARIES, BGL],
    # The Prediction agent needs the BGL log and the summaries.
    "Prediction Agent": [BGL, *SUMMARIES],
    # The CPU and memory prediction needs the three sets of lab recordings.
    "Prediction (CPU/memory)": [(f"data/{d}/*.log", LAB) for d in ("lab", "lab_quiet", "lab_test")],
    # The end-to-end trace needs the BGL log and the BGL forecast.
    "End-to-end trace": [BGL, ("outputs/risk/BGL.json", EARLIER)],
    # Publishing to Kafka and Elasticsearch needs the summaries.
    "Pipeline publish": SUMMARIES,
}
# produced by earlier steps, so not worth listing before the run starts
# Files that earlier steps make, so they are not reported before the run starts.
LATER = EARLIER


# Which files does this step lack? Returns one sentence per missing file.
def missing(step, root=ROOT):
    """-> list of plain sentences, one per thing this step lacks."""
    # For each needed file: if nothing matches, report it with the command that provides it.
    return [f"{path} is missing: {fix}" for path, fix in NEEDS.get(step, []) if not any(root.glob(path))]


# List everything the person must provide and has not yet (not what the workflow makes itself).
def report(root=ROOT):
    """everything a user has to provide that is not there yet (not what the workflow itself produces)."""
    # Collect the messages by file, so each is shown once.
    out = {}
    # For each step:
    for needs in NEEDS.values():
        # For each needed file:
        for path, fix in needs:
            # If it must come from the person, and is missing:
            if fix != LATER and not any(root.glob(path)):
                # Add the message.
                out[path] = f"{path} is missing: {fix}"
    # Return the messages.
    return list(out.values())


# Run only when started directly.
if __name__ == "__main__":
    # Find what is missing.
    problems = report()
    # Print it, or say everything is there.
    print("\n".join(problems) or "everything the workflow needs is here")
    # Exit with 1 if anything is missing.
    sys.exit(1 if problems else 0)

"""Both BGL detectors, same grader, same unseen test period -> outputs/scorecard_bgl.json.
    python evaluation/score_bgl.py          (after the parse and anomaly_detector.run)
Labels are only inside failure_episodes.parquet, which only the grader reads.
"""
import json
import sys
from pathlib import Path

import pandas as pd
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "agents")]
import log_agent as L  # noqa: E402
from agents.anomaly_detector.config import Config  # noqa: E402
from agents.anomaly_detector.detect import prepare  # noqa: E402
from evaluation.evaluate import evaluate, evaluate_moments  # noqa: E402

DATA, OUT = ROOT / "data" / "processed", ROOT / "outputs"


def log_agent_events():
    """The hourly system-wide detector, run over the same parsed lines. One alert per finding, on its main node's rack."""
    cols = ["ts", "level", "component", "node", "line_no", "template_id", "message"]
    d = pl.read_parquet(DATA / "logs.parquet", columns=cols).to_pandas()
    tpl = pd.read_parquet(DATA / "templates.parquet").set_index("template_id").template
    d = d.rename(columns={"ts": "timestamp", "component": "service", "node": "host", "line_no": "lineNumber",
                          "template_id": "EventId", "message": "content"})
    for c in ("level", "service", "host", "EventId", "content"):         # categoricals would count unused values
        d[c] = d[c].astype(str)
    d["timestamp"] = d.timestamp.dt.tz_localize(None)
    d["severity"] = d.level.map(lambda v: L.SEV.get(v, v))
    d["EventTemplate"] = d.EventId.map({str(k): str(v) for k, v in tpl.items()}).fillna(d.content)
    d = d.assign(dataset="BGL", file="BGL.log", lineStart=d.lineNumber, lineEnd=d.lineNumber)
    findings, _ = L.detect(d, "1h")
    rows = [(str(f["server"])[:3], f["window_end"]) for f in findings if f["type"] != "normal_spike"]
    return pl.DataFrame(rows, schema=["rack", "alert_time"], orient="row").with_columns(
        pl.col("alert_time").str.to_datetime().dt.replace_time_zone("UTC"))


def compare(rows):
    """say what the numbers say about the 'serious' alerts against the simplest rule."""
    a, b = rows["rack detector, serious only"], rows["plain error-count rule"]
    gap = max(abs(a["precision"] - b["precision"]), abs(a["detected_recall"] - b["detected_recall"]))
    verdict = "about the same as" if gap <= 0.02 else "better than" if a["precision"] > b["precision"] else "worse than"
    w = rows["rack detector, watch only"]
    return (f"'Serious' alerts score {verdict} a plain error-count rule. 'Watch' alerts warn early for "
            f"{w['early_recall']:.0%} of failures; {w['precision']:.0%} of them are right.")


# Score both BGL detectors on the same grader and write outputs/scorecard_bgl.json.
def main():
    w, split = prepare(pl.read_parquet(DATA / "windows_5m_rack.parquet"), Config())
    end = w["ts"].max()
    episodes = pl.read_parquet(DATA / "failure_episodes.parquet")
    card = json.load(open(OUT / "bgl_detector" / "scorecard.json"))
    m = card["by_failure_moment"]
    rows = {"rack detector, all alerts": m["full"], "rack detector, serious only": m["serious"],
            "rack detector, watch only": m["watch"], "plain error-count rule": m["naive_error_count"],
            "random alerts, same count": m["random_same_count"], "random alerts, time-shifted": m["random_time_shifted"]}
    ev = log_agent_events().with_columns(pl.col("alert_time").cast(episodes.schema["start"]))
    rows["hourly system-wide detector"] = evaluate_moments(ev, episodes, split, end)
    any_rack = {"rack detector, all alerts": card["full"]["precision_any_rack"],
                "hourly system-wide detector": evaluate(ev, episodes, split, end, window_min=60)["precision_any_rack"]}
    json.dump(dict(test_period=[str(split), str(end)], unit="failure moments", rows=rows, precision_any_rack=any_rack,
                   decisions=json.load(open(OUT / "bgl_detector" / "detection_decisions.json")),
                   lift_vs_random=m["precision_lift_vs_random_time_shifted"],
                   suppressed_load_spikes=len(json.load(open(OUT / "bgl_detector" / "suppressed.json"))),
                   note=compare(rows)),
              open(OUT / "scorecard_bgl.json", "w"), indent=2, default=str)
    for k, v in rows.items():
        print(f"{k:32} precision {v['precision']}  detected {v['detected_recall']}  early {v['early_recall']}  "
              f"alerts/day {v['alerts_per_day']}")
    print("any-rack precision:", any_rack)


if __name__ == "__main__":
    main()

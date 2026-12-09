"""Rack detector alerts -> the signal records the Correlation Agent reads.

Only "serious" alerts from the unseen test period: that is the part with measured precision (outputs/scorecard_bgl.json).
"""
import json
from pathlib import Path

import duckdb
import pandas as pd

import correlation as C

ROOT = Path(__file__).resolve().parents[2]
SOURCE = "BGL rack detector"


# Convert the rack detector's serious alerts from the unseen test period into signal records for the Correlation agent. Returns nothing if the detector has not run. Evidence lines are read from the processed log table and masked.
def signals(before=None):
    out_dir, logs = ROOT / "outputs" / "bgl_detector", ROOT / "data" / "processed" / "logs.parquet"
    card = ROOT / "outputs" / "scorecard_bgl.json"
    if not (card.exists() and (out_dir / "anomalies.json").exists() and logs.exists()):
        return []
    start = pd.Timestamp(json.load(open(card))["test_period"][0]).tz_localize(None)
    picked = []
    for a in json.load(open(out_dir / "anomalies.json", encoding="utf-8")):
        t0, t1 = (pd.Timestamp(a["window"][k]).tz_localize(None) for k in ("start", "end"))
        if a["level"] == "serious" and t0 >= start and (before is None or t1 <= before):
            picked.append((a, t0, t1))
    ids = pd.DataFrame({"log_id": [i for a, _, _ in picked for i in a["evidence_log_ids"][:3]]}, dtype=str)
    with duckdb.connect() as con:
        con.register("ids", ids)
        rows = con.execute(f"""SELECT CAST(log_id AS VARCHAR), line_no, unix_ts, CAST(component AS VARCHAR),
                                      CAST(level AS VARCHAR), CAST(message AS VARCHAR)
                               FROM read_parquet('{logs.as_posix()}')
                               WHERE CAST(log_id AS VARCHAR) IN (SELECT log_id FROM ids)""").fetchall()
    line = {r[0]: dict(file="BGL.log", lineStart=int(r[1]), lineEnd=int(r[1]), service=r[3], severity=r[4],
                       text=C.L.mask(r[5])[:200], timestamp=str(pd.Timestamp(int(r[2]), unit="s"))) for r in rows}
    out = []
    for a, t0, t1 in picked:
        ev = [line[i] for i in a["evidence_log_ids"][:3] if i in line]
        cat, issue, cause = C.meaning_of([l["text"] for l in ev], f"Unusual {a['signal'].replace('_', ' ')} on this rack")
        out.append(dict(dataset="BGL", start=t0, end=t1, server=a["service"], service=ev[0]["service"] if ev else "unknown",
                        category=cat, entities={m for l in ev for m in C.ENTITY.findall(l["text"])},
                        strength=float(min(a["score"], 50)), severity="High" if len(a["blast_radius"]) >= 4 else "Medium", lines=ev,
                        what=f"{issue} on rack {a['service']} ({a['signal'].replace('_', ' ')} {a['observed']:g} "
                             f"against a usual {a['baseline']:g})", meaning=cause, source=SOURCE))
    return out

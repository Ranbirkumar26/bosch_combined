"""Early warning signals on BGL: what shows up in the hour BEFORE failures, with log IDs as proof.
    python analysis/precursors.py      (after the parse and the rack detector; agents/bgl_stage.py runs all three)
From the team's Bosch-hackathon repository; only numbers are written out here, no report text.

Uses the failure labels, so it lives outside agents/anomaly_detector (the detector never reads labels).
- Signals are CHOSEN on the training period only, then CHECKED on the test period.
- Failure lines themselves (is_alert) are never counted, so a failure cannot "predict" itself.
- Unit = failure moment (failures starting within 10 min of each other count once).
- Message types are grouped into families that join old and new wording of the same message.
Per rack, each 5-minute window is: during (overlaps a failure) · after (within 60 min after one) ·
before (within the 60 min before one) · other.
Questions: A. how many failures can be warned at all? B. which message families appear before failures more often than
at other times (lift)? C. which kinds of rack detector alerts are real early warnings?
Writes outputs/precursors.json.
"""
import json
import sys
from datetime import timedelta
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from agents.anomaly_detector.config import Config  # noqa: E402
from agents.anomaly_detector.detect import prepare  # noqa: E402
from agents.anomaly_detector.wording import family  # noqa: E402
from evaluation.evaluate import evaluate_moments  # noqa: E402

DATA, OUT = ROOT / "data" / "processed", ROOT / "outputs"
LEAD, AFTER, STEP, GAP = timedelta(minutes=60), timedelta(minutes=60), timedelta(minutes=5), timedelta(minutes=10)
MIN_MOMENTS, MIN_LIFT = 5, 3.0          # message families, chosen on training
MIN_ALERTS, MIN_RATE_X = 20, 2.0        # alert kinds: enough training alerts and this many times the average rate


# Give each failure episode a "failure moment" number: episodes closer together than the gap are one moment, because one fault on many racks is one failure.
def moment_ids(eps: pl.DataFrame) -> dict:
    e = eps.sort("start")
    ids, last, k = {}, None, -1
    for i, s in zip(e["episode_id"], e["start"]):
        k += last is None or s - last > GAP
        ids[i], last = k, s
    return ids


def classify(windows: pl.DataFrame, eps: pl.DataFrame) -> pl.DataFrame:
    """Add class (during/after/before/other) and next_episode to every (rack, ts) window."""
    e = eps.select("rack", "episode_id", "start", "end").sort("start")
    w = windows.sort("ts").with_columns((pl.col("ts") + STEP).dt.cast_time_unit("ns").alias("w_end"))
    w = w.join_asof(e.select("rack", pl.col("start").alias("prev_start"), pl.col("end").alias("prev_end")),
                    left_on="w_end", right_on="prev_start", by="rack", strategy="backward", check_sortedness=False)
    w = w.join_asof(e.select("rack", pl.col("start").alias("next_start"), pl.col("episode_id").alias("next_episode")),
                    left_on="w_end", right_on="next_start", by="rack", strategy="forward", check_sortedness=False)
    during = pl.col("prev_end").is_not_null() & (pl.col("prev_end") >= pl.col("ts"))
    after = pl.col("prev_end").is_not_null() & (pl.col("ts") - pl.col("prev_end") <= AFTER)
    before = pl.col("next_start").is_not_null() & (pl.col("next_start") - pl.col("w_end") < LEAD)
    return w.with_columns(
        pl.when(during).then(pl.lit("during")).when(after).then(pl.lit("after"))
        .when(before).then(pl.lit("before")).otherwise(pl.lit("other")).alias("cls")
    ).select("rack", "ts", "cls", "next_episode", "next_start")


def family_stats(hits: pl.DataFrame, win: pl.DataFrame) -> pl.DataFrame:
    """Per family: before/other windows containing it, lift, hit rate, moments covered, median lead."""
    n_before = win.filter(pl.col("cls") == "before").height
    n_other = win.filter(pl.col("cls") == "other").height
    lead = (hits.filter(pl.col("cls") == "before").group_by("family", "moment")
            .agg(((pl.col("next_start") - pl.col("ts") - STEP).dt.total_seconds() / 60).max().alias("lead"))
            .group_by("family").agg(pl.len().alias("moments"), pl.col("lead").median().round(0).alias("median_lead_min")))
    counts = (hits.filter(pl.col("cls").is_in(["before", "other"])).unique(["family", "rack", "ts"])
              .group_by("family").agg((pl.col("cls") == "before").sum().alias("n_before"),
                                      (pl.col("cls") == "other").sum().alias("n_other")))
    return counts.join(lead, on="family", how="left").with_columns(
        pl.col("moments").fill_null(0),
        (((pl.col("n_before") + 0.5) / n_before) / ((pl.col("n_other") + 0.5) / n_other)).round(2).alias("lift"),
        (pl.col("n_before") / (pl.col("n_before") + pl.col("n_other"))).round(3).alias("hit_rate"))


# Round the numbers in a table and turn it into plain records for JSON.
def rows(df):
    return [{k: (round(v, 3) if isinstance(v, float) else v) for k, v in r.items()} for r in df.iter_rows(named=True)]


# Measure which message types and signals appear in the hour before BGL failures, compared with normal hours. Writes outputs/precursors.json.
def main():
    windows = pl.read_parquet(DATA / "windows_5m_rack.parquet")
    _, split = prepare(windows, Config())
    raw = pl.read_parquet(DATA / "failure_episodes.parquet")
    mid = moment_ids(raw)
    eps = raw.filter(pl.col("main_rack") != "UNKNOWN").rename({"main_rack": "rack"})
    win = classify(windows.filter(pl.col("rack") != "UNKNOWN").select("rack", pl.col("ts").dt.cast_time_unit("ns")), eps)
    win = win.with_columns(pl.col("next_episode").replace_strict(mid, default=None).alias("moment"))
    tpl = pl.read_parquet(DATA / "templates.parquet").select(pl.col("template_id").cast(pl.String),
                                                             pl.col("template").cast(pl.String))
    fam = tpl.with_columns(pl.col("template").map_elements(family, return_dtype=pl.String).alias("family"))
    lines = (pl.scan_parquet(DATA / "logs.parquet")
             .filter(pl.col("parse_ok") & ~pl.col("is_alert") & (pl.col("rack") != "UNKNOWN"))
             .group_by("rack", pl.col("ts").dt.truncate("5m"), "template_id")
             .agg(pl.col("log_id").sort_by("line_no").first().alias("log_id"), pl.len().alias("lines")).collect())
    lines = lines.with_columns(pl.col("template_id").cast(pl.String), pl.col("ts").dt.cast_time_unit("ns"))
    hits = lines.join(fam.select("template_id", "family"), on="template_id").join(win, on=["rack", "ts"])
    test_end = windows["ts"].max() + STEP
    period = {"train": pl.col("ts") < split, "test": pl.col("ts") >= split}

    # A. can it be warned at all?
    starts = {}
    racks = {}
    for r in raw.iter_rows(named=True):
        m = mid[r["episode_id"]]
        starts[m] = min(starts.get(m, r["start"]), r["start"])
        racks.setdefault(m, set()).add(r["main_rack"])
    total = {"train": sum(s < split for s in starts.values()), "test": sum(s >= split for s in starts.values())}
    reach = {p: win.filter(period[p] & (pl.col("cls") == "before"))["moment"].n_unique() for p in period}
    a = {p: {"failure_moments": total[p], "with_a_log_line_in_the_hour_before": reach[p],
             "share": round(reach[p] / max(total[p], 1), 3)} for p in period}

    # B. message families before failures (choose on train, check on test)
    tr = family_stats(hits.filter(period["train"]), win.filter(period["train"]))
    te = family_stats(hits.filter(period["test"]), win.filter(period["test"])).rename(
        {c: f"test_{c}" for c in ("n_before", "n_other", "moments", "median_lead_min", "lift", "hit_rate")})
    chosen = (tr.filter((pl.col("moments") >= MIN_MOMENTS) & (pl.col("lift") >= MIN_LIFT))
              .join(te, on="family", how="left").with_columns(pl.col("test_moments").fill_null(0))
              .with_columns(((pl.col("test_lift").fill_null(0) >= 2) & (pl.col("test_moments") >= 2)).alias("holds_on_test"))
              .sort("lift", descending=True))
    common = tr.filter(pl.col("moments") >= 20).join(te, on="family", how="left").sort("moments", descending=True)
    ex = (hits.filter(period["test"] & (pl.col("cls") == "before")).join(chosen.select("family"), on="family")
          .sort("ts").unique(["family", "moment"], keep="first", maintain_order=True))
    examples = {}
    for r in ex.iter_rows(named=True):
        examples.setdefault(r["family"], []).append(
            {"log_id": r["log_id"], "rack": r["rack"],
             "minutes_before": round((r["next_start"] - r["ts"] - STEP).total_seconds() / 60)})

    # C. which kinds of rack detector alerts are early warnings?
    an = json.loads((OUT / "bgl_detector" / "anomalies.json").read_text(encoding="utf-8"))
    al = pl.DataFrame({
        "rack": [x["service"] for x in an], "level": [x["level"] for x in an],
        "template_id": [str(x["top_templates"][0]["template_id"]) if x["top_templates"] else None for x in an],
        "alert_time": [x["window"]["start"] for x in an]}).with_columns(
        (pl.col("alert_time").str.to_datetime("%Y-%m-%dT%H:%M:%SZ", time_zone="UTC").dt.cast_time_unit("ns") + STEP)
        .dt.cast_time_unit("ns")).join(fam.select("template_id", "family"), on="template_id", how="left").sort("alert_time")
    al = al.with_columns(pl.col("family").fill_null("(no message)"))
    al = al.join_asof(eps.select("rack", pl.col("start").alias("next_start")).sort("next_start"), left_on="alert_time",
                      right_on="next_start", by="rack", strategy="forward", check_sortedness=False)
    al = al.with_columns((pl.col("next_start").is_not_null() & (pl.col("next_start") - pl.col("alert_time") <= LEAD))
                         .alias("early_warning"))
    kinds = lambda f: al.filter(f).group_by("level", "family").agg(  # noqa: E731
        pl.len().alias("alerts"), pl.col("early_warning").mean().round(3).alias("early_rate"))
    avg_rate = al.filter(pl.col("alert_time") < split)["early_warning"].mean()
    good = (kinds(pl.col("alert_time") < split)
            .filter((pl.col("alerts") >= MIN_ALERTS) & (pl.col("early_rate") >= MIN_RATE_X * avg_rate))
            .join(kinds(pl.col("alert_time") >= split).rename({"alerts": "test_alerts", "early_rate": "test_early_rate"}),
                  on=["level", "family"], how="left").sort("early_rate", descending=True))

    # of the failures that could be warned, how many did the rack detector warn?
    warnable = set(win.filter(period["test"] & (pl.col("cls") == "before"))["moment"].drop_nulls().to_list())
    warned = set()
    test_moments = [(m, s) for m, s in starts.items() if s >= split]
    for rack, t in al.select("rack", "alert_time").iter_rows():
        warned.update(m for m, s in test_moments if rack in racks[m] and s - LEAD <= t < s)

    # a rule built only from the chosen messages, graded like the detector
    t = (hits.filter(period["test"] & pl.col("family").is_in(chosen["family"].to_list()))
         .select("rack", (pl.col("ts") + STEP).alias("alert_time")).unique().sort("rack", "alert_time"))
    kept, last = [], {}
    for rack, at in t.iter_rows():
        if rack not in last or at - last[rack] >= LEAD:
            kept.append((rack, at))
            last[rack] = at
    rule = pl.DataFrame(kept, schema=["rack", "alert_time"], orient="row")

    summary = {
        "split": str(split), "lead_min": int(LEAD.total_seconds() // 60),
        "warnable": a,
        "detector_warned_among_warnable": {"warned": len(warned & warnable), "of": len(warnable)},
        "chosen_messages": [{**r, "test_examples": examples.get(r["family"], [])[:3]} for r in rows(chosen)],
        "common_messages": rows(common.head(8).select("family", "moments", "lift", "test_lift")),
        "early_alert_kinds": rows(good),
        "rules_on_test": {"rule from the chosen messages": evaluate_moments(rule, raw, split, test_end) if kept else None,
                          "rack detector, all alerts": evaluate_moments(al, raw, split, test_end)},
        "settings": {"min_moments": MIN_MOMENTS, "min_lift": MIN_LIFT},
    }
    (OUT / "precursors.json").write_text(json.dumps(summary, indent=1, default=str), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ("warnable", "detector_warned_among_warnable", "rules_on_test")}, indent=1, default=str))
    for r in summary["chosen_messages"]:
        print("chosen:", r["family"][:60], r["lift"], r["test_lift"], r["holds_on_test"])
    for r in summary["common_messages"]:
        print("common:", r["family"][:60], r["lift"], r["test_lift"])


if __name__ == "__main__":
    main()

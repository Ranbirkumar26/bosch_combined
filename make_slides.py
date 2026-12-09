"""Five-minute deck -> LogPulse.pptx. Every number and verdict on the slides is read from outputs/.
    python agents/run_demo.py && python make_slides.py
"""
import json
import os
from pathlib import Path

from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LEGEND_POSITION
from pptx.util import Inches, Pt

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "outputs"
INK, MUTED, ACCENT, DANGER, PAPER, SAND = (RGBColor.from_string(c) for c in ("16211E", "5B6660", "0B6F68", "B3272D", "F7F5EE", "C9BFA8"))


# Read a result file from outputs/.
def load(path):
    return json.load(open(OUT / path, encoding="utf-8"))


# Add an empty slide with the common background and accent bar, plus a title (and optional subtitle).
def slide(prs, title, subtitle=None):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    s.background.fill.solid()
    s.background.fill.fore_color.rgb = PAPER
    bar = s.shapes.add_shape(1, Inches(0), Inches(0), Inches(0.16), prs.slide_height)
    bar.fill.solid()
    bar.fill.fore_color.rgb = ACCENT
    bar.line.fill.background()
    text(s, 0.6, 0.35, 12.1, 0.9, title, 28, INK, bold=True)
    if subtitle:
        text(s, 0.6, 1.15, 12.1, 0.5, subtitle, 14, MUTED)
    return s


def text(s, x, y, w, h, lines, size=16, color=INK, bold=False, font=None):
    """lines: a string, or a list of strings (one paragraph each)."""
    frame = s.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h)).text_frame
    frame.word_wrap = True
    for i, line in enumerate([lines] if isinstance(lines, str) else lines):
        p = frame.paragraphs[0] if i == 0 else frame.add_paragraph()
        p.text = line
        p.space_after = Pt(8)
        p.font.size, p.font.bold, p.font.color.rgb = Pt(size), bold, color
        if font:
            p.font.name = font


# Add a table to a slide, with column widths and text size.
def table(s, x, y, widths, rows, size=14):
    t = s.shapes.add_table(len(rows), len(widths), Inches(x), Inches(y), Inches(sum(widths)), Inches(0.42 * len(rows))).table
    for j, w in enumerate(widths):
        t.columns[j].width = Inches(w)
    for i, row in enumerate(rows):
        for j, value in enumerate(row):
            cell = t.cell(i, j)
            cell.text = str(value)
            cell.fill.solid()
            cell.fill.fore_color.rgb = ACCENT if i == 0 else RGBColor(255, 255, 255)
            p = cell.text_frame.paragraphs[0]
            p.font.size, p.font.bold = Pt(size), i == 0
            p.font.color.rgb = RGBColor(255, 255, 255) if i == 0 else INK


# Add a bar chart to a slide (one series per bar colour, optionally as percentages).
def bars(s, x, y, w, h, categories, series, percent=True, horizontal=False):
    data = CategoryChartData()
    data.categories = categories
    for name, values in series:
        data.add_series(name, values)
    kind = XL_CHART_TYPE.BAR_CLUSTERED if horizontal else XL_CHART_TYPE.COLUMN_CLUSTERED
    chart = s.shapes.add_chart(kind, Inches(x), Inches(y), Inches(w), Inches(h), data).chart
    chart.font.size, chart.font.color.rgb = Pt(12), INK
    chart.value_axis.has_major_gridlines = False
    chart.value_axis.visible = False
    chart.has_legend = len(series) > 1
    if chart.has_legend:
        chart.legend.position, chart.legend.include_in_layout = XL_LEGEND_POSITION.TOP, False
    if horizontal:
        chart.category_axis.reverse_order = True
    plot = chart.plots[0]
    plot.has_data_labels = True
    plot.data_labels.number_format, plot.data_labels.number_format_is_linked = ("0%" if percent else "0"), False
    for series_, color in zip(plot.series, (ACCENT, SAND, DANGER)):
        series_.format.fill.solid()
        series_.format.fill.fore_color.rgb = color


# Build the slide deck from the saved results (scorecards, forecasts, incidents, coverage). Every number comes from outputs/, nothing is typed in.
def build(path):
    card, early, boot = load("scorecard_bgl.json"), load("precursors.json"), load("openstack_timing.json")
    lab, risk = load("risk/Lab.json")["metrics"], load("risk/BGL.json")["metrics"]["model"]
    steps, coverage = load("workflow.json"), load("coverage.json")
    incidents = load("incidents_corr/BGL.json")
    summaries = {d: load(f"log_agent/{d}.json") for d in ("BGL", "OpenStack", "HDFS")}
    parsed = json.load(open(ROOT / "data" / "processed" / "profile.json", encoding="utf-8"))
    model = os.environ.get("OLLAMA_MODEL", "qwen2.5:7b-instruct")
    rows = card["rows"]
    rack, plain, old = rows["rack detector, all alerts"], rows["plain error-count rule"], rows["hourly system-wide detector"]

    prs = Presentation()
    prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)

    # 1
    s = slide(prs, "LogPulse: predictive incident intelligence")
    text(s, 0.6, 1.6, 12, 0.6, "Historical logs to anomalies, incidents, forecasts and actions, with the log lines as evidence", 20, ACCENT)
    table(s, 0.6, 2.7, [3.0, 3.0, 6.1], [["Public dataset", "Lines analysed", "Period"]] +
          [[d, f"{x['lines']:,}", f"{x['time_range'][0][:10]} to {x['time_range'][1][:10]}"] for d, x in summaries.items()])
    text(s, 0.6, 4.8, 12, 1.2, [f"The BGL rack detector reads the full BGL file: {parsed['lines_read']:,} lines over {parsed['span_days']:.0f} days.",
                                "Self-hosted and open source. The language model runs on this laptop."], 16, MUTED)

    # 2
    s = slide(prs, "One LangGraph node per agent", "what each produced in the last full run")
    table(s, 0.6, 1.8, [3.2, 8.9], [["Agent", "Output"]] +
          [[x["agent"], x["output"]] for x in steps if not x.get("skipped") and x["agent"] not in ("Brief coverage", "End-to-end trace")], 13)
    text(s, 0.6, 6.5, 12.1, 0.6, f"Vector, Kafka, Elasticsearch and Kibana carry and store the data. Advisor: {model} through Ollama, rules as fallback.", 13, MUTED)

    # 3
    s = slide(prs, f"BGL: {rack['detected_recall']:.0%} of unseen failures detected, against {old['detected_recall']:.0%} for the hourly detector",
              f"same grader for every method · {rows['rack detector, all alerts']['failure_moments']} failure moments, "
              f"{card['test_period'][0][:10]} to {card['test_period'][1][:10]}")
    names = ["Rack detector", "Plain error count", "Hourly detector", "Random alerts"]
    picked = [rack, plain, old, rows["random alerts, time-shifted"]]
    bars(s, 0.6, 1.7, 12.1, 4.2, names, [("Failures detected", [r["detected_recall"] for r in picked]),
                                        ("Alerts that were right", [r["precision"] for r in picked]),
                                        ("Warned before it started", [r["early_recall"] for r in picked])])
    text(s, 0.6, 6.0, 12.1, 1.2, [card["note"], f"Cost: {rack['alerts_per_day']} rack alerts a day. "
                                  f"{card['lift_vs_random']}x better than random alerts with the same timing."], 14, MUTED)

    # 4
    warn, w = early["warnable"]["test"], early["detector_warned_among_warnable"]
    s = slide(prs, f"Why early warning is hard: only {warn['share']:.0%} of failures leave a trace first",
              f"unseen failure moments with any log line on the failing rack in the {early['lead_min']} minutes before")
    bars(s, 0.6, 1.8, 6.2, 3.8, ["All failures", "Left a trace first", "Warned by detector"],
         [("Failure moments", [warn["failure_moments"], warn["with_a_log_line_in_the_hour_before"], w["warned"]])],
         percent=False, horizontal=True)
    table(s, 7.1, 2.0, [3.9, 0.9, 0.9], [["Frequent message before failures", "Lift train", "Lift test"]] +
          [[m["family"].replace("<*>", "N")[:40], m["lift"], m["test_lift"]] for m in early["common_messages"][:4]], 11)
    holds = sum(m["holds_on_test"] for m in early["chosen_messages"])
    text(s, 0.6, 5.9, 12.1, 1.2, [f"Lift 1 means no more common before a failure than at any other time.",
                                  f"{len(early['chosen_messages'])} message types looked like warning signs in training; "
                                  f"{holds} still did on unseen data."], 15, INK)

    # does the rack detector help the forecast?
    metrics = load("risk/BGL.json")["metrics"]
    if variants := metrics.get("variants"):
        helped = metrics["chosen"] != "current inputs"
        s = slide(prs, "Forecast: the rack detector's output helps as a model input" if helped
                  else "Forecast: the rack detector's output did not help as a model input",
                  "same target, split and model; chosen on validation only, then reported on unseen data")
        table(s, 0.6, 1.9, [4.9, 1.8, 1.8, 1.8, 1.8], [["Model inputs", "Validation PR-AUC", "Unseen PR-AUC", "Unseen precision", "Unseen recall"]] +
              [[n + (" (chosen)" if n == metrics["chosen"] else ""), v["validation"]["pr_auc"], v["test"]["pr_auc"],
                f"{v['test']['precision']:.1%}", f"{v['test']['recall']:.0%}"] for n, v in variants.items()], 14)
        text(s, 0.6, 4.6, 12.1, 2.0, [f"Failures are {metrics['base_rate']:.2%} of rack-hours. The chosen model warned before "
                                      f"{metrics['lead_time']['warned_before']} of {metrics['lead_time']['bursts_started']} failures, "
                                      f"and {metrics['lead_time']['warned_while_quiet']} while the rack was still silent.",
                                      "We do not claim to predict BGL failures."], 17)

    # 5
    top = next((i for i in incidents if len(i["servers"]) > 1), incidents[0])
    s = slide(prs, f"One fault seen on {len(top['servers'])} racks: one incident, not {len(top['servers'])} alarms",
              f"real BGL, {top['start'][:16]} · found by {' and '.join(top['agents'])}")
    text(s, 0.6, 1.8, 12.1, 1.4, [top["summary"], f"What it could mean: {top['meaning']}"], 17)
    text(s, 0.6, 3.5, 12.1, 1.5, [f"{e['file']}:{e['lineStart']}  {e['text'][:100]}" for e in top["evidence"][:4]], 12, MUTED, font="Consolas")
    text(s, 0.6, 5.3, 12.1, 0.5, "Suggested next step (a person decides)", 14, ACCENT, bold=True)
    text(s, 0.6, 5.8, 12.1, 1.2, [a["action"] for a in top["actions"][:2]], 16)

    # 6
    leads = [a["lead_vs_boot_s"] for a in boot["alerts"] if a["labelled"]]
    s = slide(prs, f"OpenStack: {boot['caught']} of {boot['failures']} failures caught from slow VM boots",
              f"healthy boot step {boot['healthy_median_s']} s, alarm at {boot['limit_s']} s, raised while the VM is still booting")
    table(s, 0.6, 1.9, [4.6, 2.5, 2.5, 2.5], [["Method", "Failures caught", "Wrong in failure run", "Alarms on healthy run"]] +
          [[b["detector"], f"{b['tp']} of {boot['failures']}", b["fp"], b["holdout_false_alarms"]] for b in boot["board"]], 15)
    if leads:
        text(s, 0.6, 4.1, 12.1, 0.6, f"Warning came {min(leads):.0f} to {max(leads):.0f} s before the boot finished.", 18, ACCENT, bold=True)
    lo, hi = boot["recall_interval"]
    text(s, 0.6, 4.7, 12.1, 0.5, f"Only {boot['failures']} labelled failures: the 95% interval for the share caught is {lo:.0%} to {hi:.0%}.", 16, DANGER, bold=True)
    text(s, 0.6, 5.4, 12.1, 1.4, boot["note"], 14, MUTED)

    # 7
    logs, both = lab["logs_only"], lab["logs_plus_metrics"]
    faults = list(both["by_fault"])
    s = slide(prs, f"CPU and memory readings lift warnings from {logs['warned_before']} to {both['warned_before']} of {both['failures']} faults",
              "lab: our own toy service in containers, faults triggered on purpose; runs the model never saw")
    bars(s, 0.6, 1.8, 12.1, 4.3, [f.replace("_", " ") for f in faults],
         [("Logs only", [logs["by_fault"][f]["warned"] / max(logs["by_fault"][f]["failures"], 1) for f in faults]),
          ("Logs + CPU and memory", [both["by_fault"][f]["warned"] / max(both["by_fault"][f]["failures"], 1) for f in faults])])
    text(s, 0.6, 6.3, 12.1, 0.6, f"Healthy runs with a false alarm: {both['healthy_runs_with_false_alarm']}.", 15, MUTED)

    # 8
    s = slide(prs, "Ask the logs, and what we do not claim")
    text(s, 0.6, 1.6, 5.6, 0.5, "The Advisor answers, with cited lines", 17, ACCENT, bold=True)
    text(s, 0.6, 2.2, 5.6, 3.0, ["Why is CPU high?", "What failed first?", "Which service is risky?", "What action should be taken next?"], 18)
    unscored = [x["name"].lower() for x in coverage["scenarios"] if x["status"] == "not scored"]
    partial = [x["name"].lower() for x in coverage["scenarios"] if x["status"] == "partial"]
    limits = [f"The BGL forecast model is weak: precision {risk['precision']:.1%}.",
              f"Only partly covered: {'; '.join(partial)}." if partial else "",
              f"Not scored, no labels: {'; '.join(unscored)}." if unscored else "",
              f"OpenStack result rests on {boot['failures']} failures.",
              "Replayed history on one laptop, not live production. Nothing is executed automatically."]
    text(s, 6.9, 1.6, 5.8, 0.5, "Limits", 17, DANGER, bold=True)
    text(s, 6.9, 2.2, 5.8, 4.6, [x for x in limits if x], 15)

    # nothing may hang off the slide
    for n, page in enumerate(prs.slides, 1):
        for shape in page.shapes:
            assert shape.left + shape.width <= prs.slide_width + 10 and shape.top + shape.height <= prs.slide_height + 10, (n, shape.name)
    prs.save(path)
    return len(prs.slides)


if __name__ == "__main__":
    print(build(ROOT / "LogPulse.pptx"), "slides -> LogPulse.pptx")

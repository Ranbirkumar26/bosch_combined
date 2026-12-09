"""LogPulse API + demo page.   python -m uvicorn app.api:app --port 8000      then open http://127.0.0.1:8000
Reads the Log Analysis Agent output; uses Elasticsearch when it is up and says so, otherwise local files and says that.
"""
import base64
import json
import os
import re
import secrets
import socket
import sys
import threading
import time
import urllib.request
from functools import lru_cache
from pathlib import Path
from typing import Literal

import pandas as pd
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

# Repository root: this file is app/api.py, so two levels up.
ROOT = Path(__file__).resolve().parents[1]
# Let this file import the agent modules in agents/.
sys.path.insert(0, str(ROOT / "agents"))
# health: builds the service-health board for /api/health.
import health  # noqa: E402
# rag: the Advisor. /api/ask hands every question to it.
import rag  # noqa: E402
# Client: the local language model connection (Ollama), used only to word answers.
from llm_client import Client, load_env  # noqa: E402

# Read .env settings into the environment.
load_env()

# Folders of agent results: the Log Agent's files and the whole outputs folder.
AGENT, OUT = ROOT / "outputs" / "log_agent", ROOT / "outputs"
# The three datasets the dashboard knows.
NAMES = ["HDFS", "OpenStack", "BGL"]
# The web application. Every route below is added to it.
app = FastAPI(title="LogPulse")
# One language-model client shared by all questions.
llm = Client()
# where the services are: localhost when run by hand, service names when run inside docker compose
ELASTIC = os.environ.get("ELASTIC_URL", "http://127.0.0.1:9200")
KAFKA = os.environ.get("KAFKA_BROKERS", "127.0.0.1:9092")
VECTOR = os.environ.get("VECTOR_HOST", "127.0.0.1")
DIST = os.environ.get("DASHBOARD_DIST") or next((str(p) for p in (ROOT / "Dashboard_code").glob("*/frontend/dist")), None)   # built dashboard


AUDIT = OUT / "audit.jsonl"


def user_of(request):
    """-> (user name, password) from a Basic header, or (None, None)."""
    header = request.headers.get("authorization", "")
    if not header.startswith("Basic "):
        return None, None
    try:
        name, _, password = base64.b64decode(header[6:], validate=True).decode().partition(":")
    except (ValueError, UnicodeDecodeError):
        return None, None
    return name, password


@app.middleware("http")
async def require_password(request: Request, call_next):
    """optional: set LOGPULSE_DASHBOARD_PASSWORD to protect everything except /healthz. There is no TLS here, so this
    keeps a shared laptop honest; it does not make the app safe to expose to a network."""
    wanted = os.environ.get("LOGPULSE_DASHBOARD_PASSWORD", "")
    if wanted and request.url.path != "/healthz":
        _, given = user_of(request)
        if given is None or not secrets.compare_digest(given.encode(), wanted.encode()):
            return Response(status_code=401, headers={"WWW-Authenticate": 'Basic realm="LogPulse"'})
    return await call_next(request)


def audit(request, action, text):
    """one line per human action: who (if a password is in use), what, when."""
    AUDIT.parent.mkdir(exist_ok=True)
    with open(AUDIT, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(dict(at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), user=user_of(request)[0] or "anonymous",
                                 action=action, text=str(text)[:200])) + "\n")


# Health check for Docker and scripts. Always answers, even when a password is set.
@app.get("/healthz")
def healthz():
    return {"ok": True}


# Send one request to Elasticsearch as the read-only user. The Advisor uses this to search logs. Returns None when Elasticsearch is down, so callers can fall back to local files.
def os_call(path, body=None):
    try:
        # Login for the read-only Elasticsearch user (password from the environment, never printed).
        auth = base64.b64encode(f"logpulse_reader:{os.environ.get('LOGPULSE_READER_PASSWORD', '')}".encode()).decode()
        req = urllib.request.Request(ELASTIC + path, json.dumps(body).encode() if body else None,
                                     {"Content-Type": "application/json", "Authorization": "Basic " + auth})
        with urllib.request.urlopen(req, timeout=5) as r:
            return json.loads(r.read())
    except Exception:
        return None


# Is something listening on host:port? Used to show whether Vector and Kafka are running.
def port_open(address):
    host, port = address.rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=0.5):
            return True
    except OSError:
        return False


# The "production toolchain" card on the dashboard: is Vector up, is Kafka up, how many documents does Elasticsearch hold, and can the Advisor search.
def toolchain():
    count = (os_call("/logs/_count") or {}).get("count")
    up = lambda ok: "running" if ok else "not running"
    return [dict(name="Vector", role="collect, parse, mask, enrich, keep line numbers", status=up(port_open(f"{VECTOR}:8686"))),
            dict(name="Kafka", role="stream backbone: structured.logs, anomaly.findings", status=up(port_open(KAFKA))),
            dict(name="Elasticsearch", role="index, search, aggregate", status=up(count is not None), documents=count),
            dict(name="RAG", role="answer questions from retrieved lines, with line citations",
                 status="ready (full-text search and counts in Elasticsearch)" if count else "ready (local files; no search)")]


# Load one dataset's Log Agent summary from disk (cached). 404 if the agent has not run.
@lru_cache(maxsize=8)
def summary_of(name):
    p = AGENT / f"{name}.json"
    if name not in NAMES or not p.exists():
        raise HTTPException(404, "unknown dataset or run agents/log_agent.py first")
    return json.load(open(p, encoding="utf-8"))


# Load one dataset's parsed log lines (a table, cached). The Advisor and the line viewer read from it.
@lru_cache(maxsize=4)
def frame(name):
    summary_of(name)
    return pd.read_parquet(AGENT / f"{name}_structured.parquet")


# Serve the dashboard's start page.
@app.get("/")
def page():
    if not DIST:
        raise HTTPException(404, "build the dashboard first: npm run build in Dashboard_code/*/frontend")
    return FileResponse(Path(DIST) / "index.html")


# Dataset cards for the top of the dashboard, without the large lists, plus the toolchain card.
@app.get("/api/summary")
def summary():
    cards = [{k: v for k, v in summary_of(n).items() if k not in ("findings", "timeline", "sample")} for n in NAMES]
    return dict(datasets=cards, productionToolchain=toolchain())


# Everything the Log Agent found for one dataset.
@app.get("/api/dataset/{name}")
def dataset(name: str):
    return summary_of(name)


@app.get("/api/lines")
def lines(dataset: str, file: str, start: int, end: int):
    """original lines around a citation (masked)."""
    d = frame(dataset)
    d = d[(d.file == file) & d.lineNumber.between(start - 3, min(end, start + 20) + 3)]
    return [dict(lineNumber=int(r.lineNumber), raw=r.raw) for r in d.itertuples()]


# The team's own dashboard backend, if present. Its code is used unchanged.
DASH = next((ROOT / "Dashboard_code").glob("*/backend/app/logpulse/milestone.py"), None)
if DASH:
    sys.path.insert(0, str(DASH.parents[3]))                      # the team dashboard's own backend package


@app.get("/api/milestone1/{dataset_id}")
def milestone1(dataset_id: str):
    """the Day-1 dashboard payload, built by the team's own code, unchanged."""
    if not DASH or dataset_id not in ("hdfs", "openstack", "bgl"):
        raise HTTPException(404, {"message": "unknown dataset or Dashboard_code missing"})
    from backend.app.logpulse.milestone import build_milestone_dashboard
    try:
        return build_milestone_dashboard(dataset_id)
    except FileNotFoundError as e:
        raise HTTPException(404, {"message": str(e)})


# Small helper: read a JSON file, or return None if it does not exist.
def _metrics(path):
    return json.load(open(path, encoding="utf-8")) if path.exists() else None


@app.get("/api/models")
def models():
    """every teammate's model, with the numbers from THEIR test runs. Different tasks: never rank across rows."""
    rows = []

    # Add one row to the models table from that model's saved test numbers. Skips models that have not been run.
    def add(owner, model, data, task, stem):
        m = _metrics(OUT / f"{stem}_metrics.json")
        if not m:
            return
        notes = [f"{m['n_pos']:,} abnormal of {m['n']:,} test cases"] if "n_pos" in m and "n" in m else []
        if rule := _metrics(OUT / f"{stem.replace('A_openstack_seq', 'A_baseline_unseen_pairs')}_metrics.json") if stem.startswith("A_") else None:
            notes.append(f"a rule with no model scores F1 {rule['f1']:.2f}")
        seeds = [s["f1"] for n in (1, 2) if (s := _metrics(OUT / f"{stem}_s{n}_metrics.json"))]
        if seeds:
            notes.append("other seeds score F1 " + ", ".join(f"{v:.2f}" for v in seeds))
        rows.append(dict(owner=owner, model=model, data=data, task=task, precision=m["precision"], recall=m["recall"],
                         f1=m["f1"], note="; ".join(notes)))

    add("A", "LSTM next-event", "OpenStack (Kalaki)", "VM session", "A_openstack_seq_kalaki")
    add("B", "PCA reconstruction", "OpenStack raw", "time window", "team/B/openstack_pca")
    add("B", "LSTM next-window", "OpenStack raw", "time window", "team/B/openstack_lstm")
    add("C", "LSTM next-event", "HDFS", "block session", "C_hdfs_lstm")
    add("C", "PCA baseline", "HDFS", "block session", "C_hdfs_pca")
    add("D", "line classifier", "BGL", "single line", "D_bgl_line")
    return rows


@app.get("/api/bgl_lines")
def bgl_lines():
    """top lines flagged by D's line model (the Line tier)."""
    p = OUT / "D_bgl_line_findings.jsonl"
    if not p.exists():
        return []
    seen, out = set(), []
    for l in open(p, encoding="utf-8"):
        r = json.loads(l)
        text = r["evidence"][0]["text"]
        key = re.sub(r"0x[0-9a-f]+|\d+", "#", text)
        if r["is_anomaly"] and key not in seen:
            seen.add(key)
            out.append(dict(file=r["file"], lineStart=r["line_start"], lineEnd=r["line_end"], score=r["score"], text=text,
                            confirmed_by_label=bool(r["label"])))
        if len(out) == 6:
            break
    return out


@app.get("/api/diagnoses")
def diagnoses():
    """the Evaluator's latest output (python agents/evaluator.py --llm)."""
    p, t = OUT / "diagnoses.jsonl", OUT / "agent_trust.json"
    trust = _metrics(t) or []
    b = _metrics(OUT / "risk" / "BGL.json")
    if b:                                                  # same skill measure as the others: PR-AUC above the base rate
        m = b["metrics"]
        s = max(0.0, (m["model"]["pr_auc"] - m["base_rate"]) / (1 - m["base_rate"]))
        trust.append(dict(agent="prediction_BGL", skill=round(s, 2), used=s >= 0.10))
    return dict(trust=trust, diagnoses=[json.loads(l) for l in open(p, encoding="utf-8")] if p.exists() else [])


DS = NAMES + ["Lab"]


# Load one Day-2 result file (incident list or forecast list). 404 if the agents have not run.
def _day2(folder, name):
    p = OUT / folder / f"{name}.json"
    if name not in DS or not p.exists():
        raise HTTPException(404, "run agents/correlation.py and agents/prediction.py first")
    return json.load(open(p, encoding="utf-8"))


# Incidents for the dashboard: at most two of each kind, up to eight in total, plus the dependency links between services.
@app.get("/api/incidents/{name}")
def incidents(name: str):
    shown, kinds = [], {}
    for i in _day2("incidents_corr", name):                       # one recurring fault must not fill the whole list
        k = (i["category"], tuple(i.get("agents", [])))
        kinds[k] = kinds.get(k, 0) + 1
        if kinds[k] <= 2:
            shown.append(i)
    return dict(incidents=shown[:8], links=(_metrics(OUT / "incidents_corr" / "metrics.json") or {}).get("dependencies", []))


@app.get("/api/bgl_scorecard")
def bgl_scorecard():
    """both BGL detectors on one grader (evaluation/score_bgl.py), plus a few load spikes the rack detector left quiet."""
    card = _metrics(OUT / "scorecard_bgl.json")
    if not card:
        raise HTTPException(404, {"message": "run agents/bgl_stage.py first"})
    quiet = _metrics(OUT / "bgl_detector" / "suppressed.json") or []
    return dict(card, quiet_examples=quiet[:4])


@app.get("/api/precursors")
def precursors():
    """what shows up in the hour before BGL failures (analysis/precursors.py)."""
    r = _metrics(OUT / "precursors.json")
    if not r:
        raise HTTPException(404, {"message": "run agents/bgl_stage.py first"})
    return r


@app.get("/api/manifest")
def manifest():
    """which run, code and data produced the numbers (agents/manifest.py)."""
    m = _metrics(OUT / "manifest.json")
    if not m:
        raise HTTPException(404, {"message": "run agents/manifest.py first"})
    return {k: m[k] for k in ("at", "commit", "uncommitted_changes", "data", "cards")}


# Results of the OpenStack timing detector.
@app.get("/api/openstack_timing")
def openstack_timing():
    r = _metrics(OUT / "openstack_timing.json")
    if not r:
        raise HTTPException(404, {"message": "run agents/openstack_timing/run.py first"})
    return r


# Risk forecasts for one dataset (from the Prediction agent).
@app.get("/api/risk/{name}")
def risk(name: str):
    return _day2("risk", name)


@app.get("/api/workflow")
def workflow():
    """what agents/run_demo.py ran, in order, with counts and times."""
    return _metrics(OUT / "workflow.json") or []


@app.get("/api/story")
def story():
    """one real BGL case followed through every agent (built by agents/run_demo.py)."""
    s = _metrics(OUT / "story_BGL.json")
    if not s:
        raise HTTPException(404, "run agents/run_demo.py first")
    return s


FEEDBACK = OUT / "feedback.jsonl"


# A person's judgement on one forecast: right or wrong. The length limits stop oversized input.
class Verdict(BaseModel):
    dataset: str = Field(max_length=20)
    server: str = Field(max_length=120)
    at: str = Field(max_length=60)
    verdict: Literal["confirmed", "false_alarm"]


@app.get("/api/feedback")
def feedback():
    """latest human verdict per forecast (the file keeps the full history)."""
    latest = {}
    if FEEDBACK.exists():
        for line in open(FEEDBACK, encoding="utf-8"):
            r = json.loads(line)
            latest[(r["dataset"], r["server"], r["at"])] = r
    return list(latest.values())


@app.post("/api/feedback")
def give_feedback(v: Verdict, request: Request):
    """a person's verdict on one forecast. Recorded for review; nothing is retrained from it."""
    if not any(f["server"] == v.server and f["at"] == v.at for f in _day2("risk", v.dataset)["forecasts"]):
        raise HTTPException(404, "no such forecast")
    FEEDBACK.parent.mkdir(exist_ok=True)
    with open(FEEDBACK, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(dict(v.model_dump(), given_at=time.strftime("%Y-%m-%d %H:%M:%S"))) + "\n")
    audit(request, "review", f"{v.verdict}: {v.dataset} {v.server} {v.at}")
    return {"saved": True}


LIVE, LIVE_LOCK = {"run": 0}, threading.Lock()


def live_apply(topic, msg):
    """keep only the newest run; each agent's messages go to its own list."""
    run = msg.get("run", 0)
    with LIVE_LOCK:
        if run > LIVE["run"]:
            LIVE.clear()
            LIVE.update(run=run, kind=msg.get("kind"), lines=[], findings=[], risk=[], incident=None, actions=[], finished=False)
        if run != LIVE["run"] or not run or msg.get("start"):
            return
        if msg.get("end"):
            if topic == "lab.raw":
                LIVE.update(finished=True, exit_code=msg.get("exit_code"), oom_killed=msg.get("oom_killed"))
        elif topic == "lab.raw":
            if msg["line"].startswith("L "):
                LIVE["lines"] = (LIVE["lines"] + [msg["line"][2:]])[-8:]
        elif topic == "lab.findings":
            LIVE["findings"] = (LIVE["findings"] + [msg])[-6:]
        elif topic == "lab.risk":
            LIVE["risk"].append(msg)
        elif topic == "lab.incidents":
            LIVE["incident"] = msg
        elif topic == "lab.actions":
            LIVE["actions"] = msg["actions"]


# Background loop: read the live lab's Kafka topics and update the in-memory state. Retries every 5 seconds if Kafka is down.
def live_consume():
    from kafka import KafkaConsumer
    while True:
        try:
            for r in KafkaConsumer("lab.raw", "lab.findings", "lab.risk", "lab.incidents", "lab.actions", bootstrap_servers=KAFKA,
                                   auto_offset_reset="earliest", enable_auto_commit=False,
                                   value_deserializer=lambda b: json.loads(b)):
                live_apply(r.topic, r.value)
        except Exception:                                   # broker down or restarting: try again
            time.sleep(5)


@app.get("/api/live")
def live():
    """what the live agents (python agents/live.py <kind>) have put on Kafka for the newest run."""
    if not any(t.name == "live" for t in threading.enumerate()):
        threading.Thread(target=live_consume, name="live", daemon=True).start()
    with LIVE_LOCK:
        return dict(LIVE, kafka=port_open(KAFKA))


# Service health board for one dataset (see agents/health.py).
@app.get("/api/health/{name}")
def service_health(name: str):
    if name not in NAMES:
        raise HTTPException(404, "unknown dataset")
    return health.board(name, feedback())


# Quality scores of the agents, shown on the dashboard.
@app.get("/api/scorecard")
def scorecard():
    return _metrics(OUT / "scorecard.json") or {}


# How much of the logs the agents cover.
@app.get("/api/coverage")
def coverage():
    return _metrics(OUT / "coverage.json") or {}


# Shape of a question: 3 to 300 characters, optionally for one dataset.
class Ask(BaseModel):
    question: str = Field(min_length=3, max_length=300)
    dataset: str | None = None


# The Advisor entry point. Dashboard "Ask the Logs" posts here; the question is recorded, then rag.answer retrieves evidence from Elasticsearch, builds the answer from facts, and may word it with the local model.
@app.post("/api/ask")
def ask(a: Ask, request: Request):
    audit(request, "question", a.question)
    # Hand over: the question, the chosen dataset, the Elasticsearch caller, the data tables, and the language model.
    return rag.answer(a.question, a.dataset, os_call, frame, summary_of, llm)


# Serve the built dashboard files for any other path.
if DIST:                                                    # last, so every /api route above wins
    app.mount("/", StaticFiles(directory=DIST), name="dashboard")

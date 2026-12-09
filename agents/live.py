"""Live agents: separate processes that talk ONLY through Kafka, watching one lab container as it runs.
    python agents/live.py memory_leak          # kinds: memory_leak cpu_overload slow_dependency crash spike healthy
collector -> lab.raw -> detector -> lab.findings -> correlator -> lab.incidents
                    \\-> predictor -> lab.risk    -> recommender -> lab.actions
Needs Docker, Kafka (pipeline/docker-compose.yml) and outputs/models/lab.joblib (python agents/prediction_lab.py).
The model is frozen: nothing here learns. Live for the lab service only; BGL, HDFS and OpenStack stay batch.
"""
import json
import os
import random
import subprocess
import sys
import time
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import correlation as C  # noqa: E402
import prediction as P  # noqa: E402
import prediction_lab as PL  # noqa: E402
import recommend as R  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
BROKERS = os.environ.get("KAFKA_BROKERS", "127.0.0.1:9092")
TOPICS = ["lab.raw", "lab.findings", "lab.incidents", "lab.risk", "lab.actions"]
KINDS = ["memory_leak", "cpu_overload", "slow_dependency", "crash", "spike", "healthy"]
SECONDS = 130
BASE = pd.Timestamp("2000-01-01")                  # run seconds become timestamps for the correlation agent


# The four live agents. Each one takes one message or line in and returns messages out. They know nothing about Kafka; the plumbing is further down.
# ---------------------------------------------------------------- the agents (pure: line or message in, messages out)
class Detector:
    """flags warning/error lines and memory that keeps climbing."""

    # Keep the last nine memory readings, and whether memory is currently climbing.
    def __init__(self):
        self.mem, self.climbing = [], False

    # Read one log line from the lab container. Report a warning or error line, and report once when memory has risen for eight seconds in a row.
    def feed(self, line):
        out = []
        if m := PL.M_LINE.match(line):
            self.mem = (self.mem + [float(m[2])])[-9:]
            up = len(self.mem) == 9 and all(b - a > 0.3 for a, b in zip(self.mem, self.mem[1:]))
            if up and not self.climbing:
                out.append(dict(s=int(float(m[1])), what=f"memory climbed 8 seconds in a row, now {self.mem[-1]:.0f}% of its limit",
                                category="capacity", severity="Medium", text=line))
            self.climbing = up
        elif (m := PL.L_LINE.match(line)) and m[2] in ("WARN", "ERROR"):
            out.append(dict(s=int(float(m[1])), what=m[3], category="network" if "dependency" in m[3] else "capacity",
                            severity="High" if m[2] == "ERROR" else "Medium", text=f"[{m[2]}] {m[3]}"))
        return out


class Predictor:
    """the frozen model on the same features as in training. A second is judged once a later second has started."""

    # Load the frozen model saved by agents/prediction_lab.py (nothing here learns).
    def __init__(self, model=None):
        saved = model or joblib.load(ROOT / "outputs" / "models" / "lab.joblib")
        (self.sc, self.lr, self.thr), self.names = saved["model"], saved["names"]
        self.lines, self.done, self.streak, self.alarmed = [], -1, 0, False

    # Take one log line. When a new second starts, judge the seconds before it.
    def feed(self, line):
        self.lines.append(line)
        m = PL.M_LINE.match(line)
        return self._advance(int(float(m[1]))) if m else []

    # At the end of the run, judge the seconds that are still waiting.
    def flush(self):
        return self._advance(10 ** 9)

    # Score every finished second with the model. Raise an alarm after three high-risk seconds in a row, with the reasons, and say which signal pushed the risk most.
    def _advance(self, now):
        if not any(PL.M_LINE.match(x) for x in self.lines[:-1]):
            return []
        t, _ = PL.table_of(self.lines)
        t = t[t.index < now]
        new = [s for s in t.index if s > self.done]
        if not new:
            return []
        f = PL.features(t)
        p = self.lr.predict_proba(self.sc.transform(PL.matrix(f, self.names)))[:, 1]
        out = []
        for s in new:
            i = f.index.get_loc(s)
            self.streak = self.streak + 1 if p[i] >= self.thr and s >= 8 else 0
            msg = dict(s=int(s), eta=PL.time_to_failure(t, i), risk=round(float(100 * p[i]), 1), mem=round(float(t.mem.iloc[i]), 1), cpu=round(float(t.cpu.iloc[i]), 1),
                       threshold=round(float(100 * self.thr), 1), alarm=False)
            if self.streak >= 3 and not self.alarmed:                      # first alarm of the run
                self.alarmed = True
                push = P.contributions(self.sc, self.lr, PL.matrix(f.iloc[[i]], self.names)[0])
                why = P.why_text(self.names, push, np.array([f[n].iloc[i] for n, _ in self.names], dtype=float))
                msg.update(alarm=True, probability=float(p[i]), why=[w["text"] for w in why], top=self.names[int(np.argmax(push))][0])
            out.append(msg)
        self.done = new[-1]
        return out


class Correlator:
    """groups the detector's findings and the predictor's alarm into one incident."""

    # List of every signal seen so far in this run.
    def __init__(self):
        self.signals = []

    # Take a detector finding or a predictor alarm, add it to the signals, and return the incident that results from grouping all signals within 30 seconds.
    def feed(self, msg):
        if "what" in msg:
            what, category, severity, text, source = msg["what"], msg["category"], msg["severity"], msg["text"], "Detector"
        elif msg.get("alarm"):
            what, category, severity, text, source = "failure predicted: " + "; ".join(msg["why"]), "capacity", "High", "", "Predictor"
        else:
            return []
        at = BASE + pd.Timedelta(seconds=msg["s"])
        self.signals.append(dict(dataset="Lab", start=at, end=at, server="orders-api", service="orders-api", category=category,
                                 entities=set(), strength=1.0, severity=severity, what=what, meaning=what, source=source,
                                 lines=[dict(file="live", lineStart=msg["s"], lineEnd=msg["s"], text=text)] if text else []))
        inc = C.correlate(self.signals, pd.Timedelta("30s"), "Lab")
        latest = max(inc, key=lambda i: i["end"])
        return [dict(s=msg["s"], alarms=len(latest["timeline"]), agents=latest["agents"], severity=latest["severity"],
                     first=latest["timeline"][0]["what"])]


# Turns a predictor alarm into recommended actions, using the main driver of the risk.
class Recommender:
    # Only alarms get actions. The driver word picks which actions are suggested.
    def feed(self, msg):
        if not msg.get("alarm"):
            return []
        top = msg["top"]
        driver = "memory growth" if top.startswith("mem") else "cpu or memory" if top.startswith("cpu") else \
            "response time" if top.startswith("lat") else "error count"
        return [dict(s=msg["s"], actions=R.recommend([], driver=driver, probability=msg["probability"], level="High"))]


# Which agent reads which topics, writes which topic, and is which class.
ROLES = {"detector": (["lab.raw"], "lab.findings", Detector), "predictor": (["lab.raw"], "lab.risk", Predictor),
         "correlator": (["lab.findings", "lab.risk"], "lab.incidents", Correlator),
         "recommender": (["lab.risk"], "lab.actions", Recommender)}


# The Kafka plumbing: how the agents are connected as separate processes.
# ---------------------------------------------------------------- Kafka plumbing
# The archiver also keeps every live line in Elasticsearch.
def archive(run):
    """keep the live lines in Elasticsearch, in the data stream whose lifecycle policy deletes them after 30 days."""
    import base64
    import urllib.request

    from kafka import KafkaConsumer
    from llm_client import load_env
    load_env()
    url = os.environ.get("ELASTIC_URL", "http://127.0.0.1:9200") + "/logs-logpulse-live/_bulk"
    auth = "Basic " + base64.b64encode(f"logpulse_writer:{os.environ.get('LOGPULSE_WRITER_PASSWORD', '')}".encode()).decode()
    stored, failed = 0, 0
    consumer = KafkaConsumer("lab.raw", bootstrap_servers=BROKERS, auto_offset_reset="earliest", enable_auto_commit=False,
                             value_deserializer=lambda b: json.loads(b), consumer_timeout_ms=(SECONDS + 90) * 1000)
    for rec in consumer:
        msg = rec.value
        if msg.get("run") != run:
            continue
        if msg.get("end"):
            break
        doc = {"@timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "message": msg["line"], "run": run, "kind": msg["kind"]}
        body = (json.dumps({"create": {}}) + "\n" + json.dumps(doc) + "\n").encode()
        try:
            with urllib.request.urlopen(urllib.request.Request(url, body, {"Authorization": auth, "Content-Type": "application/x-ndjson"}),
                                        timeout=5) as r:
                ok = not json.loads(r.read())["errors"]
        except Exception:
            ok = False
        stored, failed = stored + ok, failed + (not ok)
    print(f"  archiver finished: {stored} lines stored" + (f", {failed} NOT stored (is Elasticsearch set up?)" if failed else ""), flush=True)



# Create a Kafka producer that sends messages as JSON.
def producer():
    from kafka import KafkaProducer
    return KafkaProducer(bootstrap_servers=BROKERS, value_serializer=lambda o: json.dumps(o).encode(), linger_ms=0)


# Run one agent as its own process: read its input topics from Kafka, ignore other runs, pass each message to the agent, and publish what it returns. Stops when all inputs have said "end".
def run_role(role, run):
    from kafka import KafkaConsumer
    inputs, output, cls = ROLES[role]
    agent, out = cls(), producer()
    consumer = KafkaConsumer(*inputs, bootstrap_servers=BROKERS, auto_offset_reset="earliest", enable_auto_commit=False,
                             value_deserializer=lambda b: json.loads(b), consumer_timeout_ms=(SECONDS + 90) * 1000)
    open_inputs = set(inputs)
    for rec in consumer:
        msg = rec.value
        if msg.get("run") != run:
            continue
        if msg.get("end"):
            if role == "predictor":
                for m in agent.flush():
                    out.send(output, dict(m, run=run, agent=role))
            open_inputs.discard(rec.topic)
            if not open_inputs:
                out.send(output, dict(msg, agent=role))
                break
            continue
        for m in agent.feed(msg["line"] if rec.topic == "lab.raw" else msg):
            out.send(output, dict(m, run=run, agent=role))
        out.flush()
    out.flush()
    print(f"  {role} finished", flush=True)


# Start the limited lab container (200 MB memory, half a CPU, no network) and send every line it prints to Kafka topic lab.raw.
def collect(run, kind, seed):
    """run one limited container and put every line it prints onto lab.raw as it appears."""
    out, name = producer(), "lp-live"
    docker = lambda *a: subprocess.run(["docker", *a], capture_output=True, text=True)
    docker("rm", "-f", name)
    started = docker("run", "-d", "--name", name, "--memory", "200m", "--memory-swap", "200m", "--cpus", "0.5", "--network", "none",
                     "-e", "CPU_LIMIT=0.5", "-v", f"{ROOT / 'lab' / 'service.py'}:/service.py:ro", "python:3.12-slim",
                     "python", "-u", "/service.py", kind, str(seed), str(SECONDS))
    if started.returncode:
        raise SystemExit("docker run failed: " + started.stderr.strip())
    try:
        follow = subprocess.Popen(["docker", "logs", "-f", name], stdout=subprocess.PIPE, text=True)
        for line in follow.stdout:
            line = line.rstrip("\n")
            out.send("lab.raw", dict(run=run, kind=kind, line=line))
            out.flush()
            if (m := PL.M_LINE.match(line)) and int(float(m[1])) % 10 == 0:
                print(f"  t={float(m[1]):.0f}s memory {m[2]}% cpu {m[3]}%", flush=True)
        follow.wait()
        state = json.loads(docker("inspect", "-f", "{{json .State}}", name).stdout)
    finally:
        docker("rm", "-f", name)
    out.send("lab.raw", dict(run=run, kind=kind, end=True, exit_code=state["ExitCode"], oom_killed=state["OOMKilled"]))
    out.flush()


# Start a live run: create the topics, start one process per agent, run the container, wait for all agents to finish.
def main(kind, seed=None):
    if kind not in KINDS:
        raise SystemExit(f"kind must be one of {KINDS}")
    run = int(time.time())
    seed = seed or random.randint(1000, 9999)                      # a run the model has never seen
    out = producer()
    for t in TOPICS:                                                # make sure topics exist before anyone subscribes
        out.send(t, dict(run=run, kind=kind, start=True, agent="start") if t != "lab.raw" else dict(run=0, line=""))
    out.flush()
    agents = [subprocess.Popen([sys.executable, __file__, "--role", r, str(run)], cwd=ROOT) for r in [*ROLES, "archiver"]]
    print(f"live run {run}: {kind}, seed {seed}. Open the dashboard tab 'Live (Kafka)'.", flush=True)
    try:
        collect(run, kind, seed)
        for a in agents:
            a.wait(timeout=60)
    finally:
        for a in agents:
            if a.poll() is None:
                a.kill()


if __name__ == "__main__":
    if len(sys.argv) > 3 and sys.argv[1] == "--role":
        archive(int(sys.argv[3])) if sys.argv[2] == "archiver" else run_role(sys.argv[2], int(sys.argv[3]))
    else:
        main(sys.argv[1] if len(sys.argv) > 1 else "memory_leak", int(sys.argv[2]) if len(sys.argv) > 2 else None)

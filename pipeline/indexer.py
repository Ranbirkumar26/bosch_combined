"""Kafka (structured.logs) -> Drain3 EventId/EventTemplate -> OpenSearch Elasticsearch index `logs`. Then findings -> `anomaly.findings`.
    python pipeline/indexer.py            # consumes until the topic is quiet for 20 s
Document id = dataset|file|lineNumber, so replaying the topic never duplicates lines.
"""
# Encode the Elasticsearch login for HTTP Basic authentication.
import base64
# Read and write JSON documents.
import json
# Read passwords and settings from the environment (loaded from .env).
import os
# Exit codes for the command line.
import sys
# Timing: wait between retries, measure how long a run takes.
import time
# Catch HTTP errors from Elasticsearch (429 busy, 400 already exists).
import urllib.error
# Plain HTTP client, so no Elasticsearch library is needed.
import urllib.request
# File paths that work on Windows and Linux.
from pathlib import Path

# Kafka client: the consumer reads structured.logs, the producer publishes findings, incidents and risk forecasts.
from kafka import KafkaConsumer, KafkaProducer

# Repository root, two levels up from pipeline/.
ROOT = Path(__file__).resolve().parents[1]
# Let the script import the agent modules in agents/.
sys.path.insert(0, str(ROOT / "agents"))
# Correlation agent: its detector signals are also indexed so Kibana can show them.
import correlation as C  # noqa: E402
# Log Agent: provides the severity map and the Drain3 template miner used below.
import log_agent as L  # noqa: E402
# Rack-level anomaly signals from the second detector.
from anomaly_detector.to_signals import signals as rack_signals  # noqa: E402
# Reads .env into the environment.
from llm_client import load_env  # noqa: E402

# Load .env now, so the writer password is available.
load_env()

# Elasticsearch and Kafka addresses on this laptop (Kafka's host-side listener is 9092).
OS_URL, KAFKA = "http://127.0.0.1:9200", "127.0.0.1:9092"
# Shorthand for a keyword field: exact-match, not analysed text.
KW = {"type": "keyword"}
# Index "logs": one shard, no replica (single machine), new documents searchable after 5 seconds.
MAPPING = {"settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "5s"},
           # Fields to filter on exactly: dataset, file, service, severity, template id, host.
           "mappings": {"properties": {"dataset": KW, "file": KW, "service": KW, "severity": KW, "EventId": KW, "host": KW,
                                       # Line numbers, kept so evidence can point at the original line.
                                       "lineNumber": {"type": "integer"}, "lineStart": {"type": "integer"}, "lineEnd": {"type": "integer"},
                                       # Time of the log line and its message text (full-text searchable).
                                       "timestamp": {"type": "date"}, "content": {"type": "text"},
                                       # ECS names, so Kibana's Logs/Observability and Security views understand the data
                                       # Standard Elastic field names, so Kibana's own Logs and Security views understand the data.
                                       "@timestamp": {"type": "date"}, "message": {"type": "text"},
                                       # Severity level, plus the raw line (stored but not searchable).
                                       "log": {"properties": {"level": KW}}, "raw": {"type": "text", "index": False},
                                       # The mined message template: searchable as text and as one exact keyword (used for counting by template).
                                       "EventTemplate": {"type": "text", "fields": {"kw": {"type": "keyword", "ignore_above": 512}}}}}}


# HTTP helper: send one request to Elasticsearch as the write-only indexer user.
def http(method, path, body=None, ctype="application/json"):
    # A body that is already bytes goes as is; anything else is turned into JSON.
    data = body if isinstance(body, (bytes, type(None))) else json.dumps(body).encode()
    # Build the Basic-auth header from the writer password in .env (the password is never printed).
    auth = base64.b64encode(f"logpulse_writer:{os.environ['LOGPULSE_WRITER_PASSWORD']}".encode()).decode()
    # Prepare the request with the URL, body, content type and login.
    req = urllib.request.Request(OS_URL + path, data, {"Content-Type": ctype, "Authorization": "Basic " + auth}, method=method)
    # Send it with a 60-second limit.
    with urllib.request.urlopen(req, timeout=60) as r:
        # Return the answer as JSON (empty object for an empty answer).
        return json.loads(r.read() or b"{}")


# Bulk-write documents to one index. docs is a list of (document id, document).
def bulk(index, docs):
    # Build the bulk body: one action line then one document line per record. The id makes a re-run overwrite, not duplicate.
    body = "".join(json.dumps({"index": {"_index": index, "_id": i}}) + "\n" + json.dumps(d) + "\n" for i, d in docs)
    # Try up to five times.
    for attempt in range(5):
        # Send the whole batch in one request.
        try:
            # One POST to /_bulk, as newline-delimited JSON.
            r = http("POST", "/_bulk", body.encode(), "application/x-ndjson")
            # Elasticsearch reports per-document failures inside a 200 answer.
            if r.get("errors"):
                # Collect the first two error messages.
                bad = [x["index"]["error"] for x in r["items"] if x["index"].get("error")][:2]
                # Raise, so the batch is not committed to Kafka as stored.
                raise RuntimeError(f"bulk errors: {bad}")
            # Success: stop retrying.
            return
        # Only wait-and-retry on "too many requests" and "unavailable" answers.
        except urllib.error.HTTPError as e:
            # Any other error, or the last attempt: give up loudly.
            if e.code not in (429, 502, 503) or attempt == 4:
                # Wait 1, 2, 4, 8 seconds between attempts.
                raise
            # (the wait is the back-pressure from Elasticsearch)
            time.sleep(2 ** attempt)                                   # back-pressure from OpenSearch


# Publish the Correlation and Prediction agents' output files.
def publish_day2(producer):
    """Correlation and Prediction Agent outputs -> Kafka topics `incidents`, `risk.predictions` and Elasticsearch."""
    # Two lists to fill: incidents and risk forecasts.
    extra = {"incidents": [], "risk": []}
    # Every incident file written by the Correlation agent.
    for p in sorted((ROOT / "outputs" / "incidents_corr").glob("*.json")):
        # Skip metrics.json: it holds scores, not incidents.
        if p.stem != "metrics":
            # Read the incidents of one dataset.
            for i in json.load(open(p, encoding="utf-8")):
                # Keep each incident with its id and a start time Elasticsearch can parse.
                extra["incidents"].append((i["id"], {**i, "@timestamp": i["start"].replace(" ", "T")}))
    # Every forecast file written by the Prediction agent.
    for p in sorted((ROOT / "outputs" / "risk").glob("*.json")):
        # Read one dataset's forecast file.
        r = json.load(open(p, encoding="utf-8"))
        # Number each forecast within its dataset.
        for n, f in enumerate(r["forecasts"], 1):
            # Keep the forecast and mark which dataset it belongs to and whether it was validated.
            doc = {**f, "dataset": r["dataset"], "validated": r["validated"]}
            # Calendar timestamps start with "20".
            if f["at"][:2] == "20":                                   # lab runs are timed in seconds, not calendar dates
                # Only those get a time field.
                doc["@timestamp"] = f["at"][:19].replace(" ", "T")
            # Id = dataset-number, so reruns overwrite the same documents.
            extra["risk"].append((f"{r['dataset']}-{n}", doc))
    # For each of the two indices:
    for index, docs in extra.items():
        # Fixed field list (dynamic: false), so surprise fields cannot change the mapping.
        flat = {"dynamic": False, "properties": {"@timestamp": {"type": "date"}, "dataset": KW, "severity": KW, "tier": KW, "server": KW,
                                                 # Text for summaries, exact keywords for the rest.
                                                 "root_cause": KW, "category": KW, "summary": {"type": "text"}}}
        # Create the index.
        try:
            # One shard copy only.
            http("PUT", f"/{index}", {"settings": {"number_of_replicas": 0}, "mappings": flat})
        # 400 means the index already exists.
        except urllib.error.HTTPError as e:
            # Any other error is real.
            if e.code != 400:
                # Raise it.
                raise
        # Send every document to Kafka, so other consumers can read it too.
        for _, d in docs:
            # Incidents go to topic "incidents", forecasts to "risk.predictions".
            producer.send("incidents" if index == "incidents" else "risk.predictions", d)
        # If anything was found:
        if docs:
            # Write it to Elasticsearch.
            bulk(index, docs)
        # Report how many.
        print(f"published {len(docs)} {index} documents")
    # Make sure all queued Kafka messages are delivered.
    producer.flush()


# The whole indexing run: Kafka to Elasticsearch, then findings, incidents and forecasts.
def main():
    # Create the "logs" and "findings" indices if they do not exist.
    for index, body in (("logs", MAPPING), ("findings", {"settings": {"number_of_replicas": 0},
                                # Findings index: fixed field list again.
                                "mappings": {"dynamic": False, "properties": {
                                    # Fields used by the dashboard and Kibana.
                                    "@timestamp": {"type": "date"}, "dataset": KW, "type": KW, "severity": KW, "service": KW,
                                    # Text for the reason and cause, exact keywords for the rest.
                                    "server": KW, "reason": {"type": "text"}, "category": KW, "cause": {"type": "text"}}}})):
        # Create the index.
        try:
            # Send the mapping.
            http("PUT", f"/{index}", body)
        # Already exists is fine.
        except urllib.error.HTTPError as e:
            # Any other error is real.
            if e.code != 400:                                          # 400 = already exists
                # Raise it.
                raise
    # The consumer: reads topic structured.logs, as group "indexer" so Kafka remembers its position.
    consumer = KafkaConsumer("structured.logs", bootstrap_servers=KAFKA, group_id=os.environ.get("INDEXER_GROUP", "indexer"), auto_offset_reset="earliest",
                             # Start from the oldest message, commit by hand, up to 5000 messages per poll.
                             enable_auto_commit=False, max_poll_records=5000,
                             # Each message is JSON.
                             value_deserializer=lambda b: json.loads(b))
    # State: one template miner per dataset, the current batch, a count and the start time.
    miners, batch, total, t0 = {}, [], 0, time.time()

    # Store the current batch.
    def flush():
        # (variables live in main)
        nonlocal batch, total
        # Only if something is waiting.
        if batch:
            # Write the batch to Elasticsearch first.
            bulk("logs", batch)
            # Only then tell Kafka the messages are done. A crash in between means a re-read, never a loss.
            consumer.commit()                                          # commit only after OpenSearch has the batch
            # Count what was stored.
            total += len(batch)
            # Start a new batch.
            batch = []

    # Generator that yields Kafka messages one at a time.
    def records():
        """explicit poll loop: flush + commit only between polls, so an offset is never committed before it is stored."""
        # How long Kafka has been quiet.
        quiet = 0.0
        # Stop after 20 seconds with no new messages.
        while quiet < 20:
            # Ask Kafka for messages, waiting up to 2 seconds.
            polled = consumer.poll(timeout_ms=2000)
            # Reset the quiet timer when something arrived.
            quiet = 0 if polled else quiet + 2
            # One list of messages per Kafka partition.
            for msgs in polled.values():
                # Hand them to the loop below one by one.
                yield from msgs
            # After each poll, store and commit.
            flush()

    # For each log line from Kafka:
    for msg in records():
        # The parsed JSON that Vector wrote.
        d = msg.value
        # Drop fields Vector added that Elasticsearch does not need.
        d.pop("message", None); d.pop("source_type", None); d.pop("host_name", None)
        # Turn the dataset's severity word into the common set (INFO, WARNING, ERROR and so on).
        d["severity"] = L.SEV.get(d.get("severity"), d.get("severity") or "UNPARSED")
        # Only lines Vector could parse have a message to mine.
        if d.get("parsed"):
            # Get this dataset's Drain3 template miner, or create it on first use.
            tm = miners.setdefault(d["dataset"], L.miner(d["dataset"]))
            # Learn or match the message template.
            r = tm.add_log_message(d["content"])
            # Attach the template id (E<number>) and the template text.
            d["EventId"], d["EventTemplate"] = f"E{r['cluster_id']}", r["template_mined"]
        # Bad or missing timestamps are removed, so Elasticsearch does not reject the line.
        if not str(d.get("timestamp", "")).startswith(("19", "20")):
            # Remove it.
            d.pop("timestamp", None)
        # Fill the standard Elastic fields: message and log.level.
        d["message"], d["log"] = d["content"], {"level": str(d["severity"]).lower()}
        # If the line has a time:
        if d.get("timestamp"):
            # Copy it to @timestamp.
            d["@timestamp"] = d["timestamp"]
        # Add the line to the batch with a stable id: dataset|file|line number.
        batch.append((f"{d['dataset']}|{d['file']}|{d['lineNumber']}", d))
        # A very large poll is stored early to keep memory small.
        if len(batch) >= 5000:                                          # large polls: store early, commit after the poll
            # Write it, the commit follows after the poll.
            bulk("logs", batch)
            # Count it.
            total += len(batch)
            # Start a new batch.
            batch = []
    # Make everything written so far searchable now.
    http("POST", "/logs/_refresh")
    # How long it took.
    secs = time.time() - t0
    # Print how many lines this run indexed and how many the index holds in total.
    print(f"indexed {total} this run in {secs:.0f}s; index now holds {http('GET', '/logs/_count')['count']} documents")

    # Producer for the findings topic.
    producer = KafkaProducer(bootstrap_servers=KAFKA, value_serializer=lambda o: json.dumps(o).encode())
    # Findings to write to Elasticsearch.
    docs = []
    # Each Log Agent output file.
    for p in sorted((ROOT / "outputs" / "log_agent").glob("*.json")):
        # Read one dataset's results.
        s = json.load(open(p, encoding="utf-8"))
        # Each finding in it.
        for f in s["findings"]:
            # Keep the finding, add the dataset and a timestamp Elasticsearch can parse.
            doc = {**f, "dataset": s["dataset"], "@timestamp": f["window_start"].replace(" ", "T"),
                   # Flatten the category and cause so Kibana can filter by them.
                   "category": f["points_to"]["category"], "cause": f["points_to"]["cause"]}
            # Send the finding to Kafka topic anomaly.findings.
            producer.send("anomaly.findings", doc)
            # Queue it for Elasticsearch with its own id.
            docs.append((f["id"], doc))
    # Add the signals from the two other detectors (OpenStack timing and rack-level).
    for n, s in enumerate(C.openstack_signals() + rack_signals(), 1):      # the two merged detectors, for Kibana
        # Map each signal to the same field names as a Log Agent finding.
        doc = {"dataset": s["dataset"], "type": s["source"], "severity": s["severity"], "service": s["service"],
               # Server, reason, category and cause become flat fields.
               "server": s["server"], "reason": s["what"], "category": s["category"], "cause": s["meaning"],
               # The signal's start time.
               "@timestamp": s["start"].isoformat()}
        # Send to Kafka as well.
        producer.send("anomaly.findings", doc)
        # Queue for Elasticsearch.
        docs.append((f"{s['source']}-{n}", doc))
    # Deliver all queued Kafka messages.
    producer.flush()
    # If there are findings:
    if docs:
        # Write them to the "findings" index.
        bulk("findings", docs)
    # Then publish incidents and forecasts.
    publish_day2(producer)
    # Report the total.
    print(f"published {len(docs)} findings to Kafka anomaly.findings and Elasticsearch")


# Run main() only when the file is started directly, not when imported.
if __name__ == "__main__":
    # Start the indexing run.
    main()

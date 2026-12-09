"""One Kibana dashboard over the indices we already fill: "LogPulse overview".
    python pipeline/kibana_dashboard.py      (after setup_elastic.py made the data views; password from .env, never printed)
"""
# Encode the admin login for HTTP Basic authentication.
import base64
# Build the JSON that Kibana imports.
import json
# Read the admin password from the environment (loaded from .env).
import os
# Command-line access and import path.
import sys
# Plain HTTP client.
import urllib.request
# Make stable ids for the dashboard panels.
import uuid
# File paths.
from pathlib import Path

# Let the script import agents/llm_client.py.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "agents"))
# Reads .env into the environment.
from llm_client import load_env  # noqa: E402

# Load .env so the password is available.
load_env()
# Kibana address on this laptop.
KB = "http://127.0.0.1:5601"


# Build one Kibana chart ("visualization"): a count of records, split by one field.
def panel(key, title, index, field, kind="pie", query="", size=10):
    """one classic Kibana visualisation: count of records split by a field."""
    # Metric: how many records.
    aggs = [{"id": "1", "type": "count", "schema": "metric", "params": {}},
            # Split by the chosen field. A table uses a "bucket" split, a pie chart a "segment" split.
            {"id": "2", "type": "terms", "schema": "bucket" if kind == "table" else "segment",
             # Top values only, biggest first.
             "params": {"field": field, "size": size, "order": "desc", "orderBy": "1"}}]
    # Settings for a pie chart (donut with legend and labels).
    params = {"pie": {"type": "pie", "addTooltip": True, "addLegend": True, "legendPosition": "right", "isDonut": True,
                      # Show the numbers on the slices.
                      "labels": {"show": True, "values": True, "last_level": True, "truncate": 100}},
              # Settings for a table; the chart type picks which set is used.
              "table": {"perPage": size, "showPartialRows": False, "showTotal": False, "percentageCol": ""}}[kind]
    # The saved object: a visualization with a stable id, so re-importing overwrites it.
    return {"type": "visualization", "id": f"logpulse-{key}",
            # Title and empty UI state.
            "attributes": {"title": title, "uiStateJSON": "{}", "description": "",
                           # The chart definition, stored as text the way Kibana expects it.
                           "visState": json.dumps({"title": title, "type": kind, "aggs": aggs, "params": params}),
                           # The search behind the chart: an optional filter query.
                           "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
                               # Kibana query language (KQL) with the filter, no extra filters.
                               {"query": {"language": "kuery", "query": query}, "filter": [],
                                # Points at the data view by reference.
                                "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})}},
            # The data view (logs, findings, incidents or risk) that the chart reads.
            "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": index}]}


# The six charts on the dashboard.
PANELS = [
    # How many log records per severity.
    panel("severity", "Log records by severity", "logs", "severity"),
    # Services with the most ERROR or FATAL lines, as a table.
    panel("errors", "Services with the most errors", "logs", "service", "table", 'severity : ("ERROR" or "FATAL")'),
    # Anomalies by type.
    panel("findings", "Anomalies by type", "findings", "type"),
    # Incidents by the kind of cause they point to.
    panel("incidents", "Incidents by kind of cause", "incidents", "category"),
    # Risk forecasts by tier.
    panel("risk", "Risk forecasts by tier", "risk", "tier"),
    # What the anomalies could point to, as a table.
    panel("causes", "What anomalies could point to", "findings", "category", "table"),
]


# Build the dashboard object that places the six charts in a grid.
def dashboard():
    # Layout list and reference list.
    layout, refs = [], []
    # Place each chart in turn.
    for i, p in enumerate(PANELS):
        # A stable panel key made from the chart id.
        key = str(uuid.uuid5(uuid.NAMESPACE_URL, p["id"]))
        # One grid entry per chart.
        layout.append({"panelIndex": key, "type": "visualization", "panelRefName": f"panel_{key}", "embeddableConfig": {},
                       # Two charts per row, each 24 columns wide and 15 rows high.
                       "gridData": {"x": (i % 2) * 24, "y": (i // 2) * 15, "w": 24, "h": 15, "i": key}})
        # Reference so Kibana can find the chart behind each panel.
        refs.append({"name": f"{key}:panel_{key}", "type": "visualization", "id": p["id"]})
    # The saved object: a dashboard with a fixed id.
    return {"type": "dashboard", "id": "logpulse-overview",
            # Title and description shown in Kibana.
            "attributes": {"title": "LogPulse overview", "description": "Logs, anomalies, incidents and risk (historical data)",
                           # Panel layout and margin settings.
                           "panelsJSON": json.dumps(layout), "optionsJSON": json.dumps({"useMargins": True}),
                           # Open on a time range from 2005 to now, because the logs are historical.
                           "timeRestore": True, "timeFrom": "2005-01-01T00:00:00.000Z", "timeTo": "now",
                           # No extra search filter on the dashboard itself.
                           "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"language": "kuery", "query": ""}, "filter": []})}},
            # All chart references.
            "references": refs}


# Import everything into Kibana.
def main():
    # One line of JSON per object: the six charts and the dashboard.
    ndjson = "\n".join(json.dumps(o) for o in [*PANELS, dashboard()])
    # Random separator for the multipart upload.
    boundary = uuid.uuid4().hex
    # Build the upload body by hand: a file part named logpulse.ndjson.
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"logpulse.ndjson\"\r\n"
            # With the content type and the data.
            f"Content-Type: application/ndjson\r\n\r\n{ndjson}\r\n--{boundary}--\r\n").encode()
    # Admin login from .env (never printed).
    auth = "Basic " + base64.b64encode(f"elastic:{os.environ['ELASTIC_PASSWORD']}".encode()).decode()
    # The import request. overwrite=true lets the script be run again.
    req = urllib.request.Request(KB + "/api/saved_objects/_import?overwrite=true", body,
                                 # Headers: login, the kbn-xsrf header Kibana requires, and the upload type.
                                 {"Authorization": auth, "kbn-xsrf": "logpulse", "Content-Type": f"multipart/form-data; boundary={boundary}"})
    # Send it with a 60-second limit.
    with urllib.request.urlopen(req, timeout=60) as r:
        # Read Kibana's answer.
        res = json.loads(r.read())
    # If Kibana reports a failure:
    if not res["success"]:
        # Stop with the id and error type of each failed object.
        raise SystemExit(f"import failed: {[(e['id'], e['error']['type']) for e in res.get('errors', [])]}")
    # Print how many objects were imported and the dashboard link.
    print(f"imported {res['successCount']} objects: {KB}/app/dashboards#/view/logpulse-overview")


# Run main() only when the file is started directly.
if __name__ == "__main__":
    # Import the dashboard.
    main()

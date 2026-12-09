"""One-time: set Kibana's password, create a write-only-ish indexer user and a read-only API user, add Kibana data views.
    python pipeline/setup_elastic.py        (passwords come from .env, never printed)
"""
# Encode the admin login for HTTP Basic authentication.
import base64
# Read and write JSON.
import json
# Read passwords from the environment (loaded from .env).
import os
# Command-line flags such as --no-kibana.
import sys
# Waiting and timeouts.
import time
# Catch HTTP errors from Kibana.
import urllib.error
# Plain HTTP client.
import urllib.request
# File paths.
from pathlib import Path

# Let the script import agents/llm_client.py.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "agents"))
# Reads .env into the environment.
from llm_client import load_env  # noqa: E402

# Load .env so the passwords below are available.
load_env()
# Elasticsearch and Kibana addresses on this laptop.
ES, KB = "http://127.0.0.1:9200", "http://127.0.0.1:5601"
# Admin login "elastic": the password comes from .env and is never printed.
AUTH = "Basic " + base64.b64encode(f"elastic:{os.environ['ELASTIC_PASSWORD']}".encode()).decode()


# HTTP helper for every call below (Elasticsearch and Kibana).
def call(url, method="GET", body=None, headers=None):
    # Prepare the request: URL, JSON body (if any), method.
    req = urllib.request.Request(url, json.dumps(body).encode() if body else None,
                                 # Add the admin login and JSON header, plus any extra headers (Kibana needs kbn-xsrf).
                                 {"Authorization": AUTH, "Content-Type": "application/json", **(headers or {})}, method=method)
    # Send with a 30-second limit.
    with urllib.request.urlopen(req, timeout=30) as r:
        # Return the answer as JSON.
        return json.loads(r.read() or b"{}")


# Wait until a service answers, so the script can run right after docker compose up.
def wait(url, what, seconds=240):
    # Deadline.
    end = time.time() + seconds
    # Keep trying until the deadline.
    while time.time() < end:
        # Ask the service.
        try:
            # Any answer means it is up.
            call(url)
            # Done.
            return
        # Not up yet.
        except Exception:
            # Wait 4 seconds and try again.
            time.sleep(4)
    # Give up with a clear message.
    raise SystemExit(f"{what} did not come up in {seconds}s")


# Step 1: wait for Elasticsearch to be healthy.
wait(ES + "/_cluster/health", "Elasticsearch")
# Step 2: give Kibana's internal user its password, so Kibana can connect.
call(ES + "/_security/user/kibana_system/_password", "POST", {"password": os.environ["KIBANA_PASSWORD"]})
# live lines go into a data stream that is rolled over daily and deleted 30 days later. The historical "logs" index has
# no policy on purpose: lifecycle age counts from when the index was made, so it would delete the demo data.
# Name of the data stream for live lines. Live lines roll over daily and are deleted after 30 days; the historical "logs" index has no such policy on purpose (its age counts from creation and would delete the demo data).
LIVE = "logs-logpulse-live"
# Step 3: lifecycle policy "logpulse-30d".
call(ES + "/_ilm/policy/logpulse-30d", "PUT", {"policy": {"phases": {
    # Hot phase: start a new index every day or at 10 GB.
    "hot": {"actions": {"rollover": {"max_age": "1d", "max_primary_shard_size": "10gb"}}},
    # Delete phase: remove data older than 30 days.
    "delete": {"min_age": "30d", "actions": {"delete": {}}}}}})
# Template that applies the policy and field types to the live data stream.
call(ES + "/_index_template/logpulse-live", "PUT", {
    # Matches the live stream name; priority 500 beats default templates.
    "index_patterns": [LIVE], "data_stream": {}, "priority": 500,
    # Use the policy, no replica (single machine).
    "template": {"settings": {"index.lifecycle.name": "logpulse-30d", "number_of_replicas": 0},
                 # Fields: time, message text.
                 "mappings": {"properties": {"@timestamp": {"type": "date"}, "message": {"type": "text"},
                                             # Run number and kind (normal or fault) used by the live lab.
                                             "run": {"type": "long"}, "kind": {"type": "keyword"}}}}})
# Indices the two service users may touch.
NAMES = ["logs", "findings", "incidents", "risk", LIVE]
# Writer role (used by the indexer): create, write and read.
for role, privs in (("logpulse_writer", ["create_index", "auto_configure", "write", "read", "maintenance", "view_index_metadata"]),
                    # Reader role (used by the dashboard API): read only.
                    ("logpulse_reader", ["read", "view_index_metadata"])):
    # Create or update each role.
    call(f"{ES}/_security/role/{role}", "PUT", {"indices": [{"names": NAMES, "privileges": privs}]})
    # Create or update each user, with its password from .env (LOGPULSE_WRITER_PASSWORD or LOGPULSE_READER_PASSWORD).
    call(f"{ES}/_security/user/{role}", "PUT", {"password": os.environ[role.upper() + "_PASSWORD"], "roles": [role]})
# Confirm without showing any password.
print("Elasticsearch users ready")
# With --no-kibana, stop here.
if "--no-kibana" in sys.argv:
    # Exit normally.
    raise SystemExit
# Kibana can be slow to start, so this part may be postponed.
try:
    # Wait for Kibana.
    wait(KB + "/api/status", "Kibana")
    # Data views = the saved "tables" Kibana's Discover screen reads from.
    for name, title in (("logs", "LogPulse logs"), ("findings", "LogPulse anomalies"), ("incidents", "LogPulse incidents"), ("risk", "LogPulse risk forecasts")):
        # One try per data view.
        try:
            # Create it, replacing any old version.
            call(KB + "/api/data_views/data_view", "POST",
                 # Use @timestamp as the time field.
                 {"data_view": {"id": name, "title": name, "name": title, "timeFieldName": "@timestamp"}, "override": True},
                 # Kibana rejects calls without the kbn-xsrf header.
                 {"kbn-xsrf": "logpulse"})
        # If Kibana refuses:
        except urllib.error.HTTPError as e:
            # Print which one and the HTTP code.
            print("data view", name, "HTTP", e.code)
    # Tell the person where to log in.
    print("Kibana ready: http://127.0.0.1:5601  (user: elastic, password: ELASTIC_PASSWORD in .env)")
# If Kibana never came up:
except SystemExit as e:
    # Print why and say to run the script again later.
    print(e, "- run this script again later for the data views")

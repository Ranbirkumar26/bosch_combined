"""After a start or restart: is every part answering, and is the data still there?
    python scripts/check_stack.py          # exit code 1 if anything is down
"""
# Encode a login for HTTP Basic authentication.
import base64
# Read the JSON answers.
import json
# Read passwords and settings from the environment.
import os
# Used to test whether Kafka's port is open.
import socket
# Exit code: 1 if anything is down.
import sys
# Plain HTTP client.
import urllib.request
# File paths.
from pathlib import Path

# Repository root.
ROOT = Path(__file__).resolve().parents[1]
# Let the script import agents/llm_client.py.
sys.path.insert(0, str(ROOT / "agents"))
# Reads .env into the environment.
from llm_client import load_env  # noqa: E402

# Load .env so the reader password is available.
load_env()


# Call one URL and return its JSON answer.
def get(url, user=None, password=None):
    # No headers by default.
    headers = {}
    # If a password was given, send it:
    if password:
        # Basic-auth header from user and password.
        headers["Authorization"] = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()
    # Send with a 10-second limit.
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=10) as r:
        # Return the answer (empty object if there is no body).
        return json.loads(r.read() or b"{}")


# Check an Elasticsearch index: is it there and not empty?
def documents(index):
    # Ask for the document count as the read-only user.
    n = get(f"http://127.0.0.1:9200/{index}/_count", "logpulse_reader", os.environ.get("LOGPULSE_READER_PASSWORD"))["count"]
    # An empty index means the indexer has not run yet.
    assert n > 0, "index is empty: run python pipeline/indexer.py"
    # Report the count.
    return f"{n:,} documents"


# Check Kafka by opening its port.
def kafka():
    # Connect with a 5-second limit; failing raises an error.
    with socket.create_connection(("127.0.0.1", 9092), timeout=5):
        # The port is open.
        return "port open"


# Check the local model (Ollama) used by the Advisor.
def model():
    # Names of the models that are downloaded.
    names = [m["name"] for m in get(os.environ.get("OLLAMA_URL", "http://127.0.0.1:11434") + "/api/tags")["models"]]
    # The model the Advisor wants (default qwen2.5:7b-instruct).
    wanted = os.environ.get("OLLAMA_MODEL", "qwen2.5:7b-instruct")
    # If it is missing the Advisor still works, with rule-based wording only.
    assert wanted in names, f"{wanted} is not pulled (the Advisor falls back to rules)"
    # Report the model name.
    return wanted


# The checks, run in this order:
CHECKS = [
    # The dashboard app answers on port 8000.
    ("app", lambda: get("http://127.0.0.1:8000/healthz") and "answering"),
    # Kafka's port is open.
    ("kafka", kafka),
    # The logs index has documents.
    ("elasticsearch logs", lambda: documents("logs")),
    # The findings index has documents.
    ("elasticsearch findings", lambda: documents("findings")),
    # The incidents index has documents.
    ("elasticsearch incidents", lambda: documents("incidents")),
    # Kibana answers.
    ("kibana", lambda: get("http://127.0.0.1:5601/api/status") and "answering"),
    # The local model is downloaded.
    ("local model", model),
]


# Run only when started directly.
if __name__ == "__main__":
    # Count of failed checks.
    bad = 0
    # Run each check.
    for name, check in CHECKS:
        # Try it.
        try:
            # Print "ok" with the check's result.
            print(f"ok    {name}: {check()}")
        # Any error means this part is down.
        except Exception as e:
            # Count it.
            bad += 1
            # Print "DOWN" with the reason.
            print(f"DOWN  {name}: {e}")
    # Exit with 1 if anything failed, else 0.
    sys.exit(1 if bad else 0)

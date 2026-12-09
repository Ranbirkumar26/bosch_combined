"""Test each LLM provider with one real call, then show the failover. Never prints keys.
    python agents/check_keys.py
"""
# Read environment variables (the API keys in .env).
import os
# Time each provider's answer.
import time
# Catch HTTP errors from a provider.
import urllib.error

# The language-model client (agents/llm_client.py).
import llm_client as L

# A made-up incident with one log line, used as the test question.
SAMPLE = {"dataset": "openstack", "level": "window", "unit": "key-check", "score": .9, "agents": ["B"], "text": "RULES",
          # One fake log line about a database timeout.
          "lines": [{"file": "a.log", "line": 1, "text": "ERROR Unexpected exception in API method: DBConnectionError timeout"}],
          # No extra evidence items.
          "evidence": []}
# The order in which providers are tested: three hosted ones, then the local model.
ORDER = ["gemini", "openrouter", "groq", "ollama"]

# Load .env into the environment.
L.load_env()
# The secret keys, so they can be hidden from any printed output.
secrets = [v for k, v in os.environ.items() if k.endswith("_API_KEY") and v]
# Helper that replaces every key in a text with ***, so a key is never printed.
clean = lambda s: __import__("functools").reduce(lambda t, k: t.replace(k, "***"), secrets, s)
# The providers that are configured (a key or address is present).
available = L.providers()
# Build the safe prompt from the test incident.
system, user, ids, _ = L.build_prompt(SAMPLE)
# Providers that answered correctly.
working = []
# Test each provider in turn.
for name in ORDER:
    # If it has no key, say so.
    if name not in available:
        # Report it.
        print(f"{name:10} NO KEY in .env")
        # Go to the next provider.
        continue
    # Pick the provider, a client that uses only it, and a start time.
    p, c, t0 = available[name], L.Client(chain=[name]), time.time()
    # Make one real call.
    try:
        # Send the prompt and get the raw reply.
        raw = c._post(p, system, user)
        # Check the reply with the same strict validation the app uses.
        ok = L.validate(raw, ids) is not None
        # Print OK or "rejected", with the time it took.
        print(f"{name:10} {'OK' if ok else 'REPLIED but output rejected by validation'} {time.time() - t0:.1f}s")
        # If the reply was valid:
        if ok:
            # Remember this provider works.
            working.append(name)
        # Otherwise:
        else:
            # Show the start of the reply, with keys hidden.
            print("           ", clean(raw)[:200].replace("\n", " "))
    # The provider answered with an HTTP error:
    except urllib.error.HTTPError as e:
        # Print the code and the start of the message, with keys hidden.
        print(f"{name:10} HTTP {e.code}: {clean(e.read().decode(errors='replace'))[:220]}".replace("\n", " "))
    # A temporary failure (rate limit, server error, timeout, no network):
    except L.Transient as e:
        # Print it with the retry-after value.
        print(f"{name:10} transient failure (429/5xx/timeout/no network), retry-after={e.args[0]}")
    # Any other error:
    except Exception as e:
        # Print its type and message, with keys hidden.
        print(f"{name:10} {type(e).__name__}: {clean(str(e))[:200]}")

# Part 2: show the failover. Break the providers one after another.
print("\nfailover demo: break providers one by one (point them at a dead port)")
# Break none, then one more each time.
for k in range(len(ORDER) + 1):
    # A client with short waits, so the demo is quick.
    c = L.Client(base=0.2, deadline=8)
    # For each provider in the chain:
    for p in c.chain:
        # If it is one of the broken ones:
        if p.name in ORDER[:k]:
            # Point it at a dead port.
            p.url = "http://127.0.0.1:9/dead"
    # Ask for an explanation: the first working provider answers, or plain rules if none does.
    r = c.explain({**SAMPLE, "unit": f"failover-{k}"})
    # Print which provider answered.
    print(f"  broken: {ORDER[:k] or 'none'} -> answered by {r['source']}")

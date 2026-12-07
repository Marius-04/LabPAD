"""One-shot diagnosis of the running compose stack (increment 4). Read-only: it only calls health
endpoints, lists queues, counts rows and reads recent logs.

usage: python scripts/diagnose.py [--since 5m]
"""
from __future__ import annotations

import argparse
import json
import subprocess
from collections import Counter

HEALTH = {  # service -> (port inside the container, path)
    "order-service": (8000, "/health/ready"),
    "catalog": (8000, "/health/ready"),
    "notification-gateway": (8000, "/health/ready"),
    "consumer-inventory": (8081, "/health/status"),
    "consumer-notifications": (8081, "/health/status"),
}
PROBE = ("import json,urllib.request,urllib.error\n"
         "try:\n r=urllib.request.urlopen('http://localhost:{port}{path}',timeout=2); print(r.status, r.read().decode())\n"
         "except urllib.error.HTTPError as e: print(e.code, e.read().decode())\n"
         "except Exception as e: print(0, json.dumps({{'status':'unreachable','error':str(e)}}))")


def sh(*args: str) -> str:
    return subprocess.run(args, capture_output=True, text=True, timeout=30).stdout


def containers() -> list[dict]:
    out = sh("docker", "compose", "ps", "-a", "--format", "json")
    rows = [json.loads(line) for line in out.splitlines() if line.strip().startswith("{")]
    return sorted(rows, key=lambda r: r["Name"])


def section(title: str) -> None:
    print(f"\n== {title} " + "=" * max(0, 70 - len(title)))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="5m")
    args = ap.parse_args()

    section("Containers (docker health)")
    for c in containers():
        print(f"  {c['Name']:<32} {c['State']:<9} {c.get('Health') or '-':<10} {c['Status']}")

    section("Application health (per replica)")
    for c in containers():
        svc = c["Service"]
        if svc not in HEALTH or c["State"] != "running":
            continue
        port, path = HEALTH[svc]
        out = sh("docker", "exec", c["Name"], "python", "-c", PROBE.format(port=port, path=path)).strip()
        code, _, body = out.partition(" ")
        try:
            data = json.loads(body)
        except json.JSONDecodeError:
            data = {"raw": body}
        status = data.get("status", "?")
        extra = ""
        if "backlog" in data:
            extra = (f" backlog={data['backlog']} saturated={data['saturated']} avgMs={data['avgProcessingMs']}"
                     f" processed={data['processed']} drainS={data['estimatedDrainS']}")
        print(f"  {c['Name']:<32} HTTP {code:<4} {status:<10} checks={data.get('checks', {})}{extra}")

    section("RabbitMQ queues (ready / unacked / consumers)")
    out = sh("docker", "compose", "exec", "-T", "rabbitmq", "rabbitmqctl", "list_queues", "-q", "--formatter", "json",
             "name", "messages_ready", "messages_unacknowledged", "consumers")
    try:
        for q in sorted(json.loads(out), key=lambda q: q["name"]):
            flag = "  <-- DLQ not empty" if q["name"].endswith(".dlq") and q["messages_ready"] else ""
            flag = flag or ("  <-- no consumer" if q["name"].endswith("order-events") and not q["consumers"] else "")
            print(f"  {q['name']:<34} {q['messages_ready']:>6} {q['messages_unacknowledged']:>6} {q['consumers']:>4}{flag}")
    except (json.JSONDecodeError, TypeError):
        print("  broker unreachable")

    section("Outbox")
    out = sh("docker", "compose", "exec", "-T", "postgres", "sh", "-c",
             "psql -U \"$POSTGRES_USER\" -d \"$POSTGRES_DB\" -tA -c \"SELECT count(*) FILTER (WHERE published_at IS NULL), "
             "coalesce(extract(epoch FROM now()-min(created_at) FILTER (WHERE published_at IS NULL))::int,0), "
             "count(*) FROM orders.outbox\"")
    parts = out.strip().split("|")
    if len(parts) == 3:
        print(f"  unpublished={parts[0]} oldestUnpublishedS={parts[1]} total={parts[2]}")
    else:
        print("  database unreachable")

    section(f"Warnings / errors in the last {args.since} (by component and event)")
    logs = sh("docker", "compose", "logs", "--no-log-prefix", "--since", args.since)
    counts: Counter = Counter()
    for line in logs.splitlines():
        try:
            e = json.loads(line)
        except json.JSONDecodeError:
            continue
        level = e.get("level", "")
        status = e.get("status")
        if level in ("WARNING", "ERROR", "CRITICAL") or (e.get("component") == "nginx" and isinstance(status, int) and status >= 500):
            counts[(e.get("component"), level or f"HTTP {status}", e.get("event"))] += 1
    if not counts:
        print("  none")
    for (component, level, event), n in counts.most_common(15):
        print(f"  {n:>6}  {component:<24} {level:<9} {event}")


if __name__ == "__main__":
    main()

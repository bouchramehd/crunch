#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import urllib.request


def execute(command: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    print("$", " ".join(command))
    return subprocess.run(command, text=True, check=check)


def submit(job: str, args: list[str]) -> None:
    command = [
        "docker", "exec", "spark-master",
        "/opt/bitnami/spark/bin/spark-submit",
        "--master", "spark://spark-master:7077",
        "--deploy-mode", "client",
        "--conf", "spark.eventLog.enabled=true",
        "--conf", "spark.eventLog.dir=file:///spark-events",
        "/opt/spark-apps/job_main.py", job, *args,
    ]
    execute(command)


def get_json(url: str) -> object:
    with urllib.request.urlopen(url, timeout=5) as response:
        return json.load(response)


def check_stack() -> int:
    failures = 0
    print("\n[1] Conteneurs")
    result = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}}\t{{.Status}}"],
        text=True, capture_output=True,
    )
    print(result.stdout.strip() or "Aucun conteneur actif")
    expected = ["spark-master", "prometheus", "grafana", "cadvisor", "spark-history"]
    for name in expected:
        if name not in result.stdout:
            print(f"ERREUR: {name} absent")
            failures += 1

    print("\n[2] Spark master")
    try:
        with urllib.request.urlopen("http://localhost:8080", timeout=5) as response:
            print("OK", response.status)
    except Exception as exc:
        print("ERREUR", exc)
        failures += 1

    print("\n[3] Cibles Prometheus")
    try:
        payload = get_json("http://localhost:9090/api/v1/targets")
        targets = payload["data"]["activeTargets"]
        for target in targets:
            print(target["labels"].get("job"), target.get("health"), target.get("scrapeUrl"))
        if not targets or any(t.get("health") != "up" for t in targets):
            failures += 1
    except Exception as exc:
        print("ERREUR", exc)
        failures += 1

    print("\nRésultat:", "OK" if failures == 0 else f"{failures} problème(s)")
    return failures


def main() -> None:
    parser = argparse.ArgumentParser(description="Soumission des jobs Spark Crunch")
    sub = parser.add_subparsers(dest="command", required=True)
    top = sub.add_parser("top100")
    top.add_argument("month")
    mon = sub.add_parser("monument")
    mon.add_argument("month")
    mon.add_argument("title")
    sub.add_parser("check")
    args = parser.parse_args()

    if args.command == "check":
        sys.exit(1 if check_stack() else 0)
    if args.command == "top100":
        submit("top100", [args.month])
    else:
        submit("monument", [args.month, args.title])


if __name__ == "__main__":
    main()

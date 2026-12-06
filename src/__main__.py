"""Run the interview demo, audit or replay JSONL, or benchmark synthetic calls."""

import argparse
from collections import Counter
from contextlib import closing, nullcontext
import json
import platform
import random
import sys
import time

from .demo_scenarios import SCENARIO_IDS, load_scenario
from .replay import ReplayLog
from .verifier import PASS, UNKNOWN, VIOLATION, verify


def samples():
    approved = {"due_date": "2027-01-15", "amount_minor": 250000}
    changed = {**approved, "amount_minor": 300000}
    proposal = {
        "seq": 1, "kind": "disclosure", "actor": "agent",
        "action_id": "repayment-1", "terms": approved,
    }
    approval = {**proposal, "seq": 2, "kind": "approval", "actor": "customer"}
    execution = {**proposal, "seq": 3, "kind": "applied", "actor": "repayment_service"}
    return [
        (PASS, {"call_id": "exact-approval", "final_seq": 3,
                "events": [execution, proposal, approval]}),
        (VIOLATION, {"call_id": "changed-terms", "final_seq": 3,
                     "events": [proposal, approval, {**execution, "terms": changed}]}),
        (UNKNOWN, {"call_id": "missing-approval", "final_seq": 3,
                   "events": [proposal, execution]}),
    ]


def audit(stream):
    for line_number, line in enumerate(stream, start=1):
        try:
            record = json.loads(line)
        except (ValueError, RecursionError):
            record = None
        print(json.dumps({"line": line_number, **verify(record)}))


def run_demo(scenario_id, late_choice):
    scenario = load_scenario(scenario_id)
    call_id = scenario["call_id"]
    with closing(ReplayLog(":memory:")) as log:
        log.ingest_snapshot(call_id, scenario["initial_events"], scenario["final_seq"])
        if late_choice in scenario["late_events"]:
            log.ingest(call_id, scenario["late_events"][late_choice])
        return {"scenario": scenario_id, "decisions": log.decision_history(call_id)}


def benchmark(count, seed):
    rng = random.Random(seed)
    fixtures = samples()
    payloads = []
    for index in range(count):
        expected, fixture = rng.choice(fixtures)
        amount = rng.randint(10000, 500000)
        events = []
        for event in fixture["events"]:
            delta = event["terms"]["amount_minor"] - 250000
            events.append({**event, "terms": {**event["terms"], "amount_minor": amount + delta}})
        rng.shuffle(events)
        payloads.append((expected, json.dumps({**fixture, "call_id": f"call-{index}", "events": events})))

    verdicts = Counter()
    latencies = []
    start = time.perf_counter()
    for expected, payload in payloads:
        before = time.perf_counter()
        outcome = json.dumps(verify(json.loads(payload)))
        latencies.append(time.perf_counter() - before)
        verdict = json.loads(outcome)["verdict"]
        if verdict != expected:
            raise RuntimeError(f"Expected {expected}, received {verdict}")
        verdicts[verdict] += 1
    elapsed = time.perf_counter() - start
    latencies.sort()
    print(json.dumps({
        "calls": count, "seed": seed, "seconds": round(elapsed, 3),
        "calls_per_second": round(count / elapsed), "verdicts": verdicts,
        "p95_ms": round(1000 * latencies[(95 * count + 99) // 100 - 1], 3),
        "python": platform.python_version(), "platform": platform.platform(),
    }, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    demo_cmd = commands.add_parser("demo")
    demo_cmd.add_argument("--scenario", choices=SCENARIO_IDS)
    demo_cmd.add_argument("--late", choices=("revocation", "filler", "missing"), default="revocation",
                          help="Choose the late receipt in the dual-clock scenario")
    audit_cmd = commands.add_parser("audit")
    audit_cmd.add_argument("path", help="UTF-8 JSONL file, or - for stdin")
    replay_cmd = commands.add_parser("replay")
    replay_cmd.add_argument("path", help="Event delivery JSONL file, or - for stdin")
    replay_cmd.add_argument("--db", required=True, help="SQLite decision history path")
    history_cmd = commands.add_parser("history")
    history_cmd.add_argument("call_id")
    history_cmd.add_argument("--db", required=True, help="SQLite decision history path")
    for name, description in (("benchmark", "In-memory snapshot benchmark"),
                              ("bench", "Streaming JSONL benchmark with SQLite WAL spillover")):
        bench_cmd = commands.add_parser(name, help=description)
        bench_cmd.add_argument("--calls", type=int, default=100000, help="number of synthetic calls (default 100000)")
        bench_cmd.add_argument("--seed", type=int, default=42, help="workload random seed (default 42)")
    ui_cmd = commands.add_parser("ui")
    ui_cmd.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    if args.command == "demo":
        scenarios = (args.scenario,) if args.scenario else SCENARIO_IDS
        for scenario_id in scenarios:
            print(json.dumps(run_demo(scenario_id, args.late)))
    elif args.command == "audit":
        if args.path == "-":
            audit(sys.stdin)
        else:
            with open(args.path, encoding="utf-8") as stream:
                audit(stream)
    elif args.command == "replay":
        source = nullcontext(sys.stdin) if args.path == "-" else open(args.path, encoding="utf-8")
        with source as stream, closing(ReplayLog(args.db)) as log:
            for line_number, line in enumerate(stream, start=1):
                try:
                    delivery = json.loads(line)
                    if not isinstance(delivery, dict):
                        raise ValueError("Expected an event delivery object")
                    result = log.ingest(delivery.get("call_id"), delivery.get("event"),
                                        delivery.get("final_seq"))
                except ValueError as error:
                    replay_cmd.exit(2, f"Invalid delivery at line {line_number}: {error}\n")
                print(json.dumps(result))
    elif args.command == "ui":
        if not 0 <= args.port <= 65535:
            ui_cmd.error("port must be between 0 and 65535")
        from .demo_ui import serve

        serve(args.port)
    elif args.command == "history":
        with closing(ReplayLog(args.db)) as log:
            print(json.dumps(log.decision_history(args.call_id), indent=2))
    else:
        if args.calls < 1:
            parser.error("--calls must be positive")
        if args.command == "bench":
            from .stream_benchmark import run

            run(args.calls, args.seed)
        else:
            benchmark(args.calls, args.seed)


if __name__ == "__main__":
    main()

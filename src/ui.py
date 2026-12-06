"""Serve the local replay workbench with the Python standard library."""

import argparse
from contextlib import closing
from datetime import timedelta
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import random
from urllib.parse import parse_qs, urlsplit

from .benchmark import ORIGIN, call_deliveries
from .replay import NANOSECONDS, ReplayLog, timestamp_instant
from .verifier import MIN_CONSENT_CONFIDENCE, review_reason


ROOT = Path(__file__).resolve().parent.parent
STATIC_FILES = {
    "/": ("index.html", "text/html"),
    "/index.html": ("index.html", "text/html"),
    "/app.js": ("app.js", "text/javascript"),
    "/styles.css": ("styles.css", "text/css"),
}
SCENARIOS = {
    "delayed-cancellation": ("cancellation_gap", "Delayed cancellation",
                             "Execution arrives with a missing sequence. The cancellation fills the gap."),
    "late-revocation": ("cancellation_extension", "Late revocation retraction",
                        "A revocation extends a closed trace and retracts an earlier pass."),
    "neutral-gap": ("cancellation_gap", "Neutral late turn",
                    "The missing sequence contains a neutral utterance. The completed call passes."),
    "missing-disclosure": ("missing_disclosure", "Missing disclosure",
                           "The call reaches execution without a matching spoken disclosure."),
    "amount-mismatch": ("amount_minor", "Amount mismatch",
                        "The disclosed amount differs from the amount accepted and applied."),
    "due-date-mismatch": ("due_date", "Due date mismatch",
                          "The disclosed due date differs from the date accepted and applied."),
    "fee-mismatch": ("fee_minor", "Fee mismatch",
                     "The disclosed fee differs from the fee accepted and applied."),
    "low-confidence": ("low_confidence", "Low ASR confidence",
                       "The customer approval falls below the verifier’s confidence threshold."),
    "cutoff": ("cutoff", "Cut-off approval",
               "The customer approval is marked as cut off and routed to a reviewer."),
    "clean": ("clean", "Clean compliant call",
              "The customer approves the exact disclosed terms before execution."),
}
BENCHMARK_COMMANDS = [
    "mkdir -p benchmarks",
    "python -m src.benchmark --calls 100 --seed 42 --sqlite-mode default --out-json benchmarks/default.json",
    "python -m src.benchmark --calls 100 --seed 42 --sqlite-mode wal --out-json benchmarks/wal.json",
]


def scenario_deliveries(scenario_id):
    fixture = SCENARIOS[scenario_id][0]
    deliveries = call_deliveries(1, fixture, ORIGIN, random.Random(42))
    if scenario_id == "neutral-gap":
        deliveries[-1]["event"].update(kind="utterance", actor="customer", text="I have a question.")
        del deliveries[-1]["event"]["action_id"]
    if fixture.startswith("cancellation_"):
        offsets = (5, 9, 13, 22, 58)
    else:
        deliveries.sort(key=lambda delivery: delivery["event"]["seq"])
        offsets = (5, 9, 13, 17)
    for delivery, offset in zip(deliveries, offsets):
        delivery["event"]["ingestion_time"] = (ORIGIN + timedelta(seconds=offset)).isoformat()
    return deliveries


def replay(scenario_id, deliveries, step=None):
    """Run the selected prefix in a fresh engine and expose its as-stored decisions."""
    steps = []
    seen = set()
    latest_clock = None
    with closing(ReplayLog(":memory:")) as log:
        for position, delivery in enumerate(deliveries[:step], 1):
            event = delivery["event"]
            result = log.ingest(scenario_id, event, delivery.get("final_seq"))
            duplicate = event["event_id"] in seen
            seen.add(event["event_id"])
            occurred = timestamp_instant(event["event_time"])
            received = timestamp_instant(event["ingestion_time"])
            out_of_order = not duplicate and latest_clock is not None and occurred < latest_clock
            if latest_clock is None or occurred > latest_clock:
                latest_clock = occurred
            lag = (received[0] - occurred[0]).total_seconds() + (received[1] - occurred[1]) / NANOSECONDS
            steps.append({
                "step": position,
                "event": event,
                "duplicate": duplicate,
                "out_of_order": out_of_order,
                "lag_seconds": lag,
                "review_reason": review_reason(event, log.asr_threshold),
                **result,
            })
        history = log.history(scenario_id)
        return {
            "scenario_id": scenario_id,
            "step": len(steps),
            "total_steps": len(deliveries),
            "asr_threshold": max(log.asr_threshold, MIN_CONSENT_CONFIDENCE),
            "steps": steps,
            "history": history,
            "current_decision": history[-1]["decision"] if history else None,
        }


def shuffle_replay(scenario_id, seed, duplicate):
    original = scenario_deliveries(scenario_id)
    shuffled = original.copy()
    rng = random.Random(seed)
    rng.shuffle(shuffled)
    if shuffled == original:
        shuffled[0], shuffled[1] = shuffled[1], shuffled[0]
    if duplicate:
        index = rng.randrange(len(shuffled))
        shuffled.insert(rng.randint(index + 1, len(shuffled)), shuffled[index])

    baseline = replay(scenario_id, original)
    reordered = replay(scenario_id, shuffled)
    left, right = baseline["current_decision"], reordered["current_decision"]
    return {
        "seed": seed,
        "verdict_matches": left["verdict"] == right["verdict"],
        "evidence_matches": left["evidence"] == right["evidence"],
        "original": baseline,
        "shuffled": reordered,
    }


def benchmark_summary(directory):
    reports = []
    skipped = []
    paths = []
    for path in directory.glob("*.json"):
        try:
            paths.append((path.stat().st_mtime_ns, path))
        except OSError:
            skipped.append(path.name)
    for _, path in sorted(paths, reverse=True):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if (data["sqlite"]["mode"] not in ("default", "wal")
                    or not isinstance(data["headroom"]["loads"], list)
                    or type(data["calls"]) is not int or data["calls"] < 1
                    or type(data["seed"]) is not int):
                raise ValueError("Unexpected benchmark format")
        except (OSError, ValueError, KeyError, TypeError, RecursionError):
            skipped.append(path.name)
        else:
            reports.append({"file": path.name, "report": data})

    defaults = {}
    workloads = {}
    for entry in reports:
        report = entry["report"]
        mode = report["sqlite"]["mode"]
        defaults.setdefault(mode, entry["file"])
        pair = workloads.setdefault((report["calls"], report["seed"]), {})
        pair.setdefault(mode, entry["file"])
    largest_pair = max(
        (workload for workload, pair in workloads.items() if len(pair) == 2),
        key=lambda workload: workload[0], default=None,
    )
    scale_run = max(reports, key=lambda entry: entry["report"]["calls"], default=None)
    return {
        "reports": reports,
        "comparison_defaults": workloads[largest_pair] if largest_pair else defaults,
        "scale_report": scale_run["file"] if scale_run else None,
        "skipped": skipped,
        "commands": BENCHMARK_COMMANDS,
    }


class WorkbenchHandler(BaseHTTPRequestHandler):
    benchmark_directory = ROOT / "benchmarks"

    def respond(self, status, body, content_type):
        self.send_response(status)
        self.send_header("Content-Type", f"{content_type}; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def respond_json(self, body, status=HTTPStatus.OK):
        self.respond(status, json.dumps(body).encode(), "application/json")

    def error_json(self, message, status=HTTPStatus.BAD_REQUEST):
        self.respond_json({"error": message}, status)

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path in STATIC_FILES:
            filename, content_type = STATIC_FILES[url.path]
            try:
                body = (ROOT / "web" / filename).read_bytes()
            except OSError:
                self.error_json("Unable to read static asset", HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            self.respond(HTTPStatus.OK, body, content_type)
        elif url.path == "/api/scenarios":
            self.respond_json({"scenarios": [
                {"id": key, "title": title, "description": description,
                 "total_steps": len(scenario_deliveries(key))}
                for key, (_, title, description) in SCENARIOS.items()
            ]})
        elif url.path == "/api/benchmarks":
            self.respond_json(benchmark_summary(self.benchmark_directory))
        else:
            scenario_id = self.scenario_route(url.path, "replay")
            if scenario_id is None:
                return
            deliveries = scenario_deliveries(scenario_id)
            try:
                step, = parse_qs(url.query, keep_blank_values=True).get("step", [len(deliveries)])
                step = int(step)
                if not 0 <= step <= len(deliveries):
                    raise ValueError
            except ValueError:
                self.error_json(f"step must be an integer from 0 to {len(deliveries)}")
                return
            self.respond_json(replay(scenario_id, deliveries, step))

    def do_POST(self):
        scenario_id = self.scenario_route(urlsplit(self.path).path, "shuffle")
        if scenario_id is None:
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
            if not 0 < length <= 4096:
                raise ValueError
            options = json.loads(self.rfile.read(length))
            seed = options.get("seed")
            duplicate = options.get("duplicate", False)
            if seed is None:
                seed = random.SystemRandom().getrandbits(32)
            if type(seed) is not int or not 0 <= seed < 2**32 or type(duplicate) is not bool:
                raise ValueError
        except (ValueError, AttributeError, RecursionError):
            self.close_connection = True
            self.error_json("Expected a JSON object with an optional 32-bit unsigned seed and boolean duplicate")
            return
        self.respond_json(shuffle_replay(scenario_id, seed, duplicate))

    def scenario_route(self, path, operation):
        parts = path.split("/")
        if len(parts) == 5 and parts[1:3] == ["api", "scenarios"] and parts[4] == operation:
            if parts[3] in SCENARIOS:
                return parts[3]
            self.error_json("Unknown scenario", HTTPStatus.NOT_FOUND)
        else:
            self.error_json("Unknown route", HTTPStatus.NOT_FOUND)
        return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", default=8000, type=int, help="localhost port (default: 8000)")
    args = parser.parse_args()
    if not 0 <= args.port <= 65535:
        parser.error("port must be between 0 and 65535")
    try:
        server = ThreadingHTTPServer(("127.0.0.1", args.port), WorkbenchHandler)
    except OSError as error:
        parser.exit(1, f"workbench: {error}\n")
    with server:
        print(f"Replay & Compliance Audit Workbench: http://127.0.0.1:{server.server_port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()

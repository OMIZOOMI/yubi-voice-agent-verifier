"""Exercise the HTTP handler with real replay and benchmark results."""

from http.client import HTTPResponse
from io import BytesIO
import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from src.benchmark import benchmark
from src.ui import ROOT, WorkbenchHandler, replay, scenario_deliveries, shuffle_replay


NODE = shutil.which("node")


class WorkbenchTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = Path(cls.enterClassContext(TemporaryDirectory()))
        cls.benchmarks = directory / "benchmarks"

        class Handler(WorkbenchHandler):
            benchmark_directory = cls.benchmarks

            def log_message(self, format, *args):
                pass

        cls.handler = Handler

    def api(self, path, options=None, status=200):
        return self.json_request(f"/api/{path}", options, status)

    def json_request(self, path, options=None, status=200):
        # Exercise HTTP parsing and serialization on an in-memory connection.
        method = "GET" if options is None else "POST"
        request = f"{method} {path} HTTP/1.0\r\n".encode()
        body = b"" if options is None else json.dumps(options).encode()
        if body:
            request += f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n".encode()
        reply = BytesIO()
        connection = Mock()
        connection.makefile.return_value = BytesIO(request + b"\r\n" + body)
        connection.sendall.side_effect = reply.write
        self.handler(connection, ("127.0.0.1", 0), None)

        reply.seek(0)
        connection.makefile.return_value = reply
        with HTTPResponse(connection) as response:
            response.begin()
            self.assertEqual(response.status, status)
            self.assertEqual(response.headers.get_content_type(), "application/json")
            return json.loads(response.read())

    def test_scenario_listing(self):
        result = self.api("scenarios")
        scenarios = {scenario["id"]: scenario for scenario in result["scenarios"]}
        self.assertEqual(set(scenarios), {
            "delayed-cancellation", "late-revocation", "neutral-gap", "missing-disclosure",
            "amount-mismatch", "due-date-mismatch", "fee-mismatch", "low-confidence",
            "cutoff", "clean",
        })
        for scenario in scenarios.values():
            self.assertTrue(scenario["title"])
            self.assertGreater(scenario["total_steps"], 0)

    def test_step_history_and_delayed_alert(self):
        endpoint = "scenarios/delayed-cancellation/replay"
        before = self.api(f"{endpoint}?step=0")
        self.assertIsNone(before["current_decision"])
        self.assertEqual(before["steps"], [])
        self.assertEqual(before["history"], [])
        for step in range(1, 6):
            after = self.api(f"{endpoint}?step={step}")
            self.assertEqual(after["step"], step)
            self.assertEqual(after["steps"][:-1], before["steps"])
            self.assertEqual(after["history"][:len(before["history"])], before["history"])
            if step < 5:
                self.assertEqual(after["current_decision"]["verdict"], "insufficient_evidence")
                self.assertFalse(any(row["alerts"] for row in after["history"]))
            before = after

        trigger = after["steps"][-1]
        alert, = trigger["alerts"]
        self.assertTrue(trigger["out_of_order"])
        self.assertEqual(trigger["lag_seconds"], 42)
        self.assertEqual(alert["severity"], "high")
        self.assertEqual(alert["executed_repayment_event_id"], "event-5")
        self.assertEqual(alert["triggering_event_id"], "event-4")
        self.assertTrue(alert["recommended_action"])
        decision = after["current_decision"]
        self.assertEqual(decision["previous_verdict"], "insufficient_evidence")
        self.assertEqual(decision["verdict"], "violation")
        self.assertEqual(decision["supersedes_version"], decision["version"] - 1)
        self.assertIn(4, decision["evidence"][0]["sequences"])
        self.assertIn("event-4", decision["evidence"][0]["event_ids"])

    def test_retraction_and_neutral_alternate(self):
        result = self.api("scenarios/late-revocation/replay")
        self.assertEqual(result["history"][-2]["decision"]["verdict"], "pass")
        self.assertEqual(result["current_decision"]["verdict"], "violation")
        self.assertEqual(result["steps"][-1]["alerts"][0]["previous_verdict"], "pass")
        result = self.api("scenarios/neutral-gap/replay")
        self.assertEqual(result["current_decision"]["previous_verdict"], "insufficient_evidence")
        self.assertEqual(result["current_decision"]["verdict"], "pass")
        self.assertEqual(result["steps"][-1]["alerts"], [])

    def test_disclosure_violations_review_flags_and_clean_pass(self):
        for scenario in ("missing-disclosure", "amount-mismatch", "due-date-mismatch", "fee-mismatch"):
            with self.subTest(scenario=scenario):
                decision = self.api(f"scenarios/{scenario}/replay")["current_decision"]
                self.assertEqual(decision["verdict"], "violation")
                self.assertIn("disclosure_before_consent", [item["rule"] for item in decision["evidence"]])

        for scenario, reason in (("low-confidence", "LOW_ASR_CONFIDENCE"), ("cutoff", "cutoff")):
            result = self.api(f"scenarios/{scenario}/replay")
            review, = [item for item in result["current_decision"]["evidence"]
                       if item["rule"] == "human_review_required"]
            self.assertEqual(result["current_decision"]["verdict"], "insufficient_evidence")
            self.assertEqual(review["reason_code"], reason)
            self.assertEqual(review["event_ids"], ["event-3"])
            self.assertEqual(result["steps"][2]["review_reason"], reason)
        self.assertEqual(self.api("scenarios/clean/replay")["current_decision"]["verdict"], "pass")

    def test_shuffled_replays_converge_and_ignore_duplicate(self):
        for scenario in self.api("scenarios")["scenarios"]:
            for seed in (0, 1, 42):
                opts = {"duplicate": True, "seed": seed}
                with self.subTest(scenario=scenario["id"], seed=seed):
                    result = self.api(f"scenarios/{scenario['id']}/shuffle", opts)
                    self.assertEqual(result["seed"], seed)
                    self.assertTrue(result["verdict_matches"])
                    self.assertTrue(result["evidence_matches"])
                    original, shuffled = result["original"], result["shuffled"]
                    original_events = {step["event"]["event_id"]: step["event"] for step in original["steps"]}
                    for step in shuffled["steps"]:
                        self.assertEqual(step["event"], original_events[step["event"]["event_id"]])
                    unique_ids = [step["event"]["event_id"] for step in shuffled["steps"] if not step["duplicate"]]
                    self.assertNotEqual(unique_ids, [step["event"]["event_id"] for step in original["steps"]])
                    duplicate, = [step for step in shuffled["steps"] if step["duplicate"]]
                    self.assertEqual((duplicate["decision"], duplicate["alerts"]), (None, []))
        endpoint = "scenarios/late-revocation/shuffle"
        self.assertEqual(self.api(endpoint, {"seed": 0}), self.api(endpoint, {"seed": 0}))
        generated = self.api(endpoint, {})
        self.assertIsInstance(generated["seed"], int)
        self.assertFalse(any(row["duplicate"] for row in generated["shuffled"]["steps"]))

    def test_shuffle_preserves_entire_envelopes_with_stale_and_duplicate_closures(self):
        scenario = "late-revocation"
        original = scenario_deliveries(scenario)
        by_id = {row["event"]["event_id"]: row for row in original}
        closures = set()
        for seed in range(20):
            with patch("src.ui.replay", wraps=replay) as run:
                result = shuffle_replay(scenario, seed, duplicate=True)
                transmitted = run.call_args_list[1].args[1]
                self.assertEqual(len(transmitted), len(original) + 1)
                for row in transmitted:
                    self.assertEqual(row, by_id[row["event"]["event_id"]])
                closures.add(tuple(row["final_seq"] for row in transmitted if "final_seq" in row))
                self.assertTrue(result["verdict_matches"] and result["evidence_matches"])
        self.assertTrue(any(order.index(5) < order.index(4) for order in closures))
        self.assertTrue(any(len(order) == 3 for order in closures))

    def test_out_of_order_badge_compares_exact_instants_across_offsets(self):
        deliveries = scenario_deliveries("clean")
        timestamps = (
            "2026-01-01T08:30:00.123456500+05:30",
            "2026-01-01T03:00:00.123456900Z",
            "2026-01-01T08:30:00.123456100+05:30",
            "2026-01-01T04:00:00.123456900+01:00",
        )
        for row, timestamp in zip(deliveries, timestamps):
            row["event"]["event_time"] = timestamp
        result = replay("clean", deliveries)
        self.assertEqual([row["out_of_order"] for row in result["steps"]], [False, False, True, False])

    def test_benchmark_summary_from_saved_reports_and_empty_directory(self):
        before = self.api("benchmarks")
        self.assertEqual(before["reports"], [])
        self.assertIn("-m src.benchmark", before["commands"][1])

        self.benchmarks.mkdir()
        for mode in ("default", "wal"):
            report = benchmark(3, 42, self.benchmarks / f"{mode}.sqlite",
                               self.benchmarks / "stream.jsonl", mode)
            (self.benchmarks / f"{mode}.json").write_text(json.dumps(report), encoding="utf-8")
        (self.benchmarks / "broken.json").write_text("{bad", encoding="utf-8")
        summary = self.api("benchmarks")
        self.assertEqual(summary["skipped"], ["broken.json"])
        self.assertEqual({row["file"] for row in summary["reports"]}, {"default.json", "wal.json"})
        for row in summary["reports"]:
            report = row["report"]
            self.assertEqual(report["sqlite"]["mode"] + ".json", row["file"])
            self.assertEqual(report["calls"], 3)
            self.assertGreater(report["delivery_latency_ms"]["p99"], 0)
            self.assertGreater(report["process_peak_rss_bytes"], 0)
            self.assertEqual([load["burst_multiplier"] for load in report["headroom"]["loads"]], [1, 5, 10])

    def test_invalid_routes_parameters_and_options(self):
        self.api("scenarios/missing/replay", status=404)
        self.api("scenarios/delayed-cancellation/replay?step=6", status=400)
        self.api("scenarios/clean/replay?step=1&step=2", status=400)
        self.api("scenarios/clean/shuffle", {"duplicate": 1}, status=400)
        self.api("scenarios/clean/shuffle", {"seed": -1}, status=400)
        self.api("scenarios/clean/shuffle", [], status=400)

    def test_benchmark_defaults_use_largest_equal_workload_and_show_scale_run(self):
        with TemporaryDirectory() as folder:
            directory = Path(folder)
            workloads = (
                ("default", 5000, 42), ("wal", 5000, 42),
                ("default", 100, 42), ("wal", 100, 42),
                ("default", 100000, 43), ("wal", 100000, 42),
            )
            for mtime, (mode, calls, seed) in enumerate(workloads, 1):
                path = directory / f"{mode}-{calls}.json"
                path.write_text(json.dumps({
                    "calls": calls, "seed": seed, "sqlite": {"mode": mode},
                    "headroom": {"loads": []},
                }), encoding="utf-8")
                os.utime(path, (mtime, mtime))
            with patch.object(self.handler, "benchmark_directory", directory):
                result = self.api("benchmarks")
        self.assertEqual(result["comparison_defaults"], {
            "default": "default-5000.json", "wal": "wal-5000.json",
        })
        self.assertEqual(result["scale_report"], "wal-100000.json")

    def test_unreadable_static_asset_returns_json_500(self):
        with patch.object(Path, "read_bytes", side_effect=PermissionError("private file path")):
            result = self.json_request("/app.js", status=500)
        self.assertEqual(result, {"error": "Unable to read static asset"})

    @unittest.skipUnless(NODE, "Node.js is needed to exercise the browser script")
    def test_browser_benchmark_warning_and_http_error_fallback(self):
        result = subprocess.run([NODE, "-"], cwd=ROOT, input=r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");

class Element {
  constructor(tag) {
    this.tag = tag;
    this.children = [];
    this.selectedIndex = 0;
  }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  setAttribute(name, value) { this[name] = value; }
  addEventListener(name, action) { this[name] = action; }
  querySelectorAll() { return []; }
  get text() { return this.children.map((child) => child.text ?? child).join(" "); }
  find(tag) {
    return [this, ...this.children.filter(child => child instanceof Element)
      .flatMap(child => child.find(tag))].filter(element => element.tag === tag);
  }
}

const elements = new Map();
const document = {
  createElement: tag => new Element(tag),
  getElementById(id) {
    if (!elements.has(id)) elements.set(id, new Element("div"));
    return elements.get(id);
  },
  querySelectorAll: () => [],
};
const context = vm.createContext({ document, fetch: () => new Promise(() => {}) });
vm.runInContext(fs.readFileSync("web/app.js", "utf8"), context);
const report = (file, mode, calls, seed) => ({ file, report: {
  calls, seed, sqlite: { mode }, headroom: { loads: [] },
  timing_traced: false, deliveries_processed: 20,
  delivery_latency_ms: { p50: 0.123456789, p95: 0.123456789, p99: 0.123456789 },
} });
context.renderBenchmarks({
  reports: [report("scale", "wal", 100000, 42), report("different-seed", "wal", 5000, 43),
    report("default-pair", "default", 5000, 42), report("wal-pair", "wal", 5000, 42)],
  comparison_defaults: { default: "default-pair", wal: "wal-pair" },
  scale_report: "scale", skipped: [],
});
const content = document.getElementById("benchmark-content");
const [left, right] = content.find("select");
assert.equal(left.children[left.selectedIndex].text, "default-pair");
assert.equal(right.children[right.selectedIndex].text, "wal-pair");
assert.match(content.text, /Largest scale run.*100,000 calls/);
assert.match(content.text, /20 samples.*p50 0\.123 ms/);
assert.doesNotMatch(content.text, /Unequal comparison|0\.123456789/);
right.selectedIndex = 0;
right.change();
assert.match(content.text, /Unequal comparison: 5,000 calls vs 100,000 calls/);
right.selectedIndex = 1;
right.change();
assert.match(content.text, /Unequal comparison: 5,000 calls vs 5,000 calls · seeds 42 vs 43/);
right.selectedIndex = 2;
right.change();
assert.doesNotMatch(content.text, /Unequal comparison/);

(async () => {
  context.fetch = async () => new Response("<html>error</html>", { status: 502, statusText: "Bad Gateway" });
  await assert.rejects(context.request("/test"), { message: "502 Bad Gateway" });
  context.fetch = async () => new Response('{"error":"Unavailable"}', { status: 500 });
  await assert.rejects(context.request("/test"), { message: "500 · Unavailable" });
})().catch(error => { console.error(error); process.exitCode = 1; });
""", text=True, capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)

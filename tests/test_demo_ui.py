import json
from threading import Thread
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from src.demo_scenarios import SCENARIO_IDS
from src.demo_ui import DemoServer


class DemoUITests(unittest.TestCase):
    def test_dual_clock_branches_over_http(self):
        try:
            server = DemoServer(port=0)
        except PermissionError:
            self.skipTest("Local socket binding is disabled in this environment")
        with server:
            worker = Thread(target=server.serve_forever)
            worker.start()
            try:
                self.check_branches(f"http://127.0.0.1:{server.server_port}")
            finally:
                server.shutdown()
                worker.join()

    def check_branches(self, origin):
        def get_json(path, method="GET"):
            with urlopen(Request(origin + path, method=method), timeout=3) as response:
                return json.load(response)

        with urlopen(origin, timeout=3) as page:
            self.assertIn(b"Event-Time Timeline", page.read())
        self.assertEqual([row["id"] for row in get_json("/api/scenarios")["scenarios"]], list(SCENARIO_IDS))
        for branch, verdict, remediation in (
            ("revocation", "violation", "REMEDIATION_REQUIRED: REVERSAL_ALERT"),
            ("filler", "pass", None),
        ):
            with self.subTest(branch=branch):
                initial = get_json("/api/sessions/dual-clock", "POST")
                first = initial["current_decision"]
                self.assertEqual((first["version"], first["verdict"]), (1, "insufficient_evidence"))
                self.assertEqual(initial["missing_sequences"], [3])
                path = f"/api/sessions/{initial['session_id']}/{branch}"
                after = get_json(path, "POST")
                next_record = after["current_decision"]
                self.assertEqual(after["history"], [first, next_record])
                self.assertEqual(next_record["supersedes_decision_id"], first["decision_id"])
                self.assertEqual(next_record["triggered_by_event_id"], "event-3")
                self.assertEqual((next_record["version"], next_record["verdict"]), (2, verdict))
                self.assertEqual(next_record["remediation_action"], remediation)
                self.assertEqual(after["missing_sequences"], [])
                self.assertEqual([item["seq"] for item in after["event_timeline"]], [1, 2, 3, 4])
                self.assertEqual([item["seq"] for item in after["ingestion_log"]], [1, 2, 4, 3])
                self.assertTrue(after["ingestion_log"][-1]["late"])
                with self.assertRaises(HTTPError) as rejected:
                    get_json(path, "POST")
                self.assertEqual(rejected.exception.code, 409)

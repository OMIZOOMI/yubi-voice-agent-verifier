"""Local HTTP interface for the shared replay demonstrations."""

from contextlib import closing
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
from urllib.parse import urlsplit
from uuid import uuid4

from .demo_scenarios import SCENARIO_IDS, load_scenario
from .replay import ReplayLog, timestamp_instant
from .ui import ROOT, WorkbenchHandler


ASSETS = {"/": ("replay.html", "text/html"), "/replay.css": ("replay.css", "text/css"),
          "/replay.js": ("replay.js", "text/javascript")}
TITLES = dict(zip(SCENARIO_IDS, ("Core Dual-Clock Replay", "Low ASR Confidence Escalation",
                                "RBI Calling-Window Violation", "OTP / Spoken PII Solicitation")))


class DemoHandler(WorkbenchHandler):
    def do_GET(self):
        path = urlsplit(self.path).path
        if path in ASSETS:
            name, content_type = ASSETS[path]
            self.respond(200, (ROOT / "web" / name).read_bytes(), content_type)
        elif path == "/api/scenarios":
            self.respond_json({"scenarios": [{"id": key, "title": TITLES[key]} for key in SCENARIO_IDS]})
        else:
            self.error_json("Unknown route", 404)

    def do_POST(self):
        parts = urlsplit(self.path).path.strip("/").split("/")
        if len(parts) == 3 and parts[:2] == ["api", "sessions"] and parts[2] in SCENARIO_IDS:
            scenario = load_scenario(parts[2])
            session = self.server.directory / f"{parts[2]}_{uuid4().hex}.sqlite"
            with closing(ReplayLog(session)) as log:
                log.ingest_snapshot(scenario["call_id"], scenario["initial_events"], scenario["final_seq"])
                self.respond_json(session_state(log, scenario, session.stem))
            return
        if len(parts) == 4 and parts[:2] == ["api", "sessions"]:
            key, _, token = parts[2].rpartition("_")
            if key in SCENARIO_IDS and len(token) == 32 and all(c in "0123456789abcdef" for c in token):
                session = self.server.directory / f"{parts[2]}.sqlite"
                if session.is_file():
                    self.inject(session, load_scenario(key), parts[3])
                    return
        self.error_json("Unknown route", 404)

    def inject(self, session, scenario, branch):
        event = scenario["late_events"].get(branch)
        if event is None:
            self.error_json("Unknown late event", 404)
            return
        with self.server.session_lock, closing(ReplayLog(session)) as log:
            if len(log.decision_history(scenario["call_id"])) > 1:
                self.error_json("Reset the scenario to choose another late event", 409)
                return
            log.ingest(scenario["call_id"], event)
            self.respond_json(session_state(log, scenario, session.stem))


def event_position(event):
    return timestamp_instant(event["event_time"]), event["seq"]


def session_state(log, scenario, session_id):
    call_id = scenario["call_id"]
    events = [json.loads(row[0]) for row in log.connection.execute(
        "SELECT event FROM deliveries WHERE call_id = ? ORDER BY position", (call_id,)
    )]
    watermark = None
    for event in events:
        position = event_position(event)
        event["late"] = watermark is not None and position < watermark
        watermark = position if watermark is None else max(watermark, position)

    present = {event["seq"] for event in events}
    history = log.decision_history(call_id)
    return {
        "session_id": session_id,
        "event_timeline": sorted(events, key=event_position),
        "ingestion_log": events,
        "missing_sequences": sorted(set(range(1, scenario["final_seq"] + 1)) - present),
        "history": history,
        "current_decision": history[-1],
        "late_choices": list(scenario["late_events"]) if len(history) == 1 else [],
    }


class DemoServer(ThreadingHTTPServer):
    def __init__(self, port=8000):
        self.session_lock = Lock()
        super().__init__(("127.0.0.1", port), DemoHandler)
        self.sessions = TemporaryDirectory()
        self.directory = Path(self.sessions.name)

    def server_close(self):
        super().server_close()
        if hasattr(self, "sessions"):
            self.sessions.cleanup()


def serve(port):
    with DemoServer(port) as server:
        print(f"Replay workbench: http://127.0.0.1:{server.server_port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass

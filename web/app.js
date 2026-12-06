"use strict";

const byId = (id) => document.getElementById(id);
const verdictNames = {
  pass: "Pass",
  violation: "Violation",
  insufficient_evidence: "Insufficient evidence",
};
const verdictName = (verdict) => verdictNames[verdict] ?? "Pending";
const eventNames = {
  applied: "Repayment executed",
  approval: "Customer approval",
  disclosure: "Terms disclosed",
  proposal: "Repayment proposed",
  revocation: "Approval revoked",
  utterance: "Neutral utterance",
};
let scenarios = [];
let activeScenario;
let run;
let step = 0;
let selection = null;
let playback = null;
let loadTicket = 0;
let shuffleTicket = 0;
let benchmarkData;

function node(tag, className, ...children) {
  const element = document.createElement(tag);
  if (className) element.className = className;
  for (const child of children) {
    if (child !== null && child !== undefined) element.append(child);
  }
  return element;
}

function button(text, action, className) {
  const element = node("button", className, text);
  element.type = "button";
  element.addEventListener("click", action);
  return element;
}

const badge = (label, tone) => node("span", tone ? `badge ${tone}` : "badge", label);
const verdictBadge = (verdict) => badge(verdictName(verdict), verdict);

function timestamp(value) {
  const time = node("time", "", value.slice(11, 19));
  time.dateTime = value;
  time.title = value;
  return time;
}

async function request(url, options) {
  const response = await fetch(url, options);
  if (!response.ok) {
    const status = [response.status, response.statusText].filter(Boolean).join(" ");
    const body = await response.json().catch(() => null);
    throw new Error(body?.error ? `${status} · ${body.error}` : status);
  }
  return response.json();
}

function showError(error) {
  byId("error").textContent = error ? error.message : "";
  byId("error").hidden = !error;
}

function stopPlayback() {
  clearInterval(playback);
  playback = null;
  byId("play").textContent = "Play";
}

function setStep(value, focusTick = false) {
  step = value;
  selection = null;
  if (step === run.total_steps) stopPlayback();
  render();
  if (focusTick) byId("step-ticks").children[step].focus();
}

function select(eventId, version, focusTarget) {
  selection = { eventId, version };
  render();
  if (focusTarget) byId(focusTarget)?.focus();
}

function findingIncludes(finding, event) {
  return finding.event_ids.includes(event.event_id) || finding.sequences.includes(event.seq);
}

function findingsList(findings, event) {
  const list = node("ul", "findings");
  for (const finding of findings) {
    const linked = event && findingIncludes(finding, event);
    list.append(node("li", linked ? "finding linked" : "finding",
      node("strong", "mono", finding.rule),
      verdictBadge(finding.outcome),
      node("div", "", finding.reason),
      finding.reason_code && node("code", "", finding.reason_code),
      node("span", "quiet",
        `Seq ${finding.sequences.join(", ") || "—"} · IDs ${finding.event_ids.join(", ") || "—"}`),
    ));
  }
  return list;
}

function renderAlerts(delivered) {
  const container = byId("alerts");
  container.replaceChildren();
  for (const row of delivered) {
    for (const alert of row.alerts) {
      const trigger = button(alert.triggering_event_id,
        () => select(alert.triggering_event_id, null, `event-${row.step}`), "mono");
      container.append(node("article", "alert-item",
        node("strong", "", "Remediation required"), badge(alert.severity.toUpperCase(), "violation"),
        node("p", "", `${verdictName(alert.previous_verdict)} → ${verdictName(alert.new_verdict)} · Step ${row.step}`),
        node("p", "", "Executed repayment ", node("code", "", alert.executed_repayment_event_id),
          " · Trigger ", trigger),
        node("p", "", alert.recommended_action),
      ));
    }
  }
}

function renderTimeline(delivered, selectedDecision) {
  const body = byId("timeline-body");
  body.replaceChildren();
  if (!delivered.length) {
    const empty = node("td", "empty quiet", "Awaiting the first delivery.");
    empty.colSpan = 5;
    body.append(node("tr", "", empty));
  }
  for (const row of delivered) {
    const event = row.event;
    const linked = selection?.eventId === event.event_id ||
      selectedDecision?.triggering_event_id === event.event_id ||
      selectedDecision?.evidence.some((finding) => findingIncludes(finding, event));
    const flags = node("div", "flags");
    if (row.alerts.length) flags.append(badge("Alert trigger", "violation"));
    if (row.out_of_order) flags.append(badge("Out of order", "warn"));
    if (row.duplicate) flags.append(badge("Duplicate"));
    if (row.review_reason) flags.append(badge("Human review", "warn"));
    const eventButton = button(eventNames[event.kind],
      () => select(event.event_id, null, `event-${row.step}`));
    eventButton.id = `event-${row.step}`;
    eventButton.setAttribute("aria-pressed", String(selection?.eventId === event.event_id));
    const classes = ["timeline-row"];
    if (row.step === step) classes.push("current");
    if (linked) classes.push("linked");
    if (row.alerts.length) classes.push("trigger");
    const lag = row.lag_seconds;
    const lagLabel = lag > 0 ? `+${lag}s late` : `${lag}s`;
    body.append(node("tr", classes.join(" "),
      node("td", "mono", String(row.step)),
      node("td", "", eventButton, node("span", "quiet mono", `${event.event_id} · #${event.seq}`), flags),
      node("td", "", timestamp(event.event_time)),
      node("td", "", timestamp(event.ingestion_time)),
      node("td", "mono", lagLabel),
    ));
  }
}

function renderDetail(selectedRow, selectedDecision) {
  const detail = byId("event-detail");
  if (selectedDecision) {
    const ids = [...new Set(selectedDecision.evidence.flatMap((finding) => finding.event_ids))];
    detail.textContent = `v${selectedDecision.version} · Trigger ${selectedDecision.triggering_event_id} · Evidence IDs ${ids.join(", ") || "—"}`;
    return;
  }
  if (!selectedRow) {
    detail.textContent = "Select an event to inspect its details and linked decisions.";
    return;
  }
  const { event, review_reason: reason } = selectedRow;
  detail.replaceChildren(node("p", "",
    node("code", "", `${event.event_id} · sequence ${event.seq}`), " · ", event.actor.replaceAll("_", " ")));
  if (event.kind !== "applied") {
    detail.append(node("p", "", `ASR confidence ${(event.asr_confidence ?? 1).toFixed(2)} · Turn status ${event.turn_status ?? "complete"}`,
      reason ? ` · Human review: ${reason} (confidence threshold ${run.asr_threshold})` : ""));
  }
  if (event.terms) {
    const { amount_minor, due_date, fee_minor = 0 } = event.terms;
    detail.append(node("p", "", node("code", "", `amount_minor ${amount_minor} · due_date ${due_date} · fee_minor ${fee_minor}`)));
  }
}

function renderLedger(history, event) {
  const ledger = byId("ledger");
  ledger.replaceChildren();
  if (!history.length) ledger.append(node("p", "empty", "No decisions at this step."));
  for (const { decision } of [...history].reverse()) {
    const { version, supersedes_version: prior, previous_verdict: previous, verdict, triggering_event_id: trigger, evidence } = decision;
    const linked = event && (trigger === event.event_id || evidence.some((finding) => findingIncludes(finding, event)));
    const selected = selection?.version === version;
    const versionButton = button(`v${version}`, () => select(null, version, `version-${version}`), "ledger-button mono");
    versionButton.id = `version-${version}`;
    versionButton.setAttribute("aria-pressed", String(selected));
    ledger.append(node("article", linked || selected ? "ledger-entry linked" : "ledger-entry",
      node("header", "", versionButton, verdictBadge(previous), "→", verdictBadge(verdict)),
      node("p", "meta mono", `Supersedes ${prior ? `v${prior}` : "—"} · Trigger ${trigger}`),
      evidence.length ? findingsList(evidence, event) : node("p", "meta", "No rule findings."),
    ));
  }
}

function render() {
  const delivered = run.steps.slice(0, step);
  const history = delivered.filter((row) => row.decision);
  const current = history.at(-1)?.decision;
  const selectedDecision = history.find((row) => row.decision.version === selection?.version)?.decision;
  const selectedRow = delivered.find((row) => row.event.event_id === selection?.eventId);
  const status = byId("verdict");
  const review = current?.evidence.some((finding) => finding.rule === "human_review_required");
  status.className = current ? `badge ${current.verdict}` : "badge";
  status.textContent = verdictName(current?.verdict) + (review ? " · Human review" : "");
  byId("step-output").value = `Step ${step} / ${run.total_steps}`;
  const scrubber = byId("scrubber");
  scrubber.value = step;
  scrubber.setAttribute("aria-valuetext", `Step ${step} of ${run.total_steps}`);
  Array.from(byId("step-ticks").children).forEach((tick, index) => {
    if (index === step) tick.setAttribute("aria-current", "step");
    else tick.removeAttribute("aria-current");
  });
  byId("play").disabled = false;
  byId("previous").disabled = step === 0;
  byId("reset").disabled = step === 0;
  byId("next").disabled = step === run.total_steps;
  byId("delivery-count").textContent = `${step} / ${run.total_steps} deliveries`;
  byId("decision-count").textContent = `${history.length} ${history.length === 1 ? "version" : "versions"}`;
  renderAlerts(delivered);
  renderTimeline(delivered, selectedDecision);
  renderDetail(selectedRow, selectedDecision);
  renderLedger(history, selectedRow?.event);
}

async function loadScenario(scenario, initialStep = 1) {
  const ticket = ++loadTicket;
  shuffleTicket++;
  stopPlayback();
  showError(null);
  byId("shuffle").disabled = true;
  byId("comparison").replaceChildren();
  try {
    const next = await request(`/api/scenarios/${scenario.id}/replay`);
    if (ticket !== loadTicket) return;
    activeScenario = scenario;
    run = next;
    byId("scenario-title").textContent = scenario.title;
    byId("scenario-description").textContent = scenario.description;
    for (const item of byId("scenarios").children) {
      if (item.dataset.scenario === scenario.id) item.setAttribute("aria-current", "true");
      else item.removeAttribute("aria-current");
    }
    const scrubber = byId("scrubber");
    scrubber.max = run.total_steps;
    scrubber.disabled = false;
    byId("step-ticks").replaceChildren(...Array.from({ length: run.total_steps + 1 }, (_, index) => {
      const tick = button(String(index), () => { stopPlayback(); setStep(index, true); });
      tick.setAttribute("aria-label", `Go to step ${index}`);
      return tick;
    }));
    byId("shuffle").disabled = false;
    setStep(initialStep);
  } catch (error) {
    if (ticket !== loadTicket) return;
    byId("shuffle").disabled = !activeScenario;
    showError(error);
  }
}

function orderColumn(title, result) {
  const final = result.current_decision;
  const order = node("ol", "order mono");
  for (const row of result.steps) {
    order.append(node("li", "", row.event.event_id,
      row.duplicate ? " · duplicate" : "",
      row.decision ? ` · v${row.decision.version} ${verdictName(row.decision.verdict)}` : "",
    ));
  }
  return node("div", "", node("h2", "", title), verdictBadge(final.verdict), order, findingsList(final.evidence));
}

async function shuffle() {
  const scenario = activeScenario;
  const ticket = ++shuffleTicket;
  const trigger = byId("shuffle");
  const panel = byId("comparison");
  trigger.disabled = true;
  showError(null);
  panel.replaceChildren(node("p", "comparison-note", "Replaying shuffled deliveries…"));
  try {
    const result = await request(`/api/scenarios/${scenario.id}/shuffle`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ duplicate: byId("duplicate").checked }),
    });
    if (ticket !== shuffleTicket) return;
    const matches = result.verdict_matches && result.evidence_matches;
    panel.replaceChildren(
      node("p", "comparison-note", badge(matches ? "Converged" : "Diverged", matches ? "pass" : "violation"),
        ` Verdict ${result.verdict_matches ? "matches" : "differs"} · Rule evidence ${result.evidence_matches ? "matches" : "differs"} · Seed `,
        node("code", "", String(result.seed))),
      node("div", "comparison-grid", orderColumn("Original arrival", result.original), orderColumn("Shuffled arrival", result.shuffled)),
    );
  } catch (error) {
    if (ticket === shuffleTicket) {
      panel.replaceChildren();
      showError(error);
    }
  } finally {
    if (ticket === shuffleTicket) trigger.disabled = false;
  }
}

const number = (value, digits = 0) => Number.isFinite(value) ? value.toLocaleString("en", {
  maximumFractionDigits: digits,
}) : "—";
const unit = (value, suffix, digits = 2) => Number.isFinite(value) ? `${number(value, digits)}${suffix}` : "—";
const timingLabel = (report) => {
  if (report.timing_traced === false) return "Untraced";
  return Number.isFinite(report.tracemalloc_peak_bytes) ? "Traced (legacy report)" : "—";
};

function metricTable(headers, groups) {
  const head = node("tr", "", ...headers.map((label) => {
    const cell = node("th", "", label);
    cell.scope = "col";
    return cell;
  }));
  const rows = groups.map(([label, ...values]) => {
    const heading = node("th", "", label);
    heading.scope = "row";
    return node("tr", "", heading, ...values.map((value) => node("td", "mono", value)));
  });
  return node("div", "table-scroll", node("table", "", node("thead", "", head), node("tbody", "", ...rows)));
}

function benchmarkCard(title, subtitle, body) {
  return node("section", "card",
    node("div", "card-heading", node("div", "", node("h2", "", title), subtitle && node("p", "", subtitle))),
    body);
}

function renderBenchmarks(data) {
  const container = byId("benchmark-content");
  const summary = node("div");
  const warning = node("div", "flags");
  warning.setAttribute("role", "status");
  const labels = ["Metric", "Default", "WAL"];
  const modes = ["default", "wal"];
  const selectors = modes.map((mode) => {
    const runs = data.reports.filter(({ report }) => report.sqlite.mode === mode);
    if (!runs.length) return null;
    const selectRun = node("select");
    selectRun.setAttribute("aria-label", mode === "wal" ? "WAL report" : "Default report");
    runs.forEach(({ file }, index) => {
      const option = node("option", "", file);
      option.value = index;
      selectRun.append(option);
    });
    const preferred = runs.findIndex(({ file }) => file === data.comparison_defaults[mode]);
    if (preferred >= 0) selectRun.selectedIndex = preferred;
    selectRun.addEventListener("change", update);
    return { runs, selectRun };
  });

  function update() {
    const reports = selectors.map((item) => item?.runs[item.selectRun.selectedIndex]?.report);
    const [left, right] = reports;
    warning.replaceChildren();
    if (left && right && (left.calls !== right.calls || left.seed !== right.seed)) {
      const seeds = left.seed === right.seed ? "" : ` · seeds ${number(left.seed)} vs ${number(right.seed)}`;
      warning.append(badge(`Unequal comparison: ${number(left.calls)} calls vs ${number(right.calls)} calls${seeds}`, "warn"));
    }
    const row = (label, format) => [label, ...reports.map((report) => report ? format(report) : "—")];
    const latency = [
      ["All deliveries", "delivery_latency_ms", "deliveries_processed"],
      ["Committed deliveries", "committed_deliveries_latency_ms", "committed_deliveries_count"],
      ["Duplicate no-op deliveries", "duplicate_noop_deliveries_latency_ms", "duplicate_noop_deliveries_count"],
      ["First durable decision (includes provisional)", "first_durable_decision_latency_ms", "first_durable_decision_count"],
      ["Late cancellation revision", "late_cancellation_revision_latency_ms", "late_cancellation_revision_count"],
    ].map(([label, key, count]) => row(label, (report) => {
      const values = report[key] ?? (key === "first_durable_decision_latency_ms"
        ? report.first_durable_verdict_latency_ms : undefined);
      const samples = report[count] ?? (count === "first_durable_decision_count"
        ? report.first_durable_verdict_count : undefined);
      if (!values) return "—";
      const stats = ["p50", "p95", "p99"].map((p) => `${p} ${unit(values[p], " ms", 3)}`);
      const note = key === "late_cancellation_revision_latency_ms" && Number.isFinite(report.tracemalloc_peak_bytes)
        ? " (alert-triggering only)" : "";
      return node("div", "", `${number(samples)} samples${note}`, node("div", "", stats.join(" · ")));
    }));
    const mib = (bytes) => unit(bytes / 1048576, " MiB");
    const headroom = [1, 5, 10].map((burst) =>
      row(`${burst}× load`, (report) => {
        const load = report.headroom.loads.find((item) => item?.burst_multiplier === burst);
        return load ? `${unit(load.throughput_headroom_multiple, "×")} at ${unit(load.required_calls_per_second, " calls/s")}` : "—";
      }));
    summary.replaceChildren(
      benchmarkCard("Throughput & peak memory", "", metricTable(labels, [
        row("Workload", (report) => `${number(report.calls)} calls · seed ${number(report.seed)}`),
        row("SQLite journal mode", (report) => report.sqlite.journal_mode ?? "—"),
        row("Replay timing", timingLabel),
        row("Calls per second", (report) => number(report.calls_per_second, 1)),
        row("Deliveries per second", (report) => number(report.deliveries_per_second, 1)),
        row("Process high-water RSS through replay", (report) => mib(report.process_peak_rss_bytes)),
        row("Main database before close", (report) => mib(report.sqlite.main_db_bytes_before_close)),
        row("WAL before close", (report) => mib(report.sqlite.wal_bytes_before_close ?? report.sqlite.wal_bytes_at_end_of_replay)),
        row("Database after close", (report) => unit(report.sqlite.db_size_after_close_mb ?? report.sqlite.database_size_mb, " MB")),
      ])),
      benchmarkCard("Latency distribution", "JSONL read, decode, and replay in milliseconds", metricTable(labels, latency)),
      benchmarkCard("100k calls/day burst headroom", "08:00–19:00 IST · 11-hour RBI window load model", metricTable(
        ["Burst", "Default", "WAL"], headroom)),
    );
  }

  container.replaceChildren();
  if (data.reports.length) {
    const sources = modes.map((mode, index) => [mode === "wal" ? "WAL" : "Default",
      selectors[index]?.selectRun ?? "No saved report"]);
    const scale = data.reports.find(({ file }) => file === data.scale_report);
    if (scale) {
      const { report } = scale;
      container.append(benchmarkCard("Largest scale run", scale.file,
        metricTable(["Workload", "SQLite mode", "Throughput", "Replay timing"], [[
          `${number(report.calls)} calls · seed ${number(report.seed)}`,
          report.sqlite.mode === "wal" ? "WAL" : "Default",
          unit(report.calls_per_second, " calls/s"),
          timingLabel(report),
        ]])));
    }
    container.append(benchmarkCard("Saved reports", "Select reports from benchmarks/*.json.",
      node("div", "", metricTable(["Mode", "Report"], sources), warning)));
    container.append(summary);
    update();
  }
  if (selectors.some((item) => !item) || data.skipped.length) {
    container.append(benchmarkCard("Load benchmark results", data.skipped.length ? `Skipped files: ${data.skipped.join(", ")}` : "",
      node("div", "detail",
        node("p", "", "Run the benchmark from the project root, then reload this page."),
        node("pre", "", data.commands.join("\n")),
      )));
  }
}

async function changeView(view) {
  stopPlayback();
  showError(null);
  for (const tab of document.querySelectorAll("[data-view]")) {
    tab.setAttribute("aria-pressed", String(tab.dataset.view === view));
  }
  byId("replay-view").hidden = view !== "replay";
  byId("benchmark-view").hidden = view !== "benchmark";
  if (view === "benchmark" && !benchmarkData) {
    byId("benchmark-content").textContent = "Loading benchmark results…";
    try {
      benchmarkData = await request("/api/benchmarks");
      renderBenchmarks(benchmarkData);
    } catch (error) {
      byId("benchmark-content").textContent = "";
      if (!byId("benchmark-view").hidden) showError(error);
    }
  }
}

for (const control of byId("playback-controls").querySelectorAll("button")) control.disabled = true;
byId("scrubber").addEventListener("input", (event) => {
  stopPlayback();
  setStep(Number(event.target.value));
});
byId("reset").addEventListener("click", () => { stopPlayback(); setStep(0); });
byId("previous").addEventListener("click", () => { stopPlayback(); setStep(step - 1); });
byId("next").addEventListener("click", () => { stopPlayback(); setStep(step + 1); });
byId("play").addEventListener("click", () => {
  if (playback !== null) {
    stopPlayback();
    return;
  }
  if (step === run.total_steps) setStep(0);
  byId("play").textContent = "Pause";
  playback = setInterval(() => setStep(step + 1), 900);
});
byId("shuffle").addEventListener("click", shuffle);
for (const tab of document.querySelectorAll("[data-view]")) {
  tab.addEventListener("click", () => changeView(tab.dataset.view));
}

async function initialize() {
  try {
    ({ scenarios } = await request("/api/scenarios"));
    for (const scenario of scenarios) {
      const item = button(scenario.title, () => loadScenario(scenario));
      item.dataset.scenario = scenario.id;
      byId("scenarios").append(item);
    }
    await loadScenario(scenarios[0], scenarios[0].total_steps - 1);
  } catch (error) {
    showError(error);
  }
}

initialize();

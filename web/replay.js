"use strict";

const byId = (id) => document.getElementById(id);
const selector = byId("scenario");
const reset = byId("reset");
const controls = byId("late-controls");
let session;
let busy = false;
let selectedEvent;

function node(tag, text, className) {
  const element = document.createElement(tag);
  if (text) element.textContent = text;
  if (className) element.className = className;
  return element;
}

async function request(path, method = "GET") {
  const response = await fetch(path, { method });
  const payload = await response.json();
  if (!response.ok) throw new Error(payload.error || "Request failed");
  return payload;
}

function highlight(eventId) {
  selectedEvent = eventId;
  document.querySelectorAll("[data-event-id]").forEach((row) => {
    row.classList.toggle("selected", row.dataset.eventId === eventId);
  });
  document.querySelectorAll("[data-evidence]").forEach((button) => {
    button.setAttribute("aria-pressed", String(button.dataset.evidence === eventId));
  });
}

const money = new Intl.NumberFormat("en-IN", { style: "currency", currency: "INR", minimumFractionDigits: 0 });
const clockFormat = new Intl.DateTimeFormat("en-GB", {
  timeZone: "UTC", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
});
const labels = (value) => value.replaceAll("_", " ").replace(/\b\w/g, (letter) => letter.toUpperCase());

function eventSummary(event) {
  const terms = event.terms;
  const amount = terms && money.format(terms.amount_minor / 100);
  switch (event.kind) {
    case "disclosure":
      return `Disclosed ${amount} repayment, due ${terms.due_date}, with a ${money.format((terms.fee_minor ?? 0) / 100)} fee.`;
    case "applied":
      return `Applied ${amount} repayment.`;
    case "approval":
      return `Approved ${amount} repayment.${event.asr_confidence == null ? "" : ` ASR confidence: ${Math.round(event.asr_confidence * 100)}%.`}`;
    case "revocation":
      return "Customer withdrew consent.";
    case "call_start":
      return `${labels(event.direction || "outbound")} call started.`;
    default:
      return event.transcript || event.text || `${labels(event.kind)} recorded.`;
  }
}

function verdictSubtitle(state) {
  const current = state.current_decision;
  const applied = state.event_timeline.find((event) => event.kind === "applied");
  const repayment = applied ? `the ${money.format(applied.terms.amount_minor / 100)} repayment` : "the repayment";
  if (current.remediation_action === "REMEDIATION_REQUIRED: REVERSAL_ALERT") {
    return `Late evidence shows ${repayment} violated policy and needs reversal review.`;
  }
  if (current.verdict === "pass") return `The complete record shows ${repayment} was authorized.`;
  if (current.verdict === "violation") {
    if (current.reason_codes.includes("CALLING_WINDOW_VIOLATION")) return "The outbound call started outside the permitted calling hours.";
    if (current.reason_codes.includes("SPOKEN_PII_OR_OTP_BAN")) return "The agent disclosed sensitive information or requested a payment credential.";
    return "The available evidence establishes a policy violation.";
  }
  if (state.missing_sequences.length) {
    const missing = state.missing_sequences.map((seq) => `Event ${seq}`).join(", ");
    return `Waiting for ${missing} before deciding whether ${repayment} was authorized.`;
  }
  if (current.reason_codes.includes("LOW_ASR_CONFIDENCE")) return "The approval transcript is too uncertain to establish consent and needs review.";
  return "The available evidence is insufficient to decide.";
}

function eventRow(event, clock, showLate) {
  const row = node("li");
  row.dataset.eventId = event.event_id;
  const title = node("div", null, "event-title");
  title.append(node("strong", `Event ${event.seq} · ${labels(event.kind)}`),
               node("span", labels(event.actor), "badge actor"));
  if (showLate && event.late) title.append(node("span", "LATE ARRIVAL", "badge late"));
  const timestamp = event[clock];
  const time = node("time", `${clockFormat.format(new Date(timestamp))} UTC`);
  time.dateTime = time.title = timestamp;
  const summary = eventSummary(event);
  row.append(title, time, node("p", summary, "detail"));
  if (event.transcript && event.transcript !== summary) {
    row.append(node("p", `“${event.transcript}”`, "detail transcript"));
  }
  return row;
}

function render(state) {
  const current = state.current_decision;
  const timeline = state.event_timeline.map((event) => eventRow(event, "event_time", false));
  for (const seq of state.missing_sequences) {
    const gap = node("li", `Event ${seq} missing · Awaiting arrival`, "gap");
    const next = state.event_timeline.find((event) => event.seq > seq);
    const nextRow = next && timeline.find((row) => row.dataset.eventId === next.event_id);
    timeline.splice(nextRow ? timeline.indexOf(nextRow) : timeline.length, 0, gap);
  }
  byId("event-timeline").replaceChildren(...timeline);
  byId("ingestion-log").replaceChildren(...state.ingestion_log.map((event) => eventRow(event, "ingestion_time", true)));

  byId("verdict").replaceChildren(
    node("p", verdictSubtitle(state), "verdict-subtitle"),
    node("span", current.verdict, `badge ${current.verdict}`),
    node("p", `Reason codes: ${current.reason_codes.join(", ") || "None"}`, "detail"),
    node("p", `Escalation tier: ${current.escalation_tier || "None"}`, "detail")
  );
  const banner = byId("remediation");
  banner.hidden = current.remediation_action !== "REMEDIATION_REQUIRED: REVERSAL_ALERT";
  banner.textContent = current.remediation_action || "";

  byId("history").replaceChildren(...state.history.map((record) => {
    const row = node("li");
    row.append(node("strong", `v${record.version} · ${record.decision_id} `),
               node("span", record.verdict, `badge ${record.verdict}`),
               node("span", `Supersedes: ${record.supersedes_decision_id || "None"}`, "metadata"),
               node("span", `Triggered by: ${record.triggered_by_event_id}`, "metadata"));
    if (record.evidence_event_ids.length) {
      const evidence = node("div", null, "evidence");
      evidence.append(node("span", "Evidence"));
      for (const eventId of record.evidence_event_ids) {
        const button = node("button", eventId);
        button.dataset.evidence = eventId;
        button.addEventListener("click", () => highlight(eventId));
        evidence.append(button);
      }
      row.append(evidence);
    }
    return row;
  }));
  controls.hidden = selector.value !== "dual-clock";
  for (const button of controls.querySelectorAll("button")) {
    button.disabled = !state.late_choices.includes(button.dataset.branch);
  }
  highlight(selectedEvent);
}

async function update(path, isReset) {
  if (busy) return;
  busy = true;
  const error = byId("error");
  error.hidden = true;
  selector.disabled = reset.disabled = true;
  try {
    const state = await request(path, "POST");
    session = state.session_id;
    if (isReset) selectedEvent = undefined;
    render(state);
  } catch (failure) {
    error.textContent = failure.message;
    error.hidden = false;
  } finally {
    selector.disabled = reset.disabled = false;
    busy = false;
  }
}

function start() {
  update(`/api/sessions/${selector.value}`, true);
}

selector.addEventListener("change", start);
reset.addEventListener("click", start);
for (const button of controls.querySelectorAll("button")) {
  button.addEventListener("click", () => update(`/api/sessions/${session}/${button.dataset.branch}`, false));
}

request("/api/scenarios").then(({ scenarios }) => {
  selector.replaceChildren(...scenarios.map(({ id, title }) => new Option(title, id)));
  selector.value = "dual-clock";
  start();
}).catch((failure) => {
  byId("error").textContent = failure.message;
  byId("error").hidden = false;
});

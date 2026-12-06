# Yubi Problem 4 · Voice-Agent Consent Verification

<picture>
  <source media="(max-width: 600px)" srcset="docs/media/dual-clock-cover-mobile.webp">
  <img src="docs/media/dual-clock-cover.webp" alt="Two clocks, one call. A customer revokes consent before repayment executes. The revocation arrives after execution and triggers a reversal alert.">
</picture>

[Try the local replay ↗](#live-replay) · [How it works](#core-thesis) · [Benchmarks](#two-tier-cost--scale-architecture) · [Submission report](SUBMISSION.md)

An evidence-first auditor for lending calls. Follow the same repayment through both clocks to see when a verdict changes and which receipt changed it.

## Quickstart (4 commands)

Run from the repository root with Make and Python 3.11.1, pinned in [`pyproject.toml`](pyproject.toml). The app and benchmark use the standard library and browser APIs. The HTTP test needs localhost sockets. The browser JavaScript test was verified with optional Node.js 24.18.1 and skips cleanly if Node.js is absent. [Browser test](tests/test_ui.py)

| Command | What you get |
| --- | --- |
| `make test` | 85 tests covering policy rules, HTTP UI, WAL spillover, and 1,000 delivery orders. |
| `make demo` | Both late-event branches in the terminal, with their decision history. |
| `make ui` | Live browser replay with two timelines and clickable evidence IDs. |
| `make bench` | 100,000-call streaming replay. For a smoke check, run `make bench CALLS=2000`. |

### Live Replay

Run `make ui` and open the [local replay workbench](http://127.0.0.1:8000/). If port 8000 is in use, run `python3 -m src ui --port 8001` and open the URL it prints.

1. Start with **Core Dual-Clock Replay**. The ₹2,500 repayment has been applied, but Event 3 is missing, so the verdict is `insufficient_evidence`.
2. Inject **Customer Revocation**. The event arrives last but happened before execution. The ledger appends a `violation` and a reversal alert. Click **event-3** in the decision history to highlight it in both timelines.
3. Click **Reset**, then inject **Agent Filler**. The neutral turn closes the same sequence gap and the new decision is `pass`.

Open the replay notebook to compare the three states on GitHub.

<details>
<summary><strong>Replay notebook</strong> · Waiting for Event 3</summary>

![Replay UI before Event 3 arrives. The event-time timeline shows a gap between customer approval and execution, and decision history contains one insufficient-evidence verdict.](docs/media/replay-waiting.webp)

</details>

<details>
<summary><strong>Late revocation</strong> · Violation and reversal alert</summary>

![Replay UI after late revocation. Event 3 appears before execution in event time and after execution in ingestion time. The reversal alert and original decision are both visible.](docs/media/replay-revocation.webp)

</details>

<details>
<summary><strong>Late filler</strong> · Pass</summary>

![Replay UI after the agent filler closes the gap. The pass supersedes the original insufficient-evidence decision.](docs/media/replay-filler.webp)

</details>

## Core Thesis

**Event time determines whether consent was valid. Ingestion time determines when the auditor has enough evidence to decide.** Collector sequence numbers expose missing receipts, and exact consent must still be active when repayment terms are applied.

```mermaid
flowchart LR
    A["JSONL receipts"] --> B["Per-call state<br/>Sequence gaps and deduplication"]
    B --> C["Event-time policy checks"]
    C --> D["Append-only DecisionRecord<br/>Evidence IDs and supersession link"]
    C -->|New violation after execution| E["Reversal review"]
    B -->|Watermark eviction| F[("SQLite WAL")]
    F -->|Late receipt| B
```

The auditor returns `pass`, `violation`, or `insufficient_evidence`. Each evaluation appends a `DecisionRecord` with evidence IDs and a `supersedes_decision_id` link to its predecessor. If a late receipt establishes a new violation after execution, the ledger records `REMEDIATION_REQUIRED: REVERSAL_ALERT` for review.

## Domain-Specific Lending & Voice Controls

| Control | What the verifier checks |
| --- | --- |
| Exact repayment terms | Amount, due date, and fee must be disclosed strictly before consent. The applied terms must match active consent. |
| ASR confidence | Customer approvals and revocations below 0.85 yield `insufficient_evidence`, `LOW_ASR_CONFIDENCE`, and `LLM_OR_HUMAN_REVIEW`. An omitted or null score triggers the same gate when the trace has `call_start` and the turn has `transcript`. Legacy traces without `call_start` and trusted events without transcripts retain their omitted-score behavior. Independently proven violations take precedence. |
| Recovery calls | Uses call-start `event_time` for the 08:00–19:00 IST outbound window, with an explicit borrower authorization exception. In lifecycle-aware traces, the recording notice must precede consent and execution. The August 2026 commercial-bank directions take effect January 1, 2027. [RBI directions, §§454P and 454Y(4)](https://www.rbi.org.in/Scripts/BS_CircularIndexDisplay.aspx?Id=13665) |
| Sensitive speech | Flags full account or card numbers and requests for OTPs, CVVs, or UPI PINs. Findings cite evidence IDs and omit sensitive values. |

## Two-Tier Cost & Scale Architecture

Deterministic rules evaluate every call locally with zero inference calls. Low-confidence or ambiguous turns can go to LLM or human review. Missing receipts can require follow-up, and reversal alerts require operational review. The synthetic run yielded **91% definitive verdicts**. **95% local resolution** is a production target.

| Metric | Verified WAL run · 100,000 calls · seed 42 |
| --- | ---: |
| Throughput | **948.8 calls/s** · 5,201.0 events/s |
| Headroom against 100,000 calls over 11 hours | ~376× the average arrival rate |
| Per-call evaluation p50 / p95 / p99 | 0.769 / 1.596 / **2.977 ms** |
| Peak RSS | **23.77 MB** |
| Watermark evictions | 8,000 |
| SQLite late rehydrations | 5,000, including 4,000 from spills |

Replay streamed 548,147 deliveries in 105.393 seconds. The buffer holds up to 128 active calls and spills inactive state after 60 seconds on the ingestion watermark. Per-call latency sums replay and commit time. Wall time excludes fixture generation and summary queries.

<details>
<summary><strong>What the 1,000-order property suite verifies</strong></summary>

- **Confluence.** Across 18 scenarios with duplicate bursts and delayed receipts, complete traces converge on the same verdict, reason codes, and evidence IDs.
- **Monotonicity under missing evidence.** Removing each pre-execution receipt individually preserves independently proven violations or yields `insufficient_evidence`.

[Property suite](tests/test_stream_properties.py) · [Streaming benchmark](src/stream_benchmark.py)

</details>

## Explicit Failure Modes & Production Boundaries

- **Clock skew.** Telephony and repayment clocks can disagree about which action happened first. Use collector-assigned monotonic per-call sequences to detect gaps and vector clocks or explicit causal links across services. Treat unresolved ordering as insufficient evidence.
- **Evidence trust.** The verifier assumes authenticated collector and service events and reliable speaker diarization. The ASR gate prevents noisy consent from authorizing execution. Confident mistranscription and speaker misattribution still require upstream validation.
- **Single-node ceiling.** SQLite WAL serializes writers on one node. At higher traffic, consider Kafka partitioned by `call_id` plus a partitioned state store. Preserve per-call decision ordering and retry deduplication, and size for bursts and ledger retention.

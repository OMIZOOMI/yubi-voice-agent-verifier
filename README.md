# Yubi Problem 4 · Voice-Agent Consent Verification

## Quickstart (4 commands)

Run from the clone root with Make and Python 3.11.1, pinned in `pyproject.toml`. The app and benchmark use the standard library and browser APIs. The HTTP test needs localhost sockets. The browser JavaScript test in `tests/test_ui.py` was verified with optional Node.js 24.18.1 and skips cleanly if Node.js is absent.

| Command | What to review |
| --- | --- |
| `make test` | 85 tests covering policy rules, HTTP UI, WAL spillover, and the 1,000-order property suite. |
| `make demo` | Both branches of the same dual-clock call. Late revocation raises a reversal alert. Late filler closes the gap and yields a pass. |
| `make ui` | Open the localhost URL printed by the server. Step through receipts and click evidence IDs to highlight events on both timelines. |
| `make bench` | 100,000-call streaming JSONL benchmark with SQLite WAL. Quick smoke check — `python3 -m src bench --calls 2000`. |

## Core Thesis

**Event time determines whether consent was valid. Ingestion time determines when the auditor has enough evidence to decide.** Exact consent must still be active when repayment changes are applied. Collector sequences expose missing evidence.

The auditor returns `pass`, `violation`, or `insufficient_evidence`. Each evaluation appends an immutable `DecisionRecord` with evidence IDs and a `supersedes_decision_id` link to the preceding record. When a late receipt establishes a new violation after execution, the ledger records `REMEDIATION_REQUIRED: REVERSAL_ALERT` for review.

## Domain-Specific Lending & Voice Controls

- **ASR gate.** Customer approvals and revocations below 0.85 yield `insufficient_evidence` with `LOW_ASR_CONFIDENCE` and `LLM_OR_HUMAN_REVIEW`. This also applies when the trace has a `call_start`, the approval or revocation has a `transcript` field, and its `asr_confidence` is omitted or null. Legacy traces without `call_start` and trusted events without a transcript retain their existing behavior for omitted scores. Independently proven violations take precedence.
- **Recovery calls.** The calling-window rule uses the call-start `event_time` to enforce 08:00–19:00 IST for outbound calls in scope, with an explicit borrower authorization exception. The recording notice must precede consent and execution in lifecycle-aware traces. The August 2026 commercial-bank directions take effect January 1, 2027. [RBI directions, §§454P and 454Y(4)](https://www.rbi.org.in/Scripts/BS_CircularIndexDisplay.aspx?Id=13665)
- **Exact terms and sensitive speech.** The amount, due date, and fee must be disclosed strictly before consent. Agent speech checks flag full account or card numbers and requests for OTPs, CVVs, or UPI PINs. Findings cite evidence IDs and omit sensitive values.

## Two-Tier Cost & Scale Architecture

**Tier 1** evaluates every call locally with deterministic rules and zero inference calls. **Tier 2** reserves LLM or human interpretation for low-confidence or ambiguous turns. Missing evidence can also require follow-up, and reversal alerts require operational review. Resolving at least 95% locally at 100,000 calls/day is a production target. The synthetic mix yielded definitive verdicts for 91% of calls.

| Metric | Verified run (100,000 calls, seed 42) |
| --- | ---: |
| Throughput | 948.8 calls/s · 5,201.0 events/s |
| Headroom vs. 100,000 calls over 11 hours (2.53 calls/s average) | ~376× |
| Per-call evaluation p50 / p95 / p99 | 0.769 / 1.596 / 2.977 ms |
| Peak RSS | 23.77 MB |
| Watermark evictions | 8,000 |
| SQLite late rehydrations | 5,000 (4,000 from spills) |

Replay streamed 548,147 deliveries in 105.393 s. The buffer holds up to 128 active calls and spills inactive state after 60 seconds on the ingestion watermark. Latency sums replay and commit time per call. Wall time excludes fixture generation and summary queries.

**Property tests.** Across 1,000 seeded delivery orders with duplicate bursts and delayed receipts, complete calls converged on the same verdict, reason codes, and evidence IDs. Removing each pre-execution receipt individually preserved independently proven violations or yielded `insufficient_evidence`. [Property suite](tests/test_stream_properties.py)

## Explicit Failure Modes & Production Boundaries

- **Clock skew.** Telephony and repayment clocks can disagree about which action happened first. Use collector-assigned monotonic per-call sequences to detect gaps and vector clocks or explicit causal links across services. Treat unresolved ordering as insufficient evidence.
- **Evidence trust.** The verifier assumes authenticated collector and service events and reliable speaker diarization. The ASR gate prevents noisy consent from authorizing execution. Confident mistranscription and speaker misattribution still require upstream validation.
- **Single-node ceiling.** SQLite WAL serializes writers on one node. For a deployment beyond 10 million calls/day, consider Kafka partitioned by `call_id` plus a partitioned state store, preserving per-call decision ordering and retry deduplication. Size for burst traffic and ledger retention.

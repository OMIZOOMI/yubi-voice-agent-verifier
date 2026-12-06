# Problem 4 – AI Voice Agent Safety & Invariant Verification

**Candidate Name** Om Nilesh Sawkare  
**Institution & Roll Identifier** VIT Bhopal University | 23BCE11372  
**GitHub Repository Link** https://github.com/OMIZOOMI/yubi-voice-agent-verifier  
**Target Commit Hash** [`0a6a1debb5294f45bc01c873ce779d1aedf5c019`](https://github.com/OMIZOOMI/yubi-voice-agent-verifier/commit/0a6a1debb5294f45bc01c873ce779d1aedf5c019)

## 1. Problem Definition

Audit autonomous voice agents at 100,000 calls per day. In lending, an executed repayment needs active consent to the exact disclosed terms. A delayed customer revocation can change the audit result after execution. The auditor must distinguish proven breaches from gaps in evidence, identify the decisive receipts, and let a reviewer reconstruct what was known at each decision.

## 2. Solution Approach with Use Case

1. The collector sends normalized call events with stable IDs, sequence numbers, event times, and ingestion times. The final sequence establishes the expected coverage.
2. The verifier uses event time to check whether disclosure, consent, and revocation preceded execution. Sequence gaps identify missing receipts. Ingestion order determines when the auditor can decide or must revise an earlier decision.
3. The reviewer sees `pass`, `violation`, or `insufficient_evidence` and the supporting event IDs. A late receipt that establishes a new violation after execution can trigger `REMEDIATION_REQUIRED: REVERSAL_ALERT`.

Deterministic rules provide reproducible findings locally. Ambiguous turns are escalated for human or LLM review, and independently proven violations retain precedence.

## 3. User Interface Design

`make demo` runs both branches of the same incomplete call. A late revocation establishes a violation and raises a reversal alert. A neutral filler closes the gap and yields a pass. The zero-dependency Dual-Clock Replay UI (`make ui`) shows both timelines, the current verdict, and the decision history. Selecting an evidence ID highlights its card on both timelines.

## 4. System Architecture & Technical Approach

The verifier indexes collector sequence slots, sorts reliable events by event time, and tracks state per action. Amounts use integer minor units. The authorization check requires exact amount, date, and fee disclosure before customer approval, with active matching approval at execution. In traces with a call start, transcript-bearing customer approval or revocation with a missing or null ASR score requires review.

Replay stores each evaluation as an append-only `DecisionRecord` chain linked by `supersedes_decision_id`. SQLite commits the receipt, decision, and remediation together. Streaming JSONL replay bounds the active buffer to 128 calls and spills inactive state using a 60-second ingestion watermark. Late receipts rehydrate relevant state for re-evaluation.

The lending checks also enforce the 08:00–19:00 IST outbound calling window, recognize explicit off-hours authorization, and require recording disclosure before consent or execution. Speech checks flag sensitive disclosures and payment credential requests.

## 5. Invariants, Concurrency & Edge Conditions

A duplicate delivery cannot create a second effect. Distinct execution events for the same action prove a double execution. A gapped trace cannot pass. Append-only records preserve prior verdicts across late revisions.

Across 18 scenarios and 1,000 seeded delivery orders with duplicate bursts and delayed receipts, complete traces converge on the same verdict, reason codes, and evidence IDs. Removing each pre-execution receipt individually preserves an independently proven violation or yields insufficient evidence.

## 6. Empirical Benchmarks & Performance Metrics

The verified 100,000-call streaming SQLite WAL benchmark achieved **948.8 calls/s**, **2.977 ms p99** per-call evaluation latency, and **23.77 MB peak RSS**, with **8,000 evictions** and **5,000 late rehydrations**. The single-writer run used macOS arm64, CPython 3.11.1, SQLite 3.39.4, and seed 42. It processed 548,147 synthetic deliveries in 105.393 seconds. Replay timing includes commits, excluding workload generation and summary queries. The synthetic mix yielded definitive verdicts for 91% of calls.

## 7. Trade-Off Analysis & Scalability Limits

Sorting takes O(n log n) time and O(n) working memory per call. Bounded caching trades WAL writes and rehydration cost for predictable memory on the benchmark workload. At 10× throughput, serialized commits, checkpoint I/O, and replay of long traces are likely bottlenecks. Partition by call ID and preserve per-call ordering and deduplication. Trusted collector timestamps and speaker attribution remain upstream assumptions.

## 8. AI Assistance Audit Log

OpenAI Codex assisted with source code, tests, benchmarking, and documentation. An initial AI-written masking regex could match an 18-digit substring within a longer separated digit run because its boundary check saw only the adjacent separator. The revised check extracts each full digit run before evaluating its length. A regression test covers a 20-digit spaced identifier.

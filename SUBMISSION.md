# Problem 4 – AI Voice Agent Safety & Invariant Verification

**Candidate Name** Om Nilesh Sawkare  
**Institution & Roll Identifier** VIT Bhopal University | 23BCE11372  
**GitHub Repository Link** https://github.com/OMIZOOMI/yubi-voice-agent-verifier  
**Target Commit Hash** [`8fa2073e5e72eab1cc29d416d75c5fcbc517954e`](https://github.com/OMIZOOMI/yubi-voice-agent-verifier/commit/8fa2073e5e72eab1cc29d416d75c5fcbc517954e) *(code & tests freeze; `main` HEAD updates `SUBMISSION.md` only)*

## 1. Problem Definition

Audit autonomous voice agents at 100,000 calls per day. A repayment requires active consent to the exact disclosed terms. Reviewers need to distinguish proven breaches from evidence gaps and reconstruct what the auditor knew when each decision was made.

## 2. Solution Approach with Use Case

1. The collector sends normalized, sequenced events. The final sequence establishes expected coverage.
2. Event time determines validity. Ingestion order determines when the auditor has enough evidence to decide or revise.
3. The auditor cites decisive receipts. Late evidence establishing a violation after execution can trigger `REMEDIATION_REQUIRED: REVERSAL_ALERT`.

## 3. User Interface Design

`make demo` runs both branches of the same incomplete call. A late revocation establishes a violation and raises a reversal alert. A neutral filler closes the gap and yields a pass. The zero-dependency Dual-Clock Replay UI (`make ui`) shows both timelines, the current verdict, and the decision history. Selecting an evidence ID highlights its card on both timelines.

## 4. System Architecture & Technical Approach

**Domain model.** An event is `(id, seq, t_event, t_ingest, type, payload, conf)`. For execution `x`, authorization requires contiguous, unconflicted coverage `{1..seq(x)}` at minimum. Streaming replay also checks coverage through the declared final sequence. For disclosure `d` and approval `a` of the same action, the intended event-time order is:

```text
t_event(d) < t_event(a) < t_event(x)
terms(d) = terms(a) = terms(x)
```

Terms are the exact tuple of amount and fee in integer minor units and due date. Approval must survive without intervening revocation or a proposal reset. Modern transcript-bearing consent requires non-null `conf >= 0.85`. Replay uses sequence to break event-time ties, with strictly earlier disclosure. For `V ∈ {pass, insufficient_evidence, violation}`, proven violations dominate uncertainty, and unresolved evidence precludes a pass.

**Implementation.** Sequence and ID dictionaries detect gaps, conflicts, and retries. A 128-call ordered dictionary provides average O(1) routing and caps resident call count. Entries inactive for 60 seconds spill to disk. Deterministic O(n log n) per-call verification keeps LLM inference off the hot path. Low-confidence turns can escalate to LLM or human review. SQLite WAL provides atomic receipt and decision commits with zero external dependencies. Indexed lookups reload only the affected call. Each append-only `DecisionRecord` links to its predecessor via `supersedes_decision_id`.

Lending checks also enforce recording disclosure and recovery calling hours.

## 5. Invariants, Concurrency & Edge Conditions

A duplicate delivery cannot create a second effect. Distinct execution events for the same action prove a double execution. A gapped trace cannot pass. Append-only records preserve prior verdicts across late revisions.

Adversarial tests cover late post-execution receipts carrying revocations, sequence gaps, duplicate bursts, low or omitted ASR scores, off-hours calling-window breaches, and spoken PII or OTP solicitation.

Across 18 scenarios and 1,000 seeded delivery orders with duplicate bursts and delayed receipts, complete traces converge on the same verdict, reason codes, and evidence IDs. Removing each pre-execution receipt individually preserves an independently proven violation or yields insufficient evidence.

## 6. Empirical Benchmarks & Performance Metrics

The verified 100,000-call SQLite WAL run processed 548,147 synthetic deliveries in 105.393 seconds. It achieved **948.8 calls/s** and **5,201 events/s**, about **376×** the 2.53 calls/s average over the 11-hour RBI calling window. Per-call p50/p95/p99 were **0.769 / 1.596 / 2.977 ms**. Peak RSS was **23.77 MB**, with **8,000 evictions** and **5,000 late rehydrations**. Verdicts were 57% pass, 34% violation, and 9% insufficient evidence.

Single writer on macOS arm64, CPython 3.11.1, SQLite 3.39.4, seed 42. Replay timing includes commits and excludes workload generation and summary queries.

## 7. Trade-Off Analysis & Scalability Limits

Sorting uses O(n) working memory per call. Bounded caching trades WAL writes and rehydration for predictable memory. At 10× scale, 1,000,000 calls/day (~5.5M events/day), serialized commits, checkpoint I/O, and long-trace replay are likely bottlenecks. Partition Kafka by `call_id`, use sharded workers with Postgres state stores, and move escalations to an async queue. Preserve per-call order and deduplication. Collector timestamps and speaker attribution remain upstream assumptions.

## 8. AI Assistance Audit Log

OpenAI Codex assisted with code, tests, benchmarks, and documentation. Google Gemini assisted with architecture review and submission audit. An initial AI-written masking regex could match an 18-digit substring within a longer separated digit run because its boundary check saw only the adjacent separator. The revised check extracts each full digit run before evaluating its length. A regression test covers a 20-digit spaced identifier.

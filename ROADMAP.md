# Yubi Problem 4 — Engineering Roadmap

The current Python verifier audits normalized call snapshots. Its 100,000-call, 1.33-second in-memory benchmark is a baseline. The work below is planned.

**Build order.** First deliver replay with durable decision history and a reviewer alert. Add adversarial tests alongside it. Then run the streaming benchmark against that same path. Add disclosure and transcript confidence checks as a narrow, labeled lending workflow. Treat the scoped recovery-hours rule and expanded spoken-digit detection as follow-on work after the core demo passes.

## 1. Streaming audit and benchmark

- Read interleaved call events line by line from JSONL and persist them immediately in SQLite WAL. Start with SQLite as the source of truth and load only the call being evaluated. Cap individual call size and send oversized calls for review. Measure this disk-backed baseline before introducing a size-bounded cache with inactivity expiry. If a cache is warranted, evict cached state while retaining the durable record for late events within the configured retention window. Treat retention and cache expiry as separate settings.
- Generate the workload before the timed run. Measure through durable decision writes, including file reads, parsing, normalization, cache misses, and late-event rehydration. Document the durability settings, workload seed, event mix, hardware, and runtime.
- Report end-to-end calls and events per second, peak RSS, and p95/p99 time from first ingestion to first durable verdict per call. Report late-event ingestion to revised durable verdict separately. Include open calls and describe how they enter the latency summaries. Exercise burst traffic and a workload in which 5% of calls never receive a missing event.

## 2. Transcript extraction and confidence gating

- Accept transcript turns with speaker attribution, ASR confidence, and optional diarization or barge-in flags. Use deterministic extraction for explicit disclosures, approvals, and revocations. Retain the originating turn ID as evidence.
- If a potentially decision-changing approval or revocation is low-confidence, has uncertain speaker attribution, or includes conflicting intent such as “haan kar do—wait, kitna bola?”, report insufficient evidence with a specific reason such as `low_asr_confidence` and route it for review. Preserve any independently proven violation.
- Tier 1 is deterministic. Tier 2 is human review. Use 0.85 as an initial configurable threshold for the synthetic demo. Measure extraction coverage, review rate, and unsafe acceptance on labeled fixtures, including high-confidence misrecognition, negation, and code-switching. Real-world accuracy requires representative transcript data and calibration against the ASR provider.

## 3. Lending-specific policies

- Require the agent to disclose the exact amount, due date, and fee or penalty before the customer consents. Bind consent to the disclosed terms. Test post-consent disclosure, changed fees, and missing evidence.
- Follow-on policy: apply the 08:00–19:00 IST window to in-scope outbound overdue-loan recovery calls. Use a trusted call-start timestamp with explicit timezone conversion. Test the exact boundaries and route unknown timestamps or policy scope for review. Confirm lender and product applicability before deployment. [RBI recovery-agent circular](https://www.rbi.org.in/Scripts/BS_ViewMasCirculardetails.aspx?id=12378)
- Cover explicit agent requests for OTPs, CVVs, or UPI PINs with precision tests. Treat broader spoken-digit detection as follow-on work because legitimate amounts, dates, and reference numbers can resemble sensitive data. Test masked values, legitimate security warnings, ambiguous wording, and supported language variants. Cite turn IDs without copying sensitive values into audit output.

## 4. Append-only decisions and remediation

- Persist each decision with its ID, verdict, evidence IDs, policy version, trigger event ID, and `supersedes_decision_id` where applicable. Deduplicate event replays and alert creation. Persist a decision and any resulting alert atomically.
- Demo an execution arriving before event 3. Reveal a revocation that occurred before the execution to append a violation and `REMEDIATION_REQUIRED (REVERSAL_ALERT)`. Reveal a neutral utterance in the alternate replay to append a pass. Keep both decision versions visible in each run. Append-only application writes preserve decision history. Tamper resistance against storage administrators would require separate controls.
- Route the reversal alert for human reconciliation of an action already applied. The alert records the execution and the reason for review.

## 5. Adversarial invariant tests

- Run 500–1,000 seeded trials per scenario with shuffles, duplicate bursts, partial prefixes, and later completion. Keep the seed and failing event sequence in test output.
- **Confluence.** Every complete delivery order and replay produces the same final verdict and canonical evidence set. Decision history reflects actual arrival order.
- **Missing-evidence safety.** Remove critical pre-execution events while preserving original sequence numbers and closure metadata. The affected approval check must return insufficient evidence when its proof depends on the missing event. Independent findings keep their own outcomes. Compare evidence by rule and action, since the aggregate verdict can combine multiple findings.

## Technical defense

Explain the separation between collector sequence, source timestamps, and ingestion time. Clock skew matters when cross-system causality cannot be established from trusted evidence. In that case, surface uncertainty. Explain why deterministic checks own verdicts, how the cache stays bounded with long-lived incomplete calls, and how retries recover from a crash without duplicating decisions or alerts.

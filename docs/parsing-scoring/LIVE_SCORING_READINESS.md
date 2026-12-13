> Superseded transport status: shared-v2 migration is verified; see [current v2 proof](SHARED_KAFKA_V2.md). Earlier v1 endpoint failures and stale-slot counts below remain dated evidence. Current live-calibration and scientific approval gates are still open.

# Live scoring readiness and owner handoff

Checked `2026-12-12T07:27:16.931758+00:00`. Your polling client is healthy and has passed **3 independent polls**. All **38,680 records** remain accepted with no duplicate observations or transport/parser quarantine. The new source-slot delivery test is still waiting on an upstream change.

## Verified blockers

1. **Upstream freshness.** At `2026-12-12T07:25:32.115541+00:00`, Events remained at `2026-12-12T05:15:00+00:00` and Mentions at `2026-12-12T05:30:00+00:00`. Published Bronze is still `20261212051500.json`. Person 1 must inspect its producer/writer and shared mirror; this read-only client cannot operate those private services.
2. **Current live coverage.** The committed input was scanned for its actual availability dates. Its 38,680 records range from `2026-12-12T02:00:00+00:00` to `2026-12-12T05:30:00+00:00`, on **December 12 only**. No complete-window coverage evidence was supplied. For the checked `2026-12-12T07:15:00+00:00` endpoint, the 24-hour window starts `2026-12-11T07:15:00+00:00`. A min/max date span does not establish continuous source completeness.
3. **Current same-slot calibration.** The draft method requires at least **60 valid days per region/component/UTC slot** within the preceding **90 calendar dates**, currently **2026-09-13–2026-12-11**. This query has **zero supplied prior calendar dates** and **no snapshot registry**. The completed 2022–2024 history is outside this 2026 window.
4. **Completed-day persistence.** The required completed day is `2026-12-11`. To reconstruct a full 90-day P baseline from raw daily observations, the nested V/P warmup reaches `2026-06-08`. This is the full calendar-chain requirement, not permission to zero-fill missing days or bypass minimum-valid-day gates.
5. **Scientific/team sign-off.** Methodology, GKG theme IDs and consumer acceptance still require their owners. Implementation authorization does not record scientific approval. No policy hash or approval field was changed.

## Certificate checked

The existing certificate has **22.96 hours remaining** at this check and expires `2026-12-13T06:24:50+00:00` (**December 13, 1:24:50 a.m. EST**). Renewal is not required yet and no replacement key was generated. The supervisor checks lifetime before each cycle and pauses when less than 15 minutes remain. Renew under your own account before expiry and preserve the original checkpoints.

## Ready-to-send message — not sent

> P2 reader/parser is healthy: 3 verified polls, 38,680 accepted records, no quarantine or duplicates. At 07:25 UTC Dec 12, Kafka Events was still at 05:15 and Mentions at 05:30; published Bronze was still at 05:15. Please check the live producer/writer and mirror. For live scoring, please share the verified 2026 history/coverage or intraday baseline-registry HDFS handoff; my completed 2022–2024 backfill does not cover the current baseline window.

Machine-readable requirements are saved as `artifacts/shared-kafka-20261212/live-input-request.json`, with the native readiness proof and freshness recheck alongside it. No upstream service was changed and nothing was published. The private parser continues polling while its certificate remains valid. See [shared Kafka execution proof](SHARED_KAFKA.md) and [completed historical processing](HISTORICAL_COMPLETION.md).

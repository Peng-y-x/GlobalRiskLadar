# Global Risk Radar | Dashboard and performance findings

## What a logistics analyst can use

The dashboard lets an analyst inspect historical news exposure alongside traffic disruptions. On March 25, 2024, Singapore was the only asset with enough geographic coverage to calculate exposure. Its Core index was **50.56 out of 100**. The other 47 assets remained unranked. A blank score means the model lacks sufficient evidence. The index does not estimate a probability of disruption.

The [2024 retrospective](../person3/retrospective-evaluation/summary.json) explains the empty alert feed. Of 17,568 asset-days across 48 assets, 218 supported an exposure score, all for Singapore. The largest available history was 217 valid prior days, below the 300 required for a threshold. None of the 41 independently detected traffic disruptions qualified for evaluation. Precision, recall and lead time therefore remain unknown. A practical next step is to increase geographic coverage and historical depth, then rerun the frozen evaluation before using alerts for routing decisions.

## What changed when we lowered the calibration requirement?

Core with 300 valid prior days remains the primary experiment. At 60 days, 194 asset-days met the joint evaluation requirements and produced five evaluable, unmatched retrospective alert episodes. Zero disruptions had sufficient support to measure warning recall or lead time. Singapore remained the sole asset with supported Core exposure. The dashboard presents the exploratory settings alongside the primary result. [Calibration study](../person3/calibration-sensitivity/README.md)

## How much did the second executor help?

On NYU Dataproc, Spark 3.5.3 processed the same 151,247 GKG records in **6.69 seconds with two executors**, down from 10.35 seconds with one. Both executors were active on separate hosts. This reduced median time by 35.35% and yielded 1.55× speedup. Every run matched 406,745 article-region pairs and 10,383 regional aggregates on the full input.

![Spark scaling with median and range](../../benchmarks/evidence/d06/scaling.svg)

The [Spark campaign](../../benchmarks/D06.md) excluded one warm-up per configuration and used three timed trials. It measured article mapping and aggregation on pre-parsed data. The approximate weak-scaling comparison increased input from 73,480 to 151,247 rows while doubling executors. Time decreased from 8.50 to 6.69 seconds. Shared-cluster load and cache state were uncontrolled. These results cover one daily workload. Billing data was unavailable.

The [DuckDB checks](../../benchmarks/D05.md) independently matched the reference fields for regional features, article mapping and historical scoring. The local median times were 0.193, 0.061 and 0.656 seconds respectively. Hardware, storage and materialization differed between the Mac and Dataproc, so the timings cannot establish which engine is faster under equivalent conditions.

## What happened during a restart?

The [private Kafka replay](../../benchmarks/D07.md) sent 4,722 prepared regional inputs per step through the Core scoring function and PostgreSQL. At 1,000 offered rows per second, the baseline run published 980 rows per second with a 100.5 ms p95 from enqueue to database commit. Restarting the consumer after a database write and before the offset commit caused 100 redeliveries. The database retained exactly 4,722 unique rows. Every score matched the reference, including 4,333 missing values.

The fastest burst left 122 rows pending when the producer stopped. All runs eventually drained. These short runs leave sustained capacity and saturation unresolved. The local clock excludes discovery, distributed parsing, baseline generation and browser refresh. The team has yet to verify the 15-minute live freshness objective.

## Presenter notes | Two minutes

| Time | Show | Main point |
|---|---|---|
| 0–20 s | Regional scores, March 25, Core | 389 numeric scores across 4,722 regions. Gaps reflect eligibility rules. |
| 20–45 s | Asset validation → Rankings | Singapore scores 50.56. Explain why the other 47 assets have no rank. |
| 45–70 s | Traffic & exposure → Singapore, then Alert feed | Distinguish observed disruptions from model warnings. Zero disruptions were evaluable. |
| 70–95 s | Spark scaling chart | Two executors cut the median time by 35%. Point to the three measured repetitions and their range. |
| 95–120 s | Local replay results | The restart produced 100 redeliveries and zero duplicate rows. The live freshness target remains open. |

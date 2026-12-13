# B08 synthetic standardized-component fixtures

The 3,220 original golden rows are stored in `history.jsonl.gz`. Standard-library
gzip decompression preserves the original JSONL bytes exactly. Both the unit test
and Spark input preparation read this file directly; no fixture-generation step
or additional dependency is required.

These B07-shaped baseline rows are directly synthesized to verify B08 arithmetic and calibration. They are not real history and do not claim the listed baseline/source IDs came from parsed GDELT or a B07 execution. Earlier B07 fixtures separately verify standardized values.

GB and US each have 320 prior valid score dates. The current GB components (4,4,4,4) cross the core threshold of 50. US has four zero components, a score of 50 and a threshold of 50, so equality is not a crossing. FR has four zeros and no score history: score 50, threshold/crossing null. DE lacks P, so its score is null. GKG uses distinct G components and distinct variant histories. All rows retain alerts_enabled=false, including valid reference crossings.

`expected.json` fixes exact counts and scenarios. The requested day produces eight country/variant rows: six numeric scores, four numeric thresholds and two reference crossings. Pre-sigmoid drivers and input counts are directly readable in the generated packet. An independent Decimal audit checks scoring, driver sums and exact empirical threshold ranks. Asset thresholds and formal alerts are outside this fixture.

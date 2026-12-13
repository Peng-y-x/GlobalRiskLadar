# B07 synthetic aggregate history

`history.jsonl` contains 200 days for two invented daily aggregate series: varying country GB values (including periodic volume spikes) and a constant H3 cell series. These B06-shaped rows were synthesized directly for correctness testing; they are not parsed GDELT history and do not supply real warm-up coverage. Synthetic GKG values use an explicit fixture-only envelope with 20 articles.

The final ten-day query has 20 target features and 100 component baseline rows. Hand-derived warm-up expectations are in `expected.json`: first valid V/S/T/G z on day offset 60, first raw P on offset 66, first standardized P on offset 126. A separate NumPy auditor validates every target count, mean, sample SD, z/null and seven-day persistence count from the calendar series. Unit tests separately exercise gaps, low support, exact boundaries, future data, later corrections and zero variance.

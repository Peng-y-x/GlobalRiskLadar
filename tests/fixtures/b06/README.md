# B06 synthetic daily examples

All records are labelled fixture. `handbook` has Goldstein -4 and +2, document weights 2 and 1, one conflict event, and three document tones -3, +1, -4. Expected raw volume/severity/tone: 0.5 / 2 / 2. It includes an exact replay of the first Mention to prove deduplication.

`shared-document` uses one article on both events. Severity still counts it once for each event (three event/document pairs); tone counts two distinct region/day articles, giving 1 rather than the naive repeated-row mean. Expected values are hand calculated in each `expected.json`.

Coverage is an explicit synthetic full-day assertion, not a real-data completeness claim. B06 unit tests also exercise missing values, late availability, midnight boundaries, future records, latest revisions, and separate region membership.

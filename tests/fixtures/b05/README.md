# B05 synthetic semantic cases

These nine fixture observations are not real release results. They cover repeated tokens, a two-country article, two versions of one document, malformed themes, malformed tone, a broad country centroid, an unmapped local country code, and a malformed location.

The fixture-only dictionary approves ARMEDCONFLICT and TERROR solely to verify Boolean matching and numerator/denominator arithmetic. It cannot be used for real/replay inputs. `expected.json` records exact association and coverage expectations; `test_checked_in_semantic_fixture` checks them.

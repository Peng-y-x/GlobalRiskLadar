# P3 and P4 verification after the December 13 correction

The project role assignments for P3 and P4 have been corrected. The earlier P4 replay reached the data under the wrong role. Both teammates should verify their own assignment again.

1. Update your checkout of main and use your own course login.
2. Run the database check in the team handoff using your assigned number. Verify the role, reversible write, rollback and read-only result.
3. Refresh your Kafka reader profile before restarting direct clients. Run the bounded A09 check with a fresh query name and verify that the displayed role matches your assignment. Preserve earlier checkpoints.
4. Return the result, UTC time and YARN application ID to P1. Keep credentials and private configuration out of the report.

P1 verified unchanged offsets on all 75 project partitions and read back 110 deliveries with 100 unique IDs. All payload hashes matched. Both personal retests remain pending.

# Test-first workflow

For new behavior, write a small executable specification. Run it before implementation. Record the failure. Confirm that the missing behavior caused it. Implement the smallest change that passes. Refactor with the test green and rerun the full suite. Preserve existing behavior tests before changing a boundary.

Use a new private cluster through the sandbox. Never rely on a shared DSN. For races, wait for IPC or PostgreSQL lock evidence. Bound the wait. Verify committed facts, calls and acceptances separately. A test that checks only a status code is insufficient for a send.

Run the setup guide from `implementation/`. Run the local KRaft profile separately from the broker-free tests. Keep tests and the lint script subject to the same rules as source files.

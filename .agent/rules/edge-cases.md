# Failure review

For each failure, record the caller’s result and the committed transaction. State what the provider may have done. Identify a safe recovery.

Test both orders of a reply and its receipt. Check both sides of the deadline. Try a duplicate key with a new identity. Test stale claims and permission loss before each send. Include a hot account alongside one quiet connection. Recheck the same cases after worker replacement. Update the [matrix](../../ARCHITECTURE.md#invariants-and-evidence) and [checklist](../../ARCHITECTURE.md#corner-cases). Retain untested risks.

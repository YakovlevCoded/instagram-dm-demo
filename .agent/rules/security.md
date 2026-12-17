# Integration boundary

Keep connection capabilities, recipient mapping and service identity outside customer-supplied event data. The simulator treats a missing version as v1. Reject unsupported versions and fields. If the sender cannot confirm the result, record UNKNOWN. Require evidence from the trusted sender before advancing.

Trust only the configured integration to classify DMs. Verify the partition key against the trusted scope. Keep private text off Kafka. Analytics readers must have no authority to send.

Use synthetic identifiers and reserved domains. Keep transport on loopback. Never include tokens, raw DM text, email or private URLs in diagnostics, prompts or fixtures derived from production. Inspect packaged filenames, dependencies and content before handoff.

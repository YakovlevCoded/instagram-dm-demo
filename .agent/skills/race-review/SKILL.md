---
name: race-review
description: Verify a change that can advance a conversation or cause a send.
---

1. Write the two competing histories in commit order. Identify the row that serializes each decision. Name the irreversible provider action.
2. Compare the source key, pinned revision, run ID, attempt ID, claim fence and clocks in each history. List the values that must survive restart.
3. Force both orders with separate connections or a controlled sender. Check database rows and provider calls separately.
4. Kill or suppress the conversation between claim and authorization, then repeat after authorization. Verify the later receipt changes only history.
5. Report severity, file and line, reproduction, affected participant, and a failing regression or an explicit coverage gap.

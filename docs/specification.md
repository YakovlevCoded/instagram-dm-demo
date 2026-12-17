# Input specification

Senior software engineer take-home · [Design](../README.md) · [Output and evidence](evidence.md)

## Original problem

Design the backend for a customer who wants to automate pricing requests on Instagram. The platform already connects accounts and provides integration adapters. Explain the event flow, data, decisions and failure handling. The reviewer should be able to evaluate the architecture without running software.

| Required behavior | Acceptance example |
|---|---|
| The customer configures the automation for any post. | A matching comment on a connected account starts one conversation. |
| Reply in public before the DM. The example says “Sent you a DM!” | A failed public reply cannot start the private step. |
| Ask for an email in private. | Address the original comment ID. Keep the confirmed recipient. |
| Wait for the same person to answer. | An unrelated DM or OK cannot release the link. |
| Send the pricing link. | A valid private email allows one link intent for the original recipient. |

## Why the demo uses different wording

The customer can edit the public reply. The demo says “Check your DMs for the next step.” The order is unchanged. When the public reply appears, the worker has yet to request the private message. The provider can still reject it.

## Interpretation

The reference handles regular posts and one active recipe per connected account. It assumes the integration excludes unsupported media. The customer can change the recipe for future runs. The system uses the email as a condition. It does not verify mailbox ownership or export leads.

The design assumes a trusted mapping across comment and messaging identities. The existing integration must verify account permissions and provider limits. The [direct API check](evidence.md#instagram-api-check) was separate from the assignment.

## Additional review criteria

The Kafka profile, interactive simulator, opt-in aliases and fault tests extend the architecture exercise. The [managed Kafka assumption](decisions.md#adr-1-kafka-and-postgresql) is a design choice. They illustrate the costs of concurrency and recovery. The [capacity model](../README.md#capacity-planning-and-scaling) uses hypothetical traffic. The test harness accepts no production destination.

The reviewer can inspect the [evidence map](evidence.md), run the [local checks](../realisation/README.md) or try the isolated browser demo. All sample addresses use reserved domains.

export function frames({ timeline, chat }) {
  const steps = [];
  let visible = 0;
  const show = (route, packet, title, why, warning = false) =>
    steps.push({ route, packet, title, why, visible, warning });
  function send(prompt) {
    show(
      "claim",
      "Intent",
      prompt ? "Claim the private question" : "Claim the public reply",
      "The worker claims the next action. It checks the account, permission and deadline before it can send.",
    );
    visible++;
    show(
      "send",
      prompt ? "Prompt" : "Public",
      prompt ? "Ask for an email in private" : "Reply in public first",
      prompt
        ? "The simulator accepts the private reply to this comment. The worker still needs the receipt."
        : "The simulator accepts the public reply. The visitor now knows where to look for the next message.",
    );
  }
  for (const { label, state, count } of timeline) {
    if (label.startsWith("Comment") || label.startsWith("Hint")) {
      const word = chat[visible++].body;
      show(
        "input",
        "Comment",
        `A visitor comments “${word.trim()}”`,
        "The integration supplies a verified comment. Kafka groups events by account and visitor.",
      );
      if (label === "Comment · started") {
        show(
          "commit",
          "Match",
          "Save one run and its first action",
          "The keyword matches. PostgreSQL saves the inbox event, the rule version and the pending reply together. All three writes must succeed.",
        );
      } else if (label.startsWith("Hint")) {
        show(
          "commit",
          "Hint",
          "Did you mean “pricing”?",
          "The spelling is close. No messages sent. Allow variants, then send the sample again to start a run.",
          true,
        );
      } else
        show(
          "commit",
          "Ignored",
          "No keyword match",
          "The inbox records the decision. The worker has nothing to send.",
          true,
        );
    } else if (label.startsWith("Duplicate")) {
      show(
        "input",
        "Duplicate",
        "The second copy stops here",
        "The inbox finds the same comment ID. It returns the first decision. Only the original run continues.",
        true,
      );
    } else if (label === "public · receipt" && count === 1 && state === "prompt") {
      send(false);
      show(
        "receipt",
        "Receipt",
        "The public reply is confirmed",
        "The worker records the receipt. The shop can now ask for an email in private.",
      );
    } else if (label === "prompt · receipt" && state === "waiting" && count === 2) {
      send(true);
      show(
        "receipt",
        "Wait",
        "Wait for the visitor’s email",
        "The receipt identifies the visitor. The worker records who can reply. No link goes out until a valid email arrives.",
      );
    } else if (label === "Receipt lost" && state === "unknown" && count === 2) {
      send(true);
      show(
        "receipt",
        "Unknown",
        "The receipt never arrived",
        "The simulator accepted the prompt. The worker cannot confirm it. A retry could send it twice, so the worker stops.",
        true,
      );
    } else if (label === "Receipt reconciled" && state === "link") {
      show(
        "receipt",
        "Proof",
        "The original receipt matches",
        "The receipt matches this attempt and the saved reply. The worker can send the link without another prompt.",
      );
    } else if (label === "prompt · receipt" && state === "link") {
      show(
        "receipt",
        "Matched",
        "Match the saved reply",
        "The receipt confirms the recipient and the prompt. The saved decision now allows one link.",
      );
    } else if (label.startsWith("Reply")) {
      if (label.endsWith("parked") && state !== "unknown") send(true);
      visible++;
      show(
        "input",
        "DM",
        "A private reply enters the inbox",
        "The integration classifies the reply before Kafka. It leaves the private text out of the event.",
      );
      if (label.endsWith("parked") && state !== "unknown") {
        show(
          "commit",
          "Parked",
          "Keep the early reply",
          "The email arrived before the worker recorded the receipt. The inbox records that the reply contains a valid email.",
          true,
        );
      } else if (state === "unknown") {
        show(
          "commit",
          "Unknown",
          "The worker cannot confirm the prompt",
          "The simulator accepted the prompt. The inbox recorded a valid reply. The worker needs the missing receipt before it can send the link.",
          true,
        );
      } else if (state === "stopped") {
        show(
          "commit",
          "STOP",
          "The visitor stopped the conversation",
          "The shop records STOP. The worker cannot send a link. Reset to try another sample.",
          true,
        );
      } else if (state === "link") {
        show(
          "commit",
          "Email",
          "The email qualifies",
          "The sender and the prompt match. The database records the decision and queues one pricing link.",
        );
      } else
        show(
          "commit",
          "Wait",
          "Still waiting for an email",
          "This reply has no valid email. Try the sample address or send STOP.",
          true,
        );
    } else if (label === "link · receipt" && state === "complete" && count === 3) {
      show(
        "claim",
        "Intent",
        "Release one pricing link",
        "The worker checks the saved rule and the recipient again. It authorizes one attempt.",
      );
      show(
        "send",
        "Send",
        "Send the link in private",
        "The worker records the handoff. The simulator accepts the link for the same visitor.",
      );
      visible++;
      show(
        "receipt",
        "Link",
        "One private link accepted",
        "The worker records acceptance and closes the run. Acceptance alone cannot prove delivery.",
      );
    } else {
      show(
        "receipt",
        "Check",
        "Check the result",
        "The simulator returned an unexpected decision. Open the technical details before you continue.",
        true,
      );
      break;
    }
  }
  const result = [];
  for (const step of steps) {
    const { route, packet, visible } = step;
    const add = (route, packet, title, why, warning = false) =>
      result.push({ route, packet, title, why, visible, warning });
    if (route === "input") {
      if (packet === "Duplicate")
        add(
          "input",
          "Copy",
          "Kafka can deliver a record again",
          "A consumer can stop after the database commit and before it commits the offset.",
        );
      else result.push(step);
      add(
        "consume",
        "Read",
        "The consumer reads from Kafka",
        "The workflow group assigns each partition to one member. The consumer checks the account and event key.",
      );
      if (packet !== "Duplicate") continue;
      result.push({ ...step, route: "commit" });
    } else result.push(step);
    if (route === "commit" || packet === "Duplicate") {
      const title = step.warning ? step.title : "Commit the offset after PostgreSQL";
      add(
        "offset",
        step.warning ? packet : "Offset",
        title,
        step.warning
          ? `The consumer can now commit the offset. ${step.why}`
          : "PostgreSQL saved the decision. The consumer can now tell Kafka where to resume. A replay returns the same decision.",
        step.warning,
      );
    }
    if (route === "receipt" && !step.warning) {
      const name =
        packet === "Receipt" ? "public reply" : packet === "Link" ? "link" : "private prompt";
      add(
        "outbox",
        "Fact",
        "The relay reads the outbox",
        `In the Kafka profile, PostgreSQL saves a fact about the accepted ${name} with the receipt. Only the worker sends messages.`,
      );
      add(
        "publish",
        "Publish",
        "Publish the fact to Kafka",
        "The relay keeps the same event ID if it must publish again. The event contains no message text.",
      );
      add(
        "read",
        "Read",
        packet === "Wait"
          ? "Wait for the visitor’s email"
          : "Analytics and audit read independently",
        packet === "Wait"
          ? "Readers can count the accepted prompt. The worker waits for a valid answer from the same visitor."
          : `Readers count the accepted ${name} once by event ID. Replaying these facts cannot send a DM.`,
      );
    }
  }
  return result;
}

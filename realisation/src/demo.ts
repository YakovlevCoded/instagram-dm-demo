import { setTimeout as delay } from "node:timers/promises";
import { configure } from "./engine.ts";
import { local } from "./local.ts";
import { sandbox } from "./sandbox.ts";
import { sweep, tick } from "./worker.ts";

async function demo() {
  if (process.argv[2] !== "--fake") throw Error("Disabled");
  const db = await sandbox();
  const scope = { tenant: "studio", account: "shop" };
  try {
    const fake = await local(db.pool, scope, true);
    try {
      await configure(
        db.pool,
        scope,
        0,
        {
          keyword: "pricing",
          publicText: "Check your DMs for the next step.",
          prompt: "Reply with your email to get the pricing link here.",
          link: "https://shop.example/pricing",
          waitSeconds: 172800,
        },
        { ...scope, privateReply: true, inboundDM: true },
      );
      const comment = {
        kind: "comment",
        id: "one",
        person: "visitor",
        at: Date.now(),
        text: " Pricing ",
      };
      async function drain(count: number) {
        const until = Date.now() + 5000;
        while (fake.calls.length < count) {
          if (Date.now() > until) throw Error("Deadline");
          await sweep(db.pool);
          await tick(db.pool, fake.send);
          await delay(25);
        }
        console.log(
          JSON.stringify({
            simulated: true,
            steps: fake.calls.map((c) => c.step),
            accepted: fake.accepted.size,
          }),
        );
      }
      await fake.event(comment);
      await fake.event(comment);
      await drain(2);
      const prompt = fake.accepted.get(fake.calls[1].attemptId);
      await fake.event({
        kind: "dm",
        id: "two",
        person: "visitor",
        text: "reader@example.org",
        at: Date.now(),
        replyTo: prompt?.message,
      });
      await drain(3);
      if (fake.accepted.size !== 3) throw Error("Unexpected result");
    } finally {
      await fake.close();
    }
  } finally {
    await db.close();
  }
}
demo().catch(() => {
  console.error("Demo failed. Use npm run demo and check the PostgreSQL prerequisites.");
  process.exitCode = 1;
});

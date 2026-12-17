import { draw } from "./map.js";
import { frames } from "./replay.js";

const $ = (id) => document.getElementById(id);
const make = (tag, value, style = "") => {
  const el = document.createElement(tag);
  el.textContent = value;
  el.className = style;
  return el;
};
const comments = {
  pricing: "exact",
  Pricng: "missing",
  "pricing!": "bang",
  price: "price",
  prcing: "typo",
  pricin: "near",
  "not pricing": "negative",
  overpricing: "substring",
};
const replies = { "reader@example.org": "email", OK: "ok", "reader@": "bad", STOP: "stop" };
const empty = {
  state: "idle",
  chat: [],
  timeline: [],
  effects: [],
  inbox: 0,
  accepted: 0,
  attempts: 0,
  calls: 0,
};
const scenarios = document.querySelectorAll("[data-case]");
let view = empty,
  steps = [],
  index = -1,
  timer,
  busy = false;
let token = "",
  expires = 0,
  expiryTimer,
  scenario = "run";
function pause() {
  clearTimeout(timer);
  timer = undefined;
}
function show(n, autoplay = false) {
  pause();
  index = n;
  const frame = steps[n],
    last = n === steps.length - 1;
  const playing = autoplay && !last;
  const sample = last && ["waiting", "idle"].includes(view.state);
  $("number").textContent = frame
    ? `Recorded replay  ·  Step ${n + 1} of ${steps.length}`
    : "Example";
  $("title").textContent = frame?.title ?? "A visitor comments “pricing”";
  $("why").textContent =
    frame?.why ??
    "Follow the public reply, the private question and the email that unlocks one link. Play runs the simulator once, then explains its record.";
  $("notice").classList.toggle("warning", !!frame?.warning);
  $("phase").textContent = !frame ? "Preview" : last ? view.state : "Replay";
  $("word").textContent =
    `“${view.chat.slice(0, frame?.visible).findLast((m) => m.from === "Visitor" && m.channel === "Public")?.body ?? "pricing"}”`;
  $("proof").hidden = !(last && view.state === "unknown");
  $("play").textContent = playing
    ? "Ⅱ  Pause"
    : frame
      ? last
        ? "▶  Replay"
        : "▶  Play"
      : "▶  Play walkthrough";
  $("prev").disabled = n <= 0;
  $("next").disabled = last;
  $("jump").disabled = !frame;
  $("jump").selectedIndex = Math.max(0, n);
  $("replay").hidden = !frame || last;
  $("manual").hidden = !sample;
  $("technical").hidden = !frame;
  if (frame && sample) $("manual").open = true;
  for (const [i, bar] of Array.from($("rail").children).entries())
    bar.className = i < n ? "past" : i === n ? "here" : "";
  const chat = $("chat");
  chat.replaceChildren();
  const messages = frame
    ? view.chat.slice(0, frame.visible)
    : [{ from: "Visitor", channel: "Public comment", body: "pricing" }];
  for (const item of messages) {
    const row = make("div", "", item.from === "Studio" ? "studio" : "guest");
    row.append(make("small", `${item.from} · ${item.channel}`), make("div", item.body, "bubble"));
    chat.append(row);
  }
  if (!frame)
    chat.append(
      make("p", "The shop’s replies will appear here as you follow the steps.", "preview"),
    );
  chat.scrollTop = chat.scrollHeight;
  draw(steps, n, autoplay);
  if (playing) timer = setTimeout(() => show(n + 1, true), 4300);
  if (last && !$("proof").hidden) $("proof").focus({ preventScroll: true });
}
function render(data, action, autoplay) {
  const old = steps.length;
  $("technical").open = false;
  view = data;
  steps = frames(view);
  for (const b of scenarios) b.setAttribute("aria-pressed", String(b.dataset.case === scenario));
  const waiting = view.state === "waiting";
  $("step").hidden = !waiting && view.state !== "idle";
  $("sample-label").textContent = waiting ? "Sample direct message" : "Sample comment";
  $("submit").textContent = waiting ? "Send reply" : "Send comment";
  $("sample").value = waiting
    ? "reader@example.org"
    : view.hint
      ? view.chat.at(-1).body
      : "pricing";
  $("choices").replaceChildren();
  for (const label of Object.keys(waiting ? replies : comments)) {
    if (label === "pricin") continue;
    const b = make("button", label);
    b.onclick = () => {
      if (!busy) {
        $("sample").value = label;
        $("sample").focus();
      }
    };
    $("choices").append(b);
  }
  document.querySelector(".variant").hidden = waiting;
  for (const key of ["inbox", "calls", "accepted", "state"]) $(key).textContent = view[key];
  $("timeline").replaceChildren(
    ...view.timeline.map((item) => make("li", `${item.label} · ${item.state}`)),
  );
  $("effects").replaceChildren(
    make("p", `Durable attempts · ${view.attempts}`),
    ...view.effects.map((e) => make("p", `${e.step} · ${e.state}`)),
  );
  $("rail").replaceChildren(...steps.map(() => make("span", "")));
  $("jump").replaceChildren(...steps.map((s, i) => make("option", `${i + 1}. ${s.title}`)));
  if (!steps.length) {
    $("jump").append(make("option", "Steps"));
    $("variants").checked = false;
    $("manual").open = false;
  }
  show(autoplay ? (action === "reconcile" ? old : 0) : steps.length - 1, autoplay);
  if (steps.length && !autoplay && !$("manual").hidden) $("sample").focus({ preventScroll: true });
}
function clear(message) {
  token = "";
  clearTimeout(expiryTimer);
  scenario = "run";
  render(empty);
  $("why").textContent = message;
}
function expire() {
  if (token && Date.now() >= expires)
    clear("Your session expired. Play the walkthrough to start again.");
}
window.addEventListener("focus", expire);
document.addEventListener("visibilitychange", () => {
  expire();
  if (document.hidden && timer) show(index);
});
async function post(action, sample) {
  const response = await fetch("/play", {
    method: "POST",
    headers: { "content-type": "application/json", "x-demo": token },
    body: JSON.stringify({ action, sample, variants: $("variants").checked }),
    signal: AbortSignal.timeout(12000),
  });
  if (response.status === 429) throw Error("Request limit reached. Try again in three minutes.");
  if (response.status === 403)
    throw Error("Your session expired. Play the walkthrough to start again.");
  if (!response.ok) throw Error("The simulator is unavailable. Try again later.");
  return response.json();
}
async function run(action, sample, selected) {
  if (busy) return;
  busy = true;
  pause();
  const controls = document.querySelectorAll("button, select, input");
  for (const b of controls) b.setAttribute("aria-disabled", "true");
  $("sample").readOnly = true;
  $("variants").disabled = true;
  $("title").textContent = "Checking the workflow…";
  $("why").textContent = "Waiting for the simulator to return its record.";
  try {
    const fresh = !token;
    if (fresh) {
      const start = Date.now();
      const open = await fetch("/open", {
        method: "POST",
        headers: { "x-demo": "open" },
        signal: AbortSignal.timeout(10000),
      });
      if (!open.ok) throw Error("All demo slots are busy. Try again in three minutes.");
      const session = await open.json();
      token = session.token;
      expires = start + session.remainingMs;
      expiryTimer = setTimeout(expire, Math.max(0, expires - Date.now()));
    }
    if (selected === "missing" || (fresh && action === "comment")) await post("reset");
    if (!token || Date.now() >= expires) return expire();
    if (selected) $("variants").checked = false;
    const data = await post(action, sample);
    if (!token || Date.now() >= expires) return expire();
    if (selected) scenario = selected;
    render(
      data,
      action,
      (!!selected && selected !== "missing" && action !== "reset") || action === "reconcile",
    );
    if (
      action === "reset" ||
      action === "reconcile" ||
      (action === "reply" && ["stopped", "complete"].includes(data.state))
    )
      $("reset").focus({ preventScroll: true });
  } catch (error) {
    clear(
      error instanceof TypeError || error.name === "TimeoutError"
        ? "Connection lost. Reset before you try again."
        : error.message,
    );
  } finally {
    busy = false;
    $("sample").readOnly = false;
    $("variants").disabled = false;
    for (const b of controls) b.removeAttribute("aria-disabled");
    expire();
  }
}
for (const b of scenarios)
  b.onclick = () => {
    const name = b.dataset.case;
    if (name === "missing") run("comment", "missing", name);
    else run(name, undefined, name);
  };
$("play").onclick = () => {
  if (busy) return;
  if (!steps.length) return run("run", undefined, "run");
  show(index === steps.length - 1 ? 0 : index, !timer);
};
$("prev").onclick = () => {
  if (!busy && index > 0) show(index - 1);
};
$("next").onclick = () => {
  if (!busy && index + 1 < steps.length) show(index + 1);
};
$("replay").onclick = () => {
  if (!busy) show(0, true);
};
$("jump").onchange = () => {
  if (!busy) show($("jump").selectedIndex);
};
$("proof").onclick = () => run("reconcile");
$("reset").onclick = () => run("reset", undefined, "run");
$("step").onsubmit = (e) => {
  e.preventDefault();
  if (busy) return;
  const value = $("sample").value.trim().toLowerCase();
  const waiting = view.state === "waiting";
  const set = waiting ? replies : comments;
  const key = Object.keys(set).find((k) => k.toLowerCase() === value);
  if (!key) {
    $("why").textContent = "Choose a sample. Other text stays in this browser.";
    return;
  }
  run(waiting ? "reply" : "comment", set[key]);
};
render(empty);

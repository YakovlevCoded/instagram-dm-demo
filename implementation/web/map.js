const byId = (id) => document.getElementById(id);
function svg(name, attrs = {}) {
  const element = document.createElementNS("http://www.w3.org/2000/svg", name);
  for (const [key, value] of Object.entries(attrs)) element.setAttribute(key, value);
  return element;
}
const icons = {
  visitor: "M3 4h18v13H9l-6 4z M7 9h10M7 12h6",
  gate: "M2 12 6 4h12l4 8v8H2z M2 12h6l2 3h4l2-3h6",
  db: "M4 6a8 3 0 1 0 16 0 8 3 0 1 0-16 0M4 6v12a8 3 0 0 0 16 0V6M4 12a8 3 0 0 0 16 0",
  worker:
    "M3 7h10M17 7h4M3 17h4M11 17h10 M13 7a2 2 0 1 0 4 0 2 2 0 1 0-4 0M7 17a2 2 0 1 0 4 0 2 2 0 1 0-4 0",
  sim: "m2 10 20-8-8 20-3-9z M11 13 22 2",
  inbound: "M4 6h16M4 12h16M4 18h16M8 4v4M15 10v4M10 16v4",
  facts: "M4 6h16M4 12h16M4 18h16M8 4v4M15 10v4M10 16v4",
  relay: "M3 8h17l-4-4M21 16H4l4 4",
  readers: "M4 20V10M12 20V4M20 20v-7",
};
for (const [id, d] of Object.entries(icons)) {
  const icon = svg("svg", { viewBox: "0 0 24 24", "aria-hidden": true });
  icon.append(svg("path", { d }));
  byId(id).prepend(icon);
}
const routes = {
  input: ["visitor", "inbound", "Event"],
  consume: ["inbound", "gate", "Read"],
  commit: ["gate", "db", "Commit"],
  offset: ["gate", "inbound", "Offset"],
  claim: ["db", "worker", "Command"],
  send: ["worker", "sim", "HTTP"],
  receipt: ["sim", "db", "Receipt"],
  outbox: ["db", "relay", "Fact"],
  publish: ["relay", "facts", "Publish"],
  read: ["facts", "readers", "Read"],
};
const reduced = matchMedia("(prefers-reduced-motion: reduce)");
const map = byId("map");
const wires = byId("wires");
let animation;
function animatePacket(path, packet, moving) {
  const total = path.getTotalLength();
  let elapsed = 0,
    last,
    frame;
  function place(fraction) {
    const { x, y } = path.getPointAtLength(total * fraction);
    packet.setAttribute("transform", `translate(${x} ${y})`);
  }
  function tick(now) {
    elapsed += Math.min(Math.max(now - (last ?? now), 0), 100);
    last = now;
    place(0.06 + 0.44 * Math.min(elapsed / 1350, 1));
    if (elapsed < 1350) frame = requestAnimationFrame(tick);
  }
  if (moving && !reduced.matches) {
    place(0.06);
    frame = requestAnimationFrame(tick);
  } else place(0.5);
  return () => cancelAnimationFrame(frame);
}
function edge(id, a, b) {
  if (id === "receipt") {
    const y = a.bottom + 18;
    return `M${a.x} ${a.bottom} V${y} H${b.x - b.height / 3} V${b.bottom + 9}`;
  }
  if (a.x === b.x || Math.abs(a.x - b.x) < 2) return `M${a.x} ${a.bottom}V${b.top - 9}`;
  const y = a.y + (id === "offset" ? 12 : id === "consume" ? -12 : 0);
  return a.x < b.x ? `M${a.right} ${y} H${b.left - 9}` : `M${a.left} ${y} H${b.right + 9}`;
}
let redraw;
export function draw(steps, index, moving) {
  redraw = () => draw(steps, index, false);
  animation?.();
  const current = steps[index];
  const active = current?.route;
  const mobile = map.clientWidth < 665;
  const past = new Set(steps.slice(0, index).map((s) => s.route));
  const points = {};
  for (const id of Object.keys(icons)) {
    const node = byId(id);
    const left = node.offsetLeft,
      top = node.offsetTop,
      height = node.offsetHeight;
    const right = left + node.offsetWidth,
      bottom = top + height;
    points[id] = { left, right, top, bottom, height, x: (left + right) / 2, y: (top + bottom) / 2 };
    node.classList.toggle(
      "done",
      [...past].some((r) => routes[r].includes(id)),
    );
    node.classList.toggle("active", active ? routes[active][1] === id : id === "visitor");
    node.classList.toggle("source", active && routes[active][0] === id);
  }
  map.classList.toggle("warning", !!current?.warning);
  wires.replaceChildren();
  for (const [id, [from, to]] of Object.entries(routes)) {
    const selected = active === id;
    const state = selected ? "selected" : past.has(id) ? "visited" : "future";
    const path = svg("path", { d: edge(id, points[from], points[to]), class: state });
    const marker = svg("marker", {
      id,
      markerWidth: 7,
      markerHeight: 8,
      orient: "auto",
      refX: 0,
      refY: 4,
      markerUnits: "userSpaceOnUse",
    });
    marker.append(svg("polygon", { points: "0,0 7,4 0,8", class: state }));
    path.setAttribute("marker-end", `url(#${id})`);
    wires.append(marker, path);
    if (!selected) continue;
    const packet = svg("g", { class: state });
    const vertical = Math.abs(points[from].x - points[to].x) < 2;
    const text = vertical || id === "receipt" || !mobile ? current.packet : "";
    if (
      text &&
      !mobile &&
      (vertical ||
        id === "receipt" ||
        Math.abs(points[from].x - points[to].x) - byId(from).offsetWidth > text.length * 7 + 26)
    ) {
      const width = text.length * 7 + 16;
      const x = vertical ? -width / 2 - 7 : 0;
      const y = id === "offset" ? 13 : id === "receipt" ? 0 : -13;
      const label = svg("text", { x, y: y + 4, "text-anchor": "middle" });
      label.textContent = text;
      packet.append(svg("rect", { x: x - width / 2, y: y - 10, rx: 10, width, height: 20 }), label);
    } else packet.append(svg("circle", { r: 4, fill: "currentColor" }));
    wires.append(packet);
    animation = animatePacket(path, packet, moving);
  }
}
new ResizeObserver(() => redraw?.()).observe(map);
reduced.addEventListener("change", () => redraw?.());

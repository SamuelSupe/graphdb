// A stable layout keeps the three labelled entities in the same place across visits.
const hubs = [
  [326, 284, 34],
  [532, 133, 23],
  [554, 414, 27],
  [158, 192, 15],
  [233, 434, 20],
  [360, 83, 12],
  [675, 263, 16],
  [420, 505, 13],
  [109, 345, 10],
  [450, 337, 12],
  [593, 258, 9],
];
const clusters = [
  [3, 4, 5, 6, 7, 8, 9, 10],
  [3, 5, 6, 9, 10],
  [4, 6, 7, 9, 10],
];

export function drawNetwork(network) {
  let seed = 893;
  const random = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  const points = hubs.slice();
  const lines = [];
  const pair = ([x, y]) => x + " " + y;
  const dot = ([x, y, r], color, alpha = 1) =>
    `<circle cx="${x}" cy="${y}" r="${r}" fill="${color}" opacity="${alpha}"/>`;

  function edge(a, b, bow, width, opacity) {
    const [x, y] = a;
    const [dx, dy] = [b[0] - x, b[1] - y];
    const ctrl = [x + dx / 2 - bow * dy, y + dy / 2 + bow * dx].map(Math.round);
    return `<path d="M${pair(a)} Q${pair(ctrl)} ${pair(b)}" stroke-width="${width}" opacity="${opacity}"/>`;
  }

  // Use an elliptical cloud with sparse outliers and short local connections.
  for (let i = 0; i < 255; i++) {
    const angle = random() * Math.PI * 2;
    const radius = Math.sqrt(random()) * (i < 200 ? 1 : 1.14);
    const x = Math.round(395 + 325 * radius * Math.cos(angle));
    const y = Math.round(298 + 244 * radius * Math.sin(angle) - (x - 395) * 0.12);
    const r = +(1.15 + random() ** 4 * 6.5).toFixed(1);
    const node = [x, y, r];
    const dist = (p) => Math.hypot(p[0] - x, p[1] - y);
    const near = [...points].sort((a, b) => dist(a) - dist(b));
    if (dist(near[0]) < near[0][2] + r + 6) continue;
    points.push(node);
    for (const n of near.slice(0, random() > 0.45 ? 3 : 2)) {
      if (dist(n) < 175) lines.push(edge(node, n, random() * 0.18 - 0.09, 0.85, 0.23));
    }
    if (random() > 0.55)
      lines.push(edge(node, hubs[Math.floor(random() * 3)], random() * 0.6 - 0.3, 0.7, 0.17));
  }

  const groups = clusters.map((links, i) => {
    const origin = hubs[i];
    const arcs = [];
    for (const k of links) {
      arcs.push(edge(origin, hubs[k], 0.08, 1.5, 0.72));
      arcs.push(edge(origin, hubs[k], -0.13, 0.8, 0.35));
    }
    for (const p of points.slice(hubs.length)) {
      if (Math.hypot(p[0] - origin[0], p[1] - origin[1]) < 190 && random() > 0.28) {
        arcs.push(edge(origin, p, (random() - 0.5) * 0.65, 0.95, 0.48));
      }
    }
    return `<g class="links-${i}">${arcs.join("")}</g>`;
  });

  const satellites = points
    .slice(hubs.length)
    .map((p, i) => dot(p, p[2] > 5.3 ? "url(#sphere)" : "#3968ff", i % 4 ? 0.88 : 0.33));
  network.querySelector("svg").innerHTML = `
    <defs>
      <radialGradient id="sphere" cx="32%" cy="22%" r="82%">
        <stop stop-color="#719eff"/><stop offset=".48" stop-color="#3465ff"/>
        <stop offset=".86" stop-color="#1542ef"/><stop offset="1" stop-color="#1431c7"/>
      </radialGradient>
    </defs>
    <g fill="none" stroke="currentColor">
      <g class="web">${lines.join("")}</g>
      <g class="connections">${groups.join("")}</g>
      <g class="orbits" stroke-width="1">
        <ellipse cx="395" cy="296" rx="344" ry="207" opacity=".25" transform="rotate(-24 395 296)"/>
        <ellipse cx="395" cy="296" rx="338" ry="236" opacity=".32" stroke-dasharray="2 6" transform="rotate(19 395 296)"/>
        <ellipse cx="395" cy="296" rx="326" ry="180" opacity=".26" transform="rotate(18 395 296)"/>
      </g>
      <path class="route" d="M532 133 Q393 120 326 284 Q391 416 554 414 Q651 255 532 133" stroke-width="2"/>
      <path class="pulse" d="M532 133 Q393 120 326 284 Q391 416 554 414 Q651 255 532 133" stroke-width="4" stroke-linecap="round"/>
    </g>
    <g class="satellites">${satellites.join("")}</g>
    ${hubs
      .map(
        ([x, y, r], i) => `<g class="hub-${i}">
      ${
        i < 3
          ? `<circle cx="${x}" cy="${y}" r="${r + 12}" fill="currentColor" fill-opacity=".09" stroke="currentColor" stroke-opacity=".38"/>
        <circle cx="${x}" cy="${y}" r="${r + 24}" fill="none" stroke="currentColor" stroke-dasharray="2 5" opacity=".65"/>`
          : ""
      }
      ${dot([x, y, r], "url(#sphere)")}
    </g>`,
      )
      .join("")}`;

  const labels = network.querySelectorAll("button");
  labels.forEach((label, i) =>
    label.addEventListener("click", () => {
      const active = network.dataset.active === String(i);
      if (active) delete network.dataset.active;
      else network.dataset.active = i;
      labels.forEach((item) =>
        item.setAttribute("aria-pressed", String(!active && label === item)),
      );
    }),
  );
}

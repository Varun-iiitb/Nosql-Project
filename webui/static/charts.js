/* Small SVG chart helpers (no library): columns, horizontal bars, line, stacked bars.
   Mark specs: bars <= 24px thick with a 4px rounded data end, square at the baseline,
   2px gaps between touching bars, 2px lines, hairline grid, hover tooltips. */
(function () {
  "use strict";
  const NS = "http://www.w3.org/2000/svg";
  const tip = () => document.getElementById("tooltip");

  function el(name, attrs, parent) {
    const n = document.createElementNS(NS, name);
    for (const k in attrs || {}) {
      const v = attrs[k];
      // CSS variables are only reliable as style properties, not SVG presentation attributes
      if ((k === "fill" || k === "stroke") && String(v).startsWith("var(")) n.style[k] = v;
      else n.setAttribute(k, v);
    }
    if (parent) parent.appendChild(n);
    return n;
  }

  /* axis maximum = 4 round steps (e.g. 0/40K/80K/120K/160K), so every tick is a clean number */
  function niceMax(v) {
    if (!(v > 0)) return 1;
    const p = Math.pow(10, Math.floor(Math.log10(v / 4)));
    for (const m of [1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]) if (m * p * 4 >= v) return m * p * 4;
    return 40 * p;
  }

  function compact(v) {
    const a = Math.abs(v);
    if (a >= 1e9) return (v / 1e9).toFixed(a >= 1e10 ? 0 : 1).replace(/\.0$/, "") + "B";
    if (a >= 1e6) return (v / 1e6).toFixed(a >= 1e7 ? 0 : 1).replace(/\.0$/, "") + "M";
    if (a >= 1e4) return (v / 1e3).toFixed(0) + "K";
    if (a >= 1000) return Math.round(v).toLocaleString("en-US");
    if (a > 0 && a < 1) return String(+v.toFixed(3));
    return String(+v.toFixed(1));
  }

  function showTip(evt, html) {
    const t = tip();
    t.innerHTML = html;
    t.hidden = false;
    const pad = 14, w = t.offsetWidth, h = t.offsetHeight;
    let x = evt.clientX + pad, y = evt.clientY + pad;
    if (x + w > window.innerWidth - 8) x = evt.clientX - w - pad;
    if (y + h > window.innerHeight - 8) y = evt.clientY - h - pad;
    t.style.left = x + "px";
    t.style.top = y + "px";
  }
  function hideTip() { tip().hidden = true; }

  function tipHtml(title, rows) {
    const esc = window.escapeHtml;
    return `<div class="tt-title">${esc(title)}</div>` +
      rows.map(([k, v]) => `<div class="tt-row"><span>${esc(k)}</span><span>${esc(v)}</span></div>`).join("");
  }

  /* vertical column, rounded top (data end), square at the baseline */
  function colPath(x, y0, w, y1) {
    const h = y0 - y1;
    if (h <= 0) return "";
    const r = Math.min(4, w / 2, h);
    return `M${x},${y0}V${y1 + r}Q${x},${y1} ${x + r},${y1}H${x + w - r}Q${x + w},${y1} ${x + w},${y1 + r}V${y0}Z`;
  }
  /* horizontal bar, rounded right end */
  function barPath(x0, y, x1, h) {
    const w = x1 - x0;
    if (w <= 0) return "";
    const r = Math.min(4, h / 2, w);
    return `M${x0},${y}H${x1 - r}Q${x1},${y} ${x1},${y + r}V${y + h - r}Q${x1},${y + h} ${x1 - r},${y + h}H${x0}Z`;
  }

  function yGrid(svg, m, W, H, max, fmt) {
    const g = el("g", { class: "grid" }, svg);
    for (let i = 0; i <= 4; i++) {
      const v = (max * i) / 4, y = m.t + H - (H * i) / 4;
      if (i > 0) el("line", { x1: m.l, x2: m.l + W, y1: y, y2: y }, g);
      const t = el("text", { x: m.l - 8, y: y + 4, "text-anchor": "end" }, svg);
      t.textContent = (fmt || compact)(v);
    }
    el("line", { class: "axis-line", x1: m.l, x2: m.l + W, y1: m.t + H, y2: m.t + H }, svg);
  }

  /* columns: data = [{label, value, tip:[[k,v]..], title}] */
  function columns(container, data, opt) {
    opt = opt || {};
    container.innerHTML = "";
    if (!data.length) { container.innerHTML = '<div class="empty">No data yet</div>'; return; }
    const width = Math.max(320, container.clientWidth || 600), height = opt.height || 220;
    const m = { t: 10, r: 8, b: 26, l: 48 }, W = width - m.l - m.r, H = height - m.t - m.b;
    const svg = el("svg", { viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": opt.label || "" }, container);
    const max = niceMax(opt.max || Math.max(...data.map((d) => d.value)));
    yGrid(svg, m, W, H, max, opt.yFormat);
    const band = W / data.length, bw = Math.max(1, Math.min(24, band - 2));
    const every = Math.max(1, Math.ceil(data.length / Math.max(1, Math.floor(W / (opt.labelWidth || 46)))));
    data.forEach((d, i) => {
      const x = m.l + i * band + (band - bw) / 2;
      const y1 = m.t + H - (H * d.value) / max;
      el("path", { d: colPath(x, m.t + H, bw, y1), fill: d.color || "var(--series-1)" }, svg);
      if (i % every === 0 || i === data.length - 1 && data.length < 40) {
        const t = el("text", { x: x + bw / 2, y: m.t + H + 16, "text-anchor": "middle" }, svg);
        t.textContent = d.short || d.label;
      }
      const hit = el("rect", { class: "hit", x: m.l + i * band, y: m.t, width: band, height: H }, svg);
      hit.addEventListener("mousemove", (e) => showTip(e, tipHtml(d.title || d.label, d.tip || [["Value", d.value.toLocaleString("en-US")]])));
      hit.addEventListener("mouseleave", hideTip);
    });
  }

  /* horizontal bars with labels on the left and the value at the tip */
  function hbars(container, data, opt) {
    opt = opt || {};
    container.innerHTML = "";
    if (!data.length) { container.innerHTML = '<div class="empty">No data</div>'; return; }
    const width = Math.max(320, container.clientWidth || 600);
    const rowH = 22, labelW = Math.min(opt.labelWidth || 260, width * 0.45);
    const m = { t: 4, r: 64, b: 4, l: labelW + 10 };
    const height = m.t + m.b + data.length * rowH, W = width - m.l - m.r;
    const svg = el("svg", { viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": opt.label || "" }, container);
    const max = Math.max(...data.map((d) => d.value)) || 1;
    el("line", { class: "axis-line", x1: m.l, x2: m.l, y1: m.t, y2: height - m.b }, svg);
    data.forEach((d, i) => {
      const y = m.t + i * rowH, bh = Math.min(14, rowH - 6);
      const label = el("text", { x: m.l - 8, y: y + rowH / 2 + 4, "text-anchor": "end" }, svg);
      let s = d.label;
      const maxChars = Math.floor(labelW / 6.4);
      if (s.length > maxChars) s = "…" + s.slice(s.length - maxChars + 1);
      label.textContent = s;
      const x1 = m.l + (W * d.value) / max;
      el("path", { d: barPath(m.l, y + (rowH - bh) / 2, x1, bh), fill: d.color || "var(--series-1)" }, svg);
      const v = el("text", { x: x1 + 6, y: y + rowH / 2 + 4, class: "label-strong" }, svg);
      v.textContent = (opt.valueFormat || compact)(d.value);
      const hit = el("rect", { class: "hit", x: 0, y, width, height: rowH }, svg);
      hit.addEventListener("mousemove", (e) => showTip(e, tipHtml(d.title || d.label, d.tip || [])));
      hit.addEventListener("mouseleave", hideTip);
    });
  }

  /* single-series line with crosshair: points = [{value, label, tip, tick}] */
  function line(container, points, opt) {
    opt = opt || {};
    container.innerHTML = "";
    if (!points.length) { container.innerHTML = '<div class="empty">No data</div>'; return; }
    const width = Math.max(320, container.clientWidth || 600), height = opt.height || 220;
    const m = { t: 10, r: 12, b: 26, l: 48 }, W = width - m.l - m.r, H = height - m.t - m.b;
    const svg = el("svg", { viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": opt.label || "" }, container);
    const max = niceMax(Math.max(...points.map((p) => p.value)));
    yGrid(svg, m, W, H, max, opt.yFormat);
    const n = points.length, X = (i) => m.l + (n === 1 ? W / 2 : (W * i) / (n - 1));
    const Y = (v) => m.t + H - (H * v) / max;
    let lastTickX = -1e9;
    points.forEach((p, i) => {
      if (p.tick && X(i) - lastTickX > 56) {
        const t = el("text", { x: X(i), y: m.t + H + 16, "text-anchor": "middle" }, svg);
        t.textContent = p.tick;
        lastTickX = X(i);
      }
    });
    const d = points.map((p, i) => `${i ? "L" : "M"}${X(i).toFixed(1)},${Y(p.value).toFixed(1)}`).join("");
    el("path", { d: d + `L${X(n - 1)},${m.t + H}L${X(0)},${m.t + H}Z`, fill: "var(--series-1)", opacity: 0.1 }, svg);
    el("path", { d, fill: "none", stroke: "var(--series-1)", "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }, svg);
    const cross = el("line", { class: "crosshair", y1: m.t, y2: m.t + H, visibility: "hidden" }, svg);
    const dot = el("circle", { r: 4.5, fill: "var(--series-1)", stroke: "var(--surface-1)", "stroke-width": 2, visibility: "hidden" }, svg);
    const hit = el("rect", { class: "hit", x: m.l, y: m.t, width: W, height: H }, svg);
    hit.addEventListener("mousemove", (e) => {
      const box = svg.getBoundingClientRect();
      const sx = ((e.clientX - box.left) / box.width) * width;
      const i = Math.max(0, Math.min(n - 1, Math.round(((sx - m.l) / W) * (n - 1))));
      const p = points[i];
      cross.setAttribute("x1", X(i)); cross.setAttribute("x2", X(i)); cross.setAttribute("visibility", "visible");
      dot.setAttribute("cx", X(i)); dot.setAttribute("cy", Y(p.value)); dot.setAttribute("visibility", "visible");
      showTip(e, tipHtml(p.label, p.tip || []));
    });
    hit.addEventListener("mouseleave", () => { cross.setAttribute("visibility", "hidden"); dot.setAttribute("visibility", "hidden"); hideTip(); });
  }

  /* stacked horizontal bars: rows = [{label, parts:[..]}], series = [{name, color}] */
  function stacked(container, rows, series, opt) {
    opt = opt || {};
    container.innerHTML = "";
    if (!rows.length) { container.innerHTML = '<div class="empty">No runs</div>'; return; }
    const legend = document.createElement("div");
    legend.className = "legend";
    legend.innerHTML = series.map((s) => `<span><i style="background:${s.color}"></i>${window.escapeHtml(s.name)}</span>`).join("");
    container.appendChild(legend);
    const holder = document.createElement("div");
    container.appendChild(holder);
    const width = Math.max(320, container.clientWidth || 600), rowH = 40, labelW = 130;
    const m = { t: 6, r: 70, b: 22, l: labelW };
    const height = m.t + m.b + rows.length * rowH, W = width - m.l - m.r;
    const svg = el("svg", { viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": opt.label || "" }, holder);
    const max = niceMax(Math.max(...rows.map((r) => r.parts.reduce((a, b) => a + b, 0))));
    const g = el("g", { class: "grid" }, svg);
    for (let i = 0; i <= 4; i++) {
      const x = m.l + (W * i) / 4;
      if (i > 0) el("line", { x1: x, x2: x, y1: m.t, y2: height - m.b }, g);
      const t = el("text", { x, y: height - 6, "text-anchor": "middle" }, svg);
      t.textContent = compact((max * i) / 4) + (opt.unit || "");
    }
    rows.forEach((r, ri) => {
      const y = m.t + ri * rowH, bh = 20, by = y + (rowH - bh) / 2;
      const name = el("text", { x: 0, y: by + bh / 2 + 4, class: "label-strong" }, svg);
      name.textContent = r.label;
      let x = m.l;
      const total = r.parts.reduce((a, b) => a + b, 0);
      r.parts.forEach((v, si) => {
        const w = (W * v) / max;
        if (w <= 0) return;
        const last = si === r.parts.length - 1 || r.parts.slice(si + 1).every((q) => q <= 0);
        const gap = last ? 0 : 2;
        const d = last ? barPath(x, by, x + w, bh) : `M${x},${by}H${x + Math.max(0, w - gap)}V${by + bh}H${x}Z`;
        el("path", { d, fill: series[si].color }, svg);
        x += w;
      });
      const t = el("text", { x: x + 6, y: by + bh / 2 + 4, class: "label-strong" }, svg);
      t.textContent = total.toFixed(1) + (opt.unit || "");
      const hit = el("rect", { class: "hit", x: 0, y, width, height: rowH }, svg);
      hit.addEventListener("mousemove", (e) => showTip(e, tipHtml(r.title || r.label,
        series.map((s, si) => [s.name, r.parts[si].toFixed(1) + (opt.unit || "")]).concat([["Total", total.toFixed(1) + (opt.unit || "")]]))));
      hit.addEventListener("mouseleave", hideTip);
    });
  }

  window.Charts = { columns, hbars, line, stacked, compact };
})();

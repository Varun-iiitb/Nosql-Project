/* NASA Log ETL - web interface.  Talks to webui/server.py (JSON API). */
(function () {
  "use strict";

  // ------------------------------------------------------------------ utils
  const $ = (sel, root) => (root || document).querySelector(sel);
  const esc = (s) => String(s == null ? "" : s).replace(/[&<>"']/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  window.escapeHtml = esc;
  const int = (v) => (v == null ? "–" : Math.round(v).toLocaleString("en-US"));
  const num = (v, d = 2) => (v == null ? "–" : Number(v).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d }));
  const sec = (v) => (v == null ? "–" : `${num(v, v < 10 ? 2 : 1)} s`);
  const when = (iso) => (iso ? new Date(iso).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "medium" }) : "–");
  const shortWhen = (iso) => (iso ? new Date(iso).toLocaleString(undefined, { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" }) : "–");
  const qShort = (q) => q.split("_")[0].toUpperCase();
  const bytes = (v) => {
    if (v == null) return "–";
    const u = ["B", "KB", "MB", "GB", "TB"]; let i = 0, x = v;
    while (x >= 1024 && i < u.length - 1) { x /= 1024; i++; }
    return `${x.toFixed(i ? 1 : 0)} ${u[i]}`;
  };
  const statusPill = (node, status) => {
    node.className = `status-pill ${status}`;
    node.textContent = { running: "Running", success: "Succeeded", failed: "Failed", cancelled: "Cancelled",
      SUCCESS: "Succeeded", FAILED: "Failed", RUNNING: "Running" }[status] || status;
  };

  async function api(path, opts) {
    opts = opts || {};
    const init = { method: opts.method || "GET", headers: {} };
    if (opts.body !== undefined) {
      init.headers["Content-Type"] = "application/json";
      init.body = JSON.stringify(opts.body);
    }
    if (init.method !== "GET") init.headers["X-Requested-With"] = "nasa-web";
    const res = await fetch(path, init);
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error((data && data.error) || `HTTP ${res.status}`);
    return data;
  }

  const store = {
    get(k) { try { return localStorage.getItem(k); } catch (e) { return null; } },
    set(k, v) { try { localStorage.setItem(k, v); } catch (e) { /* private mode */ } },
  };

  // ------------------------------------------------------------------ state
  const S = { info: null, engines: null, runs: [], job: null, jobSince: 0, jobTimer: null, pipeline: null };

  // ------------------------------------------------------------------ theme
  function applyTheme(t) {
    if (t) document.documentElement.setAttribute("data-theme", t);
    else document.documentElement.removeAttribute("data-theme");
  }
  applyTheme(store.get("theme"));
  $("#theme-toggle").addEventListener("click", () => {
    const dark = document.documentElement.getAttribute("data-theme") === "dark" ||
      (!document.documentElement.getAttribute("data-theme") && matchMedia("(prefers-color-scheme: dark)").matches);
    const next = dark ? "light" : "dark";
    applyTheme(next); store.set("theme", next);
    rerenderCharts();
  });

  // ------------------------------------------------------------------ router
  function route() {
    const [tab, arg] = (location.hash.slice(1) || "run").split("/");
    const name = ["run", "results", "compare", "runs", "engines"].includes(tab) ? tab : "run";
    document.querySelectorAll(".tab").forEach((s) => (s.hidden = s.id !== `tab-${name}`));
    document.querySelectorAll(".tabs a").forEach((a) => a.classList.toggle("active", a.dataset.tab === name));
    if (name === "results") openResults(arg ? decodeURIComponent(arg) : null);
    if (name === "compare") openCompare();
    if (name === "runs") openRuns();
    if (name === "engines") renderEngines();
  }
  window.addEventListener("hashchange", route);

  // ------------------------------------------------------------------ engines
  async function refreshEngines() {
    try {
      S.engines = await api("/api/engines");
    } catch (e) {
      S.engines = null;
    }
    renderEnginePills();
    renderPipelineNote();
    if (!$("#tab-engines").hidden) renderEngines();
  }

  function engine(name) {
    return S.engines && S.engines.engines.find((e) => e.name === name);
  }

  function renderEnginePills() {
    const box = $("#engine-pills");
    if (!S.engines) { box.innerHTML = '<span class="engine-pill"><span class="dot down"></span>server unreachable</span>'; return; }
    box.innerHTML = S.engines.engines.filter((e) => e.port).map((e) =>
      `<span class="engine-pill" title="${esc(e.display)} ${e.up ? "is running" : "is not running"}">` +
      `<span class="dot ${e.up ? "up" : "down"}"></span>${esc(e.display)}</span>`).join("");
  }

  function renderEngines() {
    const cards = $("#engine-cards");
    if (!S.engines) { cards.innerHTML = '<div class="empty">The web server is not reachable.</div>'; return; }
    const busy = S.job && S.job.status === "running";
    cards.innerHTML = S.engines.engines.map((e) => {
      const state = e.up === null ? '<span class="e-state">on demand</span>'
        : `<span class="e-state ${e.up ? "up" : "down"}">${e.up ? "Running" : "Stopped"}${e.port ? ` · port ${e.port}` : ""}</span>`;
      const buttons = e.managed ? `<div class="e-buttons">
          <button class="btn small" data-engine="start:${e.name}" ${e.up || busy ? "disabled" : ""}>Start</button>
          <button class="btn small" data-engine="stop:${e.name}" ${!e.up || busy ? "disabled" : ""}>Stop</button></div>` : "";
      return `<div class="engine-card"><div class="e-head"><span class="dot ${e.up === null ? "" : e.up ? "up" : "down"}"></span>${esc(e.display)}</div>
        ${state}<div class="muted small">${esc(e.note)}</div>${buttons}</div>`;
    }).join("");
    const mem = S.engines.memory || {};
    if (mem.MemTotal) {
      const used = mem.MemTotal - mem.MemAvailable, pct = Math.round((100 * used) / mem.MemTotal);
      const swap = (mem.SwapTotal || 0) - (mem.SwapFree || 0);
      $("#memory-panel").innerHTML = `<div class="panel-head row"><h2>Memory of the Linux VM</h2>
          <span class="muted small">${int(used)} of ${int(mem.MemTotal)} MiB in use · swap ${int(swap)} MiB</span></div>
        <div class="meter ${pct > 85 ? "bad" : pct > 65 ? "warn" : ""}" role="meter" aria-valuenow="${pct}" aria-valuemin="0" aria-valuemax="100"><div style="width:${pct}%"></div></div>
        <div class="muted small">${pct}% used. Idle MongoDB and HiveServer2 hold several GB; a Pig or MapReduce JVM then has to swap, which distorts the runtime.</div>`;
    }
  }

  document.addEventListener("click", async (e) => {
    const b = e.target.closest("[data-engine]");
    if (!b) return;
    const [action, target] = b.dataset.engine.split(":");
    try {
      const job = await api("/api/engines", { method: "POST", body: { action, target } });
      followJob(job);
      if (location.hash !== "#engines" && !location.hash.startsWith("#run")) location.hash = "#engines";
    } catch (err) { alert(err.message); }
  });

  // ------------------------------------------------------------------ run form
  function renderRunForm() {
    const info = S.info;
    $("#pipeline-cards").innerHTML = info.pipelines.map((p) => {
      const tag = p.name === "mongodb" ? "needs the MongoDB server" : p.name === "hive" ? "needs HiveServer2" : "own JVM per run";
      return `<label class="choice ${p.implemented ? "" : "disabled"}">
        <input type="radio" name="pipeline" value="${p.name}" ${p.implemented ? "" : "disabled"}>
        <div class="c-title">${esc(p.display)}</div>
        <div class="c-sub">${esc(p.engine)}</div>
        <span class="c-tag">${tag}</span></label>`;
    }).join("");
    $("#pipeline-cards").addEventListener("change", (e) => { S.pipeline = e.target.value; renderPipelineNote(); });

    const bs = $("#batch-size");
    bs.value = info.default_batch_size;
    $("#batch-presets").innerHTML = [50000, 100000, 250000, 500000].map((v) =>
      `<button type="button" class="chip" data-bs="${v}">${v.toLocaleString("en-US")}</button>`).join("");
    $("#batch-presets").addEventListener("click", (e) => {
      const c = e.target.closest("[data-bs]");
      if (c) { bs.value = c.dataset.bs; updateBatchHint(); }
    });
    bs.addEventListener("input", updateBatchHint);
    updateBatchHint();

    $("#query-cards").innerHTML = info.queries.map((q) => `<label class="choice">
        <input type="checkbox" name="queries" value="${q.name}" checked>
        <div class="c-title">${q.short} · ${esc(q.title)}</div>
        <div class="c-sub">${esc(q.columns.join(", "))}</div></label>`).join("");
    $("#queries-all").addEventListener("click", () =>
      document.querySelectorAll('input[name="queries"]').forEach((c) => (c.checked = true)));
    $("#per-batch").checked = info.per_batch_results;
    $("#input-files").innerHTML = info.input_files.map(esc).join("<br>") +
      (info.total_records ? `<div class="muted">${int(info.total_records)} records</div>` : "");
  }

  function updateBatchHint() {
    const v = parseInt($("#batch-size").value, 10), total = S.info && S.info.total_records;
    document.querySelectorAll("#batch-presets .chip").forEach((c) => c.classList.toggle("active", +c.dataset.bs === v));
    const hint = $("#batch-hint");
    if (!(v > 0)) { hint.textContent = "Enter a positive number of records."; return; }
    if (!total) { hint.textContent = "Counting the input records…"; return; }
    const n = Math.ceil(total / v);
    hint.textContent = `${int(total)} input records → ${int(n)} batch${n === 1 ? "" : "es"} (IDs 1 … ${int(n)}), ` +
      `average batch size ${num(total / n)} records` + (total % v ? `, last batch ${int(total - (n - 1) * v)} records` : "");
  }

  function renderPipelineNote() {
    const note = $("#pipeline-note");
    if (!note || !S.pipeline || !S.engines) { if (note) note.hidden = true; return; }
    const mongo = engine("mongodb"), hive = engine("hive"), p = S.pipeline;
    let html = "", cls = "note";
    if (p === "mongodb" && !mongo.up) {
      cls += " bad"; html = `The MongoDB server is not running. <button type="button" class="btn small" data-engine="start:mongodb">Start MongoDB</button>`;
    } else if (p === "hive" && !hive.up) {
      cls += " bad"; html = `HiveServer2 is not running (it takes about 30 s to start). <button type="button" class="btn small" data-engine="start:hive">Start HiveServer2</button>`;
    } else if ((p === "pig" || p === "mapreduce") && (mongo.up || hive.up)) {
      html = `${[mongo.up && "MongoDB", hive.up && "HiveServer2"].filter(Boolean).join(" and ")} ${mongo.up && hive.up ? "are" : "is"} running and holding memory.
        For a fair runtime, stop ${mongo.up && hive.up ? "them" : "it"} first. <button type="button" class="btn small" data-engine="stop:all">Stop MongoDB + HiveServer2</button>`;
    } else if (p === "mongodb" && hive.up) {
      cls += " info"; html = `HiveServer2 is also running. For a fair runtime stop it: <button type="button" class="btn small" data-engine="stop:hive">Stop HiveServer2</button>`;
    } else if (p === "hive" && mongo.up) {
      cls += " info"; html = `MongoDB is also running. For a fair runtime stop it: <button type="button" class="btn small" data-engine="stop:mongodb">Stop MongoDB</button>`;
    }
    note.className = cls;
    note.innerHTML = html;
    note.hidden = !html;
  }

  $("#run-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const err = $("#run-form-error");
    err.textContent = "";
    const pipeline = (document.querySelector('input[name="pipeline"]:checked') || {}).value;
    const queries = [...document.querySelectorAll('input[name="queries"]:checked')].map((c) => c.value);
    const batch = parseInt($("#batch-size").value, 10);
    if (!pipeline) { err.textContent = "Choose a pipeline."; return; }
    if (!(batch > 0)) { err.textContent = "The batch size must be a positive whole number."; return; }
    if (!queries.length) { err.textContent = "Select at least one query."; return; }
    try {
      const job = await api("/api/run", { method: "POST", body: { pipeline, batch_size: batch, queries, per_batch: $("#per-batch").checked } });
      followJob(job);
    } catch (ex) { err.textContent = ex.message; }
  });

  // ------------------------------------------------------------------ jobs
  function followJob(job) {
    S.job = job;
    S.jobSince = 0;
    if (job.kind === "run") {
      $("#live-log").textContent = "";
      showLive(job);
      $("#run-form").hidden = true;
      if (!location.hash.startsWith("#run")) location.hash = "#run";
    } else if (job.kind === "verify") {
      $("#verify-log").textContent = "";
      $("#verify-dialog").hidden = false;
    } else {
      $("#engine-job-log").textContent = "";
      $("#engine-job").hidden = false;
    }
    clearTimeout(S.jobTimer);
    pollJob();
  }

  async function pollJob() {
    const job = S.job;
    if (!job) return;
    let v;
    try {
      v = await api(`/api/jobs/${job.id}?since=${S.jobSince}`);
    } catch (e) {
      S.jobTimer = setTimeout(pollJob, 2000);
      return;
    }
    S.jobSince = v.line_count;
    Object.assign(job, v);
    const out = { run: "#live-log", verify: "#verify-log", engine: "#engine-job-log" }[job.kind];
    const pre = $(out);
    if (v.lines.length) {
      const atBottom = pre.scrollTop + pre.clientHeight >= pre.scrollHeight - 30;
      pre.textContent += v.lines.join("\n") + "\n";
      if (atBottom) pre.scrollTop = pre.scrollHeight;
    }
    if (job.kind === "run") showLive(job);
    if (job.kind === "verify") statusPill($("#verify-status"), job.status);
    if (job.kind === "engine") { $("#engine-job-title").textContent = job.title; statusPill($("#engine-job-status"), job.status); }
    if (job.status === "running") {
      S.jobTimer = setTimeout(pollJob, 1000);
    } else {
      refreshEngines();
      loadRuns();
    }
  }

  const PHASES = ["prepare", "ingest", "queries", "load", "done"];
  function showLive(job) {
    $("#live").hidden = false;
    const m = job.meta || {};
    $("#live-eyebrow").textContent = job.status === "running" ? "Run in progress" : "Run finished";
    $("#live-title").textContent = `${m.display || ""} · batch size ${int(m.batch_size)} · ${(m.queries || []).map(qShort).join(", ")}`;
    $("#live-runid").textContent = job.run_id ? `run_id ${job.run_id}` : "";
    statusPill($("#live-status"), job.status);
    $("#live-elapsed").textContent = `${num(job.elapsed, 1)} s`;
    $("#live-cancel").hidden = job.status !== "running";
    const pi = PHASES.indexOf(job.phase);
    document.querySelectorAll("#live-stepper li").forEach((li, i) => {
      li.classList.toggle("done", i < pi || job.phase === "done");
      li.classList.toggle("active", i === pi && job.phase !== "done" && job.status === "running");
    });
    const nb = job.batches.length, exp = m.expected_batches, recs = job.batches.reduce((a, b) => a + b.records, 0);
    let pct = 0, text = "Starting the engine…";
    if (job.phase === "ingest" || (job.phase === "prepare" && nb)) {
      pct = exp ? (100 * nb) / exp : 0; text = `Batch ${nb}${exp ? ` of ${exp}` : ""} loaded and transformed`;
    } else if (job.phase === "prepare") {
      text = "Preparing the engine (not timed)…";
    } else if (job.phase === "queries" || job.phase === "load") {
      const steps = m.query_steps || 1;
      pct = (100 * job.queries.length) / steps;
      text = job.phase === "load" ? "Writing the results to PostgreSQL…" : `Query step ${job.queries.length + 1} of ${steps} running`;
    } else if (job.phase === "done") { pct = 100; text = "Results committed in PostgreSQL"; }
    if (job.status === "failed") text = "The run failed - see the console output below";
    if (job.status === "cancelled") text = "The run was cancelled";
    $("#live-bar").style.width = `${Math.min(100, pct)}%`;
    $("#live-progress-text").textContent = text;
    $("#live-records").textContent = nb ? `${int(recs)} records` : "";
    if (nb !== S.liveBatches) {
      S.liveBatches = nb;
      Charts.columns($("#live-batch-chart"), job.batches.map((b) => ({
        label: `Batch ${b.batch_id}`, short: String(b.batch_id), value: b.seconds,
        tip: [["Records", int(b.records)], ["Load + transform", sec(b.seconds)]],
      })), { height: 190, yFormat: (v) => `${Charts.compact(v)} s`, labelWidth: 28 });
    }
    $("#live-queries").innerHTML = job.queries.length ? job.queries.map((q) =>
      `<tr><td>${qShort(q.query)} ${esc(q.query.split("_").slice(1).join(" "))}</td><td>${q.scope}</td><td class="num">${int(q.rows)}</td><td class="num">${num(q.seconds)}</td></tr>`).join("")
      : `<tr><td colspan="4" class="muted">Queries start after the last batch.</td></tr>`;
    $("#live-done").hidden = job.status === "running";
    $("#live-open").hidden = !(job.status === "success" && job.run_id);
    $("#live-verify").hidden = !(job.status === "success" && job.run_id);
  }

  $("#live-cancel").addEventListener("click", async () => {
    if (!S.job || !confirm("Cancel this run? It will be marked FAILED in PostgreSQL.")) return;
    try { await api(`/api/jobs/${S.job.id}/cancel`, { method: "POST", body: {} }); } catch (e) { alert(e.message); }
  });
  $("#live-open").addEventListener("click", () => { location.hash = `#results/${encodeURIComponent(S.job.run_id)}`; });
  $("#live-verify").addEventListener("click", () => startVerify(S.job.run_id));
  $("#live-again").addEventListener("click", () => {
    $("#live").hidden = true; $("#run-form").hidden = false; S.liveBatches = -1;
  });

  async function startVerify(runId) {
    try { followJob(await api("/api/verify", { method: "POST", body: { run_id: runId } })); }
    catch (e) { alert(e.message); }
  }
  $("#verify-close").addEventListener("click", () => ($("#verify-dialog").hidden = true));

  // ------------------------------------------------------------------ runs
  async function loadRuns() {
    try { S.runs = await api("/api/runs"); } catch (e) { S.runs = []; }
    fillRunSelects();
    if (!$("#tab-runs").hidden) openRuns();
  }

  const runLabel = (r) => `${shortWhen(r.started_at)} · ${({ pig: "Pig", mapreduce: "MapReduce", mongodb: "MongoDB", hive: "Hive" })[r.pipeline]}` +
    ` · batch ${int(r.batch_size)}${r.status !== "SUCCESS" ? ` · ${r.status}` : ""}${r.input_files && !r.input_files.includes("NASA_access_log") ? " · sample" : ""}`;

  function fillRunSelects() {
    const ok = S.runs.filter((r) => r.status === "SUCCESS");
    for (const id of ["#cmp-a", "#cmp-b"]) {
      const sel = $(id), keep = sel.value;
      sel.innerHTML = ok.map((r) => `<option value="${esc(r.run_id)}">${esc(runLabel(r))}</option>`).join("");
      if (keep) sel.value = keep;
    }
    if (!$("#cmp-a").value && ok[0]) $("#cmp-a").value = ok[0].run_id;
    if (ok.length > 1 && (!$("#cmp-b").value || $("#cmp-b").value === $("#cmp-a").value)) {
      const other = ok.find((r) => r.pipeline !== ok[0].pipeline && r.batch_size === ok[0].batch_size) || ok[1];
      $("#cmp-b").value = other.run_id;
    }
    const rs = $("#result-run"), keep = rs.value;
    rs.innerHTML = S.runs.map((r) => `<option value="${esc(r.run_id)}">${esc(runLabel(r))}</option>`).join("");
    if (keep) rs.value = keep;
  }

  function openRuns() {
    const t = $("#runs-table");
    if (!S.runs.length) { t.innerHTML = '<tr><td class="empty">No runs stored yet.</td></tr>'; return; }
    t.innerHTML = `<thead><tr><th>Started</th><th>Pipeline</th><th>Status</th><th class="num">Batch size</th><th class="num">Batches</th>
      <th class="num">Records</th><th class="num">Malformed</th><th class="num">Runtime</th><th>Queries</th><th>Run ID</th></tr></thead><tbody>` +
      S.runs.map((r) => `<tr class="clickable" data-run="${esc(r.run_id)}">
        <td>${esc(shortWhen(r.started_at))}</td><td>${esc(({ pig: "Apache Pig", mapreduce: "Hadoop MapReduce", mongodb: "MongoDB", hive: "Apache Hive" })[r.pipeline])}</td>
        <td><span class="status-pill ${r.status === "SUCCESS" ? "success" : r.status === "RUNNING" ? "running" : "failed"}">${esc(r.status.toLowerCase())}</span></td>
        <td class="num">${int(r.batch_size)}</td><td class="num">${int(r.num_batches)}</td><td class="num">${int(r.total_records)}</td>
        <td class="num">${int(r.malformed_records)}</td><td class="num">${r.runtime_seconds == null ? "–" : num(r.runtime_seconds, 1) + " s"}</td>
        <td>${esc((r.queries || "q1,q2,q3").split(",").map(qShort).join(" "))}</td><td class="mono small">${esc(r.run_id)}</td></tr>`).join("") + "</tbody>";
  }
  $("#runs-table").addEventListener("click", (e) => {
    const tr = e.target.closest("[data-run]");
    if (tr) location.hash = `#results/${encodeURIComponent(tr.dataset.run)}`;
  });

  // ------------------------------------------------------------------ results
  const R = { run: null, data: null, scope: "RUN", batch: 1, results: null };
  const SERIES = [
    { key: "ingest_seconds", name: "Load + transform batches", color: "var(--series-1)" },
    { key: "query_seconds", name: "Queries", color: "var(--series-2)" },
    { key: "load_seconds", name: "Write to PostgreSQL", color: "var(--series-3)" },
  ];

  async function openResults(runId) {
    if (!S.runs.length) await loadRuns();
    const body = $("#result-body");
    if (!runId) {
      const latest = S.runs.find((r) => r.status === "SUCCESS") || S.runs[0];
      if (!latest) { body.innerHTML = '<div class="panel empty">No runs stored yet. Start one under “New run”.</div>'; return; }
      runId = latest.run_id;
    }
    $("#result-run").value = runId;
    body.innerHTML = '<div class="panel empty">Loading…</div>';
    try {
      R.data = await api(`/api/runs/${encodeURIComponent(runId)}`);
      R.run = R.data.run;
      R.scope = "RUN"; R.batch = 1;
      await loadResults();
    } catch (e) { body.innerHTML = `<div class="panel empty">${esc(e.message)}</div>`; }
  }
  $("#result-run").addEventListener("change", (e) => { location.hash = `#results/${encodeURIComponent(e.target.value)}`; });

  async function loadResults() {
    const q = R.scope === "RUN" ? "scope=RUN" : `scope=BATCH&batch=${R.batch}`;
    R.results = (await api(`/api/runs/${encodeURIComponent(R.run.run_id)}/results?${q}`)).results;
    renderResults();
  }

  function renderResults() {
    const r = R.run, d = R.data, body = $("#result-body");
    const hasBatchScope = d.query_meta.some((q) => q.result_scope === "BATCH");
    const total = SERIES.reduce((a, s) => a + (r[s.key] || 0), 0);
    const split = total ? SERIES.map((s) => {
      const v = r[s.key] || 0, pct = (100 * v) / total;
      return `<div style="flex:${Math.max(v, 0)} 0 0;background:${s.color}" title="${esc(s.name)}: ${num(v, 1)} s">${pct >= 12 ? `${num(v, 1)} s` : ""}</div>`;
    }).join("") : "";
    body.innerHTML = `
      <div class="run-head">
        <div><div class="eyebrow">${esc(r.display)} pipeline</div>
          <h2 class="mono">${esc(r.run_id)}</h2>
          <div class="muted small">${esc(r.engine_version || "")}</div></div>
        <div class="actions"><span class="status-pill ${r.status === "SUCCESS" ? "success" : r.status === "RUNNING" ? "running" : "failed"}">${esc(r.status.toLowerCase())}</span>
          ${r.status === "SUCCESS" ? '<button class="btn" id="res-verify" type="button">Run reference check</button>' : ""}</div>
      </div>
      ${r.error_message ? `<div class="note bad">${esc(r.error_message)}</div>` : ""}
      <div class="tiles">
        <div class="tile hero"><div class="t-label">Runtime</div><div class="t-value">${r.runtime_seconds == null ? "–" : num(r.runtime_seconds, 1) + " s"}</div><div class="t-sub">read input → results committed</div></div>
        <div class="tile"><div class="t-label">Records processed</div><div class="t-value">${int(r.total_records)}</div><div class="t-sub">${int(r.parsed_records)} parsed</div></div>
        <div class="tile"><div class="t-label">Malformed records</div><div class="t-value">${int(r.malformed_records)}</div><div class="t-sub">kept, counted, excluded</div></div>
        <div class="tile"><div class="t-label">Batch size</div><div class="t-value">${int(r.batch_size)}</div><div class="t-sub">records per batch</div></div>
        <div class="tile"><div class="t-label">Batches</div><div class="t-value">${int(r.num_batches)}</div><div class="t-sub">${r.num_batches ? `batch IDs 1 … ${int(r.num_batches)}` : ""}</div></div>
        <div class="tile"><div class="t-label">Average batch size</div><div class="t-value">${num(r.avg_batch_size)}</div><div class="t-sub">records ÷ batches</div></div>
      </div>
      ${total ? `<div class="panel"><div class="panel-head"><h2>Where the runtime went</h2></div>
        <div class="split-bar" role="img" aria-label="Runtime split">${split}</div>
        <div class="legend">${SERIES.map((s) => `<span><i style="background:${s.color}"></i>${esc(s.name)} · ${num(r[s.key] || 0, 1)} s</span>`).join("")}</div></div>` : ""}
      <div class="two-col">
        <div class="panel"><div class="panel-head"><h2>Execution metadata</h2></div>
          <table class="kv">
            <tr><th>Selected pipeline</th><td>${esc(r.display)} (<code>${esc(r.pipeline)}</code>)</td></tr>
            <tr><th>Engine</th><td>${esc(r.engine_version || "–")}</td></tr>
            <tr><th>Queries run</th><td>${r.queries_selected.map(qShort).join(", ")}${r.queries_selected.length < 3 ? " (selected by the user)" : " (all)"}</td></tr>
            <tr><th>Started (input read begins)</th><td>${esc(when(r.started_at))}</td></tr>
            <tr><th>Finished (results committed)</th><td>${esc(when(r.finished_at))}</td></tr>
            <tr><th>Input files</th><td class="mono small">${(r.input_files || "").split("\n").map(esc).join("<br>")}</td></tr>
            <tr><th>Host</th><td>${esc(r.host_name || "–")}</td></tr>
          </table></div>
        <div class="panel"><div class="panel-head"><h2>Query execution</h2></div>
          ${d.query_meta.length ? `<table class="data compact"><thead><tr><th>Query</th><th>Scope</th><th class="num">Rows</th><th class="num">Time (s)</th><th>Executed at</th></tr></thead><tbody>
            ${d.query_meta.map((q) => `<tr><td>${esc(q.query_name)}</td><td>${q.result_scope}</td><td class="num">${int(q.row_count)}</td><td class="num">${num(q.duration_seconds)}</td><td class="small">${esc(shortWhen(q.executed_at))}</td></tr>`).join("")}
            </tbody></table>` : '<div class="muted">No queries stored for this run.</div>'}</div>
      </div>
      <div class="scope-bar">
        <div class="seg" role="group" aria-label="Result scope">
          <button type="button" data-scope="RUN" class="${R.scope === "RUN" ? "active" : ""}">Whole run</button>
          <button type="button" data-scope="BATCH" class="${R.scope === "BATCH" ? "active" : ""}" ${hasBatchScope ? "" : 'disabled title="per-batch results were not stored for this run"'}>Per batch</button>
        </div>
        ${R.scope === "BATCH" ? `<label class="field inline"><span>Batch ID</span><select id="res-batch">${d.batches.map((b) =>
          `<option value="${b.batch_id}" ${b.batch_id === R.batch ? "selected" : ""}>${b.batch_id} (records ${int(b.first_record_no)} – ${int(b.first_record_no + b.record_count - 1)})</option>`).join("")}</select></label>` : ""}
        <span class="muted small">${R.scope === "RUN" ? `Results over all ${int(r.num_batches)} batches (stored with batch_id NULL, scope RUN).` : `Results of batch ${R.batch} only (scope BATCH).`}</span>
      </div>
      <div id="q-cards"></div>
      <div class="panel"><div class="panel-head row"><h2>Batches</h2><span class="muted small">load + transform time of every batch</span></div>
        <div class="chart" id="chart-batches"></div>
        <div class="table-scroll" style="margin-top:12px"><table class="data compact"><thead><tr><th class="num">Batch ID</th><th class="num">First record #</th><th class="num">Batch size</th><th class="num">Parsed</th><th class="num">Malformed</th><th class="num">Time (s)</th></tr></thead><tbody>
          ${d.batches.map((b) => `<tr><td class="num">${b.batch_id}</td><td class="num">${int(b.first_record_no)}</td><td class="num">${int(b.record_count)}</td><td class="num">${int(b.parsed_count)}</td><td class="num">${int(b.malformed_count)}</td><td class="num">${num(b.duration_seconds)}</td></tr>`).join("")}
        </tbody></table></div></div>`;
    $("#q-cards").innerHTML = S.info.queries.map((q) => queryCard(q)).join("");
    drawResultCharts();
    body.querySelectorAll("[data-scope]").forEach((b) => b.addEventListener("click", async () => {
      if (b.disabled || R.scope === b.dataset.scope) return;
      R.scope = b.dataset.scope; await loadResults();
    }));
    const bsel = $("#res-batch");
    if (bsel) bsel.addEventListener("change", async () => { R.batch = +bsel.value; await loadResults(); });
    const vb = $("#res-verify");
    if (vb) vb.addEventListener("click", () => startVerify(r.run_id));
  }

  function queryCard(q) {
    const rows = R.results[q.name];
    const head = `<div class="panel query-card"><div class="panel-head"><h2>${q.short} · ${esc(q.title)}</h2>`;
    if (rows === null || rows === undefined) return `${head}<div class="q-meta">not selected for this run</div></div></div>`;
    const execAt = rows[0] ? rows[0].executed_at : null;
    const meta = `<div class="q-meta">pipeline <code>${esc(R.run.pipeline)}</code> · run_id <code>${esc(R.run.run_id)}</code> · batch_id ${R.scope === "RUN" ? "ALL (scope RUN)" : R.batch} · executed ${esc(shortWhen(execAt))} · ${int(rows.length)} rows</div></div>`;
    const cols = q.columns;
    const fmt = (c, v) => {
      if (c === "error_rate") return `${num(v * 100, 3)} %`;
      if (c === "total_bytes") return `<span title="${int(v)} bytes">${int(v)}</span>`;
      if (c === "log_date" || c === "resource_path") return esc(v);
      return int(v);
    };
    const numeric = (c) => !["log_date", "resource_path"].includes(c);
    const table = rows.length ? `<div class="table-scroll"><table class="data compact"><thead><tr>${cols.map((c) => `<th class="${numeric(c) ? "num" : ""}">${esc(c)}</th>`).join("")}</tr></thead><tbody>
      ${rows.map((row) => `<tr>${cols.map((c) => `<td class="${numeric(c) ? "num" : c === "resource_path" ? "path" : ""}">${fmt(c, row[c])}</td>`).join("")}</tr>`).join("")}
      </tbody></table></div>` : '<div class="empty">No rows.</div>';
    const subtitle = { q1_daily_traffic: "Requests per day (all status codes)", q2_top_resources: "Requests per resource (top 20)", q3_hourly_errors: `Error rate per hour (status ${S.info.error_status[0]}–${S.info.error_status[1]})` }[q.name];
    return `${head}${meta}<h3>${subtitle}</h3><div class="chart" id="chart-${q.name}"></div><div style="height:12px"></div>${table}</div>`;
  }

  function drawResultCharts() {
    if (!R.results || $("#tab-results").hidden) return;
    const q1 = R.results.q1_daily_traffic, q2 = R.results.q2_top_resources, q3 = R.results.q3_hourly_errors;
    const [emin, emax] = S.info.error_status;
    if (q1 && $("#chart-q1_daily_traffic")) {
      const days = new Map();
      q1.forEach((r) => {
        const d = days.get(r.log_date) || { req: 0, bytes: 0, err: 0 };
        d.req += r.request_count; d.bytes += r.total_bytes;
        if (r.status_code >= emin && r.status_code <= emax) d.err += r.request_count;
        days.set(r.log_date, d);
      });
      Charts.columns($("#chart-q1_daily_traffic"), [...days].map(([date, d]) => ({
        label: date, short: date.slice(5), value: d.req,
        tip: [["Requests", int(d.req)], ["Bytes", `${int(d.bytes)} (${bytes(d.bytes)})`], ["Error requests", int(d.err)]],
      })), { label: "Requests per day", labelWidth: 44 });
    }
    if (q2 && $("#chart-q2_top_resources")) {
      Charts.hbars($("#chart-q2_top_resources"), q2.map((r) => ({
        label: r.resource_path, value: r.request_count, title: `#${r.rank} ${r.resource_path}`,
        tip: [["Requests", int(r.request_count)], ["Bytes", bytes(r.total_bytes)], ["Distinct hosts", int(r.distinct_host_count)]],
      })), { label: "Top resources by requests" });
    }
    if (q3 && $("#chart-q3_hourly_errors")) {
      let lastDate = null;
      Charts.line($("#chart-q3_hourly_errors"), q3.map((r) => {
        const tick = r.log_date !== lastDate ? r.log_date.slice(5) : null; lastDate = r.log_date;
        return {
          value: r.error_rate * 100, tick, label: `${r.log_date} ${String(r.log_hour).padStart(2, "0")}:00`,
          tip: [["Error rate", `${num(r.error_rate * 100, 3)} %`], ["Error requests", int(r.error_request_count)],
            ["All requests", int(r.total_request_count)], ["Distinct error hosts", int(r.distinct_error_hosts)]],
        };
      }), { label: "Error rate per hour", yFormat: (v) => `${Charts.compact(v)} %` });
    }
    if ($("#chart-batches")) {
      Charts.columns($("#chart-batches"), R.data.batches.map((b) => ({
        label: `Batch ${b.batch_id}`, short: String(b.batch_id), value: b.duration_seconds,
        tip: [["Records", int(b.record_count)], ["Malformed", int(b.malformed_count)], ["Load + transform", sec(b.duration_seconds)]],
      })), { height: 180, yFormat: (v) => `${Charts.compact(v)} s`, labelWidth: 26 });
    }
  }

  // ------------------------------------------------------------------ compare
  async function openCompare() {
    if (!S.runs.length) await loadRuns();
    const sel = $("#cmp-batch");
    const full = S.runs.filter((r) => r.status === "SUCCESS" && r.input_files && r.input_files.includes("NASA_access_log"));
    const sizes = [...new Set(full.map((r) => r.batch_size))].sort((a, b) => a - b);
    const coverage = (bs) => new Set(full.filter((r) => r.batch_size === bs).map((r) => r.pipeline)).size;
    const keep = +sel.value;
    sel.innerHTML = sizes.map((s) => `<option value="${s}">${int(s)} (${coverage(s)} pipeline${coverage(s) === 1 ? "" : "s"})</option>`).join("");
    if (keep && sizes.includes(keep)) sel.value = keep;
    else if (sizes.length) sel.value = sizes.reduce((best, s) => (coverage(s) > coverage(best) || (coverage(s) === coverage(best) && s === 100000) ? s : best), sizes[0]);
    await renderLatest();
  }
  $("#cmp-batch").addEventListener("change", renderLatest);

  async function renderLatest() {
    const box = $("#cmp-latest"), bs = $("#cmp-batch").value;
    if (!bs) { box.innerHTML = '<div class="empty">No successful full-dataset runs yet.</div>'; return; }
    box.innerHTML = '<div class="empty">Loading…</div>';
    const rows = await api(`/api/latest?batch_size=${bs}`);
    S.latest = rows;
    box.innerHTML = `<h3>Runtime by pipeline (batch size ${int(bs)}, seconds)</h3><div class="chart" id="chart-latest"></div>
      <div class="table-scroll" style="margin:14px 0"><table class="data compact"><thead><tr><th>Pipeline</th><th>Run</th><th class="num">Runtime</th><th class="num">Load + transform</th>
        <th class="num">Queries</th><th class="num">Write</th><th class="num">Records</th><th class="num">Malformed</th><th class="num">Batches</th><th class="num">Avg batch size</th><th>Queries run</th></tr></thead><tbody>
        ${rows.map((r) => `<tr class="clickable" data-run="${esc(r.run_id)}"><td>${esc(({ pig: "Apache Pig", mapreduce: "Hadoop MapReduce", mongodb: "MongoDB", hive: "Apache Hive" })[r.pipeline])}</td>
          <td class="mono small">${esc(r.run_id)}</td><td class="num"><b>${num(r.runtime_seconds, 1)} s</b></td><td class="num">${num(r.ingest_seconds, 1)}</td>
          <td class="num">${num(r.query_seconds, 1)}</td><td class="num">${num(r.load_seconds, 2)}</td><td class="num">${int(r.total_records)}</td>
          <td class="num">${int(r.malformed_records)}</td><td class="num">${int(r.num_batches)}</td><td class="num">${num(r.avg_batch_size)}</td>
          <td>${esc((r.queries || "q1,q2,q3").split(",").map(qShort).join(" "))}</td></tr>`).join("")}</tbody></table></div>
      <div id="cmp-matrix"></div>`;
    box.querySelector("tbody").addEventListener("click", (e) => {
      const tr = e.target.closest("[data-run]"); if (tr) location.hash = `#results/${encodeURIComponent(tr.dataset.run)}`;
    });
    drawLatestChart();
    if (rows.length >= 2) {
      const m = $("#cmp-matrix");
      m.innerHTML = '<div class="muted">Checking result equivalence…</div>';
      const results = [];
      for (const r of rows.slice(1)) results.push([r, await api(`/api/compare?a=${encodeURIComponent(rows[0].run_id)}&b=${encodeURIComponent(r.run_id)}`)]);
      const allOk = results.every(([, c]) => c.identical);
      const qs = S.info.queries;
      m.innerHTML = `<div class="verdict"><span class="badge ${allOk ? "ok" : "bad"}">${allOk ? "✓ identical" : "✗ different"}</span>
          ${allOk ? `All ${rows.length} pipelines produced identical results` : "Some results differ"} (compared with ${esc(({ pig: "Pig", mapreduce: "MapReduce", mongodb: "MongoDB", hive: "Hive" })[rows[0].pipeline])}, both scopes, key by key).</div>
        <table class="data compact"><thead><tr><th>Comparison</th>${qs.map((q) => `<th>${q.short} whole run</th><th>${q.short} per batch</th>`).join("")}</tr></thead><tbody>
        ${results.map(([r, c]) => `<tr><td>${esc(rows[0].pipeline)} vs ${esc(r.pipeline)}</td>${qs.map((q) => ["RUN", "BATCH"].map((sc) => {
          const x = c.rows.find((y) => y.query === q.name && y.scope === sc);
          if (!x) return '<td><span class="badge neutral">not compared</span></td>';
          return `<td><span class="badge ${x.result === "IDENTICAL" ? "ok" : "bad"}" title="${int(x.rows_a)} vs ${int(x.rows_b)} rows, ${int(x.mismatched)} mismatched keys">${x.result === "IDENTICAL" ? "✓" : "✗"} ${int(x.rows_a)} rows</span></td>`;
        }).join("")).join("")}</tr>`).join("")}</tbody></table>`;
    }
  }

  function drawLatestChart() {
    const c = $("#chart-latest");
    if (!c || !S.latest) return;
    const names = { pig: "Apache Pig", mapreduce: "MapReduce", mongodb: "MongoDB", hive: "Apache Hive" };
    Charts.stacked(c, S.latest.map((r) => ({
      label: names[r.pipeline], title: `${names[r.pipeline]} · ${r.run_id}`,
      parts: [r.ingest_seconds || 0, r.query_seconds || 0, r.load_seconds || 0],
    })), SERIES.map((s) => ({ name: s.name, color: s.color })), { unit: " s", label: "Runtime by pipeline" });
  }

  $("#cmp-go").addEventListener("click", async () => {
    const a = $("#cmp-a").value, b = $("#cmp-b").value, box = $("#cmp-pair");
    if (!a || !b) return;
    if (a === b) { box.innerHTML = '<div class="note">Choose two different runs.</div>'; return; }
    box.innerHTML = '<div class="muted">Comparing…</div>';
    try {
      const c = await api(`/api/compare?a=${encodeURIComponent(a)}&b=${encodeURIComponent(b)}`);
      if (c.error) { box.innerHTML = `<div class="note bad">${esc(c.error)}</div>`; return; }
      const ra = S.runs.find((r) => r.run_id === a), rb = S.runs.find((r) => r.run_id === b);
      const sizeNote = ra && rb && ra.batch_size !== rb.batch_size
        ? `<div class="note">The runs use different batch sizes (${int(ra.batch_size)} vs ${int(rb.batch_size)}), so their
            per-batch results cannot match - only the whole-run results are comparable. For a fair comparison use the same batch size.</div>` : "";
      box.innerHTML = sizeNote + `<div class="verdict"><span class="badge ${c.identical ? "ok" : "bad"}">${c.identical ? "✓ identical" : "✗ different"}</span>
        ${c.identical ? `All compared results are identical (${c.compared.map(qShort).join(", ")})` : "The results differ"}</div>
        <table class="data compact"><thead><tr><th>Query</th><th>Scope</th><th class="num">Rows A</th><th class="num">Rows B</th><th class="num">Mismatched keys</th><th>Result</th></tr></thead><tbody>
        ${c.rows.map((x) => `<tr><td>${esc(x.query)}</td><td>${x.scope || "–"}</td><td class="num">${x.rows_a == null ? "–" : int(x.rows_a)}</td>
          <td class="num">${x.rows_b == null ? "–" : int(x.rows_b)}</td><td class="num">${x.mismatched == null ? "–" : int(x.mismatched)}</td>
          <td><span class="badge ${x.result === "IDENTICAL" ? "ok" : x.result === "DIFFERENT" ? "bad" : "neutral"}">${esc(x.result.toLowerCase())}</span></td></tr>`).join("")}</tbody></table>`;
    } catch (e) { box.innerHTML = `<div class="note bad">${esc(e.message)}</div>`; }
  });

  // ------------------------------------------------------------------ redraw on resize / theme
  function rerenderCharts() {
    drawResultCharts();
    drawLatestChart();
    if (S.job && S.job.kind === "run") { S.liveBatches = -1; showLive(S.job); }
  }
  let rz;
  window.addEventListener("resize", () => { clearTimeout(rz); rz = setTimeout(rerenderCharts, 150); });

  // ------------------------------------------------------------------ boot
  async function boot() {
    try {
      S.info = await api("/api/info");
    } catch (e) {
      document.querySelector("main").innerHTML = `<div class="panel empty">Cannot reach the web server: ${esc(e.message)}</div>`;
      return;
    }
    renderRunForm();
    if (!S.info.total_records) {      // the server counts the input in the background
      const retry = setInterval(async () => {
        const i = await api("/api/info").catch(() => null);
        if (i && i.total_records) { S.info = i; updateBatchHint(); $("#input-files").innerHTML = i.input_files.map(esc).join("<br>") + `<div class="muted">${int(i.total_records)} records</div>`; clearInterval(retry); }
      }, 2000);
    }
    await Promise.all([refreshEngines(), loadRuns()]);
    setInterval(refreshEngines, 5000);
    const cur = await api("/api/jobs/current").catch(() => null);
    if (cur && cur.status === "running") followJob(cur);
    route();
  }
  boot();
})();

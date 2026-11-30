"use strict";
/* LogETL Console - front end. No framework, no external files. */

const TOTAL_RECORDS = 3461613;
const PIPES = {
  pig:       { label: "Pig",       num: 1, engine: "Apache Pig 0.18 · Pig Latin on YARN",
               how: "REGEX_EXTRACT_ALL parses, SPLIT routes malformed lines", bench: 329.0 },
  mapreduce: { label: "MapReduce", num: 2, engine: "Hadoop 3.3.6 · Java MapReduce jobs",
               how: "Map-only parse job, secondary sort for distinct hosts", bench: 158.7 },
  mongodb:   { label: "MongoDB",   num: 3, engine: "MongoDB 7.0 · aggregation pipelines",
               how: "$regexFind inside the server, $group for the queries", bench: 53.2 },
  hive:      { label: "Hive",      num: 4, engine: "Hive 3.1.3 · HiveQL on MapReduce",
               how: "RegexSerDe raw table, one multi-insert into ORC", bench: 326.2 },
};
const ORDER = ["pig", "mapreduce", "mongodb", "hive"];          // same numbers as the terminal menu
const PRESETS = [100000, 500000, 1000000, TOTAL_RECORDS];
const QNAMES = { q1: "Q1 Daily traffic summary", q2: "Q2 Top requested resources", q3: "Q3 Hourly error analysis" };
const PAGE_FOR = { run: "run", doctor: "env", tests: "env", compare: "compare", equivalence: "compare",
                   snapshots: "snapshots", html: "runs" };

/* ---------------------------------------------------------------- helpers */
const $ = (s, el = document) => el.querySelector(s);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const nf = (n) => (n === null || n === undefined || n === "" ? "–" : Number(n).toLocaleString("en-US"));
const sec = (s, d = 1) => (s === null || s === undefined || s === "" ? "–" : Number(s).toFixed(d) + " s");
const plural = (n, w) => `${nf(n)} ${w}${Number(n) === 1 ? "" : /(ch|sh|s|x)$/.test(w) ? "es" : "s"}`;
function dt(v, withDate = true) {
  if (!v) return "–";
  const d = new Date(String(v).replace(" ", "T"));
  if (isNaN(d)) return esc(v);
  const t = d.toLocaleTimeString("en-GB", { hour12: false });
  return withDate ? `${d.toLocaleDateString("en-GB", { day: "2-digit", month: "short", year: "numeric" })}, ${t}` : t;
}
const isToday = (v) => v && new Date(String(v).replace(" ", "T")).toDateString() === new Date().toDateString();
function clock(s) {
  s = Math.max(0, Math.floor(s));
  return `${String(Math.floor(s / 60)).padStart(2, "0")}:${String(s % 60).padStart(2, "0")}`;
}
async function api(path, opts = {}) {
  const r = await fetch(path, { headers: { "Content-Type": "application/json" }, ...opts });
  const j = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(j.error || r.statusText);
  return j;
}
const pipe = (p) => `<span class="pipe" style="--pc:var(--${esc(p)})"><i></i>${esc(PIPES[p]?.label || p)}</span>`;
function status(s) {
  const m = { success: ["ok", "Succeeded"], succeeded: ["ok", "Succeeded"], failed: ["bad", "Failed"],
              cancelled: ["bad", "Cancelled"], running: ["run", "Running"], loaded: ["warn", "Loaded"],
              complete: ["ok", "Complete"], building: ["warn", "Building"] }[s] || ["", s];
  return `<span class="label ${m[0]}"><span class="dot"></span>${esc(m[1])}</span>`;
}
let toastTimer;
function toast(msg) {
  const t = $("#toast"); t.textContent = msg; t.hidden = false;
  clearTimeout(toastTimer); toastTimer = setTimeout(() => (t.hidden = true), 4000);
}
function table(cols, rows, opts = {}) {
  if (!rows.length) return `<div class="empty">${esc(opts.empty || "No rows")}</div>`;
  const head = cols.map((c) => `<th class="${c.r ? "r" : ""}">${esc(c.h)}</th>`).join("");
  const body = rows.map((r, i) => {
    const attrs = opts.rowAttrs ? opts.rowAttrs(r, i) : "";
    return `<tr ${attrs}>${cols.map((c) => `<td class="${c.r ? "r" : ""} ${c.cls || ""}">${c.f ? c.f(r) : esc(r[c.k])}</td>`).join("")}</tr>`;
  }).join("");
  return `<div class="tbl-wrap ${opts.tall ? "tall" : ""}"><table class="tbl"><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div>`;
}

/* --------------------------------------------------- parsers for CLI output */
function parseTables(lines) {
  const out = []; let title = null, cur = null;
  for (const raw of lines) {
    const line = raw.replace(/\s+$/, "");
    const t = line.match(/^\s*(?:={3}|-{3}|#{1,3})\s+(.+?)\s*(?:={3}|-{3})?$/);
    if (t && !line.startsWith("|")) { title = t[1].replace(/\*\*/g, ""); cur = null; continue; }
    if (line.startsWith("+")) continue;
    if (line.startsWith("|")) {
      if (/^\|[\s\-+:|]+\|?$/.test(line) && line.includes("-")) continue;
      const cells = line.replace(/^\|/, "").replace(/\|$/, "").split("|").map((c) => c.trim().replace(/`/g, ""));
      if (!cur) { cur = { title, header: cells, rows: [] }; out.push(cur); }
      else cur.rows.push(cells);
      continue;
    }
    cur = null;
  }
  return out;
}
function parseRun(lines) {
  const r = { batches: [], queries: [] };
  for (const l of lines) {
    let m;
    if ((m = l.match(/^input: (\d+) records in (\d+) file\(s\), manifest (\w+), (\d+) batch\(es\) of up to (\d+)/)))
      r.input = { records: +m[1], files: +m[2], manifest: m[3], batches: +m[4], bs: +m[5] };
    else if ((m = l.match(/^run (\d+): pipeline=(\w+) mode=(\w+) batch_size=(\d+)/)))
      r.run = { id: +m[1], pipeline: m[2], mode: m[3], bs: +m[4] };
    else if ((m = l.match(/^\s*batch (\d+): (\d+) records, (\d+) malformed, ([\d.]+) s/)))
      r.batches.push({ id: +m[1], records: +m[2], malformed: +m[3], s: +m[4] });
    else if ((m = l.match(/^\s*snapshot (\d+): (\d+) batches, (\d+) records, parser not invoked/)))
      r.snapshot = { id: +m[1], batches: +m[2], records: +m[3] };
    else if ((m = l.match(/^\s*(Q\d) ([^:]+): (\d+) rows, ([\d.]+) s/)))
      r.queries.push({ q: m[1], name: m[2], rows: +m[3], s: +m[4] });
    else if ((m = l.match(/^run (\d+) finished: runtime ([\d.]+) s/))) r.finished = { runtime: +m[2] };
    else if ((m = l.match(/^run (\d+) FAILED: (.*)/))) r.failed = m[2];
    else if ((m = l.match(/^\s*snapshot (\d+) saved/))) r.saved = +m[1];
  }
  return r;
}

/* ------------------------------------------------------------- global state */
const S = { status: null, offset: 0, job: null, lines: [], es: null, last: {}, listeners: new Set(), timers: [] };
const serverNow = () => Date.now() / 1000 + S.offset;
function emit(ev) { for (const f of [...S.listeners]) f(ev); }
function onJob(f) { S.listeners.add(f); }
function every(ms, f) { S.timers.push(setInterval(f, ms)); }

async function startJob(kind, params = {}) {
  try {
    const job = await api("/api/jobs", { method: "POST", body: JSON.stringify({ kind, params }) });
    attach(job, []);
    emit({ type: "start" });
    renderTop();
    return job;
  } catch (e) { toast(e.message); return null; }
}
function attach(job, lines) {
  if (S.es) S.es.close();
  S.job = job; S.lines = lines;
  S.last[job.kind] = { job, lines };
  const es = new EventSource(`/api/jobs/${job.id}/events?from=${lines.length}`);
  S.es = es;
  es.onmessage = (e) => {
    const d = JSON.parse(e.data);
    if (d.n !== lines.length) return;               // duplicate after a reconnect
    lines.push(d.line);
    const m = d.line.match(/^run (\d+): pipeline=/);
    if (m && job.meta) job.meta.run_id = +m[1];
    emit({ type: "line", line: d.line, n: d.n });
  };
  es.addEventListener("end", (e) => {
    const fin = JSON.parse(e.data);
    Object.assign(job, fin);
    es.close(); if (S.es === es) S.es = null;
    emit({ type: "end", job });
    refreshStatus();
  });
}
async function cancelJob() {
  if (!S.job) return;
  if (!confirm("Stop this command? This is the same as pressing Ctrl+C in the terminal.")) return;
  try { await api(`/api/jobs/${S.job.id}/cancel`, { method: "POST" }); } catch (e) { toast(e.message); }
}
const running = () => S.job && S.job.status === "running";

async function refreshStatus() {
  try {
    const st = await api("/api/status");
    S.offset = st.now ? st.now - Date.now() / 1000 : 0;
    S.status = st;
  } catch (e) { S.status = { db_ok: false, db: e.message }; }
  renderTop();
}
function renderTop() {
  const st = S.status || {};
  const chips = [];
  if (st.mock) chips.push(`<span class="chip warn" title="Offline preview with recorded benchmark runs. Nothing is executed. Do not use this mode in the demo.">Mock data &middot; nothing is executed</span>`);
  if (running()) {
    chips.push(`<a class="chip link" href="#/${PAGE_FOR[S.job.kind] || "run"}"><span class="spin" style="color:var(--info)"></span>
      <b>${esc(S.job.title)}</b><span class="elapsed" data-elapsed>${clock(serverNow() - S.job.started)}</span></a>`);
  }
  chips.push(`<span class="chip" title="${esc(st.db || "")}"><span class="dot ${st.db_ok ? "ok" : "bad"}"></span>PostgreSQL ${st.db_ok ? "connected" : "unreachable"}</span>`);
  if (st.host) chips.push(`<span class="chip">Host <b>${esc(st.host)}</b></span>`);
  if (st.code_version) chips.push(`<span class="chip">Code <b class="mono">${esc(st.code_version)}</b></span>`);
  $("#topbar-right").innerHTML = chips.join("");
  $("#nav-foot").innerHTML = `Every action runs the project's own command line on <b>${esc(st.host || "the server")}</b>
    (<span class="mono">python -m logetl …</span>) and reads the results from PostgreSQL.`;
}

/* ------------------------------------------------------------------ router */
const ROUTES = [
  [/^#\/env$/, "env", pageEnv], [/^#\/run$/, "run", pageRun], [/^#\/runs$/, "runs", pageRuns],
  [/^#\/runs\/(\d+)$/, "runs", pageRunDetail], [/^#\/compare$/, "compare", pageCompare],
  [/^#\/snapshots$/, "snapshots", pageSnapshots],
];
function route() {
  const [path, qs] = (location.hash || "#/run").split("?");
  const params = Object.fromEntries(new URLSearchParams(qs || ""));
  S.listeners.clear(); S.timers.forEach(clearInterval); S.timers = [];
  for (const [re, nav, fn] of ROUTES) {
    const m = path.match(re);
    if (m) {
      document.querySelectorAll(".sidenav a").forEach((a) => a.classList.toggle("active", a.dataset.route === nav));
      const main = $("#main");
      main.innerHTML = "";
      fn(main, params, m.slice(1));
      main.focus({ preventScroll: true });
      window.scrollTo(0, 0);
      return;
    }
  }
  location.hash = "#/run";
}
window.addEventListener("hashchange", route);
setInterval(() => {
  document.querySelectorAll("[data-elapsed]").forEach((el) => {
    if (running()) el.textContent = clock(serverNow() - S.job.started);
  });
}, 500);

/* ---------------------------------------------------------- console widget */
function lineClass(l) {
  if (/FAILED|^FAIL\b|Traceback|[Ee]rror:|failed/.test(l) && !/0 failed/.test(l)) return "bad";
  if (/finished: runtime|all checks passed|\d+ passed|IDENTICAL|all selected runs agree|all engines match|^OK\b|saved|written/.test(l)) return "ok";
  if (/^\s*Q\d /.test(l)) return "q";
  if (/^(===|---|##|#) /.test(l)) return "hd";
  return "";
}
function consoleHTML(job, lines, open = true) {
  const body = lines.map((l, i) => `<div class="ln"><span>${i + 1}</span><span class="${lineClass(l)}">${esc(l) || " "}</span></div>`).join("");
  return `<div class="console-head"><span>$ ${esc(job.command || "")}</span><span data-count>${lines.length} lines</span></div>
    <div class="console" data-console>${body}</div>`;
}
function appendLine(root, line, n) {
  const c = $("[data-console]", root); if (!c) return;
  const stick = c.scrollTop + c.clientHeight >= c.scrollHeight - 30;
  const div = document.createElement("div");
  div.className = "ln";
  div.innerHTML = `<span>${n + 1}</span><span class="${lineClass(line)}">${esc(line) || " "}</span>`;
  c.appendChild(div);
  if (stick) c.scrollTop = c.scrollHeight;
  const cnt = $("[data-count]", root); if (cnt) cnt.textContent = `${n + 1} lines`;
}
function scrollConsole(root) { const c = $("[data-console]", root); if (c) c.scrollTop = c.scrollHeight; }

/* =============================================================== ENVIRONMENT */
function pageEnv(main) {
  main.innerHTML = `<div class="page">
    <div class="page-head"><div>
      <h1>Environment</h1>
      <p>Check the stack before a run. The doctor only reads: binaries and versions, the ports of HDFS, YARN,
      PostgreSQL and MongoDB, the two NASA log files, free disk and the Python modules.</p></div></div>
    <div class="grid-2">
      <div class="card"><div class="card-head"><h2>Environment check<span class="sub">python -m logetl doctor</span></h2>
        <button class="btn primary" id="b-doc">Run doctor</button></div><div id="doc"></div></div>
      <div class="card"><div class="card-head"><h2>Quick test suite<span class="sub">pytest, 5 files</span></h2>
        <button class="btn primary" id="b-test">Run tests</button></div><div id="tst"></div></div>
    </div></div>`;
  const draw = () => {
    const busy = running();
    $("#b-doc").disabled = $("#b-test").disabled = busy;
    drawDoctor($("#doc"), S.last.doctor);
    drawTests($("#tst"), S.last.tests);
  };
  $("#b-doc").onclick = () => startJob("doctor");
  $("#b-test").onclick = () => startJob("tests");
  onJob((ev) => {
    if (ev.type === "line" && running() && ["doctor", "tests"].includes(S.job.kind)) {
      const root = S.job.kind === "doctor" ? $("#doc") : $("#tst");
      if (S.job.kind === "doctor") drawDoctor(root, S.last.doctor); else appendLine(root, ev.line, ev.n);
    } else draw();
  });
  draw();
}
function drawDoctor(el, rec) {
  if (!rec) { el.innerHTML = `<div class="empty">Not run yet in this session.</div>`; return; }
  const rows = rec.lines.map((l) => l.match(/^(OK|FAIL)\s+([^:]+):\s*(.*)$/)).filter(Boolean)
    .map((m) => ({ ok: m[1] === "OK", name: m[2], detail: m[3] }));
  const fails = rows.filter((r) => !r.ok).length;
  const last = rec.lines.filter((l) => l.trim()).slice(-1)[0] || "";
  let head = "";
  if (rec.job.status === "running") head = `<div class="banner info"><span class="spin"></span>Checking… ${rows.length} checks so far</div>`;
  else if (!fails && /all checks passed/.test(last)) head = `<div class="banner ok"><span class="bi"></span><span><b>All ${rows.length} checks passed.</b> The stack is ready.</span></div>`;
  else head = `<div class="banner bad"><span class="bi"></span><span><b>${fails || "Some"} check(s) failed.</b> Run <span class="mono">bash scripts/start_services.sh</span> in a terminal, then check again.</span></div>`;
  el.innerHTML = `<div class="card-body" style="padding-bottom:12px">${head}</div>` +
    table([{ h: "Status", f: (r) => r.ok ? `<span class="label ok"><span class="dot"></span>OK</span>` : `<span class="label bad"><span class="dot"></span>FAIL</span>` },
           { h: "Check", k: "name" }, { h: "Detail", k: "detail", cls: "small" }], rows, { empty: "Waiting for output…" });
}
function drawTests(el, rec) {
  if (!rec) { el.innerHTML = `<div class="empty">Not run yet in this session.<br><span class="small">The full suite (397 tests, about 40 minutes, all four engines) is not run live; its log is <span class="mono">evidence/pytest_final.log</span>.</span></div>`; return; }
  const sum = rec.lines.map((l) => l.match(/(\d+) passed(?:, (\d+) failed)?.*? in ([\d.]+)s/)).filter(Boolean).pop();
  const failed = rec.lines.map((l) => l.match(/(\d+) failed/)).filter(Boolean).pop();
  let head;
  if (rec.job.status === "running") head = `<div class="banner info"><span class="spin"></span>Running the tests…</div>`;
  else if (sum && !failed && rec.job.status === "succeeded")
    head = `<div class="big-result"><span class="n">${nf(sum[1])}</span><span>tests passed in ${Number(sum[3]).toFixed(2)} s</span><span class="spacer"></span>${status("succeeded")}</div>
      <div class="small muted" style="margin-top:6px">Includes the plain-Python oracle tests. Full suite: 397 passed in 40 min 28 s (evidence/pytest_final.log).</div>`;
  else head = `<div class="banner bad"><span class="bi"></span><span><b>Tests did not pass.</b> See the output below.</span></div>`;
  el.innerHTML = `<div class="card-body">${head}</div>` + consoleHTML(rec.job, rec.lines);
  scrollConsole(el);
}

/* =============================================================== RUN PIPELINE */
const F = { pipeline: null, bs: 500000, mode: "cold" };
function pageRun(main, params) {
  if (params.pipeline && PIPES[params.pipeline]) F.pipeline = params.pipeline;
  F.mode = params.mode === "warm" ? "warm" : "cold";             // cold unless a link asks for warm
  if (params.bs && +params.bs > 0) F.bs = +params.bs;
  main.innerHTML = `<div class="page">
    <div class="page-head"><div>
      <h1>Run pipeline</h1>
      <p>Select exactly one execution engine. The tool runs the complete ETL: it cuts the raw log files into
      batches, the engine parses every batch and runs the three queries, and the results are loaded into
      PostgreSQL in one transaction. Same command as <span class="mono">python -m logetl run</span>.</p></div></div>
    <div id="live"></div>
    <div id="cfg"></div></div>`;
  drawLive(); drawCfg();
  onJob((ev) => {
    if (ev.type === "start") { drawLive(); drawCfg(); return; }
    const rec = S.last.run;
    if (!rec || S.job !== rec.job) { drawCfg(); return; }
    if (ev.type === "line") { updateLive(ev); } else { drawLive(); drawCfg(); }
  });
  every(5000, async () => { if (!running()) { await refreshStatus(); drawWarn(); } });
}
function drawWarn() {
  const el = $("#warn"); if (!el) return;
  const st = S.status || {};
  const mine = S.last.run?.job?.meta?.run_id;
  const others = (st.active_runs || []).filter((r) => r.run_id !== mine);
  const msgs = [];
  if (!st.db_ok) msgs.push(`<div class="banner bad"><span class="bi"></span><span><b>PostgreSQL is not reachable.</b> ${esc(st.db || "")}. Check the services on the Environment page.</span></div>`);
  if (others.length) msgs.push(`<div class="banner warn"><span class="bi"></span><span><b>Another run is in progress on this machine:</b> ${others.map((r) => `run ${r.run_id} (${esc(r.pipeline_name)}, ${esc(r.mode)})`).join(", ")}. Wait for it, so that the runtimes stay comparable.</span></div>`);
  if (running() && S.job.kind !== "run") msgs.push(`<div class="banner info"><span class="spin"></span><span>"${esc(S.job.title)}" is running. Start the run when it has finished.</span></div>`);
  el.innerHTML = msgs.join("");
}
function batchesFor(bs) { const n = Math.ceil(TOTAL_RECORDS / bs); return { n, last: TOTAL_RECORDS - (n - 1) * bs }; }
function drawCfg() {
  const el = $("#cfg"); if (!el) return;
  const rec = S.last.run;
  const liveShown = rec && (rec.job.status === "running" || !rec.dismissed);
  const busy = running();
  const b = batchesFor(F.bs);
  const valid = F.pipeline && F.bs > 0 && Number.isInteger(F.bs);
  const cmd = `python -m logetl run --pipeline ${F.pipeline || "<engine>"} --batch-size ${F.bs || "<n>"}` +
    (F.mode === "warm" ? " --mode warm --experiment-id demo" : "");
  el.innerHTML = `<div class="card">
    <div class="card-head"><h2>${liveShown ? "New run" : "Configure run"}</h2>
      <span class="small muted">Engines are numbered as in the terminal menu</span></div>
    <div class="card-body" style="display:flex;flex-direction:column;gap:22px">
      <div id="warn" style="display:flex;flex-direction:column;gap:10px"></div>
      <div><div class="step-label">1 &nbsp;Execution engine</div>
        <div class="opts" role="radiogroup" aria-label="Execution engine">${ORDER.map((p) => {
          const P = PIPES[p];
          return `<button type="button" class="opt ${F.pipeline === p ? "on" : ""}" role="radio" aria-checked="${F.pipeline === p}" data-p="${p}" style="--pc:var(--${p})">
            <div class="opt-top"><span class="row" style="gap:10px"><span class="radio"></span><span class="name">${P.label}</span></span><span class="num">${P.num}</span></div>
            <div class="eng">${esc(P.engine)}</div><div class="eng small muted">${esc(P.how)}</div>
            <div class="bench">Benchmark, cold, 500,000: <b>${P.bench.toFixed(0)} s</b> (mean of 3)</div></button>`;
        }).join("")}</div></div>
      <div class="grid-2" style="gap:28px">
        <div><div class="step-label">2 &nbsp;Batch size (records per batch)</div>
          <div class="row"><input type="number" id="bs" min="1" step="1" value="${F.bs}" style="width:150px">
            ${PRESETS.map((v) => `<button type="button" class="preset ${F.bs === v ? "on" : ""}" data-bs="${v}">${v === TOTAL_RECORDS ? "All records" : nf(v)}</button>`).join("")}</div>
          <div class="small muted" style="margin-top:8px" id="bsinfo">${F.bs > 0 ? `${plural(b.n, "batch")} &middot; batch IDs 1 to ${b.n} &middot; last batch ${nf(b.last)} records &middot; average ${nf((TOTAL_RECORDS / b.n).toFixed(2))}` : "Enter a positive whole number"}</div></div>
        <div><div class="step-label">3 &nbsp;Mode</div>
          <div class="seg" role="radiogroup">
            <button type="button" data-m="cold" class="${F.mode === "cold" ? "on" : ""}">Cold<small>Full ETL from the raw files</small></button>
            <button type="button" data-m="warm" class="${F.mode === "warm" ? "on" : ""}">Warm<small>Reuse the engine's parsed snapshot</small></button></div>
          ${F.mode === "warm" ? `<div class="small muted" style="margin-top:8px">Needs a snapshot for this engine and batch size (see Snapshots). The parser is not invoked; warm runs are reported separately from cold runs.</div>` : ""}</div>
      </div>
      <div class="row" style="gap:14px;align-items:stretch">
        <div class="cmd" style="flex:1"><span class="p">$ </span>${esc(cmd)}</div>
        <button class="btn primary lg" id="go" ${!valid || busy ? "disabled" : ""}><svg viewBox="0 0 16 16"><path d="M4 2.5v11l9-5.5z"/></svg>Start run</button>
      </div>
    </div></div>`;
  drawWarn();
  el.querySelectorAll(".opt").forEach((b) => (b.onclick = () => { F.pipeline = b.dataset.p; drawCfg(); }));
  el.querySelectorAll(".preset").forEach((b) => (b.onclick = () => { F.bs = +b.dataset.bs; drawCfg(); }));
  el.querySelectorAll(".seg button").forEach((b) => (b.onclick = () => { F.mode = b.dataset.m; drawCfg(); }));
  $("#bs").oninput = (e) => {
    F.bs = Math.floor(+e.target.value);
    const bb = batchesFor(F.bs);
    $("#bsinfo").innerHTML = F.bs > 0 ? `${plural(bb.n, "batch")} &middot; batch IDs 1 to ${bb.n} &middot; last batch ${nf(bb.last)} records &middot; average ${nf((TOTAL_RECORDS / bb.n).toFixed(2))}` : "Enter a positive whole number";
    el.querySelectorAll(".preset").forEach((p) => p.classList.toggle("on", +p.dataset.bs === F.bs));
    $("#go").disabled = !(F.pipeline && F.bs > 0) || running();
    $(".cmd", el).innerHTML = `<span class="p">$ </span>${esc(`python -m logetl run --pipeline ${F.pipeline || "<engine>"} --batch-size ${F.bs || "<n>"}` + (F.mode === "warm" ? " --mode warm --experiment-id demo" : ""))}`;
  };
  $("#go").onclick = async () => {
    const job = await startJob("run", { pipeline: F.pipeline, batch_size: F.bs, mode: F.mode });
    if (job) window.scrollTo({ top: 0, behavior: "smooth" });
  };
}
function runSteps(p, job) {
  const N = p.input?.batches || (p.snapshot ? p.snapshot.batches : 0);
  const warm = job.meta?.mode === "warm";
  const qn = p.queries.length, fin = !!p.finished, failed = job.status === "failed" || job.status === "cancelled";
  const steps = [
    { t: "Read input", d: p.input ? `${nf(p.input.records)} records · ${p.input.files} files` : "hashing the input files", done: !!p.run },
    { t: warm ? "Open snapshot" : "Parse batches", d: warm ? (p.snapshot ? `snapshot ${p.snapshot.id} · parser not invoked` : "") : `batch ${p.batches.length} of ${N || "?"}`,
      done: warm ? !!p.snapshot : N > 0 && p.batches.length === N },
    { t: "Run queries", d: `${qn} of 3${qn ? " · " + p.queries[qn - 1].q + " " + sec(p.queries[qn - 1].s) : ""}`, done: qn === 3 },
    { t: "Load PostgreSQL", d: "one transaction", done: fin },
    { t: "Finished", d: fin ? `runtime ${sec(p.finished.runtime)}` : "results committed", done: fin },
  ];
  let activeSet = false;
  for (const s of steps) {
    if (s.done) s.cls = "done";
    else if (!activeSet) { s.cls = failed ? "fail" : job.status === "running" ? "active" : ""; activeSet = true; }
    else s.cls = "";
  }
  if (fin) steps[4].cls = "done";
  const frac = warm ? (p.snapshot ? 0.3 : 0.05) + 0.22 * qn + (fin ? 0.04 : 0)
                    : (p.run ? 0.03 : 0) + 0.67 * (N ? p.batches.length / N : 0) + 0.09 * qn + (fin ? 0.03 : 0);
  return { steps, frac: Math.min(1, fin ? 1 : frac) };
}
function drawLive() {
  const el = $("#live"); if (!el) return;
  const rec = S.last.run;
  if (!rec || (rec.dismissed && rec.job.status !== "running")) { el.innerHTML = ""; return; }
  const { job, lines } = rec;
  const p = parseRun(lines);
  const meta = job.meta || {};
  const { steps, frac } = runSteps(p, job);
  const fin = job.status !== "running";
  const rid = p.run?.id || meta.run_id;
  let banner = "";
  if (fin && job.status === "succeeded" && p.finished)
    banner = `<div class="banner ok"><span class="bi"></span><span><b>Run ${rid} finished: runtime ${sec(p.finished.runtime)}.</b> Results committed to PostgreSQL.</span>
      <span class="spacer"></span><a class="btn sm primary" href="#/runs/${rid}">View report</a>
      <a class="btn sm" href="#/compare?bs=${meta.batch_size}">Compare engines</a><button class="btn sm" id="dismiss">New run</button></div>`;
  else if (fin)
    banner = `<div class="banner bad"><span class="bi"></span><span><b>The run ${job.status === "cancelled" ? "was stopped" : "failed"}.</b> ${esc(p.failed || lines.filter((l) => l.trim()).slice(-1)[0] || "")}</span>
      <span class="spacer"></span><button class="btn sm" id="dismiss">Close</button></div>`;
  el.innerHTML = `<div class="card">
    <div class="card-head"><div class="run-head">
      <h2>${rid ? `Run ${rid}` : "Starting run"}</h2>${pipe(meta.pipeline)}<span class="tag">${esc(meta.mode)}</span>
      <span class="tag">batch size ${nf(meta.batch_size)}</span><span data-status>${status(job.status)}</span></div>
      <div class="row"><span class="elapsed">${fin ? (p.finished ? "" : "") : `elapsed <span data-elapsed>${clock(serverNow() - job.started)}</span>`}</span>
      ${fin ? "" : `<button class="btn sm danger" id="cancel">Stop (Ctrl+C)</button>`}</div></div>
    <div class="stepper" data-steps>${stepsHTML(steps)}</div>
    <div class="bar"><div data-bar style="width:${(frac * 100).toFixed(1)}%"></div></div>
    ${banner ? `<div class="card-body" style="padding-bottom:0">${banner}</div>` : ""}
    <div class="card-body"><div class="grid-2-1">
      <div><h3 style="margin-bottom:10px">Batches <span class="muted small" data-bcount>${bcount(p)}</span></h3>
        <div class="card" data-btbl>${batchTable(p)}</div></div>
      <div><h3 style="margin-bottom:10px">Queries</h3><div class="card" data-qtbl>${queryTable(p)}</div>
        <div data-kpi style="margin-top:14px">${liveKpi(p)}</div></div>
    </div></div>
    <div style="padding:0 18px 18px">${consoleHTML(job, lines)}</div></div>`;
  scrollConsole(el);
  const c = $("#cancel"); if (c) c.onclick = cancelJob;
  const d = $("#dismiss"); if (d) d.onclick = () => { rec.dismissed = true; drawLive(); drawCfg(); };
}
const bcount = (p) => (p.snapshot ? "from the snapshot" : `${p.batches.length}${p.input ? " of " + p.input.batches : ""}`);
function stepsHTML(steps) {
  return steps.map((s) => `<div class="st ${s.cls}"><span class="ic"></span><div class="t">${esc(s.t)}</div><div class="d">${esc(s.d)}</div></div>`).join("");
}
function batchTable(p) {
  if (p.snapshot) return `<div class="empty">Warm run: the ${p.snapshot.batches} batches come from snapshot ${p.snapshot.id}; nothing is parsed.</div>`;
  return table([{ h: "Batch", k: "id" }, { h: "Records", r: 1, f: (r) => nf(r.records) },
    { h: "Malformed", r: 1, f: (r) => r.malformed ? `<b style="color:var(--warn)">${r.malformed}</b>` : "0" },
    { h: "Seconds", r: 1, f: (r) => r.s.toFixed(1) }], p.batches,
    { empty: "Waiting for the first batch…", rowAttrs: (r, i) => (i === p.batches.length - 1 ? 'class="new"' : "") });
}
function queryTable(p) {
  const rows = ["Q1", "Q2", "Q3"].map((q) => p.queries.find((x) => x.q === q) || { q, pending: true });
  return table([{ h: "Query", f: (r) => `<b>${r.q}</b> <span class="muted small">${esc(QNAMES[r.q.toLowerCase()].slice(3))}</span>` },
    { h: "Rows", r: 1, f: (r) => (r.pending ? `<span class="muted">–</span>` : nf(r.rows)) },
    { h: "Seconds", r: 1, f: (r) => (r.pending ? `<span class="muted">pending</span>` : r.s.toFixed(1)) }], rows);
}
function liveKpi(p) {
  if (!p.finished) return "";
  const recs = p.input?.records || p.snapshot?.records;
  const mal = p.batches.reduce((a, b) => a + b.malformed, 0);
  return `<div class="card"><div class="kpis" style="grid-template-columns:repeat(3,1fr)">
    <div class="kpi"><div class="k">Runtime</div><div class="v">${p.finished.runtime.toFixed(1)}<small>s</small></div><div class="s">read input → commit</div></div>
    <div class="kpi"><div class="k">Records</div><div class="v">${nf(recs)}</div><div class="s">${p.snapshot ? "from snapshot" : `${mal} malformed, kept`}</div></div>
    <div class="kpi"><div class="k">Batches</div><div class="v">${p.input?.batches || p.snapshot?.batches}</div><div class="s">avg ${nf((recs / (p.input?.batches || p.snapshot?.batches)).toFixed(2))}</div></div></div></div>`;
}
function updateLive(ev) {
  const el = $("#live"); const rec = S.last.run; if (!el || !rec) return;
  if (!$("[data-steps]", el)) { drawLive(); return; }
  const p = parseRun(rec.lines);
  const { steps, frac } = runSteps(p, rec.job);
  $("[data-steps]", el).innerHTML = stepsHTML(steps);
  $("[data-bar]", el).style.width = (frac * 100).toFixed(1) + "%";
  if (/^\s*batch \d+:|^\s*snapshot \d+:/.test(ev.line)) {
    $("[data-btbl]", el).innerHTML = batchTable(p);
    $("[data-bcount]", el).textContent = bcount(p);
  }
  if (/^\s*Q\d /.test(ev.line)) $("[data-qtbl]", el).innerHTML = queryTable(p);
  if (/^run \d+: pipeline=/.test(ev.line)) { drawLive(); return; }
  appendLine(el, ev.line, ev.n);
}

/* =============================================================== RUN HISTORY */
const H = { pipe: "all", mode: "all" };
async function pageRuns(main) {
  main.innerHTML = `<div class="page">
    <div class="page-head"><div><h1>Run history</h1>
      <p>Every run stored in PostgreSQL (table <span class="mono">runs</span>). Select a run to see its report: execution metadata, batches, query times and the Q1 to Q3 results.</p></div>
      <button class="btn" id="refresh">Refresh</button></div>
    <div class="card"><div class="card-head"><div class="row" id="filters"></div><span class="small muted" id="cnt"></span></div>
      <div id="tbl"><div class="empty">Loading…</div></div></div></div>`;
  let rows = [];
  const draw = () => {
    $("#filters").innerHTML = `<div class="seg">${["all", ...ORDER].map((p) => `<button data-f="${p}" class="${H.pipe === p ? "on" : ""}">${p === "all" ? "All engines" : PIPES[p].label}</button>`).join("")}</div>
      <div class="seg">${["all", "cold", "warm"].map((m) => `<button data-mf="${m}" class="${H.mode === m ? "on" : ""}">${m === "all" ? "All modes" : m[0].toUpperCase() + m.slice(1)}</button>`).join("")}</div>`;
    $("#filters").querySelectorAll("[data-f]").forEach((b) => (b.onclick = () => { H.pipe = b.dataset.f; draw(); }));
    $("#filters").querySelectorAll("[data-mf]").forEach((b) => (b.onclick = () => { H.mode = b.dataset.mf; draw(); }));
    const f = rows.filter((r) => (H.pipe === "all" || r.pipeline_name === H.pipe) && (H.mode === "all" || r.mode === H.mode));
    $("#cnt").textContent = `${f.length} of ${rows.length} runs`;
    $("#tbl").innerHTML = table([
      { h: "Run", f: (r) => `<b>${r.run_id}</b>${isToday(r.started_at) ? ' <span class="tag">today</span>' : ""}` },
      { h: "Engine", f: (r) => pipe(r.pipeline_name) }, { h: "Mode", f: (r) => `<span class="tag">${esc(r.mode)}</span>` },
      { h: "Status", f: (r) => status(r.status) }, { h: "Batch size", r: 1, f: (r) => nf(r.batch_size) },
      { h: "Batches", r: 1, f: (r) => nf(r.num_batches) }, { h: "Records", r: 1, f: (r) => nf(r.total_records) },
      { h: "Malformed", r: 1, f: (r) => nf(r.malformed_records) }, { h: "Runtime", r: 1, f: (r) => sec(r.runtime_seconds) },
      { h: "Finished", f: (r) => dt(r.finished_at) }, { h: "Experiment", f: (r) => esc(r.experiment_id ? `${r.experiment_id}${r.repeat_no != null ? " / " + r.repeat_no : ""}` : "–") },
    ], f, { tall: true, empty: "No runs match the filter", rowAttrs: (r) => `class="click" data-rid="${r.run_id}"` });
    $("#tbl").querySelectorAll("tr[data-rid]").forEach((tr) => (tr.onclick = () => (location.hash = `#/runs/${tr.dataset.rid}`)));
  };
  const load = async () => { try { rows = await api("/api/runs?limit=500"); draw(); } catch (e) { $("#tbl").innerHTML = `<div class="empty">${esc(e.message)}</div>`; } };
  $("#refresh").onclick = load;
  onJob((ev) => { if (ev.type === "end") load(); });
  await load();
}

/* =============================================================== RUN DETAIL */
async function pageRunDetail(main, params, [ridS]) {
  const rid = +ridS;
  main.innerHTML = `<div class="page"><div class="empty">Loading run ${rid}…</div></div>`;
  let d;
  try { d = await api(`/api/runs/${rid}`); } catch (e) { main.innerHTML = `<div class="page"><div class="banner bad"><span class="bi"></span>${esc(e.message)}</div></div>`; return; }
  const r = d.run;
  const qsum = d.queries.reduce((a, q) => a + Number(q.runtime_seconds || 0), 0);
  const parts = [
    ["Read + batch", r.read_seconds, "#9aa5b1"], ["Transfer to engine", r.transfer_seconds, "#d4a72c"],
    ["Parse in engine", r.parse_seconds, `var(--${r.pipeline_name})`],
    ...d.queries.map((q, i) => [q.query_name.toUpperCase(), q.runtime_seconds, ["#0f766e", "#2a9d8f", "#7cc8bd"][i] || "#7cc8bd"]),
    ["PostgreSQL load", r.load_seconds, "#7c4dbd"],
  ].filter((x) => x[1] != null);
  const known = parts.reduce((a, x) => a + Number(x[1]), 0);
  const other = Math.max(0, Number(r.runtime_seconds || 0) - known);
  if (other > 0.05) parts.push(["Other (checks, bookkeeping)", other, "#d0d5dd"]);
  const total = parts.reduce((a, x) => a + Number(x[1]), 0) || 1;
  const warm = r.mode === "warm";
  const metaRows = [
    ["Selected pipeline", pipe(r.pipeline_name)], ["Run ID", `<b>${r.run_id}</b>`], ["Status", status(r.status)],
    ["Mode", warm ? `warm (snapshot ${esc(r.snapshot_id)}, parser not invoked)` : "cold (full ETL from the raw files)"],
    ["Experiment / repeat", esc(r.experiment_id ? `${r.experiment_id} / ${r.repeat_no ?? "–"}` : "– (interactive run)")],
    ["Input files", esc(String(r.input_files || "").split(/[\s,]+/).filter(Boolean).map((f) => f.split("/").pop()).join(", "))],
    ["Batch size (records per batch)", nf(r.batch_size)], ["Number of non-empty batches", nf(r.num_batches)],
    ["Batch IDs", `1 .. ${esc(r.num_batches)}`], ["Total records processed", nf(r.total_records)],
    ["Valid / malformed records", `${nf(r.valid_records)} / ${nf(r.malformed_records)} <span class="muted small">(malformed are counted, not dropped)</span>`],
    ["Average batch size", `${Number(r.avg_batch_size).toFixed(2)} <span class="muted small">(total records / batches)</span>`],
    ["Records through the parser", nf(r.parser_invocations)],
    ["Runtime", `<b>${sec(r.runtime_seconds, 2)}</b> <span class="muted small">(start of reading the input → results committed in PostgreSQL)</span>`],
    ["Setup before the timer", `${sec(r.setup_seconds, 2)} <span class="muted small">(not in the runtime)</span>`],
    ["Started / finished", `${dt(r.started_at)} → ${dt(r.finished_at, false)}`],
    ["Code version / parser version", `<span class="mono">${esc(r.git_sha)}</span> / ${esc(r.parser_version)}`],
  ];
  if (r.error_message) metaRows.push(["Error", `<span style="color:var(--bad)">${esc(r.error_message)}</span>`]);
  main.innerHTML = `<div class="page">
    <div class="page-head"><div><div class="crumbs"><a href="#/runs">Run history</a> / Run ${rid}</div>
      <div class="run-head"><h1>Run ${rid}</h1>${pipe(r.pipeline_name)}<span class="tag">${esc(r.mode)}</span>${status(r.status)}</div>
      <p>Batch size ${nf(r.batch_size)} · finished ${dt(r.finished_at)} · all values read from PostgreSQL.</p></div>
      <div class="row"><span id="htmlbox"></span><a class="btn" href="#/compare?bs=${r.batch_size}">Compare at this batch size</a></div></div>
    <div class="card"><div class="kpis">
      <div class="kpi"><div class="k">Runtime</div><div class="v">${Number(r.runtime_seconds || 0).toFixed(2)}<small>s</small></div><div class="s">read → commit</div></div>
      <div class="kpi"><div class="k">Records</div><div class="v">${nf(r.total_records)}</div><div class="s">2 input files</div></div>
      <div class="kpi"><div class="k">Valid / malformed</div><div class="v">${nf(r.valid_records)}<small> / ${nf(r.malformed_records)}</small></div><div class="s">malformed kept in a side store</div></div>
      <div class="kpi"><div class="k">Batches</div><div class="v">${nf(r.num_batches)}</div><div class="s">of up to ${nf(r.batch_size)}</div></div>
      <div class="kpi"><div class="k">Average batch</div><div class="v">${nf(Number(r.avg_batch_size).toFixed(2))}</div><div class="s">records / batches</div></div>
      <div class="kpi"><div class="k">Result rows</div><div class="v">${d.q1.length} · ${d.q2.length} · ${nf(d.q3.length)}</div><div class="s">Q1 · Q2 · Q3</div></div></div></div>
    ${d.mock_partial ? `<div class="banner warn"><span class="bi"></span>Mock data: the result tables below show only the rows saved in the sample report.</div>` : ""}
    <div class="grid-2">
      <div class="card"><div class="card-head"><h2>Execution metadata</h2></div>
        <dl class="meta">${metaRows.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${v}</dd>`).join("")}</dl></div>
      <div style="display:flex;flex-direction:column;gap:20px">
        <div class="card"><div class="card-head"><h2>Where the time went</h2><span class="small muted">${sec(r.runtime_seconds, 2)} total</span></div>
          <div class="card-body"><div class="stack">${parts.map(([n, v, c]) => `<div title="${esc(n)}: ${Number(v).toFixed(2)} s" style="width:${(Number(v) / total * 100).toFixed(2)}%;background:${c}"></div>`).join("")}</div>
          <div class="legend">${parts.map(([n, v, c]) => `<span><i style="background:${c}"></i>${esc(n)} <b>${Number(v).toFixed(2)} s</b></span>`).join("")}</div></div></div>
        <div class="card"><div class="card-head"><h2>Queries</h2><span class="small muted">run once, after the last batch</span></div>
          ${table([{ h: "Query", f: (q) => `<b>${esc(q.query_name.toUpperCase())}</b> <span class="muted small">${esc(QNAMES[q.query_name]?.slice(3) || "")}</span>` },
                   { h: "Rows", r: 1, f: (q) => nf(q.row_count) }, { h: "Seconds", r: 1, f: (q) => Number(q.runtime_seconds).toFixed(2) },
                   { h: "Last batch", r: 1, f: () => nf(r.num_batches) }], d.queries)}</div>
        <div class="card"><div class="card-head"><h2>Batches</h2><span class="small muted">${warm ? "from the snapshot, not parsed in this run" : "one row per batch"}</span></div>
          <div class="tbl-wrap" style="max-height:300px">${table([{ h: "Batch", k: "batch_id" }, { h: "Records", r: 1, f: (b) => nf(b.records_in_batch) },
            { h: "Malformed", r: 1, f: (b) => (b.malformed_records ? `<b style="color:var(--warn)">${b.malformed_records}</b>` : "0") },
            { h: "Seconds", r: 1, f: (b) => (b.seconds == null ? "–" : Number(b.seconds).toFixed(2)) }, { h: "Executed at", f: (b) => dt(b.executed_at, false) }], d.batches)}</div></div>
      </div></div>
    <div class="card" id="results"></div></div>`;
  drawResults($("#results"), d, "q2");
  drawHtmlBox(rid);
  onJob((ev) => { if (S.job?.kind === "html") drawHtmlBox(rid); });
}
function drawHtmlBox(rid) {
  const el = $("#htmlbox"); if (!el) return;
  const rec = S.last.html;
  if (rec && rec.job.meta.run_id === rid) {
    if (rec.job.status === "running") { el.innerHTML = `<button class="btn" disabled><span class="spin"></span>Writing HTML report…</button>`; return; }
    if (rec.job.status === "succeeded") { el.innerHTML = `<a class="btn primary" href="${esc(rec.job.meta.url)}" target="_blank" rel="noopener">Open HTML report ↗</a>`; return; }
  }
  el.innerHTML = `<button class="btn" id="mkhtml" ${running() ? "disabled" : ""}>Create HTML report</button>`;
  $("#mkhtml").onclick = () => startJob("html", { run_id: rid });
}
const RCOLS = {
  q1: [{ h: "log_date", k: "log_date" }, { h: "status_code", r: 1, k: "status_code" }, { h: "request_count", r: 1, f: (x) => nf(x.request_count) }, { h: "total_bytes", r: 1, f: (x) => nf(x.total_bytes) }],
  q2: [{ h: "#", r: 1, f: (x) => x._i }, { h: "resource_path", k: "resource_path", cls: "path" }, { h: "request_count", r: 1, f: (x) => nf(x.request_count) }, { h: "total_bytes", r: 1, f: (x) => nf(x.total_bytes) }, { h: "distinct_host_count", r: 1, f: (x) => nf(x.distinct_host_count) }],
  q3: [{ h: "log_date", k: "log_date" }, { h: "log_hour", r: 1, k: "log_hour" }, { h: "error_request_count", r: 1, f: (x) => nf(x.error_request_count) }, { h: "total_request_count", r: 1, f: (x) => nf(x.total_request_count) }, { h: "error_rate", r: 1, f: (x) => Number(x.error_rate).toFixed(6) }, { h: "distinct_error_hosts", r: 1, f: (x) => nf(x.distinct_error_hosts) }],
};
const TBL = { q1: "q1_daily_traffic", q2: "q2_top_resources", q3: "q3_hourly_errors" };
function drawResults(el, d, tab, page = 0) {
  const PS = 25;
  const tabs = ["q1", "q2", "q3"].map((q) => `<button data-t="${q}" class="${tab === q ? "on" : ""}">${QNAMES[q]}<span class="n">${nf(d[q].length)}</span></button>`).join("") +
    `<button data-t="sql" class="${tab === "sql" ? "on" : ""}">SQL used</button>`;
  let body;
  if (tab === "sql") {
    body = `<div class="card-body" style="display:flex;flex-direction:column;gap:12px">
      <div class="small muted">The exact read-only statements this page ran against PostgreSQL.</div>
      ${Object.entries(d.sql).map(([k, s]) => `<div><div class="small" style="font-weight:600;margin-bottom:4px">${esc(k)}${d[k] ? ` <span class="muted">(${nf(Array.isArray(d[k]) ? d[k].length : 1)} rows)</span>` : ""}</div><pre class="sql">${esc(s)}</pre></div>`).join("")}</div>`;
  } else {
    const rows = d[tab].map((x, i) => ({ ...x, _i: i + 1 }));
    const pages = Math.max(1, Math.ceil(rows.length / PS));
    page = Math.min(page, pages - 1);
    const slice = tab === "q2" ? rows : rows.slice(page * PS, page * PS + PS);
    body = `<div style="padding:10px 18px" class="small muted">PostgreSQL table <span class="mono">${TBL[tab]}</span>, scope global, run ${d.run.run_id}${tab === "q2" ? " · ordered by request_count, ties by resource_path" : ""}</div>` +
      table(RCOLS[tab], slice, { rowAttrs: (x) => (tab === "q2" && x._i === 1 ? 'class="hl"' : "") }) +
      (tab === "q2" ? "" : `<div class="pager"><span>Rows ${nf(page * PS + 1)}–${nf(Math.min(rows.length, page * PS + PS))} of ${nf(rows.length)}</span>
        <span class="row"><button class="btn sm" data-pg="${page - 1}" ${page === 0 ? "disabled" : ""}>Previous</button>
        <span>Page ${page + 1} of ${pages}</span><button class="btn sm" data-pg="${page + 1}" ${page >= pages - 1 ? "disabled" : ""}>Next</button></span></div>`);
  }
  el.innerHTML = `<div class="card-head"><h2>Results</h2><span class="small muted">global results over batches 1 to ${esc(d.run.num_batches)}</span></div><div class="tabs">${tabs}</div>${body}`;
  el.querySelectorAll("[data-t]").forEach((b) => (b.onclick = () => drawResults(el, d, b.dataset.t)));
  el.querySelectorAll("[data-pg]").forEach((b) => (b.onclick = () => drawResults(el, d, tab, +b.dataset.pg)));
}

/* =============================================================== COMPARE */
const C = { bs: 500000, ids: "" };
async function pageCompare(main, params) {
  if (params.bs && +params.bs > 0) C.bs = +params.bs;
  main.innerHTML = `<div class="page">
    <div class="page-head"><div><h1>Compare engines</h1>
      <p>Compare checks in SQL, row by row and in both directions (EXCEPT), that the selected runs stored identical Q1, Q2 and Q3 rows and the same record and malformed counts. Same command as <span class="mono">python -m logetl compare</span>.</p></div></div>
    <div class="card"><div class="card-head"><h2>Runs to compare</h2><span class="small muted" id="selnote"></span></div>
      <div class="card-body" style="display:flex;flex-direction:column;gap:16px">
        <div class="row"><span class="small" style="font-weight:600;width:110px">Batch size</span>
          ${PRESETS.map((v) => `<button type="button" class="preset ${C.bs === v && !C.ids ? "on" : ""}" data-bs="${v}">${v === TOTAL_RECORDS ? "All records" : nf(v)}</button>`).join("")}
          <span class="spacer"></span><span class="small muted">or run IDs</span><input type="text" id="ids" placeholder="e.g. 101 102 103 104" value="${esc(C.ids)}" style="width:210px"></div>
        <div id="sel"></div>
        <div class="row"><div class="cmd" style="flex:1" id="ccmd"></div><button class="btn primary lg" id="go">Run comparison</button></div>
      </div></div>
    <div id="cres"></div>
    <div class="card"><div class="card-head"><h2>Benchmark equivalence<span class="sub">all cold_final groups: 4 batch sizes × 3 repeats</span></h2>
      <button class="btn" id="geq">Build equivalence table</button></div><div id="eq"></div></div></div>`;
  const cmd = () => `python -m logetl compare ${C.ids.trim() ? "--run-ids " + C.ids.trim().split(/[\s,]+/).join(" ") : "--batch-size " + C.bs}`;
  const loadSel = async () => {
    $("#ccmd").innerHTML = `<span class="p">$ </span>${esc(cmd())}`;
    if (C.ids.trim()) { $("#sel").innerHTML = `<div class="small muted">Comparing the run IDs you entered.</div>`; $("#selnote").textContent = ""; return; }
    try {
      const rows = await api(`/api/latest-cold?batch_size=${C.bs}`);
      $("#selnote").textContent = "latest successful cold run of each engine at this batch size";
      $("#sel").innerHTML = `<div class="card">${table([{ h: "Engine", f: (r) => pipe(r.pipeline_name) },
        { h: "Run", f: (r) => `<a href="#/runs/${r.run_id}"><b>${r.run_id}</b></a>${isToday(r.finished_at) ? ' <span class="tag">today</span>' : ""}` },
        { h: "Records", r: 1, f: (r) => nf(r.total_records) }, { h: "Malformed", r: 1, f: (r) => nf(r.malformed_records) },
        { h: "Runtime", r: 1, f: (r) => sec(r.runtime_seconds) }, { h: "Finished", f: (r) => dt(r.finished_at) }],
        ORDER.map((p) => rows.find((r) => r.pipeline_name === p)).filter(Boolean), { empty: "No successful cold runs at this batch size yet" })}</div>`;
    } catch (e) { $("#sel").innerHTML = `<div class="empty">${esc(e.message)}</div>`; }
  };
  main.querySelectorAll(".preset").forEach((b) => (b.onclick = () => { C.bs = +b.dataset.bs; C.ids = ""; $("#ids").value = ""; main.querySelectorAll(".preset").forEach((x) => x.classList.toggle("on", x === b)); loadSel(); }));
  $("#ids").oninput = (e) => { C.ids = e.target.value; main.querySelectorAll(".preset").forEach((x) => x.classList.toggle("on", !C.ids.trim() && +x.dataset.bs === C.bs)); loadSel(); };
  $("#go").onclick = () => {
    const ids = C.ids.trim() ? C.ids.trim().split(/[\s,]+/).map(Number).filter((x) => x > 0) : null;
    startJob("compare", ids ? { run_ids: ids } : { batch_size: C.bs });
  };
  $("#geq").onclick = () => startJob("equivalence");
  const draw = () => {
    $("#go").disabled = $("#geq").disabled = running();
    drawCompare($("#cres"), S.last.compare);
    drawEquiv($("#eq"), S.last.equivalence);
  };
  onJob((ev) => { if (ev.type !== "line" || ["compare", "equivalence"].includes(S.job?.kind)) draw(); if (ev.type === "end") loadSel(); });
  draw(); loadSel();
}
function drawCompare(el, rec) {
  if (!rec) { el.innerHTML = ""; return; }
  const { job, lines } = rec;
  if (job.status === "running") { el.innerHTML = `<div class="banner info"><span class="spin"></span>Comparing the runs in PostgreSQL…</div>`; return; }
  const tabs = parseTables(lines);
  const runsT = tabs.find((t) => /Compared runs/i.test(t.title || ""));
  const eqT = tabs.find((t) => /equivalence/i.test(t.title || ""));
  const tail = lines.filter((l) => l.trim() && !l.startsWith("|") && !l.startsWith("+") && !/^(===|---)/.test(l));
  const agree = lines.some((l) => /all selected runs agree/.test(l));
  const banner = agree
    ? `<div class="banner ok"><span class="bi"></span><span><b>All selected runs agree:</b> identical Q1, Q2 and Q3 rows and the same record and malformed counts.</span></div>`
    : `<div class="banner bad"><span class="bi"></span><span><b>The comparison did not pass.</b> ${tail.map(esc).join("<br>")}</span></div>`;
  let runsHTML = "", chart = "", eqHTML = "";
  if (runsT) {
    const H = runsT.header, ix = (n) => H.indexOf(n);
    const rows = runsT.rows.map((c) => Object.fromEntries(H.map((h, i) => [h, c[i]])));
    const keep = ["pipeline", "run_id", "mode", "status", "batch_size", "batches", "avg_batch_size", "records", "malformed", "runtime_s", "parse_s", "q1_s", "q2_s", "q3_s"].filter((k) => ix(k) >= 0);
    const num = new Set(["run_id", "batch_size", "batches", "avg_batch_size", "records", "malformed", "runtime_s", "parse_s", "q1_s", "q2_s", "q3_s"]);
    runsHTML = table(keep.map((k) => ({ h: k, r: num.has(k), f: (r) => k === "pipeline" ? pipe(r[k]) : k === "status" ? status(r[k]) : k === "run_id" ? `<a href="#/runs/${esc(r[k])}"><b>${esc(r[k])}</b></a>` : ["batch_size", "records"].includes(k) ? nf(r[k]) : esc(r[k]) })), rows);
    const max = Math.max(...rows.map((r) => +r.runtime_s || 0)) || 1;
    chart = `<div class="hbars">${[...rows].sort((a, b) => +a.runtime_s - +b.runtime_s).map((r) => `<div class="hb" style="--pc:var(--${esc(r.pipeline)})">${pipe(r.pipeline)}
      <div class="track"><div class="fill" style="width:${(+r.runtime_s / max * 100).toFixed(1)}%"></div></div><div class="val">${(+r.runtime_s).toFixed(1)} s</div></div>`).join("")}</div>`;
  }
  if (eqT) {
    const H = eqT.header;
    const rows = eqT.rows.map((c) => Object.fromEntries(H.map((h, i) => [h, c[i]])));
    eqHTML = table(H.map((h) => ({ h, r: /rows/.test(h), f: (r) => h === "verdict" ? (r[h] === "IDENTICAL" ? `<span class="label ok"><span class="dot"></span>IDENTICAL</span>` : `<span class="label bad"><span class="dot"></span>${esc(r[h])}</span>`) : esc(r[h]) })), rows);
  }
  el.innerHTML = `<div style="display:flex;flex-direction:column;gap:20px">${banner}
    ${runsT ? `<div class="card"><div class="card-head"><h2>Runtime</h2><span class="small muted">seconds, from reading the input to the commit in PostgreSQL</span></div><div class="card-body">${chart}</div></div>
      <div class="card"><div class="card-head"><h2>Compared runs</h2></div>${runsHTML}</div>` : ""}
    ${eqT ? `<div class="card"><div class="card-head"><h2>Result equivalence</h2><span class="small muted">row by row, all output columns, scope global</span></div>${eqHTML}</div>` : ""}
    <div class="card"><details class="raw"><summary>Command output (${lines.length} lines)</summary>${consoleHTML(job, lines)}</details></div></div>`;
}
function drawEquiv(el, rec) {
  if (!rec) { el.innerHTML = `<div class="empty">Shows, for every batch size and repeat of the benchmark, the row count and an md5 of the result rows per engine.</div>`; return; }
  const { job, lines } = rec;
  if (job.status === "running") { el.innerHTML = `<div class="card-body"><div class="banner info"><span class="spin"></span>Building the table…</div></div>`; return; }
  const groups = []; let g = null;
  for (const l of lines) {
    let m;
    if ((m = l.match(/^## batch size (\d+), repeat (\d+)/))) { g = { bs: +m[1], rep: +m[2], rows: [], result: "" }; groups.push(g); }
    else if (g && l.startsWith("|") && !/^\|[-|\s]+\|$/.test(l) && !/^\| engine/.test(l)) g.rows.push(l.split("|").slice(1, -1).map((c) => c.trim()));
    else if (g && (m = l.match(/^Result:\s*\*{0,2}(.+?)\*{0,2}$/))) { g.result = m[1]; g = null; }
  }
  const ok = groups.filter((x) => /all engines match/.test(x.result)).length;
  el.innerHTML = `<div class="card-body" style="padding-bottom:12px"><div class="banner ${ok === groups.length && ok ? "ok" : "bad"}"><span class="bi"></span><span><b>${ok} of ${groups.length} groups: all engines match.</b> Every engine produced the same row counts and the same md5 of the rows.</span></div></div>` +
    table([{ h: "Batch size", r: 1, f: (x) => nf(x.bs) }, { h: "Repeat", r: 1, k: "rep" },
      { h: "Runs", f: (x) => x.rows.map((c) => `${pipe(c[0])} <span class="muted">${esc(c[1])}</span>`).join(" &nbsp; ") },
      { h: "Q1", cls: "path", f: (x) => esc(x.rows[0]?.[4]) }, { h: "Q2", cls: "path", f: (x) => esc(x.rows[0]?.[5]) }, { h: "Q3", cls: "path", f: (x) => esc(x.rows[0]?.[6]) },
      { h: "Result", f: (x) => /all engines match/.test(x.result) ? `<span class="label ok"><span class="dot"></span>all engines match</span>` : `<span class="label bad"><span class="dot"></span>${esc(x.result || "?")}</span>` }], groups);
}

/* =============================================================== SNAPSHOTS */
async function pageSnapshots(main) {
  main.innerHTML = `<div class="page">
    <div class="page-head"><div><h1>Snapshots &amp; warm runs</h1>
      <p>A cold run with <span class="mono">--save-snapshot</span> keeps the parsed data inside the engine (HDFS files for MapReduce and Pig, ORC tables for Hive, a collection for MongoDB). A warm run reuses it: the parser runs zero times and only the three queries run. A snapshot is used only when the engine, the input files, the parser version and the batch size all match.</p></div>
      <button class="btn" id="refresh">Refresh</button></div>
    <div class="card"><div class="card-head"><h2>Snapshots</h2><span class="small muted">PostgreSQL table <span class="mono">snapshots</span></span></div><div id="snaps"><div class="empty">Loading…</div></div></div>
    <div class="card"><div class="card-head"><h2>Snapshot list<span class="sub">python -m logetl snapshot list</span></h2><button class="btn" id="cli">Run command</button></div><div id="cliout"></div></div></div>`;
  const load = async () => {
    try {
      const rows = await api("/api/snapshots");
      $("#snaps").innerHTML = table([{ h: "Snapshot", f: (s) => `<b>${s.snapshot_id}</b>` }, { h: "Engine", f: (s) => pipe(s.pipeline_name) },
        { h: "Batch size", r: 1, f: (s) => nf(s.batch_size) }, { h: "Status", f: (s) => status(s.status) },
        { h: "Batches", r: 1, f: (s) => nf(s.num_batches) }, { h: "Records", r: 1, f: (s) => nf(s.total_records) },
        { h: "Malformed", r: 1, f: (s) => nf(s.malformed_records) },
        { h: "Built by run", f: (s) => (s.built_by_run ? `<a href="#/runs/${s.built_by_run}">${s.built_by_run}</a>` : "–") },
        { h: "Completed", f: (s) => dt(s.completed_at) },
        { h: "", r: 1, f: (s) => (s.status === "complete" ? `<a class="btn sm" href="#/run?pipeline=${s.pipeline_name}&mode=warm&bs=${s.batch_size}">Warm run</a>` : "") }],
        rows, { empty: "No snapshots yet. Run a cold run with --save-snapshot first." });
    } catch (e) { $("#snaps").innerHTML = `<div class="empty">${esc(e.message)}</div>`; }
  };
  const draw = () => {
    $("#cli").disabled = running();
    const rec = S.last.snapshots;
    if (!rec) { $("#cliout").innerHTML = `<div class="empty">The same list as the terminal command, for the recording.</div>`; return; }
    $("#cliout").innerHTML = consoleHTML(rec.job, rec.lines);
  };
  $("#refresh").onclick = load;
  $("#cli").onclick = () => startJob("snapshots");
  onJob((ev) => { draw(); if (ev.type === "end") load(); });
  draw(); await load();
}

/* =============================================================== boot */
(async function boot() {
  await refreshStatus();
  const st = S.status || {};
  if (st.job) {
    try {
      const j = await api(`/api/jobs/${st.job.id}`);
      const lines = j.output || []; delete j.output;
      attach(j, lines);
    } catch (e) { /* ignore */ }
  }
  setInterval(() => { if (!running()) refreshStatus(); }, 15000);
  route();
})();

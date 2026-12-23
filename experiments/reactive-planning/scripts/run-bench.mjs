import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { chromium } from "playwright-core";

const APP_URL = process.env.RP_APP_URL;
const OUT_FILE = process.env.RP_BENCH_OUT || path.resolve("results/raw-bench.json");
const CHROME_PATH = process.env.CHROME_PATH || undefined;
const EDITS_PER_MODE = Number(process.env.RP_BENCH_EDITS || 20);
const WARMUP_EDITS = Number(process.env.RP_BENCH_WARMUP || 3);

if (!APP_URL) {
  console.error("RP_APP_URL is required (run under flock via scripts/stack.py exec)");
  process.exit(1);
}

function stats(samples) {
  const clean = samples.filter((x) => typeof x === "number" && Number.isFinite(x));
  if (!clean.length) return { count: 0, p50: null, p95: null, p99: null, max: null, mean: null };
  const s = [...clean].sort((a, b) => a - b);
  const pct = (p) => s[Math.min(s.length - 1, Math.ceil(s.length * p) - 1)];
  const mean = s.reduce((a, b) => a + b, 0) / s.length;
  return {
    count: s.length,
    p50: Number(pct(0.5).toFixed(3)),
    p95: Number(pct(0.95).toFixed(3)),
    p99: Number(pct(0.99).toFixed(3)),
    max: Number(s[s.length - 1].toFixed(3)),
    mean: Number(mean.toFixed(3)),
  };
}

function readRssKb(pid) {
  try {
    const status = fs.readFileSync(`/proc/${pid}/status`, "utf8");
    const m = status.match(/VmRSS:\s+(\d+)\s+kB/);
    return m ? Number(m[1]) : null;
  } catch {
    return null;
  }
}

function hostSnapshot() {
  const [l1, l5, l15] = os.loadavg();
  return {
    cpus: os.cpus().length,
    total_mem_mb: Math.round(os.totalmem() / 1048576),
    free_mem_mb: Math.round(os.freemem() / 1048576),
    load_1m: Number(l1.toFixed(2)),
    load_5m: Number(l5.toFixed(2)),
    load_15m: Number(l15.toFixed(2)),
    platform: os.platform(),
    arch: os.arch(),
  };
}

async function apiJson(urlPath, opts = {}) {
  const res = await fetch(`${APP_URL}${urlPath}`, opts);
  const data = await res.json().catch(() => ({}));
  return { ok: res.ok, status: res.status, data };
}

function countLines(filePath) {
  try {
    return fs
      .readFileSync(filePath, "utf8")
      .split("\n")
      .filter((l) => l.trim().length > 0 && !l.trim().startsWith(";") && !l.trim().startsWith("--")).length;
  } catch {
    return 0;
  }
}

async function measureMode(browser, mode, edits, serverPid, electricPid) {
  await apiJson("/api/admin/reset", { method: "POST" });

  // Measure initial load bytes + timing in a fresh browser context
  const ctx = await browser.newContext();
  const page = await ctx.newPage();
  const cdp = await ctx.newCDPSession(page);
  await cdp.send("Network.enable");

  let phaseBytes = 0;
  let phaseRequests = 0;
  const reqMap = new Map();
  cdp.on("Network.requestWillBeSent", (ev) => {
    if (ev.request.url.includes("/api/")) reqMap.set(ev.requestId, ev.request.url);
  });
  cdp.on("Network.loadingFinished", (ev) => {
    if (reqMap.has(ev.requestId)) {
      phaseBytes += ev.encodedDataLength || 0;
      phaseRequests += 1;
      reqMap.delete(ev.requestId);
    }
  });

  // Open a second observer browser tab to measure live remote propagation (A, B, C only)
  const obsCtx = mode !== "D" ? await browser.newContext() : null;
  const obsPage = obsCtx ? await obsCtx.newPage() : null;

  const tLoad = Date.now();
  await page.goto(`${APP_URL}/?mode=${mode}&user=director`);
  await page.waitForFunction(() => window.__rp && window.__rp.isReady(), { timeout: 45000 });
  const initialLoadMs = Date.now() - tLoad;
  await page.waitForTimeout(250);
  const initialBytes = phaseBytes;
  const initialRequests = phaseRequests;

  if (obsPage) {
    await obsPage.goto(`${APP_URL}/?mode=${mode}&user=payroll`);
    await obsPage.waitForFunction(() => window.__rp && window.__rp.isReady(), { timeout: 45000 });
    await obsPage.waitForTimeout(150);
  }

  const memAfterLoad = await page.evaluate(() => window.__rp.getMemory());
  const cdpHeap = await cdp.send("Runtime.getHeapUsage");

  // Reset payload counters before measured edit loop
  phaseBytes = 0;
  phaseRequests = 0;

  const i2rSamples = [];
  const confirmSamples = [];
  const serverSamples = [];
  const remoteSamples = [];
  const perEditBytes = [];
  let staleObservations = 0;
  let inconsistencies = 0;

  for (let i = 0; i < WARMUP_EDITS + EDITS_PER_MODE; i++) {
    const edit = edits[i % edits.length];
    const measured = i >= WARMUP_EDITS;
    const beforeBytes = phaseBytes;
    const targetV = (await page.evaluate(() => window.__rp.getState().version)) + (mode === "D" ? 0 : 1);

    const tRemoteStart = performance.now();
    const res = await page.evaluate((e) => window.__rp.measureInputToRender(e), edit);

    let remoteMs = null;
    if (obsPage && res.version) {
      try {
        await obsPage.waitForFunction(
          (v) => window.__rp.getState().version >= v,
          res.version,
          { timeout: 10000 }
        );
        remoteMs = performance.now() - tRemoteStart;
      } catch {
        staleObservations += 1;
      }
    }

    // Small settle tick to ensure ElectricSQL live poll finished delivering delta bytes
    await page.waitForTimeout(mode === "D" ? 5 : 40);

    // Track local consistency against target version
    if (measured && mode !== "D") {
      const localView = await page.evaluate(() => window.__rp.getView());
      const st = await page.evaluate(() => window.__rp.getState());
      if (st.version < targetV) staleObservations += 1;
      if (!localView || !localView.totals || localView.totals.emp_count === 0) inconsistencies += 1;
    }

    if (measured) {
      i2rSamples.push(res.input_to_render_ms);
      if (typeof res.confirm_ms === "number") confirmSamples.push(res.confirm_ms);
      if (typeof res.server_ms === "number") serverSamples.push(res.server_ms);
      if (typeof remoteMs === "number") remoteSamples.push(remoteMs);
      perEditBytes.push(Math.max(0, phaseBytes - beforeBytes));
    }
  }

  // For Mode D, also measure approving the staged sandbox scenario batch!
  let scenarioApprove = null;
  if (mode === "D") {
    const beforeApproveBytes = phaseBytes;
    const appRes = await page.evaluate(() => window.__rp.approveScenario({}));
    await page.waitForTimeout(100);
    scenarioApprove = {
      ok: appRes.ok,
      ms: Number((appRes.ms || 0).toFixed(3)),
      server_ms: Number((appRes.server_ms || 0).toFixed(3)),
      deltas: EDITS_PER_MODE + WARMUP_EDITS,
      wire_bytes: Math.max(0, phaseBytes - beforeApproveBytes),
    };
  }

  const memAfterEdits = await page.evaluate(() => window.__rp.getMemory());
  const cdpHeapAfter = await cdp.send("Runtime.getHeapUsage");
  const serverRssKb = serverPid ? readRssKb(serverPid) : null;
  const electricRssKb = electricPid ? readRssKb(electricPid) : null;

  // Authoritative final-state parity check against PostgreSQL Mode A read
  const { data: checkSess } = await apiJson("/api/session", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ user_id: "director" }),
  });
  await page.waitForTimeout(200);
  const finalLocal = await page.evaluate(() => window.__rp.getView());
  const { data: finalPg } = await apiJson("/api/snapshot/a", {
    headers: { "X-RP-Token": checkSess.token },
  });
  const finalTotalsMatch =
    finalLocal &&
    finalPg &&
    finalLocal.totals &&
    finalPg.totals &&
    ["emp_count", "vac_count", "visible_payroll_usd", "visible_vac_budget_usd", "budget_usd", "variance_usd"].every(
      (k) => finalLocal.totals[k] === finalPg.totals[k]
    );
  if (!finalTotalsMatch) inconsistencies += 1;

  await ctx.close();
  if (obsCtx) await obsCtx.close();

  return {
    mode,
    edits_measured: EDITS_PER_MODE,
    warmup_edits: WARMUP_EDITS,
    initial_load_ms: initialLoadMs,
    initial_payload_bytes: initialBytes,
    initial_api_requests: initialRequests,
    input_to_render_ms: { ...stats(i2rSamples), samples: i2rSamples.map((x) => Number(x.toFixed(3))) },
    confirm_ms: { ...stats(confirmSamples), samples: confirmSamples.map((x) => Number(x.toFixed(3))) },
    server_ms: { ...stats(serverSamples), samples: serverSamples.map((x) => Number(x.toFixed(3))) },
    remote_propagation_ms: { ...stats(remoteSamples), samples: remoteSamples.map((x) => Number(x.toFixed(3))) },
    incremental_payload_bytes: { ...stats(perEditBytes), samples: perEditBytes },
    memory: {
      browser_heap_used_mb_after_load: Number(((memAfterLoad?.used_js_heap_bytes || cdpHeap.usedSize) / 1048576).toFixed(2)),
      browser_heap_used_mb_after_edits: Number(((memAfterEdits?.used_js_heap_bytes || cdpHeapAfter.usedSize) / 1048576).toFixed(2)),
      server_rss_mb: serverRssKb ? Number((serverRssKb / 1024).toFixed(2)) : null,
      electric_rss_mb: electricRssKb ? Number((electricRssKb / 1024).toFixed(2)) : null,
    },
    consistency: {
      stale_observations: staleObservations,
      inconsistencies,
      final_totals_match_pg_a: Boolean(finalTotalsMatch),
    },
    scenario_approve: scenarioApprove,
  };
}

async function main() {
  const { data: fxPayload } = await apiJson(`/api/admin/fixture?edits=${EDITS_PER_MODE + WARMUP_EDITS + 4}`);
  const { fixture, edits } = fxPayload;
  const empById = Object.fromEntries(fixture.people.map((p) => [p.employee_id, p]));
  // Enrich salary_edit / transfer with self-contained metadata for Mode D local delta previews
  // (server ALWAYS ignores client metadata and revalidates against authoritative PostgreSQL rows).
  const loopEdits = edits.map((e, i) => {
    const base = e.op === "hiring_plan_add" ? { ...e, entity_id: `req-bench-${i}` } : { ...e };
    if (base.op === "salary_edit") {
      const emp = empById[base.entity_id];
      return { ...base, unit_id: emp.unit_id, job_track: emp.job_track, job_level: emp.job_level, currency: emp.currency };
    }
    if (base.op === "transfer") {
      const emp = empById[base.entity_id];
      return {
        ...base,
        from_unit_id: emp.unit_id,
        job_track: emp.job_track,
        job_level: emp.job_level,
        currency: emp.currency,
        base_salary: emp.base_salary,
        usd_salary: emp.usd_salary,
      };
    }
    return base;
  });
  const { data: dbStats } = await apiJson("/api/admin/db-stats");

  const browser = await chromium.launch({
    headless: true,
    executablePath: fs.existsSync(CHROME_PATH) ? CHROME_PATH : undefined,
    args: ["--no-sandbox", "--disable-setuid-sandbox", "--disable-dev-shm-usage"],
  });

  try {
    const serverPid = Number(process.env.RP_SERVER_PID || dbStats.server_pid || 0) || null;
    const electricPid = Number(process.env.RP_ELECTRIC_PID || 0) || null;
    const hostStart = hostSnapshot();

    const results = [];
    // Measure all four architectures in clean isolated contexts
    for (const mode of ["A", "B", "C", "D"]) {
      console.log(`Benchmarking Mode ${mode}...`);
      const r = await measureMode(browser, mode, loopEdits, serverPid, electricPid);
      console.log(
        `  Mode ${mode}: load=${r.initial_load_ms}ms (${(r.initial_payload_bytes / 1024).toFixed(1)} KB) ` +
          `i2r_p50=${r.input_to_render_ms.p50}ms ack_p50=${r.confirm_ms.p50}ms ` +
          `remote_p50=${r.remote_propagation_ms.p50}ms heap=${r.memory.browser_heap_used_mb_after_edits}MB`
      );
      results.push(r);
    }

    const hostEnd = hostSnapshot();
    const complexity = {
      schema_sql_sloc: countLines("resources/schema.sql"),
      core_clj_sloc: countLines("src/rp/core.clj"),
      db_clj_sloc: countLines("src/rp/db.clj"),
      proxy_clj_sloc: countLines("src/rp/proxy.clj"),
      server_clj_sloc: countLines("src/rp/server.clj"),
      app_cljs_sloc: countLines("src-cljs/rp/app.cljs"),
      total_experiment_sloc:
        countLines("resources/schema.sql") +
        countLines("src/rp/core.clj") +
        countLines("src/rp/db.clj") +
        countLines("src/rp/proxy.clj") +
        countLines("src/rp/server.clj") +
        countLines("src-cljs/rp/app.cljs"),
    };

    const output = {
      experiment: "reactive-planning",
      date: new Date().toISOString(),
      stack: {
        postgresql: "16.15",
        electricsql: "1.8.1",
        electric_client: "1.5.28",
        clojure: "1.12.6",
        shadow_cljs: "3.7.1",
        browser: "Chromium (headless)",
      },
      fixture: {
        employees: fixture.people.length,
        vacancies: fixture.vacancies.length,
        departments: fixture.units.length,
        currencies: fixture.fx_rates.length,
        pg_database_mb: Number((dbStats.db_bytes / 1048576).toFixed(2)),
        pg_buckets_kb: Number((dbStats.buckets_bytes / 1024).toFixed(2)),
        pg_bucket_rows: Number(dbStats.bucket_rows),
      },
      host: {
        start: hostStart,
        end: hostEnd,
      },
      lock_file: "/tmp/canopy-experiment-benchmark.lock",
      complexity,
      results,
    };

    fs.mkdirSync(path.dirname(OUT_FILE), { recursive: true });
    fs.writeFileSync(OUT_FILE, JSON.stringify(output, null, 2));
    console.log(`\nBenchmark complete -> ${OUT_FILE}`);
  } finally {
    await browser.close();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

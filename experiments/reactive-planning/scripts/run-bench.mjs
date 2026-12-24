import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { chromium } from "playwright-core";
import { affectedShapesForEdit, waitForOracleConvergence } from "./convergence.mjs";

const APP_URL = process.env.RP_APP_URL;
const OUT_FILE = process.env.RP_BENCH_OUT || path.resolve("results/raw-bench.json");
const CHROME_PATH = process.env.CHROME_PATH || undefined;
const EDITS_PER_MODE = Number(process.env.RP_BENCH_EDITS || 20);
const WARMUP_EDITS = Number(process.env.RP_BENCH_WARMUP || 3);
const WRITE_MICRO_EDITS = Number(process.env.RP_WRITE_MICRO_EDITS || 24);
const WRITE_MICRO_TRIALS = Number(process.env.RP_WRITE_MICRO_TRIALS || 3);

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

function runPythonOracleSeries(fixture, edits, usersMap) {
  const input = JSON.stringify({ series: true, fixture, edits, users: usersMap });
  const out = execFileSync("python3", [path.resolve("scripts/oracle.py")], {
    input,
    encoding: "utf8",
    maxBuffer: 128 * 1024 * 1024,
  });
  return JSON.parse(out);
}

async function measureWriteMicro(edits) {
  const { data: dirSess } = await apiJson("/api/session", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ user_id: "director" }),
  });

  const aAll = [];
  const bAll = [];
  const aByOp = {};
  const bByOp = {};
  const trialDetails = [];

  for (let t = 0; t < WRITE_MICRO_TRIALS; t++) {
    const order = t % 2 === 0 ? ["A", "B"] : ["B", "A"];
    const trialRow = { trial: t + 1, order };
    for (const mode of order) {
      await apiJson("/api/admin/reset", { method: "POST" });
      // Verify bucket checksum before/after for Mode A sanity
      const { data: csBefore } = await apiJson("/api/admin/bucket-checksum");
      const samples = [];
      for (let i = 0; i < WRITE_MICRO_EDITS; i++) {
        const edit = edits[i];
        const r = await apiJson("/api/edit", {
          method: "POST",
          headers: { "Content-Type": "application/json", "X-RP-Token": dirSess.token },
          body: JSON.stringify({ mode, edit }),
        });
        if (!r.ok) throw new Error(`write micro ${mode} failed: ${JSON.stringify(r.data)}`);
        samples.push(r.data.server_ms);
        (mode === "A" ? aAll : bAll).push(r.data.server_ms);
        const byOp = mode === "A" ? aByOp : bByOp;
        (byOp[edit.op] ||= []).push(r.data.server_ms);
      }
      const { data: csAfter } = await apiJson("/api/admin/bucket-checksum");
      trialRow[mode] = {
        ...stats(samples),
        buckets_unchanged:
          csBefore.payroll_local_sum === csAfter.payroll_local_sum &&
          csBefore.row_count === csAfter.row_count,
      };
    }
    trialDetails.push(trialRow);
  }

  return {
    description:
      "Alternating isolated PostgreSQL write transactions (no browsers, no ElectricSQL shape long-polls) comparing Mode A (skip-projection=true) vs Mode B (atomic planning_buckets delta upsert).",
    trials: WRITE_MICRO_TRIALS,
    edits_per_trial: WRITE_MICRO_EDITS,
    mode_a_server_ms: { ...stats(aAll), by_op: Object.fromEntries(Object.entries(aByOp).map(([k, v]) => [k, stats(v)])) },
    mode_b_server_ms: { ...stats(bAll), by_op: Object.fromEntries(Object.entries(bByOp).map(([k, v]) => [k, stats(v)])) },
    trials_detail: trialDetails,
  };
}

async function measureMode(browser, mode, loopEdits, oracleSeries, serverPid, electricPid) {
  await apiJson("/api/admin/reset", { method: "POST" });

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

  // For Mode D, observer runs in Mode B so we measure D-approve -> live observer convergence!
  const obsMode = mode === "D" ? "B" : mode;
  const obsCtx = await browser.newContext();
  const obsPage = await obsCtx.newPage();

  const tLoad = Date.now();
  await page.goto(`${APP_URL}/?mode=${mode}&user=director`);
  await page.waitForFunction(() => window.__rp && window.__rp.isReady(), { timeout: 45000 });
  const initialLoadMs = Date.now() - tLoad;
  await page.waitForTimeout(200);
  const initialBytes = phaseBytes;
  const initialRequests = phaseRequests;

  await obsPage.goto(`${APP_URL}/?mode=${obsMode}&user=payroll`);
  await obsPage.waitForFunction(() => window.__rp && window.__rp.isReady(), { timeout: 45000 });
  await obsPage.waitForTimeout(150);

  // Verify baseline state + DOM match oracle[0]
  const baseCheckW = await waitForOracleConvergence(page, {
    mode,
    targetVersion: 1,
    expected: oracleSeries[0].director,
    requireVersion: true,
    requireShapes: false,
    requireSnapshotAVersion: mode === "A",
    timeoutMs: 10000,
  });
  const baseCheckO = await waitForOracleConvergence(obsPage, {
    mode: obsMode,
    targetVersion: 1,
    expected: oracleSeries[0].payroll,
    requireVersion: true,
    requireShapes: false,
    requireSnapshotAVersion: obsMode === "A",
    timeoutMs: 10000,
  });
  if (baseCheckW.timed_out || baseCheckO.timed_out) {
    throw new Error(`Mode ${mode} baseline did not match oracle in state+DOM`);
  }

  const memAfterLoad = await page.evaluate(() => window.__rp.getMemory());
  const cdpHeap = await cdp.send("Runtime.getHeapUsage");

  // Reset payload counters before measured loop
  phaseBytes = 0;
  phaseRequests = 0;

  const totalSteps = WARMUP_EDITS + EDITS_PER_MODE;
  const wVersionSamples = [];
  const wShapesSamples = [];
  const wRenderSamples = [];
  const wOptimisticSamples = [];
  const confirmSamples = [];
  const serverSamples = [];
  const oVersionSamples = [];
  const oShapesSamples = [];
  const oRenderSamples = [];
  const perEditBytes = [];

  let wVersionBeforeData = 0;
  let oVersionBeforeData = 0;
  let wTimeouts = 0;
  let oTimeouts = 0;
  let oMismatches = 0;
  let wMismatches = 0;

  for (let i = 0; i < totalSteps; i++) {
    const edit = loopEdits[i];
    const measured = i >= WARMUP_EDITS;
    const stepExp = oracleSeries[i + 1];
    const beforeBytes = phaseBytes;
    const targetV = mode === "D" ? 1 : i + 2;

    if (mode === "D") {
      // Mode D PREVIEW: local staging only (uncommitted, zero server writes, zero observer change)
      const wBase = await page.evaluate(() => performance.now());
      await page.evaluate((e) => window.__rp.submitEdit(e), edit);
      const previewConv = await waitForOracleConvergence(page, {
        mode: "D",
        targetVersion: 1,
        expected: stepExp.director,
        requireVersion: false,
        requireShapes: false,
        timeoutMs: 5000,
        startOrigin: wBase,
      });

      await page.waitForTimeout(5);
      if (measured) {
        if (previewConv.timed_out) wTimeouts += 1;
        else wRenderSamples.push(previewConv.render_converged_ms);
        if (!previewConv.state_ok || !previewConv.dom_ok) wMismatches += 1;
        perEditBytes.push(Math.max(0, phaseBytes - beforeBytes));
      }
      continue;
    }

    const wBaseOps = await page.evaluate(() => ({ ...(window.__rp.getState().electric_ops || {}) }));
    const oBaseOps = await obsPage.evaluate(() => ({ ...(window.__rp.getState().electric_ops || {}) }));
    const wGrants = await page.evaluate(() => window.__rp.getState().grants);
    const oGrants = await obsPage.evaluate(() => window.__rp.getState().grants);
    const wReqShapes = affectedShapesForEdit(mode, edit.op, wGrants);
    const oReqShapes = affectedShapesForEdit(obsMode, edit.op, oGrants);

    // Start oracle+DOM convergence watchers BEFORE triggering submitEdit so zero milestones are missed
    const wStart = await page.evaluate(() => performance.now());
    const wConvP = waitForOracleConvergence(page, {
      mode,
      targetVersion: targetV,
      expected: stepExp.director,
      requiredShapes: wReqShapes,
      baselineOps: wBaseOps,
      requireVersion: true,
      requireShapes: mode !== "A",
      requireSnapshotAVersion: mode === "A",
      timeoutMs: 15000,
      startOrigin: wStart,
    });
    const wOptP =
      mode === "C"
        ? waitForOracleConvergence(page, {
            mode: "C",
            targetVersion: targetV,
            expected: stepExp.director,
            requireVersion: false,
            requireShapes: false,
            timeoutMs: 5000,
            startOrigin: wStart,
          })
        : Promise.resolve(null);

    const oConvP = waitForOracleConvergence(obsPage, {
      mode: obsMode,
      targetVersion: targetV,
      expected: stepExp.payroll,
      requiredShapes: oReqShapes,
      baselineOps: oBaseOps,
      requireVersion: true,
      requireShapes: obsMode !== "A",
      requireSnapshotAVersion: obsMode === "A",
      timeoutMs: 15000,
    });

    const submitRes = await page.evaluate((e) => window.__rp.submitEdit(e), edit);
    const [wConv, wOpt, oConv] = await Promise.all([wConvP, wOptP, oConvP]);

    // Brief settle so CDP records trailing response bytes
    await page.waitForTimeout(35);

    if (measured) {
      if (wConv.timed_out) wTimeouts += 1;
      else {
        wRenderSamples.push(wConv.render_converged_ms);
        if (wConv.version_seen_ms !== null) wVersionSamples.push(wConv.version_seen_ms);
        if (wConv.shapes_seen_ms !== null) wShapesSamples.push(wConv.shapes_seen_ms);
        if (wConv.version_before_data) wVersionBeforeData += 1;
      }
      if (!wConv.state_ok || !wConv.dom_ok) wMismatches += 1;
      if (wOpt && !wOpt.timed_out) wOptimisticSamples.push(wOpt.render_converged_ms);

      if (typeof submitRes.confirm_ms === "number") confirmSamples.push(submitRes.confirm_ms);
      if (typeof submitRes.server_ms === "number") serverSamples.push(submitRes.server_ms);

      if (oConv.timed_out) oTimeouts += 1;
      else {
        oRenderSamples.push(oConv.render_converged_ms);
        if (oConv.version_seen_ms !== null) oVersionSamples.push(oConv.version_seen_ms);
        if (oConv.shapes_seen_ms !== null) oShapesSamples.push(oConv.shapes_seen_ms);
        if (oConv.version_before_data) oVersionBeforeData += 1;
      }
      if (!oConv.state_ok || !oConv.dom_ok) oMismatches += 1;

      perEditBytes.push(Math.max(0, phaseBytes - beforeBytes));
    }
  }

  // For Mode D, verify DB remained at v1 throughout preview, THEN measure D-APPROVE + remote observer convergence!
  let scenarioPreviewSummary = null;
  let scenarioApproveSummary = null;
  if (mode === "D") {
    const { data: healthPre } = await apiJson("/api/health");
    const obsPre = await obsPage.evaluate(() => window.__rp.getState().version);
    const oBaseOps = await obsPage.evaluate(() => ({ ...(window.__rp.getState().electric_ops || {}) }));
    scenarioPreviewSummary = {
      db_version_unchanged_during_preview: healthPre.version === 1,
      observer_version_unchanged_during_preview: obsPre === 1,
      deltas_staged: totalSteps,
      local_preview_render_ms: { ...stats(wRenderSamples), samples: wRenderSamples },
      incremental_payload_bytes: { ...stats(perEditBytes), samples: perEditBytes },
    };

    const beforeApproveBytes = phaseBytes;
    const oConvP = waitForOracleConvergence(obsPage, {
      mode: "B",
      targetVersion: 2,
      expected: oracleSeries[totalSteps].payroll,
      requiredShapes: ["planning_payroll", "dept_budgets"],
      baselineOps: oBaseOps,
      requireVersion: true,
      requireShapes: true,
      timeoutMs: 15000,
    });
    const appRes = await page.evaluate(() => window.__rp.approveScenario({}));
    const oConv = await oConvP;
    await page.waitForTimeout(100);

    scenarioApproveSummary = {
      ok: appRes.ok,
      deltas_committed: totalSteps,
      client_ack_ms: Number((appRes.ms || 0).toFixed(3)),
      server_tx_ms: Number((appRes.server_ms || 0).toFixed(3)),
      wire_bytes: Math.max(0, phaseBytes - beforeApproveBytes),
      observer_version_seen_ms: oConv.version_seen_ms,
      observer_shapes_seen_ms: oConv.shapes_seen_ms,
      observer_render_converged_ms: oConv.render_converged_ms,
      observer_version_before_data: oConv.version_before_data,
      observer_timed_out: oConv.timed_out,
      observer_state_and_dom_match_oracle: oConv.state_ok && oConv.dom_ok,
    };
  }

  const memAfterEdits = await page.evaluate(() => window.__rp.getMemory());
  const cdpHeapAfter = await cdp.send("Runtime.getHeapUsage");
  const serverRssKb = serverPid ? readRssKb(serverPid) : null;
  const electricRssKb = electricPid ? readRssKb(electricPid) : null;

  await ctx.close();
  await obsCtx.close();

  return {
    mode,
    edits_measured: EDITS_PER_MODE,
    warmup_edits: WARMUP_EDITS,
    initial_load_ms: initialLoadMs,
    initial_payload_bytes: initialBytes,
    initial_api_requests: initialRequests,
    writer: {
      optimistic_render_ms: mode === "C" ? { ...stats(wOptimisticSamples), samples: wOptimisticSamples } : null,
      version_seen_ms: mode !== "D" ? { ...stats(wVersionSamples), samples: wVersionSamples } : null,
      shapes_seen_ms: mode === "B" || mode === "C" ? { ...stats(wShapesSamples), samples: wShapesSamples } : null,
      render_converged_ms: { ...stats(wRenderSamples), samples: wRenderSamples },
      version_before_data_count: wVersionBeforeData,
      convergence_timeouts: wTimeouts,
      oracle_state_or_dom_mismatches: wMismatches,
    },
    confirm_ms: mode !== "D" ? { ...stats(confirmSamples), samples: confirmSamples.map((x) => Number(x.toFixed(3))) } : null,
    server_ms: mode !== "D" ? { ...stats(serverSamples), samples: serverSamples.map((x) => Number(x.toFixed(3))) } : null,
    remote_observer: mode !== "D" ? {
      observer_mode: obsMode,
      version_seen_ms: { ...stats(oVersionSamples), samples: oVersionSamples },
      shapes_seen_ms: obsMode === "B" || obsMode === "C" ? { ...stats(oShapesSamples), samples: oShapesSamples } : null,
      render_converged_ms: { ...stats(oRenderSamples), samples: oRenderSamples },
      version_before_data_count: oVersionBeforeData,
      convergence_timeouts: oTimeouts,
      oracle_state_or_dom_mismatches: oMismatches,
    } : null,
    incremental_payload_bytes: { ...stats(perEditBytes), samples: perEditBytes },
    memory: {
      browser_heap_used_mb_after_load: Number(((memAfterLoad?.used_js_heap_bytes || cdpHeap.usedSize) / 1048576).toFixed(2)),
      browser_heap_used_mb_after_edits: Number(((memAfterEdits?.used_js_heap_bytes || cdpHeapAfter.usedSize) / 1048576).toFixed(2)),
      server_rss_mb: serverRssKb ? Number((serverRssKb / 1024).toFixed(2)) : null,
      electric_rss_mb: electricRssKb ? Number((electricRssKb / 1024).toFixed(2)) : null,
    },
    scenario_preview: scenarioPreviewSummary,
    scenario_approve: scenarioApproveSummary,
  };
}

async function main() {
  const totalNeeded = Math.max(EDITS_PER_MODE + WARMUP_EDITS, WRITE_MICRO_EDITS) + 4;
  const { data: fxPayload } = await apiJson(`/api/admin/fixture?edits=${totalNeeded}`);
  const { fixture, edits } = fxPayload;
  const empById = Object.fromEntries(fixture.people.map((p) => [p.employee_id, { ...p }]));
  const vacById = Object.fromEntries(fixture.vacancies.map((v) => [v.request_id, { ...v }]));
  const bdgByKey = Object.fromEntries(fixture.budgets.map((b) => [`${b.unit_id}:${b.quarter}`, { ...b }]));
  const fxByCcy = Object.fromEntries(fixture.fx_rates.map((r) => [r.currency, Number(r.rate_micro)]));
  const toUsd = (amt, r) => {
    const p = amt * r;
    return p < 0 ? -Math.trunc((-p + 500000) / 1000000) : Math.trunc((p + 500000) / 1000000);
  };
  const loopEdits = edits.map((e, i) => {
    const base = e.op === "hiring_plan_add" ? { ...e, entity_id: `req-bench-${i}` } : { ...e };
    if (base.op === "salary_edit") {
      const emp = empById[base.entity_id];
      const newCcy = base.new_currency || emp.currency;
      const newSal = base.new_salary !== undefined ? base.new_salary : emp.base_salary + (base.delta_salary || 0);
      const out = {
        ...base,
        unit_id: emp.unit_id,
        job_track: emp.job_track,
        job_level: emp.job_level,
        currency: emp.currency,
        old_salary: emp.base_salary,
        old_usd_salary: emp.usd_salary,
      };
      emp.currency = newCcy;
      emp.base_salary = newSal;
      emp.usd_salary = toUsd(newSal, fxByCcy[newCcy]);
      return out;
    }
    if (base.op === "budget_edit") {
      const k = `${base.unit_id}:${base.quarter}`;
      const b = bdgByKey[k];
      const newB = base.new_budget !== undefined ? base.new_budget : b.budget_local + (base.delta_budget || 0);
      const out = {
        ...base,
        currency: b.currency,
        old_budget: b.budget_local,
        old_budget_usd: b.budget_usd,
      };
      b.budget_local = newB;
      b.budget_usd = toUsd(newB, fxByCcy[b.currency]);
      return out;
    }
    if (base.op === "transfer") {
      const emp = empById[base.entity_id];
      const out = {
        ...base,
        from_unit_id: emp.unit_id,
        job_track: emp.job_track,
        job_level: emp.job_level,
        currency: emp.currency,
        base_salary: emp.base_salary,
        usd_salary: emp.usd_salary,
      };
      emp.unit_id = base.new_unit_id;
      return out;
    }
    if (base.op === "hiring_plan_update") {
      const vac = vacById[base.entity_id];
      const out = {
        ...base,
        old_unit_id: vac.unit_id,
        old_quarter: vac.hire_quarter,
        old_currency: vac.currency,
        old_salary: vac.base_salary,
        old_usd_salary: vac.usd_salary,
        job_track: vac.job_track,
        job_level: vac.job_level,
      };
      vac.unit_id = base.new_unit_id || vac.unit_id;
      vac.hire_quarter = base.new_quarter || vac.hire_quarter;
      vac.currency = base.new_currency || vac.currency;
      if (base.new_salary !== undefined) vac.base_salary = base.new_salary;
      return out;
    }
    return base;
  });

  const totalSteps = WARMUP_EDITS + EDITS_PER_MODE;
  const usersMap = Object.fromEntries(
    fixture.users.filter((u) => u.id === "director" || u.id === "payroll").map((u) => [u.id, u.grants])
  );
  console.log(`Computing independent Python oracle series (${totalSteps + 1} states)...`);
  const oracleSeries = runPythonOracleSeries(fixture, loopEdits.slice(0, totalSteps), usersMap);

  const { data: dbStats } = await apiJson("/api/admin/db-stats");
  const serverPid = Number(process.env.RP_SERVER_PID || dbStats.server_pid || 0) || null;
  const electricPid = Number(process.env.RP_ELECTRIC_PID || 0) || null;
  const hostStart = hostSnapshot();

  console.log(`Running isolated A vs B write-cost microbenchmark (${WRITE_MICRO_TRIALS} alternating trials x ${WRITE_MICRO_EDITS} edits)...`);
  const writeCostMicro = await measureWriteMicro(loopEdits.slice(0, WRITE_MICRO_EDITS));
  console.log(
    `  Isolated write tx p50: A=${writeCostMicro.mode_a_server_ms.p50}ms (mean ${writeCostMicro.mode_a_server_ms.mean}ms) ` +
      `vs B=${writeCostMicro.mode_b_server_ms.p50}ms (mean ${writeCostMicro.mode_b_server_ms.mean}ms)`
  );

  const browser = await chromium.launch({
    headless: true,
    executablePath: CHROME_PATH && fs.existsSync(CHROME_PATH) ? CHROME_PATH : undefined,
    args: ["--no-sandbox", "--disable-setuid-sandbox", "--disable-dev-shm-usage"],
  });

  try {
    const results = [];
    for (const mode of ["A", "B", "C", "D"]) {
      console.log(`Benchmarking Mode ${mode} (oracle-verified state+DOM convergence)...`);
      const r = await measureMode(browser, mode, loopEdits.slice(0, totalSteps), oracleSeries, serverPid, electricPid);
      if (mode === "D") {
        console.log(
          `  Mode D preview: load=${r.initial_load_ms}ms (${(r.initial_payload_bytes / 1024).toFixed(1)} KB) ` +
            `local_p50=${r.writer.render_converged_ms.p50}ms heap=${r.memory.browser_heap_used_mb_after_edits}MB | ` +
            `approve(${r.scenario_approve.deltas_committed} deltas): ack=${r.scenario_approve.client_ack_ms}ms ` +
            `obs_render=${r.scenario_approve.observer_render_converged_ms}ms`
        );
      } else {
        console.log(
          `  Mode ${mode}: load=${r.initial_load_ms}ms (${(r.initial_payload_bytes / 1024).toFixed(1)} KB) ` +
            `w_ver_p50=${r.writer.version_seen_ms.p50}ms w_conv_p50=${r.writer.render_converged_ms.p50}ms ` +
            `(v<data=${r.writer.version_before_data_count}, to=${r.writer.convergence_timeouts}) | ` +
            `o_ver_p50=${r.remote_observer.version_seen_ms.p50}ms o_conv_p50=${r.remote_observer.render_converged_ms.p50}ms ` +
            `(v<data=${r.remote_observer.version_before_data_count}, to=${r.remote_observer.convergence_timeouts})`
        );
      }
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
      revision: 2,
      date: new Date().toISOString(),
      stack: {
        postgresql: "16.15",
        electricsql: "1.8.1",
        electric_client: "1.5.28",
        clojure: "1.12.6",
        shadow_cljs: "3.7.1",
        browser: "Chromium (headless)",
      },
      methodology: {
        oracle_verified_state_and_dom: true,
        separates_version_heartbeat_from_render_convergence: true,
        requires_affected_electric_shapes: true,
        counts_timeouts_and_premature_versions: true,
        isolated_write_cost_microbenchmark: true,
        distinguishes_d_preview_from_approval: true,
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
      write_cost_micro: writeCostMicro,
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

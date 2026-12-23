import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { chromium } from "playwright-core";
import { affectedShapesForEdit, waitForOracleConvergence } from "./convergence.mjs";

const APP_URL = process.env.RP_APP_URL;
const OUT_FILE = process.env.RP_VERIFY_OUT || path.resolve("results/verification.json");
const CHROME_PATH = process.env.CHROME_PATH || undefined;

if (!APP_URL) {
  console.error("RP_APP_URL is required (run via scripts/stack.py exec node scripts/test-suite.mjs)");
  process.exit(1);
}

function assert(cond, msg) {
  if (!cond) throw new Error(`ASSERTION FAILED: ${msg}`);
}

function runPythonOracle(fixture, edits, usersMap) {
  const input = JSON.stringify({ fixture, edits, users: usersMap });
  const out = execFileSync("python3", [path.resolve("scripts/oracle.py")], {
    input,
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
  });
  return JSON.parse(out);
}

function compareRollups(actual, expected, label) {
  const keys = [
    "emp_count",
    "vac_count",
    "visible_payroll_usd",
    "visible_vac_budget_usd",
    "visible_cost_usd",
    "budget_usd",
    "variance_usd",
  ];
  for (const k of keys) {
    if (actual.totals[k] !== expected.totals[k]) {
      throw new Error(
        `[${label}] totals.${k} mismatch: actual=${actual.totals[k]} expected=${expected.totals[k]}`
      );
    }
  }
  if (actual.departments.length !== expected.departments.length) {
    throw new Error(`[${label}] department count mismatch`);
  }
  for (let i = 0; i < expected.departments.length; i++) {
    const a = actual.departments[i];
    const e = expected.departments[i];
    if (a.unit_id !== e.unit_id) {
      throw new Error(`[${label}] dept[${i}] unit_id mismatch: ${a.unit_id} vs ${e.unit_id}`);
    }
    for (const k of keys) {
      if (a[k] !== e[k]) {
        throw new Error(`[${label}] dept ${a.unit_id}.${k}: actual=${a[k]} expected=${e[k]}`);
      }
    }
    const aCcy = JSON.stringify(Object.entries(a.by_currency || {}).sort());
    const eCcy = JSON.stringify(Object.entries(e.by_currency || {}).sort());
    if (aCcy !== eCcy) {
      throw new Error(`[${label}] dept ${a.unit_id}.by_currency: ${aCcy} vs ${eCcy}`);
    }
    for (const q of ["Q1", "Q2", "Q3", "Q4"]) {
      for (const k of ["vac_count", "vac_budget_usd", "budget_usd"]) {
        if (a.by_quarter[q][k] !== e.by_quarter[q][k]) {
          throw new Error(
            `[${label}] dept ${a.unit_id}.by_quarter.${q}.${k}: ${a.by_quarter[q][k]} vs ${e.by_quarter[q][k]}`
          );
        }
      }
    }
  }
}

async function apiJson(urlPath, opts = {}) {
  const res = await fetch(`${APP_URL}${urlPath}`, opts);
  const data = await res.json().catch(() => ({}));
  return { ok: res.ok, status: res.status, data };
}

async function waitForReady(page, timeout = 30000) {
  await page.waitForFunction(() => window.__rp && window.__rp.isReady(), { timeout });
}

async function waitForVersion(page, version, timeout = 20000) {
  await page.waitForFunction(
    (v) => window.__rp && window.__rp.getState().version >= v,
    version,
    { timeout }
  );
  // Give ElectricSQL bucket shapes a brief tick to finish flushing the same transaction.
  await page.waitForTimeout(120);
}

async function main() {
  const report = {
    date: new Date().toISOString(),
    tests: {},
    passed: false,
  };

  const launchOpts = {
    headless: true,
    executablePath: fs.existsSync(CHROME_PATH) ? CHROME_PATH : undefined,
    args: ["--no-sandbox", "--disable-setuid-sandbox", "--disable-dev-shm-usage"],
  };

  const browser = await chromium.launch(launchOpts);
  try {
    // Load canonical fixture and deterministic edits from the server
    const { data: fxPayload } = await apiJson("/api/admin/fixture?edits=16");
    const { fixture, edits } = fxPayload;
    const usersMap = Object.fromEntries(fixture.users.map((u) => [u.id, u.grants]));
    report.fixture = {
      employees: fixture.people.length,
      vacancies: fixture.vacancies.length,
      currencies: fixture.fx_rates.length,
      departments: fixture.units.length,
      deterministic_edits: edits.length,
    };

    // -----------------------------------------------------------------------
    // TEST 1: Deterministic Edit Parity across A, B, C, D vs Python Oracle
    // -----------------------------------------------------------------------
    console.log("TEST 1: Deterministic edit parity across A, B, C, D vs independent Python oracle...");
    await apiJson("/api/admin/reset", { method: "POST" });
    const baselineOracle = runPythonOracle(fixture, [], usersMap);
    const afterEditsOracle = runPythonOracle(fixture, edits, usersMap);

    // Commit edits deterministically through director session
    const { data: dirSess } = await apiJson("/api/session", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ user_id: "director" }),
    });
    for (const edit of edits) {
      const r = await apiJson("/api/edit", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-RP-Token": dirSess.token },
        body: JSON.stringify({ mode: "B", edit }),
      });
      assert(r.ok, `Edit ${edit.seq} ${edit.op} failed: ${JSON.stringify(r.data)}`);
    }

    const modeParity = [];
    const ctx1 = await browser.newContext();
    const page1 = await ctx1.newPage();

    // Verify Modes A, B, C in REAL Chromium for every user!
    for (const mode of ["A", "B", "C"]) {
      for (const uid of ["director", "partner", "payroll", "recruiter", "staff", "planner_df"]) {
        await page1.goto(`${APP_URL}/?mode=${mode}&user=${uid}`);
        await waitForReady(page1, 35000);
        const view = await page1.evaluate(() => window.__rp.getView());
        compareRollups(view, afterEditsOracle[uid], `mode=${mode} user=${uid}`);
        modeParity.push({ mode, user: uid, match: true });
      }
    }

    // Verify Mode D local scenario delta parity across all 4 op kinds (self-contained deltas on bucket baseline;
    // server ALWAYS ignores client-supplied metadata and revalidates against authoritative PostgreSQL rows!)
    await apiJson("/api/admin/reset", { method: "POST" });
    const empById = Object.fromEntries(fixture.people.map((p) => [p.employee_id, p]));
    const dEdits = [
      edits.find((e) => e.op === "salary_edit"),
      edits.find((e) => e.op === "transfer"),
      edits.find((e) => e.op === "hiring_plan_add"),
      edits.find((e) => e.op === "budget_edit"),
    ].map((e) => {
      if (e.op === "salary_edit") {
        const emp = empById[e.entity_id];
        return { ...e, unit_id: emp.unit_id, job_track: emp.job_track, job_level: emp.job_level, currency: emp.currency };
      }
      if (e.op === "transfer") {
        const emp = empById[e.entity_id];
        return {
          ...e,
          from_unit_id: emp.unit_id,
          job_track: emp.job_track,
          job_level: emp.job_level,
          currency: emp.currency,
          base_salary: emp.base_salary,
          usd_salary: emp.usd_salary,
        };
      }
      return e;
    });
    const dOracle = runPythonOracle(fixture, dEdits, { director: usersMap.director });
    await page1.goto(`${APP_URL}/?mode=D&user=director`);
    await waitForReady(page1, 30000);
    compareRollups(
      await page1.evaluate(() => window.__rp.getView()),
      baselineOracle.director,
      "mode=D baseline"
    );
    for (const e of dEdits) {
      await page1.evaluate((edit) => window.__rp.submitEdit(edit), e);
    }
    await page1.waitForTimeout(50);
    const dView = await page1.evaluate(() => window.__rp.getView());
    compareRollups(dView, dOracle.director, "mode=D local deltas (all 4 ops)");
    // Verify DB version did NOT change!
    const dHealth = await apiJson("/api/health");
    assert(dHealth.data.version === 1, `Mode D local deltas mutated DB version: ${dHealth.data.version}`);
    modeParity.push({ mode: "D", user: "director", match: true, db_unchanged: true });

    await ctx1.close();
    report.tests.deterministic_parity = {
      passed: true,
      checks: modeParity.length,
      modes_verified: ["A", "B", "C", "D"],
      users_verified: ["director", "partner", "payroll", "recruiter", "staff", "planner_df"],
      note: "Mode D stages self-contained local deltas over the bucket baseline (avoiding syncing 8k/2k raw rows); server approval ignores client metadata and revalidates against authoritative PostgreSQL rows.",
    };
    console.log(`  PASS (${modeParity.length} checks vs Python oracle)`);

    // -----------------------------------------------------------------------
    // TEST 2: Two-User Live Collaboration via ElectricSQL
    // -----------------------------------------------------------------------
    console.log("TEST 2: Two-user live collaboration via ElectricSQL...");
    await apiJson("/api/admin/reset", { method: "POST" });
    const ctxA = await browser.newContext();
    const ctxB = await browser.newContext();
    const pageA = await ctxA.newPage(); // director in Mode C
    const pageB = await ctxB.newPage(); // payroll in Mode B
    await Promise.all([
      pageA.goto(`${APP_URL}/?mode=C&user=director`),
      pageB.goto(`${APP_URL}/?mode=B&user=payroll`),
    ]);
    await Promise.all([waitForReady(pageA, 35000), waitForReady(pageB, 35000)]);

    const collabEdit = edits.find((e) => e.op === "salary_edit");
    const collabOracle = runPythonOracle(fixture, [collabEdit], {
      director: usersMap.director,
      payroll: usersMap.payroll,
    });
    const tCollab = Date.now();
    await pageA.evaluate((e) => window.__rp.submitEdit(e), collabEdit);
    await waitForVersion(pageB, 2, 15000);
    // Poll until Mode B's bucket totals match oracle exactly (not just model_state heartbeat!)
    const expectedPayroll = collabOracle.payroll.totals.visible_payroll_usd;
    await pageB.waitForFunction(
      (exp) => window.__rp.getView().totals.visible_payroll_usd === exp,
      expectedPayroll,
      { timeout: 15000 }
    );
    const collabLatencyMs = Date.now() - tCollab;
    compareRollups(await pageA.evaluate(() => window.__rp.getView()), collabOracle.director, "collab userA");
    compareRollups(await pageB.evaluate(() => window.__rp.getView()), collabOracle.payroll, "collab userB");
    await ctxA.close();
    await ctxB.close();
    report.tests.two_user_collaboration = {
      passed: true,
      writer: "director (Mode C)",
      observer: "payroll (Mode B)",
      end_to_end_propagation_ms: collabLatencyMs,
    };
    console.log(`  PASS (propagation=${collabLatencyMs}ms)`);

    // -----------------------------------------------------------------------
    // TEST 3: Live Revocation & ZERO Hidden Pay Wire Audit
    // -----------------------------------------------------------------------
    console.log("TEST 3: Live permission revocation + zero hidden pay wire audit...");
    await apiJson("/api/admin/reset", { method: "POST" });
    // Put a unique canary salary on an Engineering IC <= 5 employee (emp-00013 -> verify unit/track/level)
    const targetEmp = fixture.people.find(
      (p) => p.unit_id === "u1" && p.job_track === "IC" && p.job_level <= 5
    );
    assert(targetEmp, "Could not find Engineering IC<=5 employee");
    const canarySalary = 918273;
    const { data: dirSess2 } = await apiJson("/api/session", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ user_id: "director" }),
    });
    await apiJson("/api/edit", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-RP-Token": dirSess2.token },
      body: JSON.stringify({
        mode: "B",
        edit: { op: "salary_edit", entity_id: targetEmp.employee_id, new_salary: canarySalary, new_currency: "USD" },
      }),
    });

    // Sub-test 3a: Fresh `staff` browser in Mode C must NEVER receive ANY salary field on wire
    const ctxStaff = await browser.newContext();
    const pageStaff = await ctxStaff.newPage();
    const staffWireBodies = [];
    pageStaff.on("response", async (resp) => {
      if (resp.url().includes("/api/electric/") || resp.url().includes("/api/snapshot/")) {
        try {
          const text = await resp.text();
          staffWireBodies.push({ url: resp.url(), status: resp.status(), body: text });
        } catch {}
      }
    });
    await pageStaff.goto(`${APP_URL}/?mode=C&user=staff`);
    await waitForReady(pageStaff, 35000);
    const staffLeaks = staffWireBodies.filter(
      (r) =>
        r.body.includes(String(canarySalary)) ||
        r.body.includes('"base_salary"') ||
        r.body.includes('"usd_salary"') ||
        r.body.includes('"payroll_usd"')
    );
    assert(staffLeaks.length === 0, `Hidden pay leaked to staff over wire: ${staffLeaks.length} responses`);
    await ctxStaff.close();

    // Sub-test 3b: `partner` initially sees canarySalary, then is REVOKED live!
    const ctxPartner = await browser.newContext();
    const pagePartner = await ctxPartner.newPage();
    let revokedAt = false;
    const postRevokeBodies = [];
    const postRevokeApiStatuses = [];
    pagePartner.on("response", async (resp) => {
      if (!revokedAt) return;
      if (resp.url().includes("/api/electric/") || resp.url().includes("/api/snapshot/")) {
        try {
          const text = await resp.text();
          postRevokeBodies.push({ url: new URL(resp.url()).pathname, status: resp.status(), len: text.length, body: text });
          postRevokeApiStatuses.push(resp.status());
        } catch {}
      }
    });

    await pagePartner.goto(`${APP_URL}/?mode=C&user=partner`);
    await waitForReady(pagePartner, 35000);
    const sawCanaryBefore = await pagePartner.evaluate(
      (s) => window.__rp.hasValueInStore(s),
      String(canarySalary)
    );
    assert(sawCanaryBefore, `partner should see canary salary ${canarySalary} before revocation`);
    const epochBefore = await pagePartner.evaluate(() => window.__rp.getState().policy_epoch);

    // Revoke partner's grants completely!
    revokedAt = true;
    const revRes = await apiJson("/api/admin/grants", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ user_id: "partner", grants: [] }),
    });
    assert(revRes.ok, "Grant revocation failed");
    const newEpoch = revRes.data.user.policy_epoch;

    // Wait for partner client to purge and resync under new epoch
    await pagePartner.waitForFunction(
      (ep) => window.__rp.getState().policy_epoch >= ep && window.__rp.isReady(),
      newEpoch,
      { timeout: 15000 }
    );
    await pagePartner.waitForTimeout(300);

    const canaryAfter = await pagePartner.evaluate(
      (s) => window.__rp.hasValueInStore(s),
      String(canarySalary)
    );
    const domAfter = await pagePartner.textContent("body");
    const partnerViewAfter = await pagePartner.evaluate(() => window.__rp.getView());
    assert(!canaryAfter, "Canary salary remained in browser store after revocation!");
    assert(!domAfter.includes(String(canarySalary)), "Canary salary remained in DOM after revocation!");
    assert(partnerViewAfter.totals.visible_payroll_usd === 0, "Payroll USD nonzero after revocation!");
    assert(partnerViewAfter.totals.budget_usd === 0, "Budget USD nonzero after revocation!");
    assert(partnerViewAfter.totals.vac_count === 0, "Vacancy count nonzero after revocation!");

    const postRevokeLeaks = postRevokeBodies.filter(
      (r) =>
        r.body.includes(String(canarySalary)) ||
        r.body.includes('"base_salary"') ||
        r.body.includes('"usd_salary"') ||
        r.body.includes('"payroll_usd"')
    );
    assert(postRevokeLeaks.length === 0, `Hidden pay delivered after revocation: ${postRevokeLeaks.length}`);

    // Sub-test 3c: Direct spoof attempt with old epoch and new epoch against Shape Proxy
    const { data: partnerTok } = await apiJson("/api/session", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ user_id: "partner" }),
    });
    const staleEpochRes = await fetch(
      `${APP_URL}/api/electric/employee_comp?token=${partnerTok.token}&epoch=${epochBefore}&offset=-1`
    );
    const freshEpochRes = await fetch(
      `${APP_URL}/api/electric/employee_comp?token=${partnerTok.token}&epoch=${newEpoch}&offset=-1`
    );
    const injectRes = await fetch(
      `${APP_URL}/api/electric/employee_comp?token=${partnerTok.token}&epoch=${newEpoch}&offset=-1&where=1%3D1&table=employee_comp`
    );
    assert(staleEpochRes.status === 409, `Expected 409 on stale epoch, got ${staleEpochRes.status}`);
    assert(freshEpochRes.status === 403, `Expected 403 on revoked employee_comp, got ${freshEpochRes.status}`);
    assert(injectRes.status === 403, `Expected 403 ignoring client where/table, got ${injectRes.status}`);

    await ctxPartner.close();
    report.tests.revocation_and_security = {
      passed: true,
      staff_initial_wire_leaks: staffLeaks.length,
      staff_wire_responses_inspected: staffWireBodies.length,
      partner_saw_canary_before_revoke: sawCanaryBefore,
      partner_store_has_canary_after_revoke: canaryAfter,
      partner_post_revoke_wire_leaks: postRevokeLeaks.length,
      partner_post_revoke_responses_inspected: postRevokeBodies.length,
      stale_epoch_proxy_status: staleEpochRes.status,
      revoked_proxy_status: freshEpochRes.status,
      client_where_override_status: injectRes.status,
    };
    console.log("  PASS (0 hidden pay bytes on wire for staff and post-revoke partner)");

    // -----------------------------------------------------------------------
    // TEST 4: Offline / Reconnect & Reconciliation
    // -----------------------------------------------------------------------
    console.log("TEST 4: Reconnect & reconciliation after concurrent edits...");
    await apiJson("/api/admin/reset", { method: "POST" });
    const ctxRec = await browser.newContext();
    const pageRec = await ctxRec.newPage();
    await pageRec.goto(`${APP_URL}/?mode=C&user=director`);
    await waitForReady(pageRec, 35000);

    // Go offline (abort ElectricSQL streams)
    await pageRec.evaluate(() => window.__rp.setOnline(false));
    await pageRec.waitForTimeout(200);

    // Apply 8 concurrent edits while browser is disconnected
    const recEdits = edits.slice(0, 8);
    const recOracle = runPythonOracle(fixture, recEdits, { director: usersMap.director });
    const { data: dirSess3 } = await apiJson("/api/session", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ user_id: "director" }),
    });
    for (const e of recEdits) {
      await apiJson("/api/edit", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-RP-Token": dirSess3.token },
        body: JSON.stringify({ mode: "B", edit: e }),
      });
    }

    // Confirm disconnected client is still at version 1
    const preRecState = await pageRec.evaluate(() => window.__rp.getState());
    assert(preRecState.version === 1, `Offline client unexpectedly saw v${preRecState.version}`);

    // Reconnect and verify exact convergence!
    const tRec = Date.now();
    await pageRec.evaluate(() => window.__rp.setOnline(true));
    await waitForReady(pageRec, 35000);
    await waitForVersion(pageRec, 9, 15000);
    await pageRec.waitForFunction(
      (exp) => window.__rp.getView().totals.visible_payroll_usd === exp,
      recOracle.director.totals.visible_payroll_usd,
      { timeout: 15000 }
    );
    const recMs = Date.now() - tRec;
    compareRollups(await pageRec.evaluate(() => window.__rp.getView()), recOracle.director, "reconnected director");
    await ctxRec.close();
    report.tests.reconnect_reconciliation = {
      passed: true,
      missed_edits_reconciled: recEdits.length,
      reconnect_to_converged_ms: recMs,
      final_version: 9,
    };
    console.log(`  PASS (reconciled ${recEdits.length} missed edits in ${recMs}ms)`);

    // -----------------------------------------------------------------------
    // TEST 5: Sandbox Scenario Server Revalidation (Mode D)
    // -----------------------------------------------------------------------
    console.log("TEST 5: Sandbox scenario server revalidation (happy, stale, revoked, budget)...");
    await apiJson("/api/admin/reset", { method: "POST" });
    const ctxD = await browser.newContext();
    const pageD = await ctxD.newPage();
    await pageD.goto(`${APP_URL}/?mode=D&user=director`);
    await waitForReady(pageD, 30000);

    // 5a: Happy-path approval
    const scnEdits = [
      edits.find((e) => e.op === "salary_edit"),
      edits.find((e) => e.op === "budget_edit"),
    ];
    for (const e of scnEdits) {
      await pageD.evaluate((edit) => window.__rp.submitEdit(edit), e);
    }
    const okApp = await pageD.evaluate(() => window.__rp.approveScenario({}));
    assert(okApp.ok && okApp.status === "approved", `Happy approval failed: ${JSON.stringify(okApp)}`);
    const happyOracle = runPythonOracle(fixture, scnEdits, { director: usersMap.director });
    compareRollups(okApp.snapshot, happyOracle.director, "scenario happy approval");

    // 5b: Stale-base conflict rejection (version is now 2; send base_version=1)
    await pageD.evaluate((edit) => window.__rp.submitEdit(edit), edits[0]);
    const staleApp = await pageD.evaluate(() => window.__rp.approveScenario({ base_version: 1 }));
    assert(!staleApp.ok && staleApp.http_status === 409 && staleApp.code === "stale_base",
      `Expected 409 stale_base, got ${JSON.stringify(staleApp)}`);
    await pageD.evaluate(() => window.__rp.discardScenario());

    // 5c: Budget guardrail rejection (huge salary raise exceeding max_overrun_usd=1000)
    const hugeEdit = { op: "salary_edit", entity_id: "emp-00013", delta_salary: 50000000 };
    await pageD.evaluate((edit) => window.__rp.submitEdit(edit), hugeEdit);
    const bdgApp = await pageD.evaluate(() => window.__rp.approveScenario({ max_overrun_usd: 1000 }));
    assert(!bdgApp.ok && bdgApp.http_status === 422 && bdgApp.code === "budget_exceeded",
      `Expected 422 budget_exceeded, got ${JSON.stringify(bdgApp)}`);
    await pageD.evaluate(() => window.__rp.discardScenario());

    // 5d: Revoked permission rejection mid-draft!
    const { data: pTok } = await apiJson("/api/session", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ user_id: "partner" }),
    });
    const engEmp = fixture.people.find((p) => p.unit_id === "u1" && p.job_track === "IC" && p.job_level <= 5);
    // Revoke partner first
    await apiJson("/api/admin/grants", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ user_id: "partner", grants: [] }),
    });
    const revApp = await apiJson("/api/scenario/approve", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-RP-Token": pTok.token },
      body: JSON.stringify({
        scenario_id: "scn-revoked",
        title: "Revoked test",
        base_version: 2,
        deltas: [{ op: "salary_edit", entity_id: engEmp.employee_id, delta_salary: 5000 }],
      }),
    });
    assert(!revApp.ok && revApp.status === 403, `Expected 403 on revoked approval, got ${revApp.status}`);

    // Confirm version is still 2 (neither 5b, 5c, nor 5d mutated baseline!)
    const finalHealth = await apiJson("/api/health");
    assert(finalHealth.data.version === 2, `Rejected scenarios mutated version: ${finalHealth.data.version}`);

    await ctxD.close();
    report.tests.scenario_revalidation = {
      passed: true,
      happy_status: okApp.http_status || 200,
      stale_base_status: staleApp.http_status,
      budget_guardrail_status: bdgApp.http_status,
      revoked_actor_status: revApp.status,
      baseline_version_after_rejections: finalHealth.data.version,
    };
    console.log("  PASS (all 4 revalidation cases verified)");

    // -----------------------------------------------------------------------
    // TEST 6: Delayed Financial Row Regression (Detects Premature Version Confirmation)
    // -----------------------------------------------------------------------
    console.log("TEST 6: Delayed-row regression (version heartbeat arrives before financial row)...");
    await apiJson("/api/admin/reset", { method: "POST" });
    const delayedEdit = edits.find((e) => e.op === "salary_edit");
    const delayedOracle = runPythonOracle(fixture, [delayedEdit], {
      director: usersMap.director,
      payroll: usersMap.payroll,
    });
    const delayMs = 350;
    const delayedResults = {};

    for (const [label, obsMode, delayedShape] of [
      ["mode_b_planning_payroll", "B", "planning_payroll"],
      ["mode_c_employee_comp", "C", "employee_comp"],
    ]) {
      await apiJson("/api/admin/reset", { method: "POST" });
      const ctxW = await browser.newContext();
      const ctxO = await browser.newContext();
      const pageW = await ctxW.newPage();
      const pageO = await ctxO.newPage();

      // Register route BEFORE navigation so even the first live long-poll is intercepted.
      // Delay ONLY the financial row shape update (model_state heartbeat flows immediately!).
      let delayedOnce = false;
      let delayedHit = false;
      await pageO.route(`**/api/electric/${delayedShape}*`, async (route) => {
        try {
          const resp = await route.fetch();
          const body = await resp.text();
          if (!delayedOnce && body.includes('"operation":"update"')) {
            delayedOnce = true;
            delayedHit = true;
            await new Promise((r) => setTimeout(r, delayMs));
          }
          await route.fulfill({ response: resp, body });
        } catch {
          // Ignore long-poll canceled when context closes at end of test case.
        }
      });

      await Promise.all([
        pageW.goto(`${APP_URL}/?mode=B&user=director`),
        pageO.goto(`${APP_URL}/?mode=${obsMode}&user=payroll`),
      ]);
      await Promise.all([waitForReady(pageW, 35000), waitForReady(pageO, 35000)]);
      await pageO.waitForTimeout(100);

      const baseOps = await pageO.evaluate(() => ({ ...(window.__rp.getState().electric_ops || {}) }));
      const convP = waitForOracleConvergence(pageO, {
        mode: obsMode,
        targetVersion: 2,
        expected: delayedOracle.payroll,
        requiredShapes: affectedShapesForEdit(obsMode, delayedEdit.op),
        baselineOps: baseOps,
        requireVersion: true,
        requireShapes: true,
        timeoutMs: 10000,
      });
      await pageW.evaluate((e) => window.__rp.submitEdit(e), delayedEdit);
      const conv = await convP;

      assert(delayedHit, `[${label}] route interceptor never fired for delayed update!`);

      assert(!conv.timed_out, `[${label}] timed out waiting for delayed row convergence`);
      assert(conv.state_ok && conv.dom_ok && conv.shapes_ok, `[${label}] did not converge in state/DOM/shapes`);
      assert(
        conv.version_before_data === true,
        `[${label}] failed to detect premature version heartbeat before delayed row (${JSON.stringify(conv)})`
      );
      assert(
        conv.render_converged_ms >= conv.version_seen_ms + 250,
        `[${label}] declared render done too early: version=${conv.version_seen_ms}ms render=${conv.render_converged_ms}ms`
      );
      delayedResults[label] = {
        delayed_shape: delayedShape,
        injected_delay_ms: delayMs,
        version_seen_ms: conv.version_seen_ms,
        shapes_seen_ms: conv.shapes_seen_ms,
        render_converged_ms: conv.render_converged_ms,
        version_before_data: conv.version_before_data,
        premature_gap_ms: Number((conv.render_converged_ms - conv.version_seen_ms).toFixed(2)),
      };
      await pageO.unrouteAll({ behavior: "ignoreErrors" });
      await ctxW.close();
      await ctxO.close();
    }
    report.tests.delayed_row_regression = {
      passed: true,
      cases: delayedResults,
    };
    console.log(
      `  PASS (B gap=${delayedResults.mode_b_planning_payroll.premature_gap_ms}ms, ` +
        `C gap=${delayedResults.mode_c_employee_comp.premature_gap_ms}ms)`
    );

    // -----------------------------------------------------------------------
    // TEST 7: Verify Mode A Actually Skips planning_buckets Maintenance
    // -----------------------------------------------------------------------
    console.log("TEST 7: Verify Mode A skips planning_buckets maintenance vs Mode B...");
    await apiJson("/api/admin/reset", { method: "POST" });
    const { data: csBefore } = await apiJson("/api/admin/bucket-checksum");
    const { data: dirTokA } = await apiJson("/api/session", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ user_id: "director" }),
    });
    const salEditA = edits.find((e) => e.op === "salary_edit");
    const resA = await apiJson("/api/edit", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-RP-Token": dirTokA.token },
      body: JSON.stringify({ mode: "A", edit: salEditA }),
    });
    assert(resA.ok, "Mode A edit failed");
    const { data: csAfterA } = await apiJson("/api/admin/bucket-checksum");
    assert(
      csBefore.payroll_usd_sum === csAfterA.payroll_usd_sum &&
        csBefore.payroll_local_sum === csAfterA.payroll_local_sum &&
        csBefore.row_count === csAfterA.row_count,
      `Mode A unexpectedly mutated planning_buckets! before=${JSON.stringify(csBefore)} after=${JSON.stringify(csAfterA)}`
    );
    // Confirm Mode A live read DOES see the edit even though planning_buckets is stale
    const { data: snapA } = await apiJson("/api/snapshot/a", {
      headers: { "X-RP-Token": dirTokA.token },
    });
    const { data: snapBStale } = await apiJson("/api/snapshot/b", {
      headers: { "X-RP-Token": dirTokA.token },
    });
    const oracleAfterA = runPythonOracle(fixture, [salEditA], { director: usersMap.director });
    assert(
      snapA.totals.visible_payroll_usd === oracleAfterA.director.totals.visible_payroll_usd,
      "Mode A snapshot did not reflect Mode A edit"
    );
    assert(
      snapBStale.totals.visible_payroll_usd !== oracleAfterA.director.totals.visible_payroll_usd,
      "Mode B buckets unexpectedly reflected Mode A edit!"
    );
    // Rebuild, apply same edit via Mode B, and verify planning_buckets updates atomically
    await apiJson("/api/admin/reset", { method: "POST" });
    await apiJson("/api/edit", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-RP-Token": dirTokA.token },
      body: JSON.stringify({ mode: "B", edit: salEditA }),
    });
    const { data: csAfterB } = await apiJson("/api/admin/bucket-checksum");
    assert(
      csAfterB.payroll_local_sum !== csBefore.payroll_local_sum,
      "Mode B failed to update planning_buckets!"
    );
    report.tests.mode_a_skips_projection = {
      passed: true,
      bucket_checksum_unchanged_on_mode_a: true,
      mode_a_snapshot_fresh: true,
      mode_b_buckets_updated: true,
      payroll_local_before: csBefore.payroll_local_sum,
      payroll_local_after_mode_a: csAfterA.payroll_local_sum,
      payroll_local_after_mode_b: csAfterB.payroll_local_sum,
    };
    console.log("  PASS (Mode A leaves planning_buckets untouched; Mode B updates atomically)");

    report.passed = true;
    fs.mkdirSync(path.dirname(OUT_FILE), { recursive: true });
    fs.writeFileSync(OUT_FILE, JSON.stringify(report, null, 2));
    console.log(`\nALL VERIFICATION TESTS PASSED -> ${OUT_FILE}`);
  } finally {
    await browser.close();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

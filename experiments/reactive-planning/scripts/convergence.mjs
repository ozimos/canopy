/**
 * Shared oracle-verified state + DOM convergence helpers for tests and benchmarks.
 * Separates version heartbeat observations from true authorized state + DOM convergence
 * and verifies that affected ElectricSQL shapes actually delivered updates.
 */

export function affectedShapesForEdit(mode, op, grants = null) {
  const hasOpen = !grants || grants.some((g) => g.action === "open");
  const hasPay = !grants || grants.some((g) => g.action === "pay");
  if (mode === "A") return [];
  if (mode === "B" || mode === "D") {
    switch (op) {
      case "salary_edit":
        return hasPay ? ["planning_payroll"] : [];
      case "transfer":
        return hasPay ? ["planning_headcount", "planning_payroll"] : ["planning_headcount"];
      case "hiring_plan_add":
      case "hiring_plan_update":
        if (hasOpen && hasPay) return ["planning_headcount", "planning_payroll"];
        if (hasOpen) return ["planning_headcount"];
        return [];
      case "budget_edit":
        return hasPay ? ["dept_budgets"] : [];
      default:
        return [];
    }
  }
  if (mode === "C") {
    switch (op) {
      case "salary_edit":
        return hasPay ? ["employee_comp"] : [];
      case "transfer":
        return hasPay ? ["employees", "employee_comp"] : ["employees"];
      case "hiring_plan_add":
      case "hiring_plan_update":
        if (hasOpen && hasPay) return ["vacancies", "vacancy_comp"];
        if (hasOpen) return ["vacancies"];
        return [];
      case "budget_edit":
        return hasPay ? ["dept_budgets"] : [];
      default:
        return [];
    }
  }
  return [];
}

/**
 * Polls inside the browser page until state AND rendered DOM match `expected`
 * (and, when enabled, `model_state.version >= targetVersion` and affected shapes updated).
 *
 * Returns detailed milestone timings relative to `startTime` (or browser performance.now()).
 */
export async function waitForOracleConvergence(
  page,
  {
    mode,
    targetVersion,
    expected,
    requiredShapes = [],
    baselineOps = {},
    requireVersion = true,
    requireShapes = true,
    requireSnapshotAVersion = false,
    timeoutMs = 15000,
    startOrigin = null,
  }
) {
  return page.evaluate(
    (cfg) =>
      new Promise((resolve) => {
        const tStart = cfg.startOrigin !== null ? cfg.startOrigin : performance.now();
        const totalKeys = [
          "emp_count",
          "vac_count",
          "visible_payroll_usd",
          "visible_vac_budget_usd",
          "visible_cost_usd",
          "budget_usd",
          "variance_usd",
        ];

        function fmtUsd(n) {
          const v = Math.trunc(Number(n) || 0);
          const s = Math.abs(v).toLocaleString("en-US");
          return v < 0 ? `-$${s}` : `$${s}`;
        }

        function fmtCurrencies(byCcy) {
          const entries = Object.entries(byCcy || {}).sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
          if (!entries.length) return "—";
          return entries.map(([c, v]) => `${c}:${Math.trunc(Number(v) || 0).toLocaleString("en-US")}`).join(" · ");
        }

        function stateMatches(view, exp) {
          if (!view || !view.totals || !view.departments) return false;
          for (const k of totalKeys) {
            if (view.totals[k] !== exp.totals[k]) return false;
          }
          if (view.departments.length !== exp.departments.length) return false;
          for (let i = 0; i < exp.departments.length; i++) {
            const a = view.departments[i];
            const e = exp.departments[i];
            if (a.unit_id !== e.unit_id) return false;
            for (const k of totalKeys) {
              if (a[k] !== e[k]) return false;
            }
            const aCcy = JSON.stringify(Object.entries(a.by_currency || {}).sort());
            const eCcy = JSON.stringify(Object.entries(e.by_currency || {}).sort());
            if (aCcy !== eCcy) return false;
            for (const q of ["Q1", "Q2", "Q3", "Q4"]) {
              for (const qk of ["vac_count", "vac_budget_usd", "budget_usd"]) {
                if (!a.by_quarter || !a.by_quarter[q] || a.by_quarter[q][qk] !== e.by_quarter[q][qk]) {
                  return false;
                }
              }
            }
          }
          return true;
        }

        function domMatches(exp) {
          const kpiMap = {
            emp_count: String(exp.totals.emp_count),
            vac_count: String(exp.totals.vac_count),
            visible_payroll_usd: fmtUsd(exp.totals.visible_payroll_usd),
            visible_vac_budget_usd: fmtUsd(exp.totals.visible_vac_budget_usd),
            budget_usd: fmtUsd(exp.totals.budget_usd),
            variance_usd: fmtUsd(exp.totals.variance_usd),
          };
          for (const [k, want] of Object.entries(kpiMap)) {
            const el = document.querySelector(`[data-kpi="${k}"]`);
            if (!el || el.textContent !== want) return false;
          }
          for (const d of exp.departments) {
            const row = document.querySelector(`tr[data-dept="${d.unit_id}"]`);
            if (!row) return false;
            const fields = {
              emp_count: String(d.emp_count),
              vac_count: String(d.vac_count),
              visible_payroll_usd: fmtUsd(d.visible_payroll_usd),
              visible_vac_budget_usd: fmtUsd(d.visible_vac_budget_usd),
              budget_usd: fmtUsd(d.budget_usd),
              variance_usd: fmtUsd(d.variance_usd),
              by_currency: fmtCurrencies(d.by_currency),
            };
            for (const [fk, want] of Object.entries(fields)) {
              const cell = row.querySelector(`[data-field="${fk}"]`);
              if (!cell || cell.textContent !== want) return false;
            }
          }
          return true;
        }

        function shapesUpdated(ops) {
          if (!cfg.requiredShapes.length) return true;
          return cfg.requiredShapes.every(
            (s) => (ops[s] || 0) > (cfg.baselineOps[s] || 0)
          );
        }

        let versionSeenMs = null;
        let dataOnlyMs = null;
        let shapesSeenMs = null;
        let versionSawStaleData = false;
        let lastCheckedRenderRev = -1;
        let lastCheckedDataOk = false;
        let done = false;

        function finish(timedOut) {
          if (done) return;
          done = true;
          const st = window.__rp.getState();
          const view = window.__rp.getView();
          const stateOk = stateMatches(view, cfg.expected);
          const domOk = domMatches(cfg.expected);
          const shapesOk = shapesUpdated(st.electric_ops || {});
          const elapsed = performance.now() - tStart;
          resolve({
            timed_out: timedOut,
            state_ok: stateOk,
            dom_ok: domOk,
            shapes_ok: shapesOk,
            version_seen_ms: versionSeenMs !== null ? Number(versionSeenMs.toFixed(3)) : null,
            shapes_seen_ms: shapesSeenMs !== null ? Number(shapesSeenMs.toFixed(3)) : null,
            data_only_ms: dataOnlyMs !== null ? Number(dataOnlyMs.toFixed(3)) : null,
            render_converged_ms: timedOut ? null : Number(elapsed.toFixed(3)),
            version_before_data: versionSawStaleData,
            final_version: st.version,
          });
        }

        function tick() {
          if (done) return;
          const now = performance.now();
          if (now - tStart > cfg.timeoutMs) {
            finish(true);
            return;
          }
          const st = window.__rp.getState();
          const ops = st.electric_ops || {};
          const vOk = !cfg.requireVersion || st.version >= cfg.targetVersion;
          const snapOk =
            !cfg.requireSnapshotAVersion ||
            (st.snapshot_a_version !== null && st.snapshot_a_version >= cfg.targetVersion);
          const sOk = !cfg.requireShapes || shapesUpdated(ops);

          // Only invoke full getView() + DOM checks when a new render actually occurred!
          // Prevents self-inflicted CPU starvation on Mode C's un-indexed 10k-row rollup.
          const rRev = st.render_rev || 0;
          if (rRev !== lastCheckedRenderRev) {
            lastCheckedRenderRev = rRev;
            const view = window.__rp.getView();
            lastCheckedDataOk = stateMatches(view, cfg.expected) && domMatches(cfg.expected);
          }
          const dOk = lastCheckedDataOk;

          if (versionSeenMs === null && cfg.requireVersion && st.version >= cfg.targetVersion) {
            versionSeenMs = now - tStart;
            if (!dOk || !sOk || !snapOk) {
              versionSawStaleData = true;
            }
          }
          if (shapesSeenMs === null && cfg.requiredShapes.length > 0 && shapesUpdated(ops)) {
            shapesSeenMs = now - tStart;
          }
          if (dataOnlyMs === null && dOk) {
            dataOnlyMs = now - tStart;
          }

          if (vOk && snapOk && sOk && dOk) {
            requestAnimationFrame(() => finish(false));
            return;
          }
          setTimeout(tick, 1);
        }

        tick();
      }),
    {
      mode,
      targetVersion,
      expected,
      requiredShapes,
      baselineOps,
      requireVersion,
      requireShapes,
      requireSnapshotAVersion,
      timeoutMs,
      startOrigin,
    }
  );
}

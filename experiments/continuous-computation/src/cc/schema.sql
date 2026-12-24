-- Continuous Workforce Intelligence Model - PostgreSQL 16 Schema
-- Native server-side incremental projections with exact 64-bit integer math.
-- Equivalent individual fact mutations, idempotency, cascading rollups, alerts, and scenarios.

CREATE TABLE units (
  unit_id    TEXT PRIMARY KEY,
  parent_id  TEXT REFERENCES units(unit_id),
  name       TEXT NOT NULL,
  depth      INT NOT NULL
);

CREATE TABLE unit_closure (
  ancestor_id   TEXT NOT NULL REFERENCES units(unit_id),
  descendant_id TEXT NOT NULL REFERENCES units(unit_id),
  depth         INT NOT NULL,
  PRIMARY KEY (ancestor_id, descendant_id)
);

CREATE TABLE tenants (
  tenant_id         TEXT PRIMARY KEY,
  projected_version BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE event_log (
  tenant_id   TEXT NOT NULL,
  event_id    TEXT NOT NULL,
  event_type  TEXT NOT NULL,
  applied_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, event_id)
);

CREATE TABLE outbox (
  seq         BIGSERIAL PRIMARY KEY,
  tenant_id   TEXT NOT NULL,
  event_id    TEXT NOT NULL,
  payload     JSONB NOT NULL,
  UNIQUE (tenant_id, event_id)
);
CREATE INDEX idx_outbox_tenant_seq ON outbox(tenant_id, seq);

-- Raw entity tables
CREATE TABLE employees (
  tenant_id     TEXT NOT NULL,
  employee_id   TEXT NOT NULL,
  unit_id       TEXT NOT NULL,
  manager_id    TEXT,
  base_salary   BIGINT NOT NULL,
  start_month   INT NOT NULL,
  exit_month    INT,
  status        TEXT NOT NULL,
  is_manager    BOOLEAN NOT NULL DEFAULT false,
  hired_in_year BOOLEAN NOT NULL DEFAULT false,
  PRIMARY KEY (tenant_id, employee_id)
);

CREATE TABLE requests (
  tenant_id     TEXT NOT NULL,
  request_id    TEXT NOT NULL,
  unit_id       TEXT NOT NULL,
  manager_id    TEXT,
  target_salary BIGINT NOT NULL,
  start_month   INT NOT NULL,
  status        TEXT NOT NULL,
  PRIMARY KEY (tenant_id, request_id)
);

CREATE TABLE budgets (
  tenant_id      TEXT NOT NULL,
  unit_id        TEXT NOT NULL,
  annual_budget  BIGINT NOT NULL,
  monthly_budget BIGINT NOT NULL,
  PRIMARY KEY (tenant_id, unit_id)
);

CREATE TABLE scenarios (
  tenant_id       TEXT NOT NULL,
  scenario_id     TEXT NOT NULL,
  merit_bps       BIGINT NOT NULL,
  merit_month     INT NOT NULL,
  benefits_bps    BIGINT NOT NULL,
  hiring_mult_bps BIGINT NOT NULL,
  PRIMARY KEY (tenant_id, scenario_id)
);

-- Additive subtree rollups per (tenant, unit)
CREATE TABLE subtree_rollups (
  tenant_id   TEXT NOT NULL,
  unit_id     TEXT NOT NULL,
  payroll_m   BIGINT[] NOT NULL,
  open_m      BIGINT[] NOT NULL,
  hires_q     BIGINT[] NOT NULL,
  exits_q     BIGINT[] NOT NULL,
  comp_bins   BIGINT[] NOT NULL,
  headcount   BIGINT NOT NULL DEFAULT 0,
  openings    BIGINT NOT NULL DEFAULT 0,
  opened_req  BIGINT NOT NULL DEFAULT 0,
  filled_req  BIGINT NOT NULL DEFAULT 0,
  sum_salary  BIGINT NOT NULL DEFAULT 0,
  start_hc    BIGINT NOT NULL DEFAULT 0,
  hires_12m   BIGINT NOT NULL DEFAULT 0,
  exits_12m   BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, unit_id)
);

-- Manager spans & restructuring alerts
CREATE TABLE manager_counts (
  tenant_id      TEXT NOT NULL,
  manager_id     TEXT NOT NULL,
  direct_reports BIGINT NOT NULL,
  PRIMARY KEY (tenant_id, manager_id)
);

CREATE TABLE manager_spans (
  tenant_id      TEXT NOT NULL,
  manager_id     TEXT NOT NULL,
  unit_id        TEXT,
  direct_reports BIGINT NOT NULL,
  status         TEXT NOT NULL,
  PRIMARY KEY (tenant_id, manager_id)
);

CREATE TABLE restructure_alerts (
  tenant_id      TEXT NOT NULL,
  manager_id     TEXT NOT NULL,
  unit_id        TEXT,
  direct_reports BIGINT NOT NULL,
  status         TEXT NOT NULL,
  severity       TEXT NOT NULL,
  PRIMARY KEY (tenant_id, manager_id)
);

-- Derived continuous intelligence per (tenant, unit)
CREATE TABLE unit_intelligence (
  tenant_id       TEXT NOT NULL,
  unit_id         TEXT NOT NULL,
  headcount       BIGINT NOT NULL,
  openings        BIGINT NOT NULL,
  annual_budget   BIGINT NOT NULL,
  monthly_budget  BIGINT NOT NULL,
  base_costs_m    BIGINT[] NOT NULL,
  base_12m_cost   BIGINT NOT NULL,
  crossing_m      INT,
  overrun_months  INT NOT NULL,
  utilization_bps BIGINT NOT NULL,
  over_budget     BOOLEAN NOT NULL,
  hires_q         BIGINT[] NOT NULL,
  exits_q         BIGINT[] NOT NULL,
  hires_12m       BIGINT NOT NULL,
  exits_12m       BIGINT NOT NULL,
  net_delta_12m   BIGINT NOT NULL,
  attrition_bps   BIGINT NOT NULL,
  opened_req      BIGINT NOT NULL,
  filled_req      BIGINT NOT NULL,
  fill_rate_bps   BIGINT NOT NULL,
  sum_salary      BIGINT NOT NULL,
  mean_salary     BIGINT NOT NULL,
  min_band        BIGINT NOT NULL,
  p50_band        BIGINT NOT NULL,
  p90_band        BIGINT NOT NULL,
  max_band        BIGINT NOT NULL,
  comp_bins       BIGINT[] NOT NULL,
  scenarios_json  JSONB NOT NULL,
  PRIMARY KEY (tenant_id, unit_id)
);

CREATE TABLE budget_alerts (
  tenant_id       TEXT NOT NULL,
  unit_id         TEXT NOT NULL,
  severity        TEXT NOT NULL,
  crossing_m      INT,
  overrun_months  INT NOT NULL,
  base_12m_cost   BIGINT NOT NULL,
  annual_budget   BIGINT NOT NULL,
  utilization_bps BIGINT NOT NULL,
  PRIMARY KEY (tenant_id, unit_id)
);

CREATE TABLE tenant_summary (
  tenant_id          TEXT PRIMARY KEY,
  headcount          BIGINT NOT NULL DEFAULT 0,
  openings           BIGINT NOT NULL DEFAULT 0,
  base_12m_cost      BIGINT NOT NULL DEFAULT 0,
  annual_budget      BIGINT NOT NULL DEFAULT 0,
  hires_12m          BIGINT NOT NULL DEFAULT 0,
  exits_12m          BIGINT NOT NULL DEFAULT 0,
  over_budget_units  INT NOT NULL DEFAULT 0,
  restructure_alerts INT NOT NULL DEFAULT 0,
  scenario_variance  JSONB NOT NULL DEFAULT '{}'::jsonb,
  newly_crossing     JSONB NOT NULL DEFAULT '{}'::jsonb
);

-- Seed static unit hierarchy (depth-3, 13 units)
INSERT INTO units (unit_id, parent_id, name, depth) VALUES
  ('u-root', NULL,     'Company',     0),
  ('u-eng',  'u-root', 'Engineering', 1),
  ('u-gtm',  'u-root', 'GTM',         1),
  ('u-ops',  'u-root', 'Operations',  1),
  ('u-plat', 'u-eng',  'Platform',    2),
  ('u-prod', 'u-eng',  'Product',     2),
  ('u-data', 'u-eng',  'Data',        2),
  ('u-sale', 'u-gtm',  'Sales',       2),
  ('u-mktg', 'u-gtm',  'Marketing',   2),
  ('u-cs',   'u-gtm',  'CS',          2),
  ('u-fin',  'u-ops',  'Finance',     2),
  ('u-hr',   'u-ops',  'People',      2),
  ('u-leg',  'u-ops',  'Legal',       2);

WITH RECURSIVE c(anc, des, d) AS (
  SELECT unit_id, unit_id, 0 FROM units
  UNION ALL
  SELECT u.parent_id, c.des, c.d + 1
  FROM c JOIN units u ON u.unit_id = c.anc
  WHERE u.parent_id IS NOT NULL
)
INSERT INTO unit_closure (ancestor_id, descendant_id, depth)
SELECT anc, des, d FROM c;

-- Pure helper functions (exact integer arithmetic matching cc.model)

CREATE OR REPLACE FUNCTION cc_zero_arr(n INT) RETURNS BIGINT[]
LANGUAGE sql IMMUTABLE AS $$
  SELECT array_fill(0::bigint, ARRAY[n]);
$$;

CREATE OR REPLACE FUNCTION cc_arr_add(a BIGINT[], b BIGINT[]) RETURNS BIGINT[]
LANGUAGE sql IMMUTABLE AS $$
  SELECT ARRAY(
    SELECT coalesce(a[i], 0) + coalesce(b[i], 0)
    FROM generate_subscripts(a, 1) AS i
    ORDER BY i
  );
$$;

CREATE OR REPLACE FUNCTION cc_comp_bucket(salary BIGINT) RETURNS INT
LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE
    WHEN salary < 60000 THEN 1
    ELSE least(16, 1 + (((salary - 60000) / 20000) + 1)::int)
  END;
$$;

CREATE OR REPLACE FUNCTION cc_bucket_floor(idx INT) RETURNS BIGINT
LANGUAGE sql IMMUTABLE AS $$
  -- idx is 1-based (1..16)
  SELECT CASE
    WHEN idx <= 1 THEN 0::bigint
    ELSE (60000 + (idx - 2) * 20000)::bigint
  END;
$$;

CREATE OR REPLACE FUNCTION cc_pct_floor(bins BIGINT[], total BIGINT, pct_num BIGINT, pct_den BIGINT) RETURNS BIGINT
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  target BIGINT;
  cum BIGINT := 0;
  i INT;
BEGIN
  IF total <= 0 THEN RETURN 0; END IF;
  target := greatest(1::bigint, (total * pct_num + pct_den - 1) / pct_den);
  FOR i IN 1..16 LOOP
    cum := cum + bins[i];
    IF cum >= target THEN RETURN cc_bucket_floor(i); END IF;
  END LOOP;
  RETURN cc_bucket_floor(16);
END;
$$;

CREATE OR REPLACE FUNCTION cc_min_band(bins BIGINT[], total BIGINT) RETURNS BIGINT
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE i INT;
BEGIN
  IF total <= 0 THEN RETURN 0; END IF;
  FOR i IN 1..16 LOOP
    IF bins[i] > 0 THEN RETURN cc_bucket_floor(i); END IF;
  END LOOP;
  RETURN 0;
END;
$$;

CREATE OR REPLACE FUNCTION cc_max_band(bins BIGINT[], total BIGINT) RETURNS BIGINT
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE i INT;
BEGIN
  IF total <= 0 THEN RETURN 0; END IF;
  FOR i IN REVERSE 16..1 LOOP
    IF bins[i] > 0 THEN RETURN cc_bucket_floor(i); END IF;
  END LOOP;
  RETURN 0;
END;
$$;

CREATE OR REPLACE FUNCTION cc_ensure_tenant(p_tenant TEXT) RETURNS VOID
LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO tenants (tenant_id, projected_version) VALUES (p_tenant, 0)
  ON CONFLICT (tenant_id) DO NOTHING;

  IF NOT EXISTS (SELECT 1 FROM scenarios WHERE tenant_id = p_tenant LIMIT 1) THEN
    INSERT INTO scenarios (tenant_id, scenario_id, merit_bps, merit_month, benefits_bps, hiring_mult_bps) VALUES
      (p_tenant, 'base',   0,   0, 2200, 10000),
      (p_tenant, 'growth', 400, 3, 2400, 12000),
      (p_tenant, 'freeze', 0,   0, 2200, 0)
    ON CONFLICT (tenant_id, scenario_id) DO NOTHING;
  END IF;

  INSERT INTO tenant_summary (tenant_id, scenario_variance, newly_crossing)
  VALUES (p_tenant, '{"base":0,"growth":0,"freeze":0}'::jsonb, '{"base":0,"growth":0,"freeze":0}'::jsonb)
  ON CONFLICT (tenant_id) DO NOTHING;

  IF NOT EXISTS (SELECT 1 FROM unit_intelligence WHERE tenant_id = p_tenant LIMIT 1) THEN
    PERFORM cc_recompute_unit(p_tenant, u.unit_id) FROM units u;
  END IF;
END;
$$;

CREATE OR REPLACE FUNCTION cc_apply_rollup_delta(
  p_tenant TEXT,
  p_unit TEXT,
  p_sign INT,
  p_payroll_m BIGINT[],
  p_open_m BIGINT[],
  p_hires_q BIGINT[],
  p_exits_q BIGINT[],
  p_comp_bins BIGINT[],
  p_hc BIGINT,
  p_openings BIGINT,
  p_opened_req BIGINT,
  p_filled_req BIGINT,
  p_sum_sal BIGINT,
  p_start_hc BIGINT,
  p_hires_12m BIGINT,
  p_exits_12m BIGINT
) RETURNS VOID
LANGUAGE plpgsql AS $$
DECLARE
  v_anc TEXT;
  v_pm BIGINT[];
  v_om BIGINT[];
  v_hq BIGINT[];
  v_eq BIGINT[];
  v_cb BIGINT[];
BEGIN
  v_pm := ARRAY(SELECT x * p_sign FROM unnest(p_payroll_m) WITH ORDINALITY AS t(x, i) ORDER BY i);
  v_om := ARRAY(SELECT x * p_sign FROM unnest(p_open_m)    WITH ORDINALITY AS t(x, i) ORDER BY i);
  v_hq := ARRAY(SELECT x * p_sign FROM unnest(p_hires_q)   WITH ORDINALITY AS t(x, i) ORDER BY i);
  v_eq := ARRAY(SELECT x * p_sign FROM unnest(p_exits_q)   WITH ORDINALITY AS t(x, i) ORDER BY i);
  v_cb := ARRAY(SELECT x * p_sign FROM unnest(p_comp_bins) WITH ORDINALITY AS t(x, i) ORDER BY i);

  FOR v_anc IN SELECT ancestor_id FROM unit_closure WHERE descendant_id = p_unit LOOP
    INSERT INTO subtree_rollups (
      tenant_id, unit_id, payroll_m, open_m, hires_q, exits_q, comp_bins,
      headcount, openings, opened_req, filled_req, sum_salary, start_hc, hires_12m, exits_12m
    ) VALUES (
      p_tenant, v_anc, v_pm, v_om, v_hq, v_eq, v_cb,
      p_hc * p_sign, p_openings * p_sign, p_opened_req * p_sign, p_filled_req * p_sign,
      p_sum_sal * p_sign, p_start_hc * p_sign, p_hires_12m * p_sign, p_exits_12m * p_sign
    )
    ON CONFLICT (tenant_id, unit_id) DO UPDATE SET
      payroll_m  = cc_arr_add(subtree_rollups.payroll_m,  excluded.payroll_m),
      open_m     = cc_arr_add(subtree_rollups.open_m,     excluded.open_m),
      hires_q    = cc_arr_add(subtree_rollups.hires_q,    excluded.hires_q),
      exits_q    = cc_arr_add(subtree_rollups.exits_q,    excluded.exits_q),
      comp_bins  = cc_arr_add(subtree_rollups.comp_bins,  excluded.comp_bins),
      headcount  = subtree_rollups.headcount  + excluded.headcount,
      openings   = subtree_rollups.openings   + excluded.openings,
      opened_req = subtree_rollups.opened_req + excluded.opened_req,
      filled_req = subtree_rollups.filled_req + excluded.filled_req,
      sum_salary = subtree_rollups.sum_salary + excluded.sum_salary,
      start_hc   = subtree_rollups.start_hc   + excluded.start_hc,
      hires_12m  = subtree_rollups.hires_12m  + excluded.hires_12m,
      exits_12m  = subtree_rollups.exits_12m  + excluded.exits_12m;
  END LOOP;
END;
$$;

CREATE OR REPLACE FUNCTION cc_apply_emp_delta(p_tenant TEXT, p_emp employees, p_sign INT) RETURNS VOID
LANGUAGE plpgsql AS $$
DECLARE
  v_mrate BIGINT;
  v_exit INT;
  v_pm BIGINT[] := cc_zero_arr(12);
  v_hq BIGINT[] := cc_zero_arr(4);
  v_eq BIGINT[] := cc_zero_arr(4);
  v_cb BIGINT[] := cc_zero_arr(16);
  v_active BOOLEAN;
  i INT;
BEGIN
  IF p_emp.employee_id IS NULL THEN RETURN; END IF;
  v_active := (p_emp.status = 'active');
  v_mrate := p_emp.base_salary / 12;
  v_exit := coalesce(p_emp.exit_month, 12);
  FOR i IN 0..11 LOOP
    IF i >= p_emp.start_month AND i < v_exit THEN
      v_pm[i + 1] := v_mrate;
    END IF;
  END LOOP;
  IF p_emp.hired_in_year THEN
    v_hq[(least(11, greatest(0, p_emp.start_month)) / 3) + 1] := 1;
  END IF;
  IF NOT v_active THEN
    v_eq[(least(11, v_exit) / 3) + 1] := 1;
  END IF;
  IF v_active THEN
    v_cb[cc_comp_bucket(p_emp.base_salary)] := 1;
  END IF;

  PERFORM cc_apply_rollup_delta(
    p_tenant, p_emp.unit_id, p_sign,
    v_pm, cc_zero_arr(12), v_hq, v_eq, v_cb,
    CASE WHEN v_active THEN 1 ELSE 0 END,
    0, 0, 0,
    CASE WHEN v_active THEN p_emp.base_salary ELSE 0 END,
    CASE WHEN p_emp.hired_in_year THEN 0 ELSE 1 END,
    CASE WHEN p_emp.hired_in_year THEN 1 ELSE 0 END,
    CASE WHEN v_active THEN 0 ELSE 1 END
  );
END;
$$;

CREATE OR REPLACE FUNCTION cc_apply_req_delta(p_tenant TEXT, p_req requests, p_sign INT) RETURNS VOID
LANGUAGE plpgsql AS $$
DECLARE
  v_mrate BIGINT;
  v_om BIGINT[] := cc_zero_arr(12);
  v_open BOOLEAN;
  v_filled BOOLEAN;
  i INT;
BEGIN
  IF p_req.request_id IS NULL THEN RETURN; END IF;
  v_open := (p_req.status = 'open');
  v_filled := (p_req.status = 'filled');
  IF v_open THEN
    v_mrate := p_req.target_salary / 12;
    FOR i IN 0..11 LOOP
      IF i >= p_req.start_month THEN
        v_om[i + 1] := v_mrate;
      END IF;
    END LOOP;
  END IF;

  PERFORM cc_apply_rollup_delta(
    p_tenant, p_req.unit_id, p_sign,
    cc_zero_arr(12), v_om, cc_zero_arr(4), cc_zero_arr(4), cc_zero_arr(16),
    0,
    CASE WHEN v_open THEN 1 ELSE 0 END,
    1,
    CASE WHEN v_filled THEN 1 ELSE 0 END,
    0, 0, 0, 0
  );
END;
$$;

CREATE OR REPLACE FUNCTION cc_update_manager(p_tenant TEXT, p_mgr TEXT, p_delta BIGINT) RETURNS VOID
LANGUAGE plpgsql AS $$
DECLARE
  v_cnt BIGINT;
  v_emp employees%ROWTYPE;
  v_is_mgr BOOLEAN := false;
  v_unit TEXT := NULL;
  v_status TEXT := NULL;
  v_sev TEXT;
BEGIN
  IF p_mgr IS NULL THEN RETURN; END IF;
  IF p_delta <> 0 THEN
    INSERT INTO manager_counts (tenant_id, manager_id, direct_reports)
    VALUES (p_tenant, p_mgr, p_delta)
    ON CONFLICT (tenant_id, manager_id) DO UPDATE
      SET direct_reports = manager_counts.direct_reports + excluded.direct_reports
    RETURNING direct_reports INTO v_cnt;
    IF v_cnt = 0 THEN
      DELETE FROM manager_counts WHERE tenant_id = p_tenant AND manager_id = p_mgr;
    END IF;
  ELSE
    SELECT coalesce(direct_reports, 0) INTO v_cnt
    FROM manager_counts WHERE tenant_id = p_tenant AND manager_id = p_mgr;
    v_cnt := coalesce(v_cnt, 0);
  END IF;

  SELECT * INTO v_emp FROM employees WHERE tenant_id = p_tenant AND employee_id = p_mgr;
  IF FOUND AND v_emp.status = 'active' AND v_emp.is_manager THEN
    v_is_mgr := true;
    v_unit := v_emp.unit_id;
  ELSIF FOUND THEN
    v_unit := v_emp.unit_id;
  END IF;

  IF v_cnt > 0 OR v_is_mgr THEN
    v_status := CASE
      WHEN v_cnt <= 0 THEN CASE WHEN v_is_mgr THEN 'empty_manager' ELSE 'ic' END
      WHEN v_cnt > 8 THEN 'over'
      WHEN v_cnt < 3 THEN 'under'
      ELSE 'ok'
    END;
    INSERT INTO manager_spans (tenant_id, manager_id, unit_id, direct_reports, status)
    VALUES (p_tenant, p_mgr, v_unit, v_cnt, v_status)
    ON CONFLICT (tenant_id, manager_id) DO UPDATE SET
      unit_id = excluded.unit_id,
      direct_reports = excluded.direct_reports,
      status = excluded.status;

    IF v_status IN ('over', 'under', 'empty_manager') THEN
      v_sev := CASE v_status WHEN 'over' THEN 'high' WHEN 'under' THEN 'low' ELSE 'medium' END;
      INSERT INTO restructure_alerts (tenant_id, manager_id, unit_id, direct_reports, status, severity)
      VALUES (p_tenant, p_mgr, v_unit, v_cnt, v_status, v_sev)
      ON CONFLICT (tenant_id, manager_id) DO UPDATE SET
        unit_id = excluded.unit_id,
        direct_reports = excluded.direct_reports,
        status = excluded.status,
        severity = excluded.severity;
    ELSE
      DELETE FROM restructure_alerts WHERE tenant_id = p_tenant AND manager_id = p_mgr;
    END IF;
  ELSE
    DELETE FROM manager_spans WHERE tenant_id = p_tenant AND manager_id = p_mgr;
    DELETE FROM restructure_alerts WHERE tenant_id = p_tenant AND manager_id = p_mgr;
  END IF;
END;
$$;

CREATE OR REPLACE FUNCTION cc_recompute_unit(p_tenant TEXT, p_unit TEXT) RETURNS VOID
LANGUAGE plpgsql AS $$
DECLARE
  v_r subtree_rollups%ROWTYPE;
  v_b budgets%ROWTYPE;
  v_s scenarios%ROWTYPE;
  v_annual BIGINT := 0;
  v_monthly BIGINT := 0;
  v_base_m BIGINT[];
  v_base_12m BIGINT := 0;
  v_base_cross INT := NULL;
  v_overrun INT := 0;
  v_util_bps BIGINT;
  v_over_budget BOOLEAN;
  v_scens JSONB := '{}'::jsonb;
  v_costs BIGINT[];
  v_cum BIGINT;
  v_cross INT;
  v_m INT;
  v_base BIGINT;
  v_open BIGINT;
  v_merit BIGINT;
  v_eff_base BIGINT;
  v_eff_open BIGINT;
  v_sub BIGINT;
  v_loaded BIGINT;
  v_var BIGINT;
  v_var_bps BIGINT;
  v_attr_bps BIGINT;
  v_fill_bps BIGINT;
  v_mean BIGINT;
BEGIN
  SELECT * INTO v_r FROM subtree_rollups WHERE tenant_id = p_tenant AND unit_id = p_unit;
  IF NOT FOUND THEN
    v_r.payroll_m := cc_zero_arr(12);
    v_r.open_m := cc_zero_arr(12);
    v_r.hires_q := cc_zero_arr(4);
    v_r.exits_q := cc_zero_arr(4);
    v_r.comp_bins := cc_zero_arr(16);
    v_r.headcount := 0; v_r.openings := 0; v_r.opened_req := 0; v_r.filled_req := 0;
    v_r.sum_salary := 0; v_r.start_hc := 0; v_r.hires_12m := 0; v_r.exits_12m := 0;
  END IF;

  SELECT * INTO v_b FROM budgets WHERE tenant_id = p_tenant AND unit_id = p_unit;
  IF FOUND THEN
    v_annual := v_b.annual_budget;
    v_monthly := v_b.monthly_budget;
  END IF;

  -- Compute base scenario first
  SELECT * INTO v_s FROM scenarios WHERE tenant_id = p_tenant AND scenario_id = 'base';
  v_base_m := cc_zero_arr(12);
  v_cum := 0;
  FOR v_m IN 0..11 LOOP
    v_base := v_r.payroll_m[v_m + 1];
    v_open := v_r.open_m[v_m + 1];
    v_merit := CASE WHEN v_m >= v_s.merit_month THEN (v_base * v_s.merit_bps) / 10000 ELSE 0 END;
    v_eff_base := v_base + v_merit;
    v_eff_open := (v_open * v_s.hiring_mult_bps) / 10000;
    v_sub := v_eff_base + v_eff_open;
    v_loaded := v_sub + (v_sub * v_s.benefits_bps) / 10000;
    v_base_m[v_m + 1] := v_loaded;
    v_cum := v_cum + v_loaded;
    IF v_base_cross IS NULL AND v_cum > v_annual THEN v_base_cross := v_m; END IF;
    IF v_loaded > v_monthly THEN v_overrun := v_overrun + 1; END IF;
  END LOOP;
  v_base_12m := v_cum;
  v_util_bps := (v_base_12m * 10000) / greatest(1::bigint, v_annual);
  v_over_budget := (v_base_cross IS NOT NULL) OR (v_base_12m > v_annual);

  -- Compute all 3 scenarios
  FOR v_s IN SELECT * FROM scenarios WHERE tenant_id = p_tenant AND scenario_id IN ('base', 'growth', 'freeze') ORDER BY scenario_id LOOP
    v_costs := cc_zero_arr(12);
    v_cum := 0;
    v_cross := NULL;
    FOR v_m IN 0..11 LOOP
      v_base := v_r.payroll_m[v_m + 1];
      v_open := v_r.open_m[v_m + 1];
      v_merit := CASE WHEN v_m >= v_s.merit_month THEN (v_base * v_s.merit_bps) / 10000 ELSE 0 END;
      v_eff_base := v_base + v_merit;
      v_eff_open := (v_open * v_s.hiring_mult_bps) / 10000;
      v_sub := v_eff_base + v_eff_open;
      v_loaded := v_sub + (v_sub * v_s.benefits_bps) / 10000;
      v_costs[v_m + 1] := v_loaded;
      v_cum := v_cum + v_loaded;
      IF v_cross IS NULL AND v_cum > v_annual THEN v_cross := v_m; END IF;
    END LOOP;
    v_var := v_cum - v_base_12m;
    v_var_bps := (v_var * 10000) / greatest(1::bigint, v_base_12m);
    v_scens := jsonb_set(v_scens, ARRAY[v_s.scenario_id], jsonb_build_object(
      'costs_m', to_jsonb(v_costs),
      'total_12m', v_cum,
      'crossing_m', v_cross,
      'over_budget', (v_cross IS NOT NULL) OR (v_cum > v_annual),
      'variance_usd', v_var,
      'variance_bps', v_var_bps
    ));
  END LOOP;

  v_attr_bps := (v_r.exits_12m * 10000) / greatest(1::bigint, v_r.start_hc);
  v_fill_bps := (v_r.filled_req * 10000) / greatest(1::bigint, v_r.opened_req);
  v_mean := CASE WHEN v_r.headcount > 0 THEN v_r.sum_salary / v_r.headcount ELSE 0 END;

  INSERT INTO unit_intelligence (
    tenant_id, unit_id, headcount, openings, annual_budget, monthly_budget,
    base_costs_m, base_12m_cost, crossing_m, overrun_months, utilization_bps, over_budget,
    hires_q, exits_q, hires_12m, exits_12m, net_delta_12m, attrition_bps,
    opened_req, filled_req, fill_rate_bps,
    sum_salary, mean_salary, min_band, p50_band, p90_band, max_band, comp_bins, scenarios_json
  ) VALUES (
    p_tenant, p_unit, v_r.headcount, v_r.openings, v_annual, v_monthly,
    v_base_m, v_base_12m, v_base_cross, v_overrun, v_util_bps, v_over_budget,
    v_r.hires_q, v_r.exits_q, v_r.hires_12m, v_r.exits_12m, v_r.hires_12m - v_r.exits_12m, v_attr_bps,
    v_r.opened_req, v_r.filled_req, v_fill_bps,
    v_r.sum_salary, v_mean,
    cc_min_band(v_r.comp_bins, v_r.headcount),
    cc_pct_floor(v_r.comp_bins, v_r.headcount, 50, 100),
    cc_pct_floor(v_r.comp_bins, v_r.headcount, 90, 100),
    cc_max_band(v_r.comp_bins, v_r.headcount),
    v_r.comp_bins, v_scens
  )
  ON CONFLICT (tenant_id, unit_id) DO UPDATE SET
    headcount = excluded.headcount, openings = excluded.openings,
    annual_budget = excluded.annual_budget, monthly_budget = excluded.monthly_budget,
    base_costs_m = excluded.base_costs_m, base_12m_cost = excluded.base_12m_cost,
    crossing_m = excluded.crossing_m, overrun_months = excluded.overrun_months,
    utilization_bps = excluded.utilization_bps, over_budget = excluded.over_budget,
    hires_q = excluded.hires_q, exits_q = excluded.exits_q,
    hires_12m = excluded.hires_12m, exits_12m = excluded.exits_12m,
    net_delta_12m = excluded.net_delta_12m, attrition_bps = excluded.attrition_bps,
    opened_req = excluded.opened_req, filled_req = excluded.filled_req, fill_rate_bps = excluded.fill_rate_bps,
    sum_salary = excluded.sum_salary, mean_salary = excluded.mean_salary,
    min_band = excluded.min_band, p50_band = excluded.p50_band,
    p90_band = excluded.p90_band, max_band = excluded.max_band,
    comp_bins = excluded.comp_bins, scenarios_json = excluded.scenarios_json;

  IF v_over_budget THEN
    INSERT INTO budget_alerts (
      tenant_id, unit_id, severity, crossing_m, overrun_months, base_12m_cost, annual_budget, utilization_bps
    ) VALUES (
      p_tenant, p_unit,
      CASE WHEN v_util_bps >= 11500 THEN 'critical' ELSE 'warning' END,
      v_base_cross, v_overrun, v_base_12m, v_annual, v_util_bps
    )
    ON CONFLICT (tenant_id, unit_id) DO UPDATE SET
      severity = excluded.severity, crossing_m = excluded.crossing_m,
      overrun_months = excluded.overrun_months, base_12m_cost = excluded.base_12m_cost,
      annual_budget = excluded.annual_budget, utilization_bps = excluded.utilization_bps;
  ELSE
    DELETE FROM budget_alerts WHERE tenant_id = p_tenant AND unit_id = p_unit;
  END IF;
END;
$$;

CREATE OR REPLACE FUNCTION cc_refresh_tenant_summary(p_tenant TEXT) RETURNS VOID
LANGUAGE plpgsql AS $$
DECLARE
  v_root unit_intelligence%ROWTYPE;
  v_ba_cnt INT;
  v_ra_cnt INT;
  v_sv JSONB;
  v_nc JSONB;
BEGIN
  SELECT * INTO v_root FROM unit_intelligence WHERE tenant_id = p_tenant AND unit_id = 'u-root';
  SELECT count(*)::int INTO v_ba_cnt FROM budget_alerts WHERE tenant_id = p_tenant;
  SELECT count(*)::int INTO v_ra_cnt FROM restructure_alerts WHERE tenant_id = p_tenant;

  IF FOUND THEN
    v_sv := jsonb_build_object(
      'base',   coalesce((v_root.scenarios_json->'base'->>'variance_usd')::bigint, 0),
      'growth', coalesce((v_root.scenarios_json->'growth'->>'variance_usd')::bigint, 0),
      'freeze', coalesce((v_root.scenarios_json->'freeze'->>'variance_usd')::bigint, 0)
    );
    SELECT jsonb_build_object(
      'base',   count(*) FILTER (WHERE NOT over_budget AND (scenarios_json->'base'->>'over_budget')::boolean)::int,
      'growth', count(*) FILTER (WHERE NOT over_budget AND (scenarios_json->'growth'->>'over_budget')::boolean)::int,
      'freeze', count(*) FILTER (WHERE NOT over_budget AND (scenarios_json->'freeze'->>'over_budget')::boolean)::int
    ) INTO v_nc
    FROM unit_intelligence WHERE tenant_id = p_tenant;

    INSERT INTO tenant_summary (
      tenant_id, headcount, openings, base_12m_cost, annual_budget,
      hires_12m, exits_12m, over_budget_units, restructure_alerts,
      scenario_variance, newly_crossing
    ) VALUES (
      p_tenant, v_root.headcount, v_root.openings, v_root.base_12m_cost, v_root.annual_budget,
      v_root.hires_12m, v_root.exits_12m, v_ba_cnt, v_ra_cnt, v_sv, v_nc
    )
    ON CONFLICT (tenant_id) DO UPDATE SET
      headcount = excluded.headcount, openings = excluded.openings,
      base_12m_cost = excluded.base_12m_cost, annual_budget = excluded.annual_budget,
      hires_12m = excluded.hires_12m, exits_12m = excluded.exits_12m,
      over_budget_units = excluded.over_budget_units, restructure_alerts = excluded.restructure_alerts,
      scenario_variance = excluded.scenario_variance, newly_crossing = excluded.newly_crossing;
  ELSE
    INSERT INTO tenant_summary (
      tenant_id, over_budget_units, restructure_alerts, scenario_variance, newly_crossing
    ) VALUES (
      p_tenant, v_ba_cnt, v_ra_cnt,
      '{"base":0,"growth":0,"freeze":0}'::jsonb, '{"base":0,"growth":0,"freeze":0}'::jsonb
    )
    ON CONFLICT (tenant_id) DO UPDATE SET
      over_budget_units = excluded.over_budget_units,
      restructure_alerts = excluded.restructure_alerts;
  END IF;
END;
$$;

-- Apply one individual fact mutation inside the current transaction.
-- Locks the tenant row to serialize same-tenant updates (zero deadlocks, strict version order)
-- while allowing different tenants to proceed fully in parallel.
CREATE OR REPLACE FUNCTION cc_apply_event(p_ev JSONB) RETURNS BIGINT
LANGUAGE plpgsql AS $$
DECLARE
  v_tenant TEXT := p_ev->>'tenant';
  v_eid TEXT := p_ev->>'event_id';
  v_type TEXT := p_ev->>'type';
  v_inserted INT;
  v_ver BIGINT;
  v_old_emp employees%ROWTYPE;
  v_new_emp employees%ROWTYPE;
  v_old_req requests%ROWTYPE;
  v_new_req requests%ROWTYPE;
  v_affected_units TEXT[] := ARRAY[]::TEXT[];
  v_u TEXT;
  v_old_mgr TEXT;
  v_new_mgr TEXT;
BEGIN
  PERFORM cc_ensure_tenant(v_tenant);
  SELECT projected_version INTO v_ver FROM tenants WHERE tenant_id = v_tenant FOR UPDATE;

  INSERT INTO event_log (tenant_id, event_id, event_type)
  VALUES (v_tenant, v_eid, v_type)
  ON CONFLICT (tenant_id, event_id) DO NOTHING;
  GET DIAGNOSTICS v_inserted = ROW_COUNT;
  IF v_inserted = 0 THEN
    RETURN v_ver;
  END IF;

  CASE v_type
    WHEN 'hire' THEN
      SELECT * INTO v_old_emp FROM employees WHERE tenant_id = v_tenant AND employee_id = p_ev->>'employee_id';
      IF FOUND THEN
        PERFORM cc_apply_emp_delta(v_tenant, v_old_emp, -1);
        v_affected_units := v_affected_units || ARRAY(SELECT ancestor_id FROM unit_closure WHERE descendant_id = v_old_emp.unit_id);
        IF v_old_emp.status = 'active' AND v_old_emp.manager_id IS NOT NULL THEN
          PERFORM cc_update_manager(v_tenant, v_old_emp.manager_id, -1);
        END IF;
      END IF;
      INSERT INTO employees (
        tenant_id, employee_id, unit_id, manager_id, base_salary,
        start_month, exit_month, status, is_manager, hired_in_year
      ) VALUES (
        v_tenant, p_ev->>'employee_id', p_ev->>'unit_id', p_ev->>'manager_id', (p_ev->>'base_salary')::bigint,
        (p_ev->>'start_month')::int, NULL, 'active', coalesce((p_ev->>'is_manager')::boolean, false),
        coalesce((p_ev->>'hired_in_year')::boolean, false)
      )
      ON CONFLICT (tenant_id, employee_id) DO UPDATE SET
        unit_id = excluded.unit_id, manager_id = excluded.manager_id,
        base_salary = excluded.base_salary, start_month = excluded.start_month,
        exit_month = NULL, status = 'active', is_manager = excluded.is_manager,
        hired_in_year = excluded.hired_in_year
      RETURNING * INTO v_new_emp;
      PERFORM cc_apply_emp_delta(v_tenant, v_new_emp, 1);
      v_affected_units := v_affected_units || ARRAY(SELECT ancestor_id FROM unit_closure WHERE descendant_id = v_new_emp.unit_id);
      IF v_new_emp.manager_id IS NOT NULL THEN
        PERFORM cc_update_manager(v_tenant, v_new_emp.manager_id, 1);
      END IF;
      IF v_new_emp.is_manager THEN
        PERFORM cc_update_manager(v_tenant, v_new_emp.employee_id, 0);
      END IF;

    WHEN 'raise' THEN
      SELECT * INTO v_old_emp FROM employees WHERE tenant_id = v_tenant AND employee_id = p_ev->>'employee_id';
      IF FOUND AND v_old_emp.status = 'active' THEN
        PERFORM cc_apply_emp_delta(v_tenant, v_old_emp, -1);
        UPDATE employees SET base_salary = (p_ev->>'base_salary')::bigint
        WHERE tenant_id = v_tenant AND employee_id = v_old_emp.employee_id
        RETURNING * INTO v_new_emp;
        PERFORM cc_apply_emp_delta(v_tenant, v_new_emp, 1);
        v_affected_units := ARRAY(SELECT ancestor_id FROM unit_closure WHERE descendant_id = v_new_emp.unit_id);
      END IF;

    WHEN 'transfer' THEN
      SELECT * INTO v_old_emp FROM employees WHERE tenant_id = v_tenant AND employee_id = p_ev->>'employee_id';
      IF FOUND AND v_old_emp.status = 'active' THEN
        PERFORM cc_apply_emp_delta(v_tenant, v_old_emp, -1);
        v_new_mgr := CASE WHEN p_ev ? 'manager_id' THEN p_ev->>'manager_id' ELSE v_old_emp.manager_id END;
        v_old_mgr := v_old_emp.manager_id;
        UPDATE employees SET
          unit_id = coalesce(p_ev->>'unit_id', v_old_emp.unit_id),
          manager_id = v_new_mgr
        WHERE tenant_id = v_tenant AND employee_id = v_old_emp.employee_id
        RETURNING * INTO v_new_emp;
        PERFORM cc_apply_emp_delta(v_tenant, v_new_emp, 1);
        v_affected_units := ARRAY(
          SELECT DISTINCT ancestor_id FROM unit_closure
          WHERE descendant_id IN (v_old_emp.unit_id, v_new_emp.unit_id)
        );
        IF v_old_mgr IS DISTINCT FROM v_new_mgr THEN
          IF v_old_mgr IS NOT NULL THEN PERFORM cc_update_manager(v_tenant, v_old_mgr, -1); END IF;
          IF v_new_mgr IS NOT NULL THEN PERFORM cc_update_manager(v_tenant, v_new_mgr, 1); END IF;
        END IF;
        IF v_new_emp.is_manager AND v_old_emp.unit_id IS DISTINCT FROM v_new_emp.unit_id THEN
          PERFORM cc_update_manager(v_tenant, v_new_emp.employee_id, 0);
        END IF;
      END IF;

    WHEN 'terminate' THEN
      SELECT * INTO v_old_emp FROM employees WHERE tenant_id = v_tenant AND employee_id = p_ev->>'employee_id';
      IF FOUND AND v_old_emp.status = 'active' THEN
        PERFORM cc_apply_emp_delta(v_tenant, v_old_emp, -1);
        UPDATE employees SET
          status = 'terminated',
          exit_month = greatest(v_old_emp.start_month, (p_ev->>'exit_month')::int)
        WHERE tenant_id = v_tenant AND employee_id = v_old_emp.employee_id
        RETURNING * INTO v_new_emp;
        PERFORM cc_apply_emp_delta(v_tenant, v_new_emp, 1);
        v_affected_units := ARRAY(SELECT ancestor_id FROM unit_closure WHERE descendant_id = v_new_emp.unit_id);
        IF v_old_emp.manager_id IS NOT NULL THEN
          PERFORM cc_update_manager(v_tenant, v_old_emp.manager_id, -1);
        END IF;
        IF v_old_emp.is_manager THEN
          PERFORM cc_update_manager(v_tenant, v_old_emp.employee_id, 0);
        END IF;
      END IF;

    WHEN 'open-req' THEN
      SELECT * INTO v_old_req FROM requests WHERE tenant_id = v_tenant AND request_id = p_ev->>'request_id';
      IF FOUND THEN
        PERFORM cc_apply_req_delta(v_tenant, v_old_req, -1);
        v_affected_units := v_affected_units || ARRAY(SELECT ancestor_id FROM unit_closure WHERE descendant_id = v_old_req.unit_id);
      END IF;
      INSERT INTO requests (
        tenant_id, request_id, unit_id, manager_id, target_salary, start_month, status
      ) VALUES (
        v_tenant, p_ev->>'request_id', p_ev->>'unit_id', p_ev->>'manager_id',
        (p_ev->>'target_salary')::bigint, (p_ev->>'start_month')::int, 'open'
      )
      ON CONFLICT (tenant_id, request_id) DO UPDATE SET
        unit_id = excluded.unit_id, manager_id = excluded.manager_id,
        target_salary = excluded.target_salary, start_month = excluded.start_month, status = 'open'
      RETURNING * INTO v_new_req;
      PERFORM cc_apply_req_delta(v_tenant, v_new_req, 1);
      v_affected_units := v_affected_units || ARRAY(SELECT ancestor_id FROM unit_closure WHERE descendant_id = v_new_req.unit_id);

    WHEN 'fill-req' THEN
      SELECT * INTO v_old_req FROM requests WHERE tenant_id = v_tenant AND request_id = p_ev->>'request_id';
      IF FOUND AND v_old_req.status = 'open' THEN
        PERFORM cc_apply_req_delta(v_tenant, v_old_req, -1);
        UPDATE requests SET status = 'filled'
        WHERE tenant_id = v_tenant AND request_id = v_old_req.request_id
        RETURNING * INTO v_new_req;
        PERFORM cc_apply_req_delta(v_tenant, v_new_req, 1);
        v_affected_units := ARRAY(SELECT ancestor_id FROM unit_closure WHERE descendant_id = v_old_req.unit_id);

        SELECT * INTO v_old_emp FROM employees WHERE tenant_id = v_tenant AND employee_id = p_ev->>'employee_id';
        IF FOUND THEN
          PERFORM cc_apply_emp_delta(v_tenant, v_old_emp, -1);
          v_affected_units := v_affected_units || ARRAY(SELECT ancestor_id FROM unit_closure WHERE descendant_id = v_old_emp.unit_id);
          IF v_old_emp.status = 'active' AND v_old_emp.manager_id IS NOT NULL THEN
            PERFORM cc_update_manager(v_tenant, v_old_emp.manager_id, -1);
          END IF;
        END IF;

        INSERT INTO employees (
          tenant_id, employee_id, unit_id, manager_id, base_salary,
          start_month, exit_month, status, is_manager, hired_in_year
        ) VALUES (
          v_tenant, p_ev->>'employee_id', v_old_req.unit_id,
          coalesce(p_ev->>'manager_id', v_old_req.manager_id),
          coalesce((p_ev->>'base_salary')::bigint, v_old_req.target_salary),
          coalesce((p_ev->>'start_month')::int, v_old_req.start_month),
          NULL, 'active', coalesce((p_ev->>'is_manager')::boolean, false), true
        )
        ON CONFLICT (tenant_id, employee_id) DO UPDATE SET
          unit_id = excluded.unit_id, manager_id = excluded.manager_id,
          base_salary = excluded.base_salary, start_month = excluded.start_month,
          exit_month = NULL, status = 'active', is_manager = excluded.is_manager,
          hired_in_year = true
        RETURNING * INTO v_new_emp;
        PERFORM cc_apply_emp_delta(v_tenant, v_new_emp, 1);
        v_affected_units := v_affected_units || ARRAY(SELECT ancestor_id FROM unit_closure WHERE descendant_id = v_new_emp.unit_id);
        IF v_new_emp.manager_id IS NOT NULL THEN
          PERFORM cc_update_manager(v_tenant, v_new_emp.manager_id, 1);
        END IF;
        IF v_new_emp.is_manager THEN
          PERFORM cc_update_manager(v_tenant, v_new_emp.employee_id, 0);
        END IF;
      END IF;

    WHEN 'cancel-req' THEN
      SELECT * INTO v_old_req FROM requests WHERE tenant_id = v_tenant AND request_id = p_ev->>'request_id';
      IF FOUND AND v_old_req.status = 'open' THEN
        PERFORM cc_apply_req_delta(v_tenant, v_old_req, -1);
        UPDATE requests SET status = 'cancelled'
        WHERE tenant_id = v_tenant AND request_id = v_old_req.request_id
        RETURNING * INTO v_new_req;
        PERFORM cc_apply_req_delta(v_tenant, v_new_req, 1);
        v_affected_units := ARRAY(SELECT ancestor_id FROM unit_closure WHERE descendant_id = v_old_req.unit_id);
      END IF;

    WHEN 'set-budget' THEN
      INSERT INTO budgets (tenant_id, unit_id, annual_budget, monthly_budget)
      VALUES (v_tenant, p_ev->>'unit_id', (p_ev->>'annual_budget')::bigint, (p_ev->>'monthly_budget')::bigint)
      ON CONFLICT (tenant_id, unit_id) DO UPDATE SET
        annual_budget = excluded.annual_budget,
        monthly_budget = excluded.monthly_budget;
      v_affected_units := ARRAY[p_ev->>'unit_id'];

    WHEN 'set-scenario' THEN
      INSERT INTO scenarios (tenant_id, scenario_id, merit_bps, merit_month, benefits_bps, hiring_mult_bps)
      VALUES (
        v_tenant, p_ev->>'scenario_id',
        (p_ev->>'merit_bps')::bigint, (p_ev->>'merit_month')::int,
        (p_ev->>'benefits_bps')::bigint, (p_ev->>'hiring_mult_bps')::bigint
      )
      ON CONFLICT (tenant_id, scenario_id) DO UPDATE SET
        merit_bps = excluded.merit_bps, merit_month = excluded.merit_month,
        benefits_bps = excluded.benefits_bps, hiring_mult_bps = excluded.hiring_mult_bps;
      v_affected_units := ARRAY(SELECT unit_id FROM units);
  END CASE;

  FOR v_u IN SELECT DISTINCT u FROM unnest(v_affected_units) AS u ORDER BY u LOOP
    PERFORM cc_recompute_unit(v_tenant, v_u);
  END LOOP;

  PERFORM cc_refresh_tenant_summary(v_tenant);

  UPDATE tenants SET projected_version = projected_version + 1
  WHERE tenant_id = v_tenant
  RETURNING projected_version INTO v_ver;

  RETURN v_ver;
END;
$$;

-- Enqueue for pg-async: commits durable event into outbox without locking projections.
CREATE OR REPLACE FUNCTION cc_enqueue_event(p_ev JSONB) RETURNS BIGINT
LANGUAGE plpgsql AS $$
DECLARE
  v_seq BIGINT;
BEGIN
  INSERT INTO outbox (tenant_id, event_id, payload)
  VALUES (p_ev->>'tenant', p_ev->>'event_id', p_ev)
  ON CONFLICT (tenant_id, event_id) DO NOTHING
  RETURNING seq INTO v_seq;
  RETURN coalesce(v_seq, 0);
END;
$$;

-- Drain up to p_limit outbox rows in FIFO seq order.
CREATE OR REPLACE FUNCTION cc_drain_outbox(p_limit INT) RETURNS INT
LANGUAGE plpgsql AS $$
DECLARE
  v_row RECORD;
  v_cnt INT := 0;
BEGIN
  FOR v_row IN
    SELECT seq, payload FROM outbox ORDER BY seq LIMIT p_limit FOR UPDATE SKIP LOCKED
  LOOP
    PERFORM cc_apply_event(v_row.payload);
    DELETE FROM outbox WHERE seq = v_row.seq;
    v_cnt := v_cnt + 1;
  END LOOP;
  RETURN v_cnt;
END;
$$;

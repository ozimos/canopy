-- Reactive Financial Planning schema (MIT, synthetic data only).
-- Designed for PostgreSQL 16 logical replication with ElectricSQL.
-- Security invariant: salary/budget columns live strictly in compensation tables
-- or are column/row filtered by the authenticated ElectricSQL Shape Proxy.

create table org_units (
  unit_id text primary key,
  name text not null,
  default_currency text not null default 'USD'
);

create table fx_rates (
  currency text primary key,
  rate_micro bigint not null check (rate_micro > 0),
  updated_at bigint not null default 0
);

-- Public roster table: NO compensation fields ever stored here.
create table employees (
  employee_id text primary key,
  first_name text not null,
  last_name text not null,
  manager_id text,
  unit_id text not null references org_units(unit_id),
  job_title text not null,
  job_track text not null check (job_track in ('IC', 'M')),
  job_level bigint not null check (job_level between 1 and 8),
  status text not null default 'active',
  updated_at bigint not null default 0
);
create index idx_employees_unit on employees(unit_id, job_track, job_level);
create index idx_employees_manager on employees(manager_id);

-- Sensitive employee compensation table: strictly gated by 'pay' grants.
create table employee_comp (
  employee_id text primary key references employees(employee_id) on delete cascade,
  unit_id text not null references org_units(unit_id),
  job_track text not null check (job_track in ('IC', 'M')),
  job_level bigint not null check (job_level between 1 and 8),
  base_salary bigint not null check (base_salary >= 0),
  currency text not null references fx_rates(currency),
  usd_salary bigint not null check (usd_salary >= 0),
  status text not null default 'active',
  updated_at bigint not null default 0
);
create index idx_emp_comp_acl on employee_comp(unit_id, job_track, job_level);

-- Vacancy / hiring-plan table: NO compensation fields stored here.
-- Gated by 'open' grants.
create table vacancies (
  request_id text primary key,
  title text not null,
  status text not null default 'approved',
  reporting_manager text not null,
  unit_id text not null references org_units(unit_id),
  job_track text not null check (job_track in ('IC', 'M')),
  job_level bigint not null check (job_level between 1 and 8),
  hire_quarter text not null default 'Q1' check (hire_quarter in ('Q1', 'Q2', 'Q3', 'Q4')),
  created_at bigint not null default 0,
  updated_at bigint not null default 0
);
create index idx_vacancies_acl on vacancies(unit_id, job_track, job_level);

-- Sensitive vacancy compensation table: strictly gated by BOTH 'open' AND 'pay' grants.
create table vacancy_comp (
  request_id text primary key references vacancies(request_id) on delete cascade,
  unit_id text not null references org_units(unit_id),
  job_track text not null check (job_track in ('IC', 'M')),
  job_level bigint not null check (job_level between 1 and 8),
  hire_quarter text not null default 'Q1' check (hire_quarter in ('Q1', 'Q2', 'Q3', 'Q4')),
  base_salary bigint not null check (base_salary >= 0),
  currency text not null references fx_rates(currency),
  usd_salary bigint not null check (usd_salary >= 0),
  status text not null default 'approved',
  updated_at bigint not null default 0
);
create index idx_vac_comp_acl on vacancy_comp(unit_id, job_track, job_level);

-- Department annual/quarterly budgets (financial target data).
create table dept_budgets (
  unit_id text not null references org_units(unit_id),
  quarter text not null check (quarter in ('Q1', 'Q2', 'Q3', 'Q4')),
  currency text not null references fx_rates(currency),
  budget_local bigint not null check (budget_local >= 0),
  budget_usd bigint not null check (budget_usd >= 0),
  updated_at bigint not null default 0,
  primary key (unit_id, quarter)
);

-- Synchronous transactional projection table for Architectures B and D.
-- Each bucket is keyed by (unit_id, job_track, job_level, currency, quarter).
-- quarter = 'BASE' for employees, 'Q1'..'Q4' for vacancies.
-- The ElectricSQL Shape Proxy splits column visibility: headcount columns
-- never expose payroll_local/payroll_usd/vac_budget_* without a matching 'pay' grant.
create table planning_buckets (
  bucket_key text primary key,
  unit_id text not null references org_units(unit_id),
  job_track text not null check (job_track in ('IC', 'M')),
  job_level bigint not null check (job_level between 1 and 8),
  currency text not null references fx_rates(currency),
  quarter text not null check (quarter in ('BASE', 'Q1', 'Q2', 'Q3', 'Q4')),
  emp_count bigint not null default 0,
  vac_count bigint not null default 0,
  payroll_local bigint not null default 0,
  payroll_usd bigint not null default 0,
  vac_budget_local bigint not null default 0,
  vac_budget_usd bigint not null default 0
);
create index idx_buckets_acl on planning_buckets(unit_id, job_track, job_level);

-- Baseline version & global policy epoch heartbeat synced via ElectricSQL.
create table model_state (
  id integer primary key check (id = 1),
  version bigint not null default 1,
  policy_epoch bigint not null default 1,
  last_actor text not null default 'seed',
  last_op text not null default 'init',
  updated_at bigint not null default 0
);

-- Dynamic per-user authorization state (DB source of truth).
create table user_profiles (
  user_id text primary key,
  display_name text not null,
  policy_epoch bigint not null default 1,
  grants_json text not null,
  updated_at bigint not null default 0
);

-- Sandbox scenarios (committed baseline deltas submitted for approval or saved drafts).
create table scenarios (
  scenario_id text primary key,
  owner_id text not null references user_profiles(user_id),
  title text not null,
  base_version bigint not null,
  status text not null check (status in ('draft', 'approved', 'rejected')),
  deltas_json text not null,
  result_json text,
  created_at bigint not null default 0,
  updated_at bigint not null default 0
);

-- Audit log of committed edits (useful for reconciliation & determinism verification).
create table edit_log (
  version bigint primary key,
  actor_id text not null,
  op_kind text not null,
  entity_id text not null,
  payload_json text not null,
  created_at bigint not null default 0
);

-- Exact integer round-half-up FX conversion matching Clojure, ClojureScript, and Python oracle.
create or replace function to_usd(amount bigint, rate_micro bigint)
returns bigint language sql immutable strict as $$
  select case
    when (amount::numeric * rate_micro::numeric) >= 0
      then div(amount::numeric * rate_micro::numeric + 500000, 1000000)::bigint
    else -(div((-amount::numeric * rate_micro::numeric) + 500000, 1000000)::bigint)
  end;
$$;

-- Normalized read view for Architecture A on-demand queries.
create view planning_facts_v as
  select e.employee_id as entity_id,
         'employee' as kind,
         e.unit_id,
         e.job_track,
         e.job_level,
         c.currency,
         'BASE'::text as quarter,
         1::bigint as emp_count,
         0::bigint as vac_count,
         c.base_salary as payroll_local,
         c.usd_salary as payroll_usd,
         0::bigint as vac_budget_local,
         0::bigint as vac_budget_usd
    from employees e
    join employee_comp c on c.employee_id = e.employee_id
   where e.status = 'active'
  union all
  select v.request_id as entity_id,
         'vacancy' as kind,
         v.unit_id,
         v.job_track,
         v.job_level,
         vc.currency,
         v.hire_quarter as quarter,
         0::bigint as emp_count,
         1::bigint as vac_count,
         0::bigint as payroll_local,
         0::bigint as payroll_usd,
         vc.base_salary as vac_budget_local,
         vc.usd_salary as vac_budget_usd
    from vacancies v
    join vacancy_comp vc on vc.request_id = v.request_id
   where v.status in ('approved', 'planned');

-- Logical replication identity for ElectricSQL DELETE/UPDATE payloads.
alter table org_units replica identity full;
alter table fx_rates replica identity full;
alter table employees replica identity full;
alter table employee_comp replica identity full;
alter table vacancies replica identity full;
alter table vacancy_comp replica identity full;
alter table dept_budgets replica identity full;
alter table planning_buckets replica identity full;
alter table model_state replica identity full;
alter table user_profiles replica identity full;
alter table edit_log replica identity full;

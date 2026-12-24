#!/usr/bin/env python3
"""Independent Python oracle for the Canopy reactive financial planning model.

Implemented from scratch without importing any Clojure/ClojureScript code.
Reads JSON containing {fixture, edits, users} and outputs exact expected
authorized department/currency/quarter rollups after applying edits [0..k].
"""

import json
import sys


def to_usd(amount: int, rate_micro: int) -> int:
    prod = int(amount) * int(rate_micro)
    if prod < 0:
        return -((-prod + 500_000) // 1_000_000)
    return (prod + 500_000) // 1_000_000


def allowed(grants: list, action: str, team: str, track: str, grade: int) -> bool:
    for g in grants:
        if (
            g["action"] == action
            and g["team"] in ("*", team)
            and g["track"] in ("*", track)
            and 1 <= int(grade) <= int(g["maxLevel"])
        ):
            return True
    return False


def budget_unit_ids(grants: list, unit_names: dict) -> set:
    pay = [g for g in grants if g["action"] == "pay"]
    if any(g["team"] == "*" for g in pay):
        return set(unit_names.keys())
    allowed_teams = {g["team"] for g in pay}
    return {uid for uid, uname in unit_names.items() if uname in allowed_teams}


class OracleModel:
    def __init__(self, fixture: dict):
        self.units = {u["unit_id"]: u for u in fixture["units"]}
        self.unit_names = {u["unit_id"]: u["name"] for u in fixture["units"]}
        self.fx = {r["currency"]: int(r["rate_micro"]) for r in fixture["fx_rates"]}
        self.employees = {e["employee_id"]: dict(e) for e in fixture["people"]}
        self.vacancies = {v["request_id"]: dict(v) for v in fixture["vacancies"]}
        self.budgets = {(b["unit_id"], b["quarter"]): dict(b) for b in fixture["budgets"]}

    def apply_edit(self, edit: dict) -> None:
        op = edit["op"]
        if op == "salary_edit":
            e = self.employees[edit["entity_id"]]
            ccy = edit.get("new_currency") or e["currency"]
            new_sal = int(edit["new_salary"]) if "new_salary" in edit else int(e["base_salary"]) + int(edit.get("delta_salary", 0))
            e["currency"] = ccy
            e["base_salary"] = new_sal
            e["usd_salary"] = to_usd(new_sal, self.fx[ccy])
        elif op == "transfer":
            e = self.employees[edit["entity_id"]]
            e["unit_id"] = edit["new_unit_id"]
            if "new_track" in edit:
                e["job_track"] = edit["new_track"]
            if "new_level" in edit:
                e["job_level"] = int(edit["new_level"])
        elif op == "hiring_plan_add":
            rid = edit["entity_id"]
            ccy = edit["currency"]
            sal = int(edit["base_salary"])
            self.vacancies[rid] = {
                "request_id": rid,
                "title": edit.get("title", "Planned role"),
                "status": edit.get("status", "planned"),
                "reporting_manager": edit.get("reporting_manager", "emp-00000"),
                "unit_id": edit["unit_id"],
                "job_track": edit["job_track"],
                "job_level": int(edit["job_level"]),
                "hire_quarter": edit["hire_quarter"],
                "base_salary": sal,
                "currency": ccy,
                "usd_salary": to_usd(sal, self.fx[ccy]),
            }
        elif op == "hiring_plan_update":
            v = self.vacancies[edit["entity_id"]]
            if "new_unit_id" in edit and edit["new_unit_id"]:
                v["unit_id"] = edit["new_unit_id"]
            if "new_quarter" in edit and edit["new_quarter"]:
                v["hire_quarter"] = edit["new_quarter"]
            if "new_status" in edit and edit["new_status"]:
                v["status"] = edit["new_status"]
            ccy = edit.get("new_currency") or v["currency"]
            sal = int(edit["new_salary"]) if "new_salary" in edit else int(v["base_salary"])
            v["currency"] = ccy
            v["base_salary"] = sal
            v["usd_salary"] = to_usd(sal, self.fx[ccy])
        elif op == "budget_edit":
            b = self.budgets[(edit["unit_id"], edit["quarter"])]
            new_b = int(edit["new_budget"]) if "new_budget" in edit else int(b["budget_local"]) + int(edit.get("delta_budget", 0))
            b["budget_local"] = new_b
            b["budget_usd"] = to_usd(new_b, self.fx[b["currency"]])
        elif op == "fx_rate_edit":
            ccy = edit["currency"]
            rate = int(edit["rate_micro"])
            self.fx[ccy] = rate
            for e in self.employees.values():
                if e["currency"] == ccy:
                    e["usd_salary"] = to_usd(e["base_salary"], rate)
            for v in self.vacancies.values():
                if v["currency"] == ccy:
                    v["usd_salary"] = to_usd(v["base_salary"], rate)
            for b in self.budgets.values():
                if b["currency"] == ccy:
                    b["budget_usd"] = to_usd(b["budget_local"], rate)
        else:
            raise ValueError(f"Unknown op: {op}")

    def evaluate(self, grants: list) -> dict:
        depts = {
            uid: {
                "unit_id": uid,
                "name": self.unit_names[uid],
                "emp_count": 0,
                "vac_count": 0,
                "visible_payroll_usd": 0,
                "visible_vac_budget_usd": 0,
                "budget_usd": 0,
                "variance_usd": 0,
                "by_currency": {},
                "by_quarter": {
                    q: {"vac_count": 0, "vac_budget_usd": 0, "budget_usd": 0}
                    for q in ("Q1", "Q2", "Q3", "Q4")
                },
            }
            for uid in sorted(self.units.keys())
        }
        pay_units = budget_unit_ids(grants, self.unit_names)

        for e in self.employees.values():
            if e["status"] != "active":
                continue
            uid = e["unit_id"]
            d = depts[uid]
            d["emp_count"] += 1
            if allowed(grants, "pay", self.unit_names[uid], e["job_track"], e["job_level"]):
                d["visible_payroll_usd"] += int(e["usd_salary"])
                ccy = e["currency"]
                d["by_currency"][ccy] = d["by_currency"].get(ccy, 0) + int(e["base_salary"])

        for v in self.vacancies.values():
            if v["status"] not in ("approved", "planned"):
                continue
            uid = v["unit_id"]
            team = self.unit_names[uid]
            if not allowed(grants, "open", team, v["job_track"], v["job_level"]):
                continue
            d = depts[uid]
            q = v["hire_quarter"]
            d["vac_count"] += 1
            d["by_quarter"][q]["vac_count"] += 1
            if allowed(grants, "pay", team, v["job_track"], v["job_level"]):
                d["visible_vac_budget_usd"] += int(v["usd_salary"])
                d["by_quarter"][q]["vac_budget_usd"] += int(v["usd_salary"])
                ccy = v["currency"]
                d["by_currency"][ccy] = d["by_currency"].get(ccy, 0) + int(v["base_salary"])

        for (uid, q), b in self.budgets.items():
            if uid in pay_units:
                depts[uid]["budget_usd"] += int(b["budget_usd"])
                depts[uid]["by_quarter"][q]["budget_usd"] += int(b["budget_usd"])

        dept_list = []
        totals = {
            "emp_count": 0,
            "vac_count": 0,
            "visible_payroll_usd": 0,
            "visible_vac_budget_usd": 0,
            "visible_cost_usd": 0,
            "budget_usd": 0,
            "variance_usd": 0,
        }
        for uid in sorted(depts.keys()):
            d = depts[uid]
            d["visible_cost_usd"] = d["visible_payroll_usd"] + d["visible_vac_budget_usd"]
            d["variance_usd"] = d["budget_usd"] - d["visible_cost_usd"]
            d["by_currency"] = {k: d["by_currency"][k] for k in sorted(d["by_currency"].keys())}
            for k in totals:
                totals[k] += d[k]
            dept_list.append(d)
        return {"totals": totals, "departments": dept_list}


def main():
    payload = json.load(sys.stdin)
    model = OracleModel(payload["fixture"])
    users = payload["users"]
    if payload.get("series"):
        # Emit [state_after_0_edits, state_after_1_edit, ..., state_after_N_edits]
        series = [{uid: model.evaluate(grants) for uid, grants in users.items()}]
        for edit in payload.get("edits", []):
            model.apply_edit(edit)
            series.append({uid: model.evaluate(grants) for uid, grants in users.items()})
        json.dump(series, sys.stdout)
    else:
        for edit in payload.get("edits", []):
            model.apply_edit(edit)
        out = {uid: model.evaluate(grants) for uid, grants in users.items()}
        json.dump(out, sys.stdout)


if __name__ == "__main__":
    main()

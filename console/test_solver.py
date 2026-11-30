"""Local test of the CPLEX re-planning model (no Kafka/k8s needed)."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from pipeline_solver import solve  # noqa: E402

ref = json.load(open(os.path.join(os.path.dirname(__file__), "..", "data", "reference.json"), encoding="utf-8"))

emergency = {"id": "EM-9001", "title": "Fuite de gaz confirmee", "section_id": "S03",
             "skills": ["SOUDURE", "ATEX"], "crew": 2, "duration": 6}
r = solve(ref, emergency, time_limit_s=20)

print("SOLVER :", r["solver"])
print("KPIS   :", r["kpis"])
for x in sorted(r["schedule"], key=lambda z: (z["start"] is None, z["start"] or 0)):
    print("%-8s %-9s s=%-4s e=%-4s techs=%-10s base=%-8s chg=%s" % (
        x["id"], x["status"], x["start"], x["end"], x["tech_ids"], x["baseline_techs"], x["tech_changed"]))

# --- assertions ---
sc = {x["id"]: x for x in r["schedule"]}
em = sc["EM-9001"]
assert len(em["tech_ids"]) == 2, "crew of 2"
techs = {t["id"]: t for t in ref["technicians"]}
for t in em["tech_ids"]:
    assert {"SOUDURE", "ATEX"} <= set(techs[t]["skills"]), "skills"
assert em["start"] >= ref["plan"]["now_slot"]
# no overlap per technician
by_t = {}
for x in r["schedule"]:
    for t in x["tech_ids"]:
        by_t.setdefault(t, []).append((x["start"], x["end"], x["id"]))
for t, iv in by_t.items():
    iv.sort()
    for p, q in zip(iv, iv[1:]):
        assert p[1] <= q[0], "overlap %s %s %s" % (t, p, q)
# safety: nothing else in the leak section while the emergency is running
for x in r["schedule"]:
    if x["id"] != "EM-9001" and x["section_id"] == "S03" and x["status"] != "DEFERRED":
        assert x["start"] >= em["end"], "safety " + x["id"]
s = r["solver"]
assert s["variables"] < 1000 and s["constraints"] < 1000, "Community limit"
print("OK - base case passed")

# --- non-regression: explicit historical defaults give the same objective ---
r_def = solve(ref, emergency, time_limit_s=20, params={})
assert r_def["kpis"] == r["kpis"] or abs(
    r_def["solver"].get("objective", 0) - r["solver"].get("objective", 0)) < 1e-6, "regression"

# --- params: WARNING-style emergency, lower priority, wider margin, no isolation ---
warn = {"id": "EM-9002", "title": "Alerte WARNING", "section_id": "S03",
        "skills": ["MECA"], "crew": 1, "duration": 4}
p = {"emergency_priority": 3, "w_emergency_delay": 20, "due_margin_slots": 8,
     "isolate_section": False, "defer_max_priority": 0}
rp = solve(ref, warn, time_limit_s=20, params=p)
assert rp["params"]["emergency_priority"] == 3 and rp["params"]["isolate_section"] is False
scp = {x["id"]: x for x in rp["schedule"]}
assert len(scp["EM-9002"]["tech_ids"]) == 1 and scp["EM-9002"]["start"] >= ref["plan"]["now_slot"]
assert rp["solver"]["variables"] < 1000 and rp["solver"]["constraints"] < 1000, "Community limit"

# --- params: CRITICAL-style crew of 3 must remain feasible ---
crit = {"id": "EM-9003", "title": "CRITICAL", "section_id": "S03",
        "skills": ["SOUDURE", "ATEX"], "crew": 3, "duration": 8}
rc = solve(ref, crit, time_limit_s=20, params={"w_emergency_delay": 200})
assert len(rc["schedule"]) and len({t for x in rc["schedule"] if x["id"] == "EM-9003" for t in x["tech_ids"]}) == 3

# --- unknown param key is rejected ---
try:
    solve(ref, emergency, time_limit_s=5, params={"bogus": 1})
    raise SystemExit("unknown param accepted")
except ValueError:
    pass
print("OK - all assertions passed")

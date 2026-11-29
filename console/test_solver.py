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
print("OK - all assertions passed")

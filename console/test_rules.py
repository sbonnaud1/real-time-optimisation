"""Local test of the IF/THEN rules engine (no Kafka, k8s or CPLEX needed)."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
import rules  # noqa: E402

ref = json.load(open(os.path.join(os.path.dirname(__file__), "..", "data", "reference.json"), encoding="utf-8"))
R = rules.load_rules(ref["rules"])


def ev(sev, kind, metrics, base=None):
    ctx = {"kind": kind, "section_id": "S03", "severity": sev, **metrics}
    return rules.evaluate(R, sev, ctx, base or {"crew": 2, "duration": 6})


# 1. every severity exists and the reference rules load
assert set(R) == {"CRITICAL", "HIGH", "WARNING"}
assert all(R[s]["rules"] for s in R)

# 2. no metric (Flink CEP8 silent): rules on metrics are false, defaults of the severity apply
p, fired = ev("CRITICAL", "LEAK_CONFIRMED", {})
assert fired == [] and p["crew"] == 2 and p["duration"] == 6
assert {k: p[k] for k in rules.SOLVER_VARIABLES} == rules.DEFAULTS, "historical behaviour without rule"

# 3. CRITICAL: weights and resources follow the metrics
p, fired = ev("CRITICAL", "LEAK_CONFIRMED", {"min_pressure_bar": 50.0, "avg_imbalance_pct": 5.0, "max_vibration_mm_s": 3.5})
assert [f["id"] for f in fired] == ["R-C1", "R-C2", "R-C3"]
assert p["crew"] == 3 and p["w_emergency_delay"] == 200 and p["duration"] == 8
assert p["due_margin_slots"] == 1 and p["w_tech_change"] == 2

# 4. a rule of another criticity or kind never fires
p, fired = ev("CRITICAL", "OVERPRESSURE", {"max_pressure_bar": 90.0})
assert fired == []
p, fired = ev("HIGH", "LEAK_CONFIRMED", {"min_pressure_bar": 10.0})
assert fired == []

# 5. HIGH: severity defaults differ from CRITICAL, extra_skills accumulate
p, fired = ev("HIGH", "OVERPRESSURE", {"max_pressure_bar": 90.0, "avg_pressure_bar": 82.0})
assert [f["id"] for f in fired] == ["R-H1", "R-H2"]
assert p["extra_skills"] == ["ATEX"] and p["emergency_priority"] == 5 and p["defer_max_priority"] == 2
assert p["isolate_section"] is False and p["due_margin_slots"] == 4

# 6. WARNING: lower urgency by default, boosted by a metric
p0, f0 = ev("WARNING", "LEAK_SUSPECTED", {"min_pressure_bar": 60.0})
p1, f1 = ev("WARNING", "LEAK_SUSPECTED", {"min_pressure_bar": 50.0})
assert f0 == [] and [f["id"] for f in f1] == ["R-W1"]
assert p0["emergency_priority"] == 3 and p1["emergency_priority"] == 4
assert p0["w_emergency_delay"] < p1["w_emergency_delay"]

# 7. the three families of variables are all reachable
fam = {v[0] for v in rules.VARIABLES.values()}
assert fam == {"poids", "ressources", "politique"}

# 8. validation: bounds, types, unknown names, unknown operators, no code evaluation
for bad in ({"w_defer": 10000}, {"crew": 0}, {"crew": 1.5}, {"isolate_section": "yes"},
            {"extra_skills": ["HACK"]}, {"unknown": 1}, {"duration": True}):
    try:
        rules.load_rules({"CRITICAL": {"rules": [{"id": "X", "if": "true", "then": bad}]}})
        raise AssertionError("accepted %r" % bad)
    except ValueError:
        pass
for cond in ("kind ~ 'A'", "secret == 'x'", "min_pressure_bar < '55'", "kind + 1 > 2",
             "__import__('os')", "min_pressure_bar", "kind", "", "   ", "x" * 301,
             "min_pressure_bar <", ["kind", "==", "A"], None, 5):
    try:
        rules.load_rules({"HIGH": {"rules": [{"id": "X", "if": cond, "then": {"crew": 1}}]}})
        raise AssertionError("accepted %r" % (cond,))
    except ValueError:
        pass
try:
    rules.load_rules({"HIGH": {"rules": [{"id": "A", "then": {"crew": 1}}, {"id": "A", "then": {"crew": 2}}]}})
    raise AssertionError("duplicate id accepted")
except ValueError:
    pass
try:
    rules.clamp_params({"crew": 2})
    raise AssertionError("non solver variable accepted")
except ValueError:
    pass
assert rules.clamp_params({"w_defer": 10})["w_defer"] == 10.0
assert rules.clamp_params(None) == rules.DEFAULTS

# 9. R-H3 reads the vibration carried by the alert itself (alert_vibration_mm_s), not the rolling window
p, fired = ev("HIGH", "INTRUSION", {"alert_vibration_mm_s": 6.0})
assert [f["id"] for f in fired] == ["R-H3"] and p["isolate_section"] is True
p, fired = ev("HIGH", "INTRUSION", {"alert_vibration_mm_s": 4.0})
assert fired == []
p, fired = ev("HIGH", "INTRUSION", {"max_vibration_mm_s": 9.0})
assert fired == [], "window max must not trigger R-H3"

# 10. rule-engine expressions: or / in / not / parentheses, evaluated on the context
EXPR = {"HIGH": {"rules": [
    {"id": "E1", "if": "kind in ['OVERPRESSURE', 'INTRUSION'] and (avg_temp_c >= 30 or not (max_pressure_bar < 80))",
     "then": {"crew": 4}},
    {"id": "E2", "if": "severity == 'HIGH'", "then": {"duration": 3}},
]}}
RE = rules.load_rules(EXPR)
p, f = rules.evaluate(RE, "HIGH", {"kind": "INTRUSION", "section_id": "S01", "severity": "HIGH",
                                   "avg_temp_c": 31.0, "max_pressure_bar": 70.0}, {"crew": 1, "duration": 1})
assert [x["id"] for x in f] == ["E1", "E2"] and p["crew"] == 4 and p["duration"] == 3
assert f[0]["metrics"] == {"max_pressure_bar": 70.0, "avg_temp_c": 31.0} and isinstance(f[0]["if"], str)
# metric missing or None: the metric condition is false, the others still apply
p, f = rules.evaluate(RE, "HIGH", {"kind": "INTRUSION", "section_id": "S01", "severity": "HIGH",
                                   "avg_temp_c": None}, {"crew": 1, "duration": 1})
assert [x["id"] for x in f] == ["E2"] and p["crew"] == 1
# a rule without "if" always applies
assert [x["id"] for x in rules.evaluate(rules.load_rules({"HIGH": {"rules": [{"id": "A", "then": {"crew": 2}}]}}),
                                        "HIGH", {"kind": "X", "severity": "HIGH"})[1]] == ["A"]

print("OK - rules engine: all assertions passed")

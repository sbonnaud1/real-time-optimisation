"""Local integration test of the console rules + solver path (no Kafka / k8s needed)."""
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
import app  # noqa: E402

app._send = lambda *a, **k: None  # no Kafka in this test

SIDS = list(app.SECTIONS)
sid = "S03" if "S03" in app.SECTIONS else SIDS[0]
N = int(app.THRESHOLDS["rolling_n"])


def roll(**over):
    base = {"section_id": sid, "avg_pressure_bar": 70.0, "max_pressure_bar": 71.0, "min_pressure_bar": 69.0,
            "avg_vibration_mm_s": 2.0, "max_vibration_mm_s": 3.0, "avg_temp_c": 15.0,
            "avg_imbalance_pct": 0.5, "max_imbalance_pct": 1.0, "n": N}
    base.update(over)
    return base


def fresh(topic, **rolling):
    app._dedup.clear()
    app._rolling.clear()
    if rolling is not None:
        app.handle_rolling(roll(**rolling))
    return app.handle_alert(topic, {"section_id": sid, "vibration_mm_s": 6.0})


# 1. partial window ignored
app._rolling.clear()
app.handle_rolling(roll(n=N - 1))
assert app._rolling_metrics(sid) == {}, "partial window must be ignored"

# 2. every topic: alert carries metrics, solver feasible, params within bounds
for topic, (kind, severity, *_rest) in app.KINDS.items():
    a = fresh(topic, min_pressure_bar=55.0, avg_imbalance_pct=4.0, max_vibration_mm_s=6.0,
              max_pressure_bar=85.0)
    assert a is not None, topic
    assert a["metrics"]["min_pressure_bar"] == 55.0, topic
    v = app.view_360(a["id"])
    assert v["rules"]["metrics"] and "fired" in v["rules"], topic
    res, err = app.run_solver(a["id"])
    assert err is None and res is not None, (topic, severity, err)
    assert res["solver"]["variables"] < 1000 and res["solver"]["constraints"] < 1000
    ids = [r["id"] for r in a["rules"]]
    print("%-24s %-8s rules=%-22s crew=%s dur=%s prio=%s margin=%s iso=%s -> %s" % (
        topic, severity, ids, a["params"]["crew"], a["params"]["duration"], a["params"]["emergency_priority"],
        a["params"]["due_margin_slots"], a["params"]["isolate_section"], res["solver"]["status"]))

# 3. no rolling data: alerts still work with defaults
a = fresh(next(iter(app.KINDS)), )
app._rolling.clear()
app._dedup.clear()
a = app.handle_alert(next(iter(app.KINDS)), {"section_id": sid})
assert a["metrics"] == {} and isinstance(a["params"], dict)
res, err = app.run_solver(a["id"])
assert err is None, err
print("OK - integration test passed")

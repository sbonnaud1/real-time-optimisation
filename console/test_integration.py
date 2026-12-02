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
# (pipe_leak_suspected is limited to one open alert: close the previous one before each new one)
def close_open(topic):
    for x in app._alerts.values():
        if x["topic"] == topic:
            x["state"] = "CLOSED"


first = next(iter(app.KINDS))
close_open(first)
a = fresh(first, )
app._rolling.clear()
app._dedup.clear()
close_open(first)
a = app.handle_alert(first, {"section_id": sid})
assert a["metrics"] == {} and isinstance(a["params"], dict)
res, err = app.run_solver(a["id"])
assert err is None, err

# 4. test custom rule application on alert without solver
alert_pub, err = app.apply_custom_rule(
    a["id"],
    rule_id="REDUCE_COMPRESSION",
    rule_name="Réduction régime compresseur amont",
    params={"Pression cible": "62.0 bar", "Durée": "1 heure"},
    operator_id="OP1",
    comment="Consigne test hydraulique"
)
assert err is None, err
assert alert_pub["rule_applied"] is True
assert alert_pub["custom_rule"]["rule_id"] == "REDUCE_COMPRESSION"
assert alert_pub["custom_rule"]["params"]["Pression cible"] == "62.0 bar"

# 5. test via Flask test client
with app.app.test_client() as client:
    resp = client.post(f"/api/alerts/{a['id']}/apply_rule", json={
        "rule_id": "OPEN_RELIEF_VALVE",
        "rule_name": "Ouverture vanne de délestage",
        "params": {"Pression cible": "60.0 bar"},
        "comment": "Test via client API"
    })
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["ok"] is True
    assert data["alert"]["rule_applied"] is True
    assert data["alert"]["custom_rule"]["rule_id"] == "OPEN_RELIEF_VALVE"

# 6. one open alert max per type; a new one is accepted once the previous one is closed
for t in app.KINDS:
    opened = [x for x in app._alerts.values() if x["topic"] == t and x["state"] != "CLOSED"]
    assert len(opened) == 1, (t, len(opened))
    app._dedup.clear()
    assert app.handle_alert(t, {"section_id": sid}) is None, t
    opened[0]["state"] = "CLOSED"
    app._dedup.clear()
    assert app.handle_alert(t, {"section_id": sid}) is not None, t

print("OK - integration test passed")

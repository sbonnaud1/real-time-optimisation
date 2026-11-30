"""
test_cep.py - end-to-end CEP validation for the pipeline-rto demo.

Reads the last N messages from each CEP output topic and asserts that the
payload fields satisfy the semantic rules defined in 08-flink-sql-pipeline.yaml.

Run inside the cluster (ubi9 python-312-minimal image):
  pip install kafka-python==3.0.13 -q
  python test_cep.py

Exit code: 0 = all checks passed, 1 = one or more checks failed.
"""
import json
import os
import sys
import urllib.error
import urllib.request

from kafka import KafkaConsumer

BOOTSTRAP = "broker:29092"
TIMEOUT_MS = 6000    # per-topic consumer timeout (ms)
SAMPLE_SIZE = 3      # last N messages checked per topic
SECTIONS = {"S01", "S02", "S03", "S04", "S05", "S06"}
RESULTS = []


def consume_last(topic, n=SAMPLE_SIZE):
    """Return the last `n` messages from `topic`, or [] if the topic is empty."""
    try:
        c = KafkaConsumer(
            topic,
            bootstrap_servers=BOOTSTRAP,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            value_deserializer=lambda m: json.loads(m.decode("utf-8", errors="replace")),
            consumer_timeout_ms=TIMEOUT_MS,
        )
        msgs = list(c)
        c.close()
        return [m.value for m in msgs[-n:]] if msgs else []
    except Exception:
        print("  [ERROR] Cannot reach Kafka at %s" % BOOTSTRAP, flush=True)
        return []


def check(name, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    RESULTS.append((status, name, detail))
    print("  %-4s  %s  %s" % (status, name, detail), flush=True)


def num(j, key):
    v = j.get(key)
    return v if isinstance(v, (int, float)) else float("nan")


def section(title, topic):
    print("\n=== %s  %s ===" % (title, topic))
    msgs = consume_last(topic)
    check("%s.has_messages" % topic, len(msgs) > 0, "%d msgs" % len(msgs))
    for j in msgs:
        check("%s.known_section" % topic, j.get("section_id") in SECTIONS, "section=%r" % j.get("section_id"))
        check("%s.has_detection_ts" % topic, bool(j.get("detection_ts")), "detection_ts present")
    return msgs


for j in section("CEP1", "pipe_leak_suspected"):
    check("cep1.pressure_drop>=3", num(j, "drop_bar") >= 3.0, "drop=%s" % j.get("drop_bar"))
    check("cep1.end<start", num(j, "end_pressure") < num(j, "start_pressure"),
          "%s -> %s" % (j.get("start_pressure"), j.get("end_pressure")))
    check("cep1.operating_range", 40.0 < num(j, "start_pressure") < 70.0, "start=%s" % j.get("start_pressure"))

for j in section("CEP2", "pipe_flow_imbalance"):
    check("cep2.imbalance>8%", num(j, "imbalance_pct") > 8.0, "imbalance=%s" % j.get("imbalance_pct"))
    check("cep2.in>out", num(j, "avg_flow_in") > num(j, "avg_flow_out"),
          "in=%s out=%s" % (j.get("avg_flow_in"), j.get("avg_flow_out")))
    check("cep2.has_window", bool(j.get("window_start")) and bool(j.get("window_end")), "window present")

for j in section("CEP3", "pipe_overpressure"):
    check("cep3.max_pressure>80", num(j, "max_pressure") > 80.0, "max=%s" % j.get("max_pressure"))
    check("cep3.readings>=3", num(j, "readings") >= 3, "readings=%s" % j.get("readings"))
    check("cep3.has_window", bool(j.get("window_start")) and bool(j.get("window_end")), "window present")

for j in section("CEP4", "pipe_intrusion"):
    check("cep4.vibration>4", num(j, "vibration_mm_s") > 4.0, "vib=%s" % j.get("vibration_mm_s"))
    check("cep4.class_not_clear", j.get("detection_class") not in (None, "CLEAR"), "class=%s" % j.get("detection_class"))
    check("cep4.has_camera_and_image", bool(j.get("camera_id")) and bool(j.get("image_ref")), "camera + image_ref")

for j in section("CEP5", "pipe_leak_confirmed"):
    check("cep5.pressure_drop>=3", num(j, "drop_bar") >= 3.0, "drop=%s" % j.get("drop_bar"))
    check("cep5.leak_evidence", j.get("detection_class") in ("GAS_CLOUD", "VEGETATION_DIEBACK"),
          "class=%s" % j.get("detection_class"))
    check("cep5.has_image_ref", bool(j.get("image_ref")), "image_ref=%s" % j.get("image_ref"))

for j in section("CEP6", "pipe_sensor_anomaly"):
    kind = j.get("anomaly_type")
    check("cep6.known_type", kind in ("STUCK_PRESSURE", "VIBRATION_DRIFT", "TEMP_DRIFT"), "type=%s" % kind)
    check("cep6.readings>=5", num(j, "readings") >= 5, "readings=%s" % j.get("readings"))
    check("cep6.has_window", bool(j.get("window_start")) and bool(j.get("window_end")), "window present")
    if kind == "STUCK_PRESSURE":
        check("cep6.stuck_range<0.01", num(j, "pressure_range") < 0.01, "range=%s" % j.get("pressure_range"))
    elif kind == "VIBRATION_DRIFT":
        check("cep6.vib_drift", 2.5 < num(j, "avg_vibration_mm_s") <= 4.0, "vib=%s" % j.get("avg_vibration_mm_s"))
    elif kind == "TEMP_DRIFT":
        check("cep6.temp_drift", num(j, "avg_temp_c") > 20.0, "temp=%s" % j.get("avg_temp_c"))

# CEP7 rows carry no section_id (counts per severity/type), so section() does not apply.
_SEVERITY_OF = {"LEAK_CONFIRMED": "CRITICAL", "OVERPRESSURE": "HIGH", "INTRUSION": "HIGH",
                "LEAK_SUSPECTED": "WARNING", "FLOW_IMBALANCE": "WARNING", "SENSOR_ANOMALY": "WARNING"}
print("\n=== CEP7  pipe_alarm_stats ===")
_stats_msgs = consume_last("pipe_alarm_stats")
check("pipe_alarm_stats.has_messages", len(_stats_msgs) > 0, "%d msgs" % len(_stats_msgs))
for j in _stats_msgs:
    _t = j.get("alarm_type")
    check("cep7.known_type", _t in _SEVERITY_OF, "type=%s" % _t)
    check("cep7.severity_matches_type", _SEVERITY_OF.get(_t) == j.get("severity"), "severity=%s" % j.get("severity"))
    check("cep7.alarms>=1", num(j, "alarms") >= 1, "alarms=%s" % j.get("alarms"))
    check("cep7.sections_in_range", 1 <= num(j, "sections") <= len(SECTIONS) and num(j, "sections") <= num(j, "alarms"),
          "sections=%s" % j.get("sections"))
    check("cep7.window_s>0", num(j, "window_s") > 0 and num(j, "window_s") % 10 == 0, "window_s=%s" % j.get("window_s"))
    check("cep7.has_window", bool(j.get("window_start")) and bool(j.get("window_end")), "window present")

# CEP8: one row per reading, average / peak over the last N readings of a section.
print("\n=== CEP8  pipe_rolling_stats ===")
_roll = section("CEP8", "pipe_rolling_stats")
for j in _roll:
    check("cep8.n>=1", num(j, "n") >= 1, "n=%s" % j.get("n"))
    check("cep8.pressure_min<=avg<=max", num(j, "min_pressure_bar") <= num(j, "avg_pressure_bar") <= num(j, "max_pressure_bar"),
          "min/avg/max=%s/%s/%s" % (j.get("min_pressure_bar"), j.get("avg_pressure_bar"), j.get("max_pressure_bar")))
    check("cep8.vibration_avg<=max", num(j, "avg_vibration_mm_s") <= num(j, "max_vibration_mm_s") + 1e-9,
          "avg/max=%s/%s" % (j.get("avg_vibration_mm_s"), j.get("max_vibration_mm_s")))
    check("cep8.imbalance_avg<=max", num(j, "avg_imbalance_pct") <= num(j, "max_imbalance_pct") + 1e-9,
          "avg/max=%s/%s" % (j.get("avg_imbalance_pct"), j.get("max_imbalance_pct")))



# Alert life-cycle API of the operator console (non-mutating checks only: the
# test must not acknowledge or close real alerts).  Skipped outside the cluster.
def http(method, path, body=None):
    base = os.environ.get("CONSOLE_URL") or (
        "http://%s:8080" % os.environ["POD_IP"] if os.environ.get("POD_IP") else "")
    if not base:
        return None, ""
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, r.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, ""
    except (urllib.error.URLError, OSError):
        return None, ""


print("\n=== LIFECYCLE  operator console API ===")
_code, _body = http("GET", "/api/state")
if _code is None:
    print("  INFO  console not reachable (set CONSOLE_URL or run in the console pod): skipped", flush=True)
else:
    _state = json.loads(_body or "{}")
    _alerts = _state.get("alerts", [])
    _sev = _state.get("stats", {}).get("severities", {})
    check("stats.api_exposed", set(_sev) == {"CRITICAL", "HIGH", "WARNING"}
          and _state.get("stats", {}).get("window_s", 0) > 0, "window_s=%s" % _state.get("stats", {}).get("window_s"))
    check("lifecycle.state_exposed", all(a.get("state") in ("NEW", "ACKNOWLEDGED", "IN_PROGRESS", "CLOSED")
                                         for a in _alerts), "%d alerts" % len(_alerts))
    check("lifecycle.unknown_action=400", http("POST", "/api/alerts/A-0001/delete", {})[0] == 400, "400 expected")
    check("lifecycle.unknown_alert=404", http("POST", "/api/alerts/A-999999/ack", {})[0] == 404, "404 expected")
    check("lifecycle.bad_operator=400", http("POST", "/api/alerts/A-999999/ack", {"operator_id": "x"})[0] == 400, "400 expected")
    check("lifecycle.bad_id=400", http("POST", "/api/alerts/bad/ack", {})[0] == 400, "400 expected")
    _code, _body = http("GET", "/api/export.csv")
    check("lifecycle.export_csv", _code == 200 and _body.startswith("alert_id,"), "status=%s" % _code)

# Topics written by the operator console (not Flink): they stay empty until an
# operator confirms a leak / launches the solver, so emptiness is only reported.
for _title, _topic in (("GMAO", "gmao_workorders"), ("SOLVER", "solver_results")):
    print("\n=== %s  %s (optional) ===" % (_title, _topic))
    _msgs = consume_last(_topic)
    print("  INFO  %s: %d msgs (empty is normal before operator action)" % (_topic, len(_msgs)), flush=True)
    for _j in _msgs:
        check("%s.is_json_object" % _topic, isinstance(_j, dict), "payload is an object")

failed = [r for r in RESULTS if r[0] == "FAIL"]
print("\n%d checks, %d failed" % (len(RESULTS), len(failed)))
sys.exit(1 if failed else 0)

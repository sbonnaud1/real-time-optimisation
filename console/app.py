"""Operator console - Real-Time Optimisation demo (gas pipeline supervision).

* consumes the Flink CEP alert topics + raw telemetry/video topics from Kafka
* creates a simulated GMAO/CMMS work order (WO) for every alert (topic gmao_workorders)
* shows a 360-degree view to the operator in charge of the affected section
* runs the CPLEX re-planning solver on a confirmed leak (topic solver_results)
* starts / stops the simulator (scales its Deployment)

All data is fictional.  Logs are structured JSON and never contain request payloads.
"""
import collections
import csv
import io
import json
import os
import re
import ssl
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

import rules as rules_engine
from flask import Flask, Response, jsonify, request, send_from_directory
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "broker:29092")
PORT = int(os.environ.get("PORT", "8080"))
HOST = os.environ.get("POD_IP", "127.0.0.1")          # never 0.0.0.0 (security policy)
REFERENCE_PATH = os.environ.get("REFERENCE_PATH", os.path.join(BASE_DIR, "..", "data", "reference.json"))
STATIC_DIR = os.path.abspath(os.environ.get("STATIC_DIR", BASE_DIR))
ASSETS_DIR = os.path.abspath(os.environ.get("ASSETS_DIR", BASE_DIR))
SIM_DEPLOYMENT = os.environ.get("SIM_DEPLOYMENT", "pipeline-simulator")
SOLVER_TIME_LIMIT = int(os.environ.get("SOLVER_TIME_LIMIT", "20"))
COOLDOWN_S = int(os.environ.get("ALERT_COOLDOWN", "90"))
LIVE_WINDOW_S = 120          # alerts older than this (replay after restart) do not create GMAO events

TS_TOPIC, VIDEO_TOPIC = "pipe_timeseries", "pipe_video_events"
GMAO_TOPIC, SOLVER_TOPIC = "gmao_workorders", "solver_results"
ROLLING_TOPIC = "pipe_rolling_stats"  # Flink CEP8: average / peak over the last N readings per section
ROLLING_STALE_S = 30                  # a section without a fresh CEP8 row has no usable rolling metrics
STATS_TOPIC = "pipe_alarm_stats"      # Flink CEP7: alarms per severity/type over the last N seconds
STATS_SLIDE_S = 10                    # CEP7 emits one row per (type) every 10 s
STATS_STALE_S = 2.5 * STATS_SLIDE_S   # no fresh row for that long = no alarm in the window = 0
ALERT_TOPICS = ["pipe_leak_suspected", "pipe_flow_imbalance", "pipe_overpressure",
                "pipe_intrusion", "pipe_leak_confirmed", "pipe_sensor_anomaly"]

# topic -> (kind, severity, WO title, skills, crew, duration in 30-min slots)
KINDS = {
    "pipe_leak_suspected": ("LEAK_SUSPECTED", "WARNING", "Verifier chute de pression", ["INSTRU"], 1, 2),
    "pipe_flow_imbalance": ("FLOW_IMBALANCE", "WARNING", "Controle du bilan de debit", ["INSTRU"], 1, 2),
    "pipe_overpressure":   ("OVERPRESSURE", "HIGH", "Controle surpression / regulation", ["MECA"], 1, 2),
    "pipe_intrusion":      ("INTRUSION", "HIGH", "Ronde sur emprise - intrusion", ["MECA"], 1, 1),
    "pipe_leak_confirmed": ("LEAK_CONFIRMED", "CRITICAL", "Fuite de gaz confirmee - intervention d'urgence",
                            ["SOUDURE", "ATEX"], 2, 6),
    "pipe_sensor_anomaly": ("SENSOR_ANOMALY", "WARNING", "Verification capteur / derive d'instrumentation",
                            ["INSTRU"], 1, 1),
}

# Alert life cycle (operator actions). action -> (allowed source states, target state)
STATES = ("NEW", "ACKNOWLEDGED", "IN_PROGRESS", "CLOSED")
TRANSITIONS = {
    "ack":   (("NEW",), "ACKNOWLEDGED"),
    "take":  (("NEW", "ACKNOWLEDGED"), "IN_PROGRESS"),
    "close": (("IN_PROGRESS",), "CLOSED"),
}
COMMENT_MAX = 200
VIDEO_CLASSES = ("GAS_CLOUD", "VEGETATION_DIEBACK", "PERSON", "VEHICLE", "EXCAVATOR")
IMAGE_REF_RE = re.compile(r"^CAM-S\d{2}/(GAS_CLOUD|VEGETATION_DIEBACK|PERSON|VEHICLE|EXCAVATOR)/\d{1,12}$")
ALERT_ID_RE = re.compile(r"^A-\d{4,6}$")

M_ALERTS = Counter("pipe_alerts_total", "Alerts received from Flink CEP", ["topic"])
M_WOS = Counter("pipe_work_orders_total", "GMAO work orders created", ["kind"])
M_TRANSITIONS = Counter("pipe_alert_transitions_total", "Alert life-cycle transitions", ["to_state"])
M_SOLVER_RUNS = Counter("pipe_solver_runs_total", "Solver runs", ["status"])
M_SOLVER_TIME = Histogram("pipe_solver_solve_seconds", "Solver wall time",
                          buckets=(0.5, 1, 2, 5, 10, 20, 40))


def _log(event, **fields):
    rec = {"ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "level": fields.pop("level", "INFO"), "event": event}
    rec.update(fields)
    print(json.dumps(rec, ensure_ascii=False), flush=True)


with open(REFERENCE_PATH, encoding="utf-8") as _f:
    REFERENCE = json.load(_f)
SECTIONS = {s["id"]: s for s in REFERENCE["sections"]}
OPERATORS = {o["id"]: o for o in REFERENCE["operators"]}
TECHS = {t["id"]: t for t in REFERENCE["technicians"]}

# Thresholds come from reference.json ("thresholds"); defaults = historical values.
_TH_DEFAULTS = {"overpressure_bar": 80.0, "stuck_range_bar": 0.01, "drift_vibration_mm_s": 2.5,
                "drift_temp_c": 20.0, "anomaly_window_s": 30, "alarm_stats_window_s": 60,
                "rolling_n": 10}
THRESHOLDS = {**_TH_DEFAULTS, **{k: v for k, v in REFERENCE.get("thresholds", {}).items()
                                 if isinstance(v, (int, float)) and not isinstance(v, bool)}}

# IF/THEN rules per criticity feeding the solver (validated once at start-up; a broken
# rule set is logged and disables the rules instead of stopping the console).
try:
    RULES = rules_engine.load_rules(REFERENCE.get("rules"))
except ValueError:
    RULES = rules_engine.load_rules(None)
    print(json.dumps({"event": "rules_invalid", "level": "ERROR"}), flush=True)

# ── State ───────────────────────────────────────────────────────────────────
_lock = threading.RLock()
_alerts = collections.OrderedDict()          # id -> alert
_series = {s: collections.deque(maxlen=240) for s in SECTIONS}
_detections = {s: collections.deque(maxlen=20) for s in SECTIONS}
_gmao_log = collections.deque(maxlen=60)
_dedup = {}                                  # (topic, section) -> last epoch
_seq = {"alert": 0, "em": 0, "wo": 0}
_solver_lock = threading.Lock()
_stats = {}                                  # alarm_type -> {"severity", "alarms", "sections", "window_s", "at"}
_rolling = {}                                # section -> {"metrics": {...}, "at": epoch}  (Flink CEP8)
_reset_events = {"alerts": threading.Event(), "raw": threading.Event(), "stats": threading.Event(),
                 "rolling": threading.Event()}

_producer = None
_producer_lock = threading.Lock()


def _now():
    return time.time()


def _num(v, default=0.0):
    try:
        f = float(v)
        return f if f == f and abs(f) < 1e12 else default
    except (TypeError, ValueError):
        return default


# ── Kafka output (GMAO + solver results) ────────────────────────────────────
def _send(topic, key, value):
    global _producer
    try:
        with _producer_lock:
            if _producer is None:
                from kafka import KafkaProducer
                _producer = KafkaProducer(
                    bootstrap_servers=BOOTSTRAP, request_timeout_ms=5000, max_block_ms=5000,
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    key_serializer=lambda k: k.encode("utf-8"))
        _producer.send(topic, key=key, value=value)
    except Exception:
        _log("kafka_send_failed", level="WARN", topic=topic)


# ── Alert handling ──────────────────────────────────────────────────────────
def _summary(topic, p, section):
    if topic == "pipe_leak_suspected":
        return "Pression %.1f -> %.1f bar (chute %.1f bar)" % (
            _num(p.get("start_pressure")), _num(p.get("end_pressure")), _num(p.get("drop_bar")))
    if topic == "pipe_flow_imbalance":
        return "Debit entree %.0f / sortie %.0f m3/h, ecart %.1f %%" % (
            _num(p.get("avg_flow_in")), _num(p.get("avg_flow_out")), _num(p.get("imbalance_pct")))
    if topic == "pipe_overpressure":
        return "Pression max %.1f bar (seuil %.0f bar, MAOP %s bar)" % (
            _num(p.get("max_pressure")), THRESHOLDS["overpressure_bar"], section["maop_bar"])
    if topic == "pipe_intrusion":
        return "%s detecte par %s (confiance %.0f %%), vibration %.1f mm/s" % (
            str(p.get("detection_class", "?"))[:20], section["camera_id"],
            _num(p.get("confidence")) * 100, _num(p.get("vibration_mm_s")))
    if topic == "pipe_sensor_anomaly":
        t = str(p.get("anomaly_type", "?"))[:20]
        if t == "STUCK_PRESSURE":
            return "Pression figee : plage %.3f bar sur %.0f s (%d releves) - capteur suspect" % (
                _num(p.get("pressure_range")), THRESHOLDS["anomaly_window_s"], int(_num(p.get("readings"))))
        if t == "VIBRATION_DRIFT":
            return "Derive de vibration : moyenne %.1f mm/s (seuil %.1f)" % (
                _num(p.get("avg_vibration_mm_s")), THRESHOLDS["drift_vibration_mm_s"])
        if t == "TEMP_DRIFT":
            return "Derive de temperature : moyenne %.1f C (seuil %.0f)" % (
                _num(p.get("avg_temp_c")), THRESHOLDS["drift_temp_c"])
        return "Anomalie d'instrumentation (%s)" % t
    return "Fuite confirmee : chute %.1f bar + %s (confiance %.0f %%)" % (
        _num(p.get("drop_bar")), str(p.get("detection_class", "?"))[:20], _num(p.get("confidence")) * 100)


def handle_alert(topic, value, msg_ts_ms=None):
    """Turn one CEP alert into an alert + GMAO work order. Returns the alert or None."""
    if topic not in KINDS or not isinstance(value, dict):
        return None
    sid = value.get("section_id")
    if sid not in SECTIONS:
        _log("alert_ignored", level="WARN", reason="unknown_section", topic=topic)
        return None
    now = _now()
    with _lock:
        key = (topic, sid)
        if now - _dedup.get(key, 0) < COOLDOWN_S:
            return None
        # Demo: a single open alert per type at a time (a new one is possible once it is closed).
        if any(
                a["topic"] == topic and a["state"] != "CLOSED" for a in _alerts.values()):
            return None
        _dedup[key] = now
        section = SECTIONS[sid]
        kind, severity, wo_title, skills, crew, duration = KINDS[topic]
        _seq["alert"] += 1
        alert_id = "A-%04d" % _seq["alert"]
        emergency = topic == "pipe_leak_confirmed"
        rolling = _rolling_metrics(sid)
        own = {"alert_vibration_mm_s": _num(value.get("vibration_mm_s"))} if "vibration_mm_s" in value else {}
        params, fired = rules_engine.evaluate(
            RULES, severity, {"kind": kind, "section_id": sid, "severity": severity, **rolling, **own},
            {"crew": crew, "duration": duration})
        if emergency:
            _seq["em"] += 1
            wo_id = "EM-%d" % (9000 + _seq["em"])
        else:
            _seq["wo"] += 1
            wo_id = "WO-%04d" % (7000 + _seq["wo"])
        wo = {"wo_id": wo_id, "title": "%s (%s)" % (wo_title, sid), "section_id": sid,
              "skills": skills, "crew": crew, "duration": duration,
              "priority": "P0" if emergency else ("P1" if severity == "HIGH" else "P2"),
              "status": "OPEN", "source_alert": alert_id, "system": "GMAO-MOCK",
              "created_at": datetime.fromtimestamp(now, timezone.utc).isoformat(timespec="seconds")}
        alert = {"id": alert_id, "topic": topic, "kind": kind, "severity": severity,
                 "section_id": sid, "section_name": section["name"], "operator_id": section["operator_id"],
                 "title": wo_title, "summary": _summary(topic, value, section),
                 "received_at": now, "emergency": emergency, "payload": value, "wo": wo,
                 "metrics": rolling, "params": params, "rules": fired,
                 "solver": None, "applied": False, "state": "NEW",
                 "history": [{"state": "NEW", "at": now, "operator_id": None, "comment": ""}]}
        _alerts[alert_id] = alert
        while len(_alerts) > 100:
            _alerts.popitem(last=False)
        live = msg_ts_ms is None or (now * 1000 - msg_ts_ms) < LIVE_WINDOW_S * 1000
        if live:
            _gmao_log.appendleft({"event": "CREATED", "at": now, **wo})
    M_ALERTS.labels(topic=topic).inc()
    M_WOS.labels(kind=kind).inc()
    if live:
        _send(GMAO_TOPIC, wo_id, {"event": "CREATED", **wo})
    _log("alert_created", alert_id=alert_id, topic=topic, section=sid, wo_id=wo_id)
    return alert


def handle_raw(topic, value):
    if not isinstance(value, dict) or value.get("section_id") not in SECTIONS:
        return
    sid = value["section_id"]
    if topic == TS_TOPIC:
        pt = {"t": _num(value.get("producer_ts"), _now()), "p": _num(value.get("pressure_bar")),
              "fi": _num(value.get("flow_in_m3h")), "fo": _num(value.get("flow_out_m3h")),
              "T": _num(value.get("temp_c")), "v": _num(value.get("vibration_mm_s"))}
        with _lock:
            _series[sid].append(pt)
    elif topic == VIDEO_TOPIC and value.get("detection_class") in VIDEO_CLASSES:
        with _lock:
            _detections[sid].append({"t": _num(value.get("producer_ts"), _now()),
                                     "class": value["detection_class"],
                                     "confidence": _num(value.get("confidence")),
                                     "camera_id": str(value.get("camera_id", ""))[:12]})


def handle_stats(value):
    """Keep the latest Flink CEP7 row per alarm type (None-safe: junk rows are ignored)."""
    if not isinstance(value, dict):
        return
    atype = str(value.get("alarm_type", ""))
    known = {k[0]: k[1] for k in KINDS.values()}
    if atype not in known or value.get("severity") != known[atype]:
        return
    with _lock:
        _stats[atype] = {"severity": known[atype], "alarms": int(_num(value.get("alarms"))),
                         "sections": int(_num(value.get("sections"))),
                         "window_s": int(_num(value.get("window_s"))), "at": _now()}


ROLLING_FIELDS = ("avg_pressure_bar", "max_pressure_bar", "min_pressure_bar", "avg_vibration_mm_s",
                  "max_vibration_mm_s", "avg_temp_c", "avg_imbalance_pct", "max_imbalance_pct")


def handle_rolling(value):
    """Keep the latest Flink CEP8 row per section (average / peak over the last N readings).
    Rows computed on a partial window (n < rolling_n) or with junk values are ignored."""
    if not isinstance(value, dict) or value.get("section_id") not in SECTIONS:
        return
    if int(_num(value.get("n"))) < int(THRESHOLDS["rolling_n"]):
        return
    metrics = {k: round(_num(value.get(k)), 3) for k in ROLLING_FIELDS if k in value}
    if len(metrics) != len(ROLLING_FIELDS):
        return
    metrics["n"] = int(_num(value.get("n")))
    with _lock:
        _rolling[value["section_id"]] = {"metrics": metrics, "at": _now()}


def _rolling_metrics(sid):
    """Fresh rolling metrics of one section ({} when CEP8 sent nothing recently)."""
    with _lock:
        r = _rolling.get(sid)
        if r and _now() - r["at"] <= ROLLING_STALE_S:
            return dict(r["metrics"])
    return {}


def stats_snapshot():
    """Alarm counts per severity and type over the last N seconds (from Flink CEP7).
    A type without a fresh row has had no alarm in the window: reported as 0."""
    now = _now()
    with _lock:
        cur = {t: dict(v) for t, v in _stats.items()}
    out = {"window_s": int(THRESHOLDS["alarm_stats_window_s"]), "severities": {}}
    for kind, severity, *_ in KINDS.values():
        s = cur.get(kind)
        fresh = bool(s) and now - s["at"] <= STATS_STALE_S
        out["severities"].setdefault(severity, []).append({
            "alarm_type": kind, "alarms": s["alarms"] if fresh else 0,
            "sections": s["sections"] if fresh else 0,
            "age": round(now - s["at"], 1) if s else None})
    for rows in out["severities"].values():
        rows.sort(key=lambda r: (-r["alarms"], r["alarm_type"]))
    return out


def _consumer_loop(name, topics, offset, handler):
    from kafka import KafkaConsumer
    consumer = None
    while consumer is None:
        try:
            consumer = KafkaConsumer(
                *topics, bootstrap_servers=BOOTSTRAP, auto_offset_reset=offset,
                enable_auto_commit=False, consumer_timeout_ms=1000,
                value_deserializer=lambda m: json.loads(m.decode("utf-8", errors="replace")))
            _log("kafka_connected", consumer=name)
        except Exception:
            _log("kafka_not_ready", level="WARN", consumer=name)
            time.sleep(5)
    ev = _reset_events[name]
    while True:
        try:
            if ev.is_set():
                consumer.poll(timeout_ms=200)
                consumer.seek_to_end()
                with _lock:
                    if name == "alerts":
                        _alerts.clear()
                        _dedup.clear()
                        _gmao_log.clear()
                        for k in _seq:
                            _seq[k] = 0
                    elif name == "stats":
                        _stats.clear()
                    elif name == "rolling":
                        _rolling.clear()
                    else:
                        for s in SECTIONS:
                            _series[s].clear()
                            _detections[s].clear()
                ev.clear()
                _log("consumer_reset", consumer=name)
            for msg in consumer:
                if ev.is_set():
                    break
                try:
                    handler(msg.topic, msg.value, msg.timestamp)
                except Exception:
                    _log("handler_error", level="ERROR", topic=msg.topic)
        except Exception:
            _log("consumer_error", level="ERROR", consumer=name)
            time.sleep(2)


def start_consumers():
    threading.Thread(target=_consumer_loop, daemon=True,
                     args=("alerts", ALERT_TOPICS, "earliest", handle_alert)).start()
    threading.Thread(target=_consumer_loop, daemon=True,
                     args=("raw", [TS_TOPIC, VIDEO_TOPIC], "latest",
                           lambda t, v, ts: handle_raw(t, v))).start()
    threading.Thread(target=_consumer_loop, daemon=True,
                     args=("stats", [STATS_TOPIC], "latest",
                           lambda t, v, ts: handle_stats(v))).start()
    threading.Thread(target=_consumer_loop, daemon=True,
                     args=("rolling", [ROLLING_TOPIC], "latest",
                           lambda t, v, ts: handle_rolling(v))).start()


# ── Kubernetes: simulator Start / Stop ──────────────────────────────────────
_SA = "/var/run/secrets/kubernetes.io/serviceaccount"


def _scale_url():
    try:
        with open(_SA + "/namespace", encoding="utf-8") as f:
            ns = f.read().strip()
    except OSError:
        return None
    return "https://kubernetes.default.svc/apis/apps/v1/namespaces/%s/deployments/%s/scale" % (ns, SIM_DEPLOYMENT)


def _k8s(method, body=None):
    url = _scale_url()
    if not url:
        return None
    with open(_SA + "/token", encoding="utf-8") as f:
        token = f.read().strip()
    ctx = ssl.create_default_context(cafile=_SA + "/ca.crt")
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={
        "Authorization": "Bearer " + token,
        "Content-Type": "application/merge-patch+json", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=5, context=ctx) as r:
        return json.loads(r.read())


def sim_status():
    try:
        scale = _k8s("GET")
    except (urllib.error.URLError, OSError, ValueError):
        return {"available": False, "running": False}
    if scale is None:
        return {"available": False, "running": False}
    return {"available": True, "running": scale.get("spec", {}).get("replicas", 0) > 0}


def sim_scale(replicas):
    try:
        return _k8s("PATCH", {"spec": {"replicas": replicas}}) is not None
    except (urllib.error.URLError, OSError, ValueError):
        _log("scale_failed", level="ERROR", replicas=replicas)
        return False


def sim_wait_stopped(timeout_s=20):
    """Wait until the simulator Deployment reports 0 live pods (best effort)."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            scale = _k8s("GET")
        except (urllib.error.URLError, OSError, ValueError):
            return False
        if scale is None or scale.get("status", {}).get("replicas", 0) == 0:
            return True
        time.sleep(1)
    return False


def reset_state():
    for ev in _reset_events.values():
        ev.set()


# ── Synthetic camera frame ──────────────────────────────────────────────────
def _frame_svg(cls, confidence, camera, stamp):
    """Deterministic synthetic CCTV frame (SVG) - no real image data involved."""
    shapes = {
        "GAS_CLOUD": '<ellipse cx="250" cy="150" rx="95" ry="48" fill="#c8d6e5" opacity="0.55"/>'
                     '<ellipse cx="300" cy="125" rx="70" ry="38" fill="#dfe8f1" opacity="0.50"/>'
                     '<ellipse cx="215" cy="120" rx="55" ry="30" fill="#b8c7d8" opacity="0.50"/>',
        "VEGETATION_DIEBACK": '<ellipse cx="265" cy="196" rx="95" ry="14" fill="#8a7a3a"/>'
                              '<ellipse cx="240" cy="192" rx="50" ry="9" fill="#a89a4c"/>'
                              '<polyline points="215,196 222,168 229,196" fill="#6f6030"/>'
                              '<polyline points="260,196 268,160 276,196" fill="#6f6030"/>'
                              '<polyline points="300,196 307,172 314,196" fill="#6f6030"/>',
        "PERSON": '<circle cx="270" cy="118" r="11" fill="#e8c39e"/>'
                  '<rect x="259" y="130" width="22" height="42" fill="#d9822b"/>'
                  '<rect x="259" y="172" width="9" height="30" fill="#2b3a4a"/>'
                  '<rect x="272" y="172" width="9" height="30" fill="#2b3a4a"/>',
        "VEHICLE": '<rect x="200" y="150" width="130" height="38" rx="4" fill="#8a96a3"/>'
                   '<rect x="225" y="128" width="70" height="26" rx="4" fill="#a9b4bf"/>'
                   '<circle cx="225" cy="190" r="12" fill="#1c232b"/><circle cx="305" cy="190" r="12" fill="#1c232b"/>',
        "EXCAVATOR": '<rect x="200" y="160" width="110" height="28" fill="#e0a800"/>'
                     '<rect x="215" y="136" width="45" height="26" fill="#f2c200"/>'
                     '<polyline points="300,160 340,110 385,128" fill="none" stroke="#e0a800" stroke-width="8"/>'
                     '<rect x="195" y="188" width="125" height="12" rx="6" fill="#1c232b"/>',
    }
    body = shapes.get(cls, "")
    return (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 480 270" width="480" height="270">'
        '<rect width="480" height="270" fill="#26333f"/>'
        '<rect y="205" width="480" height="65" fill="#3b4a3a"/>'
        '<rect y="172" width="480" height="22" fill="#8c98a4"/><rect y="172" width="480" height="4" fill="#b3bcc5"/>'
        + body +
        '<rect x="170" y="100" width="190" height="115" fill="none" stroke="#fa4d56" stroke-width="2"/>'
        '<rect x="170" y="84" width="150" height="16" fill="#fa4d56"/>'
        '<text x="175" y="96" font-family="monospace" font-size="11" fill="#fff">%s %.0f%%</text>'
        '<text x="10" y="20" font-family="monospace" font-size="12" fill="#e5e7eb">%s  REC</text>'
        '<text x="10" y="260" font-family="monospace" font-size="11" fill="#e5e7eb">%s UTC - image synthetique</text>'
        '</svg>' % (cls, confidence * 100, camera, stamp))


# ── 360 view ────────────────────────────────────────────────────────────────
def _public_alert(a):
    return {k: a[k] for k in ("id", "kind", "severity", "section_id", "section_name", "operator_id",
                              "title", "summary", "received_at", "emergency", "applied", "state")} | {
        "wo_id": a["wo"]["wo_id"], "solved": a["solver"] is not None,
        "rule_applied": a.get("rule_applied", False), "custom_rule": a.get("custom_rule"),
        "rules_fired": len(a["rules"])}


def view_360(alert_id):
    with _lock:
        a = _alerts.get(alert_id)
        if a is None:
            return None
        sid = a["section_id"]
        section = SECTIONS[sid]
        history = [_public_alert(x) for x in _alerts.values() if x["section_id"] == sid and x["id"] != alert_id]
        return {
            "alert": {**_public_alert(a), "payload": a["payload"]},
            "lifecycle": list(a["history"]),
            "section": section,
            "operator": OPERATORS.get(section["operator_id"]),
            "work_order": a["wo"],
            "series": list(_series[sid])[-120:],
            "detections": list(_detections[sid])[-5:],
            "history": history[-8:],
            "solver": a["solver"],
            "rules": {"fired": a["rules"], "params": a["params"], "metrics": a["metrics"],
                      "rolling_n": int(THRESHOLDS["rolling_n"])},
        }


def run_solver(alert_id):
    from pipeline_solver import solve
    with _lock:
        a = _alerts.get(alert_id)
        if a is None:
            return None, "not_found"
        wo = a["wo"]
        # Rule-driven resources (EVOL 6): crew / duration / extra skills come from the rules.
        emergency = {"id": wo["wo_id"], "title": wo["title"], "section_id": wo["section_id"],
                     "skills": sorted(set(wo["skills"]) | set(a["params"]["extra_skills"])),
                     "crew": a["params"]["crew"], "duration": a["params"]["duration"]}
        solver_params = {k: a["params"][k] for k in rules_engine.SOLVER_VARIABLES}
    if not _solver_lock.acquire(blocking=False):
        return None, "busy"
    t0 = time.time()
    try:
        result = solve(REFERENCE, emergency, time_limit_s=SOLVER_TIME_LIMIT,
                       params=rules_engine.clamp_params(solver_params))
        M_SOLVER_RUNS.labels(status="ok").inc()
    except Exception:  # any docplex/CPLEX failure: log server-side, generic error to the client
        M_SOLVER_RUNS.labels(status="error").inc()
        _log("solver_failed", level="ERROR", alert_id=alert_id)
        return None, "solver_failed"
    finally:
        M_SOLVER_TIME.observe(time.time() - t0)
        _solver_lock.release()
    result["technicians"] = [{"id": t["id"], "name": t["name"], "skills": t["skills"]}
                             for t in REFERENCE["technicians"]]
    result["emergency_id"] = emergency["id"]
    result["emergency"] = emergency
    with _lock:
        a["solver"] = result
        fired_ids = [r["id"] for r in a["rules"]]
    _send(SOLVER_TOPIC, alert_id, {"alert_id": alert_id, "emergency": emergency, "kpis": result["kpis"],
                                   "solver": result["solver"], "params": result.get("params"),
                                   "rules_fired": fired_ids, "at": _now()})
    _log("solver_done", alert_id=alert_id, solve_s=result["solver"].get("solve_time_s"))
    return result, None


def apply_plan(alert_id):
    with _lock:
        a = _alerts.get(alert_id)
        if a is None or a["solver"] is None:
            return None
        if a["applied"]:
            return 0
        a["applied"] = True
        changed = [x for x in a["solver"]["schedule"]
                   if x["id"] == a["solver"]["emergency_id"] or x.get("tech_changed")
                   or x.get("start_shift") or x["status"] == "DEFERRED"]
        if a["wo"]["status"] in ("OPEN", "ACKNOWLEDGED"):
            a["wo"]["status"] = "ASSIGNED"
        a["history"].append({"state": a["state"], "at": _now(), "operator_id": a["operator_id"],
                             "comment": f"Plan appliqué dans la GMAO ({len(changed)} OT mis à jour)"})
        for x in changed:
            evt = {"event": "REASSIGNED" if x["id"] != a["solver"]["emergency_id"] else "ASSIGNED",
                   "wo_id": x["id"], "title": x["title"], "section_id": x["section_id"],
                   "tech_ids": x["tech_ids"], "start_slot": x["start"], "status": x["status"],
                   "system": "GMAO-MOCK", "at": _now()}
            _gmao_log.appendleft(evt)
    for x in changed:
        _send(GMAO_TOPIC, x["id"], {"event": "REASSIGNED", "wo_id": x["id"], "tech_ids": x["tech_ids"],
                                    "start_slot": x["start"], "status": x["status"], "system": "GMAO-MOCK"})
    return len(changed)


def apply_custom_rule(alert_id, rule_id, rule_name, params, operator_id=None, comment=""):
    """Apply a human-variabilized rule directly on a Medium alert (no solver)."""
    with _lock:
        a = _alerts.get(alert_id)
        if a is None:
            return None, "not_found"
        now = _now()
        op_id = (operator_id or a["operator_id"] or "OP1").strip()
        custom_rule = {
            "rule_id": rule_id,
            "rule_name": rule_name,
            "params": params or {},
            "applied_at": now,
            "operator_id": op_id,
            "comment": comment
        }
        a["custom_rule"] = custom_rule
        a["rule_applied"] = True
        desc_params = ", ".join(f"{k}: {v}" for k, v in (params or {}).items())
        log_comment = f"Consigne appliquée : {rule_name} [{desc_params}]"
        if comment:
            log_comment += f" - {comment}"
        a["history"].append({"state": a["state"], "at": now, "operator_id": op_id, "comment": log_comment})
        evt = {
            "event": "RULE_APPLIED",
            "wo_id": a["wo"]["wo_id"],
            "title": f"Consigne: {rule_name}",
            "section_id": a["section_id"],
            "rule_id": rule_id,
            "params": params or {},
            "operator_id": op_id,
            "system": "SCADA-REGULATION",
            "at": now
        }
        _gmao_log.appendleft(evt)
        pub = _public_alert(a)
    _send(GMAO_TOPIC, a["wo"]["wo_id"], {k: v for k, v in evt.items() if k != "at"})
    _log("custom_rule_applied", alert_id=alert_id, rule_id=rule_id, operator_id=op_id)
    return pub, None


def transition(alert_id, action, operator_id=None, comment=""):
    """Apply one operator action. Returns (alert_public, None) or (None, error)."""
    rule = TRANSITIONS.get(action)
    if rule is None:
        return None, "invalid"
    sources, target = rule
    with _lock:
        a = _alerts.get(alert_id)
        if a is None:
            return None, "not_found"
        if operator_id is None:
            operator_id = a["operator_id"]
        if operator_id not in OPERATORS:
            return None, "invalid"
        if a["state"] not in sources:
            return None, "conflict"
        now = _now()
        a["state"] = target
        a["history"].append({"state": target, "at": now, "operator_id": operator_id, "comment": comment})
        if not (target == "ACKNOWLEDGED" and a["wo"]["status"] != "OPEN"):
            a["wo"]["status"] = target
        evt = {"event": target, "wo_id": a["wo"]["wo_id"], "section_id": a["section_id"],
               "operator_id": operator_id, "status": a["wo"]["status"], "system": "GMAO-MOCK", "at": now}
        _gmao_log.appendleft(evt)
        pub = _public_alert(a)
    M_TRANSITIONS.labels(to_state=target).inc()
    _send(GMAO_TOPIC, pub["wo_id"], {k: v for k, v in evt.items() if k != "at"})
    _log("alert_transition", alert_id=alert_id, to_state=target, operator_id=operator_id)
    return pub, None


def _csv_cell(v):
    """Neutralise spreadsheet formula injection (CSV export)."""
    s = "" if v is None else str(v)
    return "'" + s if s[:1] in ("=", "+", "-", "@", "\t", "\r") else s


def export_csv():
    out = io.StringIO()
    w = csv.writer(out, lineterminator="\n")
    w.writerow(["alert_id", "received_at_utc", "kind", "severity", "section_id", "operator_id", "state",
                "wo_id", "summary", "acknowledged_at_utc", "taken_at_utc", "closed_at_utc",
                "closed_by", "comment"])

    def ts(h, st):
        e = next((x for x in h if x["state"] == st), None)
        return datetime.fromtimestamp(e["at"], timezone.utc).isoformat(timespec="seconds") if e else ""
    with _lock:
        for a in _alerts.values():
            h = a["history"]
            closed = next((x for x in h if x["state"] == "CLOSED"), None)
            w.writerow([_csv_cell(x) for x in (
                a["id"], datetime.fromtimestamp(a["received_at"], timezone.utc).isoformat(timespec="seconds"),
                a["kind"], a["severity"], a["section_id"], a["operator_id"], a["state"], a["wo"]["wo_id"],
                a["summary"], ts(h, "ACKNOWLEDGED"), ts(h, "IN_PROGRESS"), ts(h, "CLOSED"),
                closed["operator_id"] if closed else "", closed["comment"] if closed else "")])
    return out.getvalue()


# ── HTTP ────────────────────────────────────────────────────────────────────
app = Flask(__name__, static_folder=None)


@app.after_request
def _headers(resp):
    resp.headers["X-Content-Type-Options"] = "nosniff"
    resp.headers["Referrer-Policy"] = "no-referrer"
    resp.headers["Content-Security-Policy"] = (
        "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'")
    if resp.mimetype == "application/json":
        resp.headers["Cache-Control"] = "no-store"
    return resp


@app.get("/")
def index():
    return send_from_directory(STATIC_DIR, "index.html")


@app.get("/app.js")
def appjs():
    return send_from_directory(STATIC_DIR, "app.js")


@app.get("/assets/leak_confirmed.jpg")
def leak_photo():
    return send_from_directory(ASSETS_DIR, "leak_confirmed.jpg", mimetype="image/jpeg")


@app.get("/healthz")
def healthz():
    return "ok"


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), mimetype=CONTENT_TYPE_LATEST)


@app.get("/api/state")
def api_state():
    with _lock:
        alerts = [_public_alert(a) for a in reversed(_alerts.values())][:40]
        gmao = list(_gmao_log)[:25]
    return jsonify({"alerts": alerts, "gmao": gmao, "sim": sim_status(), "now": _now(),
                    "pipeline": REFERENCE["pipeline"]["name"], "stats": stats_snapshot()})


@app.get("/api/alerts/<alert_id>")
def api_alert(alert_id):
    if not ALERT_ID_RE.match(alert_id):
        return jsonify(error="invalid request"), 400
    v = view_360(alert_id)
    return (jsonify(v), 200) if v else (jsonify(error="not found"), 404)


@app.get("/api/alerts/<alert_id>/image.svg")
def api_image(alert_id):
    if not ALERT_ID_RE.match(alert_id):
        return Response("invalid request", status=400)
    with _lock:
        a = _alerts.get(alert_id)
        if a is None:
            return Response("not found", status=404)
        p, sid = a["payload"], a["section_id"]
    ref = str(p.get("image_ref", ""))
    cls = ref.split("/")[1] if IMAGE_REF_RE.match(ref) else (
        str(p.get("detection_class", "")) if p.get("detection_class") in VIDEO_CLASSES
        else ("GAS_CLOUD" if a["emergency"] else ""))
    camera = SECTIONS[sid]["camera_id"]
    stamp = datetime.fromtimestamp(a["received_at"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    svg = _frame_svg(cls, _num(p.get("confidence"), 0.0), camera, stamp)
    return Response(svg, mimetype="image/svg+xml")


@app.post("/api/alerts/<alert_id>/solve")
def api_solve(alert_id):
    if not ALERT_ID_RE.match(alert_id):
        return jsonify(error="invalid request"), 400
    result, err = run_solver(alert_id)
    if err == "not_found":
        return jsonify(error="not found"), 404
    if err in ("not_emergency", "busy"):
        return jsonify(error="request not possible"), 409
    if err:
        return jsonify(error="solver unavailable"), 500
    return jsonify(result)


@app.post("/api/alerts/<alert_id>/apply")
def api_apply(alert_id):
    if not ALERT_ID_RE.match(alert_id):
        return jsonify(error="invalid request"), 400
    n = apply_plan(alert_id)
    if n is None:
        return jsonify(error="request not possible"), 409
    return jsonify(updated=n)


@app.post("/api/alerts/<alert_id>/apply_rule")
def api_apply_rule(alert_id):
    if not ALERT_ID_RE.match(alert_id):
        return jsonify(error="invalid request"), 400
    body = request.get_json(silent=True) or {}
    rule_id = str(body.get("rule_id", "CUSTOM_RULE")).strip()
    rule_name = str(body.get("rule_name", "Règle opérateur")).strip()
    params = body.get("params") or {}
    operator_id = body.get("operator_id")
    comment = str(body.get("comment", "")).strip()
    res, err = apply_custom_rule(alert_id, rule_id, rule_name, params, operator_id, comment)
    if err == "not_found":
        return jsonify(error="not found"), 404
    return jsonify(ok=True, alert=res)


@app.post("/api/alerts/<alert_id>/<action>")
def api_transition(alert_id, action):
    if not ALERT_ID_RE.match(alert_id) or action not in TRANSITIONS:
        return jsonify(error="invalid request"), 400
    body = request.get_json(silent=True)
    if body is None:
        body = {}
    if not isinstance(body, dict):
        return jsonify(error="invalid request"), 400
    op = body.get("operator_id")
    comment = body.get("comment", "")
    if (op is not None and not (isinstance(op, str) and op in OPERATORS)) or not isinstance(comment, str):
        return jsonify(error="invalid request"), 400
    comment = "".join(c for c in comment[:COMMENT_MAX] if c.isprintable())
    pub, err = transition(alert_id, action, op, comment)
    if err == "not_found":
        return jsonify(error="not found"), 404
    if err == "invalid":
        return jsonify(error="invalid request"), 400
    if err:
        return jsonify(error="request not possible"), 409
    return jsonify(pub)


@app.get("/api/export.csv")
def api_export():
    resp = Response(export_csv(), mimetype="text/csv")
    resp.headers["Content-Disposition"] = "attachment; filename=alerts.csv"
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.post("/api/sim/start")
def api_sim_start():
    ok = sim_scale(0)
    sim_wait_stopped()
    reset_state()
    ok = sim_scale(1) and ok
    return jsonify(ok=ok), (200 if ok else 503)


@app.post("/api/sim/stop")
def api_sim_stop():
    ok = sim_scale(0)
    return jsonify(ok=ok), (200 if ok else 503)


@app.post("/api/reset")
def api_reset():
    reset_state()
    return jsonify(ok=True)


if __name__ == "__main__":
    from waitress import serve
    start_consumers()
    _log("console_start", host=HOST, port=PORT)
    serve(app, host=HOST, port=PORT, threads=8)

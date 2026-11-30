#!/usr/bin/env bash
# status.sh — show the current health of the pipeline-rto stack at a glance.
# Run from the 'Real-Time Optimisation/' directory.
#
# Usage:
#   ./status.sh          full status report
#   ./status.sh --help   show this help
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash (Windows) : ne pas convertir /opt/kafka/... en chemin Windows


NAMESPACE=pipeline-rto

# ── Argument parsing ──────────────────────────────────────────────────────────
for arg in "$@"; do
  case $arg in
    --help) sed -n '2,8p' "$0" | sed 's/^# \?//'; exit 0 ;;
    *) echo "Unknown argument: $arg  (use --help)"; exit 1 ;;
  esac
done

# ── Helpers ───────────────────────────────────────────────────────────────────
die()     { echo; echo "ERROR: $*" >&2; exit 1; }
section() { echo; echo "── $* ─────────────────────────────────────────────────"; }
ok()      { printf "  ✓  %-28s %s\n" "$1" "$2"; }
warn()    { printf "  ⚠  %-28s %s\n" "$1" "$2"; }
fail()    { printf "  ✗  %-28s %s\n" "$1" "$2"; }

# ── Pre-flight ────────────────────────────────────────────────────────────────
command -v oc &>/dev/null || die "'oc' CLI not found."
oc whoami &>/dev/null     || die "Not logged in to OpenShift. Run 'oc login <server>' first."

# ── Namespace check ───────────────────────────────────────────────────────────
section "Namespace"
if oc get namespace "$NAMESPACE" &>/dev/null; then
  ok "namespace" "$NAMESPACE exists"
else
  fail "namespace" "$NAMESPACE NOT FOUND — run ./start.sh to deploy"
  exit 1
fi

# ── Deployments ───────────────────────────────────────────────────────────────
section "Deployments"
for deploy in broker schema-registry flink-jobmanager flink-taskmanager \
              operator-console; do
  ready=$(oc get deploy -n "$NAMESPACE" "$deploy" \
    -o jsonpath='{.status.readyReplicas}' 2>/dev/null || echo "missing")
  desired=$(oc get deploy -n "$NAMESPACE" "$deploy" \
    -o jsonpath='{.spec.replicas}' 2>/dev/null || echo "?")
  if [[ "$ready" == "missing" ]]; then
    fail "$deploy" "deployment not found"
  elif [[ "$ready" == "$desired" && "$ready" != "0" ]]; then
    ok "$deploy" "${ready}/${desired} ready"
  else
    warn "$deploy" "${ready:-0}/${desired} ready"
  fi
done

# ── Simulator (optional — replicas:0 is normal when not in use) ───────────────
sim_ready=$(oc get deploy -n "$NAMESPACE" pipeline-simulator \
  -o jsonpath='{.status.readyReplicas}' 2>/dev/null || echo "missing")
sim_desired=$(oc get deploy -n "$NAMESPACE" pipeline-simulator \
  -o jsonpath='{.spec.replicas}' 2>/dev/null || echo "?")
if [[ "$sim_ready" == "missing" ]]; then
  fail "pipeline-simulator" "deployment not found"
elif [[ "$sim_desired" == "0" ]]; then
  warn "pipeline-simulator" "stopped (replicas=0) — use ./sim.sh start or the console"
elif [[ "$sim_ready" == "$sim_desired" ]]; then
  ok "pipeline-simulator" "${sim_ready}/${sim_desired} ready  ← RUNNING"
else
  warn "pipeline-simulator" "${sim_ready:-0}/${sim_desired} ready"
fi

# ── Flink CEP jobs ────────────────────────────────────────────────────────────
section "Flink CEP jobs"
jobs_json=$(oc exec -n "$NAMESPACE" deploy/flink-jobmanager -c flink-jobmanager \
  -- curl -sf http://localhost:9081/jobs/overview 2>/dev/null || echo '{"jobs":[]}')

for job_name in cep1-rapid-pressure-drop cep2-flow-imbalance cep3-overpressure \
                cep4-third-party-intrusion cep5-leak-confirmed cep6-sensor-anomaly \
                cep7-alarm-stats cep8-rolling-stats; do
  state=$(echo "$jobs_json" \
    | grep -o "\"name\":\"${job_name}\"[^}]*\"state\":\"[^\"]*\"" \
    | grep -o '"state":"[^"]*"' \
    | head -1 \
    | tr -d '"' \
    | sed 's/state://' || true)
  if [[ "$state" == "RUNNING" ]]; then
    ok "$job_name" "RUNNING"
  elif [[ -z "$state" ]]; then
    fail "$job_name" "NOT FOUND (not submitted yet?)"
  else
    warn "$job_name" "$state"
  fi
done

# ── Kafka topics ──────────────────────────────────────────────────────────────
section "Kafka topics"
topics_raw=$(oc exec -n "$NAMESPACE" deploy/broker \
  -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list 2>/dev/null \
  || echo "KAFKA_UNAVAILABLE")

if [[ "$topics_raw" == "KAFKA_UNAVAILABLE" ]]; then
  fail "kafka" "broker unreachable"
else
  for topic in pipe_timeseries pipe_video_events pipe_leak_suspected \
               pipe_flow_imbalance pipe_overpressure pipe_intrusion \
               pipe_leak_confirmed pipe_sensor_anomaly pipe_alarm_stats pipe_rolling_stats \
               gmao_workorders solver_results; do
    if echo "$topics_raw" | grep -qx "$topic"; then
      # Approximate message count = sum of the log-end offsets of all partitions.
      # Separate the oc exec from the awk so pipefail doesn't fire on awk's own exit.
      _raw_offset=$(oc exec -n "$NAMESPACE" deploy/broker \
        -- /opt/kafka/bin/kafka-get-offsets.sh \
           --bootstrap-server localhost:29092 --topic "$topic" --time -1 \
        2>/dev/null) || _raw_offset=""
      _offset="?"
      if [[ -n "$_raw_offset" ]]; then
        _offset=$(echo "$_raw_offset" | awk -F: '{sum += $3} END {print sum+0}')
      fi
      ok "$topic" "≈ ${_offset} messages"
    else
      fail "$topic" "topic missing"
    fi
  done
fi

# ── Routes (URLs) ─────────────────────────────────────────────────────────────
section "Routes"
for route in operator-console flink-ui; do
  host=$(oc get route -n "$NAMESPACE" "$route" \
    -o jsonpath='{.spec.host}' 2>/dev/null || echo "")
  if [[ -n "$host" ]]; then
    ok "$route" "https://$host"
  else
    fail "$route" "route not found"
  fi
done

# ── Watchdog last lines ───────────────────────────────────────────────────────
section "Watchdog sidecar (last 5 log lines)"
oc logs -n "$NAMESPACE" deploy/flink-jobmanager \
  -c sql-resubmit-watchdog --tail=5 2>/dev/null \
  | sed 's/^/  /' \
  || echo "  (logs unavailable)"

echo
echo "─────────────────────────────────────────────────────────"
echo "  Full commands:"
echo "    Simulator  : ./sim.sh start | stop | status"
echo "    Recovery   : oc apply -f flink-sql-resubmit-pod.yaml"
echo "    Validation : python test_cep.py  (see README — Validation)"
echo "    Tear down  : ./reset.sh"
echo

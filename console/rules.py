"""Business rules (IF conditions THEN variable = value) feeding the re-planning solver.

Pure module: no I/O, no Kafka, no CPLEX, so it can be unit-tested anywhere.

The rules live in data/reference.json ("rules"), grouped by criticity
(CRITICAL / HIGH / WARNING).  For one alert the engine
  1. starts from the global defaults (the historical solver constants),
  2. applies the "defaults" of the alert's criticity group,
  3. evaluates the group's rules in order; every rule whose conditions all hold
     (AND) assigns its variables, a later rule overriding an earlier one
     ("extra_skills" is the exception: skills accumulate).

Conditions read a context made of the alert (kind, section_id, severity) and of
the rolling metrics computed by Flink CEP8 over the last N readings of the
section (average / peak).  A condition on a metric that is not available
(no fresh CEP8 row) is simply false.

Security: operators and variables are allow-lists, values are range-checked, and
nothing is ever evaluated as code.  Rules come from the server-side reference
file only; the browser can neither read nor send rules.
"""

OPS = ("==", "!=", ">", ">=", "<", "<=", "in")
SKILLS = ("SOUDURE", "ATEX", "MECA", "INSTRU", "ELEC")

# Condition fields -> value type
STR_FIELDS = ("kind", "section_id", "severity")
NUM_FIELDS = ("avg_pressure_bar", "max_pressure_bar", "min_pressure_bar",
              "avg_vibration_mm_s", "max_vibration_mm_s", "avg_temp_c",
              "avg_imbalance_pct", "max_imbalance_pct",
              "alert_vibration_mm_s")  # value carried by the alert itself (CEP4 intrusion)

# Solver variables: name -> (family, type, low, high, default).
# Defaults = the historical constants of pipeline_solver (behaviour unchanged without rule).
VARIABLES = {
    # objective weights
    "emergency_priority": ("poids", "int", 1, 10, 5),
    "w_emergency_delay": ("poids", "float", 0.0, 1000.0, 100.0),
    "w_tardiness": ("poids", "float", 0.0, 100.0, 10.0),
    "w_tech_change": ("poids", "float", 0.0, 50.0, 6.0),
    "w_defer": ("poids", "float", 0.0, 200.0, 40.0),
    # resources of the urgent work order (crew / duration default to the alert's own)
    "crew": ("ressources", "int", 1, 4, None),
    "duration": ("ressources", "int", 1, 12, None),
    "extra_skills": ("ressources", "skills", None, None, []),
    # planning policy
    "due_margin_slots": ("politique", "int", 0, 12, 2),
    "defer_max_priority": ("politique", "int", 0, 3, 1),
    "isolate_section": ("politique", "bool", None, None, True),
}
SEVERITIES = ("CRITICAL", "HIGH", "WARNING")
# Variables handed to the solver (the others reshape the urgent work order itself).
SOLVER_VARIABLES = ("emergency_priority", "w_emergency_delay", "w_tardiness", "w_tech_change",
                    "w_defer", "due_margin_slots", "defer_max_priority", "isolate_section")
DEFAULTS = {k: v[4] for k, v in VARIABLES.items() if k in SOLVER_VARIABLES}


def _check_value(name, value):
    """Return the validated (and normalised) value of one variable or raise ValueError."""
    spec = VARIABLES.get(name)
    if spec is None:
        raise ValueError("unknown variable: %s" % name)
    _, typ, lo, hi, _ = spec
    if typ == "bool":
        if not isinstance(value, bool):
            raise ValueError("%s must be a boolean" % name)
        return value
    if typ == "skills":
        if (not isinstance(value, list) or len(value) > len(SKILLS)
                or any(s not in SKILLS for s in value)):
            raise ValueError("%s must be a list of known skills" % name)
        return sorted(set(value))
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("%s must be a number" % name)
    if typ == "int":
        if value != int(value):
            raise ValueError("%s must be an integer" % name)
        value = int(value)
    else:
        value = float(value)
    if not (lo <= value <= hi):
        raise ValueError("%s out of range [%s, %s]" % (name, lo, hi))
    return value


def clamp_params(params):
    """Validate solver parameters; unknown or out-of-range values are rejected."""
    out = dict(DEFAULTS)
    for k, v in (params or {}).items():
        if k not in SOLVER_VARIABLES:
            raise ValueError("unknown solver parameter: %s" % k)
        out[k] = _check_value(k, v)
    return out


def _check_condition(cond):
    if not isinstance(cond, list) or len(cond) != 3:
        raise ValueError("condition must be [field, operator, value]")
    field, op, value = cond
    if op not in OPS:
        raise ValueError("unknown operator: %s" % op)
    if field in NUM_FIELDS:
        if op == "in" or isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("numeric condition needs a number: %s" % field)
    elif field in STR_FIELDS:
        if op not in ("==", "!=", "in"):
            raise ValueError("text field %s accepts ==, != or in" % field)
        ok = (isinstance(value, list) and value and all(isinstance(x, str) for x in value)
              if op == "in" else isinstance(value, str))
        if not ok:
            raise ValueError("invalid value for %s" % field)
    else:
        raise ValueError("unknown field: %s" % field)
    return [field, op, value]


def load_rules(spec):
    """Validate the "rules" block of reference.json and return a normalised copy."""
    spec = spec or {}
    out = {}
    for sev in SEVERITIES:
        group = spec.get(sev) or {}
        defaults = {k: _check_value(k, v) for k, v in (group.get("defaults") or {}).items()}
        rules, seen = [], set()
        for r in group.get("rules") or []:
            rid = str(r.get("id", ""))
            if not rid or rid in seen:
                raise ValueError("rule id missing or duplicated: %r" % rid)
            seen.add(rid)
            then = {k: _check_value(k, v) for k, v in (r.get("then") or {}).items()}
            if not then:
                raise ValueError("rule %s assigns nothing" % rid)
            rules.append({"id": rid, "label": str(r.get("label", ""))[:120],
                          "if": [_check_condition(c) for c in (r.get("if") or [])],
                          "then": then})
        out[sev] = {"defaults": defaults, "rules": rules}
    return out


def _test(cond, context):
    field, op, expected = cond
    actual = context.get(field)
    if actual is None:
        return False
    if op == "==":
        return actual == expected
    if op == "!=":
        return actual != expected
    if op == "in":
        return actual in expected
    if op == ">":
        return actual > expected
    if op == ">=":
        return actual >= expected
    if op == "<":
        return actual < expected
    return actual <= expected


def evaluate(rules, severity, context, base=None):
    """Apply the rules of one criticity.

    rules    : result of load_rules()
    severity : CRITICAL | HIGH | WARNING
    context  : {"kind","section_id","severity", <rolling metrics>}
    base     : {"crew","duration"} of the alert's own work order

    Returns (params, fired): params holds every variable (solver ones + crew,
    duration, extra_skills), fired lists the matching rules.
    """
    base = base or {}
    params = {k: (list(v) if isinstance(v, list) else v) for k, v in DEFAULTS.items()}
    params["crew"] = int(base.get("crew", 1))
    params["duration"] = int(base.get("duration", 1))
    params["extra_skills"] = []
    group = (rules or {}).get(severity, {"defaults": {}, "rules": []})
    params.update(group["defaults"])
    fired = []
    for rule in group["rules"]:
        if not all(_test(c, context) for c in rule["if"]):
            continue
        for k, v in rule["then"].items():
            params[k] = sorted(set(params[k]) | set(v)) if k == "extra_skills" else v
        fired.append({"id": rule["id"], "label": rule["label"], "if": rule["if"],
                      "then": rule["then"],
                      "metrics": {c[0]: context[c[0]] for c in rule["if"] if c[0] in context}})
    return params, fired

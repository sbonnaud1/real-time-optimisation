"""Business rules (IF condition THEN variable = value) feeding the re-planning solver.

Pure module: no I/O, no Kafka, no CPLEX, so it can be unit-tested anywhere.

The rules live in data/reference.json ("rules"), grouped by criticity
(CRITICAL / HIGH / WARNING).  For one alert the engine
  1. starts from the global defaults (the historical solver constants),
  2. applies the "defaults" of the alert's criticity group,
  3. evaluates the group's rules in order; every rule whose condition holds
     assigns its variables, a later rule overriding an earlier one
     ("extra_skills" is the exception: skills accumulate).

A condition is one expression of the open-source `rule-engine` library
(https://github.com/zeroSteiner/rule-engine, BSD-3-Clause), for example
    kind == 'LEAK_CONFIRMED' and min_pressure_bar < 56
    kind in ['OVERPRESSURE', 'INTRUSION'] and avg_temp_c >= 30
It reads a context made of the alert (kind, section_id, severity) and of the
rolling metrics computed by Flink CEP8 over the last N readings of the section
(average / peak).  A condition that needs a metric which is not available
(no fresh CEP8 row) is simply false.

Security: the expression language of rule-engine is not Python (no import, no
attribute access, no code execution).  On top of it, only the fields listed
below exist (typed context: an unknown field or a type mismatch is rejected when
the rules are loaded), variables are allow-listed and range-checked, and an
expression is limited in length.  Rules come from the server-side reference file
only; the browser can neither read nor send rules.
"""
import re

import rule_engine

MAX_EXPR_LEN = 300
SKILLS = ("SOUDURE", "ATEX", "MECA", "INSTRU", "ELEC")

# Condition fields -> value type
STR_FIELDS = ("kind", "section_id", "severity")
NUM_FIELDS = ("avg_pressure_bar", "max_pressure_bar", "min_pressure_bar",
              "avg_vibration_mm_s", "max_vibration_mm_s", "avg_temp_c",
              "avg_imbalance_pct", "max_imbalance_pct",
              "alert_vibration_mm_s")  # value carried by the alert itself (CEP4 intrusion)
_TYPES = {**{f: rule_engine.DataType.STRING for f in STR_FIELDS},
          **{f: rule_engine.DataType.FLOAT for f in NUM_FIELDS}}
_CONTEXT = rule_engine.Context(type_resolver=rule_engine.type_resolver_from_dict(_TYPES))
# Dummy values used to dry-run an expression when the rules are loaded.
_SAMPLE = {**{f: "" for f in STR_FIELDS}, **{f: 0.0 for f in NUM_FIELDS}}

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


def _compile_condition(expr):
    """Parse one rule-engine expression and dry-run it; return the compiled Rule or raise ValueError."""
    if not isinstance(expr, str) or not expr.strip() or len(expr) > MAX_EXPR_LEN:
        raise ValueError("condition must be a text expression of at most %d characters" % MAX_EXPR_LEN)
    try:
        rule = rule_engine.Rule(expr, context=_CONTEXT)
        if not isinstance(rule.evaluate(_SAMPLE), bool):
            raise ValueError("condition must be a true/false expression: %s" % expr)
    except rule_engine.EngineError as exc:
        raise ValueError("invalid condition %r: %s" % (expr, exc))
    return rule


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
            expr = r.get("if", "true")
            rules.append({"id": rid, "label": str(r.get("label", ""))[:120],
                          "if": expr, "rule": _compile_condition(expr), "then": then})
        out[sev] = {"defaults": defaults, "rules": rules}
    return out


def _holds(rule, context):
    """True when the condition holds; false when a field it needs is missing (no fresh metric)."""
    known = {k: v for k, v in context.items() if k in _TYPES and v is not None}
    try:
        return bool(rule.matches(known))
    except rule_engine.EngineError:
        return False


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
        if not _holds(rule["rule"], context):
            continue
        for k, v in rule["then"].items():
            params[k] = sorted(set(params[k]) | set(v)) if k == "extra_skills" else v
        used = set(re.findall(r"[A-Za-z_]\w*", rule["if"]))
        fired.append({"id": rule["id"], "label": rule["label"], "if": rule["if"],
                      "then": rule["then"],
                      "metrics": {f: context[f] for f in NUM_FIELDS if f in used and f in context}})
    return params, fired

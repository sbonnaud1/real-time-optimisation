"""
Re-planning solver (IBM CPLEX Community Edition via docplex).

Context: a confirmed gas-leak emergency work order lands in the middle of the
day's preventive-maintenance plan.  The solver re-assigns technicians and
re-times the not-yet-started work orders around the emergency.

Model (compact, stays far below the Community Edition limit of 1000 variables
and 1000 constraints)
------------------------------------------------------------------------------
  a[w,t]   binary   technician t is assigned to work order w
  S[w]     integer  start slot of w
  b[w,v]   binary   w is scheduled before v (only for pairs sharing a tech)
  defer[w] binary   low-priority preventive WO postponed to another day
  tard[w]  >= 0     tardiness in slots
  dt[w]    >= 0     |start shift| versus the baseline plan

Hard constraints
  - crew size, skills (a technician must hold every required skill)
  - one task at a time per technician (disjunctive big-M)
  - technician availability (shift end, frozen/in-progress work)
  - the emergency starts as soon as possible once its crew has travelled
  - safety: no other work in the isolated leak section during the emergency
  - horizon: everything ends before the end of the shift (or is deferred)

Objective (minimise)
  priority-weighted tardiness + emergency start delay + technician changes
  + start shifts + travel + postponed work
"""
import math
import time

from docplex.mp.model import Model

BIG_M = 200
W_EMERGENCY_DELAY = 100.0
W_TARDINESS = 10.0
W_TECH_CHANGE = 6.0
W_SHIFT = 0.5
W_TRAVEL = 0.05
W_DEFER = 40.0
EMERGENCY_PRIORITY = 5


def _index(items):
    return {i["id"]: i for i in items}


def _distance_km(sections, a, b):
    return abs(sections[a]["km"] - sections[b]["km"])


def _travel_slots(sections, km_per_slot, base_section, target_section):
    km = _distance_km(sections, base_section, target_section)
    return int(math.ceil(km / float(km_per_slot))) if km > 0 else 0


def _validate(reference, emergency):
    """Reject malformed input early (fail securely, generic message upstream)."""
    plan = reference["plan"]
    sections = {s["id"] for s in reference["sections"]}
    if emergency.get("section_id") not in sections:
        raise ValueError("unknown section")
    for key in ("duration", "crew"):
        v = emergency.get(key)
        if not isinstance(v, int) or not (1 <= v <= 12):
            raise ValueError("invalid emergency " + key)
    if not emergency.get("skills"):
        raise ValueError("emergency requires skills")
    if not (0 <= plan["now_slot"] < plan["n_slots"]):
        raise ValueError("invalid now_slot")


def baseline_kpis(reference):
    """KPIs of the plan as it stood before the emergency."""
    plan = reference["plan"]
    tard = 0
    for wo in plan["work_orders"]:
        tard += max(0, wo["start"] + wo["duration"] - wo["due"]) * wo["priority"]
    return {"weighted_tardiness": tard}


def solve(reference, emergency, time_limit_s=20, params=None):
    """Return the re-planned schedule and its KPIs.

    reference : content of data/reference.json
    emergency : {"id","title","section_id","skills":[...],"crew":int,"duration":int}
    params    : optional solver inputs set by the business rules (console/rules.py):
                emergency_priority, w_emergency_delay, w_tardiness, w_tech_change,
                w_defer, due_margin_slots, defer_max_priority, isolate_section.
                Missing keys keep the historical constants (module level).
    """
    _validate(reference, emergency)
    p = {"emergency_priority": EMERGENCY_PRIORITY, "w_emergency_delay": W_EMERGENCY_DELAY,
         "w_tardiness": W_TARDINESS, "w_tech_change": W_TECH_CHANGE, "w_defer": W_DEFER,
         "due_margin_slots": 2, "defer_max_priority": 1, "isolate_section": True}
    unknown = set(params or {}) - set(p)
    if unknown:
        raise ValueError("unknown solver parameter")
    p.update(params or {})
    plan = reference["plan"]
    sections = _index(reference["sections"])
    techs = _index(reference["technicians"])
    now = plan["now_slot"]
    horizon = plan["n_slots"]
    kmps = plan["travel_km_per_slot"]
    inc_section = emergency["section_id"]

    # ── 1. Split the baseline plan: frozen / free ────────────────────────────
    frozen = []          # work already done or running outside the leak zone
    free = []            # work orders the solver may move
    busy_until = {t: techs[t]["shift"][0] for t in techs}
    busy_until = {t: max(now, v) for t, v in busy_until.items()}

    for wo in plan["work_orders"]:
        end = wo["start"] + wo["duration"]
        if wo["status"] == "DONE":
            frozen.append(wo)
            continue
        if wo["status"] == "IN_PROGRESS":
            if wo["section_id"] == inc_section and p["isolate_section"]:
                # Work in the gas zone is interrupted for safety; the remaining
                # part is re-planned after the leak has been repaired.
                rem = max(1, end - now)
                free.append(dict(wo, id=wo["id"], title=wo["title"] + " (reprise)",
                                 duration=rem, start=now, interrupted=True))
            else:
                frozen.append(wo)
                for t in wo["tech_ids"]:
                    busy_until[t] = max(busy_until[t], end)
            continue
        free.append(dict(wo, interrupted=False))

    emerg = {
        "id": emergency["id"], "title": emergency["title"],
        "section_id": inc_section, "skills": list(emergency["skills"]),
        "crew": emergency["crew"], "duration": emergency["duration"],
        "priority": p["emergency_priority"],
        "due": now + p["due_margin_slots"] + emergency["duration"],
        "status": "EMERGENCY", "tech_ids": [], "start": now, "interrupted": False,
    }
    wos = [emerg] + free
    ids = [w["id"] for w in wos]
    by_id = {w["id"]: w for w in wos}

    # ── 2. Eligibility and travel ────────────────────────────────────────────
    eligible = {}
    travel = {}
    for w in wos:
        eligible[w["id"]] = [
            t for t in techs
            if set(w["skills"]).issubset(set(techs[t]["skills"]))
        ]
        for t in techs:
            travel[(w["id"], t)] = _travel_slots(
                sections, kmps, techs[t]["base_section"], w["section_id"])
        if len(eligible[w["id"]]) < w["crew"]:
            raise ValueError("not enough qualified technicians for " + w["id"])

    m = Model(name="pipeline_replanning")

    a = {(w, t): m.binary_var(name="a_%s_%s" % (w, t))
         for w in ids for t in eligible[w]}
    S = {w: m.integer_var(lb=now, ub=horizon, name="S_%s" % w) for w in ids}
    defer = {w: m.binary_var(name="defer_%s" % w) for w in ids}
    tard = {w: m.continuous_var(lb=0, name="tard_%s" % w) for w in ids}
    dt = {w: m.continuous_var(lb=0, name="dt_%s" % w) for w in ids}

    def deff(w):
        """Effective duration = work + travel of the assigned crew."""
        return by_id[w]["duration"] + m.sum(
            travel[(w, t)] * a[(w, t)] for t in eligible[w])

    # ── 3. Crew, deferral, availability ──────────────────────────────────────
    for w in ids:
        wo = by_id[w]
        can_defer = (w != emerg["id"] and wo["priority"] <= p["defer_max_priority"])
        if can_defer:
            m.add_constraint(
                m.sum(a[(w, t)] for t in eligible[w]) == wo["crew"] * (1 - defer[w]),
                "crew_" + w)
        else:
            m.add_constraint(defer[w] == 0, "nodefer_" + w)
            m.add_constraint(m.sum(a[(w, t)] for t in eligible[w]) == wo["crew"],
                             "crew_" + w)
        for t in eligible[w]:
            # not before the technician is free
            m.add_constraint(S[w] >= busy_until[t] - BIG_M * (1 - a[(w, t)]),
                             "avail_%s_%s" % (w, t))
            # inside the technician's shift
            m.add_constraint(S[w] + deff(w) <= techs[t]["shift"][1] + BIG_M * (1 - a[(w, t)]),
                             "shift_%s_%s" % (w, t))
        # end of horizon unless postponed
        m.add_constraint(S[w] + deff(w) <= horizon + BIG_M * defer[w], "horizon_" + w)
        # tardiness
        m.add_constraint(tard[w] >= S[w] + deff(w) - wo["due"] - BIG_M * defer[w],
                         "tard_" + w)
        # start shift vs baseline
        m.add_constraint(dt[w] >= S[w] - wo["start"], "dtp_" + w)
        m.add_constraint(dt[w] >= wo["start"] - S[w], "dtm_" + w)

    # ── 4. One task at a time per technician ─────────────────────────────────
    b = {}
    for i, w1 in enumerate(ids):
        for w2 in ids[i + 1:]:
            common = [t for t in eligible[w1] if t in eligible[w2]]
            if not common:
                continue
            b[(w1, w2)] = m.binary_var(name="b_%s_%s" % (w1, w2))
            for t in common:
                slack = BIG_M * (2 - a[(w1, t)] - a[(w2, t)])
                m.add_constraint(S[w1] + deff(w1) <= S[w2] + BIG_M * (1 - b[(w1, w2)]) + slack,
                                 "ord1_%s_%s_%s" % (w1, w2, t))
                m.add_constraint(S[w2] + deff(w2) <= S[w1] + BIG_M * b[(w1, w2)] + slack,
                                 "ord2_%s_%s_%s" % (w1, w2, t))

    # ── 5. Emergency: ASAP + isolated leak section ───────────────────────────
    e = emerg["id"]
    for w in ids:
        if w == e:
            continue
        if p["isolate_section"] and by_id[w]["section_id"] == inc_section:
            # no other work in the isolated section until the repair is finished
            m.add_constraint(S[w] >= S[e] + deff(e) - BIG_M * defer[w], "safety_" + w)

    # ── 6. Objective ─────────────────────────────────────────────────────────
    changed = []
    for w in ids:
        if w == e:
            continue
        base = by_id[w]["tech_ids"]
        for t in base:
            if (w, t) in a:
                changed.append(1 - a[(w, t)])
    obj = (
        p["w_emergency_delay"] * (S[e] - now)
        + p["w_tardiness"] * m.sum(by_id[w]["priority"] * tard[w] for w in ids)
        + p["w_tech_change"] * m.sum(changed)
        + W_SHIFT * m.sum(dt[w] for w in ids if w != e)
        + W_TRAVEL * m.sum(
            _distance_km(sections, techs[t]["base_section"], by_id[w]["section_id"]) * a[(w, t)]
            for w in ids for t in eligible[w])
        + p["w_defer"] * m.sum(defer[w] for w in ids)
    )
    m.minimize(obj)

    m.parameters.timelimit = time_limit_s
    t0 = time.time()
    sol = m.solve(log_output=False)
    elapsed = time.time() - t0
    if sol is None:
        raise RuntimeError("no feasible re-plan")

    details = m.solve_details
    stats = m.get_statistics()

    # ── 7. Build the answer ──────────────────────────────────────────────────
    after = []
    for w in ids:
        wo = by_id[w]
        assigned = [t for t in eligible[w] if a[(w, t)].solution_value > 0.5]
        deferred = defer[w].solution_value > 0.5
        start = int(round(S[w].solution_value))
        tr = max([travel[(w, t)] for t in assigned], default=0)
        end = start + wo["duration"] + tr
        base_techs = wo["tech_ids"]
        after.append({
            "id": w, "title": wo["title"], "section_id": wo["section_id"],
            "priority": wo["priority"], "due": wo["due"],
            "status": "DEFERRED" if deferred else wo["status"],
            "tech_ids": [] if deferred else assigned,
            "start": None if deferred else start,
            "end": None if deferred else end,
            "work_slots": wo["duration"], "travel_slots": tr,
            "baseline_techs": base_techs,
            "baseline_start": None if w == e else by_id[w]["start"],
            "tech_changed": bool(base_techs) and set(base_techs) != set(assigned),
            "start_shift": 0 if (w == e or deferred) else start - wo["start"],
            "tardiness": 0 if deferred else max(0, end - wo["due"]),
            "interrupted": wo.get("interrupted", False),
        })

    frozen_out = [{
        "id": f["id"], "title": f["title"], "section_id": f["section_id"],
        "priority": f["priority"], "due": f["due"], "status": f["status"],
        "tech_ids": f["tech_ids"], "start": f["start"],
        "end": f["start"] + f["duration"], "frozen": True,
    } for f in frozen]

    kpis = {
        "emergency_start_slot": next(x["start"] for x in after if x["id"] == e),
        "emergency_delay_slots": int(round(S[e].solution_value)) - now,
        "tech_changes": sum(1 for x in after if x["tech_changed"]),
        "shifted_wos": sum(1 for x in after if x["start_shift"] != 0 and x["id"] != e),
        "deferred_wos": sum(1 for x in after if x["status"] == "DEFERRED"),
        "late_wos": sum(1 for x in after if x["tardiness"] > 0),
        "weighted_tardiness": sum(x["tardiness"] * x["priority"] for x in after),
        "baseline_weighted_tardiness": baseline_kpis(reference)["weighted_tardiness"],
        "objective": round(float(sol.objective_value), 2),
    }
    solver_info = {
        "engine": "IBM CPLEX Community Edition (docplex)",
        "status": str(details.status),
        "mip_gap": round(float(details.mip_relative_gap), 6),
        "nodes": int(details.nb_nodes_processed),
        "solve_time_s": round(elapsed, 3),
        "variables": stats.number_of_variables,
        "binary_variables": stats.number_of_binary_variables,
        "constraints": stats.number_of_constraints,
        "community_limit": "1000 variables / 1000 constraints",
    }
    return {
        "now_slot": now, "n_slots": horizon, "slot_minutes": plan["slot_minutes"],
        "day_start": plan["day_start"], "incident_section": inc_section,
        "frozen": frozen_out, "schedule": after, "kpis": kpis, "solver": solver_info,
        "params": dict(p),
    }

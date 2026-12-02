"use strict";
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const NS = "http://www.w3.org/2000/svg";
let selected = null, tab = "360", lastState = null, stateFilter = "ACTIVE";
const STAT_TABS = { CRITICAL: "Alarmes critiques", HIGH: "Alarmes Medium", WARNING: "Alarmes Avertissement" };
const STATE_LABEL = { NEW: "Nouvelle", ACKNOWLEDGED: "Acquittée", IN_PROGRESS: "En cours", CLOSED: "Clôturée" };
// The OT number is only shown once someone is on site (IN_PROGRESS) or the alert is closed.
const woShown = (a) => a.state === "IN_PROGRESS" || a.state === "CLOSED";
const woLabel = (a) => (woShown(a) ? a.wo_id : "OT en attente");
const stateOk = (a) => {
  if (stateFilter === "ALL") return true;
  if (stateFilter === "ACTIVE") return a.state !== "CLOSED";
  const inPlan = usesActionsMenu(a) && Object.keys(actionsDone(a)).length > 0 && !a.solved && !a.applied;
  if (stateFilter === "UNSOLVED") return !a.solved && !a.rule_applied && !inPlan && a.state !== "CLOSED";
  if (stateFilter === "RULE_APPLIED") return a.rule_applied && !inPlan && a.state !== "CLOSED";
  if (stateFilter === "IN_PLAN") return inPlan && a.state !== "CLOSED";
  if (stateFilter === "SOLVED") return a.solved && !a.applied && a.state !== "CLOSED";
  if (stateFilter === "APPLIED") return a.applied && a.state !== "CLOSED";
  if (stateFilter === "CLOSED") return a.state === "CLOSED";
  return a.state === stateFilter;
};

function decisionTag(a) {
  if (a.state === "CLOSED") return `<span class="tag st CLOSED">Clôturée</span>`;
  if (usesActionsMenu(a) && Object.keys(actionsDone(a)).length) {
    if (a.applied) return `<span class="tag ok">✓ Plan appliqué</span>`;
    if (a.solved) return `<span class="tag st solved">⚡ Plan calculé</span>`;
    return `<span class="tag st opt">Plan en cours</span>`;
  }
  if (a.rule_applied) return `<span class="tag ok">✓ Consigne appliquée</span>`;
  if (a.applied) return `<span class="tag ok">✓ Plan appliqué</span>`;
  if (a.solved) return `<span class="tag st solved">⚡ Plan calculé</span>`;
  if (a.emergency || a.severity === "CRITICAL") return `<span class="tag st req">Plan Urgence</span>`;
  if (a.kind === "OVERPRESSURE" || a.kind === "INTRUSION" || a.severity === "HIGH") return `<span class="tag st opt">Consigne à choisir</span>`;
  return `<span class="tag st opt">À optimiser</span>`;
}

async function api(path, method = "GET", payload = null) {
  const opts = { method, headers: { Accept: "application/json" } };
  if (payload) { opts.headers["Content-Type"] = "application/json"; opts.body = JSON.stringify(payload); }
  const r = await fetch(path, opts);
  let body = null;
  try { body = await r.json(); } catch (e) { /* non-JSON */ }
  if (!r.ok) throw new Error((body && body.error) || "erreur " + r.status);
  return body;
}
const hhmm = (epoch) => new Date(epoch * 1000).toLocaleTimeString("fr-FR");
function slotLabel(ref, slot) {
  const [h, m] = ref.day_start.split(":").map(Number);
  const t = h * 60 + m + slot * ref.slot_minutes;
  return String(Math.floor(t / 60) % 24).padStart(2, "0") + ":" + String(t % 60).padStart(2, "0");
}

// ── Alert list + header ─────────────────────────────────────────────────────
function renderState(s) {
  lastState = s;
  $("pipeName").textContent = s.pipeline || "";
  const pill = $("simPill");
  pill.textContent = "Simulateur : " + (!s.sim.available ? "indisponible" : s.sim.running ? "en cours" : "arrêté");
  pill.className = "pill" + (s.sim.running ? " on" : "");
  $("bStart").disabled = !s.sim.available; $("bStop").disabled = !s.sim.available;
  const box = $("alerts");
  const shown = s.alerts.filter(stateOk);
  if (!shown.length) {
    box.innerHTML = '<div class="empty">' + (s.alerts.length ? "Aucune alerte pour ce filtre." : "Aucune alerte. Cliquez sur Start pour lancer le simulateur.") + "</div>";
  } else {
    box.innerHTML = shown.map((a) =>
      `<div class="alert ${esc(a.severity)}${a.id === selected ? " sel" : ""}" data-id="${esc(a.id)}">
        <div style="display:flex;align-items:center;gap:4px;flex-wrap:wrap">
          <span class="tag ${esc(a.severity)}">${esc(a.severity)}</span>
          ${decisionTag(a)}
          <span class="t" style="margin-left:2px">${esc(a.title)}</span>
        </div>
        <div class="m" style="margin-top:2px">${esc(a.section_id)} · ${esc(a.section_name)} · ${hhmm(a.received_at)} · ${esc(woLabel(a))}</div>
        <div class="m">${esc(a.summary)}</div></div>`).join("");
    box.querySelectorAll(".alert").forEach((el) => el.addEventListener("click", () => select(el.dataset.id)));
  }
  const woOwner = (g) => s.alerts.find((x) => x.wo_id === g.wo_id);
  $("gmao").innerHTML = s.gmao.length ? s.gmao.map((g) =>
    `<div><b>${esc(g.event)}</b> ${esc(woOwner(g) ? woLabel(woOwner(g)) : g.wo_id)} ${esc(g.title || (g.operator_id ? "par " + g.operator_id : ""))} ${g.tech_ids ? "→ " + esc(g.tech_ids.join(", ")) : ""}</div>`).join("") : "-";
  if (STAT_TABS[tab]) renderStats();
}

// ── Statistics tabs (Flink CEP7: alarms over the last N seconds) ─────────────
function renderStats() {
  const st = lastState && lastState.stats;
  const rows = (st && st.severities && st.severities[tab]) || [];
  const total = rows.reduce((n, r) => n + r.alarms, 0);
  const maxSec = rows.reduce((n, r) => Math.max(n, r.sections), 0);
  $("view").innerHTML = `<div class="panel" style="margin:12px"><h2>${esc(STAT_TABS[tab])} — ${st ? esc(st.window_s) : "?"} dernières secondes</h2><div class="body">
    <div class="grid3">
      <div class="kpi"><b>${total}</b><span>alarmes sur ${st ? esc(st.window_s) : "?"} s</span></div>
      <div class="kpi"><b>${maxSec}</b><span>tronçons concernés (max par type)</span></div>
      <div class="kpi"><b>${rows.filter((r) => r.alarms > 0).length}</b><span>types actifs</span></div>
    </div>
    <table style="margin-top:12px"><tr><th>Type d'alarme</th><th>Alarmes</th><th>Tronçons</th><th>Dernier calcul Flink</th></tr>
      ${rows.map((r) => `<tr><td><span class="tag ${esc(tab)}">${esc(r.alarm_type)}</span></td><td>${r.alarms}</td><td>${r.sections}</td><td>${r.age === null ? "-" : "il y a " + Math.round(r.age) + " s"}</td></tr>`).join("")}</table>
    <p class="note" style="margin-top:8px">Calculé par le job Flink cep7-alarm-stats (fenêtre glissante de N secondes, rafraîchie toutes les 10 s ; N = alarm_stats_window_s dans reference.json). Aucune alarme dans la fenêtre = 0.</p>
  </div></div>`;
}

async function refresh() {
  try { renderState(await api("/api/state")); } catch (e) { /* transient */ }
}

async function select(id) {
  selected = id; tab = "360";
  setTabs();
  if (lastState) renderState(lastState);
  await showView();
}

function setTabs() {
  $("tab360").className = tab === "360" ? "act" : "";
  $("tabSolver").className = tab === "solver" ? "act" : "";
  $("tabUseCases").className = tab === "usecases" ? "act" : "";
  $("tabAlarms").className = tab === "alarms" ? "act" : "";
  $("tabEvents").className = tab === "events" ? "act" : "";
  $("tabArch").className = tab === "arch" ? "act" : "";
  $("tabSources").className = tab === "sources" ? "act" : "";
  $("tabDecisions").className = tab === "decisions" ? "act" : "";
  for (const sev of Object.keys(STAT_TABS)) $("tab" + sev).className = tab === sev ? "act" : "";
}

async function showView() {
  const v = $("view");
  if (STAT_TABS[tab]) { renderStats(); return; }
  if (tab === "usecases") { renderUseCases(); return; }
  if (tab === "alarms") { renderAlarms(); return; }
  if (tab === "events") { renderEvents(); return; }
  if (tab === "arch") { renderArch(); return; }
  if (tab === "sources") { renderSources(); return; }
  if (tab === "decisions") { renderDecisions(); return; }
  if (!selected) { v.innerHTML = '<div class="empty">Sélectionnez une alerte.</div>'; return; }
  try {
    const data = await api("/api/alerts/" + encodeURIComponent(selected));
    if (tab === "360") render360(v, data); else renderSolver(v, data);
  } catch (e) { v.innerHTML = '<div class="empty">Alerte introuvable.</div>'; }
}

// ── 360 view ────────────────────────────────────────────────────────────────
function lineChart(series, key, label, unit, color, ref) {
  const W = 330, H = 120, P = 28;
  const pts = series.map((p) => [p.t, p[key]]);
  if (pts.length < 2) return `<div class="note">${esc(label)} : en attente de données</div>`;
  const xs = pts.map((p) => p[0]), ys = pts.map((p) => p[1]).concat(ref ? [ref] : []);
  let y0 = Math.min(...ys), y1 = Math.max(...ys); if (y1 - y0 < 0.5) { y0 -= 0.5; y1 += 0.5; }
  const x0 = Math.min(...xs), x1 = Math.max(...xs) || x0 + 1;
  const X = (v) => P + (v - x0) / (x1 - x0 || 1) * (W - P - 6), Y = (v) => H - 16 - (v - y0) / (y1 - y0) * (H - 28);
  const d = pts.map((p, i) => (i ? "L" : "M") + X(p[0]).toFixed(1) + " " + Y(p[1]).toFixed(1)).join(" ");
  const last = pts[pts.length - 1][1];
  return `<svg viewBox="0 0 ${W} ${H}" width="100%" role="img" aria-label="${esc(label)}">
    <text x="4" y="12" font-size="11" fill="#6f6f6f">${esc(label)} (${esc(unit)}) : <tspan font-weight="600" fill="#161616">${last.toFixed(1)}</tspan></text>
    ${ref ? `<line x1="${P}" x2="${W - 6}" y1="${Y(ref)}" y2="${Y(ref)}" stroke="#da1e28" stroke-dasharray="4 3"/><text x="${W - 6}" y="${Y(ref) - 3}" font-size="9" fill="#da1e28" text-anchor="end">MAOP ${ref}</text>` : ""}
    <path d="${d}" fill="none" stroke="${color}" stroke-width="1.6"/>
    <text x="2" y="${Y(y1) + 8}" font-size="9" fill="#6f6f6f">${y1.toFixed(0)}</text><text x="2" y="${Y(y0)}" font-size="9" fill="#6f6f6f">${y0.toFixed(0)}</text></svg>`;
}

const RULE_DEFAULTS = { emergency_priority: 5, w_emergency_delay: 100, w_tardiness: 10, w_tech_change: 6, w_defer: 40,
  due_margin_slots: 2, defer_max_priority: 1, isolate_section: true };
const VAR_LABEL = { emergency_priority: "Priorité de l'OT", w_emergency_delay: "Poids retard urgence", w_tardiness: "Poids retard OT",
  w_tech_change: "Poids changement d'équipe", w_defer: "Poids report", crew: "Équipe", duration: "Durée (créneaux)",
  extra_skills: "Compétences ajoutées", due_margin_slots: "Marge d'échéance", defer_max_priority: "Seuil de report",
  isolate_section: "Isolation de section" };
const METRIC_LABEL = { avg_pressure_bar: "pression moy.", max_pressure_bar: "pression max", min_pressure_bar: "pression min",
  avg_vibration_mm_s: "vibration moy.", max_vibration_mm_s: "vibration max", avg_temp_c: "température moy.",
  avg_imbalance_pct: "déséquilibre moy. %", max_imbalance_pct: "déséquilibre max %",
  alert_vibration_mm_s: "vibration de l'alerte" };
const fmtVal = (x) => Array.isArray(x) ? (x.length ? x.join("+") : "aucune") : (typeof x === "boolean" ? (x ? "oui" : "non") : x);

function rulesPanel(r) {
  if (!r) return "";
  const m = r.metrics || {}, keys = Object.keys(m);
  const eff = Object.keys(r.params || {}).filter((k) => k in VAR_LABEL && (k in RULE_DEFAULTS ? RULE_DEFAULTS[k] !== r.params[k] : false));
  return `<div class="panel" style="margin-top:12px"><h2>Moyenne et pic sur ${esc(r.rolling_n)} dernières mesures</h2><div class="body">
    ${keys.length ? "<table>" + keys.map((k) => `<tr><td>${esc(METRIC_LABEL[k] || k)}</td><td>${esc(m[k])}</td></tr>`).join("") + "</table>"
      : '<span class="note">Métriques Flink indisponibles (pipe_rolling_stats) : seules les règles sur la nature de l\'alerte s\'appliquent.</span>'}
    ${(r.fired || []).length ? "<table>" + r.fired.map((f) => `<tr><td><b>${esc(f.id)}</b></td><td>${esc(f.label)}</td>
      <td>${esc(f.if.map((c) => c.join(" ")).join(" ET "))}</td><td>${esc(Object.entries(f.then).map(([k, x]) => (VAR_LABEL[k] || k) + " = " + fmtVal(x)).join(", "))}</td></tr>`).join("") + "</table>"
      : '<p class="note">Aucune règle déclenchée : variables du solveur par défaut.</p>'}
    ${eff.length ? `<p class="note">Variables modifiées : ${eff.map((k) => esc(VAR_LABEL[k]) + " " + esc(fmtVal(RULE_DEFAULTS[k])) + " → <b>" + esc(fmtVal(r.params[k])) + "</b>").join(" · ")}</p>` : ""}
  </div></div>`;
}

// Menu ACTIONS (cas d'usage 3) : utilisé pour toutes les alertes hors surpression / intrusion.
const OPERATOR_ACTIONS = [
  { n: "1", label: "Fermeture sous 50 ms des vannes encadrantes V41/V43" },
  { n: "2", label: "Autorisation de délestage des tâches préventives P0-P2 (R-H2/R-C1) et acquittement de l'alerte" },
  { n: "3", label: "Activation de la boucle de contournement (déverrouille le solveur)" },
  { n: "4", label: "Intervention Opérateur" },
];
const usesActionsMenu = (a) => !!a && a.kind !== "OVERPRESSURE" && a.kind !== "INTRUSION";
const actionsDone = (a) => (a && a.custom_rule && a.custom_rule.rule_id === "OPERATOR_ACTIONS" && a.custom_rule.params) || {};
// Le bouton SOLVEUR n'est actif que si l'action 3 a été appliquée.
const solverEnabled = (a) => !usesActionsMenu(a) || "Action 3" in actionsDone(a);
// Le bouton CLORE n'est actif que si les 4 actions ont été accomplies.
const closeEnabled = (a) => !usesActionsMenu(a) || OPERATOR_ACTIONS.every((x) => ("Action " + x.n) in actionsDone(a));

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function reflexRulePanel(a, s, o) {
  if (!a) return "";
  const isApplied = !!a.rule_applied && !!a.custom_rule && !usesActionsMenu(a);
  const cr = a.custom_rule || {};

  if (isApplied) {
    const p = cr.params || {};
    const paramEntries = Object.entries(p).map(([k, v]) => `<li><b>${esc(k)}</b> : ${esc(v)}</li>`).join("");
    return `
      <div class="panel" style="margin-top:12px;border-left:4px solid var(--green)">
        <h2>Consigne réflexe appliquée (sans solveur)</h2>
        <div class="body">
          <div style="display:flex;align-items:center;gap:8px;margin-bottom:8px">
            <span class="tag ok">✓ Consigne appliquée</span>
            <b>${esc(cr.rule_name || cr.rule_id)}</b>
          </div>
          <p class="note" style="margin:0 0 6px">Appliquée à ${hhmm(cr.applied_at)} par <b>${esc(cr.operator_id || "Opérateur")}</b></p>
          ${paramEntries ? `<ul style="margin:4px 0 8px 18px;padding:0;font-size:13px">${paramEntries}</ul>` : ""}
          ${cr.comment ? `<p style="font-size:13px;margin:4px 0;background:#f4f4f4;padding:6px 10px;border-radius:4px"><em>« ${esc(cr.comment)} »</em></p>` : ""}
          <button id="btnReopenRule" class="sec" style="margin-top:8px;font-size:12px;padding:4px 10px">Modifier / Nouvelle consigne</button>
        </div>
      </div>
    `;
  }

  if (a.kind === "OVERPRESSURE") {
    const defaultP = (s.maop_bar ? (s.maop_bar - 4).toFixed(1) : "62.0");
    return `
      <div class="panel" style="margin-top:12px;border-left:4px solid var(--orange)">
        <h2>Consigne réflexe hydraulique (sans solveur)</h2>
        <div class="body">
          <p class="note" style="margin-top:0">Action directe SCADA pour réguler la pression sur <b>${esc(s.id)}</b> sans réordonnancer les tournées techniciens.</p>
          <div style="display:flex;flex-direction:column;gap:8px">
            <div>
              <label for="ruleSelect" style="font-size:12px;font-weight:600;display:block;margin-bottom:3px">Action réflexe :</label>
              <select id="ruleSelect" style="width:100%;padding:6px;font:inherit">
                <option value="REDUCE_COMPRESSION" data-name="Réduction régime compresseur amont">Réduire régime compresseur amont (-20% vitesse)</option>
                <option value="OPEN_RELIEF_VALVE" data-name="Ouverture vanne de délestage">Ouvrir vanne de délestage vers réseau secondaire</option>
                <option value="RESTRICT_BIOMETHANE" data-name="Bridage injection biométhane">Brider temporairement l'injection biométhane</option>
              </select>
            </div>
            <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px">
              <div>
                <label for="ruleTargetPressure" style="font-size:12px;font-weight:600;display:block;margin-bottom:3px">Pression cible (bar) :</label>
                <input id="ruleTargetPressure" type="number" step="0.5" value="${esc(defaultP)}" style="width:100%;padding:6px;font:inherit">
              </div>
              <div>
                <label for="ruleDuration" style="font-size:12px;font-weight:600;display:block;margin-bottom:3px">Durée consigne :</label>
                <select id="ruleDuration" style="width:100%;padding:6px;font:inherit">
                  <option value="30 min">30 minutes</option>
                  <option value="1 heure" selected>1 heure</option>
                  <option value="2 heures">2 heures</option>
                  <option value="4 heures">4 heures</option>
                </select>
              </div>
            </div>
            <div>
              <input id="ruleComment" maxlength="200" placeholder="Commentaire / Justification opérateur (facultatif)" style="width:100%;padding:6px;font:inherit">
            </div>
            <div>
              <button id="btnApplyRule" class="ok" style="width:100%">Appliquer la consigne hydraulique</button>
            </div>
          </div>
        </div>
      </div>
    `;
  }

  if (a.kind === "INTRUSION") {
    return `
      <div class="panel" style="margin-top:12px;border-left:4px solid var(--orange)">
        <h2>Consigne réflexe sécurité & vigilance (sans solveur)</h2>
        <div class="body">
          <p class="note" style="margin-top:0">Action immédiate de sûreté sur <b>${esc(s.id)}</b> (servitude / PK ${esc(s.km)}) sans mobiliser le solveur CPLEX.</p>
          <div style="display:flex;flex-direction:column;gap:8px">
            <div>
              <label for="ruleSelect" style="font-size:12px;font-weight:600;display:block;margin-bottom:3px">Mesure de sûreté :</label>
              <select id="ruleSelect" style="width:100%;padding:6px;font:inherit">
                <option value="SECURITY_SIREN" data-name="Déclenchement sirène & gyrophare">Déclencher sirène & flash gyrophare dissuasif sur site</option>
                <option value="DRONE_DISPATCH" data-name="Déploiement patrouille drone">Déployer patrouille drone autonome pour levée de doute</option>
                <option value="CALL_EMERGENCY_DICT" data-name="Alerte procédure DICT & Astreinte">Alerter astreinte surveillance & procédure DICT</option>
                <option value="RESTRICT_ACCESS" data-name="Isolement préventif tronçon">Fermeture télécommandée des vannes de sectionnement</option>
              </select>
            </div>
            <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px">
              <div>
                <label for="ruleSurveillanceDuration" style="font-size:12px;font-weight:600;display:block;margin-bottom:3px">Surveillance renforcée :</label>
                <select id="ruleSurveillanceDuration" style="width:100%;padding:6px;font:inherit">
                  <option value="1 heure" selected>1 heure</option>
                  <option value="2 heures">2 heures</option>
                  <option value="4 heures">4 heures</option>
                  <option value="8 heures">8 heures</option>
                </select>
              </div>
              <div>
                <label for="ruleVigilanceThreshold" style="font-size:12px;font-weight:600;display:block;margin-bottom:3px">Seuil de réactivité :</label>
                <select id="ruleVigilanceThreshold" style="width:100%;padding:6px;font:inherit">
                  <option value="Vibration > 2.0 mm/s" selected>Vibration &gt; 2.0 mm/s</option>
                  <option value="Vibration > 1.5 mm/s">Vibration &gt; 1.5 mm/s (haute sensibilité)</option>
                  <option value="Alerte visuelle IA">Alerte visuelle IA caméra</option>
                </select>
              </div>
            </div>
            <div>
              <input id="ruleComment" maxlength="200" placeholder="Commentaire / Contact astreinte (facultatif)" style="width:100%;padding:6px;font:inherit">
            </div>
            <div>
              <button id="btnApplyRule" class="ok" style="width:100%">Appliquer la consigne de sûreté</button>
            </div>
          </div>
        </div>
      </div>
    `;
  }

  const done = actionsDone(a);
  return `
    <div class="panel" style="margin-top:12px">
      <h2>ACTIONS</h2>
      <div class="body">
        <p class="note" style="margin-top:0">Choisissez une action puis exécutez-la. L'action 3 est nécessaire pour accéder au solveur CPLEX.</p>
        <div style="display:flex;flex-direction:column;gap:8px">
          <div>
            <label for="actSelect" style="font-size:12px;font-weight:600;display:block;margin-bottom:3px">Action :</label>
            <select id="actSelect" style="width:100%;padding:6px;font:inherit">
              <option value="">— Sélectionner une action —</option>
              ${OPERATOR_ACTIONS.map((x) => `<option value="${x.n}" ${("Action " + x.n) in done ? "disabled" : ""}>${("Action " + x.n) in done ? "✓ " : ""}${x.n}. ${esc(x.label)}</option>`).join("")}
            </select>
          </div>
          ${Object.keys(done).length ? `<ul style="margin:0 0 0 18px;padding:0;font-size:13px">${OPERATOR_ACTIONS.filter((x) => ("Action " + x.n) in done).map((x) => `<li><span class="tag ok">✓ faite</span> <b>${x.n}.</b> ${esc(x.label)}</li>`).join("")}</ul>` : ""}
          <div id="actStatus" class="note" role="status" aria-live="polite"></div>
          <div>
            <input id="actComment" maxlength="200" placeholder="Commentaire (facultatif)" style="width:100%;padding:6px;font:inherit">
          </div>
          <div>
            <button id="btnApplyActions" class="ok" style="width:100%">Exécuter l'action</button>
          </div>
        </div>
      </div>
    </div>
  `;
}

function render360(v, d) {
  const a = d.alert, s = d.section, o = d.operator || {}, wo = d.work_order;
  const imgNeeded = a.kind === "INTRUSION" || a.kind === "LEAK_CONFIRMED";
  v.innerHTML = `
  <div class="body">
    <div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap">
      <span class="tag ${esc(a.severity)}">${esc(a.severity)}</span><b style="font-size:16px">${esc(a.title)}</b>
      <span class="note">${esc(a.section_id)} · ${esc(a.summary)}</span><span style="flex:1"></span>
      ${decisionTag(a)}
      ${a.state !== "CLOSED" ? `<button class="lc ok" data-act="close" ${closeEnabled(a) ? "" : 'disabled title="Accomplir d\'abord les 4 actions du menu ACTIONS"'}>Clore</button>` : ""}
      <button id="goSolver" class="${a.emergency || a.severity === 'CRITICAL' ? "danger" : "sec"}" ${solverEnabled(a) ? "" : 'disabled title="Activer d\'abord l\'action 3 (boucle de contournement)"'}>⚡ Solveur CPLEX</button>
    </div>
    ${a.kind === "SENSOR_ANOMALY" ? '<p class="note" style="margin-top:8px">Anomalie d\'instrumentation : le capteur est suspect, pas forcément le gazoduc. Un capteur totalement muet n\'est pas détectable par ce motif (aucune fenêtre ne s\'ouvre).</p>' : ""}
    <div class="grid" style="margin-top:12px">
      <div>
        <div class="panel"><h2>Opérateur affecté</h2><div class="body">${!usesActionsMenu(a) || Object.keys(actionsDone(a)).length ? `<dl>
          <dt>Nom</dt><dd>${esc(o.name)}</dd><dt>Rôle</dt><dd>${esc(o.role)}</dd><dt>Zone</dt><dd>${esc(o.zone)}</dd>
          <dt>Tronçons</dt><dd>${esc((o.sections || []).join(", "))}</dd></dl>` : '<span class="note">Non affecté : un opérateur sera affecté dès qu\'une action du menu ACTIONS sera exécutée.</span>'}</div></div>
        <div class="panel" style="margin-top:12px"><h2>Ordre de travail GMAO</h2><div class="body">${a.state === "IN_PROGRESS" || a.state === "CLOSED" ? `<dl>
          <dt>N° OT</dt><dd><b>${esc(wo.wo_id)}</b> (${esc(wo.system)})</dd><dt>Priorité</dt><dd>${esc(wo.priority)}</dd>
          <dt>Statut</dt><dd>${esc(wo.status)}</dd><dt>Compétences</dt><dd>${esc(wo.skills.join(", "))}</dd>
          <dt>Équipe</dt><dd>${esc(wo.crew)} technicien(s) · ${esc(wo.duration * 0.5)} h</dd><dt>Alerte source</dt><dd>${esc(wo.source_alert)}</dd></dl>` : '<span class="note">Non renseigné : personne n\'est encore sur place. Il sera renseigné à la prise en charge de l\'intervention (état « En cours »).</span>'}</div></div>
        <div class="panel" style="margin-top:12px"><h2>Cycle de vie de l'alerte</h2><div class="body">
          <table>${(d.lifecycle || []).map((h) => `<tr><td>${hhmm(h.at)}</td><td>${esc(STATE_LABEL[h.state] || h.state)}</td><td>${esc(h.operator_id || "auto")}</td><td>${esc(h.comment)}</td></tr>`).join("")}</table>
          ${a.state !== "CLOSED" ? '<p><input id="lcComment" maxlength="200" placeholder="Commentaire (facultatif)" aria-label="Commentaire" style="width:100%;padding:6px"></p>' : ""}</div></div>
        ${reflexRulePanel(a, s, o)}
        ${rulesPanel(d.rules)}
        <div class="panel" style="margin-top:12px"><h2>Fiche tronçon</h2><div class="body"><dl>
          <dt>Nom</dt><dd>${esc(s.name)} (PK ${esc(s.km)})</dd><dt>Diamètre / matériau</dt><dd>DN${esc(s.diameter_mm)} · ${esc(s.material)}</dd>
          <dt>Mise en service</dt><dd>${esc(s.install_year)}</dd><dt>MAOP / nominal</dt><dd>${esc(s.maop_bar)} / ${esc(s.nominal_pressure_bar)} bar</dd>
          <dt>Caméra</dt><dd>${esc(s.camera_id)}</dd><dt>Dernière inspection</dt><dd>${esc(s.last_inspection)}</dd></dl></div></div>
      </div>
      <div>
        ${imgNeeded ? `<div class="panel"><h2>Vidéo-surveillance ${esc(s.camera_id)}</h2><div class="body">${a.kind === "LEAK_CONFIRMED"
          ? `<img class="cam" alt="Photo de la fuite de gaz sur le tronçon" src="/assets/leak_confirmed.jpg">`
          : `<img class="cam" alt="Image caméra synthétique" src="/api/alerts/${encodeURIComponent(a.id)}/image.svg">`}</div></div>` : ""}
        <div class="panel" style="margin-top:${imgNeeded ? 12 : 0}px"><h2>Séries temporelles ${esc(s.id)}</h2><div class="body">
          ${lineChart(d.series, "p", "Pression", "bar", "#0f62fe", s.maop_bar)}
          ${lineChart(d.series, "fi", "Débit entrée", "m³/h", "#198038")}
          ${lineChart(d.series, "v", "Vibration", "mm/s", "#8a3ffc")}
          ${lineChart(d.series, "T", "Température", "°C", "#ff832b")}</div></div>
        <div class="panel" style="margin-top:12px"><h2>Historique du tronçon</h2><div class="body">
          ${d.history.length ? "<table>" + d.history.map((h) => `<tr><td>${hhmm(h.received_at)}</td><td>${esc(h.kind)}</td><td>${esc(woLabel(h))}</td></tr>`).join("") + "</table>" : '<span class="note">Aucun événement antérieur</span>'}</div></div>
      </div>
    </div>
  </div>`;
  v.querySelectorAll("button.lc").forEach((b) => b.addEventListener("click", async () => {
    const c = $("lcComment");
    b.disabled = true;
    try {
      await api("/api/alerts/" + encodeURIComponent(a.id) + "/" + b.dataset.act, "POST", { comment: c ? c.value : "" });
      await showView(); refresh();
    } catch (e) { alert("Action impossible : " + e.message); b.disabled = false; }
  }));
  const btnApply = $("btnApplyRule");
  if (btnApply) {
    btnApply.addEventListener("click", async () => {
      const sel = $("ruleSelect");
      if (!sel) return;
      const opt = sel.options[sel.selectedIndex];
      const ruleId = sel.value;
      const ruleName = opt ? (opt.dataset.name || opt.text) : ruleId;
      const commentInput = $("ruleComment");
      const comment = commentInput ? commentInput.value.trim() : "";
      
      const params = {};
      const targetP = $("ruleTargetPressure");
      if (targetP) params["Pression cible"] = targetP.value + " bar";
      const dur = $("ruleDuration");
      if (dur) params["Durée"] = dur.value;
      const sDur = $("ruleSurveillanceDuration");
      if (sDur) params["Durée surveillance"] = sDur.value;
      const vThresh = $("ruleVigilanceThreshold");
      if (vThresh) params["Seuil de vigilance"] = vThresh.value;

      btnApply.disabled = true;
      try {
        await api("/api/alerts/" + encodeURIComponent(a.id) + "/apply_rule", "POST", {
          rule_id: ruleId,
          rule_name: ruleName,
          params: params,
          operator_id: o.name || "Opérateur",
          comment: comment
        });
        await showView();
        refresh();
      } catch (e) {
        alert("Impossible d'appliquer la consigne : " + e.message);
        btnApply.disabled = false;
      }
    });
  }
  const btnActions = $("btnApplyActions");
  if (btnActions) {
    btnActions.addEventListener("click", async () => {
      const sel = $("actSelect").value;
      const chosen = sel ? [sel] : [];
      if (!chosen.length) { $("actStatus").textContent = "Sélectionnez une action."; return; }
      btnActions.disabled = true;
      const st = $("actStatus");
      try {
        if (chosen.includes("1")) {
          st.textContent = "⏳ Fermeture des vannes V41/V43 en cours…";
          await sleep(2000);
          st.textContent = "✓ Vannes V41/V43 fermées.";
        }
        if (chosen.includes("2") && a.state === "NEW") {
          await api("/api/alerts/" + encodeURIComponent(a.id) + "/ack", "POST", { comment: "Délestage P0-P2 autorisé" });
        }
        const params = Object.assign({}, actionsDone(a));
        chosen.forEach((n) => { params["Action " + n] = OPERATOR_ACTIONS[Number(n) - 1].label; });
        await api("/api/alerts/" + encodeURIComponent(a.id) + "/apply_rule", "POST", {
          rule_id: "OPERATOR_ACTIONS",
          rule_name: "ACTIONS " + chosen.join(", "),
          params: params,
          operator_id: o.name || "Opérateur",
          comment: ($("actComment").value || "").trim()
        });
        await showView();
        refresh();
      } catch (e) {
        alert("Impossible d'exécuter les actions : " + e.message);
        btnActions.disabled = false;
      }
    });
  }
  const btnReopen = $("btnReopenRule");
  if (btnReopen) {
    btnReopen.addEventListener("click", () => {
      a.rule_applied = false;
      render360(v, d);
    });
  }
  const g = $("goSolver");
  if (g) g.addEventListener("click", () => { tab = "solver"; setTabs(); showView(); });
}

// ── Solver tab ──────────────────────────────────────────────────────────────
function gantt(ref, techs, bars, title) {
  const n = ref.n_slots, rowH = 24, left = 150, W = 900, cw = (W - left - 10) / n, H = techs.length * rowH + 40;
  let s = `<svg viewBox="0 0 ${W} ${H}" width="100%" role="img" aria-label="${esc(title)}"><text x="4" y="14" font-size="12" font-weight="600">${esc(title)}</text>`;
  for (let i = 0; i <= n; i += 2) {
    const x = left + i * cw;
    s += `<line x1="${x}" x2="${x}" y1="22" y2="${H - 14}" stroke="#e0e0e0"/><text x="${x}" y="${H - 3}" font-size="9" fill="#6f6f6f" text-anchor="middle">${slotLabel(ref, i)}</text>`;
  }
  if (ref.now_slot != null) s += `<line x1="${left + ref.now_slot * cw}" x2="${left + ref.now_slot * cw}" y1="22" y2="${H - 14}" stroke="#da1e28" stroke-width="1.5"/>`;
  techs.forEach((t, r) => {
    const y = 26 + r * rowH;
    s += `<text x="4" y="${y + 15}" font-size="11">${esc(t.id)} ${esc(t.name)}</text>`;
  });
  bars.forEach((b) => b.tech_ids.forEach((tid) => {
    const r = techs.findIndex((t) => t.id === tid); if (r < 0 || b.start == null) return;
    const y = 26 + r * rowH, x = left + b.start * cw, w = Math.max(2, (b.end - b.start) * cw - 1);
    s += `<rect x="${x}" y="${y}" width="${w}" height="${rowH - 4}" fill="${b.color}" stroke="${b.stroke || "none"}" stroke-width="2"><title>${esc(b.id)} ${esc(b.label)} ${slotLabel(ref, b.start)}-${slotLabel(ref, b.end)}</title></rect>`;
    if (w > 34) s += `<text x="${x + 3}" y="${y + 14}" font-size="9" fill="#fff">${esc(b.id.replace("PM-", ""))}</text>`;
  }));
  return s + "</svg>";
}

function renderSolver(v, d) {
  const r = d.solver;
  if (!r) {
    const pr = (d.rules && d.rules.params) || {};
    const ot = `${esc(woShown(d.alert) ? d.work_order.wo_id : "en attente")}</b> (${esc(d.work_order.skills.concat(pr.extra_skills || []).join(" + "))}, ${esc(pr.crew || d.work_order.crew)} techniciens, ${esc((pr.duration || d.work_order.duration) * 0.5)} h)`;
    const intro = usesActionsMenu(d.alert)
      ? `<p>Le tronçon <b>${esc(d.alert.section_id)}</b> est isolé et la boucle de contournement est activée. Le solveur <b>IBM CPLEX Community Edition</b> calcule le <b>délestage</b> des tâches préventives P0-P2 (R-H2/R-C1) et le <b>re-routage</b> du gaz sur la boucle secondaire. Il libère l'équipe de l'OT <b>${ot} pour l'intervention, tout en limitant les décalages et les retards pondérés du plan existant. Ses variables d'entrée viennent des règles IF/THEN de la criticité ${esc(d.alert.severity)}.</p>`
      : `<p>L'OT <b>${ot} impacte le plan de maintenance déjà planifié. Le solveur <b>IBM CPLEX Community Edition</b> réaffecte les techniciens en minimisant les retards pondérés, les changements d'équipe et les décalages. Ses variables d'entrée viennent des règles IF/THEN de la criticité ${esc(d.alert.severity)}.</p>`;
    v.innerHTML = `<div class="body">${intro}
      ${rulesPanel(d.rules)}
      <button id="runSolver" class="danger">Lancer le solveur</button> <span id="solverMsg" class="note"></span></div>`;
    if (!solverEnabled(d.alert)) {
      $("runSolver").disabled = true;
      $("solverMsg").textContent = "Solveur verrouillé : activez d'abord l'action 3 (boucle de contournement) dans le menu ACTIONS.";
    }
    $("runSolver").addEventListener("click", async (ev) => {
      ev.target.disabled = true; $("solverMsg").textContent = "Optimisation CPLEX en cours...";
      try { await api("/api/alerts/" + encodeURIComponent(d.alert.id) + "/solve", "POST"); await showView(); refresh(); }
      catch (e) { $("solverMsg").textContent = "Solveur indisponible ou déjà en cours : " + e.message; ev.target.disabled = false; }
    });
    return;
  }
  const k = r.kpis, sv = r.solver, techs = r.technicians, em = r.emergency_id;
  const before = [], after = [];
  r.frozen.forEach((f) => { const b = { id: f.id, label: f.title, tech_ids: f.tech_ids, start: f.start, end: f.end, color: "#8d8d8d" }; before.push(b); after.push(b); });
  r.schedule.forEach((x) => {
    if (x.id !== em && x.baseline_start != null) before.push({ id: x.id, label: x.title, tech_ids: x.baseline_techs, start: x.baseline_start, end: x.baseline_start + x.work_slots, color: "#0f62fe" });
    if (x.status !== "DEFERRED") after.push({ id: x.id, label: x.title, tech_ids: x.tech_ids, start: x.start, end: x.end,
      color: x.id === em ? "#da1e28" : (x.tech_changed || x.start_shift ? "#ff832b" : "#0f62fe"), stroke: x.interrupted ? "#161616" : "" });
  });
  const deferred = r.schedule.filter((x) => x.status === "DEFERRED");
  const changed = r.schedule.filter((x) => x.id !== em && (x.tech_changed || x.start_shift));
  v.innerHTML = `<div class="body">
    <div class="grid3">
      <div class="kpi"><b>${esc(slotLabel(r, k.emergency_start_slot))}</b><span>Début de l'intervention d'urgence (retard ${esc(k.emergency_delay_slots * r.slot_minutes)} min)</span></div>
      <div class="kpi"><b>${esc(k.tech_changes)}</b><span>Changements de technicien</span></div>
      <div class="kpi"><b>${esc(k.shifted_wos)}</b><span>OT décalés · ${esc(k.deferred_wos)} reportés</span></div>
      <div class="kpi"><b>${esc(k.late_wos)}</b><span>OT en retard (retard pondéré ${esc(k.weighted_tardiness)}, avant : ${esc(k.baseline_weighted_tardiness)})</span></div>
    </div>
    <p class="note">Moteur ${esc(sv.engine)} · statut ${esc(sv.status)} · gap ${esc(sv.mip_gap)} · ${esc(sv.solve_time_s)} s · ${esc(sv.variables)} variables (${esc(sv.binary_variables)} binaires) · ${esc(sv.constraints)} contraintes · limite Community ${esc(sv.community_limit)}</p>
    ${rulesPanel(d.rules)}
    <div class="panel" style="margin-top:12px"><div class="body">${gantt(r, techs, before, "Plan initial (avant urgence)")}</div></div>
    <div class="panel" style="margin-top:12px"><div class="body">${gantt(r, techs, after, "Plan replanifié (CPLEX) - rouge : urgence, orange : modifié, gris : figé")}</div></div>
    <div class="panel" style="margin-top:12px"><h2>Modifications proposées</h2><div class="body"><table>
      <tr><th>OT</th><th>Intitulé</th><th>Avant</th><th>Après</th></tr>
      ${changed.map((x) => `<tr><td>${esc(x.id)}</td><td>${esc(x.title)}</td><td>${esc((x.baseline_techs || []).join("+"))} · ${slotLabel(r, x.baseline_start)}</td><td>${esc(x.tech_ids.join("+"))} · ${slotLabel(r, x.start)}</td></tr>`).join("")}
      ${deferred.map((x) => `<tr><td>${esc(x.id)}</td><td>${esc(x.title)}</td><td>${slotLabel(r, x.baseline_start)}</td><td><b>Reporté</b></td></tr>`).join("")}
      ${changed.length + deferred.length ? "" : '<tr><td colspan="4" class="note">Aucune modification du plan existant</td></tr>'}</table>
      <p><button id="apply" class="ok" ${d.alert.applied ? "disabled" : ""}>${d.alert.applied ? "Plan appliqué dans la GMAO" : "Appliquer dans la GMAO"}</button> <span id="applyMsg" class="note"></span></p></div></div>
  </div>`;
  $("apply").addEventListener("click", async (ev) => {
    ev.target.disabled = true;
    try { const res = await api("/api/alerts/" + encodeURIComponent(d.alert.id) + "/apply", "POST"); $("applyMsg").textContent = res.updated + " OT mis à jour (topic gmao_workorders)"; refresh(); }
    catch (e) { $("applyMsg").textContent = "Échec : " + e.message; ev.target.disabled = false; }
  });
}

// ── Architecture tab (static content, no data fetched) ──────────────────────
const archBand = (y, h, fill, stroke, title, sub) =>
  `<rect x="10" y="${y}" width="850" height="${h}" fill="${fill}" stroke="${stroke}"/>` +
  `<text x="22" y="${y + 26}" font-size="14" font-weight="600" fill="#161616">${title}</text>` +
  sub.map((t, i) => `<text x="22" y="${y + 46 + i * 15}" font-size="11" fill="#525252">${t}</text>`).join("");
const archBox = (x, y, w, h, title, lines) =>
  `<rect x="${x}" y="${y}" width="${w}" height="${h}" fill="#fff" stroke="#8d8d8d"/>` +
  `<text x="${x + 10}" y="${y + 20}" font-size="12.5" font-weight="600" fill="#161616">${title}</text>` +
  lines.map((t, i) => `<text x="${x + 10}" y="${y + 39 + i * 15}" font-size="11" fill="#393939">${t}</text>`).join("");
const archArrow = (x, y1, y2, label, both) =>
  `<line x1="${x}" y1="${y1}" x2="${x}" y2="${y2}" stroke="#525252" stroke-width="2" marker-end="url(#ah)"${both ? ' marker-start="url(#ah)"' : ""}/>` +
  `<text x="${x + 10}" y="${(y1 + y2) / 2 + 4}" font-size="11" fill="#525252">${label}</text>`;

const ARCH_SVG = `<svg viewBox="0 0 925 640" role="img" aria-labelledby="archT archD" style="width:100%;height:auto">
<title id="archT">Architecture en couches de la solution</title>
<desc id="archD">De bas en haut : sources, couche événementielle Kafka et Flink, règles IF/THEN, optimisation CPLEX, dashboard opérateur.</desc>
<defs><marker id="ah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0L10 5L0 10z" fill="#525252"/></marker></defs>
${archBand(10, 95, "#edf5ff", "#0f62fe", "DASHBOARD", ["Console opérateur", "Flask + waitress"])}
${archBox(160, 20, 685, 75, "Console opérateur : supervision et décision humaine", [
  "Alertes temps réel, vue 360° (courbes, image caméra), statistiques par criticité (CEP7)",
  "Cycle de vie NEW → ACKNOWLEDGED → IN_PROGRESS → CLOSED, ordres de travail GMAO simulés",
  "L'opérateur lance le solveur, relit le plan proposé, puis l'applique"])}
${archBand(135, 110, "#f6f2ff", "#8a3ffc", "OPTIMISATION", ["IBM CPLEX", "docplex, programme", "linéaire en nombres entiers"])}
${archBox(160, 145, 685, 90, "Re-planification sous contraintes", [
  "Insère l'ordre d'urgence dans le plan préventif du jour : affectation des techniciens et horaires",
  "CONTRAINTES DURES : compétences, un travail à la fois par technicien, disponibilités, section isolée",
  "OBJECTIF (minimiser) : retards pondérés + délai de démarrage de l'urgence + changements de technicien",
  "+ décalages d'horaire + déplacements + travaux préventifs reportés. Les poids viennent des règles"])}
${archBand(275, 110, "#fff8e1", "#b28600", "RÈGLES", ["Moteur IF/THEN", "par criticité", "(rules.py)"])}
${archBox(160, 285, 685, 90, "Règles IF/THEN par criticité : CRITICAL, HIGH, WARNING", [
  "ENTRÉES : type et criticité de l'alerte, vibration de l'alerte, métriques CEP8 (moyenne, pic, creux)",
  "SORTIES : variables du solveur, soit poids (urgence, retard, changement, report), ressources (équipe,",
  "durée, compétences) et politique (marge d'échéance, report maximal, isolement de la section)",
  "Exemple : INTRUSION et vibration ≥ 5 mm/s → équipe de 2 et section isolée (règle R-H3)"])}
${archBand(415, 130, "#defbe6", "#198038", "EDA", ["Architecture pilotée", "par les événements", "(Kafka + Flink)"])}
${archBox(160, 425, 230, 110, "Apache Kafka : le bus", [
  "Découple producteurs et consommateurs", "Journal durable et rejouable", "12 topics : mesures, alarmes,",
  "statistiques, ordres de travail,", "résultats du solveur"])}
${archBox(430, 425, 415, 110, "Apache Flink SQL : traitement continu (8 jobs)", [
  "CEP1-6 : fuite, déséquilibre, surpression, intrusion, capteur",
  "Fenêtres, jointures d'intervalle (caméra + vibration)",
  "CEP7 : statistiques d'alarmes par criticité",
  "CEP8 : moyenne, pic, creux sur les 10 dernières valeurs",
  "Lit des topics, écrit des topics"])}
<line x1="392" y1="480" x2="428" y2="480" stroke="#525252" stroke-width="2" marker-end="url(#ah)" marker-start="url(#ah)"/>
${archBand(575, 60, "#f4f4f4", "#8d8d8d", "SOURCES", ["Simulateur Python"])}
${archBox(160, 585, 685, 40, "Gazoduc fictif DN600 : 6 tronçons, simulateur Python", [])}
  "Mesures (pression, débit, température, vibration) et détections caméra, publiées dans Kafka"].slice(0, 1)).replace('y="' + (585 + 39) + '"', 'y="' + (585 + 34) + '"')}
${archArrow(275, 575, 545, "pipe_timeseries, pipe_video_events")}
${archArrow(275, 415, 385, "topics d'alarme et pipe_rolling_stats")}
${archArrow(275, 275, 245, "variables du solveur (poids, ressources, politique)")}
${archArrow(275, 135, 105, "plan re-planifié proposé")}
<path d="M860 57 H885 V545 H862" fill="none" stroke="#525252" stroke-width="2" stroke-dasharray="6 4" marker-end="url(#ah)"/>
<text transform="translate(906,300) rotate(90)" text-anchor="middle" font-size="11" fill="#525252">gmao_workorders, solver_results</text>
</svg>`;

const ARCH_PRINCIPLES = [
  ["Événementiel d'abord", "Chaque mesure et chaque détection est un événement publié dans Kafka. Les producteurs ne connaissent pas les consommateurs : on ajoute un job ou un consommateur sans toucher au reste. Kafka garde le journal et permet de rejouer."],
  ["Détecter n'est pas décider", "Flink détecte et agrège en continu, en quelques secondes. La console décide ce qu'on en fait. Les seuils de détection vivent dans un seul fichier, reference.json, lu par le SQL, le simulateur et la console."],
  ["Des règles explicites", "Les règles IF/THEN traduisent le contexte (criticité, type, métriques récentes) en variables du solveur. Elles sont lisibles, auditables et bornées. Elles restent côté serveur : le navigateur ne peut ni les lire ni en envoyer."],
  ["Optimiser sous contraintes", "CPLEX ne devine pas : il calcule un plan faisable et optimal. Les contraintes dures (compétences, sécurité, disponibilité) ne sont jamais violées ; les compromis (retard, changements, reports) sont pesés par les poids que fixent les règles."],
  ["L'humain garde la main", "Le solveur propose, l'opérateur relit puis applique. Chaque alerte suit un cycle de vie tracé, et chaque action est publiée dans Kafka pour la GMAO."],
  ["Robuste et sobre", "Un watchdog re-soumet les jobs Flink disparus. Sans métrique récente, les règles restent muettes et le solveur garde ses valeurs historiques. Aucun secret, validation des entrées, erreurs génériques côté client."],
];
const ARCH_FLOW = [
  "Une caméra détecte une personne dans l'emprise et la vibration du tronçon dépasse 4 mm/s : le job CEP4 publie l'alerte dans pipe_intrusion.",
  "La console consomme l'alerte, crée l'ordre de travail (criticité HIGH) et ajoute les métriques CEP8 du tronçon.",
  "Les règles s'évaluent : vibration de l'alerte ≥ 5 mm/s, donc R-H3 fixe une équipe de 2 et isole la section.",
  "L'opérateur lance le solveur : CPLEX re-planifie la journée avec ces variables et propose un plan.",
  "L'opérateur applique le plan : l'ordre de travail et le résultat du solveur repartent dans gmao_workorders et solver_results.",
];

// ── Catalog tab: Alarm types & Event dictionary ────────────────────────────
const ALARM_CATALOG = [
  {
    kind: "LEAK_CONFIRMED",
    sev: "CRITICAL",
    prio: "P0 (EM-9xxx)",
    job: "cep5-leak-confirmed",
    topic: "pipe_leak_confirmed",
    detection: "Fuite suspectée (CEP1) corrélée à une détection vidéo (GAS_CLOUD ou VEGETATION_DIEBACK) à ± 5 min.",
    rules: "R-C1 (chute < 56 bar), R-C2 (déséquilibre ≥ 3 %), R-C3 (vibration ≥ 3 mm/s)",
    impact: "Urgence absolue, équipe de 2 ou 3 (SOUDURE, ATEX), isolement de section, solveur CPLEX prioritaire."
  },
  {
    kind: "OVERPRESSURE",
    sev: "HIGH",
    prio: "P1 (WO-7xxx)",
    job: "cep3-overpressure",
    topic: "pipe_overpressure",
    detection: "Fenêtre TUMBLE 30 s : MIN(pression) > 80 bar (seuil PMS) sur au moins 3 mesures consécutives.",
    rules: "R-H1 (pression max ≥ 85 bar -> Prio 5 + ATEX), R-H2 (pression moy ≥ 80 bar -> reports permis)",
    impact: "Contrôle régulation & soupapes, équipe mécanique (MECA), durée 2 créneaux (1 h)."
  },
  {
    kind: "INTRUSION",
    sev: "HIGH",
    prio: "P1 (WO-7xxx)",
    job: "cep4-third-party-intrusion",
    topic: "pipe_intrusion",
    detection: "Détection vidéo PERSON / VEHICLE / EXCAVATOR (confiance ≥ 0.6) corrélée à vibration > 4 mm/s à ± 60 s.",
    rules: "R-H3 (vibration alerte alert_vibration_mm_s ≥ 5 mm/s -> équipe de 2 et section isolée)",
    impact: "Ronde sur emprise, vérification intégrité du tube, équipe mécanique (MECA)."
  },
  {
    kind: "LEAK_SUSPECTED",
    sev: "WARNING",
    prio: "P2 (WO-7xxx)",
    job: "cep1-rapid-pressure-drop",
    topic: "pipe_leak_suspected",
    detection: "MATCH_RECOGNIZE A B* C en 2 min : départ 40-70 bar, chute continue progressive ≥ 3 bar.",
    rules: "R-W1 (chute min < 57 bar -> Prio 4, délai resserré, marge 3)",
    impact: "Vérification instrumentation & chute de pression, équipe instrumentation (INSTRU)."
  },
  {
    kind: "FLOW_IMBALANCE",
    sev: "WARNING",
    prio: "P2 (WO-7xxx)",
    job: "cep2-flow-imbalance",
    topic: "pipe_flow_imbalance",
    detection: "Fenêtre TUMBLE 30 s : écart débit entrant / sortant > 8 % sur au moins 3 mesures.",
    rules: "Paramètres par défaut WARNING (priorité 3, marge 8, w_emergency_delay 20)",
    impact: "Contrôle du bilan matière et calibration débitmètres, équipe instrumentation (INSTRU)."
  },
  {
    kind: "SENSOR_ANOMALY",
    sev: "WARNING",
    prio: "P2 (WO-7xxx)",
    job: "cep6-sensor-anomaly",
    topic: "pipe_sensor_anomaly",
    detection: "Fenêtre TUMBLE 30 s (≥ 5 mesures). STUCK_PRESSURE (< 0.01 bar), VIBRATION_DRIFT (2.5-4 mm/s) ou TEMP_DRIFT (> 20 °C).",
    rules: "R-W3 (surpression récente max_pressure_bar ≥ 75 bar -> marge resserrée à 4)",
    impact: "Vérification capteur / dérive instrumentation, équipe instrumentation (INSTRU)."
  }
];

const EVENT_CATALOG = [
  {
    topic: "pipe_timeseries",
    source: "Simulateur Python",
    freq: "Toutes les 2 s / tronçon",
    desc: "Télémétrie brute SCADA : pression (bar), débit entrant/sortant (m³/h), température (°C), vibrations (mm/s)."
  },
  {
    topic: "pipe_video_events",
    source: "Simulateur (IA vision)",
    freq: "Événementiel + battement",
    desc: "Détections de caméras de surveillance sur emprise : PERSON, VEHICLE, EXCAVATOR, GAS_CLOUD, VEGETATION_DIEBACK, CLEAR."
  },
  {
    topic: "pipe_alarm_stats",
    source: "Flink CEP7 (cep7-alarm-stats)",
    freq: "Glissant 60 s (refresh 10 s)",
    desc: "Agrégation statistique des alarmes par sévérité et par type sur la fenêtre glissante. Alimente les onglets de stats."
  },
  {
    topic: "pipe_rolling_stats",
    source: "Flink CEP8 (cep8-rolling-stats)",
    freq: "À chaque mesure (10 valeurs)",
    desc: "Statistiques glissantes par tronçon : moyenne, pic et creux (pression, vibration, température, déséquilibre). Alimente les règles IF/THEN."
  },
  {
    topic: "gmao_workorders",
    source: "Console opérateur",
    freq: "Sur action / alerte / plan",
    desc: "Événements du cycle de vie GMAO : CREATED (nouvel ordre), ACKNOWLEDGED (pris en compte), IN_PROGRESS (intervention), CLOSED, ASSIGNED, REASSIGNED (replanification CPLEX)."
  },
  {
    topic: "solver_results",
    source: "Console opérateur (CPLEX)",
    freq: "À chaque solve",
    desc: "Publication du plan optimisé : variables du solveur (poids, ressources, règles déclenchées), KPIs, affectation des techniciens et créneaux horaires."
  }
];

function renderAlarms() {
  $("view").innerHTML = `<div class="body">
    <h2 style="margin:0 0 8px;padding:0;border:0">Catalogue des Alarmes Temps Réel</h2>
    <p class="note" style="margin-bottom:12px">Les 6 types d'alarmes détectés en continu par les jobs Flink SQL CEP et traités dans la console avec règles IF/THEN et solveur CPLEX.</p>
    <table>
      <thead>
        <tr>
          <th style="width:130px">Type / Sévérité</th>
          <th style="width:140px">Job CEP / Topic</th>
          <th>Condition de Détection Flink SQL</th>
          <th>Règles IF/THEN associées</th>
          <th>Impact GMAO & Solveur</th>
        </tr>
      </thead>
      <tbody>
        ${ALARM_CATALOG.map((a) => `
          <tr>
            <td>
              <div><b>${esc(a.kind)}</b></div>
              <span class="tag ${esc(a.sev)}">${esc(a.sev)}</span>
              <div class="note" style="margin-top:2px">${esc(a.prio)}</div>
            </td>
            <td>
              <code>${esc(a.job)}</code><br/>
              <span class="note">${esc(a.topic)}</span>
            </td>
            <td style="font-size:12px">${esc(a.detection)}</td>
            <td style="font-size:12px">${esc(a.rules)}</td>
            <td style="font-size:12px">${esc(a.impact)}</td>
          </tr>
        `).join("")}
      </tbody>
    </table>
  </div>`;
}

function renderEvents() {
  $("view").innerHTML = `<div class="body">
    <h2 style="margin:0 0 8px;padding:0;border:0">Dictionnaire des Événements & Topics Kafka</h2>
    <p class="note" style="margin-bottom:12px">Les 12 topics Kafka composant l'architecture événementielle (EDA) de la solution.</p>
    <table>
      <thead>
        <tr>
          <th style="width:180px">Topic Kafka</th>
          <th style="width:160px">Producteur / Source</th>
          <th style="width:150px">Fréquence / Déclencheur</th>
          <th>Description & Contenu</th>
        </tr>
      </thead>
      <tbody>
        ${EVENT_CATALOG.map((e) => `
          <tr>
            <td><code>${esc(e.topic)}</code></td>
            <td><b>${esc(e.source)}</b></td>
            <td class="note">${esc(e.freq)}</td>
            <td style="font-size:12px">${esc(e.desc)}</td>
          </tr>
        `).join("")}
      </tbody>
    </table>

    <h2 style="margin:24px 0 8px;padding:0;border:0">Cycle de Vie des Alertes & Événements GMAO</h2>
    <div class="grid">
      <div class="card">
        <h3>Cycle de Vie Alerte (Console)</h3>
        <p><b>NEW</b> : alerte créée dès réception du message CEP dans Kafka.<br/>
        <b>ACKNOWLEDGED</b> : acquittée par l'opérateur (prise en compte).<br/>
        <b>IN_PROGRESS</b> : équipe mobilisée, intervention en cours.<br/>
        <b>CLOSED</b> : incident résolu et consigné.</p>
      </div>
      <div class="card">
        <h3>Événements GMAO (gmao_workorders)</h3>
        <p><b>CREATED</b> : création de l'ordre d'intervention (EM-9xxx ou WO-7xxx).<br/>
        <b>ACKNOWLEDGED / IN_PROGRESS / CLOSED</b> : synchronisation du statut GMAO.<br/>
        <b>ASSIGNED / REASSIGNED</b> : affectation des techniciens et horaires optimisés par CPLEX.</p>
      </div>
    </div>
  </div>`;
}

// ── Use Cases tab: Target Use Cases matrix ─────────────────────────────────
const USE_CASES_DATA = [
  {
    id: "UC-1",
    title: "Équilibrage dynamique & Optimisation énergétique du Linepack",
    badge: "Énergie & Stockage",
    color: "#0f62fe",
    problem: "Pointe de consommation hivernale (chauffage + centrales électriques). Faire tourner les stations de compression en heures pleines entraîne d'importants surcoûts énergétiques.",
    eda: "Kafka agrège débits clients, températures météo et pressions. Flink calcule en continu le volume emmagasiné (Linepack) et projette une chute de pression critique à 4h (alerte LINEPACK_DEPLETION_RISK).",
    rules: "1. Respect strict du plafond MAOP (80 bar max sur les tronçons). 2. Exclusion automatique des compresseurs en maintenance sous 48h. 3. Transmission des tarifs horaires d'électricité au solveur.",
    optim: "CPLEX calcule le profil optimal de sur-compression en heures creuses (stockage tampon dans les canalisations, 18 % moins cher) pour absorber le pic de 19h sans rupture de livraison.",
    gain: "Réduction de 15 à 20 % de la facture électrique des stations de compression et garantie de pression aux points de livraison."
  },
  {
    id: "UC-2",
    title: "Injection de Gaz Verts & Contrôle Qualité (Biométhane / H₂ Blending)",
    badge: "Transition Écologique",
    color: "#198038",
    problem: "L'injection locale de biométhane agricole ou d'hydrogène fait varier le pouvoir calorifique (Indice de Wobbe) et risque d'endommager les brûleurs et turbines des industriels en aval.",
    eda: "Chromatographes IoT publiant toutes les 10 s dans Kafka. Flink détecte instantanément toute dérive de l'Indice de Wobbe (< 13.4 kWh/m³) ou dépassement de H₂ (> 5 %) sur 30 s (alerte GAS_QUALITY_DRIFT).",
    rules: "1. Réflexe de protection : consigne immédiate de bridage à 50 % du méthaniseur n°2. 2. Qualification de l'OT urgent avec compétences ATEX + GAZ_VERT. 3. Déclenchement de l'optimisation de mélange.",
    optim: "CPLEX ajuste l'ouverture des vannes de gaz naturel riche amont pour ré-enrichir le mélange sur la boucle, permettant de ré-autoriser 100 % de l'injection du producteur de gaz vert.",
    gain: "Zéro rejet de gaz vert, maintien strict des spécifications contractuelles clients et protection des équipements industriels."
  },
  {
    id: "UC-3",
    title: "Isolement automatique de Vannes & Re-routing des Flux Industriels",
    badge: "Sécurité & Continuité",
    color: "#da1e28",
    problem: "Une agression mécanique (pelleteuse) ou une rupture crée une fuite majeure. Isoler le tronçon coupe brutalement l'alimentation directe de la zone industrielle aval.",
    eda: "Flink CEP4/CEP5 corrèlent la détection vidéo et la chute de pression brutale (alerte LEAK_CONFIRMED, CRITICAL). Flink CEP8 fournit le débit de fuite et la pression résiduelle.",
    rules: "1. Sécurité : ordre de fermeture sous 50 ms des vannes encadrantes V41/V43. 2. Autorisation de délestage des tâches préventives P0-P2 (R-H2/R-C1) et acquittement de l'alerte. 3. Activation de la boucle de contournement : lance le solveur de délestage et de re-routage. 4. Intervention Opérateur.",
    optim: "Double optimisation CPLEX : 1. Dispatching prioritaire de l'équipe soudure/ATEX (modèle actuel). 2. Re-routing hydraulique du gaz sur la boucle secondaire et modulation des postes de détente.",
    gain: "Isolement sécurisé en quelques secondes et zéro coupure de fourniture pour les clients prioritaires."
  },
  {
    id: "UC-4",
    title: "Maintenance Prédictive & Diagnostic Capteurs Avancé (DAS / Acoustique)",
    badge: "Fiabilité des Actifs",
    color: "#8a3ffc",
    problem: "La corrosion interne, les micro-fissures et l'usure mécanique des compresseurs provoquent des pannes coûteuses si elles ne sont pas traitées avant l'avarie.",
    eda: "Fibre optique acoustique (DAS) et capteurs piézoélectriques. Flink agrège les spectres vibratoires et thermiques sur 1h et repère les signatures spectrales de dégradation précoce.",
    rules: "1. Si indice de dégradation > 75 %, conversion de l'inspection annuelle en OT préventif P1. 2. Ajustement des seuils de tolérance Flink sur le secteur en mode dégradé.",
    optim: "CPLEX intègre l'intervention dans le plan de tournée des 5 prochains jours en minimisant les temps de trajet par regroupement géographique des chantiers.",
    gain: "Disponibilité accrue des compresseurs, réduction des interventions d'urgence non planifiées et allongement de la durée de vie des canalisations."
  }
];

function renderUseCases() {
  $("view").innerHTML = `<div class="body">
    <h2 style="margin:0 0 8px;padding:0;border:0">Cas d'usage : Architecture EDA, Règles & Optimisation</h2>
    <p class="note" style="margin-bottom:14px">Déclinaison des cas d'usage métiers issus du document de cadrage (Gazoduc / Confluent Kafka, Apache Flink, Moteur de Règles & IBM CPLEX).</p>
    
    <div style="display:flex;flex-direction:column;gap:14px">
      ${USE_CASES_DATA.map((uc) => `
        <div class="card" style="border-left:4px solid ${uc.color}">
          <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:6px">
            <h3 style="margin:0">${esc(uc.id)} : ${esc(uc.title)}</h3>
            <span class="pill" style="background:${uc.color};font-size:11px">${esc(uc.badge)}</span>
          </div>
          <p style="margin-bottom:8px;color:#393939"><b>Problématique :</b> ${esc(uc.problem)}</p>
          
          <div class="grid" style="margin-bottom:8px">
            <div style="background:#f4f4f4;padding:8px 10px;border-radius:4px">
              <b style="color:#0f62fe">1. EDA (Kafka + Flink SQL)</b>
              <p style="font-size:12px;margin:4px 0 0">${esc(uc.eda)}</p>
            </div>
            <div style="background:#f4f4f4;padding:8px 10px;border-radius:4px">
              <b style="color:#b28600">2. Moteur de Règles (IF/THEN)</b>
              <p style="font-size:12px;margin:4px 0 0">${esc(uc.rules)}</p>
            </div>
          </div>

          <div class="grid">
            <div style="background:#f4f4f4;padding:8px 10px;border-radius:4px">
              <b style="color:#8a3ffc">3. Optimisation (IBM CPLEX)</b>
              <p style="font-size:12px;margin:4px 0 0">${esc(uc.optim)}</p>
            </div>
            <div style="background:#edf5ff;padding:8px 10px;border-radius:4px;border:1px dashed #0f62fe">
              <b style="color:#161616">Bénéfices Opérationnels & ROI</b>
              <p style="font-size:12px;margin:4px 0 0"><b>${esc(uc.gain)}</b></p>
            </div>
          </div>
        </div>
      `).join("")}
    </div>
  </div>`;
}

function renderArch() {
  $("view").innerHTML = `<div class="body">
    <h2 style="margin:0 0 8px;padding:0;border:0">Architecture en couches</h2>
    ${ARCH_SVG}
    <p class="note">Les données montent de la source vers l'opérateur ; les décisions de l'opérateur redescendent dans Kafka (flèche en pointillés).</p>
    <h2 style="margin:16px 0 8px;padding:0;border:0">Principes de la solution</h2>
    <div class="grid">${ARCH_PRINCIPLES.map(([t, p]) => `<div class="card"><h3>${esc(t)}</h3><p>${esc(p)}</p></div>`).join("")}</div>
    <h2 style="margin:16px 0 8px;padding:0;border:0">Exemple de bout en bout : une intrusion</h2>
    <ol class="flow">${ARCH_FLOW.map((s) => `<li>${esc(s)}</li>`).join("")}</ol>
    <p class="note">Démo : un seul broker Kafka, un seul TaskManager, état de la console en mémoire. Ce n'est pas un dimensionnement de production.</p>
  </div>`;
}
// ── Sources & Alarms tab: Categories, Decisions & Criteria ──────────────────
const DATA_SOURCES_CATEGORIES = [
  {
    category: "1. Télémétrie SCADA & Capteurs Physiques",
    badge: "Flux Continu (2s)",
    color: "#0f62fe",
    desc: "Mesures physiques continues remontées par les automates et capteurs le long du gazoduc DN600.",
    items: [
      { name: "Transmetteurs de Pression (P)", unit: "bar", desc: "Mesure de pression en continu (plage nominale 40-70 bar, seuil MAOP 80 bar). Détecte les chutes brutales et les surpressions." },
      { name: "Débitmètres Entrée / Sortie (Q)", unit: "m³/h", desc: "Mesures aux extrémités de chaque tronçon (nominal 12 000 m³/h). Permet le calcul du bilan matière et des déséquilibres." },
      { name: "Sondes de Température (T)", unit: "°C", desc: "Température du gaz et de la conduite (nominale ~14 °C). Détecte les dérives thermiques (> 20 °C) et refroidissements dus à une détente de fuite." },
      { name: "Capteurs de Vibrations Piézoélectriques", unit: "mm/s", desc: "Vibrations du tube (nominale < 1 mm/s). Détecte les chocs mécaniques d'engins (> 4 mm/s) et les dégradations lentes (2.5-4 mm/s)." }
    ]
  },
  {
    category: "2. Vision par Ordinateur & IA Edge (Caméras d'Emprise)",
    badge: "Événementiel + Battement",
    color: "#8a3ffc",
    desc: "Caméras optiques et infrarouges avec modèle d'inférence IA embarqué le long des tronçons (CAM-S01 à CAM-S06).",
    items: [
      { name: "Détection Nuage de Gaz (GAS_CLOUD)", unit: "Confiance ≥ 0.6", desc: "Imagerie optique/IR détectant la signature spectrale d'un panache de méthane. Corroboré avec CEP1 pour confirmer une fuite." },
      { name: "Dessèchement Végétal (VEGETATION_DIEBACK)", unit: "Confiance ≥ 0.6", desc: "Indice visuel de fuite souterraine par asphyxie racinaire (utilisé notamment sur S05). Corroboré avec CEP1." },
      { name: "Détection Engins & Intrusions", unit: "Classes EXCAVATOR, VEHICLE, PERSON", desc: "Détection d'engins de travaux ou personnes dans la bande de servitude. Corroboré avec les vibrations pour qualifier une agression tierce." },
      { name: "Battement de Vie (CLEAR)", unit: "Périodique", desc: "Signal de veille confirmant la disponibilité de la caméra en l'absence d'événement visuel suspect." }
    ]
  },
  {
    category: "3. Agrégats Temporels & Statistiques Flink CEP",
    badge: "Traitement Flux Flink",
    color: "#198038",
    desc: "Variables calculées en mémoire par Apache Flink pour nourrir les moteurs de règles et dashboards.",
    items: [
      { name: "Fenêtre Glissante Tronçon (CEP8)", unit: "10 dernières mesures (20s)", desc: "Moyennes, pics et creux (P_min, P_max, P_avg, Vib_max, Imbalance_avg). Entrées directes des règles IF/THEN." },
      { name: "Statistiques d'Alarmes (CEP7)", unit: "Fenêtre HOP 60s / pas 10s", desc: "Comptage des alarmes et des tronçons impactés par niveau de sévérité pour la supervision globale." }
    ]
  }
];

const ALARMS_DECISIONS_CATEGORIES = [
  {
    category: "A. SÉCURITÉ MAJEURE & INTÉGRITÉ DU TUBE",
    color: "#da1e28",
    alarms: [
      {
        type: "LEAK_CONFIRMED",
        sev: "CRITICAL",
        desc: "Rupture ou fuite de gaz majeure avérée sur le tronçon.",
        criteria: "1. Chute de pression continue ≥ 3 bar sur 2 min (CEP1)<br/>2. ET détection vidéo GAS_CLOUD ou VEGETATION_DIEBACK à ± 5 min (CEP5)<br/>3. R-C1 : P_min < 56 bar<br/>4. R-C2 : Déséquilibre débit moyen ≥ 3 %<br/>5. R-C3 : Pic vibration ≥ 3 mm/s",
        decisions: "1. Création ordre d'urgence P0 (EM-9xxx)<br/>2. Isolement immédiat de la section (fermeture vannes)<br/>3. Mobilisation équipe renforcée (3 techniciens SOUDURE + ATEX)<br/>4. Re-planification CPLEX obligatoire avec priorité absolue et délai d'urgence maximisé (w_emergency_delay = 200)<br/>5. Marge d'échéance resserrée à 1 créneau (30 min)"
      },
      {
        type: "INTRUSION",
        sev: "HIGH",
        desc: "Agression mécanique ou travaux non autorisés sur la bande de servitude.",
        criteria: "1. Détection caméra PERSON / VEHICLE / EXCAVATOR (confiance ≥ 0.6)<br/>2. ET pic de vibration > 4 mm/s à ± 60 s (CEP4)<br/>3. R-H3 : Vibration de l'alerte (alert_vibration_mm_s) ≥ 5 mm/s",
        decisions: "1. Création ordre de travail P1 (WO-7xxx, ronde mécanique)<br/>2. Si vibration alerte ≥ 5 mm/s (R-H3) : équipe portée à 2 techniciens et isolement préventif de la section<br/>3. Lancement du solveur CPLEX pour insérer la ronde de vérification sous 2h"
      }
    ]
  },
  {
    category: "B. HYDRAULIQUE & RÉGULATION DU RÉSEAU",
    color: "#ff832b",
    alarms: [
      {
        type: "OVERPRESSURE",
        sev: "HIGH",
        desc: "Montée en pression critique dépassant le seuil de sécurité MAOP (80 bar).",
        criteria: "1. Pression minimale sur fenêtre 30s > 80 bar (au moins 3 mesures) (CEP3)<br/>2. R-H1 : Pression max ≥ 85 bar<br/>3. R-H2 : Pression moyenne soutenue ≥ 80 bar",
        decisions: "1. Création ordre de travail P1 (WO-7xxx, contrôle régulation & soupapes)<br/>2. Si P_max ≥ 85 bar (R-H1) : priorité max (5), compétence ATEX exigée, w_emergency_delay = 120<br/>3. Si P_avg ≥ 80 bar (R-H2) : autorisation explicite pour CPLEX de délester/reporter les tâches P1-P2 (w_defer = 20)"
      },
      {
        type: "LEAK_SUSPECTED",
        sev: "WARNING",
        desc: "Dépressurisation anormale sans confirmation visuelle directe.",
        criteria: "1. Motif MATCH_RECOGNIZE : départ 40-70 bar, puis chute continue ≥ 3 bar en 2 min (CEP1)<br/>2. R-W1 : Chute minimale P_min < 57 bar",
        decisions: "1. Création ordre de travail P2 (WO-7xxx, vérification instrumentation/fuite)<br/>2. Si P_min < 57 bar (R-W1) : priorité rehaussée à 4, marge d'échéance resserrée à 3 créneaux, délai d'urgence renforcé"
      },
      {
        type: "FLOW_IMBALANCE",
        sev: "WARNING",
        desc: "Déséquilibre du bilan matière entre l'entrée et la sortie du tronçon.",
        criteria: "1. (Débit entrée - Débit sortie) / Débit entrée > 8 % sur fenêtre 30s (≥ 3 mesures) (CEP2)",
        decisions: "1. Création ordre de travail P2 (WO-7xxx, contrôle débitmètres et bilan)<br/>2. Paramètres solveur par défaut WARNING (priorité 3, marge souple de 8 créneaux, section non isolée)"
      }
    ]
  },
  {
    category: "C. INSTRUMENTATION & FIABILITÉ CAPTEURS",
    color: "#f1c21b",
    alarms: [
      {
        type: "SENSOR_ANOMALY",
        sev: "WARNING",
        desc: "Défaillance ou dérive d'un capteur sur le tronçon.",
        criteria: "1. Fenêtre 30s (≥ 5 mesures) (CEP6) :<br/>   - STUCK_PRESSURE : étendue max - min < 0.01 bar (capteur figé)<br/>   - VIBRATION_DRIFT : moyenne vibratoire entre 2.5 et 4 mm/s<br/>   - TEMP_DRIFT : température moyenne > 20 °C<br/>2. R-W3 : Surpression récente associée P_max ≥ 75 bar",
        decisions: "1. Création ordre de travail P2 (WO-7xxx, recalibration capteur / transmetteur)<br/>2. Si P_max ≥ 75 bar (R-W3) : marge resserrée à 4 créneaux pour éviter une dérive non mesurée lors d'une haute pression<br/>3. Re-planification CPLEX d'un technicien instrumentation (INSTRU) sans perturber les urgences P0/P1"
      }
    ]
  }
];

function renderSources() {
  $("view").innerHTML = `<div class="body">
    <h2 style="margin:0 0 8px;padding:0;border:0">Sources de Données & Télémétrie d'Entrée</h2>
    <p class="note" style="margin-bottom:14px">Inventaire structuré des flux de données ingérés en continu par Kafka et analysés par les jobs Flink SQL CEP.</p>

    <div style="display:flex;flex-direction:column;gap:14px">
      ${DATA_SOURCES_CATEGORIES.map((cat) => `
        <div class="card" style="border-left:4px solid ${cat.color}">
          <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:6px">
            <h3 style="margin:0">${esc(cat.category)}</h3>
            <span class="pill" style="background:${cat.color};font-size:11px">${esc(cat.badge)}</span>
          </div>
          <p style="margin-bottom:10px;font-size:13px;color:#525252">${esc(cat.desc)}</p>
          <table>
            <thead>
              <tr>
                <th style="width:220px">Grandeur / Mesure</th>
                <th style="width:140px">Unité / Format</th>
                <th>Rôle Métier & Analyse Flink</th>
              </tr>
            </thead>
            <tbody>
              ${cat.items.map((it) => `
                <tr>
                  <td><b>${esc(it.name)}</b></td>
                  <td><code>${esc(it.unit)}</code></td>
                  <td style="font-size:12px">${esc(it.desc)}</td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      `).join("")}
    </div>
  </div>`;
}

function renderDecisions() {
  $("view").innerHTML = `<div class="body">
    <h2 style="margin:0 0 8px;padding:0;border:0">Matrice des Décisions & Actions CPLEX</h2>
    <p class="note" style="margin-bottom:14px">Grille opérationnelle reliant chaque type d'alarme aux critères de détection Flink, aux règles IF/THEN et aux décisions d'intervention et d'optimisation CPLEX.</p>

    <div style="display:flex;flex-direction:column;gap:16px">
      ${ALARMS_DECISIONS_CATEGORIES.map((cat) => `
        <div class="card" style="border-left:4px solid ${cat.color}">
          <h3 style="margin:0 0 10px;color:${cat.color}">${esc(cat.category)}</h3>
          <table>
            <thead>
              <tr>
                <th style="width:140px">Alarme / Criticité</th>
                <th style="width:200px">Description & Contexte</th>
                <th style="width:260px">Critères de Détection & Règles</th>
                <th>Décisions Métier & Actions Solveur</th>
              </tr>
            </thead>
            <tbody>
              ${cat.alarms.map((al) => `
                <tr>
                  <td>
                    <b>${esc(al.type)}</b><br/>
                    <span class="tag ${esc(al.sev)}">${esc(al.sev)}</span>
                  </td>
                  <td style="font-size:12.5px">${esc(al.desc)}</td>
                  <td style="font-size:12px;line-height:1.4">${al.criteria}</td>
                  <td style="font-size:12px;line-height:1.4">${al.decisions}</td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      `).join("")}
    </div>
  </div>`;
}

// ── Controls ────────────────────────────────────────────────────────────────
$("stFilter").addEventListener("change", (e) => { stateFilter = e.target.value; if (lastState) renderState(lastState); });
$("tab360").addEventListener("click", () => { tab = "360"; setTabs(); showView(); });
$("tabSolver").addEventListener("click", () => { tab = "solver"; setTabs(); showView(); });
$("tabUseCases").addEventListener("click", () => { tab = "usecases"; setTabs(); showView(); });
$("tabAlarms").addEventListener("click", () => { tab = "alarms"; setTabs(); showView(); });
$("tabEvents").addEventListener("click", () => { tab = "events"; setTabs(); showView(); });
$("tabArch").addEventListener("click", () => { tab = "arch"; setTabs(); showView(); });
$("tabSources").addEventListener("click", () => { tab = "sources"; setTabs(); showView(); });
$("tabDecisions").addEventListener("click", () => { tab = "decisions"; setTabs(); showView(); });
for (const sev of Object.keys(STAT_TABS)) $("tab" + sev).addEventListener("click", () => { tab = sev; setTabs(); showView(); });
$("bStart").addEventListener("click", async () => { try { selected = null; await api("/api/sim/start", "POST"); } catch (e) { alert("Impossible de démarrer le simulateur"); } $("view").innerHTML = ""; refresh(); });
$("bStop").addEventListener("click", async () => { try { await api("/api/sim/stop", "POST"); } catch (e) { alert("Impossible d'arrêter le simulateur"); } refresh(); });
$("bReset").addEventListener("click", async () => { selected = null; await api("/api/reset", "POST"); $("view").innerHTML = '<div class="empty">Sélectionnez une alerte.</div>'; setTimeout(refresh, 500); });
refresh(); setInterval(refresh, 3000); setInterval(() => { if (selected && tab === "360") showView(); }, 6000);

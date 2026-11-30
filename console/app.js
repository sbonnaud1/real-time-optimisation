"use strict";
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const NS = "http://www.w3.org/2000/svg";
let selected = null, tab = "360", lastState = null, stateFilter = "ACTIVE";
const STAT_TABS = { CRITICAL: "Alarmes critiques", HIGH: "Alarmes High", WARNING: "Alarmes Warning" };
const STATE_LABEL = { NEW: "Nouvelle", ACKNOWLEDGED: "Acquittée", IN_PROGRESS: "En cours", CLOSED: "Close" };
const stateOk = (a) => stateFilter === "ALL" || (stateFilter === "ACTIVE" ? a.state !== "CLOSED" : a.state === stateFilter);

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
        <div><span class="tag ${esc(a.severity)}">${esc(a.severity)}</span><span class="tag st ${esc(a.state)}">${esc(STATE_LABEL[a.state] || a.state)}</span><span class="t">${esc(a.title)}</span></div>
        <div class="m">${esc(a.section_id)} · ${esc(a.section_name)} · ${hhmm(a.received_at)} · ${esc(a.wo_id)}</div>
        <div class="m">${esc(a.summary)}</div></div>`).join("");
    box.querySelectorAll(".alert").forEach((el) => el.addEventListener("click", () => select(el.dataset.id)));
  }
  $("gmao").innerHTML = s.gmao.length ? s.gmao.map((g) =>
    `<div><b>${esc(g.event)}</b> ${esc(g.wo_id)} ${esc(g.title || (g.operator_id ? "par " + g.operator_id : ""))} ${g.tech_ids ? "→ " + esc(g.tech_ids.join(", ")) : ""}</div>`).join("") : "-";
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
  for (const sev of Object.keys(STAT_TABS)) $("tab" + sev).className = tab === sev ? "act" : "";
}

async function showView() {
  const v = $("view");
  if (STAT_TABS[tab]) { renderStats(); return; }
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
  return `<div class="panel" style="margin-top:12px"><h2>Règles IF/THEN (moyenne et pic sur ${esc(r.rolling_n)} dernières mesures)</h2><div class="body">
    ${keys.length ? "<table>" + keys.map((k) => `<tr><td>${esc(METRIC_LABEL[k] || k)}</td><td>${esc(m[k])}</td></tr>`).join("") + "</table>"
      : '<span class="note">Métriques Flink indisponibles (pipe_rolling_stats) : seules les règles sur la nature de l\'alerte s\'appliquent.</span>'}
    ${(r.fired || []).length ? "<table>" + r.fired.map((f) => `<tr><td><b>${esc(f.id)}</b></td><td>${esc(f.label)}</td>
      <td>${esc(f.if.map((c) => c.join(" ")).join(" ET "))}</td><td>${esc(Object.entries(f.then).map(([k, x]) => (VAR_LABEL[k] || k) + " = " + fmtVal(x)).join(", "))}</td></tr>`).join("") + "</table>"
      : '<p class="note">Aucune règle déclenchée : variables du solveur par défaut.</p>'}
    ${eff.length ? `<p class="note">Variables modifiées : ${eff.map((k) => esc(VAR_LABEL[k]) + " " + esc(fmtVal(RULE_DEFAULTS[k])) + " → <b>" + esc(fmtVal(r.params[k])) + "</b>").join(" · ")}</p>` : ""}
  </div></div>`;
}

function render360(v, d) {
  const a = d.alert, s = d.section, o = d.operator || {}, wo = d.work_order;
  const imgNeeded = a.kind === "INTRUSION" || a.kind === "LEAK_CONFIRMED";
  v.innerHTML = `
  <div class="body">
    <div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap">
      <span class="tag ${esc(a.severity)}">${esc(a.severity)}</span><b style="font-size:16px">${esc(a.title)}</b>
      <span class="note">${esc(a.section_id)} · ${esc(a.summary)}</span><span style="flex:1"></span>
      <span class="tag st ${esc(a.state)}">${esc(STATE_LABEL[a.state] || a.state)}</span>
      ${a.state === "NEW" ? '<button class="lc sec" data-act="ack">Acquitter</button>' : ""}
      ${a.state === "NEW" || a.state === "ACKNOWLEDGED" ? '<button class="lc" data-act="take">Prendre en charge</button>' : ""}
      ${a.state === "IN_PROGRESS" ? '<button class="lc ok" data-act="close">Clore</button>' : ""}
      <button id="goSolver" class="${a.emergency ? "danger" : "sec"}">Solveur de replanification</button>
    </div>
    ${a.kind === "SENSOR_ANOMALY" ? '<p class="note" style="margin-top:8px">Anomalie d\'instrumentation : le capteur est suspect, pas forcément le gazoduc. Un capteur totalement muet n\'est pas détectable par ce motif (aucune fenêtre ne s\'ouvre).</p>' : ""}
    <div class="grid" style="margin-top:12px">
      <div>
        <div class="panel"><h2>Opérateur affecté</h2><div class="body"><dl>
          <dt>Nom</dt><dd>${esc(o.name)}</dd><dt>Rôle</dt><dd>${esc(o.role)}</dd><dt>Zone</dt><dd>${esc(o.zone)}</dd>
          <dt>Tronçons</dt><dd>${esc((o.sections || []).join(", "))}</dd></dl></div></div>
        <div class="panel" style="margin-top:12px"><h2>Ordre de travail GMAO</h2><div class="body"><dl>
          <dt>N° OT</dt><dd><b>${esc(wo.wo_id)}</b> (${esc(wo.system)})</dd><dt>Priorité</dt><dd>${esc(wo.priority)}</dd>
          <dt>Statut</dt><dd>${esc(wo.status)}</dd><dt>Compétences</dt><dd>${esc(wo.skills.join(", "))}</dd>
          <dt>Équipe</dt><dd>${esc(wo.crew)} technicien(s) · ${esc(wo.duration * 0.5)} h</dd><dt>Alerte source</dt><dd>${esc(wo.source_alert)}</dd></dl></div></div>
        <div class="panel" style="margin-top:12px"><h2>Cycle de vie de l'alerte</h2><div class="body">
          <table>${(d.lifecycle || []).map((h) => `<tr><td>${hhmm(h.at)}</td><td>${esc(STATE_LABEL[h.state] || h.state)}</td><td>${esc(h.operator_id || "auto")}</td><td>${esc(h.comment)}</td></tr>`).join("")}</table>
          ${a.state !== "CLOSED" ? '<p><input id="lcComment" maxlength="200" placeholder="Commentaire (facultatif)" aria-label="Commentaire" style="width:100%;padding:6px"></p>' : ""}</div></div>
        ${rulesPanel(d.rules)}
        <div class="panel" style="margin-top:12px"><h2>Fiche tronçon</h2><div class="body"><dl>
          <dt>Nom</dt><dd>${esc(s.name)} (PK ${esc(s.km)})</dd><dt>Diamètre / matériau</dt><dd>DN${esc(s.diameter_mm)} · ${esc(s.material)}</dd>
          <dt>Mise en service</dt><dd>${esc(s.install_year)}</dd><dt>MAOP / nominal</dt><dd>${esc(s.maop_bar)} / ${esc(s.nominal_pressure_bar)} bar</dd>
          <dt>Caméra</dt><dd>${esc(s.camera_id)}</dd><dt>Dernière inspection</dt><dd>${esc(s.last_inspection)}</dd></dl></div></div>
      </div>
      <div>
        ${imgNeeded ? `<div class="panel"><h2>Vidéo-surveillance ${esc(s.camera_id)}</h2><div class="body"><img class="cam" alt="Image caméra synthétique" src="/api/alerts/${encodeURIComponent(a.id)}/image.svg"></div></div>` : ""}
        <div class="panel" style="margin-top:${imgNeeded ? 12 : 0}px"><h2>Séries temporelles ${esc(s.id)}</h2><div class="body">
          ${lineChart(d.series, "p", "Pression", "bar", "#0f62fe", s.maop_bar)}
          ${lineChart(d.series, "fi", "Débit entrée", "m³/h", "#198038")}
          ${lineChart(d.series, "v", "Vibration", "mm/s", "#8a3ffc")}
          ${lineChart(d.series, "T", "Température", "°C", "#ff832b")}</div></div>
        <div class="panel" style="margin-top:12px"><h2>Historique du tronçon</h2><div class="body">
          ${d.history.length ? "<table>" + d.history.map((h) => `<tr><td>${hhmm(h.received_at)}</td><td>${esc(h.kind)}</td><td>${esc(h.wo_id)}</td></tr>`).join("") + "</table>" : '<span class="note">Aucun événement antérieur</span>'}</div></div>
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
    v.innerHTML = `<div class="body"><p>L'OT <b>${esc(d.work_order.wo_id)}</b> (${esc(d.work_order.skills.concat(pr.extra_skills || []).join(" + "))}, ${esc(pr.crew || d.work_order.crew)} techniciens, ${esc((pr.duration || d.work_order.duration) * 0.5)} h)
      impacte le plan de maintenance déjà planifié. Le solveur <b>IBM CPLEX Community Edition</b> réaffecte les techniciens en minimisant les retards pondérés, les changements d'équipe et les décalages. Ses variables d'entrée viennent des règles IF/THEN de la criticité ${esc(d.alert.severity)}.</p>
      ${rulesPanel(d.rules)}
      <button id="runSolver" class="danger">Lancer le solveur</button> <span id="solverMsg" class="note"></span></div>`;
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

// ── Controls ────────────────────────────────────────────────────────────────
$("stFilter").addEventListener("change", (e) => { stateFilter = e.target.value; if (lastState) renderState(lastState); });
$("tab360").addEventListener("click", () => { tab = "360"; setTabs(); showView(); });
$("tabSolver").addEventListener("click", () => { tab = "solver"; setTabs(); showView(); });
for (const sev of Object.keys(STAT_TABS)) $("tab" + sev).addEventListener("click", () => { tab = sev; setTabs(); showView(); });
$("bStart").addEventListener("click", async () => { try { selected = null; await api("/api/sim/start", "POST"); } catch (e) { alert("Impossible de démarrer le simulateur"); } $("view").innerHTML = ""; refresh(); });
$("bStop").addEventListener("click", async () => { try { await api("/api/sim/stop", "POST"); } catch (e) { alert("Impossible d'arrêter le simulateur"); } refresh(); });
$("bReset").addEventListener("click", async () => { selected = null; await api("/api/reset", "POST"); $("view").innerHTML = '<div class="empty">Sélectionnez une alerte.</div>'; setTimeout(refresh, 500); });
refresh(); setInterval(refresh, 3000); setInterval(() => { if (selected && tab === "360") showView(); }, 6000);

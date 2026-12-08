# Console opérateur

Application Flask servie par waitress, sources dans [`console/`](../console). Elle consomme les topics d'alarme, crée les ordres de travail GMAO simulés et pilote le cycle de vie des alertes.

## Fonctions

- **Alertes & Statuts décisionnels** : chaque alerte CEP crée un ordre de travail GMAO simulé et s'affiche dans la liste avec sa sévérité et son indicateur opérationnel CPLEX (`Plan Urgence`, `À optimiser`, `Plan en cours`, `Plan calculé`, `Plan appliqué`, `Clôturée`). Les anomalies CEP6 apparaissent comme `SENSOR_ANOMALY` (sévérité `WARNING`). Les alertes sont dédupliquées par (topic, tronçon) pendant `ALERT_COOLDOWN` (90 s). Pour la démo, une seule alerte non clôturée est gardée par type : une nouvelle alerte du même type n'est créée qu'après clôture de la précédente. 100 alertes sont gardées en mémoire, 40 sont exposées par `/api/state`.
- **Cycle de vie & Replanification** : transition directe et actionnable vers le solveur CPLEX et clôture de l'intervention (`close`), avec traçabilité dans l'historique de l'alerte et publication dans le topic Kafka `gmao_workorders`.
- **Filtres et export** : filtre multi-critères (*Actives*, *Toutes*, *À traiter*, *Consigne appliquée*, *Plan en cours*, *Plan calculé*, *Plan appliqué*, *Clôturées*) ; export CSV (`GET /api/export.csv`). Les cellules commençant par `=`, `+`, `-` ou `@` sont neutralisées contre l'injection de formule.
- **Vue 360°** : tronçon, opérateur responsable, courbe de pression, détections vidéo récentes (image SVG synthétique), historique du tronçon, ordre de travail.
- **Consignes réflexes sans solveur** (alertes Medium `OVERPRESSURE` et `INTRUSION`) : le panneau de la vue 360° (`reflexRulePanel()` dans `console/app.js`) permet de choisir et de paramétrer une consigne directe, sans CPLEX. `OVERPRESSURE` : `REDUCE_COMPRESSION`, `OPEN_RELIEF_VALVE` ou `RESTRICT_BIOMETHANE`, avec pression cible et durée. `INTRUSION` : `SECURITY_SIREN`, `DRONE_DISPATCH`, `CALL_EMERGENCY_DICT` ou `RESTRICT_ACCESS`, avec durée de surveillance et seuil de vigilance. La consigne est enregistrée (`custom_rule`, `rule_applied`), ajoutée à l'historique de l'alerte et publiée en événement `RULE_APPLIED` (système `SCADA-REGULATION`) dans le journal GMAO et le topic `gmao_workorders`. L'alerte affiche alors le badge *Consigne appliquée*.

- **Menu déroulant ACTIONS** (une action à la fois ; alertes hors `OVERPRESSURE` et `INTRUSION`, dont `LEAK_CONFIRMED`) : 1. fermeture des vannes V41/V43 (attente de 2 s avec indicateur de fermeture) ; 2. autorisation de délestage P0-P2 et acquittement de l'alerte ; 3. activation de la boucle de contournement ; 4. intervention opérateur. Les boutons du solveur CPLEX (vue 360° et onglet « Solveur ») ne sont actifs qu'après l'action 3, et le bouton « Clore » seulement après les 4 actions. Les actions sont enregistrées via `POST /api/alerts/<id>/apply_rule` (`rule_id = OPERATOR_ACTIONS`).
- **Onglets de statistiques** : « Alarmes critiques », « Alarmes Medium » et « Alarmes Avertissement ». Chacun donne, pour la sévérité concernée, le nombre d'alarmes et de tronçons par type sur les N dernières secondes, avec l'âge du dernier calcul Flink (job `cep7-alarm-stats`). Ils ne demandent pas de sélectionner une alerte. N vient de `alarm_stats_window_s` dans `reference.json`.
- **Onglet « Cas d'usage »** : matrice détaillée des 4 cas d'usage métiers (*Linepack & Énergie*, *Qualité Gaz Vert & Blending*, *Isolement Vannes & Re-routing*, *Maintenance Prédictive DAS*), structurée par couche (EDA $\rightarrow$ Règles $\rightarrow$ CPLEX $\rightarrow$ ROI).
- **Onglet « Alarmes »** : catalogue exhaustif des 6 types d'alarmes (sévérité, job CEP, conditions de détection Flink SQL, règles IF/THEN associées, impact GMAO et solveur).
- **Onglet « Événements »** : dictionnaire des 12 topics Kafka (sources, fréquence, schémas) et cycle de vie des alertes et ordres GMAO.
- **Onglet « Architecture »** : schéma en couches (dashboard, optimisation, règles, EDA avec Kafka et Flink, sources), principes de la solution et exemple de bout en bout (une intrusion).
- **Onglet « Sources »** : référentiel catégorisé des sources de données d'entrée (télémétrie SCADA, caméras d'emprise IA, agrégats temporels Flink).
- **Onglet « Décisions »** : matrice opérationnelle liant les critères de détection Flink, règles IF/THEN et décisions d'intervention et d'optimisation CPLEX (sécurité/isolement, hydraulique, instrumentation).
- **Re-planification CPLEX** : ouverte à **toutes** les alertes (CRITICAL, HIGH et WARNING). Les variables du modèle sont fixées par des [règles IF/THEN](#règles-ifthen-sur-les-variables-du-solveur) propres à chaque criticité.
  - Le modèle ([`pipeline_solver.py`](../console/pipeline_solver.py)) insère l'intervention d'urgence dans le planning des techniciens. Il minimise les retards pondérés par priorité, le délai de démarrage de l'urgence et les changements de technicien.
  - Il tient dans les limites de **CPLEX Community Edition** (1 000 variables et 1 000 contraintes).
  - Le temps de calcul est borné par `SOLVER_TIME_LIMIT` (20 s par défaut). Un seul calcul à la fois : si un calcul est en cours, la console répond 409.
  - Toute erreur du solveur est journalisée côté serveur ; le client reçoit un message générique.
- **Simulateur** : boutons Démarrer / Arrêter. La console met à l'échelle le Deployment `pipeline-simulator` (0 ou 1). Au démarrage, elle attend l'arrêt de l'ancien pod avant de relancer.

## API HTTP

| Méthode et chemin | Rôle |
|---|---|
| `GET /` , `GET /app.js` | Interface web |
| `GET /healthz` | Sonde de santé |
| `GET /metrics` | Métriques Prometheus |
| `GET /api/state` | État complet : `{alerts, gmao, sim, now, pipeline, stats}` |
| `GET /api/alerts/<id>` | Détail d'une alerte (vue 360°) |
| `GET /api/alerts/<id>/image.svg` | Image synthétique de la détection |
| `GET /assets/leak_confirmed.jpg` | Photo affichée dans la vue 360° des alertes `LEAK_CONFIRMED` |
| `GET /api/export.csv` | Export CSV des alertes |
| `POST /api/alerts/<id>/solve` | Re-planification CPLEX (toute alerte). La réponse contient `params` (variables utilisées) et `emergency` (ordre urgent, après règles) |
| `POST /api/alerts/<id>/apply` | Applique le plan : met à jour les ordres de travail |
| `POST /api/alerts/<id>/apply_rule` | Enregistre une consigne opérateur sans solveur. Corps JSON `{"rule_id", "rule_name", "params", "operator_id", "comment"}`. Répond `{ok, alert}` ; 404 si l'alerte est inconnue |
| `POST /api/alerts/<id>/<ack\|take\|close>` | Transition de cycle de vie. Corps JSON facultatif `{"operator_id": "OP1", "comment": "…"}` |
| `POST /api/sim/start` , `POST /api/sim/stop` | Démarre / arrête le simulateur |
| `POST /api/reset` | Réinitialise l'état de la console |

Identifiant d'alerte : `A-NNNN`.

### Codes de retour

| Code | Signification |
|---|---|
| 400 | Requête invalide (action ou opérateur inconnu, commentaire trop long…) |
| 404 | Alerte inconnue |
| 409 | Action impossible depuis l'état courant, ou solveur déjà occupé |
| 500 | Solveur indisponible |
| 503 | Échec de la mise à l'échelle du simulateur |

### Forme de `stats` dans `/api/state`

```json
{
  "window_s": 60,
  "severities": {
    "CRITICAL": [{"alarm_type": "LEAK_CONFIRMED", "alarms": 2, "sections": 1, "age": 4}],
    "HIGH": [],
    "WARNING": []
  }
}
```

Chaque type connu apparaît toujours, trié par nombre d'alarmes décroissant. Un type sans ligne récente est compté à `0` ; `age` vaut `null` si Flink n'a encore jamais émis de ligne pour ce type.

## Règles IF/THEN sur les variables du solveur

Une règle a la forme `IF condition THEN variable = valeur`. Elle est évaluée à la création de l'alerte et fixe des variables d'entrée du solveur CPLEX. Les règles sont définies dans le bloc `rules` de [`data/reference.json`](../data/reference.json), groupées par criticité, et exécutées par [`console/rules.py`](../console/rules.py), qui s'appuie sur la bibliothèque open source [`rule-engine`](https://github.com/zeroSteiner/rule-engine) (licence BSD-3-Clause, paquet épinglé `rule-engine==5.2.2`).

**Évaluation.** Pour une alerte :

1. on part des valeurs historiques du solveur ;
2. on applique les `defaults` du groupe de la criticité ;
3. on évalue les règles du groupe dans l'ordre. Une règle se déclenche si sa condition est vraie. Une règle plus bas dans la liste écrase une règle plus haut sur la même variable, sauf `extra_skills`, qui s'accumule.

**Conditions.** Une chaîne au format `rule-engine`, par exemple `"kind == 'LEAK_CONFIRMED' and min_pressure_bar < 56"` ou `"kind in ['OVERPRESSURE', 'INTRUSION'] and (avg_temp_c >= 30 or max_pressure_bar >= 80)"`. Opérateurs : `==`, `!=`, `>`, `>=`, `<`, `<=`, `in`, `and`, `or`, `not`, parenthèses. Une règle sans `"if"` s'applique toujours. La condition doit être vraie ou fausse et ne pas dépasser 300 caractères. Elle est vérifiée au chargement (champ inconnu, syntaxe, résultat non booléen : la règle est rejetée).

- Champs de l'alerte : `kind`, `section_id`, `severity`.
- Métriques calculées par Flink CEP8 sur les **10 dernières valeurs** du tronçon : `avg_pressure_bar`, `max_pressure_bar`, `min_pressure_bar`, `avg_vibration_mm_s`, `max_vibration_mm_s`, `avg_temp_c`, `avg_imbalance_pct`, `max_imbalance_pct`.
- `alert_vibration_mm_s` : vibration portée par l'alerte elle-même (alertes `INTRUSION`, CEP4). Elle ne dépend pas de CEP8 : une mesure isolée de 5 à 7 mm/s se perd dans le pic de la fenêtre de 10 valeurs, d'où ce champ dédié pour R-H3. Absente des autres alertes, donc toute condition dessus y est fausse.
- Sans ligne CEP8 récente pour le tronçon, toute condition sur une métrique est fausse : l'alerte garde les valeurs par défaut de sa criticité.

**Variables affectables** (valeurs bornées ; hors bornes, la règle est rejetée) :

| Famille | Variable | Plage | Défaut historique |
|---|---|---|---|
| Poids | `emergency_priority` | 1 à 10 | 5 |
| Poids | `w_emergency_delay` | 0 à 1 000 | 100 |
| Poids | `w_tardiness` | 0 à 100 | 10 |
| Poids | `w_tech_change` | 0 à 50 | 6 |
| Poids | `w_defer` | 0 à 200 | 40 |
| Ressources | `crew` | 1 à 4 | celle de l'alerte |
| Ressources | `duration` | 1 à 12 créneaux | celle de l'alerte |
| Ressources | `extra_skills` | liste parmi `SOUDURE`, `ATEX`, `MECA`, `INSTRU`, `ELEC` | aucune |
| Politique | `due_margin_slots` | 0 à 12 | 2 |
| Politique | `defer_max_priority` | 0 à 3 | 1 |
| Politique | `isolate_section` | booléen | `true` |

`crew`, `duration` et `extra_skills` remodèlent l'ordre de travail urgent lui-même ; les autres variables sont passées au modèle.

**Exemples** (valeurs actuelles) :

| Règle | Criticité | Condition | Effet |
|---|---|---|---|
| R-C1 | CRITICAL | `LEAK_CONFIRMED` et `min_pressure_bar < 56` | `crew = 3`, `w_emergency_delay = 200` |
| R-C2 | CRITICAL | `LEAK_CONFIRMED` et `avg_imbalance_pct >= 3` | `duration = 8`, `due_margin_slots = 1` |
| R-H1 | HIGH | `OVERPRESSURE` et `max_pressure_bar >= 85` | `emergency_priority = 5`, `w_emergency_delay = 120`, compétence `ATEX` |
| R-H3 | HIGH | `INTRUSION` et `alert_vibration_mm_s >= 5` | `crew = 2`, `isolate_section = true` |
| R-W1 | WARNING | `LEAK_SUSPECTED` et `min_pressure_bar < 57` | priorité 4, `w_emergency_delay = 60`, `due_margin_slots = 3` |

Les `defaults` des groupes HIGH (priorité 4, marge 4, section non isolée) et WARNING (priorité 3, marge 8, section non isolée) rendent le solveur moins intrusif pour les alertes moins graves.

**Interface.** La vue 360° et l'onglet du solveur affichent le panneau « Règles IF/THEN » : métriques utilisées, règles déclenchées et variables modifiées. Le résultat du solveur est publié dans `solver_results` avec `params` et `rules_fired`.

**Sécurité.** Les règles ne viennent que du fichier de référence côté serveur : le navigateur ne peut ni les lire ni en envoyer. Opérateurs, champs et variables sont des listes autorisées, les valeurs sont bornées et rien n'est évalué comme du code. Un fichier de règles invalide fait revenir la console aux valeurs par défaut (journalisé). Les seuils ci-dessus sont des exemples à ajuster au comportement réel du réseau.

Pour modifier une règle : éditer `rules` dans `reference.json`, puis `python sync_config.py` et `oc apply` ([exploitation](exploitation.md#seuils-et-synchronisation)). Tests : `python console/test_rules.py`, `python console/test_solver.py`, `python console/test_integration.py`.

## Observabilité

- Logs JSON structurés, sans contenu de requête.
- Métriques Prometheus exposées sur `/metrics` et collectées via le ServiceMonitor : `pipe_alerts_total`, `pipe_work_orders_total`, durée et statut du solveur.

## Variables d'environnement

| Variable | Défaut | Rôle |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `broker:29092` | Broker Kafka |
| `PORT` | `8080` | Port d'écoute |
| `POD_IP` | `127.0.0.1` | Adresse d'écoute (IP du pod en cluster, jamais `0.0.0.0`) |
| `REFERENCE_PATH` | `data/reference.json` du dépôt | Chemin de `reference.json` |
| `STATIC_DIR` | dossier de `app.py` | Dossier de `index.html` et `app.js` |
| `ASSETS_DIR` | dossier de `app.py` | Dossier de `leak_confirmed.jpg` (ConfigMap `operator-console-assets`, montée sur `/assets`) |
| `SIM_DEPLOYMENT` | `pipeline-simulator` | Deployment piloté par les boutons |
| `SOLVER_TIME_LIMIT` | `20` | Limite de calcul CPLEX, en secondes |
| `ALERT_COOLDOWN` | `90` | Délai de déduplication, en secondes |

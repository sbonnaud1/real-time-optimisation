# Console opérateur

Application Flask servie par waitress, sources dans [`console/`](../console). Elle consomme les topics d'alarme, crée les ordres de travail GMAO simulés et pilote le cycle de vie des alertes.

## Fonctions

- **Alertes** : chaque alerte CEP crée un ordre de travail GMAO simulé et s'affiche dans la liste. Les anomalies CEP6 apparaissent comme `SENSOR_ANOMALY` (sévérité `WARNING`). Les alertes sont dédupliquées par (topic, tronçon) pendant `ALERT_COOLDOWN` (90 s) ; 100 alertes sont gardées en mémoire, 40 sont exposées par `/api/state`.
- **Cycle de vie** : `NEW` → `ACKNOWLEDGED` → `IN_PROGRESS` → `CLOSED`.

  | Action | Depuis |
  |---|---|
  | `ack` (acquitter) | `NEW` |
  | `take` (prendre en charge) | `NEW` ou `ACKNOWLEDGED` |
  | `close` (clore) | `IN_PROGRESS` uniquement |

  Une action impossible depuis l'état courant renvoie 409. Chaque transition est horodatée dans l'historique de l'alerte, avec l'opérateur et un commentaire facultatif (200 caractères imprimables au plus), et publiée dans `gmao_workorders`. L'état est conservé en mémoire : il est perdu au redémarrage de la console.
- **Filtre et export** : filtre par état dans la liste ; export CSV (`GET /api/export.csv`) avec les dates d'acquittement, de prise en charge et de clôture. Les cellules commençant par `=`, `+`, `-` ou `@` sont neutralisées contre l'injection de formule.
- **Vue 360°** : tronçon, opérateur responsable, courbe de pression, détections vidéo récentes (image SVG synthétique), historique du tronçon, ordre de travail.
- **Onglets de statistiques** : « Alarmes critiques », « Alarmes High » et « Alarmes Warning ». Chacun donne, pour la sévérité concernée, le nombre d'alarmes et de tronçons par type sur les N dernières secondes, avec l'âge du dernier calcul Flink (job `cep7-alarm-stats`). Ils ne demandent pas de sélectionner une alerte. N vient de `alarm_stats_window_s` dans `reference.json`.
- **Re-planification CPLEX** : uniquement pour une fuite confirmée.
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
| `GET /api/export.csv` | Export CSV des alertes |
| `POST /api/alerts/<id>/solve` | Re-planification CPLEX (fuite confirmée) |
| `POST /api/alerts/<id>/apply` | Applique le plan : met à jour les ordres de travail |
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
| `SIM_DEPLOYMENT` | `pipeline-simulator` | Deployment piloté par les boutons |
| `SOLVER_TIME_LIMIT` | `20` | Limite de calcul CPLEX, en secondes |
| `ALERT_COOLDOWN` | `90` | Délai de déduplication, en secondes |

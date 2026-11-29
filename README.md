# Real-Time Optimisation — supervision temps réel d'un gazoduc (démo)

Démo de supervision temps réel d'un gazoduc fictif, **« Gazoduc Rhône-Démo DN600 »**, découpé en 6 tronçons (`S01` … `S06`).
Elle tourne sur OpenShift / CRC dans le namespace **`pipeline-rto`**.

Un simulateur publie de la télémétrie (pression, débit, vibrations) et des détections vidéo dans Kafka.
Six jobs **Flink SQL CEP** détectent des situations à risque et un septième compte les alarmes. Une **console opérateur** :

- reçoit les alertes ;
- crée un ordre de travail GMAO simulé ;
- suit le cycle de vie de chaque alerte (acquittement, prise en charge, clôture) ;
- affiche une vue 360° du tronçon concerné ;
- relance la planification de maintenance avec **IBM CPLEX** quand une fuite est confirmée.

> Toutes les données sont fictives.

## Architecture

```mermaid
flowchart LR
    SIM[pipeline-simulator<br/>Python] -->|pipe_timeseries<br/>pipe_video_events| K[(Kafka<br/>broker:29092)]
    K --> F[Flink SQL<br/>7 jobs CEP]
    F -->|pipe_leak_suspected<br/>pipe_flow_imbalance<br/>pipe_overpressure<br/>pipe_intrusion<br/>pipe_leak_confirmed<br/>pipe_sensor_anomaly| K
    K --> C[operator-console<br/>Flask + waitress]
    C -->|gmao_workorders<br/>solver_results| K
    C -->|CPLEX / docplex| S[Re-planification]
    C -.->|scale 0/1| SIM
    SR[Schema Registry] --- K
```

## Contenu du dossier

| Fichier | Rôle |
|---|---|
| `00-namespace.yaml` | Namespace `pipeline-rto` |
| `01-kafka.yaml` | Broker Kafka (`broker:29092`) |
| `02-schema-registry.yaml` | Schema Registry (écoute sur l'IP du pod, jamais `0.0.0.0`) |
| `03-flink.yaml` | JobManager, TaskManager, Route `flink-ui`, sidecar `sql-resubmit-watchdog` |
| `04-rbac.yaml` | ServiceAccount, liaison au SCC `anyuid` (ClusterRoleBinding) et droits sur le namespace (voir [Sécurité](#sécurité-et-limites-de-la-démo)) |
| `06-kafka-topics.yaml` | Job d'initialisation : création des 11 topics |
| `08-flink-sql-pipeline.tmpl.yaml` | **Source** des 7 jobs CEP : le SQL avec des jetons `{{seuil}}` |
| `08-flink-sql-pipeline.yaml` | **Généré** par `sync_config.py` à partir du modèle et de `reference.json`. Ne pas éditer à la main. |
| `09-operator-console.yaml` | Console opérateur (ConfigMaps `operator-console-app` / `operator-console-data`, Deployment, Service, Route, ServiceMonitor) |
| `10-pipeline-simulator.yaml` | Simulateur (démarre à `replicas: 0`) |
| `flink-sql-resubmit-pod.yaml` | Pod manuel de re-soumission des jobs SQL |
| `console/` | Sources de la console : `app.py`, `pipeline_solver.py`, `index.html`, `app.js`, `test_solver.py` |
| `data/reference.json` | Référentiel : **seuils de détection** (`thresholds`), tronçons, opérateurs, techniciens, planning de maintenance |
| `sync_config.py` | Propage les seuils et les sources de la console vers les fichiers générés (voir ci-dessous) |
| `launch.ps1` | Lanceur automatisé Windows (CRC + déploiement + vérification + navigateur) |
| `start.sh`, `status.sh`, `sim.sh`, `reset.sh` | Scripts d'exploitation |
| `test_cep.py` | Validation de bout en bout des sorties CEP |

> La numérotation saute `05` et `07`. C'est un héritage du projet d'origine, sans impact fonctionnel.

**Les sources de `console/` et `data/reference.json` sont embarquées telles quelles dans `09-operator-console.yaml`.**
Ne pas les copier à la main : lancer `python sync_config.py`, qui régénère `08-flink-sql-pipeline.yaml` et les copies embarquées de `09`. `python sync_config.py --check` signale les écarts sans rien écrire (code retour 1 s'il y en a).

## Les 7 jobs CEP

| Job (`pipeline.name`) | Topic de sortie | Règle |
|---|---|---|
| `cep1-rapid-pressure-drop` | `pipe_leak_suspected` | `MATCH_RECOGNIZE` A B* C en 2 min : départ entre 40 et 70 bar, puis chute ≥ 3 bar |
| `cep2-flow-imbalance` | `pipe_flow_imbalance` | Fenêtre `TUMBLE` 30 s : déséquilibre débit entrant / sortant > 8 % sur au moins 3 mesures |
| `cep3-overpressure` | `pipe_overpressure` | Fenêtre `TUMBLE` 30 s : `MIN(pression)` > 80 bar (PMS) sur au moins 3 mesures |
| `cep4-third-party-intrusion` | `pipe_intrusion` | Détection vidéo `PERSON` / `VEHICLE` / `EXCAVATOR` (confiance ≥ 0,6) corrélée à une vibration > 4 mm/s à ± 60 s |
| `cep5-leak-confirmed` | `pipe_leak_confirmed` | Fuite suspectée (CEP1) corrélée à une détection vidéo `GAS_CLOUD` ou `VEGETATION_DIEBACK` à ± 5 min |
| `cep6-sensor-anomaly` | `pipe_sensor_anomaly` | Fenêtre `TUMBLE` 30 s, au moins 5 mesures. `STUCK_PRESSURE` : étendue de pression < 0,01 bar. `VIBRATION_DRIFT` : vibration moyenne entre 2,5 et 4 mm/s. `TEMP_DRIFT` : température moyenne > 20 °C |
| `cep7-alarm-stats` | `pipe_alarm_stats` | Statistique, pas une détection : fenêtre glissante `HOP` de **N secondes** (`alarm_stats_window_s`, 60 par défaut), pas de 10 s, sur les 6 topics d'alarme. Une ligne par type d'alarme avec le nombre d'alarmes et de tronçons concernés |

Topics d'entrée : `pipe_timeseries`, `pipe_video_events`.
Topics écrits par la console : `gmao_workorders`, `solver_results`.

**Limite de CEP6** : un capteur totalement muet n'émet aucune mesure, donc aucune fenêtre et aucune alerte. Ce cas n'est pas détectable en SQL pur ; il demande une supervision de présence côté infrastructure.

**Limites de CEP7** :
- Il travaille en temps de traitement (horloge du serveur), pour émettre même quand les alarmes sont rares. Les comptes se rapportent donc à l'heure d'arrivée dans Flink.
- Un type sans alarme dans la fenêtre ne produit aucune ligne : la console traite l'absence de ligne récente comme zéro.
- N doit être un multiple de 10 s (pas de la fenêtre glissante).
- Il compte les sorties brutes des jobs CEP, avant la déduplication de la console (délai de 90 s par type et tronçon) : les chiffres peuvent donc dépasser le nombre d'alertes affichées.

### Seuils : une seule source

Les seuils de détection sont dans la section `thresholds` de `data/reference.json` (PMS, chute de pression, déséquilibre, vibration, confiance vidéo, fenêtres, seuils de CEP6, durée `alarm_stats_window_s` de CEP7…). Le simulateur et la console les lisent aussi, pour que les scénarios simulés restent détectables après un changement.

Pour changer un seuil :

```bash
# 1. éditer data/reference.json ("thresholds")
python sync_config.py                 # 2. régénère 08-flink-sql-pipeline.yaml et les copies embarquées de 09
oc apply -f 08-flink-sql-pipeline.yaml -f 09-operator-console.yaml -f 10-pipeline-simulator.yaml
# 3. redémarrer les jobs CEP (le sidecar sql-resubmit-watchdog les re-soumet) et la console
```

`maop_bar` et `nominal_pressure_bar` par tronçon restent des données descriptives de la console ; la pression nominale du simulateur (`NOMINAL_PRESSURE = 60.0`) n'est pas dans `thresholds`.

### Scénarios du simulateur

Le simulateur enchaîne, toutes les 30 s (`CYCLE_INTERVAL`) : **fuite → intrusion → déséquilibre de débit → surpression → anomalie capteur** (ordre modifiable avec `SCENARIO_ORDER`).
Le scénario `sensor` fait tourner les trois profils CEP6 (pression figée, dérive de vibration, dérive de température) d'un cycle à l'autre.
Un battement vidéo `CLEAR` est émis un tick sur trois. Les fuites se produisent sur les tronçons `S03`, `S05`, `S02` et `S04`. Sur `S05`, l'indice visuel est `VEGETATION_DIEBACK` (végétation desséchée) plutôt qu'un nuage de gaz.

## Console opérateur

- **Alertes** : chaque alerte CEP crée un ordre de travail GMAO simulé et s'affiche dans la liste. Les anomalies CEP6 apparaissent comme `SENSOR_ANOMALY` (sévérité `WARNING`).
- **Cycle de vie** : chaque alerte passe par `NEW` → `ACKNOWLEDGED` → `IN_PROGRESS` → `CLOSED`.
  - Actions : acquitter (`ack`), prendre en charge (`take`, depuis `NEW` ou `ACKNOWLEDGED`), clore (`close`, depuis `IN_PROGRESS` uniquement). Une action impossible depuis l'état courant renvoie 409.
  - Chaque transition est horodatée dans l'historique de l'alerte, avec l'opérateur et un commentaire facultatif (200 caractères imprimables au plus), et publiée dans `gmao_workorders`.
  - Filtre par état dans la liste ; l'export CSV (`GET /api/export.csv`, bouton dans la console) contient les dates d'acquittement, de prise en charge et de clôture. Les cellules commençant par `=`, `+`, `-` ou `@` sont neutralisées contre l'injection de formule.
  - L'état est conservé en mémoire : il est perdu au redémarrage de la console.
- **Vue 360°** : tronçon, opérateur responsable, courbe de pression, détections vidéo récentes (image SVG synthétique), historique du tronçon, ordre de travail.
- **Onglets de statistiques** : « Alarmes critiques », « Alarmes High » et « Alarmes Warning ». Chacun donne, pour la sévérité concernée, le nombre d'alarmes et de tronçons par type sur les N dernières secondes, avec l'âge du dernier calcul Flink (job `cep7-alarm-stats`). Ils ne demandent pas de sélectionner une alerte. N est lu dans `reference.json` (`alarm_stats_window_s`) ; il suffit de le modifier puis de suivre la procédure ci-dessus (`sync_config.py`, `oc apply`, redémarrage des jobs).
- **Re-planification CPLEX** (`POST /api/alerts/<id>/solve`) : uniquement pour une fuite confirmée.
  - Le modèle (`console/pipeline_solver.py`) insère l'intervention d'urgence dans le planning des techniciens. Il minimise les retards pondérés par priorité, le délai de démarrage de l'urgence et les changements de technicien.
  - Il tient dans les limites de **CPLEX Community Edition** (1 000 variables et 1 000 contraintes).
  - Le temps de calcul est borné par `SOLVER_TIME_LIMIT` (20 s par défaut).
  - Un seul calcul à la fois : en cas de calcul déjà en cours, la console répond 409.
  - Toute erreur du solveur est journalisée côté serveur ; le client reçoit un message générique.
- **Application du plan** (`POST /api/alerts/<id>/apply`) : met à jour les ordres de travail concernés.
- **Transitions** (`POST /api/alerts/<id>/<ack|take|close>`) : corps JSON facultatif `{"operator_id": "OP1", "comment": "…"}`. Une action inconnue ou un opérateur inconnu renvoie 400, une alerte inconnue 404.
- **Simulateur** : boutons Démarrer / Arrêter. La console met à l'échelle le Deployment `pipeline-simulator` (0 ou 1). Au démarrage, elle attend l'arrêt de l'ancien pod avant de relancer.
- **Observabilité** : logs JSON structurés (sans contenu de requête) et métriques Prometheus (`pipe_alerts_total`, `pipe_work_orders_total`, durée et statut du solveur) via le ServiceMonitor.

Variables d'environnement : `KAFKA_BOOTSTRAP`, `PORT`, `POD_IP`, `REFERENCE_PATH`, `STATIC_DIR`, `SIM_DEPLOYMENT`, `SOLVER_TIME_LIMIT`, `ALERT_COOLDOWN`.

## Prérequis

- OpenShift Local (CRC) ou un cluster OpenShift, et un client `oc` connecté (`oc whoami`).
- Accès à `registry.redhat.io` pour l'image `ubi9/python-312-minimal`.
- Accès Internet du cluster pour `pip install` (flask, waitress, prometheus-client, kafka-python, cplex, docplex).

## Déploiement et exploitation

### Lancement automatisé (Windows)

```powershell
powershell -ExecutionPolicy Bypass -File .\launch.ps1            # tout en un
powershell -ExecutionPolicy Bypass -File .\launch.ps1 -Clean     # reset.sh --yes puis déploiement
powershell -ExecutionPolicy Bypass -File .\launch.ps1 -NoSim -NoBrowser
```

`launch.ps1` démarre CRC si besoin, attend l'API (15 min max), exécute `start.sh --sim` avec le `bash` de Git for Windows, teste `/healthz` puis affiche les URL et ouvre la console. Dans VS Code : *Terminal → Exécuter la tâche → « RTO: lancer la démo »* (voir `.vscode/tasks.json` à la racine du workspace).

**URL de test** : `https://<hôte de la Route operator-console>` ; l'hôte est attribué par OpenShift (probablement `operator-console-pipeline-rto.apps-crc.testing`). Pour le lire :

```bash
oc get route operator-console -n pipeline-rto -o jsonpath='{.spec.host}'
```

Le certificat de la Route CRC est auto-signé : le navigateur affiche un avertissement. Points de contrôle : `/healthz`, `/api/state`, `/metrics`.

### Pas à pas

Depuis ce dossier :

```bash
./start.sh            # déploie la pile dans l'ordre (simulateur arrêté)
./start.sh --sim      # idem, et démarre le simulateur
./status.sh           # état : deployments, jobs Flink, topics, routes
./sim.sh start|stop   # pilote le simulateur en ligne de commande
./reset.sh            # remet le namespace à zéro
```

`start.sh` affiche à la fin les URL des routes `operator-console` et `flink-ui`.

## Validation

```bash
# Sorties CEP (à exécuter dans le cluster, image python-312-minimal)
pip install kafka-python==3.0.13 -q
python test_cep.py            # code 0 = OK, 1 = au moins un contrôle en échec

# Modèle CPLEX (local, sans Kafka ni Kubernetes)
pip install cplex docplex
python console/test_solver.py
```

`test_cep.py` lit les derniers messages de chaque topic CEP et vérifie les seuils du SQL (chute ≥ 3 bar, déséquilibre > 8 %, surpression > 80 bar, vibration > 4 mm/s, classe `GAS_CLOUD` ou `VEGETATION_DIEBACK` pour CEP5, type et seuils d'anomalie pour CEP6, type / sévérité / compteurs pour CEP7). Il teste aussi l'API de cycle de vie (états exposés, réponses 400 / 404, export CSV).
Les topics `gmao_workorders` et `solver_results` sont facultatifs : vides tant qu'aucun opérateur n'a agi, ils ne provoquent pas d'échec.

## Sécurité et limites de la démo

Cette démo est faite pour un poste de travail ou un cluster de test, pas pour la production.

- **Console sans authentification** : les endpoints `POST` (`solve`, `apply`, `ack`, `take`, `close`, `sim/start`, `sim/stop`, `reset`) sont ouverts à toute personne qui atteint la Route. L'`operator_id` des transitions est déclaratif, il n'identifie personne. À protéger (OAuth proxy, NetworkPolicy) avant tout usage partagé.
- **SCC `anyuid`** : `04-rbac.yaml` l'accorde pour faire tourner les images Kafka et Flink. Ce n'est pas du moindre privilège.
- **Images `docker.io`** : Kafka, Schema Registry, Flink, le job d'initialisation des topics et `flink-sql-resubmit-pod.yaml` n'ont pas d'équivalent minimal sur `registry.redhat.io` dans cette démo. Exception assumée ; à remplacer en production.
- **Flux en clair** : Kafka (`PLAINTEXT`) et Schema Registry (HTTP) restent internes au namespace. Le TLS n'est activé que sur les Routes (terminaison edge avec redirection).
- **Console et simulateur** : conteneurs non-root, `drop ALL`, écoute sur l'IP du pod (jamais `0.0.0.0`), limites de ressources, sondes de santé.
- **Durcissement des conteneurs tiers** : `allowPrivilegeEscalation: false` sur Kafka, Schema Registry, Flink et le job des topics. `drop ALL` est appliqué à Kafka, Schema Registry et au job des topics. Les conteneurs Flink le gardent désactivé, car leur entrypoint démarre en root puis bascule vers l'utilisateur `flink` via `gosu`.
- **Tag de l'image Python** : `ubi9/python-312-minimal` est épinglée sur `9.9` (tag de version mineure, qui reçoit les correctifs de sécurité). Pour un déploiement strictement reproductible, utiliser un tag daté (par exemple `9.9-1795231781`) ou un digest.

## Dépannage rapide

| Symptôme | Piste |
|---|---|
| Aucune alerte dans la console | `./status.sh` : simulateur démarré ? 7 jobs Flink `RUNNING` ? |
| Un seuil modifié n'a aucun effet | Avoir lancé `python sync_config.py`, appliqué les YAML, puis redémarré les jobs CEP (le SQL n'est relu qu'à la soumission) |
| Un job Flink a disparu | Le sidecar `sql-resubmit-watchdog` le re-soumet ; sinon `flink-sql-resubmit-pod.yaml` |
| `solver unavailable` | Consulter les logs de la console (`solver_failed`) ; vérifier l'installation de `cplex` / `docplex` |
| Schema Registry en `CrashLoopBackOff` | Ne pas retirer `enableServiceLinks: false` (garde-fou Confluent sur `SCHEMA_REGISTRY_PORT`) |

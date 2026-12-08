# Real-Time Optimisation — supervision temps réel d'un gazoduc (démo)

Démo de supervision temps réel d'un gazoduc fictif, **« Gazoduc Rhône-Démo DN600 »**, découpé en 6 tronçons (`S01` … `S06`).
Elle tourne sur OpenShift / CRC dans le namespace **`pipeline-rto`**.

Un simulateur publie de la télémétrie (pression, débit, vibrations) et des détections vidéo dans Kafka.
Six jobs **Flink SQL CEP** détectent des situations à risque, un septième compte les alarmes et un huitième calcule des statistiques glissantes par tronçon. Une **console opérateur** :

- reçoit les alertes ;
- crée un ordre de travail GMAO simulé ;
- suit le cycle de vie de chaque alerte (acquittement, prise en charge, clôture) ;
- affiche une vue 360° du tronçon concerné et des statistiques d'alarmes par sévérité ;
- relance la planification de maintenance avec **IBM CPLEX** quand une fuite est confirmée.

> Toutes les données sont fictives. Démo destinée à un poste de travail ou à un cluster de test, pas à la production (voir [Sécurité](docs/securite.md)).

## Sommaire

- [Architecture](#architecture)
- [Démarrage rapide](#démarrage-rapide)
- [Les 8 jobs CEP](#les-8-jobs-cep)
- [Console opérateur](#console-opérateur)
- [Contenu du dossier](#contenu-du-dossier)
- [Documentation](#documentation)

## Architecture

```mermaid
flowchart LR
    SIM[pipeline-simulator<br/>Python] -->|pipe_timeseries<br/>pipe_video_events| K[(Kafka<br/>broker:29092)]
    K --> F[Flink SQL<br/>8 jobs CEP]
    F -->|6 topics d'alarme<br/>pipe_alarm_stats<br/>pipe_rolling_stats| K
    K --> C[operator-console<br/>Flask + waitress]
    C -->|gmao_workorders<br/>solver_results| K
    C -->|CPLEX / docplex| S[Re-planification]
    C -.->|scale 0/1| SIM
    SR[Schema Registry] --- K
```

Détail des composants, des 12 topics et des schémas de messages : [docs/architecture.md](docs/architecture.md).

## Démarrage rapide

Prérequis : OpenShift Local (CRC) ou un cluster OpenShift, un client `oc` connecté (`oc whoami`), l'accès à `registry.redhat.io` et un accès Internet du cluster pour `pip`.

**Windows** (démarre CRC, déploie, vérifie, ouvre la console) :

```powershell
powershell -ExecutionPolicy Bypass -File .\launch.ps1
```

**Pas à pas** (depuis ce dossier) :

```bash
./start.sh --sim      # déploie la pile et démarre le simulateur
./status.sh           # deployments, jobs Flink, topics, routes
./sim.sh start|stop   # pilote le simulateur
./reset.sh            # remet le namespace à zéro
```

URL de la console : `oc get route operator-console -n pipeline-rto -o jsonpath='{.spec.host}'` (sur CRC, `https://operator-console-pipeline-rto.apps-crc.testing`, certificat auto-signé).
Détails, changement de seuils, validation et dépannage : [docs/exploitation.md](docs/exploitation.md).

**Après un redémarrage ou une mise en veille de CRC** : les pods reviennent seuls, mais les jobs Flink sont perdus. Le sidecar `sql-resubmit-watchdog` les re-soumet un par un, ce qui prend environ 10 minutes. Avant une démo, vérifier que les 8 jobs sont `RUNNING` dans l'UI Flink ou avec `./status.sh`.

**Mémoire du nœud CRC** : le déploiement `flink-taskmanager` utilise la stratégie `Recreate`. Avec un `RollingUpdate`, le nouveau pod restait en `Pending` (`Insufficient memory`) tant que l'ancien tournait. Un redéploiement coupe donc brièvement le TaskManager, et les jobs sont re-soumis par le watchdog.

## Les 8 jobs CEP

| Job | Topic de sortie | Règle (résumé) |
|---|---|---|
| `cep1-rapid-pressure-drop` | `pipe_leak_suspected` | Chute de pression ≥ 3 bar en 2 min depuis une pression de 40 à 70 bar |
| `cep2-flow-imbalance` | `pipe_flow_imbalance` | Déséquilibre débit entrant / sortant > 8 % sur 30 s |
| `cep3-overpressure` | `pipe_overpressure` | Pression > 80 bar (PMS) soutenue sur 30 s |
| `cep4-third-party-intrusion` | `pipe_intrusion` | Détection vidéo de personne, véhicule ou pelleteuse, corrélée à une vibration > 4 mm/s |
| `cep5-leak-confirmed` | `pipe_leak_confirmed` | Fuite suspectée corrélée à un indice visuel (gaz, végétation desséchée) à ± 5 min |
| `cep6-sensor-anomaly` | `pipe_sensor_anomaly` | Pression figée, dérive de vibration ou de température |
| `cep7-alarm-stats` | `pipe_alarm_stats` | Statistique : alarmes par type sur une fenêtre glissante de N secondes (60 par défaut) |
| `cep8-rolling-stats` | `pipe_rolling_stats` | Statistique : moyenne et pic (pression, vibration, déséquilibre de débit) sur les 10 dernières valeurs par tronçon. Alimente les règles IF/THEN de la console |

Les seuils sont dans `thresholds` de [`data/reference.json`](data/reference.json), source unique pour le SQL, le simulateur et la console.
Règles complètes, table des seuils, limites et scénarios du simulateur : [docs/jobs-cep.md](docs/jobs-cep.md).

## Console opérateur

- **Liste des alertes épurée & orientée décision** : indicateurs dynamiques de décision CPLEX (`Plan Urgence`, `À optimiser`, `Plan en cours`, `Plan calculé`, `Plan appliqué`, `Clôturée`), filtre multi-critères (*Actives*, *Toutes*, *À traiter*, *Consigne appliquée*, *Plan en cours*, *Plan calculé*, *Plan appliqué*, *Clôturées*) et export CSV. Une seule alerte non clôturée est gardée par type ; le numéro d'ordre de travail et l'opérateur n'apparaissent qu'après la prise en charge.
- **Vue 360° du tronçon** : courbe de pression temps réel, détections vidéo (photo pour les fuites confirmées), historique des interventions, ordre de travail GMAO et évaluation des règles IF/THEN.
- **Menu ACTIONS** (alertes hors surpression et intrusion) : fermeture des vannes V41/V43, délestage P0-P2 et acquittement, boucle de contournement, intervention opérateur. Le solveur n'est actif qu'après l'action 3, et la clôture qu'après les 4 actions.
- **Consignes réflexes sans solveur** (alertes Medium `OVERPRESSURE` et `INTRUSION`) : l'opérateur choisit et paramètre une consigne directe, sans CPLEX. Pour la surpression : réduction du régime compresseur, ouverture de la vanne de délestage ou bridage du biométhane, avec pression cible et durée. Pour l'intrusion : sirène et gyrophare, patrouille drone, alerte astreinte et procédure DICT, ou fermeture télécommandée des vannes, avec durée de surveillance et seuil de vigilance. La consigne est tracée dans l'historique, publiée en `RULE_APPLIED` dans le journal GMAO / SCADA et le topic `gmao_workorders`, et l'alerte passe au badge *Consigne appliquée*.
- **Re-planification CPLEX** : solveur mathématique MILP (docplex) pour toute alerte (CRITICAL, HIGH, WARNING), insertion optimale de l'urgence dans le planning des techniciens sous contraintes de compétences et déplacement. L'application du plan met à jour la GMAO et est tracée dans l'historique de l'alerte.
- **Règles IF/THEN par criticité** : ajustement dynamique des paramètres du solveur (poids des retards, compétences requises, politique d'isolation de tronçon, seuil de délestage). Les conditions sont des expressions de la bibliothèque open source [`rule-engine`](https://github.com/zeroSteiner/rule-engine) 5.2.2 (BSD-3-Clause), par exemple `kind == 'LEAK_CONFIRMED' and min_pressure_bar < 56`.
- **Navigation par 11 onglets documentaires & analytiques** :
  - *Vue 360°* : supervision d'un tronçon et télé-mesures.
  - *Replanification* : planning Gantt, KPIs et comparaison baseline / optimisé.
  - *Alarmes critiques / Medium / Avertissement* : statistiques glissantes Flink CEP7.
  - *Cas d'usage* : matrice des 4 cas d'usage métiers (Linepack, Blending, Re-routing, DAS).
  - *Alarmes* : catalogue exhaustif des 6 types d'alarmes, conditions Flink SQL et règles associées.
  - *Événements* : dictionnaire des 12 topics Kafka et cycle de vie des ordres GMAO.
  - *Architecture* : schéma en 5 couches découplées et principes directeurs.
  - *Sources* : inventaire catégorisé des flux de données d'entrée (SCADA, Vision IA, Agrégats Flink).
  - *Décisions* : matrice opérationnelle liant détection Flink, règles IF/THEN et actions CPLEX.
- **Contrôle du simulateur** : boutons Démarrer / Arrêter / Reset du flux d'événements.

API HTTP, codes de retour, métriques et variables d'environnement : [docs/console.md](docs/console.md).

## Contenu du dossier

| Fichier | Rôle |
|---|---|
| `00-namespace.yaml` | Namespace `pipeline-rto` |
| `01-kafka.yaml` | Broker Kafka (`broker:29092`) |
| `02-schema-registry.yaml` | Schema Registry (écoute sur l'IP du pod, jamais `0.0.0.0`) |
| `03-flink.yaml` | JobManager, TaskManager, Route `flink-ui`, sidecar `sql-resubmit-watchdog` |
| `04-rbac.yaml` | ServiceAccount, SCC `anyuid`, droits sur le namespace |
| `06-kafka-topics.yaml` | Job d'initialisation : création des 12 topics |
| `08-flink-sql-pipeline.tmpl.yaml` | **Source** des 8 jobs CEP : le SQL avec des jetons `{{seuil}}` |
| `08-flink-sql-pipeline.yaml` | **Généré** par `sync_config.py`. Ne pas éditer à la main. |
| `09-operator-console.yaml` | Console (ConfigMaps dont `operator-console-assets` pour la photo, Deployment, Service, Route, ServiceMonitor). Copies embarquées **générées** |
| `10-pipeline-simulator.yaml` | Simulateur (démarre à `replicas: 0`) |
| `flink-sql-resubmit-pod.yaml` | Pod manuel de re-soumission des jobs SQL |
| `console/` | Sources de la console : `app.py`, `pipeline_solver.py`, `rules.py` (règles IF/THEN, bibliothèque `rule-engine`), `index.html`, `app.js`, `leak_confirmed.jpg` (photo des fuites confirmées), `test_solver.py`, `test_rules.py`, `test_integration.py` |
| `data/reference.json` | Référentiel : seuils, règles IF/THEN, tronçons, opérateurs, techniciens, planning de maintenance |
| `sync_config.py` | Propage seuils et sources de la console vers les fichiers générés (`--check` pour vérifier) |
| `launch.ps1` | Lanceur automatisé Windows |
| `start.sh`, `status.sh`, `sim.sh`, `reset.sh` | Scripts d'exploitation |
| `test_cep.py` | Validation de bout en bout des sorties CEP |
| `docs/` | Documentation détaillée |

> La numérotation saute `05` et `07`. C'est un héritage du projet d'origine, sans impact fonctionnel.

Après toute modification de `data/reference.json` ou de `console/`, lancer `python sync_config.py` puis `oc apply` (voir [docs/exploitation.md](docs/exploitation.md#seuils-et-synchronisation)).

## Documentation

| Document | Contenu |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Flux, composants, topics, schémas de messages, sévérités |
| [docs/cas-usage.md](docs/cas-usage.md) | Les 4 cas d'usage métiers cibles (Linepack, Blending biométhane/H2, Re-routing, DAS) |
| [docs/jobs-cep.md](docs/jobs-cep.md) | Règles des 8 jobs, seuils, limites, scénarios |
| [docs/console.md](docs/console.md) | Fonctions, indicateurs décisionnels, API, variables d'environnement |
| [docs/exploitation.md](docs/exploitation.md) | Déploiement, seuils, validation, reprise de CRC, dépannage |
| [docs/securite.md](docs/securite.md) | Limites assumées et mesures de sécurité de la démo |

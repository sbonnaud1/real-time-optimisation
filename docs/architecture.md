# Architecture

Vue d'ensemble de la chaîne : simulateur → Kafka → Flink SQL (CEP) → console opérateur.
Tout tourne dans le namespace `pipeline-rto` d'OpenShift / CRC.

## Flux

```mermaid
flowchart LR
    SIM[pipeline-simulator<br/>Python] -->|pipe_timeseries<br/>pipe_video_events| K[(Kafka<br/>broker:29092)]
    K --> F[Flink SQL<br/>8 jobs CEP]
    F -->|6 topics d'alarme<br/>pipe_alarm_stats<br/>pipe_rolling_stats| K
    K --> C[operator-console<br/>Flask + waitress<br/>règles IF/THEN]
    C -->|gmao_workorders<br/>solver_results| K
    C -->|CPLEX / docplex| S[Re-planification]
    C -.->|scale 0/1| SIM
    SR[Schema Registry] --- K
```

## Composants

| Composant | Manifeste | Rôle |
|---|---|---|
| Kafka | `01-kafka.yaml` | Broker unique, `broker:29092` (PLAINTEXT, interne au namespace) |
| Schema Registry | `02-schema-registry.yaml` | Écoute sur l'IP du pod, jamais `0.0.0.0` |
| Flink | `03-flink.yaml` | JobManager, TaskManager, Route `flink-ui`, sidecar `sql-resubmit-watchdog` qui re-soumet les jobs SQL disparus |
| RBAC | `04-rbac.yaml` | ServiceAccount, SCC `anyuid`, droits sur le namespace |
| Topics | `06-kafka-topics.yaml` | Job d'initialisation : création des 12 topics |
| Jobs CEP | `08-flink-sql-pipeline.yaml` | 8 jobs Flink SQL (généré, voir [exploitation](exploitation.md#seuils-et-synchronisation)) |
| Console | `09-operator-console.yaml` | Application Flask + waitress, Service, Route, ServiceMonitor. Évalue les règles IF/THEN qui ajustent les variables du solveur ([console](console.md#règles-ifthen-sur-les-variables-du-solveur)) |
| Simulateur | `10-pipeline-simulator.yaml` | Démarre à `replicas: 0`, piloté par la console |

## Topics Kafka (12)

| Topic | Producteur | Contenu |
|---|---|---|
| `pipe_timeseries` | simulateur | Mesures par tronçon |
| `pipe_video_events` | simulateur | Détections vidéo |
| `pipe_leak_suspected` | CEP1 | Fuite suspectée |
| `pipe_flow_imbalance` | CEP2 | Déséquilibre de débit |
| `pipe_overpressure` | CEP3 | Surpression |
| `pipe_intrusion` | CEP4 | Intrusion tierce |
| `pipe_leak_confirmed` | CEP5 | Fuite confirmée |
| `pipe_sensor_anomaly` | CEP6 | Anomalie capteur |
| `pipe_alarm_stats` | CEP7 | Statistiques d'alarmes par fenêtre glissante |
| `pipe_rolling_stats` | CEP8 | Moyenne, pic et creux sur les 10 dernières valeurs par tronçon (entrée des règles IF/THEN) |
| `gmao_workorders` | console | Ordres de travail et transitions de cycle de vie |
| `solver_results` | console | Résultats de la re-planification CPLEX |

## Schémas des messages

| Topic | Champs |
|---|---|
| `pipe_timeseries` | `section_id`, `pressure_bar`, `flow_in_m3h`, `flow_out_m3h`, `temp_c`, `vibration_mm_s`, `producer_ts` |
| `pipe_video_events` | `camera_id`, `section_id`, `detection_class`, `confidence`, `image_ref`, `producer_ts` |
| `pipe_alarm_stats` | `window_start`, `window_end`, `severity`, `alarm_type`, `alarms`, `sections`, `window_s`, `detection_ts` |
| `pipe_rolling_stats` | `section_id`, `avg_pressure_bar`, `max_pressure_bar`, `min_pressure_bar`, `avg_vibration_mm_s`, `max_vibration_mm_s`, `avg_temp_c`, `avg_imbalance_pct`, `max_imbalance_pct`, `n`, `detection_ts` |

Les topics d'alarme CEP1 à CEP6 portent le tronçon concerné et les valeurs qui ont déclenché la règle (voir [jobs-cep.md](jobs-cep.md)).

## Référentiel

[`data/reference.json`](../data/reference.json) contient :

- les **seuils de détection** (`thresholds`), lus par le SQL, le simulateur et la console ;
- la taille de fenêtre `rolling_n` (CEP8) et les **règles IF/THEN** (`rules`) de la console ;
- 6 tronçons `S01` à `S06` (110 km au total) ;
- 3 opérateurs `OP1` à `OP3` et 6 techniciens `T1` à `T6` ;
- un plan de maintenance de 24 créneaux de 30 minutes.

## Sévérités et priorités GMAO

| Topic | Type | Sévérité | Priorité GMAO |
|---|---|---|---|
| `pipe_leak_confirmed` | `LEAK_CONFIRMED` | CRITICAL | P0 (ordre `EM-9xxx`) |
| `pipe_overpressure` | `OVERPRESSURE` | HIGH | P1 |
| `pipe_intrusion` | `INTRUSION` | HIGH | P1 |
| `pipe_leak_suspected` | `LEAK_SUSPECTED` | WARNING | P2 |
| `pipe_flow_imbalance` | `FLOW_IMBALANCE` | WARNING | P2 |
| `pipe_sensor_anomaly` | `SENSOR_ANOMALY` | WARNING | P2 |

Identifiants : alertes `A-NNNN`, ordres de travail `WO-7xxx` et `EM-9xxx`.

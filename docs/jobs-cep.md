# Jobs CEP (Flink SQL)

Huit jobs, définis dans [`08-flink-sql-pipeline.tmpl.yaml`](../08-flink-sql-pipeline.tmpl.yaml). Les valeurs de seuil du SQL sont des jetons `{{nom}}` remplacés par `sync_config.py` à partir de [`data/reference.json`](../data/reference.json).

## Règles

| Job (`pipeline.name`) | Topic de sortie | Règle |
|---|---|---|
| `cep1-rapid-pressure-drop` | `pipe_leak_suspected` | `MATCH_RECOGNIZE` A B* C en 2 min : départ entre 40 et 70 bar, puis chute ≥ 3 bar |
| `cep2-flow-imbalance` | `pipe_flow_imbalance` | Fenêtre `TUMBLE` 30 s : déséquilibre débit entrant / sortant > 8 % sur au moins 3 mesures |
| `cep3-overpressure` | `pipe_overpressure` | Fenêtre `TUMBLE` 30 s : `MIN(pression)` > 80 bar (PMS) sur au moins 3 mesures |
| `cep4-third-party-intrusion` | `pipe_intrusion` | Détection vidéo `PERSON` / `VEHICLE` / `EXCAVATOR` (confiance ≥ 0,6) corrélée à une vibration > 4 mm/s à ± 60 s |
| `cep5-leak-confirmed` | `pipe_leak_confirmed` | Fuite suspectée (CEP1) corrélée à une détection vidéo `GAS_CLOUD` ou `VEGETATION_DIEBACK` à ± 5 min |
| `cep6-sensor-anomaly` | `pipe_sensor_anomaly` | Fenêtre `TUMBLE` 30 s, au moins 5 mesures. `STUCK_PRESSURE` : étendue de pression < 0,01 bar. `VIBRATION_DRIFT` : vibration moyenne entre 2,5 et 4 mm/s. `TEMP_DRIFT` : température moyenne > 20 °C |
| `cep7-alarm-stats` | `pipe_alarm_stats` | Statistique, pas une détection : fenêtre glissante `HOP` de **N secondes**, pas de 10 s, sur les 6 topics d'alarme. Une ligne par type d'alarme avec le nombre d'alarmes et de tronçons concernés |
| `cep8-rolling-stats` | `pipe_rolling_stats` | Statistique, pas une détection : agrégat `OVER ... ROWS BETWEEN N-1 PRECEDING AND CURRENT ROW` sur `pipe_timeseries`, par tronçon. Pour chaque mesure : moyenne, pic (max) et creux (min) de la pression, moyenne et pic de la vibration, température moyenne, moyenne et pic du déséquilibre de débit, sur les **N dernières valeurs** (N = 10). Alimente les règles IF/THEN de la console |

## Seuils (`thresholds`)

| Clé | Valeur par défaut | Utilisé par |
|---|---|---|
| `pressure_range_min_bar` / `pressure_range_max_bar` | 40 / 70 | CEP1 (plage de départ) |
| `leak_progressive_bar` | 1 | CEP1 |
| `leak_drop_bar` | 3 | CEP1 (chute minimale) |
| `leak_window_min` | 2 | CEP1 (durée du motif) |
| `imbalance_pct` | 8 | CEP2 (le ratio `imbalance_ratio` du SQL en est dérivé par `sync_config.py`) |
| `window_s` | 30 | CEP2, CEP3 |
| `min_readings` | 3 | CEP2, CEP3 |
| `overpressure_bar` | 80 | CEP3 |
| `vibration_mm_s` | 4 | CEP4 ; borne haute de `VIBRATION_DRIFT` dans CEP6 |
| `video_confidence` | 0,6 | CEP4, CEP5 |
| `intrusion_window_s` | 60 | CEP4 |
| `leak_confirm_window_min` | 5 | CEP5 |
| `anomaly_window_s` | 30 | CEP6 |
| `anomaly_min_readings` | 5 | CEP6 |
| `stuck_range_bar` | 0,01 | CEP6 (`STUCK_PRESSURE`) |
| `drift_vibration_mm_s` | 2,5 | CEP6 (`VIBRATION_DRIFT`) |
| `drift_temp_c` | 20 | CEP6 (`TEMP_DRIFT`) |
| `alarm_stats_window_s` | 60 | CEP7 (N) |
| `rolling_n` | 10 | CEP8 (nombre de valeurs de la fenêtre ; le SQL utilise `rolling_n - 1` PRECEDING, calculé par `sync_config.py`) |

Procédure de modification : voir [exploitation.md](exploitation.md#seuils-et-synchronisation).

## Limites

**CEP6.** Un capteur totalement muet n'émet aucune mesure, donc aucune fenêtre et aucune alerte. Ce cas n'est pas détectable en SQL pur ; il demande une supervision de présence côté infrastructure.

**CEP7.**

- Il travaille en temps de traitement (horloge du serveur), pour émettre même quand les alarmes sont rares. Les comptes se rapportent donc à l'heure d'arrivée dans Flink.
- Un type sans alarme dans la fenêtre ne produit aucune ligne : la console traite l'absence de ligne récente comme zéro.
- N doit être un multiple de 10 s (pas de la fenêtre glissante).
- Il compte les sorties brutes des jobs CEP, avant la déduplication de la console (délai de 90 s par type et tronçon). Les chiffres peuvent donc dépasser le nombre d'alertes affichées.

**CEP8.**

- Il émet une ligne par mesure et par tronçon (une mesure toutes les 2 s par tronçon). Une fenêtre de 10 valeurs couvre donc environ 20 s.
- Tant que moins de N mesures sont arrivées pour un tronçon, la ligne porte `n < N` : la console l'ignore.
- Il travaille sur l'heure de l'événement (`event_time`). Un événement hors ordre peut être écarté par Flink.
- La console ne retient que la dernière ligne de chaque tronçon et la considère périmée au-delà de 30 s (`ROLLING_STALE_S`) : une règle sur une métrique absente est fausse, jamais en erreur.
- Ce job ne produit aucune alerte. Seules les règles de la console l'utilisent (voir [console.md](console.md#règles-ifthen-sur-les-variables-du-solveur)).

## Scénarios du simulateur

Le simulateur enchaîne, toutes les 30 s (`CYCLE_INTERVAL`) : **fuite → intrusion → déséquilibre de débit → surpression → anomalie capteur** (ordre modifiable avec `SCENARIO_ORDER`).

- Le scénario `sensor` fait tourner les trois profils CEP6 (pression figée, dérive de vibration, dérive de température) d'un cycle à l'autre.
- Un battement vidéo `CLEAR` est émis un tick sur trois.
- Les fuites se produisent sur les tronçons `S03`, `S05`, `S02` et `S04`. Sur `S05`, l'indice visuel est `VEGETATION_DIEBACK` (végétation desséchée) plutôt qu'un nuage de gaz.

Variables d'environnement du simulateur : `KAFKA_BOOTSTRAP`, `TS_TOPIC`, `VIDEO_TOPIC`, `CYCLE_INTERVAL` (30), `BACKGROUND_INTERVAL` (5), `STEP_SECONDS` (2), `SCENARIO_ORDER` (`leak,intrusion,imbalance,overpressure,sensor`), `REFERENCE_FILE` (`/data/reference.json`).

`maop_bar` et `nominal_pressure_bar` par tronçon restent des données descriptives de la console ; la pression nominale du simulateur (`NOMINAL_PRESSURE = 60.0`) n'est pas dans `thresholds`.

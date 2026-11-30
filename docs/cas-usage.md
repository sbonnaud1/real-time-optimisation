# Cas d'Usage Cibles (Vision Métier & Architecture)

Ce document formalise les cas d'usage métiers issus du document de référence (*Pipeline Gazier : Confluent Kafka, Apache Flink, Moteur de Règles & IBM CPLEX*).

---

## Matrice des 4 Cas d'Usage Majeurs

```mermaid
flowchart LR
    subgraph UC1["UC-1 : Linepack & Énergie"]
        direction TB
        E1["Flink: Bilan dynamique"] --> R1["Règles: Plafond MAOP"] --> O1["CPLEX: Sur-compression Heures Creuses"]
    end
    subgraph UC2["UC-2 : Qualité Gaz Vert"]
        direction TB
        E2["Flink: Indice de Wobbe"] --> R2["Règles: Bridage 50%"] --> O2["CPLEX: Blending gaz naturel"]
    end
    subgraph UC3["UC-3 : Isolement & Re-routing"]
        direction TB
        E3["Flink: Rupture / Fuite"] --> R3["Règles: Vannes sous 50ms"] --> O3["CPLEX: Équipes + Boucle secondaire"]
    end
    subgraph UC4["UC-4 : Maintenance DAS"]
        direction TB
        E4["Flink: Spectres acoustiques"] --> R4["Règles: Alerte prédictive P1"] --> O4["CPLEX: Tournées multi-jours"]
    end
```

---

### UC-1 : Équilibrage dynamique & Optimisation énergétique du Linepack
* **Problématique** : Pics de consommation hivernaux. Faire tourner les stations de compression en heures pleines engendre d'importants surcoûts d'électricité et de gaz carburant.
* **1. Couche EDA (Kafka + Flink)** :
  * Ingestion des débits de soutirage industriels et prévisions météo.
  * Flink calcule en continu le volume de gaz sous pression emmagasiné dans la canalisation (*Linepack*) et projette une rupture de pression contractuelle sous 4h (`LINEPACK_DEPLETION_RISK`).
* **2. Couche Règles (IF/THEN)** :
  * Vérification du respect de la pression maximale admissible (MAOP 80 bar).
  * Exclusion automatique du compresseur C3 s'il est en maintenance dans moins de 48h.
  * Transmission des grilles tarifaires électriques à CPLEX.
* **3. Couche Optimisation (IBM CPLEX)** :
  * Résolution d'un programme d'optimisation horaire : sur-comprimer en heures creuses (électricité 18% moins chère) pour stocker l'énergie dans le tube avant la pointe du soir.
* **Bénéfice** : Réduction de 15 à 20% des coûts énergétiques de compression et garantie de pression aux points de livraison.

---

### UC-2 : Injection de Gaz Verts & Contrôle Qualité (Biométhane / Hydrogène Blending)
* **Problématique** : L'injection de biométhane agricole ou d'hydrogène fait varier le pouvoir calorifique (Indice de Wobbe) et risque d'endommager les brûleurs et turbines des clients industriels en aval.
* **1. Couche EDA (Kafka + Flink)** :
  * Les chromatographes aux postes d'injection publient la composition chimique toutes les 10s.
  * Flink détecte instantanément si l'Indice de Wobbe descend sous 13.4 kWh/m³ ou si le taux de H₂ dépasse 5% pendant plus de 30s (`GAS_QUALITY_DRIFT`).
* **2. Couche Règles (IF/THEN)** :
  * Action de protection réflexe : consigne automatique de bridage de 50% de l'unité d'injection au plus faible pouvoir calorifique.
  * Qualification de l'OT urgent avec compétences `["INSTRU", "GAZ_VERT"]`.
* **3. Couche Optimisation (IBM CPLEX)** :
  * CPLEX calcule l'ouverture optimale des vannes d'alimentation en gaz naturel riche pour enrichir le mélange sur la boucle, permettant de lever le bridage et d'absorber 100% de la production de gaz vert.
* **Bénéfice** : Zéro rejet de biométhane, respect des contrats de qualité et accélération de la décarbonation.

---

### UC-3 : Détection de Rupture, Isolement de Vannes & Re-routing des Flux
* **Problématique** : Une agression mécanique (pelleteuse) ou une corrosion crée une fuite critique. Isoler le tronçon coupe l'alimentation principale d'une zone industrielle.
* **1. Couche EDA (Kafka + Flink)** :
  * Corrélation temps réel par Flink CEP4/CEP5 de l'onde de choc de pression et de la détection vidéo (`LEAK_CONFIRMED`).
  * Flink CEP8 fournit le débit de fuite et la pression résiduelle.
* **2. Couche Règles (IF/THEN)** :
  * Ordre de sécurité automatique : fermeture sous 50ms des vannes encadrantes V41/V43.
  * Règle de délestage : autorisation de reporter les tâches préventives de priorité P0-P2 (`R-H2`, `R-C1`).
* **3. Couche Optimisation (IBM CPLEX)** :
  * Double optimisation CPLEX : 1. Dispatching d'urgence des équipes techniques (soudure/ATEX). 2. Re-routing hydraulique du gaz sur la boucle secondaire pour maintenir la livraison client.
* **Bénéfice** : Réduction du temps de réaction de plusieurs minutes à quelques secondes et maintien de l'activité économique aval.

---

### UC-4 : Maintenance Prédictive & Diagnostic Capteurs Avancé (DAS / Acoustique)
* **Problématique** : Fissures naissantes, corrosion et fatigue des compresseurs causent des ruptures si elles ne sont pas anticipées.
* **1. Couche EDA (Kafka + Flink)** :
  * Fibre optique acoustique (DAS) et capteurs de vibration piézoélectriques.
  * Flink analyse les spectres vibratoires sur 1h et repère les signatures de dégradation précoce (`PREDICTIVE_MAINTENANCE_ALERT`).
* **2. Couche Règles (IF/THEN)** :
  * Si indice d'usure > 75%, conversion de l'inspection annuelle en ordre de travail préventif prioritaire (P1).
  * Adaptation des seuils d'alerte Flink sur le secteur en mode dégradé.
* **3. Couche Optimisation (IBM CPLEX)** :
  * CPLEX regroupe géographiquement les interventions prédictives sur les 5 prochains jours pour minimiser les temps de trajet et les coûts de maintenance.
* **Bénéfice** : Élimination des pannes imprévues, allongement de la durée de vie des actifs et sécurité maximale des installations.

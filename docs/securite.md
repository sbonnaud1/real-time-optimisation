# Sécurité et limites de la démo

Cette démo est faite pour un poste de travail ou un cluster de test, pas pour la production. Le dépôt est public : aucun secret n'y figure.

## Limites assumées

- **Console sans authentification** : les endpoints `POST` (`solve`, `apply`, `ack`, `take`, `close`, `sim/start`, `sim/stop`, `reset`) sont ouverts à toute personne qui atteint la Route. L'`operator_id` des transitions est déclaratif, il n'identifie personne. À protéger (OAuth proxy, NetworkPolicy) avant tout usage partagé.
- **SCC `anyuid`** : `04-rbac.yaml` l'accorde pour faire tourner les images Kafka et Flink. Ce n'est pas du moindre privilège.
- **Images `docker.io`** : Kafka, Schema Registry, Flink, le job d'initialisation des topics et `flink-sql-resubmit-pod.yaml` n'ont pas d'équivalent minimal sur `registry.redhat.io` dans cette démo. Exception assumée ; à remplacer en production.
- **Flux en clair** : Kafka (`PLAINTEXT`) et Schema Registry (HTTP) restent internes au namespace. Le TLS n'est activé que sur les Routes (terminaison edge avec redirection).
- **État en mémoire** : alertes et historique sont perdus au redémarrage de la console.

## Mesures en place

- **Console et simulateur** : conteneurs non-root, `drop ALL`, écoute sur l'IP du pod (jamais `0.0.0.0`), limites de ressources, sondes de santé.
- **Conteneurs tiers** : `allowPrivilegeEscalation: false` sur Kafka, Schema Registry, Flink et le job des topics. `drop ALL` est appliqué à Kafka, Schema Registry et au job des topics. Les conteneurs Flink le gardent désactivé, car leur entrypoint démarre en root puis bascule vers l'utilisateur `flink` via `gosu`.
- **Entrées** : opérateur et action validés côté serveur (400 si inconnus), commentaire limité à 200 caractères imprimables, identifiants d'alerte contrôlés par expression régulière.
- **Export CSV** : cellules commençant par `=`, `+`, `-` ou `@` neutralisées contre l'injection de formule.
- **Erreurs et journaux** : le solveur journalise le détail côté serveur et renvoie un message générique ; les logs JSON ne contiennent pas le contenu des requêtes.
- **Règles IF/THEN** : définies côté serveur dans `reference.json`, jamais fournies par le client. Pas d'`eval` : les conditions sont des expressions de la bibliothèque open source `rule-engine` 5.2.2 (BSD-3-Clause, paquet épinglé), un langage qui n'est pas Python (pas d'import ni d'accès aux attributs). Le moteur ([`rules.py`](../console/rules.py)) la restreint encore : contexte typé sur une liste fermée de champs (un champ inconnu est rejeté au chargement), expression limitée à 300 caractères, et chaque valeur produite est bornée avant d'être passée au solveur. Une clé inconnue ou hors bornes est rejetée.
- **Tag de l'image Python** : `ubi9/python-312-minimal` est épinglée sur `9.9` (tag de version mineure, qui reçoit les correctifs de sécurité). Pour un déploiement strictement reproductible, utiliser un tag daté (par exemple `9.9-1795231781`) ou un digest.

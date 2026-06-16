# Nebula-KV

**Cloud-Native KV-Store distribué** — Mini-Projet NoSQL & Systèmes Distribués  
M1 ISDR — SI/RSC | Université de Nouakchott | 2024–2025

---

## Présentation

Nebula-KV est un moteur de stockage clé-valeur distribué inspiré de l'architecture Dynamo (Amazon, SOSP'07). Il est conçu pour répondre à trois contraintes caractéristiques des infrastructures Cloud modernes :

- **Write-heavy workload** : absorption de flux continus (IoT, logs, transactions) via un moteur LSM-Tree.
- **Élasticité sans friction** : ajout/retrait de nœuds à chaud grâce au Consistent Hashing et aux VNodes.
- **Réactivité événementielle** : diffusion immédiate de chaque modification d'état via un connecteur CDC Kafka.

---

## Architecture

Le cluster est composé de 3 nœuds Python/FastAPI orchestrés par Docker Compose. Chaque nœud tourne sur le port interne 8000, exposé sur les ports hôtes 8001, 8002 et 8003. Un nœud est élu leader par le protocole Raft et envoie des heartbeats aux deux followers toutes les 1,5 secondes. Chaque nœud maintient localement un pipeline WAL → Memtable → SSTable persisté sur un volume Docker dédié. Deux services d'infrastructure sont partagés par tous les nœuds : Redis pour le cache de lecture et Kafka pour la diffusion des événements CDC.

---

## Stack technique

Le projet utilise **Python 3.11 avec FastAPI** pour la logique de chaque nœud (API REST, stockage, consensus). **Docker Compose** orchestre l'ensemble du cluster. **Apache Kafka 3.7** sert de bus de messages pour le Change Data Capture. **Redis 7** assure le cache de lecture avec un TTL de 60 secondes. **httpx** gère la communication HTTP synchrone entre les nœuds.

---

## Mécanismes implémentés

### 1. Moteur LSM-Tree (Objectif 1)

Chaque nœud maintient un pipeline WAL → Memtable → SSTable. Le **WAL** (Write-Ahead Log) journalise chaque écriture avant tout traitement pour garantir la durabilité. La **Memtable** est une table en mémoire RAM qui absorbe les écritures à très faible latence. Dès que la memtable atteint 5 entrées, elle est automatiquement vidée (flush) vers un fichier `sstable_<timestamp>.json` écrit sur le volume Docker. Au démarrage du nœud, la fonction `_load_sstables_from_disk()` recharge tous les fichiers SSTable existants, garantissant la persistance des données après un redémarrage du conteneur.

### 2. Consistent Hashing + VNodes (Objectif 2)

La distribution des clés repose sur un anneau de hachage MD5 avec 3 VNodes par nœud physique. La fonction `get_responsible_nodes(key)` retourne les 3 nœuds responsables d'une clé en parcourant l'anneau dans le sens horaire à partir du hash de la clé. Le facteur de réplication est RF = 3. Cette approche garantit une stabilité d'au moins 99 % des clés lors d'un changement de topologie du cluster, contrairement à un hachage modulo classique.

### 3. Modèle Clé-Valeur + Redis cache (Objectif 3)

Le modèle KV a été retenu plutôt que le modèle Document (MongoDB) car les cas d'usage ciblés (capteurs IoT, sessions, compteurs) nécessitent un accès direct par clé exacte sans requêtes complexes sur des sous-champs. Redis est utilisé uniquement comme cache de lecture, pas comme stockage primaire. `cache_get()` est interrogé avant toute lecture disque. `cache_set()` est rempli après chaque lecture ou écriture réussie. `cache_delete()` est appelé à chaque écriture pour invalider l'entrée correspondante.

### 4. Quorum W=2 / RF=3 (Objectif 4)

Chaque écriture est envoyée aux 3 nœuds responsables de la clé. L'opération est considérée comme réussie si au moins 2 ACKs sont reçus. Si le quorum n'est pas atteint, le système retourne une erreur HTTP 500, privilégiant la cohérence des données sur la disponibilité du service.

### Bonus A+ — Hinted Handoff

Si un nœud responsable est temporairement inaccessible, l'écriture est conservée localement sous la forme `__hint__<node>__<key>` et sera retransmise au nœud défaillant dès son retour. Ce mécanisme est directement inspiré de l'architecture Dynamo d'Amazon (2007).

### 5. CDC Kafka (Objectif 5)

Chaque écriture validée par le quorum publie un événement JSON dans le topic `kv-changes`. Cet événement contient la clé, la valeur, le nœud coordinateur, un horodatage, le nombre d'ACKs, la liste des nœuds responsables et l'identité du leader Raft courant. Ce mécanisme transforme Nebula-KV en système réactif : tout microservice abonné reçoit instantanément notification de chaque modification.

### Raft — Élection du leader

Le protocole Raft simplifié gère l'élection du leader pour la coordination des métadonnées du cluster. Lorsqu'un nœud ne reçoit aucun heartbeat pendant un délai aléatoire de 3 à 6 secondes, il incrémente son terme, se déclare candidat, vote pour lui-même et envoie `POST /raft/vote` aux autres nœuds. S'il obtient la majorité des voix, il devient leader et émet des heartbeats toutes les 1,5 secondes via `POST /raft/heartbeat`.

---

## Positionnement CAP

Nebula-KV est un système **CP** (Consistent + Partition-tolerant). La consistance est forte grâce au quorum W=2, ce qui garantit l'intégrité des données dans les cas d'usage IoT et financier. La disponibilité est partielle : le système retourne HTTP 500 si le quorum n'est pas atteint plutôt que de risquer une divergence. La tolérance aux partitions est assurée par le Hinted Handoff et les retries HTTP. Les métadonnées du cluster sont gérées par Raft qui assure une source unique de vérité.

---

## Structure du projet

```
nebula-kv/
├── app/
│   ├── node.py            # Logique principale du nœud KV
│   ├── requirements.txt   # Dépendances Python
│   └── Dockerfile         # Image du nœud
├── docker-compose.yml     # Orchestration du cluster
└── bench.py               # Script de benchmarking (N=100 ops)
```

---

## Prérequis

- Docker ≥ 20.x
- Docker Compose ≥ 2.x

---

## Démarrage rapide

**1. Démarrer le cluster**

```bash
docker compose up --build
```

Cette commande démarre les 3 nœuds Nebula-KV ainsi que Kafka et Redis.

**2. Vérifier l'état Raft**

```bash
curl http://localhost:8001/raft/status
curl http://localhost:8002/raft/status
curl http://localhost:8003/raft/status
```

Le résultat attendu est un leader élu, deux followers et un terme identique sur les 3 nœuds.

**3. Écrire une clé**

```bash
curl -X POST http://localhost:8001/set \
  -H "Content-Type: application/json" \
  -d '{"key": "temperature", "value": "38.5"}'
```

**4. Lire depuis un autre nœud**

```bash
curl http://localhost:8002/get/temperature
```

**5. Supprimer une clé**

```bash
curl -X DELETE http://localhost:8001/delete/temperature
```

**6. Health check**

```bash
curl http://localhost:8001/health
```

---

## Endpoints API

- `POST /set` — écriture avec quorum et CDC Kafka
- `GET /get/{key}` — lecture via Redis cache, puis disque, puis répliques
- `DELETE /delete/{key}` — suppression locale
- `GET /health` — état complet du nœud
- `GET /raft/status` — rôle, terme et leader Raft
- `POST /raft/vote` — endpoint interne pour le vote Raft
- `POST /raft/heartbeat` — endpoint interne pour le heartbeat du leader
- `POST /internal/write` — endpoint interne pour la réplication
- `GET /internal/read/{key}` — endpoint interne pour la lecture sur réplique

---

## Benchmarking

```bash
pip install httpx
python bench.py
```

Le script exécute 100 écritures sur le nœud 1 et 100 lectures sur le nœud 2. Les écritures affichent une latence moyenne de 25 à 40 ms en raison du coût du quorum HTTP synchrone et du flush Kafka. Les lectures affichent une latence moyenne de 2 à 5 ms grâce au cache Redis. Le throughput en écriture est d'environ 25 à 40 ops/s et en lecture d'environ 200 à 500 ops/s.

---

## Arrêt du cluster

```bash
docker compose down
```

Pour supprimer aussi les volumes et effacer les données SSTable :

```bash
docker compose down -v
```

---

## Référence bibliographique

DeCandia, G., Hastorun, D., Jampani, M., et al. (2007). Dynamo: Amazon's Highly Available Key-value Store. Proceedings of the 21st ACM SOSP, Stevenson, WA, USA.

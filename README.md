# TP9 — Intégration et Manipulation de Données avec Kafka

> Matière : SoA et Architecture Microservices  
> Enseignant : Dr. Salah Gontara  
> Classe : 4Info — A.U. 2025/2026

## Description

Architecture de streaming de données en temps réel utilisant Apache Kafka 4.2 en mode KRaft,
Node.js et PostgreSQL. Le système produit des événements de capteurs IoT, les consomme
via Kafka et les persiste en base de données, avec une API REST pour les consulter.

## Architecture
Producer (Node.js)
│
▼
Kafka Broker (KRaft, port 9092)
│
▼
Consumer (Node.js) ──► PostgreSQL (table kafka_messages)
│
▼
API REST Express (port 4000)

## Technologies utilisées

| Technologie | Version | Rôle |
|-------------|---------|------|
| Apache Kafka | 4.2.0 | Broker de messages (mode KRaft) |
| Node.js | 24.x | Runtime JavaScript |
| KafkaJS | 2.x | Client Kafka pour Node.js |
| Express.js | 4.x | API REST |
| PostgreSQL | 18 | Base de données |
| pg | 8.x | Client PostgreSQL pour Node.js |

## Structure du projet
tp9-kafka/
├── .env.example      ← Variables d'environnement (template)
├── .gitignore
├── package.json
├── db.js             ← Connexion PostgreSQL
├── producer.js       ← Producteur Kafka (capteur IoT simulé)
├── consumer.js       ← Consommateur Kafka + insertion DB
└── api.js            ← API REST Express

## Prérequis

- [Node.js 18+](https://nodejs.org)
- [Java 17+](https://adoptium.net)
- [Apache Kafka 4.2](https://kafka.apache.org/downloads)
- [PostgreSQL 18](https://www.postgresql.org/download)

## Installation

### 1. Cloner le projet

```bash
git clone https://github.com/OmarAbdallah25/tp9-kafka.git
cd tp9-kafka
npm install
```

### 2. Configurer les variables d'environnement

```bash
cp .env.example .env
```

Édite `.env` avec tes valeurs :

```env
KAFKA_BROKER=localhost:9092
KAFKA_TOPIC=test-topic
DB_HOST=localhost
DB_PORT=5433
DB_USER=postgres
DB_PASSWORD=ton_mot_de_passe
DB_NAME=tp9kafka
PORT=4000
```

### 3. Initialiser Kafka (KRaft)

```powershell
cd C:\kafka
$KAFKA_CLUSTER_ID = (.\bin\windows\kafka-storage.bat random-uuid | Select-Object -Last 1)
.\bin\windows\kafka-storage.bat format --standalone -t $KAFKA_CLUSTER_ID -c .\config\server.properties
```

### 4. Démarrer Kafka

```powershell
.\bin\windows\kafka-server-start.bat config\server.properties
```

### 5. Créer le topic

```powershell
.\bin\windows\kafka-topics.bat --create --partitions 3 --replication-factor 1 --topic test-topic --bootstrap-server localhost:9092
```

### 6. Créer la base de données PostgreSQL

```sql
CREATE DATABASE tp9kafka;

CREATE TABLE kafka_messages (
  id         SERIAL PRIMARY KEY,
  topic      VARCHAR(255) NOT NULL,
  partition  INT NOT NULL,
  "offset"   BIGINT NOT NULL,
  key        VARCHAR(255),
  payload    JSONB,
  created_at TIMESTAMP DEFAULT NOW()
);
```

## Démarrage

Lance chaque composant dans un terminal séparé :

```bash
# Terminal 1 — Consommateur (avant le producteur)
node consumer.js

# Terminal 2 — Producteur
node producer.js

# Terminal 3 — API REST
node api.js
```

## API REST — Endpoints

| Méthode | Endpoint | Description |
|---------|----------|-------------|
| GET | `/messages` | 50 derniers messages |
| GET | `/messages/:id` | Message par ID |
| GET | `/messages/topic/:topic` | Messages par topic |
| GET | `/stats` | Statistiques globales |

### Exemples

```bash
# Tous les messages
curl http://localhost:4000/messages

# Message par ID
curl http://localhost:4000/messages/1

# Statistiques
curl http://localhost:4000/stats
```

### Exemple de réponse `/messages`

```json
[
  {
    "id": 1,
    "topic": "test-topic",
    "partition": 0,
    "offset": "0",
    "key": "sensor-01",
    "payload": {
      "deviceId": "sensor-01",
      "temperature": 24.73,
      "humidity": 58.21,
      "createdAt": "2026-05-12T20:00:00.000Z"
    },
    "created_at": "2026-05-12T20:00:01.000Z"
  }
]
```

## Flux de données

1. **Producer** génère toutes les secondes un événement JSON simulant un capteur IoT
2. **Kafka** reçoit et distribue le message sur 3 partitions
3. **Consumer** lit le message, parse le JSON et l'insère dans PostgreSQL
4. **API REST** expose les données stockées via des endpoints HTTP

## Auteur

**Omar Abdallah** — 4Info 2025/2026

Étape 3 — Créer .env.example (template sans mot de passe) :
envKAFKA_BROKER=localhost:9092
KAFKA_TOPIC=test-topic
DB_HOST=localhost
DB_PORT=5432
DB_USER=postgres
DB_PASSWORD=your_password
DB_NAME=tp9kafka
PORT=4000

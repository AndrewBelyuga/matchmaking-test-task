# MatchMaking Service — Test Task Solution

This project implements a fully working distributed matchmaking system built with .NET, Kafka, Redis, and Docker.

## Architecture Overview

```
+------------------------+         Kafka Topic          +--------------------------+
|  MatchMaking.Service   |  -->   matchmaking.request   |  MatchMaking.Worker (N)  |
|  (HTTP API + Consumer) |                              |  (Consumers + Producers) |
+------------------------+         matchmaking.complete +--------------------------+
           |                                               |
           |                                               v
           |                                  +--------------------------+
           |                                  |    Redis (Queue + DB)    |
           |                                  +--------------------------+
           |
           v
+-----------------------------------------------+
|             Client (curl/Postman)             |
+-----------------------------------------------+
```

## Components

### MatchMaking.Service
- Minimal ASP.NET API
- Publishes matchmaking requests
- Consumes completed matches
- Stores matches in Redis
- Rate limits: 100ms/user

### MatchMaking.Worker
- Consumes matchmaking requests
- Pushes users to Redis queue
- Pops groups of 3 users
- Publishes completed match

### Kafka Topics
- `matchmaking.request`
- `matchmaking.complete`

### Redis
- Queue engine
- Match storage
- Rate-limit storage
- User → Match lookup

---

# Running the System

## 1. Start all services

```
docker compose up --build
```

## 2. Create Kafka topics

```
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --create --topic matchmaking.request --partitions 1 --replication-factor 1
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --create --topic matchmaking.complete --partitions 1 --replication-factor 1
```

---

# Testing

## Submit requests:

```
curl -X POST "http://localhost:8080/match/search?userId=user1" -i
curl -X POST "http://localhost:8080/match/search?userId=user2" -i
curl -X POST "http://localhost:8080/match/search?userId=user3" -i
```

## Get match:

```
curl "http://localhost:8080/match?userId=user1"
```

Response:

```json
{
  "matchId": "GUID",
  "userIds": ["user1", "user2", "user3"]
}
```

---

# Folder Structure

```
/src
 ├── MatchMaking.Service
 └── MatchMaking.Worker
docker-compose.yml
MatchMaking.sln
README.md
```

---

# Data Flow Diagram

```mermaid
flowchart TD
    A[POST /match/search] --> B[Service publishes matchmaking.request]
    B --> C[Worker consumes]
    C --> D[Redis queue: push userId]
    D --> E{Queue size >= 3?}
    E -->|Yes| F[Worker pops 3 users]
    F --> G[Worker publishes matchmaking.complete]
    G --> H[Service consumes complete]
    H --> I[Service stores match in Redis]
    I --> J[GET /match returns match JSON]
```

---

# API Endpoints

### POST `/match/search?userId={id}`
- Triggers matchmaking.
- **204** success  
- **400** rate-limited or missing userId

### GET `/match?userId={id}`
- Returns last match.
- **200** + match  
- **404** no match  

---

# Code Style & Requirements Compliance

### 1. Use records for POCOs
All DTOs are implemented as immutable `record` types:

```csharp
public sealed record MatchSearchRequestMessage(string UserId);
public sealed record MatchCompleteMessage(string MatchId, string[] UserIds);
```

### 2. csproj configuration

```xml
<ImplicitUsings>enable</ImplicitUsings>
<Nullable>enable</Nullable>
<WarningsAsErrors>Nullable</WarningsAsErrors>
```

Ensures:
- modern .NET style  
- null-safety  
- nullable warnings treated as errors  

### 3. Logging for failed operations

Example:

```csharp
_logger.LogError(ex, "Failed to publish matchmaking request for user {UserId}", message.UserId);
```

Used for:
- Kafka publishing errors  
- Kafka consumption exceptions  
- Rate-limit violations  

### 4. Logging for successful operations

Examples:

```csharp
_logger.LogInformation("Completed match {MatchId} with users {@Users}", matchId, users);
_logger.LogInformation("Accepted match search request for user {UserId}", userId);
```

---

# Scalability

- Easily scale workers:  
  ```
  docker compose up --scale matchmaking-worker=5
  ```
- Stateless API
- Kafka enables horizontal scaling

---

# Potential Improvements
- Add health checks
- Match history
- Skill-based matching
- Prometheus metrics
- DLQ for Kafka

---

# Status

System runs end‑to‑end successfully.

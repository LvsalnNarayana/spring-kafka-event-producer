
# Spring-Kafka-Event-Producer

## Overview

This project is a **multi-microservice demonstration** of **high-throughput event production** using **Apache Kafka** and **Spring Kafka**. It focuses on production best practices: key-based **partitioning**, **Avro serialization** with Schema Registry, **idempotent producers**, **error handling**, and **metrics**.

The core emphasis is on reliably producing structured events at scale while ensuring ordering, schema evolution, and exactly-once semantics.

## Real-World Scenario

In streaming platforms like **Netflix**:
- Millions of users generate watch events (start, pause, complete) every minute.
- These events are produced to Kafka topics for real-time analytics, recommendation engines, and billing.
- Events must be partitioned by user for ordered processing.
- Schema evolution is critical as new fields (e.g., device type) are added over time.
- Producer reliability ensures no data loss during spikes (e.g., new season release).

This project simulates that high-volume, real-time event streaming pipeline.

## Microservices Involved

| Service                          | Responsibility                                                                 | Port  |
|----------------------------------|--------------------------------------------------------------------------------|-------|
| **kafka-cluster**                | 3-broker Kafka + Schema Registry (Dockerized)                                  | 9092  |
| **zookeeper**                    | Coordination for Kafka                                                         | 2181  |
| **eureka-server**                | Service discovery (Netflix Eureka)                                             | 8761  |
| **user-activity-service**        | Produces watch start/complete events from user actions                         | 8081  |
| **billing-service**              | Produces billing events on watch completion                                    | 8082  |
| **recommendation-trigger-service**| Produces preference update events for ML pipelines                             | 8083  |
| **event-validator-service**      | Consumes events to validate schema and ordering (demo consumer)               | 8084  |

## Tech Stack

- Spring Boot 3.x
- Spring Kafka
- Apache Avro + Confluent Schema Registry
- Kafka 3.x (3-broker cluster)
- Spring Cloud Netflix Eureka
- Micrometer + Actuator (producer metrics)
- Lombok
- Maven (multi-module)
- Docker & Docker Compose

## Docker Containers

```yaml
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.6.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  kafka-1:
    image: confluentinc/cp-kafka:7.6.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

  schema-registry:
    image: confluentinc/cp-schema-registry:7.6.0
    depends_on:
      - kafka-1
    ports:
      - "8085:8085"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: PLAINTEXT://kafka-1:9092

  eureka-server:
    build: ./eureka-server
    ports:
      - "8761:8761"

  user-activity-service:
    build: ./user-activity-service
    depends_on:
      - kafka-1
      - schema-registry
      - eureka-server
    ports:
      - "8081:8081"

  billing-service:
    build: ./billing-service
    depends_on:
      - kafka-1
      - schema-registry
      - eureka-server
    ports:
      - "8082:8082"

  recommendation-trigger-service:
    build: ./recommendation-trigger-service
    depends_on:
      - kafka-1
      - schema-registry
      - eureka-server
    ports:
      - "8083:8083"

  event-validator-service:
    build: ./event-validator-service
    depends_on:
      - kafka-1
      - schema-registry
      - eureka-server
    ports:
      - "8084:8084"
```

Run with: `docker-compose up --build`

## Producer Strategies

| Feature                    | Implementation Details                                                  |
|----------------------------|-------------------------------------------------------------------------|
| **Key-Based Partitioning** | User ID as message key → consistent ordering per user                   |
| **Avro Serialization**     | Schemas in shared module, registered with Schema Registry               |
| **Idempotent Producer**    | `enable.idempotence=true` → exactly-once delivery                       |
| **Batching & Linger**      | Configurable batch.size and linger.ms for throughput                    |
| **Error Handling**         | Delivery callbacks, dead-letter topic for failed sends                  |
| **Schema Evolution**       | Backward compatibility demo (add optional fields)                       |

## Key Features

- Avro schemas with Schema Registry for contract enforcement
- User-keyed partitioning for ordered per-user processing
- Idempotent producers for exactly-once semantics
- Producer metrics (latency, error rates, throughput)
- Custom serializer configuration
- Graceful shutdown with flush
- Validation consumer to verify ordering and schema

## Expected Endpoints

### User Activity Service (`http://localhost:8081`)

| Method | Endpoint                        | Description                                      |
|--------|---------------------------------|--------------------------------------------------|
| POST   | `/api/watch/start`              | Produce watch start event                        |
| POST   | `/api/watch/complete`           | Produce completion → triggers billing & recs     |
| POST   | `/api/watch/burst`              | Simulate 1000 events for load testing            |

### Billing Service (`http://localhost:8082`)

| Method | Endpoint                  | Description                                      |
|--------|---------------------------|--------------------------------------------------|
| GET    | `/api/metrics/producer`   | View Kafka producer metrics                      |

### Recommendation Trigger Service (`http://localhost:8083`)

| Method | Endpoint                        | Description                                      |
|--------|---------------------------------|--------------------------------------------------|
| POST   | `/api/preferences/update`       | Produce preference event                         |

### Event Validator Service (`http://localhost:8084`)

| Method | Endpoint                  | Description                                      |
|--------|---------------------------|--------------------------------------------------|
| GET    | `/api/events/recent`      | List recently consumed events (verify order)     |

### Actuator (All producer services)

- `/actuator/metrics/kafka.producer.*`
- `/actuator/health`

## Architecture Overview

```
Users / Frontend
   ↓
User Activity Service → Kafka Topic: watch.events (partitioned by userId)
   ↓                           ↓
Billing Service          Recommendation Trigger Service
   ↓
Kafka Cluster (3 brokers) + Schema Registry
   ↓
Event Validator (consumer demo)
```

**Event Flow**:
1. User completes watch → POST to user-activity-service
2. Produce Avro event with userId as key → correct partition
3. Billing & Recommendation services react (in real app: consumers)
4. Validator consumes → logs ordering and schema compliance

## How to Run

1. Clone repository
2. Start Docker
3. `docker-compose up --build`
4. Access Schema Registry: `http://localhost:8085`
5. Produce events via POST to `/api/watch/start` or `/api/watch/complete`
6. Check logs of event-validator → ordered per user

## Testing Production

1. Send multiple events for same user → all go to same partition
2. Add new field to schema (optional) → backward compatible
3. Simulate producer failure → idempotency prevents duplicates
4. View metrics → throughput, latency during burst

## Skills Demonstrated

- Advanced Spring Kafka producer configuration
- Key-based partitioning for ordered processing
- Avro + Schema Registry for schema evolution
- Idempotent and high-throughput producers
- Producer tuning (batching, acks, retries)
- Observability of producer metrics
- Real-time streaming architecture patterns

## Future Extensions

- Full consumer groups for analytics
- Kafka Streams for aggregation
- Exactly-once processing with transactions
- Integration with ksqlDB or Kafka Connect

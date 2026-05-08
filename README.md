# Real-Time Anomaly Detection System

Spring Boot service for ingesting telemetry events from Kafka, detecting anomalies, indexing results into Elasticsearch, and publishing detected anomalies back to Kafka.

## Stack

- Java 17
- Spring Boot 3
- Apache Kafka
- Elasticsearch
- Redis
- Docker Compose
- Kubernetes

## What It Does

The service consumes `raw-events`, validates each payload, applies a Redis-backed rate limiter, computes anomaly signals from rolling latency stats, stores raw events and anomaly documents in Elasticsearch, and publishes anomaly messages to `detected-anomalies`.

Invalid events are routed to `anomaly-detection-dlq`. Transient infrastructure failures are not acknowledged back to Kafka, so the batch is retried.

## Processing Model

1. Consume Kafka batches with manual acknowledgment.
2. Validate the event payload.
3. Apply the Redis rate limiter.
4. Index the raw event into Elasticsearch.
5. Detect anomalies using:
   - latency z-score
   - error-rate threshold
   - latency threshold
6. Index each anomaly into Elasticsearch.
7. Publish each anomaly to Kafka.
8. Update rolling stats in Redis.
9. Acknowledge the Kafka batch only after the synchronous side effects complete.

Notes:

- Raw events are idempotent in Elasticsearch through `eventId`.
- Anomalies use deterministic IDs of the form `eventId:type` to avoid duplicate anomaly documents on retry.
- Rolling stats updates and reads are done through Redis Lua scripts so the count/mean/variance snapshot stays consistent under concurrent consumers.

## Kafka Topics

- `raw-events`: input event stream
- `detected-anomalies`: anomaly output stream
- `anomaly-detection-dlq`: invalid event payloads

## Local Run

Prerequisites:

- Docker
- Java 17+
- Maven 3.8+

Start the full stack:

```bash
docker compose up --build -d
```

Run the tests:

```bash
mvn test
```

Send test events:

```bash
kafka-console-producer --bootstrap-server localhost:9092 --topic raw-events
```

Example payloads:

```json
{"eventId":"evt-001","serviceId":"payment-service","endpoint":"/api/pay","latencyMs":120,"statusCode":200,"errorRate":0.01,"region":"us-east","timestamp":"2024-01-15T10:00:00Z"}
{"eventId":"evt-002","serviceId":"payment-service","endpoint":"/api/pay","latencyMs":8000,"statusCode":200,"errorRate":0.01,"region":"us-east","timestamp":"2024-01-15T10:00:01Z"}
```

Useful endpoints:

```bash
curl http://localhost:8080/api/v1/anomalies/payment-service
curl http://localhost:8080/api/v1/anomalies/type/HIGH_LATENCY
curl "http://localhost:8080/api/v1/events/payment-service?from=2024-01-15T10:00:00Z&to=2024-01-15T11:00:00Z"
curl http://localhost:8080/actuator/health
curl http://localhost:8080/actuator/health/liveness
curl http://localhost:8080/actuator/health/readiness
curl http://localhost:8080/actuator/prometheus
```

## Project Structure

```text
src/
  main/java/com/nishant/anomaly/
    AnomalyDetectionApplication.java
    config/KafkaConfig.java
    consumer/
      DlqPublisher.java
      EventConsumer.java
    exception/InvalidEventException.java
    model/
      Anomaly.java
      Event.java
    processor/AnomalyProcessor.java
    producer/AnomalyPublisher.java
    ratelimiter/RedisRateLimiter.java
    repository/
      AnomalyRepository.java
      EventRepository.java
    service/
      AnomalyIndexService.java
      StatisticsService.java
    controller/AnomalyController.java
  main/resources/application.yml
  test/java/com/nishant/anomaly/
    AnomalyProcessorTest.java
    EventConsumerTest.java
    RedisRateLimiterTest.java
k8s/deployment.yaml
docker-compose.yml
Dockerfile
pom.xml
```

## Kubernetes

The deployment manifest includes:

- a deployment with two replicas
- a service
- an HPA
- readiness and liveness probes wired to Spring Boot actuator health groups

## Next Improvements

- Add a replay tool for the DLQ.
- Add integration tests against Redis, Kafka, and Elasticsearch with Testcontainers.
- Add an outbox or transactional handoff if you need stronger guarantees across Kafka and Elasticsearch.

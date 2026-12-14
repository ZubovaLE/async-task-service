# Async Task Service

A Spring Boot service for distributed asynchronous task execution using Apache Kafka and PostgreSQL.

## Technology stack

- Java 21, Spring Boot 3.5.16, Maven
- Spring MVC, Spring Data JPA, Hibernate, Jakarta Bean Validation
- Apache Kafka, Spring Kafka, PostgreSQL 16, Flyway, HikariCP
- Lombok, SLF4J, Logback
- Spring Boot Actuator, Micrometer, Prometheus
- OpenAPI, Swagger UI
- JUnit 5, Mockito, MockMvc, Awaitility, Testcontainers
- Docker, Docker Compose, Make, GitHub Actions, Trivy

## Getting started

### Docker Compose

Requires Docker with Compose v2 and Make (optional). No local Java or Maven installation is needed to start the
containers.

```bash
cp .env.example .env
```

Set a non-empty local `POSTGRES_PASSWORD` in `.env`. Set `DB_PASSWORD` to the same value if you also run the application
outside Docker. Do not commit `.env` or use real production credentials.

```bash
make up
```

Without Make: `docker compose up -d --build --scale app=1`.

Compose starts PostgreSQL, Kafka, the application, Kafka UI and Prometheus. The `kafka-init` service creates the `tasks`
and `tasks.DLT` topics and exits. Published ports are bound to localhost.

| Command              | Description                                                 |
|----------------------|-------------------------------------------------------------|
| `make up`            | Build and start the application and infrastructure          |
| `make up REPLICAS=3` | Start three application instances                           |
| `make build`         | Build the application image                                 |
| `make ps`            | List running services                                       |
| `make logs`          | Follow application logs                                     |
| `make down`          | Stop containers while retaining named volumes               |
| `make test`          | Run Maven verification (requires Java 21, Maven and Docker) |

Application ports are assigned dynamically to avoid conflicts between replicas. Find the first instance's address:

```bash
base_url="http://$(docker compose port --index 1 app 8080)"
curl --fail "$base_url/actuator/health/readiness"
```

Repeat the readiness check until it returns `UP`.

### Application endpoints

| Endpoint                  | Address                               |
|---------------------------|---------------------------------------|
| Swagger UI                | `$base_url/swagger-ui.html`           |
| OpenAPI                   | `$base_url/v3/api-docs`               |
| Health                    | `$base_url/actuator/health`           |
| Liveness                  | `$base_url/actuator/health/liveness`  |
| Readiness                 | `$base_url/actuator/health/readiness` |
| Metrics                   | `$base_url/actuator/metrics`          |
| Prometheus metrics export | `$base_url/actuator/prometheus`       |
| Kafka UI                  | <http://localhost:8090>               |
| Prometheus                | <http://localhost:9090>               |

PostgreSQL and Kafka are exposed to localhost on ports 5433 and 9092, respectively. Named volumes preserve database,
Kafka and Prometheus data.

### Local development

Requires JDK 21, Maven 3.9+ and Docker. Configure `.env` as described above, then start PostgreSQL and Kafka:

```bash
docker compose up -d postgres kafka kafka-init
set -a
. ./.env
set +a
mvn spring-boot:run -Dspring-boot.run.profiles=dev
```

Use a shell-compatible `.env` file when sourcing it. The `dev` profile enables Hibernate SQL logging; the application
still uses PostgreSQL and Kafka. When run directly, the API is available at <http://localhost:8080>.

## Configuration

| Setting                      | Default / example                                     |
|------------------------------|-------------------------------------------------------|
| `DB_URL`                     | `jdbc:postgresql://localhost:5433/async_task_service` |
| `DB_USERNAME`, `DB_PASSWORD` | Set in `.env` for local development                   |
| `KAFKA_BOOTSTRAP_SERVERS`    | `localhost:9092`                                      |
| `WORKER_POOL_SIZE`           | 4 workers per instance                                |
| `TASK_MAX_ATTEMPTS`          | 5 attempts, including the first                       |

Compose supplies internal database and Kafka addresses. Lease duration is 30 seconds, heartbeat and recovery intervals
are 5 seconds, and automatic execution retries are delayed by 10 seconds. Each instance has a HikariCP pool of up to
10 connections and a 5-second pool acquisition timeout.

## Architecture and persistence

- A unique `eventId` and `INSERT ... ON CONFLICT DO NOTHING` make task registration idempotent under at-least-once
  Kafka delivery. Repeated events with conflicting payloads are rejected. Consumer offsets are committed after
  successful registration or dead-letter handling.
- Invalid Kafka messages are sent to `tasks.DLT`. Recognized database failures are retried with exponential backoff;
  unclassified failures stop the listener rather than silently discarding messages.
- PostgreSQL `FOR UPDATE SKIP LOCKED` prevents concurrent claims of the same task. Short transactions separate task
  claiming and state updates from execution, avoiding database locks during the simulated work.
- A bounded worker pool limits concurrent execution. Leases and heartbeats support recovery after worker failure;
  execution IDs prevent stale attempts from overwriting current task state. Execution retries are limited.
- Flyway manages the schema, Hibernate validates it, and Open Session in View is disabled.

## Kafka message contract

Send messages to `tasks`. The producer generates a UUID `eventId` and reuses it when retrying the same event. If a Kafka
key is supplied, it must equal the string representation of `eventId`.

| Field      | Type   | Validation                        |
|------------|--------|-----------------------------------|
| `eventId`  | UUID   | Required                          |
| `name`     | String | Non-blank, at most 255 characters |
| `duration` | Long   | From 1 to 60000 milliseconds      |

Example (requires `uuidgen`):

```bash
event_id=$(uuidgen | tr '[:upper:]' '[:lower:]')
printf '%s|{"eventId":"%s","name":"example-task","duration":5000}\n' \
    "$event_id" "$event_id" |
    docker compose exec -T kafka kafka-console-producer \
        --bootstrap-server kafka:29092 \
        --topic tasks \
        --property parse.key=true \
        --property 'key.separator=|'
```

## REST API

| Method | Path                               | Operation                     |
|--------|------------------------------------|-------------------------------|
| GET    | `/api/tasks/{id}`                  | Get task state by internal ID |
| GET    | `/api/tasks/by-event-id/{eventId}` | Get task state by event UUID  |

Tasks are created through Kafka, not through an HTTP POST endpoint. Poll the task after publishing a message:

```bash
curl "$base_url/api/tasks/by-event-id/$event_id"
```

The response includes task details, status, progress, result, timestamps, attempt counters and retry/lease information.
A Kafka message may not yet be registered in PostgreSQL; in that case, the lookup returns
404 and can be retried later.

| HTTP status | Meaning                                  |
|-------------|------------------------------------------|
| 200         | Task found                               |
| 400         | Invalid identifier or request            |
| 404         | Task not found                           |
| 503         | Recognized database availability failure |
| 500         | Unexpected server error                  |

Errors use an `ErrorResponse` DTO with a code and message. Swagger UI documents the API.

## Scaling and monitoring

```bash
make up REPLICAS=3
docker compose exec -T kafka kafka-consumer-groups \
    --bootstrap-server kafka:29092 --describe --group task-group
```

With the default settings, three replicas can execute up to 12 concurrent attempts and open up to 30 JDBC connections.
The `task-group` consumer group has one consumer per instance by default and three partitions available on `tasks`.

Prometheus discovers replicas through Docker DNS. Check <http://localhost:9090/targets> and use the following metrics:

| Metric                                                                     | Purpose                                 |
|----------------------------------------------------------------------------|-----------------------------------------|
| `task_worker_active`, `task_worker_capacity`                               | Worker utilization                      |
| `task_queue_size`, `task_queue_oldest_age_seconds`                         | Queue backlog and ready-task age        |
| `task_oldest_unfinished_age_seconds`, `task_expired`                       | Stalled tasks and expired leases        |
| `task_recovered_total`, `task_conflicts_total`, `task_result_errors_total` | Recovery and failures                   |
| `task_queue_wait_duration_seconds`, `task_execution_duration_seconds`      | Queue and execution latency             |
| `hikaricp_connections_*`                                                   | Connection pool utilization and waiting |

## Testing

Unit and integration tests cover DTO validation, REST contracts, idempotency, concurrent claims, state updates,
lease recovery, retry limits, shutdown, metrics, Kafka delivery and DLT behavior. Testcontainers provides real Kafka
and PostgreSQL, including a test of registration recovery after temporary database unavailability.

Manual checks covered three replicas, concurrent processing, abrupt worker termination, graceful shutdown, database
readiness recovery and Prometheus scraping.

GitHub Actions runs Maven verification, builds the image and scans HIGH/CRITICAL vulnerabilities with Trivy.
Time-limited, package-scoped scanner exceptions are documented in `.trivyignore.yaml`.
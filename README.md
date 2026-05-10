# AP2 Assignment 3 & 4 – Message Queue, Migrations, Caching & Background Jobs


---

## Project Overview

### Assignment 3 changes (compared to Assignment 2)
- In-memory storage replaced with PostgreSQL in both services. Each service has its own isolated database managed exclusively through `golang-migrate` migration files.
- After every successful write operation, the responsible service publishes a domain event to NATS.
- New Notification Service subscribes to those events and logs them to stdout.

### Assignment 4 changes (compared to Assignment 3)
- Redis-backed caching layer added to both Doctor Service and Appointment Service for read operations with automatic cache invalidation on writes.
- Redis-backed rate limiter added as a gRPC interceptor to both services (sliding-window, 100 req/min per client IP).
- Notification Service extended with a worker-pool-based background job queue.
- When an appointment transitions to `done`, a background job is enqueued and calls the Mock Notification Gateway over HTTP with retry logic and idempotency.
- New Mock Notification Gateway simulates an external notification API with 20% random 503 failures.

Domain models, use-case logic, gRPC contracts, and Clean Architecture layering are unchanged across all assignments.

---

## Broker Choice

**NATS (Core)** was chosen because the Notification Service only needs to log events - no persistence or guaranteed delivery is required. NATS is simpler to set up (one Docker container, one env variable) and fire-and-forget delivery is sufficient for this use case.

If switching to RabbitMQ: declare a fanout exchange `ap2.events`, bind exclusive queues per subscriber, add `msg.Ack()` calls, replace `NATS_URL` with `AMQP_URL`.

Durable delivery (JetStream or RabbitMQ queues) would be necessary if the Notification Service sent real emails or SMS messages where losing an event has business impact.

---

## Cache Strategy

| Service | Operation | Strategy | Key | TTL |
|---------|-----------|----------|-----|-----|
| Doctor | GetDoctor | Cache-Aside | `doctor:<id>` | CACHE_TTL_SECONDS |
| Doctor | ListDoctors | Cache-Aside | `doctors:list` | CACHE_TTL_SECONDS |
| Doctor | CreateDoctor | Write-Through (invalidate) | `doctors:list` | immediate eviction |
| Appointment | GetAppointment | Cache-Aside | `appointment:<id>` | CACHE_TTL_SECONDS |
| Appointment | ListAppointments | Cache-Aside | `appointments:list` | CACHE_TTL_SECONDS |
| Appointment | CreateAppointment | Write-Around (invalidate) | `appointments:list` | immediate eviction |
| Appointment | UpdateAppointmentStatus | Write-Through (update + invalidate) | `appointment:<id>`, `appointments:list` | immediate eviction |

Cache misses fall through to the database transparently. Cache write failures are logged but never block the gRPC response. If Redis is unavailable at startup, services log a warning and continue without caching.

---

## Rate Limiting

**Algorithm:** Sliding-window counter backed by Redis sorted sets (ZSET).

Each request adds a timestamped entry to a per-client ZSET. Entries older than 60 seconds are removed on each request. If the remaining count exceeds `RATE_LIMIT_RPM`, the request is rejected with `codes.ResourceExhausted`.

Implemented as a `grpc.UnaryServerInterceptor` - no handler code is modified. Default limit: 100 requests per minute per client IP, configurable via `RATE_LIMIT_RPM`.

**Trade-offs of per-instance rate limiting:**
1. In a horizontally scaled system each instance maintains its own counter - a client can send 100 req/min to each instance, effectively bypassing the limit. A centralised Redis counter shared across all instances solves this.
2. If Redis goes down, the interceptor logs a warning and allows all requests through - availability is prioritised over strict rate limiting.

---

## Job Queue Design

Worker pool implemented with Go channels and goroutines. The pool size is configurable via `WORKER_POOL_SIZE` (default: 3). Jobs are dispatched via a buffered channel (capacity: 100). If the channel is full, the job is dropped with a warning log.

**Job lifecycle:**
1. `appointments.status_updated` event received with `new_status = done`
2. Idempotency key checked in Redis - 
3. if already `done`, job is dropped silently
3. Job enqueued -> `status: enqueued`
4. Worker picks up job -> `status: processing`
5. POST /notify sent to Mock Gateway
6. On HTTP 200 -> idempotency key saved in Redis (TTL: 24h) -> `status: success`
7. On HTTP 503 -> wait backoff, retry -> `status: retry`
8. After 3 failures -> `status: dead_letter` written to stderr

**Idempotency key:** SHA-256 of `event_type + id + occurred_at`. Stored in Redis with 24h TTL. Prevents duplicate gateway calls on retry or service restart.

**Dead-letter strategy:** After max retries, a structured JSON entry is written to stderr. In production this would go to a DLQ in the broker or trigger an alert.

---

## Environment Variables

| Service | Variable | Example |
|---------|----------|---------|
| Doctor Service | `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/doctor_db?sslmode=disable` |
| Doctor Service | `NATS_URL` | `nats://localhost:4222` |
| Doctor Service | `REDIS_URL` | `redis://localhost:6379` |
| Doctor Service | `CACHE_TTL_SECONDS` | `60` |
| Doctor Service | `RATE_LIMIT_RPM` | `100` |
| Appointment Service | `DATABASE_URL` | `postgres://postgres:postgres@localhost:5433/appointment_db?sslmode=disable` |
| Appointment Service | `NATS_URL` | `nats://localhost:4222` |
| Appointment Service | `REDIS_URL` | `redis://localhost:6379` |
| Appointment Service | `CACHE_TTL_SECONDS` | `60` |
| Appointment Service | `RATE_LIMIT_RPM` | `100` |
| Notification Service | `NATS_URL` | `nats://localhost:4222` |
| Notification Service | `REDIS_URL` | `redis://localhost:6379` |
| Notification Service | `GATEWAY_URL` | `http://localhost:8080` |
| Notification Service | `WORKER_POOL_SIZE` | `3` |
| Mock Gateway | `GATEWAY_PORT` | `8080` |

---

## Infrastructure Setup

```bash
docker-compose up -d
```

Starts: `postgres-doctor` (5432), `postgres-appointment` (5433), `nats` (4222), `redis` (6379).

---

## Migration Instructions

Migrations run automatically on service startup. To roll back manually:

```bash
migrate -path doctor-service/migrations -database "postgres://postgres:postgres@localhost:5432/doctor_db?sslmode=disable" down 1
migrate -path appointment-service/migrations -database "postgres://postgres:postgres@localhost:5433/appointment_db?sslmode=disable" down 1
```

---

## Service Startup Order

**1. Infrastructure -> 2. Doctor Service -> 3. Appointment Service -> 4. Mock Gateway -> 5. Notification Service**

```bash
# Doctor Service (from doctor-service/)
$env:DATABASE_URL="postgres://postgres:postgres@localhost:5432/doctor_db?sslmode=disable"; $env:NATS_URL="nats://localhost:4222"; $env:REDIS_URL="redis://localhost:6379"; go run ./cmd/doctor-service/

# Appointment Service (from appointment-service/)
$env:DATABASE_URL="postgres://postgres:postgres@localhost:5433/appointment_db?sslmode=disable"; $env:NATS_URL="nats://localhost:4222"; $env:REDIS_URL="redis://localhost:6379"; go run ./cmd/appointment-service/

# Mock Gateway (from mock-gateway/)
$env:GATEWAY_PORT="8080"; go run .

# Notification Service (from notification-service/)
$env:NATS_URL="nats://localhost:4222"; $env:REDIS_URL="redis://localhost:6379"; $env:GATEWAY_URL="http://localhost:8080"; $env:WORKER_POOL_SIZE="3"; go run ./cmd/notification-service/
```

---

## Event Contract

| Subject | Published by | Trigger | Fields |
|---------|-------------|---------|--------|
| `doctors.created` | Doctor Service | CreateDoctor succeeds | event_type, occurred_at, id, full_name, specialization, email |
| `appointments.created` | Appointment Service | CreateAppointment succeeds | event_type, occurred_at, id, title, doctor_id, status |
| `appointments.status_updated` | Appointment Service | UpdateAppointmentStatus succeeds | event_type, occurred_at, id, old_status, new_status |

---

## Notification Service

Subscribes to all three NATS subjects, logs one structured JSON line per event to stdout, and enqueues a background job when `new_status = done`.

Example log output:
```json
{"time":"2026-05-10T07:57:44Z","subject":"doctors.created","event":{"event_type":"doctors.created","full_name":"Dr. Aigerim Nurova",...}}
{"time":"2026-05-10T08:00:47Z","level":"info","job_id":"1f12bb04...","attempt":1,"status":"processing"}
{"time":"2026-05-10T08:00:47Z","level":"info","job_id":"1f12bb04...","attempt":1,"status":"success"}
```

---

## Consistency Trade-offs

Publishing is best-effort - it happens after the DB commit. A crash between commit and publish causes the event to be lost permanently.

Cache introduces stale reads: a write invalidates the cache immediately, but between a write and the next TTL expiry a stale value could be served if invalidation fails. Cache misses always fall through to the database transparently.

Solutions: **Outbox Pattern**, **NATS JetStream**, **RabbitMQ publisher confirms**.

## Broker Comparison

| | NATS Core   | RabbitMQ                                   |
|-|-------------|--------------------------------------------|
| Persistence | None - lost if no subscriber connected | Durable queues survive restarts            |
| Acknowledgements | Not required| `msg.Ack()` required - redelivers on crash |
| Setup | Single binary, zero config | Exchanges, queues, bindings required       |
| Choose when | Stateless notifications, fire-and-forget | Emails, audit logs, financial events       |


## Screenshots

### Infrastructure & Services

**Doctor Service terminal**
![terminal-doctor](images/terminal-doctor.png)

**Appointment Service terminal**
![terminal-appointment](images/terminal-appointment.png)

**Notification Service terminal**
![terminal-notification](images/terminal-notification.png)

**Mock Gateway terminal**
![terminal-mock-gateway](images/terminal-mock-gateway.png)

### Cache in action

**ListDoctors (cache HIT/MISS)**
![list_doctors](images/list_doctors.png)

**ListAppointments (cache HIT/MISS)**
![list_appointments](images/list_appointments.png)
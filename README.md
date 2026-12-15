# Job Platform

A backend job processing system built with **Go**, **Gin**, **PostgreSQL**, and **RabbitMQ**.

Job Platform provides an asynchronous job execution architecture where clients can submit jobs through a REST API, while independent background workers consume and process them using a message queue.

The project focuses on reliable job execution, concurrent processing, worker coordination, and recovery of interrupted jobs.

## Tech Stack

| Technology | Purpose |
|---|---|
| Go 1.26 | Backend development |
| Gin | REST API |
| PostgreSQL | Persistent storage |
| GORM | ORM and database operations |
| RabbitMQ | Asynchronous message queue |
| Docker Compose | Infrastructure management |

## Architecture

The system consists of three main components:

### 1. API Server

- Exposes REST endpoints for job management.
- Validates incoming requests.
- Stores jobs in PostgreSQL.
- Publishes job messages to RabbitMQ.

### 2. RabbitMQ

- Acts as the message broker between the API and workers.
- Decouples job submission from job execution.
- Delivers queued jobs to available workers.

### 3. Background Worker

- Consumes messages from RabbitMQ.
- Claims jobs atomically from PostgreSQL.
- Executes jobs using registered handlers.
- Updates job status and execution metadata.
- Handles worker shutdown and interrupted job recovery.

### Job Processing Flow

```mermaid
flowchart TD
    A[Client] -->|HTTP Request| B[Gin REST API]
    B --> C[Job Service]
    C --> D[(PostgreSQL)]
    C --> E[RabbitMQ]
    E --> F[Background Worker]
    F --> G[Handler Registry]
    G --> H[Job Handler]
    F -->|Update Status| D
    I[Recovery Process] --> D
    I --> J[Outbox Messages]
    J --> K[Outbox Publisher]
    K --> E
```

## Features

- **Asynchronous Job Processing:** Submit jobs without waiting for their execution to finish.
- **Concurrent Workers:** Process multiple jobs concurrently with configurable RabbitMQ prefetch.
- **Job Lifecycle Management:** Track job states including `pending`, `processing`, `completed`, and `failed`.
- **Retry Mechanism:** Retry failed jobs through an API endpoint, with configurable maximum attempts.
- **Atomic Job Claiming:** Prevent multiple workers from claiming the same pending job.
- **Worker Leases:** Assign ownership information and expiration times to processing jobs.
- **Heartbeat Mechanism:** Periodically renew job leases while a worker is executing a job.
- **Job Recovery:** Detect expired processing leases and recover interrupted jobs.
- **Outbox Pattern:** Persist recovery-related messages in PostgreSQL before publishing them to RabbitMQ.
- **Handler Registry:** Register job handlers by type, making the execution system extensible.
- **Graceful Shutdown:** Stop workers safely and wait for active processing tasks to finish.
- **Pagination:** Retrieve jobs using limit and offset parameters.

## API Endpoints

Base URL: `http://localhost:8080/api/v1`

| Method | Endpoint | Description |
|---|---|---|
| POST | `/jobs` | Create a new job |
| GET | `/jobs` | List jobs |
| GET | `/jobs/:id` | Get a job by ID |
| POST | `/jobs/:id/retry` | Retry a failed job |

### Create a Job

**Request**

```http
POST /api/v1/jobs
Content-Type: application/json
```

```json
{
  "type": "example",
  "payload": {
    "message": "Hello from Job Platform",
    "delay": 5,
    "fail": false
  },
  "priority": 1,
  "max_attempts": 3
}
```

**Response:** `201 Created`

### List Jobs

```http
GET /api/v1/jobs?limit=20&offset=0
```

### Get Job Details

```http
GET /api/v1/jobs/1
```

### Retry a Failed Job

```http
POST /api/v1/jobs/1/retry
```

## Job Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Processing
    Processing --> Completed
    Processing --> Failed
    Processing --> Pending: Lease expired and attempts remain
    Pending --> Processing: Recovered job claimed
    Failed --> Pending: Manual retry
```

Each job maintains execution metadata, including:

- Job type and payload
- Priority
- Current status
- Number of execution attempts
- Maximum allowed attempts
- Error information
- Worker ID
- Lease expiration and token
- Creation and execution timestamps

## Project Structure

```text
Job-Platform/
├── cmd/
│   ├── api/
│   │   └── main.go
│   └── worker/
│       └── main.go
│
├── internal/
│   ├── config/
│   ├── database/
│   ├── domain/
│   │   └── job/
│   ├── handler/
│   │   └── http/
│   ├── jobs/
│   │   └── example/
│   ├── rabbitmq/
│   ├── repository/
│   │   └── postgres/
│   ├── router/
│   ├── service/
│   └── worker/
│
├── migrations/
├── .env.example
├── docker-compose.yml
├── go.mod
└── README.md
```

## Getting Started

### Prerequisites

- Go 1.26+
- Docker
- Docker Compose

### 1. Clone the Repository

```bash
git clone https://github.com/mkh1117/Job-Platform.git

cd Job-Platform
```

### 2. Configure Environment Variables

Create your local environment file:

```bash
cp .env.example .env
```

Update the database and RabbitMQ ports to match the Docker Compose host mappings:

```env
APP_PORT=8080

DB_HOST=localhost
DB_PORT=5433
DB_USER=job_platform
DB_PASSWORD=secret
DB_NAME=job_platform
DB_SSLMODE=disable

RABBITMQ_HOST=localhost
RABBITMQ_PORT=5673
RABBITMQ_USER=job_platform
RABBITMQ_PASSWORD=secret
RABBITMQ_VHOST=/
```

### 3. Start Infrastructure

Start PostgreSQL and RabbitMQ:

```bash
docker compose up -d
```

Check running containers:

```bash
docker compose ps
```

### 4. Run the API Server

```bash
go run ./cmd/api
```

The API server will be available at:

```text
http://localhost:8080
```

### 5. Run the Worker

Open another terminal and run:

```bash
go run ./cmd/worker
```

The worker will connect to RabbitMQ and start consuming jobs.

## RabbitMQ Management

RabbitMQ Management UI is available at:

```text
http://localhost:15672
```

Default credentials (local development):

```text
Username: job_platform
Password: secret
```

## Example Job Handler

The project includes an example handler that demonstrates how different job types can be registered and executed.

```go
type Handler struct{}

func (h *Handler) Type() string {
    return "example"
}

func (h *Handler) Handle(payload []byte) error {
    // Process job payload
    return nil
}
```

Handlers are registered through the worker's registry:

```go
registry := worker.NewRegistry()

registry.Register(example.NewHandler())
```

This allows new job types to be added without changing the core worker processing logic.

## Future Improvements

- Automated integration and unit testing
- Improved retry policies and backoff strategies
- Job scheduling and delayed execution
- Monitoring and observability
- Dead-letter queue support
- Worker scaling and deployment improvements

## Author

**Meysam Khobroyan**

GitHub: [@mkh1117](https://github.com/mkh1117)

---

Built as a backend engineering project to explore asynchronous processing, distributed system concepts, and reliable background job execution using Go.

# Eventline

An event-driven e-commerce learning application built with Node.js, Kafka, Redis, BullMQ, Express, and WebSockets. Create an order in the dashboard and watch payments, inventory updates, analytics, notifications, queue activity, and metrics react in real time.

![Eventline real-time dashboard](docs/eventline-dashboard.png)

## What you can observe

- Orders accepted asynchronously with `HTTP 202`
- Domain events published to Kafka topics
- Background jobs processed through BullMQ and Redis
- Payment and inventory services reacting independently
- Order state updated from payment events
- Stream analytics built from order, payment, and inventory events
- Queue depth, failures, latency, and application metrics
- Live activity delivered to the dashboard over WebSockets

## Architecture

```mermaid
flowchart LR
    UI[Dashboard] -->|POST /api/orders| API[Order API]
    API -->|order.created| K[(Kafka: orders)]
    API --> OQ[BullMQ: order-processing]
    API --> PQ[BullMQ: payment-processing]
    K --> SP[Stream processor]
    K --> IQ[BullMQ: inventory-update]
    PQ -->|payment.completed| PK[(Kafka: payments)]
    IQ -->|inventory.updated| IK[(Kafka: inventory)]
    PK --> OS[Order state]
    PK --> NQ[BullMQ: notifications]
    K --> WS[WebSocket activity]
    PK --> WS
    IK --> WS
    OQ --> R[(Redis)]
    PQ --> R
    IQ --> R
    NQ --> R
    WS --> UI
```

Kafka carries durable domain events between services. Redis backs BullMQ queues for asynchronous work. The application also broadcasts observable event and job activity over WebSockets so the dashboard can visualize the flow immediately.

## Technology

| Component | Purpose |
| --- | --- |
| Node.js + Express | HTTP API and application runtime |
| Apache Kafka | Domain-event streaming |
| ZooKeeper | Kafka coordination for the included Kafka image |
| Redis | BullMQ persistence and queue state |
| BullMQ 5 | Background job processing |
| WebSocket (`ws`) | Real-time dashboard activity |
| Docker Compose | Local Kafka, ZooKeeper, and Redis infrastructure |

## Prerequisites

- **Node.js 24 recommended**; Node.js 20 or newer is supported. This project was verified with **Node.js v24.11.0**.
- **npm 10+**
- **Docker Desktop** or Docker Engine with the Compose plugin
- Approximately 2 GB of free memory for Kafka, ZooKeeper, Redis, and the Node.js application

Check your installed versions:

```bash
node --version
npm --version
docker --version
docker compose version
```

## Quick start

### 1. Install dependencies

```bash
npm ci
```

### 2. Configure the application

Create `.env` from the included example:

```bash
cp .env.example .env
```

The local defaults are:

```dotenv
PORT=3000
KAFKA_BROKERS=localhost:9092
REDIS_HOST=localhost
REDIS_PORT=6379
```

### 3. Start Kafka and Redis

Docker Compose starts ZooKeeper, Kafka, and Redis. The Node.js application continues to run locally so development reloads remain fast.

```bash
docker compose up -d
docker compose ps
```

Wait until the containers report healthy. To follow their startup logs:

```bash
docker compose logs -f kafka redis
```

Press `Ctrl+C` to stop following logs; the containers keep running.

### 4. Start Eventline

Development mode with automatic restart:

```bash
npm run dev
```

Or run normally:

```bash
npm start
```

### 5. Open the application

| Resource | URL |
| --- | --- |
| Dashboard | [http://localhost:3000/dashboard](http://localhost:3000/dashboard) |
| API information | [http://localhost:3000/](http://localhost:3000/) |
| Health check | [http://localhost:3000/health](http://localhost:3000/health) |
| Metrics | [http://localhost:3000/metrics](http://localhost:3000/metrics) |
| Orders | [http://localhost:3000/api/orders](http://localhost:3000/api/orders) |
| Inventory | [http://localhost:3000/api/inventory](http://localhost:3000/api/inventory) |

Create an order from the dashboard and watch the event stream, architecture nodes, inventory, queues, and recent-orders table update.

## Create an order through the API

```bash
curl --request POST http://localhost:3000/api/orders \
  --header 'Content-Type: application/json' \
  --header 'X-Correlation-ID: readme-demo-001' \
  --data '{
    "customerId": "customer-demo",
    "items": [
      { "productId": "product-1", "quantity": 1, "price": 29.99 },
      { "productId": "product-2", "quantity": 2, "price": 19.50 }
    ],
    "total": 68.99,
    "currency": "USD"
  }'
```

The API returns `202 Accepted` with an order ID and correlation ID. Processing continues asynchronously after the response.

## API endpoints

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/dashboard` | Real-time visualization dashboard |
| `GET` | `/health` | Application readiness and uptime |
| `GET` | `/metrics` | Application, queue, latency, and stream metrics |
| `POST` | `/api/orders` | Validate and create an order |
| `GET` | `/api/orders` | List recent orders |
| `GET` | `/api/orders/:orderId` | Read an order |
| `GET` | `/api/inventory` | Read the current in-memory inventory |
| `GET` | `/api/ws-info` | Inspect connected WebSocket clients |

## Environment variables

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `3000` | Express and WebSocket server port |
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated Kafka broker addresses |
| `REDIS_HOST` | `localhost` | Redis hostname |
| `REDIS_PORT` | `6379` | Redis port |

## Useful Docker commands

Check service state:

```bash
docker compose ps
```

View all infrastructure logs:

```bash
docker compose logs -f
```

Restart one service:

```bash
docker compose restart kafka
```

Stop the infrastructure while preserving data:

```bash
docker compose down
```

To also delete Kafka and Redis volumes and start with empty state:

```bash
docker compose down --volumes
```

> `docker compose down --volumes` permanently removes locally persisted Kafka, ZooKeeper, and Redis data for this Compose project.

## Tests

The test suite is integration-oriented and expects the Docker infrastructure to be available.

```bash
docker compose up -d
npm test
```

## Project structure

```text
src/
├── event-bus/          Kafka producer and consumers
├── monitoring/         In-memory metrics collection
├── processors/         Queue and stream processors
├── public/             Dashboard HTML, CSS, and JavaScript
├── queue/              BullMQ queue and worker management
├── services/           Orders, payments, inventory, notifications, realtime
├── validation/         Event schemas and validation
└── server.js           Application composition and HTTP routes

docs/
└── eventline-dashboard.png
```

## Troubleshooting

### Kafka connection errors

If the application reports a connection error for `localhost:9092`, confirm Kafka is healthy before starting Node.js:

```bash
docker compose ps
docker compose logs kafka
```

Kafka can take longer than Redis to become ready on its first startup.

### Redis connection errors

```bash
docker compose exec redis redis-cli ping
```

The expected response is `PONG`.

### A port is already in use

Change `PORT` in `.env` for the Node.js application. If ports `9092`, `29092`, `2181`, or `6379` conflict, change the corresponding host-side mappings in `docker-compose.yml` and update `.env` where applicable.

### Dashboard shows “Reconnecting”

The dashboard uses a WebSocket connection on the same host and port as Express. Confirm the Node.js process is still running and that a reverse proxy, if used, permits WebSocket upgrades.

## Notes

- Orders, payments, and inventory read models are in memory for demonstration purposes and reset when the Node.js process restarts.
- Kafka and Redis data persist in Docker volumes until those volumes are explicitly removed.
- The dashboard polls state snapshots every two seconds and uses WebSockets for immediate event and job activity.


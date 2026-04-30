# Sabah-Pay NATS Worker Setup Guide

This guide covers the deployment and management of the NATS-based worker system.

## 🏗️ Architecture
The system is built on a **Role-Based Architecture**. Each instance of the application can run one or more roles:
- `AUTH`: Handles JWT token validation via Request-Reply.
- `PAYMENT`: Processes payment requests (requires `AUTH` service to be running).
- `CALLBACK`: Handles external payment provider callbacks.
- `CANCEL`: Processes payment cancellations.
- `EXPIRE`: Cleans up expired payments.
- `ALL`: Runs all roles (Recommended for local dev).

## 🚀 Deployment (Docker)

### 1. Configure Environment
Create a `.env` file in the root directory:
```bash
APP_ROLE=ALL
JWT_SECRET=your-secret-key
NATS_URL=nats://localhost:4222
REDIS_URL=redis://localhost:6379
```

### 2. Start Infrastructure
Use the provided `full_deployment_docker-compose.yml`:
```bash
docker-compose -f Guide/full_deployment_docker-compose.yml up -d
```
This will start:
- **NATS** (with JetStream & Persistence)
- **Redis** (for Idempotency)
- **Auth Service**
- **Payment Worker**

## 🐧 Linux Server Deployment (Non-Docker)

### NATS Setup
1. Download NATS Server: `wget https://github.com/nats-io/nats-server/releases/download/v2.10.x/nats-server-v2.10.x-linux-amd64.tar.gz`
2. Create `nats.conf`:
```hocon
port: 4222
jetstream {
  store_dir: "/data/nats"
  max_mem_store: 4Gb
  max_file_store: 50Gb
}
```
3. Run as a service:
```bash
sudo nats-server -c nats.conf
```

### Worker Setup
1. Install Node.js 20+
2. Clone repository and `npm install`
3. Set environment variables and run: `npm start`

## 🧪 Testing & Validation

Run these commands in a separate terminal while `npm run dev` is active.

### 1. Basic Role Tests
Tests if the specific role wakes up and validates the token.
- **Payment**: `npm run produce`
- **Callback**: `npm run produce:callback`
- **Cancel**: `npm run produce:cancel`
- **Expire**: `npm run produce:expire`

### 2. Advanced Flow Tests

| Command | What it tests | Expected Output |
| :--- | :--- | :--- |
| `npm run test:expiry-flow` | **Lifecycle**: Request ➡️ Wait ➡️ Expire. | Payment processes, 3s pause, then Expire processes the same ID. |
| `npm run test:idempotency` | **Duplicate Prevention**: Sends 2 identical IDs. | 1st one completes, 2nd one says "Already being processed. Skipping". |
| `npm run test:retry` | **Resilience**: Simulates a crash. | Worker fails 5 times (retrying) then moves message to DLQ. |

## 🛡️ Best Practices
- **Security**: Always set a `NATS_TOKEN` in production.
- **Monitoring**: Access NATS monitoring at `http://localhost:8222/jsz` to see JetStream status.
- **Idempotency**: The system uses Redis to ensure payments are never processed twice. Ensure Redis is highly available.
- **Retries**: Messages fail over to the Dead Letter Queue (`payment.failed.dlq`) after 5 unsuccessful attempts.


docker-compose -p sabah-pay up -d
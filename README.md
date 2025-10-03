# CDC with Kafka Connect and Debezium

This setup provides Change Data Capture (CDC) from PostgreSQL to Kafka using Debezium.

## Services

- **PostgreSQL** (port 5432): Source database with logical replication enabled
- **Zookeeper** (port 2181): Kafka coordination service
- **Kafka** (port 9092): Message broker
- **Kafka Connect** (port 8083): Debezium connector runtime
- **Kafka UI** (port 8080): Web interface for Kafka management

## Quick Start

### 1. Start all services
```bash
docker-compose up -d
```

### 2. Wait for services to be healthy (30-60 seconds)
```bash
docker-compose ps
```

### 3. Register the Debezium connector
```bash
chmod +x register-connector.sh
./register-connector.sh
```

### 4. Verify the connector is running
```bash
curl http://localhost:8083/connectors/postgres-cdc-connector/status | jq .
```

## Usage

### Create a test table and insert data
```bash
docker exec -it cdc-postgres psql -U postgres -d cdc_dev
```

```sql
CREATE TABLE users (
  id SERIAL PRIMARY KEY,
  name VARCHAR(100),
  email VARCHAR(100),
  created_at TIMESTAMP DEFAULT NOW()
);

INSERT INTO users (name, email) VALUES ('John Doe', 'john@example.com');
INSERT INTO users (name, email) VALUES ('Jane Smith', 'jane@example.com');

UPDATE users SET email = 'john.doe@example.com' WHERE id = 1;
DELETE FROM users WHERE id = 2;
```

### Monitor CDC events

**Option 1: Kafka UI (Recommended)**
- Open http://localhost:8080
- Navigate to Topics → `cdc.public.users`
- View messages in real-time

**Option 2: Kafka Console Consumer**
```bash
docker exec -it cdc-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic cdc.public.users \
  --from-beginning
```

### Manage connectors

**List all connectors:**
```bash
curl http://localhost:8083/connectors | jq .
```

**Get connector status:**
```bash
curl http://localhost:8083/connectors/postgres-cdc-connector/status | jq .
```

**Delete connector:**
```bash
curl -X DELETE http://localhost:8083/connectors/postgres-cdc-connector
```

**Restart connector:**
```bash
curl -X POST http://localhost:8083/connectors/postgres-cdc-connector/restart
```

## Configuration

### PostgreSQL CDC Settings
The PostgreSQL container is configured with:
- `wal_level=logical`: Enables logical replication
- `max_wal_senders=10`: Maximum concurrent WAL senders
- `max_replication_slots=10`: Maximum replication slots

### Debezium Connector
Edit `debezium-connector.json` to customize:
- **table.include.list**: Filter which tables to capture (default: all public schema tables)
- **topic.prefix**: Kafka topic prefix (default: `cdc`)
- **transforms**: Data transformation pipeline

### Topic Naming
Topics are created with the pattern: `{topic.prefix}.{schema}.{table}`
Example: `cdc.public.users`

## Troubleshooting

**Check logs:**
```bash
docker-compose logs -f kafka-connect
docker-compose logs -f postgres
```

**Reset everything:**
```bash
docker-compose down -v
docker-compose up -d
```

**Verify PostgreSQL replication:**
```bash
docker exec -it cdc-postgres psql -U postgres -d cdc_dev -c "SELECT * FROM pg_replication_slots;"
```

## Cleanup

```bash
# Stop services
docker-compose down

# Remove all data
docker-compose down -v
```

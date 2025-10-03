# Debezium Connector Configuration Reference

This document explains each property in `debezium-connector.json`.

## Connector Identity

### `name`
- **Value**: `"postgres-cdc-connector"`
- **Description**: Unique name for this connector instance
- **Note**: Must be unique across all connectors in the Kafka Connect cluster

---

## Connector Class

### `connector.class`
- **Value**: `"io.debezium.connector.postgresql.PostgresConnector"`
- **Description**: Specifies the Debezium PostgreSQL connector class
- **Note**: This is the fully qualified Java class name for the PostgreSQL CDC connector

---

## PostgreSQL Connection Settings

### `database.hostname`
- **Value**: `"postgres"`
- **Description**: Hostname of the PostgreSQL server
- **Note**: In Docker Compose, this is the service name

### `database.port`
- **Value**: `"5432"`
- **Description**: PostgreSQL port number
- **Default**: 5432

### `database.user`
- **Value**: `"postgres"`
- **Description**: Database user with replication privileges
- **Required Privileges**: `REPLICATION`, `LOGIN`, and access to the target database

### `database.password`
- **Value**: `"postgres"`
- **Description**: Password for the database user
- **Security**: For production, use secrets management instead of plain text

### `database.dbname`
- **Value**: `"cdc_dev"`
- **Description**: Name of the database to capture changes from
- **Note**: Only tables in this database will be monitored

---

## Logical Replication Settings

### `database.server.name`
- **Value**: `"cdc_dev_server"`
- **Description**: Logical name for the database server
- **Usage**: Used in Kafka topic naming and connector metadata
- **Note**: Should be unique and descriptive

### `plugin.name`
- **Value**: `"pgoutput"`
- **Description**: PostgreSQL logical decoding plugin
- **Options**:
  - `pgoutput` - Native PostgreSQL plugin (recommended, no installation needed)
  - `decoderbufs` - Protobuf-based plugin (requires installation)
  - `wal2json` - JSON-based plugin (requires installation)
- **Recommendation**: Use `pgoutput` for simplicity and native support

### `publication.autocreate.mode`
- **Value**: `"filtered"`
- **Description**: How to create the PostgreSQL publication
- **Options**:
  - `filtered` - Creates publication only for tables matching `table.include.list`
  - `all_tables` - Creates publication for all tables in the database
  - `disabled` - Does not create publication (must be created manually)

### `slot.name`
- **Value**: `"debezium_slot"`
- **Description**: Name of the PostgreSQL replication slot
- **Note**: Must be unique per connector to avoid conflicts
- **Warning**: Deleting this slot will lose CDC position tracking

---

## Table Filtering

### `table.include.list`
- **Value**: `"public.*"`
- **Description**: Comma-separated list of tables to capture
- **Pattern**: `{schema}.{table}` with wildcard support
- **Examples**:
  - `"public.*"` - All tables in public schema
  - `"public.users,public.orders"` - Specific tables
  - `"schema1.*,schema2.table1"` - Mixed patterns
  - `"public.user.*"` - Tables matching pattern (e.g., user_profiles, user_settings)

---

## Kafka Topic Configuration

### `topic.prefix`
- **Value**: `"cdc"`
- **Description**: Prefix for Kafka topic names
- **Topic Naming**: `{prefix}.{schema}.{table}`
- **Example**: Table `public.users` → Topic `cdc.public.users`

### `schema.history.internal.kafka.bootstrap.servers`
- **Value**: `"kafka:29092"`
- **Description**: Kafka broker address for storing schema history
- **Note**: Uses internal Docker network address

### `schema.history.internal.kafka.topic`
- **Value**: `"schema-changes.cdc_dev"`
- **Description**: Kafka topic for storing database schema change history
- **Purpose**: Tracks DDL changes (CREATE TABLE, ALTER TABLE, etc.)
- **Note**: This is an internal topic used by Debezium

---

## Data Transformation

### `transforms`
- **Value**: `"unwrap"`
- **Description**: List of transformations to apply (comma-separated)
- **Note**: Transformations are applied in order

### `transforms.unwrap.type`
- **Value**: `"io.debezium.transforms.ExtractNewRecordState"`
- **Description**: Extracts the "after" state from the change event envelope
- **Effect**: Simplifies message structure by removing Debezium metadata
- **Before**: `{"before": {...}, "after": {...}, "op": "c", ...}`
- **After**: `{...}` (just the record data)

### `transforms.unwrap.drop.tombstones`
- **Value**: `"false"`
- **Description**: Whether to drop tombstone events (null value messages)
- **Options**:
  - `"false"` - Keep tombstones (recommended for Kafka compaction)
  - `"true"` - Drop tombstones
- **Note**: Tombstones are sent after DELETE operations for log compaction

### `transforms.unwrap.delete.handling.mode`
- **Value**: `"rewrite"`
- **Description**: How to handle DELETE operations
- **Options**:
  - `"rewrite"` - Adds `__deleted: true` field to the message
  - `"drop"` - Removes DELETE events entirely
  - `"none"` - Keeps original Debezium envelope structure
- **Example Output**: `{"id": 1, "name": "John", "__deleted": true}`

---

## Message Format

### `key.converter`
- **Value**: `"org.apache.kafka.connect.json.JsonConverter"`
- **Description**: Converter for message keys
- **Format**: JSON
- **Alternatives**: `StringConverter`, `AvroConverter`, `ProtobufConverter`

### `value.converter`
- **Value**: `"org.apache.kafka.connect.json.JsonConverter"`
- **Description**: Converter for message values
- **Format**: JSON
- **Alternatives**: `AvroConverter`, `ProtobufConverter`

### `key.converter.schemas.enable`
- **Value**: `"false"`
- **Description**: Whether to embed schema in message keys
- **Effect**: Produces simpler JSON without schema metadata
- **With Schema**: `{"schema": {...}, "payload": {...}}`
- **Without Schema**: `{...}` (just the data)

### `value.converter.schemas.enable`
- **Value**: `"false"`
- **Description**: Whether to embed schema in message values
- **Effect**: Produces simpler JSON without schema metadata
- **Trade-off**: Smaller messages but no schema evolution tracking

---

## Example Message Output

With the current configuration, a CDC event for an INSERT looks like:

```json
{
  "id": 1,
  "name": "John Doe",
  "email": "john@example.com",
  "created_at": "2025-10-03T14:00:00Z"
}
```

For a DELETE operation:

```json
{
  "id": 1,
  "name": "John Doe",
  "email": "john@example.com",
  "created_at": "2025-10-03T14:00:00Z",
  "__deleted": true
}
```

---

## Additional Configuration Options

Here are some commonly used optional properties you can add:

### Snapshot Configuration
```json
"snapshot.mode": "initial"
```
- `initial` - Performs initial snapshot of existing data (default)
- `never` - Only captures changes after connector starts
- `always` - Always performs snapshot on startup

### Heartbeat
```json
"heartbeat.interval.ms": "10000"
```
- Sends periodic heartbeat messages to track connector liveness

### Decimal Handling
```json
"decimal.handling.mode": "string"
```
- `precise` - Uses `java.math.BigDecimal` (default)
- `double` - Converts to double (may lose precision)
- `string` - Converts to string (preserves precision)

### Time Handling
```json
"time.precision.mode": "adaptive_time_microseconds"
```
- Controls precision for time/timestamp fields

### Message Size
```json
"max.batch.size": "2048",
"max.queue.size": "8192"
```
- Controls batching and queue sizes for performance tuning

---

## Troubleshooting

### Check if configuration is valid
```bash
curl -X PUT -H "Content-Type: application/json" \
  http://localhost:8083/connector-plugins/io.debezium.connector.postgresql.PostgresConnector/config/validate \
  -d @debezium-connector.json
```

### View current configuration
```bash
curl http://localhost:8083/connectors/postgres-cdc-connector/config | jq .
```

### Update configuration
```bash
curl -X PUT -H "Content-Type: application/json" \
  http://localhost:8083/connectors/postgres-cdc-connector/config \
  -d @debezium-connector.json
```

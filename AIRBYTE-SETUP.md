# Airbyte Setup Guide

This guide helps you run Airbyte for local development and data integration.

## ⚠️ Recommended Approach: Use `abctl`

The **easiest and most reliable** way to run Airbyte locally is using the official `abctl` tool. The Docker Compose method below is provided for reference but may have version compatibility issues.

### Install and Run with abctl (Recommended)

**Mac/Linux:**
```bash
# Install abctl
curl -LsfS https://get.airbyte.com | bash -

# Run Airbyte
abctl local install

# Get credentials
abctl local credentials
```

**Access Airbyte:** http://localhost:8000

**Benefits:**
- ✅ Always uses compatible versions
- ✅ Automatic updates
- ✅ Simpler management
- ✅ Better error handling

---

## Alternative: Docker Compose (Advanced)

⚠️ **Note:** The Docker Compose setup may have compatibility issues between Airbyte versions. Use `abctl` for a more reliable experience.

### Overview

This Docker Compose setup includes:

- **Airbyte Webapp** (port 8000): Web UI for managing connections
- **Airbyte Server** (port 8001): API backend
- **Airbyte Worker**: Executes data sync jobs
- **Airbyte Temporal**: Workflow orchestration engine
- **Airbyte Cron**: Scheduled job management
- **Airbyte Connector Builder** (port 8003): Build custom connectors
- **PostgreSQL** (port 5433): Airbyte's metadata database

### Prerequisites

- Docker Desktop installed and running
- At least 4 CPUs and 8GB RAM (recommended)
- 2 CPUs and 8GB RAM minimum (low-resource mode)

### Quick Start

### 1. Start Airbyte

```bash
# Start all Airbyte services
docker-compose -f docker-compose.airbyte.yml --env-file .env.airbyte up -d
```

### 2. Wait for Services to Start

Initial startup takes 2-5 minutes. Monitor the logs:

```bash
docker-compose -f docker-compose.airbyte.yml logs -f
```

### 3. Access Airbyte

Open your browser and navigate to:

```
http://localhost:8000
```

### 4. First-Time Setup

1. Enter your **Email** and **Organization name**
2. Click **Get Started**
3. You're ready to create connections!

## Default Credentials

By default, Airbyte runs without authentication in local mode. To enable basic auth, uncomment and configure these variables in `.env.airbyte`:

```bash
BASIC_AUTH_USERNAME=airbyte
BASIC_AUTH_PASSWORD=your_secure_password
```

Then restart the services:

```bash
docker-compose -f docker-compose.airbyte.yml restart
```

## Usage

### Create a Connection

1. **Add a Source**
   - Click **Sources** → **New Source**
   - Select your source type (e.g., PostgreSQL, MySQL, API)
   - Configure connection details
   - Test the connection

2. **Add a Destination**
   - Click **Destinations** → **New Destination**
   - Select your destination type (e.g., Snowflake, BigQuery, S3)
   - Configure connection details
   - Test the connection

3. **Set Up a Connection**
   - Click **Connections** → **New Connection**
   - Select source and destination
   - Choose sync mode (Full Refresh, Incremental)
   - Configure sync schedule
   - Select streams (tables) to sync
   - Save and run the connection

### Sync Modes

- **Full Refresh - Overwrite**: Replaces all destination data on each sync
- **Full Refresh - Append**: Adds all source data to destination on each sync
- **Incremental - Append**: Only syncs new/changed records
- **Incremental - Deduped History**: Syncs changes and maintains history with deduplication

### Monitor Syncs

- View sync status on the **Connections** page
- Click a connection to see detailed logs
- Check **Jobs** tab for sync history

## Integration with CDC Setup

To sync CDC data from your PostgreSQL database to another destination:

1. **Use the existing PostgreSQL as a source**
   - Host: `postgres` (or `localhost` if accessing from host machine)
   - Port: `5432`
   - Database: `cdc_dev`
   - Username: `postgres`
   - Password: `postgres`

2. **Enable CDC in Airbyte**
   - When configuring the PostgreSQL source, select **Logical Replication (CDC)**
   - Airbyte will use the same replication slot mechanism as Debezium

3. **Alternative: Use Kafka as a source**
   - Source: Kafka
   - Bootstrap servers: `kafka:29092` (or `localhost:9092` from host)
   - Topics: `cdc.public.*`
   - This reads the CDC events that Debezium writes to Kafka

## Management Commands

### View Logs

```bash
# All services
docker-compose -f docker-compose.airbyte.yml logs -f

# Specific service
docker-compose -f docker-compose.airbyte.yml logs -f airbyte-server
docker-compose -f docker-compose.airbyte.yml logs -f airbyte-worker
```

### Check Service Status

```bash
docker-compose -f docker-compose.airbyte.yml ps
```

### Restart Services

```bash
# Restart all
docker-compose -f docker-compose.airbyte.yml restart

# Restart specific service
docker-compose -f docker-compose.airbyte.yml restart airbyte-server
```

### Stop Services

```bash
# Stop but keep data
docker-compose -f docker-compose.airbyte.yml down

# Stop and remove all data
docker-compose -f docker-compose.airbyte.yml down -v
```

### Update Airbyte

```bash
# Pull latest images
docker-compose -f docker-compose.airbyte.yml pull

# Restart with new images
docker-compose -f docker-compose.airbyte.yml up -d
```

## Configuration

### Environment Variables

Edit `.env.airbyte` to customize:

- **LOG_LEVEL**: Set to `DEBUG` for detailed logs
- **TRACKING_STRATEGY**: Set to `segment` for production analytics
- **BASIC_AUTH_USERNAME/PASSWORD**: Enable authentication
- **WORKER_ENVIRONMENT**: Keep as `docker` for local setup

### Resource Limits

For low-resource environments (2 CPUs, 8GB RAM), you can reduce resource usage by:

1. Limiting concurrent syncs in Airbyte settings
2. Using smaller batch sizes
3. Scheduling syncs during off-peak hours

Add resource limits to services in `docker-compose.airbyte.yml`:

```yaml
services:
  airbyte-worker:
    # ... existing config ...
    deploy:
      resources:
        limits:
          cpus: '1.0'
          memory: 2G
```

## Troubleshooting

### Services Won't Start

**Check Docker resources:**
```bash
docker stats
```

Ensure Docker Desktop has at least 8GB RAM allocated:
- Mac/Windows: Docker Desktop → Settings → Resources

**Check logs for errors:**
```bash
docker-compose -f docker-compose.airbyte.yml logs airbyte-server
```

### Database Connection Issues

**Verify database is healthy:**
```bash
docker exec -it airbyte-db pg_isready -U airbyte
```

**Reset database:**
```bash
docker-compose -f docker-compose.airbyte.yml down -v
docker-compose -f docker-compose.airbyte.yml up -d
```

### Sync Failures

1. Check worker logs:
   ```bash
   docker-compose -f docker-compose.airbyte.yml logs -f airbyte-worker
   ```

2. Verify source/destination connectivity in Airbyte UI

3. Check if connector needs updating (Settings → Sources/Destinations)

### Port Conflicts

If port 8000 is already in use, change it in `docker-compose.airbyte.yml`:

```yaml
airbyte-webapp:
  ports:
    - "8080:80"  # Changed from 8000:80
```

Update `WEBAPP_URL` in `.env.airbyte` accordingly.

## Connector Development

Use the Connector Builder to create custom connectors:

1. Access at `http://localhost:8003`
2. Follow the [Connector Builder guide](https://docs.airbyte.com/connector-development/connector-builder-ui/overview)
3. Test and publish custom connectors

## Data Persistence

All data is stored in Docker volumes:

- **airbyte_db**: PostgreSQL database
- **airbyte_workspace**: Sync job data
- **airbyte_data**: Configuration and state
- **airbyte_config**: Connector configurations

### Backup Data

```bash
# Backup database
docker exec airbyte-db pg_dump -U airbyte airbyte > airbyte_backup.sql

# Backup volumes
docker run --rm -v airbyte_data:/data -v $(pwd):/backup \
  alpine tar czf /backup/airbyte_data_backup.tar.gz -C /data .
```

### Restore Data

```bash
# Restore database
cat airbyte_backup.sql | docker exec -i airbyte-db psql -U airbyte airbyte

# Restore volumes
docker run --rm -v airbyte_data:/data -v $(pwd):/backup \
  alpine tar xzf /backup/airbyte_data_backup.tar.gz -C /data
```

## Production Considerations

For production deployments:

1. **Use external database**: Replace airbyte-db with managed PostgreSQL
2. **Enable authentication**: Set BASIC_AUTH credentials
3. **Use secrets manager**: Configure SECRET_PERSISTENCE
4. **Set up monitoring**: Integrate with Prometheus/Grafana
5. **Scale workers**: Run multiple worker instances
6. **Use cloud storage**: Configure S3/GCS for logs and state

See [Airbyte deployment docs](https://docs.airbyte.com/deploying-airbyte) for more details.

## Useful Links

- [Airbyte Documentation](https://docs.airbyte.com/)
- [Connector Catalog](https://docs.airbyte.com/integrations/)
- [API Reference](https://airbyte-public-api-docs.s3.us-east-2.amazonaws.com/rapidoc-api-docs.html)
- [Community Slack](https://slack.airbyte.com/)
- [GitHub Repository](https://github.com/airbytehq/airbyte)

## Uninstall

To completely remove Airbyte:

```bash
# Stop and remove containers, networks, and volumes
docker-compose -f docker-compose.airbyte.yml down -v

# Remove downloaded images (optional)
docker images | grep airbyte | awk '{print $3}' | xargs docker rmi
```

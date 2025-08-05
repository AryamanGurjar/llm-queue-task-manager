# Environment Variables for Your MCP Queue System

Based on your existing code, here are the environment variables that your MCP queue system uses:

## 🔧 Redis Configuration

| Variable | Default | Description | Your Usage |
|----------|---------|-------------|------------|
| `REDIS_SERVICE_HOST` | `localhost` | Redis server hostname | Used in your `redis_config.py` |
| `REDIS_SERVICE_PORT` | `6379` | Redis server port | Used in your `redis_config.py` |
| `REDIS_DB` | `0` | Redis database number | Used in your `redis_config.py` |
| `REDIS_PASSWORD` | `None` | Redis authentication password | Used in your `redis_config.py` |
| `REDIS_MAX_CONNECTIONS` | `20` | Maximum connections in pool | Used in your `redis_config.py` |

## 🎯 Queue Management

| Variable | Default | Description | Your Usage |
|----------|---------|-------------|------------|
| `QUEUE_TOTAL_TPM` | `1,000,000` | Total tokens per minute | Used in `redis_queue_manager.py` |
| `QUEUE_API_ALLOCATION_PERCENT` | `40` | Percentage of TPM for API allocation | Used in `redis_queue_manager.py` |

## ⚡ Batch Processing

| Variable | Default | Description | Your Usage |
|----------|---------|-------------|------------|
| `BATCH_LOW_COUNT` | `3` | Low priority tasks per cycle | Used in `redis_batch_processor.py` |
| `BATCH_MEDIUM_COUNT` | `2` | Medium priority tasks per cycle | Used in `redis_batch_processor.py` |
| `BATCH_LONG_COUNT` | `1` | Long priority tasks per cycle | Used in `redis_batch_processor.py` |

## 🤖 MCP Server Configuration

| Variable | Default | Description | Your Usage |
|----------|---------|-------------|------------|
| `MCP_SERVER_URL` | `http://0.0.0.0:8000/sse` | MCP server SSE endpoint | Used in your `client.py` and `mcp_processor.py` |

## 📝 Example Configuration

### Basic Setup
```bash
# Redis Configuration
export REDIS_SERVICE_HOST=localhost
export REDIS_SERVICE_PORT=6379
export REDIS_DB=0
export REDIS_MAX_CONNECTIONS=20

# Queue Management
export QUEUE_TOTAL_TPM=1000000
export QUEUE_API_ALLOCATION_PERCENT=40

# Batch Processing
export BATCH_LOW_COUNT=3
export BATCH_MEDIUM_COUNT=2
export BATCH_LONG_COUNT=1

# MCP Server
export MCP_SERVER_URL=http://0.0.0.0:8000/sse
```

### Production Setup
```bash
# Redis - Production
export REDIS_SERVICE_HOST=redis-cluster.example.com
export REDIS_SERVICE_PORT=6379
export REDIS_PASSWORD=your_secure_password
export REDIS_MAX_CONNECTIONS=50

# Queue - High Throughput
export QUEUE_TOTAL_TPM=2000000
export QUEUE_API_ALLOCATION_PERCENT=60

# Batch Processing - Aggressive
export BATCH_LOW_COUNT=5
export BATCH_MEDIUM_COUNT=3
export BATCH_LONG_COUNT=2

# MCP Server - Production
export MCP_SERVER_URL=http://mcp-server:8000/sse
```

### Docker Compose
```yaml
version: '3.8'
services:
  mcp-client:
    build: .
    environment:
      - REDIS_SERVICE_HOST=redis
      - REDIS_SERVICE_PORT=6379
      - QUEUE_TOTAL_TPM=1000000
      - QUEUE_API_ALLOCATION_PERCENT=40
      - BATCH_LOW_COUNT=3
      - BATCH_MEDIUM_COUNT=2
      - BATCH_LONG_COUNT=1
      - MCP_SERVER_URL=http://mcp-server:8000/sse
    depends_on:
      - redis
      - mcp-server
  
  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
```

### Kubernetes ConfigMap
```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: mcp-queue-config
data:
  REDIS_SERVICE_HOST: "redis-service"
  REDIS_SERVICE_PORT: "6379"
  REDIS_DB: "0"
  REDIS_MAX_CONNECTIONS: "50"
  QUEUE_TOTAL_TPM: "2000000"
  QUEUE_API_ALLOCATION_PERCENT: "60"
  BATCH_LOW_COUNT: "5"
  BATCH_MEDIUM_COUNT: "3"
  BATCH_LONG_COUNT: "2"
  MCP_SERVER_URL: "http://mcp-server-service:8000/sse"
```

## 🔍 How These Variables Are Used in Your Code

### In `redis_config.py`:
```python
self.host = os.getenv('REDIS_SERVICE_HOST', 'localhost')
self.port = int(os.getenv('REDIS_SERVICE_PORT', 6379))
self.db = int(os.getenv('REDIS_DB', 0))
self.password = os.getenv('REDIS_PASSWORD', None)
self.max_connections = int(os.getenv('REDIS_MAX_CONNECTIONS', 20))
```

### In `redis_queue_manager.py`:
```python
self.TOTAL_TPM = int(os.getenv('QUEUE_TOTAL_TPM', 1_000_000))
self.API_ALLOCATION_PERCENT = float(os.getenv('QUEUE_API_ALLOCATION_PERCENT', 40))
```

### In `redis_batch_processor.py`:
```python
self.batch_config = {
    TaskType.LOW: int(os.getenv('BATCH_LOW_COUNT', 3)),
    TaskType.MEDIUM: int(os.getenv('BATCH_MEDIUM_COUNT', 2)),
    TaskType.LONG: int(os.getenv('BATCH_LONG_COUNT', 1))
}
```

### In `client.py` and `mcp_processor.py`:
```python
MCP_SERVER_URL = os.getenv('MCP_SERVER_URL', "http://0.0.0.0:8000/sse")
```

## 🚨 Important Notes

1. **Redis Connection**: Make sure Redis is running and accessible at the specified host/port
2. **Token Limits**: Adjust `QUEUE_TOTAL_TPM` based on your Bedrock model limits
3. **Batch Sizes**: Tune batch counts based on your processing capacity
4. **MCP Server**: Ensure the MCP server is running at the specified URL

These are the only environment variables your current system uses. The configuration is focused on Redis connectivity, queue management, and MCP server integration.
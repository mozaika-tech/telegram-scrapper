# Testing Guide

## Test Organization

The project has **two types of tests**, strictly organized:

### 1. **Unit Tests** (`tests/unit/`)
**Purpose:** Test individual components in isolation with mocks
**Speed:** Fast (< 2 seconds)
**Dependencies:** None - uses mocks only
**When to run:** During development for quick feedback

**What they test:**
- `test_sqs_client.py` - SQS batch sending logic with mocked boto3
- `test_database_batch.py` - Database batch operations with mocked asyncpg
- `test_telegram_scraper.py` - Telegram scraper logic with mocked Telethon client

**Example:**
```python
# Unit test - mocked dependencies
mock_boto_client = MagicMock()
mock_boto_client.send_message_batch.return_value = {'Successful': [...]}
client = SQSClient(queue_url="https://test")
```

### 2. **Functional Tests** (`tests/functional/`)
**Purpose:** Test the entire business flow end-to-end
**Speed:** Slower (~4-6 seconds)
**Dependencies:** Docker (TestContainers for PostgreSQL + LocalStack/SQS)
**When to run:** Before commits, in CI/CD

**What they test:**
- Complete scraper → transform → SQS flow
- Real database operations (PostgreSQL via TestContainers)
- Real message queue (LocalStack SQS via TestContainers)
- Idempotency and deduplication
- Error handling and retries
- Batch sending with 25+ messages

**Example:**
```python
# Functional test - real infrastructure via Docker
async def test_complete_flow(db_pool, sqs_client, sqs_queue_url):
    await run_single_scrape(db_pool, schedule_data)  # Real DB & SQS
    messages = sqs_client.receive_message(QueueUrl=sqs_queue_url)  # Real SQS
```

---

## Quick Start

### Prerequisites

**For unit tests:**
- Python 3.9+
- Dependencies from `requirements.txt`

**For functional tests:**
- All of the above, **plus:**
- **Docker must be running** (TestContainers requires Docker daemon)

### Install Dependencies

```bash
pip install -r requirements.txt
```

---

## Running Tests

### ⚡ Unit Tests (Fast - No Docker)

```bash
# Run all unit tests (~1-2 seconds)
pytest tests/unit/ -v

# Run specific component
pytest tests/unit/test_sqs_client.py -v
pytest tests/unit/test_database_batch.py -v

# With coverage
pytest tests/unit/ --cov=framework --cov=scheduler --cov-report=term-missing
```

**✅ Perfect for:** Development, TDD, quick feedback loops

---

### 🐳 Functional Tests (Requires Docker)

```bash
# 1. Ensure Docker is running
docker info

# 2. Run all functional tests (~4-6 seconds)
pytest tests/functional/ -v

# 3. Run specific business flow tests
pytest tests/functional/test_telegram_scraper.py::test_complete_flow_scraper_to_sqs -v
pytest tests/functional/test_telegram_scraper.py::test_batch_sending_large_message_set -v
pytest tests/functional/test_telegram_scraper.py::test_idempotency_duplicate_messages_skipped -v
```

**✅ Perfect for:** Pre-commit validation, CI/CD, integration verification

---

### 🚀 Run All Tests

```bash
# Run everything (unit + functional)
pytest tests/ -v

# With coverage report
pytest tests/ --cov=. --cov-report=html
open htmlcov/index.html
```

---

## Test Coverage Summary

| Test Type | Count | What They Cover |
|-----------|-------|-----------------|
| **Unit** | 28 tests | SQS client (6), Database batch ops (7), Telegram scraper (15) |
| **Functional** | 5 tests | End-to-end flows, batch sending, idempotency, error handling |
| **Total** | **33 tests** | Complete coverage of business logic and integration |

---

## CI/CD Integration

```yaml
# Example: GitHub Actions
- name: Run unit tests
  run: pytest tests/unit/ -v

- name: Run functional tests (with Docker)
  run: pytest tests/functional/ -v
```

---

## Troubleshooting

### Functional tests fail with "Cannot connect to Docker daemon"
**Solution:** Start Docker Desktop or the Docker daemon
```bash
# macOS
open -a Docker

# Linux
sudo systemctl start docker
```

### Tests fail with "Unable to locate credentials"
**Solution:** Functional tests auto-configure LocalStack credentials. This error shouldn't occur. If it does, check that `framework/sqs.py` has the LocalStack credential fallback.

### Slow test execution
- **Unit tests taking > 5 seconds?** → Check for accidental real I/O operations
- **Functional tests taking > 15 seconds?** → TestContainers may be pulling Docker images for the first time

# Testing Guide

## Quick Start

### Prerequisites

**For unit tests:**
- Python 3.9+
- Required packages (see `requirements.txt`)

**For functional tests:**
- All of the above, plus:
- **Docker running** (TestContainers requires Docker to spin up PostgreSQL and LocalStack)

### Install Dependencies

```bash
pip install -r requirements.txt
```

### Run Tests

#### Unit Tests (Fast - No Docker Required)

```bash
# Run all unit tests (seconds)
pytest tests/unit/ -v

# Run with coverage
pytest tests/unit/ --cov=. --cov-report=term-missing
```

Unit tests use mocks and don't require Docker or external services. Perfect for quick feedback during development.

#### Functional Tests (Requires Docker)

```bash
# Ensure Docker is running first
docker info

# Run all functional tests (1-2 minutes)
pytest tests/functional/ -v

# Run specific test scenarios
pytest tests/functional/test_telegram_scraper.py::test_complete_flow_scraper_to_sqs -v
pytest tests/functional/test_telegram_scraper.py::test_idempotency_duplicate_messages_skipped -v
```

Functional tests use TestContainers to spin up real PostgreSQL and LocalStack (for SQS) instances.

#### Run All Tests

```bash
# Run everything
pytest tests/ -v

# Run with coverage report
pytest tests/ --cov=. --cov-report=html
open htmlcov/index.html
```

## Running Tests in Docker

If you prefer to run tests in a containerized environment:

```bash
# Build test container
docker build -t scraper-tests .

# Run all tests
docker run --rm -v /var/run/docker.sock:/var/run/docker.sock scraper-tests pytest tests/ -v
```

# Black Diamond Salesforce Service

An enterprise-grade **Salesforce Bulk API Extraction Service** built with Flask, PostgreSQL, MinIO, and Kafka. This service facilitates secure, high-throughput extraction of Salesforce objects (Contacts, Accounts, Opportunities, etc.), normalizes them into Parquet format, and pipes them to downstream analytical storage.

For detailed information on the system architecture, authentication flows, and deployment configurations, refer to the [Technical Design & Deployment Guide](file:///Users/charan/Downloads/black-diamond-salesforce-service%202/DESIGN.md).

---

## 🚀 Key Features

*   **Salesforce Bulk API Integration**: Optimally queries large Salesforce datasets using bulk query jobs.
*   **Data Normalization**: Cleanses raw Salesforce data and converts it to efficient Apache Parquet format using Pandas and PyArrow.
*   **Multi-Storage Pipeline**:
    *   **PostgreSQL**: Metadata storage for tracking scan states and jobs.
    *   **MinIO**: Object storage destination for normalized Parquet data.
    *   **Kafka**: Event streaming integration for downstream consumer notifications.
*   **Robust Security**: Endpoints protected by strict **HMAC Signature** validation.
*   **Fail-Fast Diagnostics**: Self-healing health check endpoints validating external dependencies (Salesforce, MinIO, Kafka).
*   **Production Ready**: Configured for Nomad clustering and containerization.

---

## 🛠️ Technology Stack

*   **Core**: Python 3.13+, Flask, Flask-RESTX
*   **Validation**: Pydantic v2 (Pydantic Settings)
*   **Database**: PostgreSQL (psycopg2-binary)
*   **Storage**: MinIO Python SDK
*   **Streaming**: Confluent-Kafka
*   **Processing**: Pandas & PyArrow (Parquet normalization)
*   **Testing**: Pytest

---

## 📁 Project Structure

```text
├── app/
│   ├── auth/                # Authentication & HMAC verification handlers
│   ├── clients/             # Third-party clients (Salesforce API, etc.)
│   ├── models/              # Pydantic data schemas & db models
│   ├── services/            # Core business logic (Extraction, Normalization)
│   ├── storage/             # Postgres DB, MinIO, Kafka client pools
│   ├── config.py            # Pydantic Configuration Loader
│   ├── routes.py            # API Route Definitions & Swagger documentation
│   └── main.py              # Application Entry Point
├── nomad/                   # Nomad Job HCL files for clustering
├── tests/
│   ├── integration/         # Endpoint validation & Mocked dependency testing
│   └── unit/                # Unit tests for logic (HMAC, Normalization, etc.)
├── DESIGN.md                # Technical Design & Deployment Guide
├── Dockerfile               # Service container definition
├── docker-compose.yml       # Backing service dependencies (DB, Kafka, MinIO)
├── requirements.txt         # Package dependencies
└── README.md                # Project documentation
```

---

## 🔧 Environment Configuration

Create a `.env` file at the project root. Refer to the table below for configuration options:

| Environment Variable | Description | Default / Example |
| :--- | :--- | :--- |
| `FLASK_ENV` | Running Environment | `development` / `production` |
| `PORT` | Listening Port | `5712` |
| `DB_HOST` | PostgreSQL Hostname | `localhost` |
| `DB_NAME` | PostgreSQL Database | `salesforce_db` |
| `MINIO_ENABLED` | Toggle MinIO integration | `False` / `True` |
| `HMAC_ENABLED` | Toggle HMAC API Authentication | `False` / `True` |
| `SF_USERNAME` | Salesforce Username | `integration@yourorg.com` |

For a complete list of configuration options, check the [Environment Variables list in the Design Guide](file:///Users/charan/Downloads/black-diamond-salesforce-service%202/DESIGN.md#6-environment-variables--vault-secrets).

---

## 🚦 Local Quickstart

### 1. Set Up Virtual Environment

Ensure python 3.13+ is installed on your system. Run:

```bash
# Initialize Virtual Environment
python3 -m venv .venv
source .venv/bin/activate

# Install Dependencies
pip install -r requirements.txt
```

### 2. Start Supporting Services

Run the backing services (PostgreSQL, MinIO, Kafka, ClickHouse) via Docker Compose:

```bash
docker compose up -d
```

### 3. Start the Flask Application

```bash
python app/main.py
```
The app will run locally and listen on http://localhost:5712. Access Swagger documentation at `http://localhost:5712/api/doc`.

---

## 🧪 Running Tests

A pytest suite is included to validate the components of the codebase.

```bash
# Run all tests
.venv/bin/pytest -v

# Run only unit tests
.venv/bin/pytest tests/unit/
```

---

## 🔌 API Documentation

All routes require **HMAC Signature** validation header validation if `HMAC_ENABLED=True`.

### `GET /api/health`
Checks connectivity to external systems (Salesforce, MinIO, Kafka).

### `POST /api/scan/start`
Starts a new scan configuration.
*   **Payload**:
    ```json
    {
      "scan_id": "scan_001",
      "org_id": "00D80000000abcd",
      "objects": ["Contact", "Account"]
    }
    ```

### `GET /api/scan/<scan_id>/status`
Gets the detailed progress state of a specific extraction run.

### `GET /api/objects`
Returns supported Salesforce objects, SOQL templates, and default extraction fields.

### `GET /api/batch/info`
Retrieves Salesforce org details and current API quota limits.

---

## 📘 Design & Deployment Reference

For deployment specifications, refer to:
*   [Staging & Production Vault secrets](file:///Users/charan/Downloads/black-diamond-salesforce-service%202/DESIGN.md#6-environment-variables--vault-secrets)
*   [Nomad Job Specification files](file:///Users/charan/Downloads/black-diamond-salesforce-service%202/DESIGN.md#7-nomad-hcl--development)
*   [Data Pipeline & Topic Designs](file:///Users/charan/Downloads/black-diamond-salesforce-service%202/DESIGN.md#10-data-flow)
# Black-Diamond-Platform-Salesforce-Integration-Service

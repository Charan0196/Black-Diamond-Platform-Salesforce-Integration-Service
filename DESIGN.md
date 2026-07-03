Salesforce Service — Technical Design & Deployment Guide
Version: 1.0
Date: 2026-05-08
Applies To: Black Diamond Platform — Salesforce Integration Service
Author: Glynac Engineering

Table of Contents
Overview
Architecture
Salesforce Bulk API Deep Dive
Service Design
API Endpoints
Environment Variables & Vault Secrets
Nomad HCL — Development
Nomad HCL — Staging
Nomad HCL — Production
Data Flow
Kafka Topic Design
Integration with Existing Stack
Deployment Checklist
Troubleshooting
1. Overview
What This Service Does
The Black Diamond Salesforce Service extracts data from Salesforce CRM using the Salesforce Bulk API 2.0 and feeds it into the Glynac data pipeline. It mirrors the role that black-diamond-master-service plays for the Black Diamond Wealth Platform API — acting as the dedicated extraction engine for Salesforce.

Why Bulk API
Salesforce's standard REST API is rate-limited to ~100 requests per day per object for query results. For a production CRM that may hold hundreds of thousands of Contacts, Accounts, Opportunities, and Activities, the REST API is not viable for a full data extraction. The Salesforce Bulk API 2.0 (Query Jobs) is designed specifically for large-scale reads:

Processes up to 100 million records per job
Asynchronous: you create a job, poll for completion, then download results as CSV chunks
No per-record API call overhead
Results are paginated in 50,000-record chunks (locators)
This async job-and-poll pattern is identical to the Black Diamond Wealth Platform batch API that the master service already handles, making it a natural fit for the same architectural approach.

Relationship to Existing Services
[black-diamond-core-service]         <- Orchestrator (creates/tracks/monitors scan jobs)
         |
         | HTTP + HMAC (internal)
         v
[black-diamond-salesforce-service]   <- NEW: This service (Salesforce extractor)
         |
         | OAuth 2.0 (Connected App)
         v
[Salesforce Bulk API 2.0]            <- External data source
         |
         | (results)
         v
[MinIO / Kafka / ClickHouse]         <- Storage and streaming pipeline
2. Architecture
Component Diagram
+---------------------------+        +--------------------------------+
|  BD Core Service          |        |  BD Salesforce Service         |
|  (Orchestrator)           |        |  (Extraction Engine)           |
|                           |        |                                |
|  POST /scans  ----------->| HMAC   |  POST /api/scan/start          |
|                           +------->|                                |
|  GET  /scans/status <-----+        |  GET  /api/scan/{id}/status    |
|                           |        |  GET  /api/scan/list           |
|  PUT  /scans/{id}/cancel ->        |  POST /api/scan/{id}/cancel    |
|                           |        |  POST /api/maintenance/cleanup |
+---------------------------+        |  GET  /api/health              |
                                     |  GET  /api/key/verify          |
                                     +----------------+---------------+
                                                      |
                                              OAuth 2.0 (JWT Bearer)
                                                      |
                                     +----------------v---------------+
                                     |  Salesforce Bulk API 2.0       |
                                     |                                |
                                     |  POST /jobs/query              |
                                     |  GET  /jobs/query/{jobId}      |
                                     |  GET  /jobs/query/{jobId}/     |
                                     |        results?maxRecords=...  |
                                     |  DELETE /jobs/query/{jobId}    |
                                     +--------------------------------+
                                                      |
                                              (CSV result chunks)
                                                      |
                          +-----------+--------------++--------------+
                          |           |                              |
                    +-----v---+  +----v----+                  +-----v------+
                    | MinIO   |  | Kafka   |                  | ClickHouse |
                    | (raw    |  | (stream |                  | (analytics |
                    |  files) |  |  ingest)|                  |  store)    |
                    +---------+  +---------+                  +------------+
Technology Stack
Layer	Technology	Reason
Service framework	Flask-RESTX	Consistent with master-service; synchronous OK for long-running batch jobs
Salesforce client	simple-salesforce + custom Bulk API 2.0 wrapper	simple-salesforce handles auth; raw requests needed for Bulk API 2.0
Auth to Salesforce	OAuth 2.0 — JWT Bearer flow (Connected App)	Non-interactive, no user session required; suitable for service-to-service
Data serialization	CSV → Parquet (via pandas/pyarrow)	Raw Salesforce bulk output is CSV; normalized to Parquet for pipeline
Object storage	MinIO (S3-compatible)	Same pattern as master-service
Streaming	Kafka	Same topics pattern as master-service
Secrets	HashiCorp Vault via Nomad template	Consistent with rest of platform
Auth (internal)	HMAC (dual-key: core-key + engineer-key)	Consistent with CLAUDE.md security standards
3. Salesforce Bulk API Deep Dive
3.1 Authentication — JWT Bearer Flow
The service must never rely on username/password or interactive OAuth. Use the JWT Bearer Token flow with a Salesforce Connected App:

Step 1 — Generate JWT:

Header: {"alg": "RS256"}
Payload:
  iss:   <Connected App Consumer Key>
  sub:   <Salesforce username of the integration user>
  aud:   https://login.salesforce.com  (prod)
         https://test.salesforce.com   (sandbox/staging)
  exp:   <current_time + 180 seconds>
Sign with the RSA private key registered to the Connected App.

Step 2 — Exchange JWT for access token:

POST https://login.salesforce.com/services/oauth2/token
Content-Type: application/x-www-form-urlencoded

grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer
&assertion=<signed_jwt>
Response:

{
  "access_token": "00D...",
  "instance_url": "https://yourorg.my.salesforce.com",
  "token_type": "Bearer"
}
Token lifetime: Access tokens expire after ~2 hours. The service must re-authenticate automatically before expiry (implement a token refresh wrapper around the Salesforce client).

Vault secret path for credentials:

secrets/data/blackdiamond/blackdiamond-salesforce-service-prod
  SF_CONSUMER_KEY         = <Connected App Consumer Key>
  SF_PRIVATE_KEY_PEM      = <RSA private key, PEM format>
  SF_USERNAME             = integration@yourorg.com
  SF_LOGIN_URL            = https://login.salesforce.com
3.2 Salesforce Bulk API 2.0 — Query Job Lifecycle
The Bulk API 2.0 (Query) has a strict lifecycle. Every extraction follows these steps:

1. CREATE JOB      POST   /services/data/v59.0/jobs/query
2. POLL STATUS     GET    /services/data/v59.0/jobs/query/{jobId}
3. PAGINATE/GET    GET    /services/data/v59.0/jobs/query/{jobId}/results
                          ?maxRecords=50000&locator=<cursor>
4. CLOSE JOB       DELETE /services/data/v59.0/jobs/query/{jobId}  (optional cleanup)
Step 1 — Create Query Job
POST /services/data/v59.0/jobs/query
Authorization: Bearer <access_token>
Content-Type: application/json

{
  "operation": "query",
  "query": "SELECT Id, Name, Email, Phone, AccountId, CreatedDate, LastModifiedDate FROM Contact WHERE LastModifiedDate >= 2026-01-01T00:00:00Z",
  "contentType": "CSV",
  "columnDelimiter": "COMMA",
  "lineEnding": "LF"
}
Response (202 Accepted):

{
  "id": "7500W000005YeBBQA0",
  "operation": "query",
  "object": "Contact",
  "createdById": "005...",
  "createdDate": "2026-05-08T10:00:00.000+0000",
  "systemModstamp": "2026-05-08T10:00:00.000+0000",
  "state": "UploadComplete",
  "concurrencyMode": "Parallel",
  "contentType": "CSV",
  "apiVersion": 59.0,
  "lineEnding": "LF",
  "columnDelimiter": "COMMA"
}
Step 2 — Poll Job Status
GET /services/data/v59.0/jobs/query/{jobId}
Authorization: Bearer <access_token>
Response:

{
  "id": "7500W000005YeBBQA0",
  "state": "JobComplete",
  "numberRecordsProcessed": 142500,
  "numberRecordsFailed": 0,
  "retries": 0,
  "totalProcessingTime": 12450,
  "apiActiveProcessingTime": 11200
}
State machine:

UploadComplete -> InProgress -> JobComplete  (success path)
                             -> Failed       (error path — check errorMessage field)
                             -> Aborted      (cancelled)
Recommended polling strategy:

Elapsed time	Poll interval
0 – 30s	every 5s
30s – 5min	every 15s
5min – 30min	every 60s
> 30min	every 120s
This prevents hammering the Salesforce API for large jobs while staying responsive for small ones.

Step 3 — Paginate Results
Salesforce returns up to 50,000 records per page. Use the Sforce-Locator response header to page through:

First page:

GET /services/data/v59.0/jobs/query/{jobId}/results?maxRecords=50000
Authorization: Bearer <access_token>
Response headers:

Sforce-Locator: MjAwMDA=     <- base64 cursor; "null" if last page
Sforce-NumberOfRecords: 50000
Content-Type: text/csv
Response body: Raw CSV with header row:

Id,Name,Email,Phone,AccountId,CreatedDate,LastModifiedDate
003...,John Smith,john@example.com,555-1234,001...,2026-01-15T08:00:00.000+0000,2026-04-30T14:22:00.000+0000
...
Subsequent pages:

GET /services/data/v59.0/jobs/query/{jobId}/results?maxRecords=50000&locator=MjAwMDA=
When Sforce-Locator: null is returned, all pages have been consumed.

Step 4 — Cleanup
DELETE /services/data/v59.0/jobs/query/{jobId}
Authorization: Bearer <access_token>
Salesforce retains job results for 7 days. Deleting explicitly is good practice but not mandatory.

3.3 Supported Salesforce Objects for Extraction
The following objects are planned for extraction in the first release:

Object	SOQL query scope	Estimated volume	Notes
Contact	All fields relevant to Glynac	Medium	Core CRM entity
Account	All fields relevant to Glynac	Medium	Firm/org data
Opportunity	All fields	Large	Pipeline/revenue data
Activity (Task + Event)	Completed + open	Large	Interaction history
Lead	Active + converted	Medium	Pre-conversion data
User	Active users only	Small	For user mapping
CampaignMember	All	Medium	Marketing attribution
Each object maps to a dedicated Kafka topic and MinIO prefix (see Section 11).

3.4 Rate Limits and Quotas
Limit	Value	Mitigation
Max concurrent Bulk API jobs	100	Service enforces MAX_CONCURRENT_SCANS
Max records per job	100M	Partition by date range if needed
Results retention	7 days	Cleanup job runs nightly
API requests per 24h	~15,000 (varies by org)	Exponential backoff on 429
OAuth token lifetime	~2 hours	Auto-refresh before expiry
4. Service Design
4.1 Directory Structure
black-diamond-salesforce-service/
├── app/
│   ├── __init__.py
│   ├── main.py                  # Flask app factory, startup validation
│   ├── config.py                # Settings class with Pydantic validation
│   ├── routes.py                # API route definitions
│   ├── auth/
│   │   ├── __init__.py
│   │   └── salesforce_auth.py   # JWT Bearer token manager
│   ├── clients/
│   │   ├── __init__.py
│   │   └── bulk_api_client.py   # Salesforce Bulk API 2.0 wrapper
│   ├── services/
│   │   ├── __init__.py
│   │   ├── extraction_service.py   # Orchestrates bulk job lifecycle
│   │   ├── polling_service.py      # Async polling loop
│   │   ├── normalization_service.py # CSV -> Parquet conversion
│   │   ├── deduplication_service.py # Remove duplicate records
│   │   └── maintenance_service.py  # Cleanup old scans
│   ├── storage/
│   │   ├── __init__.py
│   │   ├── minio_client.py      # MinIO upload helper
│   │   └── kafka_producer.py    # Kafka message publisher
│   └── models/
│       ├── __init__.py
│       ├── scan.py              # Scan state model
│       └── job.py               # Salesforce job model
├── tests/
│   ├── unit/
│   ├── integration/
│   └── conftest.py
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── CLAUDE.md
└── README.md
4.2 Startup Validation (Fail Fast)
The service validates all configuration at startup before binding to the network port. This is mandatory per CLAUDE.md standards.

# app/main.py

import sys
import logging
from app.config import SalesforceServiceSettings, validate_settings

logger = logging.getLogger(__name__)

def create_app():
    errors = validate_settings()
    if errors:
        logger.error("=" * 80)
        logger.error("[ERROR] CONFIGURATION VALIDATION FAILED")
        logger.error("=" * 80)
        for field, details in errors.items():
            logger.error(f"\n[{field}]")
            logger.error(f"  Error: {details['error']}")
            logger.error(f"  Fix:   {details['fix']}")
        logger.error("=" * 80)
        logger.error("Fix the errors above and restart the service.")
        logger.error("=" * 80)
        sys.exit(1)

    app = Flask(__name__)
    # ... register blueprints
    return app
4.3 Token Manager
# app/auth/salesforce_auth.py

import time
import jwt
import requests
from threading import Lock

class SalesforceTokenManager:
    """Manages OAuth 2.0 JWT Bearer tokens with automatic refresh."""

    def __init__(self, consumer_key, private_key_pem, username, login_url):
        self._consumer_key = consumer_key
        self._private_key = private_key_pem
        self._username = username
        self._login_url = login_url
        self._access_token = None
        self._instance_url = None
        self._expires_at = 0
        self._lock = Lock()

    def get_token(self) -> tuple[str, str]:
        """Returns (access_token, instance_url), refreshing if within 5 minutes of expiry."""
        with self._lock:
            if time.time() > (self._expires_at - 300):
                self._refresh()
        return self._access_token, self._instance_url

    def _refresh(self):
        now = int(time.time())
        claim = {
            "iss": self._consumer_key,
            "sub": self._username,
            "aud": self._login_url,
            "exp": now + 180,
        }
        signed_jwt = jwt.encode(claim, self._private_key, algorithm="RS256")

        resp = requests.post(
            f"{self._login_url}/services/oauth2/token",
            data={
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": signed_jwt,
            },
            timeout=30,
        )
        resp.raise_for_status()
        data = resp.json()

        self._access_token = data["access_token"]
        self._instance_url = data["instance_url"]
        self._expires_at = now + 7200  # tokens last ~2 hours
4.4 Bulk API Client
# app/clients/bulk_api_client.py

import csv
import io
import time
import logging
import requests
from dataclasses import dataclass
from typing import Iterator, Optional

logger = logging.getLogger(__name__)

API_VERSION = "v59.0"
JOBS_BASE = f"/services/data/{API_VERSION}/jobs/query"


@dataclass
class BulkJobResult:
    job_id: str
    state: str                    # JobComplete | Failed | Aborted
    records_processed: int
    records_failed: int
    error_message: Optional[str]


class SalesforceBulkAPIClient:
    """
    Wrapper for Salesforce Bulk API 2.0 (query operations only).
    Handles job creation, polling, paginated result download, and cleanup.
    """

    POLL_INTERVALS = [5, 5, 5, 5, 5, 15, 15, 15, 60, 60, 120]  # seconds

    def __init__(self, token_manager, timeout: int = 30):
        self._tokens = token_manager
        self._timeout = timeout

    def _headers(self) -> dict:
        token, _ = self._tokens.get_token()
        return {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }

    def _base_url(self) -> str:
        _, instance_url = self._tokens.get_token()
        return instance_url

    # ------------------------------------------------------------------
    # Job lifecycle
    # ------------------------------------------------------------------

    def create_query_job(self, soql: str) -> str:
        """Creates a Bulk API 2.0 query job. Returns job_id."""
        url = f"{self._base_url()}{JOBS_BASE}"
        payload = {
            "operation": "query",
            "query": soql,
            "contentType": "CSV",
            "columnDelimiter": "COMMA",
            "lineEnding": "LF",
        }
        resp = requests.post(url, json=payload, headers=self._headers(), timeout=self._timeout)
        resp.raise_for_status()
        job_id = resp.json()["id"]
        logger.info(f"Created Bulk API query job: {job_id}")
        return job_id

    def poll_until_complete(self, job_id: str) -> BulkJobResult:
        """Blocks until the job reaches a terminal state. Uses adaptive polling."""
        url = f"{self._base_url()}{JOBS_BASE}/{job_id}"
        intervals = iter(self.POLL_INTERVALS)
        while True:
            resp = requests.get(url, headers=self._headers(), timeout=self._timeout)
            resp.raise_for_status()
            data = resp.json()
            state = data["state"]

            if state in ("JobComplete", "Failed", "Aborted"):
                return BulkJobResult(
                    job_id=job_id,
                    state=state,
                    records_processed=data.get("numberRecordsProcessed", 0),
                    records_failed=data.get("numberRecordsFailed", 0),
                    error_message=data.get("errorMessage"),
                )

            delay = next(intervals, 120)
            logger.debug(f"Job {job_id} state={state}, waiting {delay}s")
            time.sleep(delay)

    def iter_results(self, job_id: str, page_size: int = 50000) -> Iterator[list[dict]]:
        """
        Yields pages of records (each page is a list of dicts).
        Handles Sforce-Locator pagination transparently.
        """
        locator = None
        page_num = 0
        while True:
            url = f"{self._base_url()}{JOBS_BASE}/{job_id}/results?maxRecords={page_size}"
            if locator:
                url += f"&locator={locator}"

            resp = requests.get(url, headers=self._headers(), timeout=self._timeout * 6)
            resp.raise_for_status()

            # Parse CSV body
            text = resp.text
            reader = csv.DictReader(io.StringIO(text))
            records = list(reader)
            page_num += 1
            logger.info(f"Job {job_id} page {page_num}: {len(records)} records")
            yield records

            locator = resp.headers.get("Sforce-Locator")
            if not locator or locator == "null":
                break

    def delete_job(self, job_id: str) -> None:
        """Deletes a completed job from Salesforce (best-effort cleanup)."""
        url = f"{self._base_url()}{JOBS_BASE}/{job_id}"
        try:
            resp = requests.delete(url, headers=self._headers(), timeout=self._timeout)
            resp.raise_for_status()
            logger.info(f"Deleted Bulk API job: {job_id}")
        except Exception as e:
            logger.warning(f"Failed to delete job {job_id}: {e}")
5. API Endpoints
5.1 Endpoint Summary
Method	Path	Auth	Description
GET	/api/health	None	Health check — required by Nomad
GET	/api/key/verify	HMAC	Verify HMAC key permissions
POST	/api/scan/start	HMAC	Start a Salesforce extraction scan
GET	/api/scan/list	HMAC	List all scans with filters
GET	/api/scan/{id}/status	HMAC	Get scan status and progress
POST	/api/scan/{id}/cancel	HMAC	Cancel an in-progress scan
POST	/api/scan/{id}/resume	HMAC	Resume a failed scan
DELETE	/api/scan/{id}/remove	HMAC	Remove a scan record
GET	/api/scan/statistics	HMAC	Aggregate scan stats
POST	/api/maintenance/cleanup	HMAC (engineer-key)	Purge old scan records
GET	/api/objects	HMAC	List supported Salesforce objects
GET	/api/batch/info	HMAC	Salesforce org and API quota info
5.2 POST /api/scan/start
Triggers a full extraction of one or more Salesforce objects using the Bulk API.

Request:

{
  "scan_id": "scan-abc-123",
  "org_id": "glynac-org-001",
  "objects": ["Contact", "Account", "Opportunity"],
  "filters": {
    "last_modified_after": "2026-01-01T00:00:00Z"
  },
  "output_format": "parquet",
  "destination": {
    "minio_bucket": "salesforce-extracts",
    "kafka_publish": true,
    "clickhouse_load": false
  }
}
Fields:

Field	Type	Required	Description
scan_id	string	Yes	Unique ID from core-service
org_id	string	Yes	Glynac organization identifier
objects	string[]	Yes	Salesforce objects to extract
filters.last_modified_after	ISO8601	No	Incremental extraction filter
output_format	parquet / json	No	Default: parquet
destination.minio_bucket	string	No	Override default bucket
destination.kafka_publish	bool	No	Default: true
destination.clickhouse_load	bool	No	Default: false
Response (202 Accepted):

{
  "success": true,
  "scan_id": "scan-abc-123",
  "status": "started",
  "jobs": {
    "Contact":     "7500W000005YeBBQA0",
    "Account":     "7500W000005YeBBQA1",
    "Opportunity": "7500W000005YeBBQA2"
  },
  "message": "3 Bulk API jobs created. Poll /api/scan/scan-abc-123/status for progress."
}
5.3 GET /api/scan/{id}/status
Response (200 OK):

{
  "scan_id": "scan-abc-123",
  "org_id": "glynac-org-001",
  "status": "in_progress",
  "started_at": "2026-05-08T10:00:00Z",
  "updated_at": "2026-05-08T10:04:30Z",
  "progress": {
    "Contact": {
      "sf_job_id": "7500W000005YeBBQA0",
      "state": "JobComplete",
      "records_processed": 142500,
      "records_failed": 0,
      "pages_downloaded": 3,
      "minio_path": "s3://salesforce-extracts/glynac-org-001/scan-abc-123/contact/"
    },
    "Account": {
      "sf_job_id": "7500W000005YeBBQA1",
      "state": "InProgress",
      "records_processed": 0,
      "records_failed": 0,
      "pages_downloaded": 0,
      "minio_path": null
    },
    "Opportunity": {
      "sf_job_id": "7500W000005YeBBQA2",
      "state": "UploadComplete",
      "records_processed": 0,
      "records_failed": 0,
      "pages_downloaded": 0,
      "minio_path": null
    }
  },
  "totals": {
    "objects_total": 3,
    "objects_complete": 1,
    "objects_failed": 0,
    "records_extracted": 142500
  }
}
5.4 GET /api/health
No authentication required. Used by Nomad health checks.

Response (200 OK):

{
  "status": "healthy",
  "service": "black-diamond-salesforce-service",
  "version": "1.0.0",
  "salesforce_connected": true,
  "minio_connected": true,
  "kafka_connected": true
}
If any dependency is unreachable, return 503 with "status": "degraded" and identify which component failed.

5.5 POST /api/scan/{id}/cancel
Aborts all in-progress Salesforce Bulk API jobs for this scan. Records partial results already written to MinIO.

Response (200 OK):

{
  "success": true,
  "scan_id": "scan-abc-123",
  "status": "cancelled",
  "jobs_aborted": ["7500W000005YeBBQA1", "7500W000005YeBBQA2"],
  "jobs_already_complete": ["7500W000005YeBBQA0"],
  "message": "Scan cancelled. 1 object (Contact) completed before cancellation."
}
5.6 GET /api/objects
Returns the list of Salesforce objects this service supports, with their SOQL templates.

Response (200 OK):

{
  "supported_objects": [
    {
      "name": "Contact",
      "label": "Contacts",
      "soql_template": "SELECT {fields} FROM Contact {where_clause} ORDER BY LastModifiedDate ASC",
      "default_fields": ["Id", "Name", "Email", "Phone", "AccountId", "OwnerId", "CreatedDate", "LastModifiedDate"],
      "supports_incremental": true
    },
    {
      "name": "Account",
      "label": "Accounts",
      "soql_template": "SELECT {fields} FROM Account {where_clause} ORDER BY LastModifiedDate ASC",
      "default_fields": ["Id", "Name", "Type", "Industry", "BillingCity", "BillingState", "OwnerId", "CreatedDate", "LastModifiedDate"],
      "supports_incremental": true
    },
    {
      "name": "Opportunity",
      "label": "Opportunities",
      "soql_template": "SELECT {fields} FROM Opportunity {where_clause} ORDER BY LastModifiedDate ASC",
      "default_fields": ["Id", "Name", "AccountId", "OwnerId", "StageName", "Amount", "CloseDate", "CreatedDate", "LastModifiedDate"],
      "supports_incremental": true
    }
  ]
}
5.7 GET /api/batch/info
Returns Salesforce org metadata and current API quota usage.

Response (200 OK):

{
  "org": {
    "id": "00D...",
    "name": "Glynac Production",
    "instance_url": "https://glynac.my.salesforce.com",
    "api_version": "59.0",
    "sandbox": false
  },
  "api_limits": {
    "daily_api_requests": {
      "max": 15000,
      "remaining": 12340
    },
    "bulk_api_jobs": {
      "active": 2,
      "max_concurrent": 100
    }
  },
  "token_expires_in_seconds": 4823
}
6. Environment Variables & Vault Secrets
6.1 All Environment Variables
Variable	Dev value	Staging value	Prod value	Description
FLASK_ENV	development	production	production	Flask environment
FLASK_DEBUG	True	False	False	Must be False in stage/prod
SECRET_KEY	any 32+ chars	32+ char random	32+ char random	Flask secret key
PORT	5710	5711	5712	Container listen port
HOST	0.0.0.0	0.0.0.0	0.0.0.0	Bind address
ENVIRONMENT	dev	stage	prod	Triggers validation rules
LOG_LEVEL	DEBUG	INFO	WARNING	Log verbosity
LOG_FORMAT	text	json	json	Structured logging in stage/prod
LOKI_ENABLED	false	true	true	Loki log shipping
DB_HOST	localhost	<pg-host>	<pg-host>	PostgreSQL host
DB_PORT	5432	5432	5432	PostgreSQL port
DB_NAME	salesforce_dev	salesforce_stage	salesforce_prod	Database name
DB_USER	dev_user	sf_stage_user	sf_prod_user	Database user
DB_PASSWORD	dev_pass	Vault-managed	Vault-managed	Database password
DB_SCHEMA	public	salesforce	salesforce	Schema name
SF_CONSUMER_KEY	test key	Connected App key	Connected App key	Salesforce OAuth consumer key
SF_PRIVATE_KEY_PEM	test PEM	Vault-managed	Vault-managed	RSA private key for JWT signing
SF_USERNAME	test@sandbox	stage@glynac.com	prod@glynac.com	Salesforce integration user
SF_LOGIN_URL	https://test.salesforce.com	https://test.salesforce.com	https://login.salesforce.com	Sandbox vs. production
SF_API_VERSION	v59.0	v59.0	v59.0	Salesforce API version
SF_BULK_PAGE_SIZE	50000	50000	50000	Records per result page
SF_MAX_JOB_TIMEOUT_HOURS	2	6	6	Abort stuck jobs after N hours
MAX_CONCURRENT_SCANS	2	5	10	Max parallel scans
SCAN_TIMEOUT_HOURS	2	6	6	Max scan duration
CLEANUP_DAYS	7	30	30	Retain scan records N days
HMAC_ENABLED	false	true	true	HMAC auth for internal calls
HMAC_SECRET_KEY_CORE	any	32+ char random	32+ char random	Core-service HMAC key
HMAC_SECRET_KEY_ENGINEER	any	32+ char random	32+ char random	Engineer HMAC key
HMAC_SIGNATURE_MAX_AGE	300	300	300	Signature TTL in seconds
MINIO_ENABLED	false	true	true	Enable MinIO storage
MINIO_ENDPOINT	localhost:9000	minio.service.consul:9000	minio.service.consul:9000	MinIO endpoint
MINIO_ACCESS_KEY	minioadmin	Vault-managed	Vault-managed	MinIO access key
MINIO_SECRET_KEY	minioadmin	Vault-managed	Vault-managed	MinIO secret key
MINIO_SECURE	false	true	true	TLS for MinIO
MINIO_BUCKET	salesforce-dev	salesforce-stage	salesforce-prod	Default bucket
KAFKA_BOOTSTRAP_SERVERS	localhost:9092	kafka.service.consul:9092	kafka.service.consul:9092	Kafka brokers
KAFKA_CONSUMER_GROUP_ID	sf-service-dev	sf-service-stage	sf-service-prod	Consumer group
KAFKA_AUTO_OFFSET_RESET	earliest	earliest	earliest	Offset strategy
KAFKA_ENABLE_AUTO_COMMIT	true	true	true	Auto commit offsets
CLICKHOUSE_ENABLED	false	false	true	Enable ClickHouse loading
CLICKHOUSE_HOST	localhost	clickhouse.service.consul	clickhouse.service.consul	ClickHouse host
CLICKHOUSE_PORT	9000	9000	9000	ClickHouse native port
CLICKHOUSE_USER	default	Vault-managed	Vault-managed	ClickHouse user
CLICKHOUSE_PASSWORD	``	Vault-managed	Vault-managed	ClickHouse password
CLICKHOUSE_DATABASE	salesforce	salesforce_stage	salesforce	ClickHouse database
PII_MASKING_ENABLED	false	true	true	Enable PII masking
PII_SERVICE_URL	http://localhost:8100	http://pii-service.service.consul:8100	http://pii-service.service.consul:8100	PII service URL
PII_HMAC_KEY	any	32+ char random	32+ char random	PII service HMAC key
PII_SERVICE_ID	sf-service-dev	sf-service-stage	sf-service-prod	PII service identifier
ALLOWED_ORIGINS	*	https://staging.glynac.ai	https://app.glynac.ai	CORS origins
BD_CORE_URL	http://localhost:5700	http://black-diamond-core-service-staging.service.consul:5705	http://black-diamond-core-service-prod.service.consul:5705	Core service URL
6.2 Vault Secret Paths
Environment	Vault Path
Development	secrets/data/blackdiamond/blackdiamond-salesforce-service-dev
Staging	secrets/data/blackdiamond/blackdiamond-salesforce-service-staging
Production	secrets/data/blackdiamond/blackdiamond-salesforce-service-prod
To write secrets to Vault (staging example):

vault kv put secrets/blackdiamond/blackdiamond-salesforce-service-staging \
  SECRET_KEY="$(openssl rand -hex 32)" \
  SF_CONSUMER_KEY="3MVG9..." \
  SF_PRIVATE_KEY_PEM="$(cat /path/to/private.pem | base64 -w0)" \
  SF_USERNAME="integration@glynac.ai.staging" \
  SF_LOGIN_URL="https://test.salesforce.com" \
  DB_PASSWORD="$(vault kv get -field=password secrets/blackdiamond/postgres-staging)" \
  MINIO_ACCESS_KEY="..." \
  MINIO_SECRET_KEY="..." \
  HMAC_SECRET_KEY_CORE="$(openssl rand -hex 32)" \
  HMAC_SECRET_KEY_ENGINEER="$(openssl rand -hex 32)" \
  PII_HMAC_KEY="$(openssl rand -hex 32)"
Note: SF_PRIVATE_KEY_PEM must be stored base64-encoded in Vault if it contains newlines. The service decodes it at startup.

7. Nomad HCL — Development
File: nomad/dev/black-diamond-salesforce-service.hcl

job "BD-Salesforce-Service-Dev-App" {
  datacenters = ["glynac-dc"]
  type        = "service"
  namespace   = "extraction-service"

  update {
    max_parallel     = 1
    health_check     = "task_states"
    min_healthy_time = "30s"
  }

  group "black-diamond-salesforce-dev-service" {
    count = 1

    network {
      port "http" {
        static       = 5710
        to           = 5710
        host_network = "private"
      }
    }

    service {
      name = "black-diamond-salesforce-service-dev"
      tags = ["apps", "logs.promtail"]
      port = "http"
      check {
        name     = "api-health"
        type     = "http"
        path     = "/api/health"
        interval = "30s"
        timeout  = "10s"
      }
    }

    constraint {
      attribute = "${attr.unique.hostname}"
      value     = "Worker-08"
    }

    task "black-diamond-salesforce-service" {
      driver = "docker"

      config {
        image       = "harbor-registry.service.consul:8085/black-diamond/black-diamond-salesforce-service:IMAGE_TAG_PLACEHOLDER"
        ports       = ["http"]
        dns_servers = ["172.17.0.1", "172.18.0.1", "8.8.8.8", "8.8.4.4", "1.1.1.1"]
      }

      vault {
        role = "blackdiamond"
      }

      template {
        destination = "secrets/env"
        env         = true
        data        = <<EOF

APP_VERSION="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.APP_VERSION }}{{ end }}"
APP_TITLE="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.APP_TITLE }}{{ end }}"
FLASK_ENV="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.FLASK_ENV }}{{ end }}"
FLASK_DEBUG="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.FLASK_DEBUG }}{{ end }}"
SECRET_KEY="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.SECRET_KEY }}{{ end }}"
PORT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.PORT }}{{ end }}"
HOST="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.HOST }}{{ end }}"
ENVIRONMENT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.ENVIRONMENT }}{{ end }}"
LOG_LEVEL="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.LOG_LEVEL }}{{ end }}"
LOG_FORMAT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.LOG_FORMAT }}{{ end }}"
LOKI_ENABLED="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.LOKI_ENABLED }}{{ end }}"

DB_HOST="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.DB_HOST }}{{ end }}"
DB_PORT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.DB_PORT }}{{ end }}"
DB_NAME="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.DB_NAME }}{{ end }}"
DB_USER="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.DB_USER }}{{ end }}"
DB_PASSWORD="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.DB_PASSWORD }}{{ end }}"
DB_SCHEMA="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.DB_SCHEMA }}{{ end }}"

SF_CONSUMER_KEY="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.SF_CONSUMER_KEY }}{{ end }}"
SF_PRIVATE_KEY_PEM="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.SF_PRIVATE_KEY_PEM }}{{ end }}"
SF_USERNAME="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.SF_USERNAME }}{{ end }}"
SF_LOGIN_URL="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.SF_LOGIN_URL }}{{ end }}"
SF_API_VERSION="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.SF_API_VERSION }}{{ end }}"
SF_BULK_PAGE_SIZE="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.SF_BULK_PAGE_SIZE }}{{ end }}"
SF_MAX_JOB_TIMEOUT_HOURS="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.SF_MAX_JOB_TIMEOUT_HOURS }}{{ end }}"

MAX_CONCURRENT_SCANS="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.MAX_CONCURRENT_SCANS }}{{ end }}"
SCAN_TIMEOUT_HOURS="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.SCAN_TIMEOUT_HOURS }}{{ end }}"
CLEANUP_DAYS="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.CLEANUP_DAYS }}{{ end }}"

HMAC_ENABLED="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.HMAC_ENABLED }}{{ end }}"
HMAC_SECRET_KEY_CORE="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.HMAC_SECRET_KEY_CORE }}{{ end }}"
HMAC_SECRET_KEY_ENGINEER="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.HMAC_SECRET_KEY_ENGINEER }}{{ end }}"
HMAC_SIGNATURE_MAX_AGE="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.HMAC_SIGNATURE_MAX_AGE }}{{ end }}"

MINIO_ENABLED="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.MINIO_ENABLED }}{{ end }}"
MINIO_ENDPOINT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.MINIO_ENDPOINT }}{{ end }}"
MINIO_ACCESS_KEY="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.MINIO_ACCESS_KEY }}{{ end }}"
MINIO_SECRET_KEY="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.MINIO_SECRET_KEY }}{{ end }}"
MINIO_SECURE="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.MINIO_SECURE }}{{ end }}"
MINIO_BUCKET="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.MINIO_BUCKET }}{{ end }}"

KAFKA_BOOTSTRAP_SERVERS="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.KAFKA_BOOTSTRAP_SERVERS }}{{ end }}"
KAFKA_CONSUMER_GROUP_ID="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.KAFKA_CONSUMER_GROUP_ID }}{{ end }}"
KAFKA_AUTO_OFFSET_RESET="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.KAFKA_AUTO_OFFSET_RESET }}{{ end }}"
KAFKA_ENABLE_AUTO_COMMIT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.KAFKA_ENABLE_AUTO_COMMIT }}{{ end }}"
KAFKA_SF_CONTACTS_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.KAFKA_SF_CONTACTS_TOPIC }}{{ end }}"
KAFKA_SF_ACCOUNTS_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.KAFKA_SF_ACCOUNTS_TOPIC }}{{ end }}"
KAFKA_SF_OPPORTUNITIES_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.KAFKA_SF_OPPORTUNITIES_TOPIC }}{{ end }}"
KAFKA_SF_ACTIVITIES_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.KAFKA_SF_ACTIVITIES_TOPIC }}{{ end }}"
KAFKA_SF_LEADS_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.KAFKA_SF_LEADS_TOPIC }}{{ end }}"
KAFKA_SF_USERS_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.KAFKA_SF_USERS_TOPIC }}{{ end }}"
KAFKA_SF_CAMPAIGNS_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.KAFKA_SF_CAMPAIGNS_TOPIC }}{{ end }}"

CLICKHOUSE_ENABLED="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.CLICKHOUSE_ENABLED }}{{ end }}"
CLICKHOUSE_HOST="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.CLICKHOUSE_HOST }}{{ end }}"
CLICKHOUSE_PORT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.CLICKHOUSE_PORT }}{{ end }}"
CLICKHOUSE_USER="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.CLICKHOUSE_USER }}{{ end }}"
CLICKHOUSE_PASSWORD="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.CLICKHOUSE_PASSWORD }}{{ end }}"
CLICKHOUSE_DATABASE="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.CLICKHOUSE_DATABASE }}{{ end }}"

PII_MASKING_ENABLED="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.PII_MASKING_ENABLED }}{{ end }}"
PII_SERVICE_URL="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.PII_SERVICE_URL }}{{ end }}"
PII_HMAC_KEY="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.PII_HMAC_KEY }}{{ end }}"
PII_SERVICE_ID="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.PII_SERVICE_ID }}{{ end }}"

ALLOWED_ORIGINS="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.ALLOWED_ORIGINS }}{{ end }}"
BD_CORE_URL="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-dev" }}{{ .Data.data.BD_CORE_URL }}{{ end }}"

EOF
      }

      resources {
        cpu    = 512
        memory = 512
      }
    }
  }
}
8. Nomad HCL — Staging
File: nomad/stage/black-diamond-salesforce-service.hcl

job "BD-Salesforce-Service-Stage-App" {
  datacenters = ["glynac-dc"]
  type        = "service"
  namespace   = "extraction-service"

  update {
    max_parallel     = 1
    health_check     = "task_states"
    min_healthy_time = "30s"
  }

  group "black-diamond-salesforce-stage-service" {
    count = 1

    network {
      port "http" {
        static       = 5711
        to           = 5711
        host_network = "private"
      }
    }

    service {
      name = "black-diamond-salesforce-service-staging"
      tags = ["apps", "logs.promtail"]
      port = "http"
      check {
        name     = "api-health"
        type     = "http"
        path     = "/api/health"
        interval = "30s"
        timeout  = "10s"
      }
    }

    constraint {
      attribute = "${attr.unique.hostname}"
      value     = "Worker-08"
    }

    task "black-diamond-salesforce-service" {
      driver = "docker"

      config {
        image       = "harbor-registry.service.consul:8085/black-diamond/black-diamond-salesforce-service:IMAGE_TAG_PLACEHOLDER"
        ports       = ["http"]
        dns_servers = ["172.17.0.1", "172.18.0.1", "8.8.8.8", "8.8.4.4", "1.1.1.1"]
      }

      vault {
        role = "blackdiamond"
      }

      template {
        destination = "secrets/env"
        env         = true
        data        = <<EOF

APP_VERSION="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.APP_VERSION }}{{ end }}"
APP_TITLE="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.APP_TITLE }}{{ end }}"
FLASK_ENV="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.FLASK_ENV }}{{ end }}"
FLASK_DEBUG="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.FLASK_DEBUG }}{{ end }}"
SECRET_KEY="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.SECRET_KEY }}{{ end }}"
PORT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.PORT }}{{ end }}"
HOST="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.HOST }}{{ end }}"
ENVIRONMENT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.ENVIRONMENT }}{{ end }}"
LOG_LEVEL="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.LOG_LEVEL }}{{ end }}"
LOG_FORMAT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.LOG_FORMAT }}{{ end }}"
LOKI_ENABLED="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.LOKI_ENABLED }}{{ end }}"

DB_HOST="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.DB_HOST }}{{ end }}"
DB_PORT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.DB_PORT }}{{ end }}"
DB_NAME="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.DB_NAME }}{{ end }}"
DB_USER="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.DB_USER }}{{ end }}"
DB_PASSWORD="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.DB_PASSWORD }}{{ end }}"
DB_SCHEMA="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.DB_SCHEMA }}{{ end }}"

SF_CONSUMER_KEY="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.SF_CONSUMER_KEY }}{{ end }}"
SF_PRIVATE_KEY_PEM="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.SF_PRIVATE_KEY_PEM }}{{ end }}"
SF_USERNAME="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.SF_USERNAME }}{{ end }}"
SF_LOGIN_URL="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.SF_LOGIN_URL }}{{ end }}"
SF_API_VERSION="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.SF_API_VERSION }}{{ end }}"
SF_BULK_PAGE_SIZE="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.SF_BULK_PAGE_SIZE }}{{ end }}"
SF_MAX_JOB_TIMEOUT_HOURS="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.SF_MAX_JOB_TIMEOUT_HOURS }}{{ end }}"

MAX_CONCURRENT_SCANS="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.MAX_CONCURRENT_SCANS }}{{ end }}"
SCAN_TIMEOUT_HOURS="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.SCAN_TIMEOUT_HOURS }}{{ end }}"
CLEANUP_DAYS="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.CLEANUP_DAYS }}{{ end }}"

HMAC_ENABLED="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.HMAC_ENABLED }}{{ end }}"
HMAC_SECRET_KEY_CORE="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.HMAC_SECRET_KEY_CORE }}{{ end }}"
HMAC_SECRET_KEY_ENGINEER="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.HMAC_SECRET_KEY_ENGINEER }}{{ end }}"
HMAC_SIGNATURE_MAX_AGE="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.HMAC_SIGNATURE_MAX_AGE }}{{ end }}"

MINIO_ENABLED="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.MINIO_ENABLED }}{{ end }}"
MINIO_ENDPOINT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.MINIO_ENDPOINT }}{{ end }}"
MINIO_ACCESS_KEY="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.MINIO_ACCESS_KEY }}{{ end }}"
MINIO_SECRET_KEY="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.MINIO_SECRET_KEY }}{{ end }}"
MINIO_SECURE="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.MINIO_SECURE }}{{ end }}"
MINIO_BUCKET="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.MINIO_BUCKET }}{{ end }}"

KAFKA_BOOTSTRAP_SERVERS="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.KAFKA_BOOTSTRAP_SERVERS }}{{ end }}"
KAFKA_CONSUMER_GROUP_ID="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.KAFKA_CONSUMER_GROUP_ID }}{{ end }}"
KAFKA_AUTO_OFFSET_RESET="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.KAFKA_AUTO_OFFSET_RESET }}{{ end }}"
KAFKA_ENABLE_AUTO_COMMIT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.KAFKA_ENABLE_AUTO_COMMIT }}{{ end }}"
KAFKA_SF_CONTACTS_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.KAFKA_SF_CONTACTS_TOPIC }}{{ end }}"
KAFKA_SF_ACCOUNTS_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.KAFKA_SF_ACCOUNTS_TOPIC }}{{ end }}"
KAFKA_SF_OPPORTUNITIES_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.KAFKA_SF_OPPORTUNITIES_TOPIC }}{{ end }}"
KAFKA_SF_ACTIVITIES_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.KAFKA_SF_ACTIVITIES_TOPIC }}{{ end }}"
KAFKA_SF_LEADS_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.KAFKA_SF_LEADS_TOPIC }}{{ end }}"
KAFKA_SF_USERS_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.KAFKA_SF_USERS_TOPIC }}{{ end }}"
KAFKA_SF_CAMPAIGNS_TOPIC="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.KAFKA_SF_CAMPAIGNS_TOPIC }}{{ end }}"

CLICKHOUSE_ENABLED="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.CLICKHOUSE_ENABLED }}{{ end }}"
CLICKHOUSE_HOST="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.CLICKHOUSE_HOST }}{{ end }}"
CLICKHOUSE_PORT="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.CLICKHOUSE_PORT }}{{ end }}"
CLICKHOUSE_USER="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.CLICKHOUSE_USER }}{{ end }}"
CLICKHOUSE_PASSWORD="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.CLICKHOUSE_PASSWORD }}{{ end }}"
CLICKHOUSE_DATABASE="{{ with secret "secrets/data/blackdiamond/blackdiamond-salesforce-service-staging" }}{{ .Data.data.CLICKHOUSE_DAT
<truncated 23458 bytes>

NOTE: The output was truncated because it was too long. Use a more targeted query or a smaller range to get the information you need
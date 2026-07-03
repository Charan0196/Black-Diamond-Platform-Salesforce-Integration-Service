import os
from dotenv import load_dotenv
from pydantic import BaseModel, field_validator
from pydantic_settings import BaseSettings
from typing import List, Optional

# Dynamically locate and load the .env file from the project root directory
current_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.abspath(os.path.join(current_dir, '..'))
env_path = os.path.join(project_root, '.env')
load_dotenv(env_path)

class SalesforceServiceSettings(BaseSettings):
    # Flask
    FLASK_ENV: str = "production"
    FLASK_DEBUG: bool = False
    SECRET_KEY: str
    PORT: int = 5712
    HOST: str = "0.0.0.0"
    ENVIRONMENT: str = "prod"

    # Logging
    LOG_LEVEL: str = "WARNING"
    LOG_FORMAT: str = "json"
    LOKI_ENABLED: bool = True

    # Database
    DB_HOST: str
    DB_PORT: int = 5432
    DB_NAME: str
    DB_USER: str
    DB_PASSWORD: str
    DB_SCHEMA: str = "salesforce"

    # Salesforce
    SF_CONSUMER_KEY: str
    SF_PRIVATE_KEY_PEM: str
    SF_USERNAME: str
    SF_LOGIN_URL: str = "https://login.salesforce.com"
    SF_API_VERSION: str = "v59.0"
    SF_BULK_PAGE_SIZE: int = 50000
    SF_MAX_JOB_TIMEOUT_HOURS: int = 6

    # Scan config
    MAX_CONCURRENT_SCANS: int = 10
    SCAN_TIMEOUT_HOURS: int = 6
    CLEANUP_DAYS: int = 30

    # Auth
    HMAC_ENABLED: bool = True
    HMAC_SECRET_KEY_CORE: str
    HMAC_SECRET_KEY_ENGINEER: str
    HMAC_SIGNATURE_MAX_AGE: int = 300

    # Storage
    MINIO_ENABLED: bool = True
    MINIO_ENDPOINT: str
    MINIO_ACCESS_KEY: str
    MINIO_SECRET_KEY: str
    MINIO_SECURE: bool = True
    MINIO_BUCKET: str = "salesforce-prod"

    # Kafka
    KAFKA_BOOTSTRAP_SERVERS: str
    KAFKA_CONSUMER_GROUP_ID: str
    KAFKA_AUTO_OFFSET_RESET: str = "earliest"
    KAFKA_ENABLE_AUTO_COMMIT: bool = True
    KAFKA_SF_CONTACTS_TOPIC: str = "sf.contacts.prod"
    KAFKA_SF_ACCOUNTS_TOPIC: str = "sf.accounts.prod"
    KAFKA_SF_OPPORTUNITIES_TOPIC: str = "sf.opportunities.prod"
    KAFKA_SF_ACTIVITIES_TOPIC: str = "sf.activities.prod"
    KAFKA_SF_LEADS_TOPIC: str = "sf.leads.prod"
    KAFKA_SF_USERS_TOPIC: str = "sf.users.prod"
    KAFKA_SF_CAMPAIGNS_TOPIC: str = "sf.campaigns.prod"

    # ClickHouse
    CLICKHOUSE_ENABLED: bool = True
    CLICKHOUSE_HOST: str
    CLICKHOUSE_PORT: int = 9000
    CLICKHOUSE_USER: str
    CLICKHOUSE_PASSWORD: str
    CLICKHOUSE_DATABASE: str = "salesforce"

    # PII
    PII_MASKING_ENABLED: bool = True
    PII_SERVICE_URL: str
    PII_HMAC_KEY: str
    PII_SERVICE_ID: str

    # Other
    ALLOWED_ORIGINS: List[str] = ["*"]
    BD_CORE_URL: str

    class Config:
        env_file = ".env"
        env_file_encoding = 'utf-8'

    @field_validator('ENVIRONMENT')
    @classmethod
    def validate_environment(cls, v):
        if v not in ['dev', 'stage', 'prod']:
            raise ValueError('ENVIRONMENT must be dev, stage or prod')
        return v

# Global settings instance
settings = None
try:
    settings = SalesforceServiceSettings()
except Exception:
    # If loading fails (e.g. missing environment variables at import time),
    # we catch the exception and let validate_settings() handle it at startup.
    pass

def validate_settings():
    """Validate all settings and return errors if any."""
    global settings
    try:
        if settings is None:
            settings = SalesforceServiceSettings()
        return None  # No errors
    except Exception as e:
        # Extract validation errors
        return {"general": {"error": str(e), "fix": "Check your .env file or Vault secrets"}}
import os
import sys

# Ensure app is in path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

# Set default environment variables for testing AT IMPORT TIME
# This ensures that when app.config is imported, all required settings validate successfully.
env_vars = {
    "SECRET_KEY": "test_secret_key_32_chars_long_minimum",
    "DB_HOST": "localhost",
    "DB_PORT": "5432",
    "DB_NAME": "salesforce_test",
    "DB_USER": "test_user",
    "DB_PASSWORD": "test_password",
    "SF_CONSUMER_KEY": "test_sf_consumer_key",
    "SF_PRIVATE_KEY_PEM": "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA0y6...-----END RSA PRIVATE KEY-----",
    "SF_USERNAME": "test_user@salesforce.com",
    "KAFKA_BOOTSTRAP_SERVERS": "localhost:9092",
    "KAFKA_CONSUMER_GROUP_ID": "sf-service-test",
    "CLICKHOUSE_HOST": "localhost",
    "CLICKHOUSE_USER": "default",
    "CLICKHOUSE_PASSWORD": "",
    "PII_SERVICE_URL": "http://localhost:8100",
    "PII_HMAC_KEY": "test_pii_hmac_key_32_chars_long",
    "PII_SERVICE_ID": "sf-service-test",
    "BD_CORE_URL": "http://localhost:5700",
    "HMAC_SECRET_KEY_CORE": "test_hmac_core_key_32_chars_long",
    "HMAC_SECRET_KEY_ENGINEER": "test_hmac_engineer_key_32_chars",
    "HMAC_ENABLED": "False",
    "MINIO_ENDPOINT": "localhost:9000",
    "MINIO_ACCESS_KEY": "minioadmin",
    "MINIO_SECRET_KEY": "minioadmin"
}
for k, v in env_vars.items():
    os.environ[k] = v

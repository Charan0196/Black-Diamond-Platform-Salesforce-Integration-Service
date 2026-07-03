import requests
import logging
from app.config import settings

logger = logging.getLogger(__name__)

class ClickHouseClient:
    def __init__(self):
        self.enabled = settings.CLICKHOUSE_ENABLED
        self.host = settings.CLICKHOUSE_HOST
        
        # ClickHouse HTTP API defaults to port 8123, native TCP is 9000.
        # We translate port 9000 to 8123 for HTTP queries.
        port = settings.CLICKHOUSE_PORT
        if port == 9000:
            self.http_port = 8123
        else:
            self.http_port = port
            
        self.url = f"http://{self.host}:{self.http_port}/"
        self.user = settings.CLICKHOUSE_USER
        self.password = settings.CLICKHOUSE_PASSWORD
        self.database = settings.CLICKHOUSE_DATABASE

    def load_parquet_from_s3(self, table_name: str, s3_path: str) -> bool:
        if not self.enabled:
            logger.info("ClickHouse loading is disabled, skipping load")
            return True

        # Translate s3:// path to MinIO HTTP URL
        endpoint = settings.MINIO_ENDPOINT
        if not endpoint.startswith("http://") and not endpoint.startswith("https://"):
            scheme = "https://" if settings.MINIO_SECURE else "http://"
            endpoint = f"{scheme}{endpoint}"
            
        if s3_path.startswith("s3://"):
            parts = s3_path[5:].split('/', 1)
            bucket = parts[0]
            key = parts[1] if len(parts) > 1 else ""
        else:
            bucket = settings.MINIO_BUCKET
            key = s3_path

        minio_url = f"{endpoint}/{bucket}/{key}"
        
        # Execute insert from S3 table function
        query = f"INSERT INTO {self.database}.{table_name.lower()} SELECT * FROM s3('{minio_url}', '{settings.MINIO_ACCESS_KEY}', '{settings.MINIO_SECRET_KEY}', 'Parquet')"
        
        try:
            logger.info(f"Triggering ClickHouse load for table {table_name} from {minio_url}")
            resp = requests.post(
                self.url,
                params={"query": query},
                auth=(self.user, self.password),
                timeout=120
            )
            if resp.status_code == 200:
                logger.info(f"ClickHouse loaded table {table_name} successfully")
                return True
            else:
                logger.error(f"ClickHouse load failed: {resp.text} (status code {resp.status_code})")
                return False
        except Exception as e:
            logger.error(f"Failed to load into ClickHouse: {e}")
            return False

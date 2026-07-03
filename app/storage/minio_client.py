import logging
from minio import Minio
from minio.error import S3Error
from app.config import settings

logger = logging.getLogger(__name__)

class MinIOClient:
    def __init__(self):
        self.client = Minio(
            settings.MINIO_ENDPOINT,
            access_key=settings.MINIO_ACCESS_KEY,
            secret_key=settings.MINIO_SECRET_KEY,
            secure=settings.MINIO_SECURE
        )
        self.bucket = settings.MINIO_BUCKET

    def ensure_bucket(self):
        if not self.client.bucket_exists(self.bucket):
            self.client.make_bucket(self.bucket)
            logger.info(f"Created bucket: {self.bucket}")

    def upload_file(self, object_name: str, data: bytes, content_type: str = "application/octet-stream"):
        try:
            self.ensure_bucket()
            self.client.put_object(
                self.bucket,
                object_name,
                data,
                length=len(data),
                content_type=content_type
            )
            logger.info(f"Uploaded to MinIO: {object_name}")
            return f"s3://{self.bucket}/{object_name}"
        except S3Error as e:
            logger.error(f"MinIO upload failed: {e}")
            raise
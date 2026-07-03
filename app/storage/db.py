import psycopg2
from psycopg2 import pool
from psycopg2.extras import Json
import logging
from datetime import datetime, timezone
from app.config import settings
from app.models.scan import Scan, SalesforceJob

logger = logging.getLogger(__name__)

class DatabaseManager:
    _pool = None

    @classmethod
    def initialize(cls):
        if cls._pool is None:
            try:
                cls._pool = pool.ThreadedConnectionPool(
                    minconn=1,
                    maxconn=20,
                    host=settings.DB_HOST,
                    port=settings.DB_PORT,
                    database=settings.DB_NAME,
                    user=settings.DB_USER,
                    password=settings.DB_PASSWORD
                )
                logger.info("Database connection pool initialized")
                cls.create_tables()
            except Exception as e:
                logger.error(f"Failed to initialize database pool: {e}")
                raise

    @classmethod
    def get_connection(cls):
        cls.initialize()
        return cls._pool.getconn()

    @classmethod
    def put_connection(cls, conn):
        if cls._pool:
            cls._pool.putconn(conn)

    @classmethod
    def create_tables(cls):
        conn = cls.get_connection()
        try:
            with conn.cursor() as cur:
                # Create schema
                cur.execute(f"CREATE SCHEMA IF NOT EXISTS {settings.DB_SCHEMA};")
                
                # Create scans table
                cur.execute(f"""
                    CREATE TABLE IF NOT EXISTS {settings.DB_SCHEMA}.scans (
                        scan_id VARCHAR(255) PRIMARY KEY,
                        org_id VARCHAR(255) NOT NULL,
                        status VARCHAR(50) NOT NULL,
                        started_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                        updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                        objects JSONB NOT NULL,
                        progress JSONB NOT NULL,
                        totals JSONB NOT NULL
                    );
                """)
                
                # Create jobs table
                cur.execute(f"""
                    CREATE TABLE IF NOT EXISTS {settings.DB_SCHEMA}.jobs (
                        job_id VARCHAR(255) PRIMARY KEY,
                        scan_id VARCHAR(255) REFERENCES {settings.DB_SCHEMA}.scans(scan_id) ON DELETE CASCADE,
                        object_name VARCHAR(255) NOT NULL,
                        state VARCHAR(50) NOT NULL,
                        records_processed INTEGER DEFAULT 0,
                        records_failed INTEGER DEFAULT 0,
                        minio_path VARCHAR(1024)
                    );
                """)
                conn.commit()
                logger.info("Database tables verified/created successfully")
        except Exception as e:
            conn.rollback()
            logger.error(f"Failed to create tables: {e}")
            raise
        finally:
            cls.put_connection(conn)

    @classmethod
    def insert_scan(cls, scan_id: str, org_id: str, objects: list[str]) -> Scan:
        conn = cls.get_connection()
        try:
            now = datetime.now(timezone.utc)
            # progress is empty initially for each object
            progress = {obj: {"state": "started", "records_processed": 0, "records_failed": 0, "pages_downloaded": 0, "minio_path": None, "sf_job_id": None} for obj in objects}
            totals = {
                "objects_total": len(objects),
                "objects_complete": 0,
                "objects_failed": 0,
                "records_extracted": 0
            }
            with conn.cursor() as cur:
                cur.execute(f"""
                    INSERT INTO {settings.DB_SCHEMA}.scans (scan_id, org_id, status, started_at, updated_at, objects, progress, totals)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (scan_id) DO NOTHING;
                """, (scan_id, org_id, "started", now, now, Json(objects), Json(progress), Json(totals)))
                conn.commit()
            return Scan(scan_id, org_id, "started", now, now, objects, progress, totals)
        except Exception as e:
            conn.rollback()
            logger.error(f"Failed to insert scan {scan_id}: {e}")
            raise
        finally:
            cls.put_connection(conn)

    @classmethod
    def update_scan(cls, scan_id: str, status: str = None, progress: dict = None, totals: dict = None) -> None:
        conn = cls.get_connection()
        try:
            now = datetime.now(timezone.utc)
            updates = ["updated_at = %s"]
            params = [now]
            if status is not None:
                updates.append("status = %s")
                params.append(status)
            if progress is not None:
                updates.append("progress = %s")
                params.append(Json(progress))
            if totals is not None:
                updates.append("totals = %s")
                params.append(Json(totals))
            
            params.append(scan_id)
            query = f"UPDATE {settings.DB_SCHEMA}.scans SET {', '.join(updates)} WHERE scan_id = %s;"
            with conn.cursor() as cur:
                cur.execute(query, tuple(params))
                conn.commit()
        except Exception as e:
            conn.rollback()
            logger.error(f"Failed to update scan {scan_id}: {e}")
            raise
        finally:
            cls.put_connection(conn)

    @classmethod
    def get_scan(cls, scan_id: str) -> Scan | None:
        conn = cls.get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(f"""
                    SELECT scan_id, org_id, status, started_at, updated_at, objects, progress, totals
                    FROM {settings.DB_SCHEMA}.scans WHERE scan_id = %s;
                """, (scan_id,))
                row = cur.fetchone()
                if row:
                    return Scan(
                        scan_id=row[0],
                        org_id=row[1],
                        status=row[2],
                        started_at=row[3],
                        updated_at=row[4],
                        objects=row[5],
                        progress=row[6],
                        totals=row[7]
                    )
                return None
        except Exception as e:
            logger.error(f"Failed to get scan {scan_id}: {e}")
            return None
        finally:
            cls.put_connection(conn)

    @classmethod
    def list_scans(cls, org_id: str = None, status: str = None) -> list[Scan]:
        conn = cls.get_connection()
        try:
            query = f"SELECT scan_id, org_id, status, started_at, updated_at, objects, progress, totals FROM {settings.DB_SCHEMA}.scans"
            conditions = []
            params = []
            if org_id:
                conditions.append("org_id = %s")
                params.append(org_id)
            if status:
                conditions.append("status = %s")
                params.append(status)
            if conditions:
                query += " WHERE " + " AND ".join(conditions)
            query += " ORDER BY started_at DESC;"
            with conn.cursor() as cur:
                cur.execute(query, tuple(params))
                rows = cur.fetchall()
                return [
                    Scan(
                        scan_id=row[0],
                        org_id=row[1],
                        status=row[2],
                        started_at=row[3],
                        updated_at=row[4],
                        objects=row[5],
                        progress=row[6],
                        totals=row[7]
                    ) for row in rows
                ]
        except Exception as e:
            logger.error(f"Failed to list scans: {e}")
            return []
        finally:
            cls.put_connection(conn)

    @classmethod
    def delete_scan(cls, scan_id: str) -> bool:
        conn = cls.get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(f"DELETE FROM {settings.DB_SCHEMA}.scans WHERE scan_id = %s;", (scan_id,))
                conn.commit()
                return cur.rowcount > 0
        except Exception as e:
            conn.rollback()
            logger.error(f"Failed to delete scan {scan_id}: {e}")
            return False
        finally:
            cls.put_connection(conn)

    @classmethod
    def insert_job(cls, job_id: str, scan_id: str, object_name: str, state: str, records_processed: int = 0, records_failed: int = 0, minio_path: str = None) -> SalesforceJob:
        conn = cls.get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(f"""
                    INSERT INTO {settings.DB_SCHEMA}.jobs (job_id, scan_id, object_name, state, records_processed, records_failed, minio_path)
                    VALUES (%s, %s, %s, %s, %s, %s, %s);
                """, (job_id, scan_id, object_name, state, records_processed, records_failed, minio_path))
                conn.commit()
            return SalesforceJob(job_id, object_name, state, records_processed, records_failed, minio_path)
        except Exception as e:
            conn.rollback()
            logger.error(f"Failed to insert job {job_id}: {e}")
            raise
        finally:
            cls.put_connection(conn)

    @classmethod
    def update_job(cls, job_id: str, state: str = None, records_processed: int = None, records_failed: int = None, minio_path: str = None) -> None:
        conn = cls.get_connection()
        try:
            updates = []
            params = []
            if state is not None:
                updates.append("state = %s")
                params.append(state)
            if records_processed is not None:
                updates.append("records_processed = %s")
                params.append(records_processed)
            if records_failed is not None:
                updates.append("records_failed = %s")
                params.append(records_failed)
            if minio_path is not None:
                updates.append("minio_path = %s")
                params.append(minio_path)
            
            params.append(job_id)
            query = f"UPDATE {settings.DB_SCHEMA}.jobs SET {', '.join(updates)} WHERE job_id = %s;"
            with conn.cursor() as cur:
                cur.execute(query, tuple(params))
                conn.commit()
        except Exception as e:
            conn.rollback()
            logger.error(f"Failed to update job {job_id}: {e}")
            raise
        finally:
            cls.put_connection(conn)

    @classmethod
    def get_jobs_for_scan(cls, scan_id: str) -> list[SalesforceJob]:
        conn = cls.get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(f"""
                    SELECT job_id, object_name, state, records_processed, records_failed, minio_path
                    FROM {settings.DB_SCHEMA}.jobs WHERE scan_id = %s;
                """, (scan_id,))
                rows = cur.fetchall()
                return [
                    SalesforceJob(
                        job_id=row[0],
                        object_name=row[1],
                        state=row[2],
                        records_processed=row[3],
                        records_failed=row[4],
                        minio_path=row[5]
                    ) for row in rows
                ]
        except Exception as e:
            logger.error(f"Failed to get jobs for scan {scan_id}: {e}")
            return []
        finally:
            cls.put_connection(conn)

    @classmethod
    def get_active_scans_count(cls) -> int:
        conn = cls.get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) FROM {settings.DB_SCHEMA}.scans WHERE status IN ('started', 'in_progress');")
                return cur.fetchone()[0]
        except Exception as e:
            logger.error(f"Failed to get active scans count: {e}")
            return 0
        finally:
            cls.put_connection(conn)

    @classmethod
    def get_statistics(cls) -> dict:
        conn = cls.get_connection()
        try:
            stats = {
                "total_scans": 0,
                "status_counts": {},
                "total_records_extracted": 0
            }
            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*), status FROM {settings.DB_SCHEMA}.scans GROUP BY status;")
                rows = cur.fetchall()
                for count, status in rows:
                    stats["total_scans"] += count
                    stats["status_counts"][status] = count
                
                # sum records_processed from jobs table (as job records represent actual extraction)
                cur.execute(f"SELECT COALESCE(SUM(records_processed), 0) FROM {settings.DB_SCHEMA}.jobs;")
                stats["total_records_extracted"] = cur.fetchone()[0]
                
            return stats
        except Exception as e:
            logger.error(f"Failed to get statistics: {e}")
            return {}
        finally:
            cls.put_connection(conn)

    @classmethod
    def cleanup_old_scans(cls, days: int) -> int:
        conn = cls.get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(f"""
                    DELETE FROM {settings.DB_SCHEMA}.scans 
                    WHERE updated_at < NOW() - INTERVAL '{days} days';
                """)
                conn.commit()
                deleted = cur.rowcount
                logger.info(f"Purged {deleted} scans older than {days} days")
                return deleted
        except Exception as e:
            conn.rollback()
            logger.error(f"Failed to cleanup old scans: {e}")
            return 0
        finally:
            cls.put_connection(conn)

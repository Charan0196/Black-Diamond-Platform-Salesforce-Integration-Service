import logging
import threading
import time
import requests
from typing import Dict, List, Optional
from datetime import datetime, timezone

from app.auth.salesforce_auth import SalesforceTokenManager
from app.clients.bulk_api_client import SalesforceBulkAPIClient, BulkJobResult
from app.storage.db import DatabaseManager
from app.storage.minio_client import MinIOClient
from app.storage.kafka_producer import KafkaProducerClient
from app.storage.clickhouse import ClickHouseClient
from app.services.polling_service import PollingService
from app.services.deduplication_service import DeduplicationService
from app.services.normalization_service import NormalizationService
from app.config import settings

logger = logging.getLogger(__name__)

SUPPORTED_OBJECTS = ["Contact", "Account", "Opportunity", "Activity", "Lead", "User", "CampaignMember"]

class ExtractionService:
    def __init__(self):
        self.token_manager = SalesforceTokenManager()
        self.bulk_client = SalesforceBulkAPIClient(self.token_manager)
        self.polling_service = PollingService(self.bulk_client)

    def _get_soql(self, object_name: str, last_modified_after: Optional[str] = None) -> str:
        templates = {
            "Contact": "SELECT {fields} FROM Contact {where_clause} ORDER BY LastModifiedDate ASC",
            "Account": "SELECT {fields} FROM Account {where_clause} ORDER BY LastModifiedDate ASC",
            "Opportunity": "SELECT {fields} FROM Opportunity {where_clause} ORDER BY LastModifiedDate ASC",
            "Task": "SELECT {fields} FROM Task {where_clause} ORDER BY LastModifiedDate ASC",
            "Event": "SELECT {fields} FROM Event {where_clause} ORDER BY LastModifiedDate ASC",
            "Lead": "SELECT {fields} FROM Lead {where_clause} ORDER BY LastModifiedDate ASC",
            "User": "SELECT {fields} FROM User {where_clause} ORDER BY LastModifiedDate ASC",
            "CampaignMember": "SELECT {fields} FROM CampaignMember {where_clause} ORDER BY LastModifiedDate ASC"
        }
        
        fields_map = {
            "Contact": ["Id", "Name", "Email", "Phone", "AccountId", "OwnerId", "CreatedDate", "LastModifiedDate"],
            "Account": ["Id", "Name", "Type", "Industry", "BillingCity", "BillingState", "OwnerId", "CreatedDate", "LastModifiedDate"],
            "Opportunity": ["Id", "Name", "AccountId", "OwnerId", "StageName", "Amount", "CloseDate", "CreatedDate", "LastModifiedDate"],
            "Task": ["Id", "Subject", "WhoId", "WhatId", "Status", "ActivityDate", "OwnerId", "CreatedDate", "LastModifiedDate"],
            "Event": ["Id", "Subject", "WhoId", "WhatId", "StartDateTime", "EndDateTime", "OwnerId", "CreatedDate", "LastModifiedDate"],
            "Lead": ["Id", "Name", "Company", "Email", "Phone", "Status", "OwnerId", "CreatedDate", "LastModifiedDate"],
            "User": ["Id", "Name", "Email", "IsActive", "CreatedDate", "LastModifiedDate"],
            "CampaignMember": ["Id", "CampaignId", "LeadId", "ContactId", "Status", "CreatedDate", "LastModifiedDate"]
        }
        
        fields = ", ".join(fields_map[object_name])
        where_conditions = []
        if object_name == "User":
            where_conditions.append("IsActive = true")
            
        if last_modified_after:
            # Salesforce SOQL DateTime literal expects unquoted ISO8601 e.g. 2026-01-01T00:00:00Z
            where_conditions.append(f"LastModifiedDate >= {last_modified_after}")
            
        where_clause = ""
        if where_conditions:
            where_clause = "WHERE " + " AND ".join(where_conditions)
            
        return templates[object_name].format(fields=fields, where_clause=where_clause).strip()

    def _get_kafka_topic(self, object_name: str) -> str:
        mapping = {
            "Contact": settings.KAFKA_SF_CONTACTS_TOPIC,
            "Account": settings.KAFKA_SF_ACCOUNTS_TOPIC,
            "Opportunity": settings.KAFKA_SF_OPPORTUNITIES_TOPIC,
            "Task": settings.KAFKA_SF_ACTIVITIES_TOPIC,
            "Event": settings.KAFKA_SF_ACTIVITIES_TOPIC,
            "Lead": settings.KAFKA_SF_LEADS_TOPIC,
            "User": settings.KAFKA_SF_USERS_TOPIC,
            "CampaignMember": settings.KAFKA_SF_CAMPAIGNS_TOPIC
        }
        return mapping.get(object_name, "sf.unknown.prod")

    def _apply_pii_masking(self, records: List[dict], object_name: str) -> List[dict]:
        if not settings.PII_MASKING_ENABLED or not records:
            return records
            
        import hmac
        import hashlib
        import json
        
        timestamp = str(int(time.time()))
        payload = {
            "service_id": settings.PII_SERVICE_ID,
            "object": object_name,
            "records": records
        }
        body_str = json.dumps(payload)
        message = f"{timestamp}:{settings.PII_SERVICE_ID}:{body_str}".encode('utf-8')
        signature = hmac.new(
            settings.PII_HMAC_KEY.encode('utf-8'),
            msg=message,
            digestmod=hashlib.sha256
        ).hexdigest()
        
        headers = {
            "X-Signature": signature,
            "X-Timestamp": timestamp,
            "X-Service-ID": settings.PII_SERVICE_ID,
            "Content-Type": "application/json"
        }
        
        try:
            resp = requests.post(
                f"{settings.PII_SERVICE_URL}/mask",
                data=body_str,
                headers=headers,
                timeout=30
            )
            resp.raise_for_status()
            return resp.json().get("records", records)
        except Exception as e:
            logger.error(f"PII Masking failed for object {object_name}: {e}")
            raise Exception(f"PII Masking failed to process records: {e}")

    def start_scan(self, data: dict) -> dict:
        scan_id = data.get("scan_id")
        org_id = data.get("org_id")
        objects = data.get("objects", [])
        filters = data.get("filters", {})
        last_modified_after = filters.get("last_modified_after")
        
        destination = data.get("destination", {})
        minio_bucket = destination.get("minio_bucket") or settings.MINIO_BUCKET
        kafka_publish = destination.get("kafka_publish", True)
        clickhouse_load = destination.get("clickhouse_load", False)

        if not scan_id or not org_id or not objects:
            return {"success": False, "error": "Missing required fields: scan_id, org_id, objects"}, 400

        # Validate objects
        invalid_objects = [obj for obj in objects if obj not in SUPPORTED_OBJECTS]
        if invalid_objects:
            return {"success": False, "error": f"Unsupported objects: {', '.join(invalid_objects)}"}, 400

        # Check concurrency limits
        active_count = DatabaseManager.get_active_scans_count()
        if active_count >= settings.MAX_CONCURRENT_SCANS:
            return {"success": False, "error": f"Maximum concurrent scans limit reached ({settings.MAX_CONCURRENT_SCANS})"}, 429

        # Verify scan doesn't exist
        existing = DatabaseManager.get_scan(scan_id)
        if existing:
            return {"success": False, "error": f"Scan with ID {scan_id} already exists"}, 400

        # Expand Activity internally to Task + Event
        expanded_objects = []
        for obj in objects:
            if obj == "Activity":
                expanded_objects.extend(["Task", "Event"])
            else:
                expanded_objects.append(obj)

        # Create Salesforce Bulk API jobs synchronously
        jobs_map = {}
        jobs_response_dict = {}
        try:
            for obj in expanded_objects:
                soql = self._get_soql(obj, last_modified_after)
                logger.info(f"Creating job for {obj} with SOQL: {soql}")
                sf_job_id = self.bulk_client.create_query_job(soql)
                jobs_map[obj] = sf_job_id
                
                # For the API response, group them back if needed, or list them out
                jobs_response_dict[obj] = sf_job_id
        except Exception as e:
            logger.error(f"Failed to create Salesforce Bulk jobs: {e}")
            # Abort any created jobs
            for obj, jid in jobs_map.items():
                self._abort_sf_job(jid)
            return {"success": False, "error": f"Salesforce job creation failed: {str(e)}"}, 500

        # Create Postgres records
        DatabaseManager.insert_scan(scan_id, org_id, objects)
        for obj, sf_job_id in jobs_map.items():
            DatabaseManager.insert_job(sf_job_id, scan_id, obj, "UploadComplete")

        # Spawn background extraction thread
        threading.Thread(
            target=self._run_scan_async,
            args=(scan_id, org_id, jobs_map, minio_bucket, kafka_publish, clickhouse_load),
            daemon=True
        ).start()

        return {
            "success": True,
            "scan_id": scan_id,
            "status": "started",
            "jobs": jobs_response_dict,
            "message": f"{len(jobs_response_dict)} Bulk API jobs created. Poll /api/scan/{scan_id}/status for progress."
        }

    def _abort_sf_job(self, job_id: str):
        url = f"{self.bulk_client._base_url()}/services/data/v59.0/jobs/query/{job_id}"
        payload = {"state": "Aborted"}
        try:
            resp = requests.patch(url, json=payload, headers=self.bulk_client._headers(), timeout=10)
            resp.raise_for_status()
            logger.info(f"Aborted Bulk API job: {job_id}")
        except Exception as e:
            logger.warning(f"Failed to abort Salesforce job {job_id}: {e}")

    def _run_scan_async(self, scan_id: str, org_id: str, jobs_map: Dict[str, str], minio_bucket: str, kafka_publish: bool, clickhouse_load: bool):
        logger.info(f"Starting background polling and extraction for scan {scan_id}")
        DatabaseManager.update_scan(scan_id, status="in_progress")
        
        minio_client = MinIOClient()
        # Override bucket
        minio_client.bucket = minio_bucket
        kafka_client = KafkaProducerClient()
        clickhouse_client = ClickHouseClient()

        # Initialize progress maps
        scan_record = DatabaseManager.get_scan(scan_id)
        if not scan_record:
            logger.error(f"Scan {scan_id} not found in database. Exiting background task.")
            return

        progress = scan_record.progress
        totals = scan_record.totals

        for obj, job_id in jobs_map.items():
            # Update scan check
            scan_check = DatabaseManager.get_scan(scan_id)
            if not scan_check or scan_check.status in ("cancelled", "cancelling"):
                logger.info(f"Scan {scan_id} is cancelled. Skipping remaining objects.")
                break

            logger.info(f"Polling job {job_id} for object {obj}")
            DatabaseManager.update_job(job_id, state="InProgress")
            
            # Update progress map
            parent_obj = "Activity" if obj in ("Task", "Event") else obj
            progress[parent_obj]["sf_job_id"] = job_id
            progress[parent_obj]["state"] = "InProgress"
            DatabaseManager.update_scan(scan_id, progress=progress)

            # Poll until completion
            job_result = self.polling_service.poll_job_with_cancellation(scan_id, job_id)
            
            if job_result is None:
                # Scan was cancelled
                DatabaseManager.update_job(job_id, state="Aborted")
                self._abort_sf_job(job_id)
                progress[parent_obj]["state"] = "Aborted"
                DatabaseManager.update_scan(scan_id, progress=progress)
                continue

            if job_result.state == "Failed":
                logger.error(f"Job {job_id} failed: {job_result.error_message}")
                DatabaseManager.update_job(job_id, state="Failed", records_failed=job_result.records_failed)
                progress[parent_obj]["state"] = "Failed"
                progress[parent_obj]["records_failed"] = job_result.records_failed
                totals["objects_failed"] += 1
                DatabaseManager.update_scan(scan_id, progress=progress, totals=totals)
                continue

            if job_result.state == "JobComplete":
                logger.info(f"Job {job_id} completed. Downloading results...")
                dedup_service = DeduplicationService()
                page_num = 0
                total_obj_records = 0
                last_s3_path = None
                
                try:
                    for records in self.bulk_client.iter_results(job_id, page_size=settings.SF_BULK_PAGE_SIZE):
                        page_num += 1
                        
                        # Apply PII masking
                        masked_records = self._apply_pii_masking(records, obj)
                        
                        # Deduplicate
                        unique_records = dedup_service.filter_duplicates(masked_records)
                        total_obj_records += len(unique_records)
                        
                        # Normalize to Parquet
                        parquet_bytes = NormalizationService.normalize_to_parquet(unique_records)
                        
                        # Upload to MinIO
                        obj_folder = obj.lower()
                        s3_key = f"{org_id}/{scan_id}/{obj_folder}/page_{page_num}.parquet"
                        last_s3_path = minio_client.upload_file(s3_key, parquet_bytes, "application/octet-stream")
                        
                        # Publish to Kafka
                        if kafka_publish:
                            topic = self._get_kafka_topic(obj)
                            for rec in unique_records:
                                kafka_client.publish(topic, rec)
                            kafka_client.flush()

                        # Update database for this page
                        DatabaseManager.update_job(
                            job_id,
                            records_processed=total_obj_records,
                            minio_path=f"s3://{minio_bucket}/{org_id}/{scan_id}/{obj_folder}/"
                        )
                        
                        progress[parent_obj]["records_processed"] = total_obj_records
                        progress[parent_obj]["pages_downloaded"] = page_num
                        progress[parent_obj]["minio_path"] = f"s3://{minio_bucket}/{org_id}/{scan_id}/{obj_folder}/"
                        totals["records_extracted"] += len(unique_records)
                        DatabaseManager.update_scan(scan_id, progress=progress, totals=totals)

                    # Mark Job as complete
                    DatabaseManager.update_job(job_id, state="JobComplete")
                    progress[parent_obj]["state"] = "JobComplete"
                    totals["objects_complete"] += 1
                    DatabaseManager.update_scan(scan_id, progress=progress, totals=totals)

                    # Trigger ClickHouse Load
                    if clickhouse_load:
                        # ClickHouse loads from the directory
                        s3_dir_wildcard = f"s3://{minio_bucket}/{org_id}/{scan_id}/{obj.lower()}/*.parquet"
                        clickhouse_client.load_parquet_from_s3(obj, s3_dir_wildcard)

                except Exception as e:
                    logger.error(f"Error processing results for job {job_id} ({obj}): {e}")
                    DatabaseManager.update_job(job_id, state="Failed")
                    progress[parent_obj]["state"] = "Failed"
                    totals["objects_failed"] += 1
                    DatabaseManager.update_scan(scan_id, progress=progress, totals=totals)
                finally:
                    # Clean up job in Salesforce
                    self.bulk_client.delete_job(job_id)

        # Final Scan Status Update
        final_scan = DatabaseManager.get_scan(scan_id)
        if final_scan:
            if final_scan.status in ("cancelled", "cancelling"):
                DatabaseManager.update_scan(scan_id, status="cancelled")
            elif totals["objects_failed"] > 0:
                DatabaseManager.update_scan(scan_id, status="failed")
            else:
                DatabaseManager.update_scan(scan_id, status="completed")
        logger.info(f"Background polling and extraction completed for scan {scan_id}")

    def cancel_scan(self, scan_id: str) -> dict:
        scan = DatabaseManager.get_scan(scan_id)
        if not scan:
            return {"success": False, "error": f"Scan {scan_id} not found"}, 404

        if scan.status in ("completed", "failed", "cancelled"):
            return {"success": False, "error": f"Scan is already in a terminal state: {scan.status}"}, 400

        # Mark as cancelled
        DatabaseManager.update_scan(scan_id, status="cancelled")

        # Find active jobs to cancel
        jobs = DatabaseManager.get_jobs_for_scan(scan_id)
        aborted = []
        already_complete = []
        
        for job in jobs:
            if job.state in ("UploadComplete", "InProgress"):
                self._abort_sf_job(job.job_id)
                DatabaseManager.update_job(job.job_id, state="Aborted")
                aborted.append(job.job_id)
            else:
                already_complete.append(job.job_id)

        return {
            "success": True,
            "scan_id": scan_id,
            "status": "cancelled",
            "jobs_aborted": aborted,
            "jobs_already_complete": already_complete,
            "message": f"Scan cancelled. {len(aborted)} jobs aborted."
        }

    def resume_scan(self, scan_id: str) -> dict:
        scan = DatabaseManager.get_scan(scan_id)
        if not scan:
            return {"success": False, "error": f"Scan {scan_id} not found"}, 404

        if scan.status not in ("failed", "cancelled"):
            return {"success": False, "error": f"Scan must be failed or cancelled to resume. Current state: {scan.status}"}, 400

        # Find which objects need to be run (those that failed, aborted or never ran)
        jobs = DatabaseManager.get_jobs_for_scan(scan_id)
        failed_jobs = [j for j in jobs if j.state in ("Failed", "Aborted")]
        
        # Build list of objects to re-run
        objects_to_rerun = [j.object_name for j in failed_jobs]
        
        # Also check if any object defined in the scan list has NO job at all
        # Map objects to existing job names
        existing_job_names = [j.object_name for j in jobs]
        
        expanded_scan_objects = []
        for obj in scan.objects:
            if obj == "Activity":
                expanded_scan_objects.extend(["Task", "Event"])
            else:
                expanded_scan_objects.append(obj)
                
        for obj in expanded_scan_objects:
            if obj not in existing_job_names:
                objects_to_rerun.append(obj)

        if not objects_to_rerun:
            return {"success": False, "error": "All objects in this scan are already completed successfully. No jobs to resume."}, 400

        # Enforce concurrent scans limit
        active_count = DatabaseManager.get_active_scans_count()
        if active_count >= settings.MAX_CONCURRENT_SCANS:
            return {"success": False, "error": f"Maximum concurrent scans limit reached ({settings.MAX_CONCURRENT_SCANS})"}, 429

        # Re-create Salesforce Bulk API jobs for the objects to rerun
        jobs_map = {}
        try:
            for obj in objects_to_rerun:
                # We assume no incremental timestamp adjustment on resume (simple re-run)
                soql = self._get_soql(obj)
                sf_job_id = self.bulk_client.create_query_job(soql)
                jobs_map[obj] = sf_job_id
        except Exception as e:
            logger.error(f"Failed to create Salesforce Bulk jobs on resume: {e}")
            for obj, jid in jobs_map.items():
                self._abort_sf_job(jid)
            return {"success": False, "error": f"Salesforce job creation failed on resume: {str(e)}"}, 500

        # Create/Update Postgres records
        progress = scan.progress
        totals = scan.totals
        
        # Reset totals failed counts for resumed run
        totals["objects_failed"] = max(0, totals["objects_failed"] - len(failed_jobs))
        DatabaseManager.update_scan(scan_id, status="in_progress", totals=totals)

        for obj, sf_job_id in jobs_map.items():
            # If the job existed, delete the old database entry to avoid primary key constraints
            # (or insert a new job and clean up the old job references).
            # To be simple and robust: we can delete the old failed job row first.
            for fj in failed_jobs:
                if fj.object_name == obj:
                    # Remove from DB
                    conn = DatabaseManager.get_connection()
                    try:
                        with conn.cursor() as cur:
                            cur.execute(f"DELETE FROM {settings.DB_SCHEMA}.jobs WHERE job_id = %s;", (fj.job_id,))
                            conn.commit()
                    finally:
                        DatabaseManager.put_connection(conn)
                        
            DatabaseManager.insert_job(sf_job_id, scan_id, obj, "UploadComplete")
            
            # Reset progress map entry
            parent_obj = "Activity" if obj in ("Task", "Event") else obj
            progress[parent_obj] = {
                "sf_job_id": sf_job_id,
                "state": "started",
                "records_processed": 0,
                "records_failed": 0,
                "pages_downloaded": 0,
                "minio_path": None
            }
        
        DatabaseManager.update_scan(scan_id, progress=progress)

        # Spawn background extraction thread (always default to true kafka_publish, false clickhouse_load for resume,
        # or we could pass historical values if we stored them. For safety, default to True/False)
        threading.Thread(
            target=self._run_scan_async,
            args=(scan_id, scan.org_id, jobs_map, settings.MINIO_BUCKET, True, False),
            daemon=True
        ).start()

        return {
            "success": True,
            "scan_id": scan_id,
            "status": "resumed",
            "jobs": jobs_map,
            "message": f"Resumed extraction. {len(jobs_map)} jobs restarted."
        }

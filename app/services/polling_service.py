import time
import logging
import requests
from app.clients.bulk_api_client import SalesforceBulkAPIClient, BulkJobResult
from app.storage.db import DatabaseManager

logger = logging.getLogger(__name__)

class PollingService:
    POLL_INTERVALS = [5, 5, 5, 5, 5, 15, 15, 15, 60, 60, 120]

    def __init__(self, bulk_client: SalesforceBulkAPIClient):
        self.client = bulk_client

    def poll_job_with_cancellation(self, scan_id: str, job_id: str) -> BulkJobResult | None:
        """
        Polls Salesforce for job status while checking the database for scan cancellation.
        Returns the BulkJobResult when complete, or None if the scan was cancelled.
        """
        intervals = iter(self.POLL_INTERVALS)
        url = f"{self.client._base_url()}/services/data/v59.0/jobs/query/{job_id}"
        
        while True:
            # Check database for cancellation status
            scan = DatabaseManager.get_scan(scan_id)
            if not scan or scan.status in ("cancelled", "cancelling"):
                logger.info(f"Scan {scan_id} cancellation detected. Aborting polling for job {job_id}")
                return None
                
            # Query Salesforce
            try:
                resp = requests.get(url, headers=self.client._headers(), timeout=self.client._timeout)
                resp.raise_for_status()
                data = resp.json()
                state = data["state"]
                
                if state in ("JobComplete", "Failed", "Aborted"):
                    return BulkJobResult(
                        job_id=job_id,
                        state=state,
                        records_processed=data.get("numberRecordsProcessed", 0),
                        records_failed=data.get("numberRecordsFailed", 0),
                        error_message=data.get("errorMessage")
                    )
            except Exception as e:
                logger.error(f"Error checking job status for {job_id}: {e}")
                
            delay = next(intervals, 120)
            logger.debug(f"Job {job_id} is in progress, waiting {delay}s")
            
            # Sleep in 1-second increments to remain responsive to cancellation
            for _ in range(delay):
                time.sleep(1)
                scan = DatabaseManager.get_scan(scan_id)
                if not scan or scan.status in ("cancelled", "cancelling"):
                    logger.info(f"Scan {scan_id} cancellation detected during sleep. Aborting polling for job {job_id}")
                    return None

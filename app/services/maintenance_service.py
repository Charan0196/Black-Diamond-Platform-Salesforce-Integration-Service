import logging
from app.storage.db import DatabaseManager
from app.config import settings

logger = logging.getLogger(__name__)

class MaintenanceService:
    @staticmethod
    def cleanup_old_scans(days: int = None) -> int:
        """
        Purges scan records older than the specified number of days (or falls back to settings).
        """
        if days is None:
            days = settings.CLEANUP_DAYS
            
        logger.info(f"Starting maintenance cleanup for scans older than {days} days")
        deleted_count = DatabaseManager.cleanup_old_scans(days)
        logger.info(f"Maintenance cleanup completed. Deleted {deleted_count} scan records.")
        return deleted_count

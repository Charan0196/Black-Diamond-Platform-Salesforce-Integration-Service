from dataclasses import dataclass
from datetime import datetime
from typing import Dict, Optional

@dataclass
class Scan:
    scan_id: str
    org_id: str
    status: str  # started, in_progress, completed, failed, cancelled
    started_at: datetime
    updated_at: datetime
    objects: list[str]
    progress: Dict[str, dict]
    totals: Dict[str, int]

    def to_dict(self):
        return {
            "scan_id": self.scan_id,
            "org_id": self.org_id,
            "status": self.status,
            "started_at": self.started_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
            "objects": self.objects,
            "progress": self.progress,
            "totals": self.totals
        }

@dataclass
class SalesforceJob:
    job_id: str
    object_name: str
    state: str
    records_processed: int
    records_failed: int
    minio_path: Optional[str] = None
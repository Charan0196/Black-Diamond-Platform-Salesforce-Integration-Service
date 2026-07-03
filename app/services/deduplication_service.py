import logging

logger = logging.getLogger(__name__)

class DeduplicationService:
    def __init__(self):
        self._seen_ids = set()

    def filter_duplicates(self, records: list[dict]) -> list[dict]:
        """
        Filters out duplicate records by their Salesforce 'Id' field.
        Returns a new list containing only records seen for the first time.
        """
        unique_records = []
        for record in records:
            rec_id = record.get("Id")
            if rec_id:
                if rec_id not in self._seen_ids:
                    self._seen_ids.add(rec_id)
                    unique_records.append(record)
            else:
                # Keep records without an Id
                unique_records.append(record)
        
        filtered_count = len(records) - len(unique_records)
        if filtered_count > 0:
            logger.info(f"Deduplication filtered out {filtered_count} records")
            
        return unique_records

    def reset(self):
        """Clears the seen IDs cache."""
        self._seen_ids.clear()

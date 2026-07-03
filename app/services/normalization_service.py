import io
import pandas as pd
import logging

logger = logging.getLogger(__name__)

class NormalizationService:
    @staticmethod
    def normalize_to_parquet(records: list[dict]) -> bytes:
        """
        Converts list of Salesforce record dictionaries to Parquet bytes.
        Performs basic datatype normalization (casting dates/datetimes).
        """
        if not records:
            df = pd.DataFrame()
        else:
            df = pd.DataFrame(records)

        # List of columns to try to convert to datetime
        datetime_cols = [
            'CreatedDate', 'LastModifiedDate', 'SystemModstamp', 
            'CloseDate', 'ActivityDate', 'StartDateTime', 'EndDateTime'
        ]
        
        for col in datetime_cols:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], errors='coerce')

        # Convert numeric columns
        numeric_cols = ['Amount']
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')

        # Write to Parquet in-memory
        out = io.BytesIO()
        df.to_parquet(out, index=False, engine='pyarrow')
        return out.getvalue()

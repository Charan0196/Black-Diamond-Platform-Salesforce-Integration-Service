import pandas as pd
import io
from app.services.normalization_service import NormalizationService

def test_normalize_to_parquet():
    records = [
        {
            "Id": "003000000000001",
            "Name": "John Doe",
            "CreatedDate": "2026-05-08T10:00:00.000+0000",
            "Amount": "1500.50"
        },
        {
            "Id": "003000000000002",
            "Name": "Jane Smith",
            "CreatedDate": "2026-05-09T12:00:00.000+0000",
            "Amount": "2500"
        }
    ]

    parquet_bytes = NormalizationService.normalize_to_parquet(records)
    assert isinstance(parquet_bytes, bytes)
    assert len(parquet_bytes) > 0

    # Load back using pandas to check schema/values
    df = pd.read_parquet(io.BytesIO(parquet_bytes))
    assert len(df) == 2
    assert list(df.columns) == ["Id", "Name", "CreatedDate", "Amount"]
    
    # Check date conversion
    assert pd.api.types.is_datetime64_any_dtype(df["CreatedDate"])
    # Check numeric conversion
    assert pd.api.types.is_numeric_dtype(df["Amount"])
    assert df["Amount"].iloc[0] == 1500.50
    assert df["Amount"].iloc[1] == 2500.0

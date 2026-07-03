from app.services.deduplication_service import DeduplicationService

def test_deduplication():
    records = [
        {"Id": "1", "Name": "Record 1"},
        {"Id": "2", "Name": "Record 2"},
        {"Id": "1", "Name": "Record 1 Duplicate"},
        {"Id": "3", "Name": "Record 3"},
        {"Id": None, "Name": "No Id Record 1"},
        {"Id": None, "Name": "No Id Record 2"}
    ]

    dedup = DeduplicationService()
    filtered = dedup.filter_duplicates(records)

    assert len(filtered) == 5
    # Should keep first occurrence of Id "1"
    assert filtered[0] == {"Id": "1", "Name": "Record 1"}
    assert filtered[1] == {"Id": "2", "Name": "Record 2"}
    assert filtered[2] == {"Id": "3", "Name": "Record 3"}
    # Should keep both records without IDs
    assert filtered[3] == {"Id": None, "Name": "No Id Record 1"}
    assert filtered[4] == {"Id": None, "Name": "No Id Record 2"}

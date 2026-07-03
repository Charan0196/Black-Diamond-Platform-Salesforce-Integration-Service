from app.config import validate_settings

def test_validate_settings_success():
    errors = validate_settings()
    assert errors is None, f"Configuration validation failed: {errors}"
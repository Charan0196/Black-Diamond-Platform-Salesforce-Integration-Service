import pytest
from unittest.mock import patch, MagicMock
from app.main import create_app
from app.config import settings

@pytest.fixture
def app():
    # Mock DatabaseManager.initialize so it doesn't try to connect to a real DB at startup
    with patch("app.storage.db.DatabaseManager.initialize") as mock_init:
        app = create_app()
        app.config["TESTING"] = True
        yield app

@pytest.fixture
def client(app):
    return app.test_client()

def test_health_endpoint_healthy(client):
    with patch("app.auth.salesforce_auth.SalesforceTokenManager.get_token") as mock_token, \
         patch("app.storage.minio_client.MinIOClient") as mock_minio, \
         patch("app.storage.kafka_producer.KafkaProducerClient") as mock_kafka:
         
         # Mock successful connections
         mock_token.return_value = ("token", "https://instance.salesforce.com")
         mock_minio.return_value.client.bucket_exists.return_value = True
         mock_kafka.return_value.producer.poll.return_value = 0
         
         resp = client.get("/api/health")
         assert resp.status_code == 200
         assert resp.json["status"] == "healthy"
         assert resp.json["salesforce_connected"] is True
         assert resp.json["minio_connected"] is True
         assert resp.json["kafka_connected"] is True

def test_health_endpoint_degraded(client):
    with patch("app.auth.salesforce_auth.SalesforceTokenManager.get_token", side_effect=Exception("SF Error")), \
         patch("app.storage.minio_client.MinIOClient") as mock_minio, \
         patch("app.storage.kafka_producer.KafkaProducerClient") as mock_kafka:
         
         mock_minio.return_value.client.bucket_exists.return_value = True
         mock_kafka.return_value.producer.poll.return_value = 0
         
         resp = client.get("/api/health")
         assert resp.status_code == 503
         assert resp.json["status"] == "degraded"
         assert resp.json["salesforce_connected"] is False

def test_objects_endpoint(client):
    resp = client.get("/api/objects")
    assert resp.status_code == 200
    assert "supported_objects" in resp.json
    objects = [obj["name"] for obj in resp.json["supported_objects"]]
    assert "Contact" in objects
    assert "Account" in objects
    assert "Opportunity" in objects

def test_batch_info_endpoint(client):
    with patch("app.auth.salesforce_auth.SalesforceTokenManager.get_token") as mock_get_token, \
         patch("app.storage.db.DatabaseManager.get_active_scans_count", return_value=0), \
         patch("requests.get") as mock_get:
        
        mock_get_token.return_value = ("test_token", "https://test.salesforce.com")
        
        # Mock requests.get response for Organization query and limits
        mock_org_resp = MagicMock()
        mock_org_resp.status_code = 200
        mock_org_resp.json.return_value = {
            "records": [{"Id": "00D000000000001", "Name": "Test Org", "IsSandbox": True}]
        }
        
        mock_limits_resp = MagicMock()
        mock_limits_resp.status_code = 200
        mock_limits_resp.json.return_value = {
            "DailyApiRequests": {"Max": 50000, "Remaining": 49000}
        }
        
        # Side effect to return org query response, then limits response
        mock_get.side_effect = [mock_org_resp, mock_limits_resp]
        
        resp = client.get("/api/batch/info")
        assert resp.status_code == 200
        assert resp.json["org"]["name"] == "Test Org"
        assert resp.json["api_limits"]["daily_api_requests"]["max"] == 50000
        assert resp.json["api_limits"]["daily_api_requests"]["remaining"] == 49000


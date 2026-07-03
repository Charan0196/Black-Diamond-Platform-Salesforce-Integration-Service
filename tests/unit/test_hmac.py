import pytest
import hmac
import hashlib
import time
from flask import Flask, request, jsonify
from app.auth.hmac_auth import require_hmac
from app.config import settings

@pytest.fixture
def app():
    app = Flask("test_app")
    app.config["TESTING"] = True
    
    @app.route("/test-hmac", methods=["POST"])
    @require_hmac
    def test_endpoint():
        return jsonify({"success": True}), 200
        
    return app

@pytest.fixture
def client(app):
    return app.test_client()

def test_hmac_disabled_by_default(client):
    # Disable HMAC and assert endpoint is publicly accessible
    settings.HMAC_ENABLED = False
    resp = client.post("/test-hmac", json={"hello": "world"})
    assert resp.status_code == 200
    assert resp.json == {"success": True}

def test_hmac_missing_headers(client):
    settings.HMAC_ENABLED = True
    
    # Missing signature/timestamp headers should trigger 401
    resp = client.post("/test-hmac", json={"hello": "world"})
    assert resp.status_code == 401

def test_hmac_expired_timestamp(client):
    settings.HMAC_ENABLED = True
    expired_time = int(time.time()) - 600 # 10 mins ago (max age is 300)
    
    headers = {
        "X-Signature": "dummy_sig",
        "X-Timestamp": str(expired_time),
        "X-Key-Type": "core"
    }
    resp = client.post("/test-hmac", json={"hello": "world"}, headers=headers)
    assert resp.status_code == 401

def test_hmac_valid_signature_core(client):
    settings.HMAC_ENABLED = True
    settings.HMAC_SECRET_KEY_CORE = "test_hmac_core_key_32_chars_long"
    
    timestamp = str(int(time.time()))
    body = '{"hello": "world"}'
    
    # Sign format: timestamp:method:path:body
    message = f"{timestamp}:POST:/test-hmac:{body}".encode('utf-8')
    signature = hmac.new(
        settings.HMAC_SECRET_KEY_CORE.encode('utf-8'),
        msg=message,
        digestmod=hashlib.sha256
    ).hexdigest()
    
    headers = {
        "X-Signature": signature,
        "X-Timestamp": timestamp,
        "X-Key-Type": "core",
        "Content-Type": "application/json"
    }
    resp = client.post("/test-hmac", data=body, headers=headers)
    assert resp.status_code == 200
    assert resp.json == {"success": True}

def test_hmac_invalid_signature(client):
    settings.HMAC_ENABLED = True
    settings.HMAC_SECRET_KEY_CORE = "test_hmac_core_key_32_chars_long"
    
    timestamp = str(int(time.time()))
    body = '{"hello": "world"}'
    
    headers = {
        "X-Signature": "wrong_signature",
        "X-Timestamp": timestamp,
        "X-Key-Type": "core",
        "Content-Type": "application/json"
    }
    resp = client.post("/test-hmac", data=body, headers=headers)
    assert resp.status_code == 401

import hmac
import hashlib
import time
from functools import wraps
from flask import request, abort
import logging
from app.config import settings

logger = logging.getLogger(__name__)

def require_hmac(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if not settings or not settings.HMAC_ENABLED:
            return f(*args, **kwargs)
            
        signature = request.headers.get("X-Signature")
        timestamp = request.headers.get("X-Timestamp")
        key_type = request.headers.get("X-Key-Type", "core")
        
        if not signature or not timestamp:
            logger.warning("Missing HMAC signature or timestamp headers")
            abort(401, description="Missing HMAC signature or timestamp headers")
            
        try:
            timestamp_int = int(timestamp)
        except ValueError:
            logger.warning(f"Invalid timestamp format: {timestamp}")
            abort(400, description="Invalid timestamp format")
            
        # Replay attack prevention: signature must be recent
        now = int(time.time())
        if abs(now - timestamp_int) > settings.HMAC_SIGNATURE_MAX_AGE:
            logger.warning(f"HMAC timestamp expired: diff={abs(now - timestamp_int)}s")
            abort(401, description="Request signature has expired")
            
        # Select appropriate secret key
        if key_type == "core":
            secret_key = settings.HMAC_SECRET_KEY_CORE
        elif key_type == "engineer":
            secret_key = settings.HMAC_SECRET_KEY_ENGINEER
        else:
            logger.warning(f"Invalid HMAC key type: {key_type}")
            abort(400, description="Invalid HMAC key type")
            
        # Construct message to sign: timestamp:method:path:body
        body = request.get_data(as_text=True)
        message = f"{timestamp}:{request.method}:{request.path}:{body}".encode('utf-8')
        
        computed_sig = hmac.new(
            secret_key.encode('utf-8'),
            msg=message,
            digestmod=hashlib.sha256
        ).hexdigest()
        
        if not hmac.compare_digest(computed_sig, signature):
            logger.warning("HMAC signature verification failed")
            abort(401, description="HMAC signature verification failed")
            
        return f(*args, **kwargs)
    return decorated

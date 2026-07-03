import time
import jwt
import requests
from threading import Lock
import logging
from app.config import SalesforceServiceSettings

logger = logging.getLogger(__name__)

settings = SalesforceServiceSettings()

class SalesforceTokenManager:
    """Manages OAuth 2.0 JWT Bearer tokens with automatic refresh."""

    def __init__(self):
        self._consumer_key = settings.SF_CONSUMER_KEY
        
        # Base64-decode PEM if it is encoded (doesn't start with standard PEM header)
        private_key = settings.SF_PRIVATE_KEY_PEM
        if private_key and not private_key.strip().startswith("-----BEGIN"):
            try:
                import base64
                private_key = base64.b64decode(private_key.strip()).decode('utf-8')
                logger.info("Successfully base64-decoded Salesforce private key")
            except Exception as e:
                logger.error(f"Failed to base64-decode SF_PRIVATE_KEY_PEM: {e}")
                
        self._private_key = private_key
        self._username = settings.SF_USERNAME
        self._login_url = settings.SF_LOGIN_URL
        self._access_token = None
        self._instance_url = None
        self._expires_at = 0
        self._lock = Lock()

    def get_token(self) -> tuple[str, str]:
        """Returns (access_token, instance_url), refreshing if within 5 minutes of expiry."""
        with self._lock:
            if time.time() > (self._expires_at - 300):
                self._refresh()
        return self._access_token, self._instance_url

    def _refresh(self):
        now = int(time.time())
        claim = {
            "iss": self._consumer_key,
            "sub": self._username,
            "aud": self._login_url,
            "exp": now + 180,
        }
        # Note: private_key should be bytes; handle PEM decoding if needed
        if isinstance(self._private_key, str):
            self._private_key = self._private_key.encode()
        signed_jwt = jwt.encode(claim, self._private_key, algorithm="RS256")

        resp = requests.post(
            f"{self._login_url}/services/oauth2/token",
            data={
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": signed_jwt,
            },
            timeout=30,
        )
        resp.raise_for_status()
        data = resp.json()

        self._access_token = data["access_token"]
        self._instance_url = data["instance_url"]
        self._expires_at = now + 7200  # ~2 hours
        logger.info("Salesforce token refreshed successfully")
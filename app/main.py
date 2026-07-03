import sys
import os

# If run directly as a script, dynamically append the project root directory to sys.path
# so that absolute package imports (e.g. from app.config) resolve correctly.
if __name__ == "__main__" or not __package__:
    project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
    if project_root not in sys.path:
        sys.path.insert(0, project_root)

import logging
from flask import Flask
from app.config import validate_settings
from app.storage.db import DatabaseManager
from app.routes import api_bp

logger = logging.getLogger(__name__)

def create_app():
    # 1. Validate configuration settings
    errors = validate_settings()
    if errors:
        logger.error("=" * 80)
        logger.error("[ERROR] CONFIGURATION VALIDATION FAILED")
        logger.error("=" * 80)
        for field, details in errors.items():
            logger.error(f"\n[{field}]")
            logger.error(f"  Error: {details['error']}")
            logger.error(f"  Fix:   {details.get('fix', 'Check configuration')}")
        logger.error("=" * 80)
        logger.error("Fix the errors above and restart the service.")
        logger.error("=" * 80)
        sys.exit(1)

    # 2. Initialize Database pool and verify schema (Fail Fast)
    try:
        DatabaseManager.initialize()
    except Exception as e:
        logger.critical(f"FATAL: Database initialization failed: {e}")
        sys.exit(1)

    app = Flask(__name__)
    
    # 3. Register blueprints (includes all REST API routes under /api prefix)
    app.register_blueprint(api_bp)

    return app

if __name__ == "__main__":
    app = create_app()
    from app.config import settings
    port = settings.PORT if settings else 5712
    host = settings.HOST if settings else "0.0.0.0"
    app.run(host=host, port=port, debug=False)
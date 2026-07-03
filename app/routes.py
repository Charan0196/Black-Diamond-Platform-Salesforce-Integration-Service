import requests
import time
import logging
from flask import Blueprint, request, jsonify
from flask_restx import Api, Resource, fields
from app.auth.hmac_auth import require_hmac
from app.services.extraction_service import ExtractionService
from app.services.maintenance_service import MaintenanceService
from app.storage.db import DatabaseManager
from app.auth.salesforce_auth import SalesforceTokenManager
from app.config import settings

logger = logging.getLogger(__name__)

api_bp = Blueprint('api', __name__, url_prefix='/api')
api = Api(api_bp, version='1.0', title='Black Diamond Salesforce Service', description='Salesforce Bulk API Extraction Service', doc='/doc')

# RESTX Models for Swagger documentation
scan_start_model = api.model('ScanStart', {
    'scan_id': fields.String(required=True, description='Unique Scan ID'),
    'org_id': fields.String(required=True, description='Organization ID'),
    'objects': fields.List(fields.String, required=True, description='Salesforce objects to extract'),
    'filters': fields.Raw(description='Incremental filters e.g. last_modified_after'),
    'output_format': fields.String(default='parquet', description='Output format (parquet or json)'),
    'destination': fields.Raw(description='Custom destination overrides (minio_bucket, kafka_publish, clickhouse_load)')
})

@api.route('/health')
class Health(Resource):
    def get(self):
        """Service health check with dependency verification."""
        status = "healthy"
        sf_connected = True
        minio_connected = True
        kafka_connected = True
        errors = {}
        
        # Check Salesforce auth
        try:
            token_manager = SalesforceTokenManager()
            token_manager.get_token()
        except Exception as e:
            sf_connected = False
            status = "degraded"
            errors["salesforce"] = str(e)
            
        # Check MinIO connectivity
        try:
            from app.storage.minio_client import MinIOClient
            mc = MinIOClient()
            mc.client.bucket_exists(mc.bucket)
        except Exception as e:
            minio_connected = False
            status = "degraded"
            errors["minio"] = str(e)
            
        # Check Kafka connectivity
        try:
            from app.storage.kafka_producer import KafkaProducerClient
            kp = KafkaProducerClient()
            kp.producer.poll(0)
        except Exception as e:
            kafka_connected = False
            status = "degraded"
            errors["kafka"] = str(e)

        resp_body = {
            "status": status,
            "service": "black-diamond-salesforce-service",
            "version": "1.0.0",
            "salesforce_connected": sf_connected,
            "minio_connected": minio_connected,
            "kafka_connected": kafka_connected
        }
        if errors:
            resp_body["errors"] = errors
            
        code = 200 if status == "healthy" else 503
        return resp_body, code

@api.route('/key/verify')
class KeyVerify(Resource):
    @require_hmac
    def get(self):
        """Verifies HMAC signature and key permissions."""
        key_type = request.headers.get("X-Key-Type", "core")
        return {"success": True, "key_type": key_type}, 200

@api.route('/scan/start')
class ScanStart(Resource):
    @require_hmac
    @api.expect(scan_start_model)
    def post(self):
        """Starts a new Salesforce extraction scan."""
        data = request.json
        service = ExtractionService()
        result = service.start_scan(data)
        
        # Handle custom status codes returned by ExtractionService
        if isinstance(result, tuple):
            return result[0], result[1]
        return result, 202

@api.route('/scan/list')
class ScanList(Resource):
    @require_hmac
    def get(self):
        """Lists all scans, optionally filtered by org_id and status."""
        org_id = request.args.get("org_id")
        status = request.args.get("status")
        scans = DatabaseManager.list_scans(org_id=org_id, status=status)
        return [s.to_dict() for s in scans], 200

@api.route('/scan/<string:scan_id>/status')
class ScanStatus(Resource):
    @require_hmac
    def get(self, scan_id):
        """Gets status and progress details of a scan."""
        scan = DatabaseManager.get_scan(scan_id)
        if not scan:
            return {"success": False, "error": f"Scan {scan_id} not found"}, 404
        return scan.to_dict(), 200

@api.route('/scan/<string:scan_id>/cancel')
class ScanCancel(Resource):
    @require_hmac
    def post(self, scan_id):
        """Cancels an in-progress scan and aborts Salesforce Bulk jobs."""
        service = ExtractionService()
        result = service.cancel_scan(scan_id)
        if isinstance(result, tuple):
            return result[0], result[1]
        return result, 200

@api.route('/scan/<string:scan_id>/resume')
class ScanResume(Resource):
    @require_hmac
    def post(self, scan_id):
        """Resumes a failed or cancelled scan by restarting failed jobs."""
        service = ExtractionService()
        result = service.resume_scan(scan_id)
        if isinstance(result, tuple):
            return result[0], result[1]
        return result, 200

@api.route('/scan/<string:scan_id>/remove')
class ScanRemove(Resource):
    @require_hmac
    def delete(self, scan_id):
        """Removes a scan record from the database."""
        deleted = DatabaseManager.delete_scan(scan_id)
        if not deleted:
            return {"success": False, "error": f"Scan {scan_id} not found or could not be deleted"}, 404
        return {"success": True, "message": f"Scan {scan_id} removed from database"}, 200

@api.route('/scan/statistics')
class ScanStatistics(Resource):
    @require_hmac
    def get(self):
        """Retrieves aggregated scan extraction statistics."""
        stats = DatabaseManager.get_statistics()
        return stats, 200

@api.route('/maintenance/cleanup')
class MaintenanceCleanup(Resource):
    @require_hmac
    def post(self):
        """Purges old scan records (requires engineer-key verification)."""
        key_type = request.headers.get("X-Key-Type")
        if key_type != "engineer":
            return {"success": False, "error": "Unauthorized: Purging requires engineer-key permissions"}, 403
            
        data = request.json or {}
        days = data.get("days") or request.args.get("days", type=int)
        
        deleted_count = MaintenanceService.cleanup_old_scans(days)
        return {
            "success": True,
            "message": f"Purge cleanup completed. Removed {deleted_count} scan records."
        }, 200

@api.route('/objects')
class ObjectsList(Resource):
    @require_hmac
    def get(self):
        """Lists supported Salesforce objects and query designs."""
        return {
            "supported_objects": [
                {
                    "name": "Contact",
                    "label": "Contacts",
                    "soql_template": "SELECT {fields} FROM Contact {where_clause} ORDER BY LastModifiedDate ASC",
                    "default_fields": ["Id", "Name", "Email", "Phone", "AccountId", "OwnerId", "CreatedDate", "LastModifiedDate"],
                    "supports_incremental": True
                },
                {
                    "name": "Account",
                    "label": "Accounts",
                    "soql_template": "SELECT {fields} FROM Account {where_clause} ORDER BY LastModifiedDate ASC",
                    "default_fields": ["Id", "Name", "Type", "Industry", "BillingCity", "BillingState", "OwnerId", "CreatedDate", "LastModifiedDate"],
                    "supports_incremental": True
                },
                {
                    "name": "Opportunity",
                    "label": "Opportunities",
                    "soql_template": "SELECT {fields} FROM Opportunity {where_clause} ORDER BY LastModifiedDate ASC",
                    "default_fields": ["Id", "Name", "AccountId", "OwnerId", "StageName", "Amount", "CloseDate", "CreatedDate", "LastModifiedDate"],
                    "supports_incremental": True
                },
                {
                    "name": "Activity",
                    "label": "Activities (Tasks + Events)",
                    "soql_template": "SELECT {fields} FROM Task/Event {where_clause} ORDER BY LastModifiedDate ASC",
                    "default_fields": ["Id", "Subject", "WhoId", "WhatId", "Status/StartDateTime", "OwnerId", "CreatedDate", "LastModifiedDate"],
                    "supports_incremental": True
                },
                {
                    "name": "Lead",
                    "label": "Leads",
                    "soql_template": "SELECT {fields} FROM Lead {where_clause} ORDER BY LastModifiedDate ASC",
                    "default_fields": ["Id", "Name", "Company", "Email", "Phone", "Status", "OwnerId", "CreatedDate", "LastModifiedDate"],
                    "supports_incremental": True
                },
                {
                    "name": "User",
                    "label": "Users",
                    "soql_template": "SELECT {fields} FROM User {where_clause} ORDER BY LastModifiedDate ASC",
                    "default_fields": ["Id", "Name", "Email", "IsActive", "CreatedDate", "LastModifiedDate"],
                    "supports_incremental": True
                },
                {
                    "name": "CampaignMember",
                    "label": "Campaign Members",
                    "soql_template": "SELECT {fields} FROM CampaignMember {where_clause} ORDER BY LastModifiedDate ASC",
                    "default_fields": ["Id", "CampaignId", "LeadId", "ContactId", "Status", "CreatedDate", "LastModifiedDate"],
                    "supports_incremental": True
                }
            ]
        }, 200

@api.route('/batch/info')
class BatchInfo(Resource):
    @require_hmac
    def get(self):
        """Retrieves Salesforce org details and current API quota limits."""
        try:
            token_manager = SalesforceTokenManager()
            token, instance_url = token_manager.get_token()
            headers = {"Authorization": f"Bearer {token}"}
            
            # Fetch Org Details
            org_id = ""
            org_name = "Salesforce Org"
            is_sandbox = False
            
            query_url = f"{instance_url}/services/data/v59.0/query?q=SELECT+Id,Name,IsSandbox+FROM+Organization"
            org_resp = requests.get(query_url, headers=headers, timeout=10)
            if org_resp.status_code == 200:
                records = org_resp.json().get("records", [])
                if records:
                    org_id = records[0].get("Id", "")
                    org_name = records[0].get("Name", "")
                    is_sandbox = records[0].get("IsSandbox", False)
            
            # Fetch Limits
            limits_url = f"{instance_url}/services/data/v59.0/limits"
            limits_resp = requests.get(limits_url, headers=headers, timeout=10)
            limits_data = limits_resp.json() if limits_resp.status_code == 200 else {}
            
            daily_api = limits_data.get("DailyApiRequests", {"Max": 15000, "Remaining": 15000})
            
            # Calculate token expiration (approximate since we refresh at 300s window)
            expires_in = int(max(0, token_manager._expires_at - time.time()))

            return {
                "org": {
                    "id": org_id,
                    "name": org_name,
                    "instance_url": instance_url,
                    "api_version": "59.0",
                    "sandbox": is_sandbox
                },
                "api_limits": {
                    "daily_api_requests": {
                        "max": daily_api.get("Max", 15000),
                        "remaining": daily_api.get("Remaining", 15000)
                    },
                    "bulk_api_jobs": {
                        "active": DatabaseManager.get_active_scans_count(),
                        "max_concurrent": settings.MAX_CONCURRENT_SCANS
                    }
                },
                "token_expires_in_seconds": expires_in
            }, 200
        except Exception as e:
            logger.error(f"Failed to fetch batch info: {e}")
            return {"success": False, "error": f"Salesforce API limit fetch failed: {str(e)}"}, 500

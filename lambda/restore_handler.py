#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Lambda Handler for AgentCore Memory Restore

Restores an AgentCore Memory from a sharded snapshot in S3.
Validates snapshot integrity before restore and verifies after.

Metadata Restore Strategy:
    Records WITHOUT metadata: Use boto3 BatchCreateMemoryRecords (with memoryStrategyId for proper strategy association)
    Records WITH metadata: Use direct API call to BatchCreateMemoryRecords WITHOUT memoryStrategyId
    
    Key Finding: BatchCreateMemoryRecords DOES persist custom metadata when memoryStrategyId is NOT provided.
    However, BatchUpdateMemoryRecords does NOT persist custom metadata regardless of memoryStrategyId.
    
    Per AWS Docs: "Without memoryStrategyId, the service stores all metadata keys in the payload as-is on the record."
    Note: Records created without memoryStrategyId won't be associated with a strategy's namespace template,
    but will still be queryable by the explicit namespaces provided.

Environment Variables:
    BACKUP_BUCKET: S3 bucket containing snapshots (the only bucket restores may read from)
    REGION: AWS region for AgentCore operations
    ALLOWED_MEMORY_PREFIXES: Comma-separated memory name prefixes that may be
        restored into (see access_control.py). Other target memory IDs are rejected.

Event Input:
{
    "manifest_uri": "s3://bucket/path/manifest.json",  # Required
    "target_memory_id": "agentcore_memory_restored-xyz9876543",  # Required
    "strategy_mapping": {                               # Optional
        "source_strategy_id": "target_strategy_id"
    },
    "skip_validation": false,                          # Optional, default false
    "verify_after": true,                              # Optional, default true
    "restore_metadata": true                           # Optional, default true
}

Response:
{
    "status": "SUCCESS" | "PARTIAL" | "FAILED",
    "snapshot_id": "uuid",
    "target_memory_id": "...",
    "records_restored": N,
    "records_failed": N,
    "records_with_metadata": N,      # Records that had metadata restored
    "validation": {...},             # Pre-restore validation
    "verification": {...},           # Post-restore verification
    "error": "..."                   # If status=FAILED
}
"""

import hashlib
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Optional
from dataclasses import dataclass, field, asdict
import urllib3

import boto3
from botocore.config import Config
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest

from access_control import (
    AccessDeniedError,
    check_memory_allowed,
    check_snapshot_location,
    get_allowed_prefixes,
)

# Initialize urllib3 pool manager for HTTP requests
http = urllib3.PoolManager()

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Configuration
BATCH_CREATE_SIZE = 100
SNAPSHOT_VERSION = "2.0"


def compute_checksum(data: bytes) -> str:
    """Compute SHA256 checksum of data."""
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def parse_s3_uri(s3_uri: str) -> tuple:
    """Parse S3 URI into bucket and key."""
    if not s3_uri.startswith('s3://'):
        raise ValueError(f"Invalid S3 URI: {s3_uri}")
    
    path = s3_uri[5:]
    parts = path.split('/', 1)
    
    if len(parts) < 2:
        raise ValueError(f"Invalid S3 URI (missing key): {s3_uri}")
    
    return parts[0], parts[1]


@dataclass
class SnapshotManifest:
    """Manifest for a complete snapshot."""
    snapshot_version: str = SNAPSHOT_VERSION
    snapshot_id: str = ""
    created_at: str = ""
    source_memory: dict = field(default_factory=dict)
    strategies: list = field(default_factory=list)
    shards: dict = field(default_factory=dict)
    summary: dict = field(default_factory=dict)
    manifest_checksum: str = ""
    
    def to_dict(self) -> dict:
        return asdict(self)
    
    @classmethod
    def from_dict(cls, data: dict) -> 'SnapshotManifest':
        return cls(**data)


class MemoryRestoreHandler:
    """Handles memory restore operations."""
    
    def __init__(self, region: str):
        self.region = region
        self.config = Config(
            region_name=region,
            retries={'max_attempts': 3, 'mode': 'adaptive'}
        )
        self.control_client = boto3.client('bedrock-agentcore-control', config=self.config)
        self.data_client = boto3.client('bedrock-agentcore', config=self.config)
        self.s3_client = boto3.client('s3', config=self.config)
    
    def get_memory_config(self, memory_id: str) -> dict:
        """Retrieve memory configuration."""
        logger.info(f"Fetching memory configuration for: {memory_id}")
        response = self.control_client.get_memory(memoryId=memory_id)
        return response.get('memory', {})
    
    def load_manifest(self, bucket: str, key: str) -> SnapshotManifest:
        """Load and validate a snapshot manifest from S3."""
        logger.info(f"Loading manifest from s3://{bucket}/{key}")
        
        response = self.s3_client.get_object(Bucket=bucket, Key=key)
        manifest_bytes = response['Body'].read()
        manifest_dict = json.loads(manifest_bytes.decode('utf-8'))
        
        # Validate manifest checksum
        stored_checksum = manifest_dict.get('manifest_checksum', '')
        manifest_dict_copy = manifest_dict.copy()
        manifest_dict_copy['manifest_checksum'] = ''
        expected_json = json.dumps(manifest_dict_copy, sort_keys=True, default=str)
        expected_checksum = compute_checksum(expected_json.encode('utf-8'))
        
        if stored_checksum != expected_checksum:
            raise ValueError(f"Manifest checksum mismatch")
        
        manifest = SnapshotManifest.from_dict(manifest_dict)
        logger.info(f"Manifest validated: {manifest.snapshot_id}")
        return manifest
    
    def validate_snapshot(self, bucket: str, manifest_key: str) -> dict:
        """Validate snapshot integrity."""
        logger.info("Validating snapshot integrity...")
        
        results = {
            'valid': True,
            'manifest_valid': False,
            'shards_checked': 0,
            'shards_valid': 0,
            'shards_invalid': [],
            'total_records_in_shards': 0,
            'errors': []
        }
        
        try:
            manifest = self.load_manifest(bucket, manifest_key)
            results['manifest_valid'] = True
        except Exception as e:
            results['valid'] = False
            results['errors'].append(f"Manifest validation failed: {str(e)}")
            return results
        
        base_path = manifest_key.rsplit('/manifest.json', 1)[0]
        
        for relative_key, shard_meta in manifest.shards.items():
            shard_key = f"{base_path}/{relative_key}"
            results['shards_checked'] += 1
            
            try:
                response = self.s3_client.get_object(Bucket=bucket, Key=shard_key)
                shard_bytes = response['Body'].read()
                
                actual_checksum = compute_checksum(shard_bytes)
                expected_checksum = shard_meta['checksum']
                
                if actual_checksum != expected_checksum:
                    results['valid'] = False
                    results['shards_invalid'].append({
                        'key': relative_key,
                        'error': 'Checksum mismatch'
                    })
                    continue
                
                shard_data = json.loads(shard_bytes.decode('utf-8'))
                actual_count = len(shard_data.get('records', []))
                expected_count = shard_meta['record_count']
                
                if actual_count != expected_count:
                    results['valid'] = False
                    results['shards_invalid'].append({
                        'key': relative_key,
                        'error': f'Record count mismatch'
                    })
                    continue
                
                results['shards_valid'] += 1
                results['total_records_in_shards'] += actual_count
                
            except Exception as e:
                results['valid'] = False
                results['shards_invalid'].append({
                    'key': relative_key,
                    'error': str(e)
                })
        
        expected_total = manifest.summary.get('total_records', 0)
        if results['total_records_in_shards'] != expected_total:
            results['valid'] = False
            results['errors'].append(
                f"Total record count mismatch: expected {expected_total}, got {results['total_records_in_shards']}"
            )
        
        logger.info(f"Validation: {'PASSED' if results['valid'] else 'FAILED'}")
        return results
    
    def _build_strategy_mapping(self, source_strategies: list, target_strategies: list) -> dict:
        """Build mapping from source strategy IDs to target strategy IDs."""
        mapping = {}
        
        target_by_type = {}
        target_by_name = {}
        for ts in target_strategies:
            ts_type = ts.get('type')
            ts_name = ts.get('name')
            ts_id = ts.get('strategyId')
            
            if ts_type not in target_by_type:
                target_by_type[ts_type] = []
            target_by_type[ts_type].append(ts)
            target_by_name[ts_name] = ts_id
        
        for ss in source_strategies:
            ss_id = ss.get('strategy_id')
            ss_type = ss.get('type')
            ss_name = ss.get('name')
            
            if ss_name in target_by_name:
                mapping[ss_id] = target_by_name[ss_name]
            elif ss_type in target_by_type and target_by_type[ss_type]:
                mapping[ss_id] = target_by_type[ss_type][0].get('strategyId')
        
        return mapping
    
    def _convert_timestamp_to_epoch(self, timestamp) -> float:
        """Convert various timestamp formats to epoch seconds."""
        if timestamp is None:
            return datetime.now(timezone.utc).timestamp()
        
        if isinstance(timestamp, (int, float)):
            return float(timestamp)
        
        if isinstance(timestamp, str):
            try:
                # Parse ISO format timestamp
                if '+' in timestamp or 'Z' in timestamp:
                    timestamp = timestamp.replace('Z', '+00:00')
                    dt = datetime.fromisoformat(timestamp.replace(' ', 'T'))
                else:
                    dt = datetime.fromisoformat(timestamp)
                return dt.timestamp()
            except (ValueError, TypeError):
                return datetime.now(timezone.utc).timestamp()
        
        if hasattr(timestamp, 'timestamp'):
            return timestamp.timestamp()
        
        return datetime.now(timezone.utc).timestamp()
    
    def _filter_user_metadata(self, metadata: dict) -> dict:
        """Filter out system metadata, keeping only user-defined metadata."""
        if not metadata:
            return {}
        
        return {
            key: value
            for key, value in metadata.items()
            if not key.startswith('x-amz-agentcore-memory-')
        }
    
    def _call_batch_create_api(self, memory_id: str, records: list) -> dict:
        """
        Make a direct HTTP API call to BatchCreateMemoryRecords with SigV4 signing.
        
        This is used when we need to create records with custom metadata.
        Older boto3 versions (such as the one bundled with a Lambda runtime) may not accept
        the metadata parameter in batch_create_memory_records, so this sends the request directly.
        
        IMPORTANT: Do NOT include memoryStrategyId when you want custom metadata preserved.
        Per AWS docs: "Without memoryStrategyId, the service stores all metadata keys as-is."
        
        Args:
            memory_id: Target memory ID
            records: List of record create inputs (without memoryStrategyId for metadata preservation)
            
        Returns:
            API response with successfulRecords and failedRecords
        """
        session = boto3.Session()
        credentials = session.get_credentials()
        frozen_credentials = credentials.get_frozen_credentials()
        
        endpoint = f"https://bedrock-agentcore.{self.region}.amazonaws.com"
        url = f"{endpoint}/memories/{memory_id}/memoryRecords/batchCreate"
        
        payload = json.dumps({
            "records": records,
            "clientToken": str(uuid.uuid4())
        })
        payload_bytes = payload.encode('utf-8')
        
        aws_request = AWSRequest(
            method='POST',
            url=url,
            data=payload_bytes,
            headers={
                'Content-Type': 'application/json',
                'Host': f"bedrock-agentcore.{self.region}.amazonaws.com"
            }
        )
        
        SigV4Auth(frozen_credentials, 'bedrock-agentcore', self.region).add_auth(aws_request)
        
        try:
            response = http.request(
                'POST',
                url,
                body=payload_bytes,
                headers=dict(aws_request.headers),
                timeout=60
            )
            
            if response.status >= 400:
                error_body = response.data.decode('utf-8')
                logger.error(f"HTTP Error {response.status}: {error_body}")
                raise Exception(f"BatchCreateMemoryRecords API error ({response.status}): {error_body}")
            
            return json.loads(response.data.decode('utf-8'))
            
        except urllib3.exceptions.HTTPError as e:
            logger.error(f"HTTP Error: {str(e)}")
            raise Exception(f"BatchCreateMemoryRecords API error: {str(e)}")
            
        except Exception as e:
            if 'BatchCreateMemoryRecords API error' in str(e):
                raise
            logger.error(f"Request Error: {str(e)}")
            raise Exception(f"Failed to connect to AgentCore API: {str(e)}")
    
    def _restore_records_batch(
        self, 
        memory_id: str, 
        strategy_id: str, 
        records: list, 
        restore_metadata: bool = True
    ) -> dict:
        """
        Restore records using the appropriate method based on metadata presence.
        
        Strategy:
        - Records WITHOUT user metadata: Use boto3 SDK with memoryStrategyId (standard approach)
        - Records WITH user metadata: Use direct API call WITHOUT memoryStrategyId (preserves metadata)
        
        Note: Records created without memoryStrategyId won't be associated with a strategy's
        namespace template processing, but they ARE still queryable by their explicit namespaces.
        
        Args:
            memory_id: Target memory ID
            strategy_id: Target strategy ID (used only for records without custom metadata)
            records: List of records from snapshot
            restore_metadata: Whether to restore custom metadata (if False, all use SDK with strategyId)
        
        Returns:
            Dict with successful/failed records and metadata stats
        """
        results = {
            'successful': [],
            'failed': [],
            'records_with_metadata': 0
        }
        
        # Separate records by whether they have user metadata
        records_with_metadata = []
        records_without_metadata = []
        
        for record in records:
            user_metadata = self._filter_user_metadata(record.get('metadata', {}))
            if restore_metadata and user_metadata:
                records_with_metadata.append((record, user_metadata))
            else:
                records_without_metadata.append(record)
        
        logger.info(f"Batch: {len(records_without_metadata)} without metadata, {len(records_with_metadata)} with metadata")
        
        # Process records WITHOUT user metadata using boto3 SDK (with memoryStrategyId)
        for i in range(0, len(records_without_metadata), BATCH_CREATE_SIZE):
            batch = records_without_metadata[i:i + BATCH_CREATE_SIZE]
            batch_inputs = []
            
            for record in batch:
                request_id = f"restore-{record.get('memory_record_id', uuid.uuid4())}"
                record_input = {
                    'content': record.get('content', {}),
                    'namespaces': record.get('namespaces', []),
                    'memoryStrategyId': strategy_id,
                    'requestIdentifier': request_id,
                    'timestamp': datetime.now(timezone.utc)
                }
                batch_inputs.append(record_input)
            
            try:
                response = self.data_client.batch_create_memory_records(
                    memoryId=memory_id,
                    records=batch_inputs,
                    clientToken=str(uuid.uuid4())
                )
                
                results['successful'].extend(response.get('successfulRecords', []))
                results['failed'].extend(response.get('failedRecords', []))
                
            except Exception as e:
                logger.error(f"Batch create (no metadata) failed: {str(e)}")
                for record_input in batch_inputs:
                    results['failed'].append({
                        'requestIdentifier': record_input['requestIdentifier'],
                        'errorMessage': str(e)
                    })
        
        # Process records WITH user metadata using direct API (without memoryStrategyId)
        # This preserves custom metadata but doesn't associate with strategy
        for i in range(0, len(records_with_metadata), BATCH_CREATE_SIZE):
            batch = records_with_metadata[i:i + BATCH_CREATE_SIZE]
            batch_inputs = []
            
            for record, user_metadata in batch:
                request_id = f"restore-meta-{record.get('memory_record_id', uuid.uuid4())}"
                
                # Convert timestamp to epoch seconds
                timestamp = self._convert_timestamp_to_epoch(record.get('created_at'))
                
                # NOTE: We intentionally do NOT include memoryStrategyId here
                # This allows custom metadata to be preserved as-is
                record_input = {
                    'requestIdentifier': request_id,
                    'content': record.get('content', {}),
                    'namespaces': record.get('namespaces', []),
                    'timestamp': timestamp,
                    'metadata': user_metadata
                }
                batch_inputs.append(record_input)
            
            try:
                response = self._call_batch_create_api(memory_id, batch_inputs)
                
                successful = response.get('successfulRecords', [])
                failed = response.get('failedRecords', [])
                
                results['successful'].extend(successful)
                results['failed'].extend(failed)
                results['records_with_metadata'] += len(successful)
                
            except Exception as e:
                logger.error(f"Batch create (with metadata) failed: {str(e)}")
                for record_input in batch_inputs:
                    results['failed'].append({
                        'requestIdentifier': record_input['requestIdentifier'],
                        'errorMessage': str(e)
                    })
        
        return results
    
    def _count_records(self, memory_id: str, strategy_id: Optional[str] = None) -> int:
        """Count total records in memory."""
        count = 0
        next_token = None
        
        while True:
            params = {
                'memoryId': memory_id,
                'maxResults': 100,
                'namespace': '/'
            }
            if strategy_id:
                params['memoryStrategyId'] = strategy_id
            if next_token:
                params['nextToken'] = next_token
            
            response = self.data_client.list_memory_records(**params)
            count += len(response.get('memoryRecordSummaries', []))
            
            next_token = response.get('nextToken')
            if not next_token:
                break
        
        return count
    
    def restore_from_snapshot(
        self,
        bucket: str,
        manifest_key: str,
        target_memory_id: str,
        strategy_mapping: Optional[dict] = None,
        restore_metadata: bool = True
    ) -> dict:
        """
        Restore snapshot to a target memory.
        
        Args:
            bucket: S3 bucket containing the snapshot
            manifest_key: S3 key of the manifest file
            target_memory_id: ID of the target memory
            strategy_mapping: Optional custom strategy mapping
            restore_metadata: Whether to restore record custom metadata (default True)
        """
        logger.info(f"Restoring snapshot to memory: {target_memory_id}")
        logger.info(f"Metadata restore: {'enabled' if restore_metadata else 'disabled'}")
        
        manifest = self.load_manifest(bucket, manifest_key)
        
        target_config = self.get_memory_config(target_memory_id)
        target_strategies = target_config.get('strategies', [])
        
        if strategy_mapping is None:
            strategy_mapping = self._build_strategy_mapping(
                manifest.strategies,
                target_strategies
            )
        
        logger.info(f"Strategy mapping: {json.dumps(strategy_mapping)}")
        
        base_path = manifest_key.rsplit('/manifest.json', 1)[0]
        
        results = {
            'snapshot_id': manifest.snapshot_id,
            'target_memory_id': target_memory_id,
            'successful_records': 0,
            'failed_records': 0,
            'records_with_metadata': 0,
            'shards_processed': 0,
            'by_strategy': {},
            'by_namespace': {},
            'errors': []
        }
        
        # Group shards by strategy
        shards_by_strategy = {}
        for relative_key, shard_meta in manifest.shards.items():
            strategy_id = shard_meta['strategy_id']
            if strategy_id not in shards_by_strategy:
                shards_by_strategy[strategy_id] = []
            shards_by_strategy[strategy_id].append((relative_key, shard_meta))
        
        for source_strategy_id, shards in shards_by_strategy.items():
            target_strategy_id = strategy_mapping.get(source_strategy_id)
            
            if not target_strategy_id:
                logger.warning(f"No mapping for strategy {source_strategy_id}, skipping")
                continue
            
            strategy_name = next(
                (s['name'] for s in manifest.strategies if s['strategy_id'] == source_strategy_id),
                source_strategy_id
            )
            
            logger.info(f"Restoring strategy: {strategy_name}")
            
            strategy_results = {'successful': 0, 'failed': 0, 'with_metadata': 0}
            
            for relative_key, shard_meta in shards:
                shard_key = f"{base_path}/{relative_key}"
                namespace = shard_meta['namespace']
                
                try:
                    response = self.s3_client.get_object(Bucket=bucket, Key=shard_key)
                    shard_data = json.loads(response['Body'].read().decode('utf-8'))
                    records = shard_data.get('records', [])
                    
                    batch_results = self._restore_records_batch(
                        target_memory_id,
                        target_strategy_id,
                        records,
                        restore_metadata=restore_metadata
                    )
                    
                    successful = len(batch_results['successful'])
                    failed = len(batch_results['failed'])
                    
                    strategy_results['successful'] += successful
                    strategy_results['failed'] += failed
                    strategy_results['with_metadata'] += batch_results.get('records_with_metadata', 0)
                    
                    results['successful_records'] += successful
                    results['failed_records'] += failed
                    results['records_with_metadata'] += batch_results.get('records_with_metadata', 0)
                    results['shards_processed'] += 1
                    
                    if namespace not in results['by_namespace']:
                        results['by_namespace'][namespace] = {'successful': 0, 'failed': 0}
                    results['by_namespace'][namespace]['successful'] += successful
                    results['by_namespace'][namespace]['failed'] += failed
                    
                    if failed > 0:
                        results['errors'].extend([
                            f"{namespace}: {err.get('errorMessage', 'unknown')}"
                            for err in batch_results['failed'][:3]
                        ])
                    
                except Exception as e:
                    logger.error(f"Failed to process shard {relative_key}: {str(e)}")
                    results['errors'].append(f"Shard {relative_key}: {str(e)}")
                    results['failed_records'] += shard_meta['record_count']
            
            results['by_strategy'][strategy_name] = strategy_results
        
        logger.info(f"Restore complete: {results['successful_records']} successful, {results['failed_records']} failed")
        logger.info(f"Records with metadata preserved: {results['records_with_metadata']}")
        return results
    
    def verify_restore(self, manifest: SnapshotManifest, target_memory_id: str) -> dict:
        """Verify restore by comparing record counts."""
        logger.info("Verifying restore...")
        
        results = {
            'valid': True,
            'expected_total': manifest.summary['total_records'],
            'actual_total': 0,
            'by_strategy': {},
            'mismatches': []
        }
        
        target_config = self.get_memory_config(target_memory_id)
        target_strategies = target_config.get('strategies', [])
        
        for strategy in target_strategies:
            strategy_id = strategy.get('strategyId')
            strategy_name = strategy.get('name')
            
            count = self._count_records(target_memory_id, strategy_id)
            results['by_strategy'][strategy_name] = count
            results['actual_total'] += count
        
        # Also count records not associated with a strategy (those with metadata)
        total_all = self._count_records(target_memory_id)
        if total_all > results['actual_total']:
            results['by_strategy']['(with custom metadata)'] = total_all - results['actual_total']
            results['actual_total'] = total_all
        
        if results['actual_total'] != results['expected_total']:
            results['valid'] = False
            results['mismatches'].append(
                f"Total count mismatch: expected {results['expected_total']}, got {results['actual_total']}"
            )
        
        logger.info(f"Verification: {'PASSED' if results['valid'] else 'FAILED'}")
        return results


def handler(event, context):
    """Lambda handler for memory restore."""
    logger.info(f"Received event: {json.dumps(event)}")
    
    try:
        # Get required parameters
        manifest_uri = event.get('manifest_uri')
        target_memory_id = event.get('target_memory_id')
        
        if not manifest_uri:
            return {
                'status': 'FAILED',
                'error': 'manifest_uri is required'
            }
        
        if not target_memory_id:
            return {
                'status': 'FAILED',
                'error': 'target_memory_id is required'
            }
        
        # Optional parameters
        strategy_mapping = event.get('strategy_mapping')
        skip_validation = event.get('skip_validation', False)
        verify_after = event.get('verify_after', True)
        restore_metadata = event.get('restore_metadata', True)
        
        # Parse manifest URI
        bucket, manifest_key = parse_s3_uri(manifest_uri)
        
        # Only restore from the stack's backup bucket into allowed memories
        # (mirrors the IAM scoping on the restore role)
        try:
            check_snapshot_location(bucket, manifest_key, os.environ.get('BACKUP_BUCKET'))
            check_memory_allowed(target_memory_id, get_allowed_prefixes())
        except AccessDeniedError as e:
            logger.warning(f"Restore request denied: {str(e)}")
            return {
                'status': 'FAILED',
                'error': f'Access denied: {str(e)}'
            }
        
        # Get region from environment
        region = os.environ.get('REGION', 'us-east-1')
        
        # Create restore handler
        restore_handler = MemoryRestoreHandler(region=region)
        
        response = {
            'status': 'SUCCESS',
            'manifest_uri': manifest_uri,
            'target_memory_id': target_memory_id
        }
        
        # Pre-restore validation
        if not skip_validation:
            logger.info("Running pre-restore validation...")
            validation = restore_handler.validate_snapshot(bucket, manifest_key)
            response['validation'] = validation
            
            if not validation['valid']:
                response['status'] = 'FAILED'
                response['error'] = 'Snapshot validation failed'
                return response
        
        # Perform restore
        results = restore_handler.restore_from_snapshot(
            bucket=bucket,
            manifest_key=manifest_key,
            target_memory_id=target_memory_id,
            strategy_mapping=strategy_mapping,
            restore_metadata=restore_metadata
        )
        
        response['snapshot_id'] = results['snapshot_id']
        response['records_restored'] = results['successful_records']
        response['records_failed'] = results['failed_records']
        response['records_with_metadata'] = results['records_with_metadata']
        response['shards_processed'] = results['shards_processed']
        response['by_strategy'] = results['by_strategy']
        response['by_namespace'] = results['by_namespace']
        
        if results['failed_records'] > 0:
            response['restore_errors'] = results['errors'][:10]
        
        # Post-restore verification
        if verify_after and response['status'] != 'FAILED':
            logger.info("Running post-restore verification...")
            manifest = restore_handler.load_manifest(bucket, manifest_key)
            verification = restore_handler.verify_restore(manifest, target_memory_id)
            response['verification'] = verification
            
            if not verification['valid']:
                response['status'] = 'PARTIAL'
                response['warning'] = 'Verification found mismatches'
        
        # Determine final status
        if results['failed_records'] > 0 and results['successful_records'] == 0:
            response['status'] = 'FAILED'
            response['error'] = 'All records failed to restore'
        elif results['failed_records'] > 0:
            response['status'] = 'PARTIAL'
        
        return response
        
    except Exception as e:
        logger.error(f"Restore failed: {str(e)}", exc_info=True)
        return {
            'status': 'FAILED',
            'error': str(e)
        }

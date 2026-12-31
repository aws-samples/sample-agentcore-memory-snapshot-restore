#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Lambda Handler for AgentCore Memory Backup

Creates a sharded snapshot of an AgentCore Memory and stores it in S3.
Includes checksum validation for data integrity.

Environment Variables:
    BACKUP_BUCKET: S3 bucket for storing snapshots
    BACKUP_PREFIX: S3 key prefix (default: memory-snapshots)
    REGION: AWS region for AgentCore operations
    ALLOWED_MEMORY_PREFIXES: Comma-separated memory name prefixes that may be
        backed up (see access_control.py). Other memory IDs are rejected.

Event Input:
{
    "memory_id": "agentcore_memory-abc123",  # Required
    "validate": true,                         # Optional, default true
    "prefix": "custom-prefix"                 # Optional, overrides BACKUP_PREFIX
}

Response:
{
    "status": "SUCCESS" | "FAILED",
    "snapshot_id": "uuid",
    "manifest_uri": "s3://bucket/path/manifest.json",
    "summary": {
        "total_records": N,
        "total_shards": N,
        "strategies_count": N,
        "namespaces_count": N
    },
    "validation": {...},  # If validate=true
    "error": "..."        # If status=FAILED
}
"""

import hashlib
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Optional, Iterator
from dataclasses import dataclass, field, asdict

import boto3
from botocore.config import Config

from access_control import AccessDeniedError, check_memory_allowed, get_allowed_prefixes

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Configuration
RECORDS_PER_SHARD = 1000
SNAPSHOT_VERSION = "2.0"


def compute_checksum(data: bytes) -> str:
    """Compute SHA256 checksum of data."""
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def verify_checksum(data: bytes, expected_checksum: str) -> bool:
    """Verify data matches expected checksum."""
    return compute_checksum(data) == expected_checksum


def sanitize_namespace_for_path(namespace: str) -> str:
    """Convert namespace to valid S3 path component."""
    path = namespace.strip('/')
    path = path.replace('{', '__').replace('}', '__')
    return path


@dataclass
class ShardInfo:
    """Metadata for a single shard file."""
    key: str
    record_count: int
    checksum: str
    size_bytes: int
    strategy_id: str
    namespace: str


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


class MemoryBackupHandler:
    """Handles memory backup operations."""
    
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
    
    def _list_records_paginated(
        self,
        memory_id: str,
        strategy_id: Optional[str] = None
    ) -> Iterator[dict]:
        """Generator that yields records with pagination."""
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
            
            for record in response.get('memoryRecordSummaries', []):
                yield record
            
            next_token = response.get('nextToken')
            if not next_token:
                break
    
    def _upload_shard(
        self,
        bucket: str,
        key: str,
        records: list,
        strategy_id: str,
        namespace: str
    ) -> ShardInfo:
        """Upload a single shard to S3 with checksum."""
        shard_data = {
            'strategy_id': strategy_id,
            'namespace': namespace,
            'record_count': len(records),
            'records': records
        }
        
        json_bytes = json.dumps(shard_data, default=str).encode('utf-8')
        checksum = compute_checksum(json_bytes)
        
        self.s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=json_bytes,
            ContentType='application/json',
            Metadata={
                'record-count': str(len(records)),
                'checksum': checksum
            }
        )
        
        return ShardInfo(
            key=key,
            record_count=len(records),
            checksum=checksum,
            size_bytes=len(json_bytes),
            strategy_id=strategy_id,
            namespace=namespace
        )
    
    def create_snapshot(
        self,
        memory_id: str,
        bucket: str,
        prefix: str = "memory-snapshots"
    ) -> SnapshotManifest:
        """Create a sharded snapshot with checksums."""
        logger.info(f"Creating snapshot for memory: {memory_id}")
        
        memory_config = self.get_memory_config(memory_id)
        if not memory_config:
            raise ValueError(f"Memory not found: {memory_id}")
        
        snapshot_id = str(uuid.uuid4())
        created_at = datetime.now(timezone.utc).isoformat()
        memory_name = memory_config.get('name', 'unknown')
        
        base_path = f"{prefix}/{memory_name}/{snapshot_id}"
        
        manifest = SnapshotManifest(
            snapshot_id=snapshot_id,
            created_at=created_at,
            source_memory={
                'memory_id': memory_id,
                'name': memory_name,
                'description': memory_config.get('description', ''),
                'region': self.region,
                'event_expiry_duration': memory_config.get('eventExpiryDuration', 30)
            }
        )
        
        strategies = memory_config.get('strategies', [])
        manifest.strategies = [
            {
                'strategy_id': s.get('strategyId'),
                'name': s.get('name'),
                'type': s.get('type'),
                'namespace_templates': s.get('namespaceTemplates', [])
            }
            for s in strategies
        ]
        
        total_records = 0
        total_shards = 0
        by_strategy = {}
        by_namespace = {}
        
        for strategy in strategies:
            strategy_id = strategy.get('strategyId')
            strategy_name = strategy.get('name')
            strategy_type = strategy.get('type')
            
            logger.info(f"Processing strategy: {strategy_name}")
            
            strategy_records = 0
            strategy_shards = 0
            
            records_by_namespace = {}
            
            for record in self._list_records_paginated(memory_id, strategy_id=strategy_id):
                record_namespaces = record.get('namespaces', [])
                primary_ns = record_namespaces[0] if record_namespaces else '/_ungrouped/'
                
                if primary_ns not in records_by_namespace:
                    records_by_namespace[primary_ns] = []
                
                records_by_namespace[primary_ns].append({
                    'memory_record_id': record.get('memoryRecordId'),
                    'content': record.get('content', {}),
                    'metadata': record.get('metadata', {}),
                    'namespaces': record_namespaces,
                    'created_at': record.get('createdAt'),
                    'score': record.get('score')
                })
            
            for namespace, records in records_by_namespace.items():
                ns_path = sanitize_namespace_for_path(namespace)
                ns_records = 0
                ns_shards = 0
                
                for shard_idx, i in enumerate(range(0, len(records), RECORDS_PER_SHARD)):
                    shard_records = records[i:i + RECORDS_PER_SHARD]
                    shard_num = str(shard_idx + 1).zfill(4)
                    
                    shard_key = f"{base_path}/records/{strategy_id}/{ns_path}/shard_{shard_num}.json"
                    
                    shard_info = self._upload_shard(
                        bucket=bucket,
                        key=shard_key,
                        records=shard_records,
                        strategy_id=strategy_id,
                        namespace=namespace
                    )
                    
                    relative_key = f"records/{strategy_id}/{ns_path}/shard_{shard_num}.json"
                    manifest.shards[relative_key] = {
                        'record_count': shard_info.record_count,
                        'checksum': shard_info.checksum,
                        'size_bytes': shard_info.size_bytes,
                        'strategy_id': strategy_id,
                        'namespace': namespace
                    }
                    
                    ns_records += shard_info.record_count
                    ns_shards += 1
                    total_shards += 1
                
                if namespace not in by_namespace:
                    by_namespace[namespace] = {'records': 0, 'shards': 0}
                by_namespace[namespace]['records'] += ns_records
                by_namespace[namespace]['shards'] += ns_shards
                
                strategy_records += ns_records
                strategy_shards += ns_shards
            
            by_strategy[strategy_name] = {
                'strategy_id': strategy_id,
                'type': strategy_type,
                'records': strategy_records,
                'shards': strategy_shards
            }
            
            total_records += strategy_records
            logger.info(f"  Strategy {strategy_name}: {strategy_records} records in {strategy_shards} shards")
        
        manifest.summary = {
            'total_records': total_records,
            'total_shards': total_shards,
            'strategies_count': len(strategies),
            'namespaces_count': len(by_namespace),
            'by_strategy': by_strategy,
            'by_namespace': by_namespace
        }
        
        # Compute manifest checksum
        manifest_dict = manifest.to_dict()
        manifest_dict['manifest_checksum'] = ''
        manifest_json = json.dumps(manifest_dict, sort_keys=True, default=str)
        manifest.manifest_checksum = compute_checksum(manifest_json.encode('utf-8'))
        
        # Upload manifest
        manifest_key = f"{base_path}/manifest.json"
        manifest_json = json.dumps(manifest.to_dict(), indent=2, default=str)
        
        self.s3_client.put_object(
            Bucket=bucket,
            Key=manifest_key,
            Body=manifest_json.encode('utf-8'),
            ContentType='application/json'
        )
        
        logger.info(f"Snapshot created: {snapshot_id}")
        logger.info(f"  Total records: {total_records}, Shards: {total_shards}")
        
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
        
        # Load and validate manifest
        try:
            response = self.s3_client.get_object(Bucket=bucket, Key=manifest_key)
            manifest_bytes = response['Body'].read()
            manifest_dict = json.loads(manifest_bytes.decode('utf-8'))
            
            # Verify manifest checksum
            stored_checksum = manifest_dict.get('manifest_checksum', '')
            manifest_dict['manifest_checksum'] = ''
            expected_json = json.dumps(manifest_dict, sort_keys=True, default=str)
            expected_checksum = compute_checksum(expected_json.encode('utf-8'))
            
            if stored_checksum != expected_checksum:
                results['valid'] = False
                results['errors'].append("Manifest checksum mismatch")
                return results
            
            results['manifest_valid'] = True
            manifest_dict['manifest_checksum'] = stored_checksum
            
        except Exception as e:
            results['valid'] = False
            results['errors'].append(f"Failed to load manifest: {str(e)}")
            return results
        
        base_path = manifest_key.rsplit('/manifest.json', 1)[0]
        shards = manifest_dict.get('shards', {})
        
        for relative_key, shard_meta in shards.items():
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
                        'error': f'Record count mismatch: expected {expected_count}, got {actual_count}'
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
        
        expected_total = manifest_dict.get('summary', {}).get('total_records', 0)
        if results['total_records_in_shards'] != expected_total:
            results['valid'] = False
            results['errors'].append(
                f"Total record count mismatch: expected {expected_total}, got {results['total_records_in_shards']}"
            )
        
        logger.info(f"Validation complete: {'PASSED' if results['valid'] else 'FAILED'}")
        return results


def handler(event, context):
    """Lambda handler for memory backup."""
    logger.info(f"Received event: {json.dumps(event)}")
    
    try:
        # Get parameters
        memory_id = event.get('memory_id')
        if not memory_id:
            return {
                'status': 'FAILED',
                'error': 'memory_id is required'
            }
        
        # Only back up memories the deployer allowed (mirrors the IAM scoping)
        try:
            check_memory_allowed(memory_id, get_allowed_prefixes())
        except AccessDeniedError as e:
            logger.warning(f"Backup request denied: {str(e)}")
            return {
                'status': 'FAILED',
                'error': f'Access denied: {str(e)}'
            }
        
        validate = event.get('validate', True)
        
        # Get configuration from environment
        bucket = os.environ.get('BACKUP_BUCKET')
        if not bucket:
            return {
                'status': 'FAILED',
                'error': 'BACKUP_BUCKET environment variable not set'
            }
        
        prefix = event.get('prefix') or os.environ.get('BACKUP_PREFIX', 'memory-snapshots')
        region = os.environ.get('REGION', 'us-east-1')
        
        # Create backup handler
        backup_handler = MemoryBackupHandler(region=region)
        
        # Create snapshot
        manifest = backup_handler.create_snapshot(
            memory_id=memory_id,
            bucket=bucket,
            prefix=prefix
        )
        
        manifest_uri = f"s3://{bucket}/{prefix}/{manifest.source_memory['name']}/{manifest.snapshot_id}/manifest.json"
        
        response = {
            'status': 'SUCCESS',
            'snapshot_id': manifest.snapshot_id,
            'manifest_uri': manifest_uri,
            'created_at': manifest.created_at,
            'summary': manifest.summary
        }
        
        # Validate if requested
        if validate:
            manifest_key = f"{prefix}/{manifest.source_memory['name']}/{manifest.snapshot_id}/manifest.json"
            validation = backup_handler.validate_snapshot(bucket, manifest_key)
            response['validation'] = validation
            
            if not validation['valid']:
                response['status'] = 'FAILED'
                response['error'] = 'Snapshot validation failed'
        
        logger.info(f"Backup completed: {response['status']}")
        return response
        
    except Exception as e:
        logger.exception(f"Backup failed: {str(e)}")
        return {
            'status': 'FAILED',
            'error': str(e)
        }

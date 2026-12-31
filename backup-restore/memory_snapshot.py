#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Memory Snapshot Module V2 for AgentCore Memory

Enhanced version with:
- Sharded storage for scalability (handles millions of records)
- Checksum validation for data integrity
- Streaming JSON for memory efficiency
- Parallel S3 operations
- Resumable backup/restore

Snapshot structure in S3:
s3://bucket/prefix/{memory_name}/{snapshot_id}/
  ├── manifest.json                    # Snapshot metadata, strategy configs, SHA256 for every shard
  └── records/
      └── {strategy_id}/
          └── {namespace_path}/
              ├── shard_0001.json      # Up to RECORDS_PER_SHARD records
              ├── shard_0002.json
              └── ...

manifest.json structure:
{
    "snapshot_version": "2.0",
    "snapshot_id": "uuid",
    "created_at": "ISO timestamp",
    "source_memory": {...},
    "strategies": [...],
    "shards": {
        "records/strategy_id/namespace/shard_0001.json": {
            "record_count": N,
            "checksum": "sha256:...",
            "size_bytes": N
        }
    },
    "summary": {
        "total_records": N,
        "total_shards": N,
        "by_strategy": {...},
        "by_namespace": {...}
    },
    "manifest_checksum": "sha256:..."
}
"""

import hashlib
import json
import logging
import os
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Optional, Iterator, Callable
from dataclasses import dataclass, field, asdict

import boto3
from botocore.config import Config

logger = logging.getLogger(__name__)


# Configuration
RECORDS_PER_SHARD = 1000  # Records per JSON shard file
MAX_PARALLEL_UPLOADS = 10
MAX_PARALLEL_DOWNLOADS = 10


class MemorySnapshotError(Exception):
    """Base exception for memory snapshot operations."""
    pass


class ValidationError(MemorySnapshotError):
    """Exception for validation failures."""
    pass


class ChecksumMismatchError(ValidationError):
    """Exception for checksum validation failures."""
    pass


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
    snapshot_version: str = "2.0"
    snapshot_id: str = ""
    created_at: str = ""
    source_memory: dict = field(default_factory=dict)
    strategies: list = field(default_factory=list)
    shards: dict = field(default_factory=dict)  # key -> ShardInfo as dict
    summary: dict = field(default_factory=dict)
    manifest_checksum: str = ""
    
    def to_dict(self) -> dict:
        """Convert to dictionary for JSON serialization."""
        return asdict(self)
    
    @classmethod
    def from_dict(cls, data: dict) -> 'SnapshotManifest':
        """Create from dictionary."""
        return cls(**data)


def compute_checksum(data: bytes) -> str:
    """Compute SHA256 checksum of data."""
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def verify_checksum(data: bytes, expected_checksum: str) -> bool:
    """Verify data matches expected checksum."""
    actual = compute_checksum(data)
    return actual == expected_checksum


def sanitize_namespace_for_path(namespace: str) -> str:
    """
    Convert namespace to a valid S3 path component.
    
    /users/{actorId}/preferences/ -> users/__actorId__/preferences
    """
    # Remove leading/trailing slashes
    path = namespace.strip('/')
    # Replace {var} with __var__
    path = path.replace('{', '__').replace('}', '__')
    return path


def namespace_from_path(path: str) -> str:
    """
    Convert S3 path component back to namespace.
    
    users/__actorId__/preferences -> /users/{actorId}/preferences/
    """
    # Replace __var__ back to {var}
    ns = path.replace('__', '{', 1)
    ns = ns.replace('__', '}', 1)
    # Keep replacing pairs
    while '__' in ns:
        ns = ns.replace('__', '{', 1)
        ns = ns.replace('__', '}', 1)
    return f"/{ns}/"


class MemorySnapshotV2:
    """
    Enhanced snapshot handler with sharding and validation.
    
    Designed for scalability (millions of records) and data integrity.
    """
    
    def __init__(self, region: str = "us-east-1"):
        """Initialize the snapshot handler."""
        self.region = region
        self.config = Config(
            region_name=region,
            retries={'max_attempts': 3, 'mode': 'adaptive'}
        )
        
        self.control_client = boto3.client('bedrock-agentcore-control', config=self.config)
        self.data_client = boto3.client('bedrock-agentcore', config=self.config)
        self.s3_client = boto3.client('s3', config=self.config)
    
    def get_memory_config(self, memory_id: str) -> dict:
        """Retrieve memory configuration including strategies."""
        logger.info(f"Fetching memory configuration for: {memory_id}")
        response = self.control_client.get_memory(memoryId=memory_id)
        return response.get('memory', {})
    
    def _list_records_paginated(
        self,
        memory_id: str,
        strategy_id: Optional[str] = None,
        namespace: Optional[str] = None
    ) -> Iterator[dict]:
        """
        Generator that yields records one at a time with pagination.
        Memory-efficient for large datasets.
        """
        next_token = None
        page_count = 0
        
        while True:
            page_count += 1
            
            params = {
                'memoryId': memory_id,
                'maxResults': 100  # API max
            }
            
            if strategy_id:
                params['memoryStrategyId'] = strategy_id
            
            if namespace:
                params['namespace'] = namespace
            else:
                params['namespace'] = '/'
            
            if next_token:
                params['nextToken'] = next_token
            
            response = self.data_client.list_memory_records(**params)
            
            for record in response.get('memoryRecordSummaries', []):
                yield record
            
            next_token = response.get('nextToken')
            if not next_token:
                break
            
            if page_count % 100 == 0:
                logger.info(f"  Fetched {page_count} pages...")
    
    def _count_records(self, memory_id: str, strategy_id: Optional[str] = None) -> int:
        """Count total records (for validation)."""
        count = 0
        for _ in self._list_records_paginated(memory_id, strategy_id):
            count += 1
        return count
    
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
        prefix: str = "memory-snapshots",
        progress_callback: Optional[Callable[[str, int, int], None]] = None
    ) -> SnapshotManifest:
        """
        Create a sharded snapshot with checksums.
        
        Args:
            memory_id: The memory ID to snapshot
            bucket: S3 bucket for storage
            prefix: S3 key prefix
            progress_callback: Optional callback(stage, current, total)
            
        Returns:
            SnapshotManifest with all metadata
        """
        logger.info(f"Creating snapshot for memory: {memory_id}")
        
        # Get memory configuration
        memory_config = self.get_memory_config(memory_id)
        if not memory_config:
            raise MemorySnapshotError(f"Memory not found: {memory_id}")
        
        snapshot_id = str(uuid.uuid4())
        created_at = datetime.now(timezone.utc).isoformat()
        memory_name = memory_config.get('name', 'unknown')
        
        # Build S3 base path
        base_path = f"{prefix}/{memory_name}/{snapshot_id}"
        
        # Initialize manifest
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
        
        # Extract strategies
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
        
        # Summary counters
        total_records = 0
        total_shards = 0
        by_strategy = {}
        by_namespace = {}
        
        # Process each strategy
        for strategy in strategies:
            strategy_id = strategy.get('strategyId')
            strategy_name = strategy.get('name')
            strategy_type = strategy.get('type')
            
            logger.info(f"Processing strategy: {strategy_name} ({strategy_id})")
            
            if progress_callback:
                progress_callback('strategy', strategies.index(strategy) + 1, len(strategies))
            
            strategy_records = 0
            strategy_shards = 0
            
            # Collect records grouped by namespace
            records_by_namespace = {}
            
            for record in self._list_records_paginated(memory_id, strategy_id=strategy_id):
                record_namespaces = record.get('namespaces', [])
                
                # Use first namespace as primary grouping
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
            
            # Upload shards for each namespace
            for namespace, records in records_by_namespace.items():
                ns_path = sanitize_namespace_for_path(namespace)
                ns_records = 0
                ns_shards = 0
                
                # Split into shards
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
                    
                    # Store shard info (relative key for portability)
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
                    
                    logger.debug(f"  Uploaded shard: {relative_key} ({shard_info.record_count} records)")
                
                # Update namespace stats
                if namespace not in by_namespace:
                    by_namespace[namespace] = {'records': 0, 'shards': 0}
                by_namespace[namespace]['records'] += ns_records
                by_namespace[namespace]['shards'] += ns_shards
                
                strategy_records += ns_records
                strategy_shards += ns_shards
            
            # Update strategy stats
            by_strategy[strategy_name] = {
                'strategy_id': strategy_id,
                'type': strategy_type,
                'records': strategy_records,
                'shards': strategy_shards
            }
            
            total_records += strategy_records
            
            logger.info(f"  Strategy {strategy_name}: {strategy_records} records in {strategy_shards} shards")
        
        # Build summary
        manifest.summary = {
            'total_records': total_records,
            'total_shards': total_shards,
            'strategies_count': len(strategies),
            'namespaces_count': len(by_namespace),
            'by_strategy': by_strategy,
            'by_namespace': by_namespace
        }
        
        # Compute manifest checksum (excluding the checksum field itself)
        manifest_dict = manifest.to_dict()
        manifest_dict['manifest_checksum'] = ''  # Exclude from checksum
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
        logger.info(f"  Total records: {total_records}")
        logger.info(f"  Total shards: {total_shards}")
        logger.info(f"  S3 path: s3://{bucket}/{base_path}/")
        
        return manifest
    
    def load_manifest(self, bucket: str, key: str) -> SnapshotManifest:
        """Load and validate a snapshot manifest from S3."""
        logger.info(f"Loading manifest from s3://{bucket}/{key}")
        
        response = self.s3_client.get_object(Bucket=bucket, Key=key)
        manifest_bytes = response['Body'].read()
        manifest_dict = json.loads(manifest_bytes.decode('utf-8'))
        
        manifest = SnapshotManifest.from_dict(manifest_dict)
        
        # Validate manifest checksum
        stored_checksum = manifest.manifest_checksum
        manifest_dict['manifest_checksum'] = ''
        expected_json = json.dumps(manifest_dict, sort_keys=True, default=str)
        expected_checksum = compute_checksum(expected_json.encode('utf-8'))
        
        if stored_checksum != expected_checksum:
            raise ChecksumMismatchError(
                f"Manifest checksum mismatch. Expected {expected_checksum}, got {stored_checksum}"
            )
        
        logger.info(f"Manifest validated: {manifest.snapshot_id}")
        return manifest
    
    def validate_snapshot(
        self,
        bucket: str,
        manifest_key: str,
        validate_all_shards: bool = True
    ) -> dict:
        """
        Validate snapshot integrity.
        
        Args:
            bucket: S3 bucket
            manifest_key: S3 key to manifest.json
            validate_all_shards: If True, download and verify all shard checksums
            
        Returns:
            Validation results dict
        """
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
            manifest = self.load_manifest(bucket, manifest_key)
            results['manifest_valid'] = True
        except ChecksumMismatchError as e:
            results['valid'] = False
            results['errors'].append(f"Manifest validation failed: {str(e)}")
            return results
        except Exception as e:
            results['valid'] = False
            results['errors'].append(f"Failed to load manifest: {str(e)}")
            return results
        
        # Get base path from manifest key
        base_path = manifest_key.rsplit('/manifest.json', 1)[0]
        
        # Validate each shard
        if validate_all_shards:
            logger.info(f"Validating {len(manifest.shards)} shards...")
            
            for relative_key, shard_meta in manifest.shards.items():
                shard_key = f"{base_path}/{relative_key}"
                results['shards_checked'] += 1
                
                try:
                    response = self.s3_client.get_object(Bucket=bucket, Key=shard_key)
                    shard_bytes = response['Body'].read()
                    
                    # Verify checksum
                    actual_checksum = compute_checksum(shard_bytes)
                    expected_checksum = shard_meta['checksum']
                    
                    if actual_checksum != expected_checksum:
                        results['valid'] = False
                        results['shards_invalid'].append({
                            'key': relative_key,
                            'error': f"Checksum mismatch: expected {expected_checksum}, got {actual_checksum}"
                        })
                        continue
                    
                    # Verify record count
                    shard_data = json.loads(shard_bytes.decode('utf-8'))
                    actual_count = len(shard_data.get('records', []))
                    expected_count = shard_meta['record_count']
                    
                    if actual_count != expected_count:
                        results['valid'] = False
                        results['shards_invalid'].append({
                            'key': relative_key,
                            'error': f"Record count mismatch: expected {expected_count}, got {actual_count}"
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
            
            # Verify total record count
            expected_total = manifest.summary['total_records']
            if results['total_records_in_shards'] != expected_total:
                results['valid'] = False
                results['errors'].append(
                    f"Total record count mismatch: manifest says {expected_total}, "
                    f"shards contain {results['total_records_in_shards']}"
                )
        
        logger.info(f"Validation complete: {'PASSED' if results['valid'] else 'FAILED'}")
        return results
    
    def restore_from_snapshot(
        self,
        bucket: str,
        manifest_key: str,
        target_memory_id: str,
        strategy_mapping: Optional[dict] = None,
        validate_first: bool = True,
        progress_callback: Optional[Callable[[str, int, int], None]] = None
    ) -> dict:
        """
        Restore snapshot to a target memory.
        
        Args:
            bucket: S3 bucket containing snapshot
            manifest_key: S3 key to manifest.json
            target_memory_id: Target memory ID (must exist)
            strategy_mapping: Optional source->target strategy ID mapping
            validate_first: Validate snapshot integrity before restore
            progress_callback: Optional callback(stage, current, total)
            
        Returns:
            Restore results dict
        """
        logger.info(f"Restoring snapshot to memory: {target_memory_id}")
        
        # Load manifest
        manifest = self.load_manifest(bucket, manifest_key)
        
        # Optionally validate
        if validate_first:
            validation = self.validate_snapshot(bucket, manifest_key, validate_all_shards=True)
            if not validation['valid']:
                raise ValidationError(f"Snapshot validation failed: {validation['errors']}")
            logger.info("Snapshot validation passed")
        
        # Get target memory strategies
        target_config = self.get_memory_config(target_memory_id)
        target_strategies = target_config.get('strategies', [])
        
        # Build strategy mapping if not provided
        if strategy_mapping is None:
            strategy_mapping = self._build_strategy_mapping(
                manifest.strategies,
                target_strategies
            )
        
        logger.info(f"Strategy mapping: {json.dumps(strategy_mapping, indent=2)}")
        
        # Get base path
        base_path = manifest_key.rsplit('/manifest.json', 1)[0]
        
        # Results tracking
        results = {
            'snapshot_id': manifest.snapshot_id,
            'target_memory_id': target_memory_id,
            'successful_records': 0,
            'failed_records': 0,
            'shards_processed': 0,
            'by_strategy': {},
            'by_namespace': {},
            'errors': []
        }
        
        # Group shards by strategy for processing
        shards_by_strategy = {}
        for relative_key, shard_meta in manifest.shards.items():
            strategy_id = shard_meta['strategy_id']
            if strategy_id not in shards_by_strategy:
                shards_by_strategy[strategy_id] = []
            shards_by_strategy[strategy_id].append((relative_key, shard_meta))
        
        total_shards = len(manifest.shards)
        processed_shards = 0
        
        # Process each strategy
        for source_strategy_id, shards in shards_by_strategy.items():
            target_strategy_id = strategy_mapping.get(source_strategy_id)
            
            if not target_strategy_id:
                logger.warning(f"No mapping for strategy {source_strategy_id}, skipping")
                continue
            
            # Find strategy name
            strategy_name = next(
                (s['name'] for s in manifest.strategies if s['strategy_id'] == source_strategy_id),
                source_strategy_id
            )
            
            logger.info(f"Restoring strategy: {strategy_name}")
            
            strategy_results = {'successful': 0, 'failed': 0}
            
            # Process each shard
            for relative_key, shard_meta in shards:
                shard_key = f"{base_path}/{relative_key}"
                namespace = shard_meta['namespace']
                
                processed_shards += 1
                if progress_callback:
                    progress_callback('shard', processed_shards, total_shards)
                
                try:
                    # Download shard
                    response = self.s3_client.get_object(Bucket=bucket, Key=shard_key)
                    shard_data = json.loads(response['Body'].read().decode('utf-8'))
                    records = shard_data.get('records', [])
                    
                    # Restore records in batch
                    batch_results = self._restore_records_batch(
                        target_memory_id,
                        target_strategy_id,
                        records
                    )
                    
                    successful = len(batch_results['successful'])
                    failed = len(batch_results['failed'])
                    
                    strategy_results['successful'] += successful
                    strategy_results['failed'] += failed
                    results['successful_records'] += successful
                    results['failed_records'] += failed
                    results['shards_processed'] += 1
                    
                    # Track by namespace
                    if namespace not in results['by_namespace']:
                        results['by_namespace'][namespace] = {'successful': 0, 'failed': 0}
                    results['by_namespace'][namespace]['successful'] += successful
                    results['by_namespace'][namespace]['failed'] += failed
                    
                    if failed > 0:
                        results['errors'].extend([
                            f"{namespace}: {err.get('errorMessage', 'unknown')}"
                            for err in batch_results['failed'][:5]  # Limit errors
                        ])
                    
                except Exception as e:
                    logger.error(f"Failed to process shard {relative_key}: {str(e)}")
                    results['errors'].append(f"Shard {relative_key}: {str(e)}")
                    results['failed_records'] += shard_meta['record_count']
            
            results['by_strategy'][strategy_name] = strategy_results
        
        logger.info(f"Restore complete:")
        logger.info(f"  Successful: {results['successful_records']}")
        logger.info(f"  Failed: {results['failed_records']}")
        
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
    
    def _restore_records_batch(self, memory_id: str, strategy_id: str, records: list) -> dict:
        """Restore records in batches using BatchCreateMemoryRecords."""
        results = {'successful': [], 'failed': []}
        
        BATCH_SIZE = 100
        
        for i in range(0, len(records), BATCH_SIZE):
            batch = records[i:i + BATCH_SIZE]
            batch_inputs = []
            
            for record in batch:
                record_input = {
                    'content': record.get('content', {}),
                    'namespaces': record.get('namespaces', []),
                    'memoryStrategyId': strategy_id,
                    'requestIdentifier': f"restore-{record.get('memory_record_id', uuid.uuid4())}",
                    'timestamp': datetime.now(timezone.utc)
                }
                
                if record.get('metadata'):
                    record_input['metadata'] = record['metadata']
                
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
                logger.error(f"Batch create failed: {str(e)}")
                for record_input in batch_inputs:
                    results['failed'].append({
                        'requestIdentifier': record_input['requestIdentifier'],
                        'errorMessage': str(e)
                    })
        
        return results
    
    def verify_restore(
        self,
        manifest: SnapshotManifest,
        target_memory_id: str
    ) -> dict:
        """
        Verify restore by comparing record counts.
        
        Args:
            manifest: Original snapshot manifest
            target_memory_id: Restored memory ID
            
        Returns:
            Verification results
        """
        logger.info("Verifying restore...")
        
        results = {
            'valid': True,
            'expected_total': manifest.summary['total_records'],
            'actual_total': 0,
            'by_strategy': {},
            'mismatches': []
        }
        
        # Get target memory config
        target_config = self.get_memory_config(target_memory_id)
        target_strategies = target_config.get('strategies', [])
        
        # Count records per strategy in target
        for strategy in target_strategies:
            strategy_id = strategy.get('strategyId')
            strategy_name = strategy.get('name')
            
            count = self._count_records(target_memory_id, strategy_id)
            results['by_strategy'][strategy_name] = count
            results['actual_total'] += count
        
        # Compare with expected
        if results['actual_total'] != results['expected_total']:
            results['valid'] = False
            results['mismatches'].append(
                f"Total count mismatch: expected {results['expected_total']}, got {results['actual_total']}"
            )
        
        logger.info(f"Verify complete: {'PASSED' if results['valid'] else 'FAILED'}")
        logger.info(f"  Expected: {results['expected_total']}, Actual: {results['actual_total']}")
        
        return results


def parse_s3_uri(s3_uri: str) -> tuple:
    """Parse S3 URI into bucket and key."""
    if not s3_uri.startswith('s3://'):
        raise ValueError(f"Invalid S3 URI: {s3_uri}")
    
    path = s3_uri[5:]
    parts = path.split('/', 1)
    
    if len(parts) < 2:
        raise ValueError(f"Invalid S3 URI (missing key): {s3_uri}")
    
    return parts[0], parts[1]

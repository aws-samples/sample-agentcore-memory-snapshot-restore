#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Backup Script V2 for AgentCore Memory

Enhanced version with:
- Sharded storage for scalability (millions of records)
- Checksum validation for data integrity
- Progress tracking
- Post-backup validation

Usage:
    python backup-restore/backup_memory.py \
        --memory-id <MEMORY_ID> \
        --bucket <S3_BUCKET> \
        [--prefix memory-snapshots] \
        [--region us-east-1] \
        [--validate]

Examples:
    # Basic backup with validation
    python backup-restore/backup_memory.py \
        --memory-id agentcore_memory-abc123 \
        --bucket my-backup-bucket \
        --validate

    # Backup with custom prefix
    python backup-restore/backup_memory.py \
        --memory-id agentcore_memory-abc123 \
        --bucket my-backup-bucket \
        --prefix backups/production
"""

import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from memory_snapshot import MemorySnapshotV2, MemorySnapshotError, ValidationError


def setup_logging(verbose: bool = False):
    """Configure logging."""
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format='%(asctime)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )


def print_progress(stage: str, current: int, total: int):
    """Print progress indicator."""
    pct = (current / total * 100) if total > 0 else 0
    print(f"\r  Progress: {stage} {current}/{total} ({pct:.1f}%)", end='', flush=True)
    if current == total:
        print()  # Newline when complete


def print_manifest_summary(manifest):
    """Print formatted summary of the snapshot manifest."""
    print("\n" + "=" * 70)
    print("BACKUP SUMMARY")
    print("=" * 70)
    
    print(f"\nSnapshot ID:      {manifest.snapshot_id}")
    print(f"Created At:       {manifest.created_at}")
    print(f"Version:          {manifest.snapshot_version}")
    print(f"Manifest Checksum: {manifest.manifest_checksum[:50]}...")
    
    source = manifest.source_memory
    print(f"\nSource Memory:")
    print(f"  ID:             {source['memory_id']}")
    print(f"  Name:           {source['name']}")
    print(f"  Region:         {source['region']}")
    
    summary = manifest.summary
    print(f"\nStatistics:")
    print(f"  Total Records:  {summary['total_records']:,}")
    print(f"  Total Shards:   {summary['total_shards']:,}")
    print(f"  Strategies:     {summary['strategies_count']}")
    print(f"  Namespaces:     {summary['namespaces_count']}")
    
    print(f"\nBy Strategy:")
    for name, data in summary['by_strategy'].items():
        print(f"  {name} ({data['type']}):")
        print(f"    Records: {data['records']:,}")
        print(f"    Shards:  {data['shards']}")
    
    print(f"\nBy Namespace:")
    for ns, data in summary['by_namespace'].items():
        print(f"  {ns}")
        print(f"    Records: {data['records']:,}, Shards: {data['shards']}")
    
    print("=" * 70)


def print_validation_results(results: dict):
    """Print validation results."""
    print("\n" + "-" * 40)
    print("VALIDATION RESULTS")
    print("-" * 40)
    
    status = "✓ PASSED" if results['valid'] else "✗ FAILED"
    print(f"\nStatus: {status}")
    print(f"Manifest Valid:     {results['manifest_valid']}")
    print(f"Shards Checked:     {results['shards_checked']}")
    print(f"Shards Valid:       {results['shards_valid']}")
    print(f"Records Validated:  {results['total_records_in_shards']:,}")
    
    if results['shards_invalid']:
        print(f"\nInvalid Shards ({len(results['shards_invalid'])}):")
        for shard in results['shards_invalid'][:10]:
            print(f"  ✗ {shard['key']}: {shard['error']}")
    
    if results['errors']:
        print(f"\nErrors:")
        for error in results['errors']:
            print(f"  - {error}")
    
    print("-" * 40)


def main():
    parser = argparse.ArgumentParser(
        description='Create a sharded backup of AgentCore Memory with validation',
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    parser.add_argument(
        '--memory-id',
        required=True,
        help='The AgentCore Memory ID to backup'
    )
    
    parser.add_argument(
        '--bucket',
        required=True,
        help='S3 bucket name for storing the snapshot'
    )
    
    parser.add_argument(
        '--prefix',
        default='memory-snapshots',
        help='S3 key prefix (default: memory-snapshots)'
    )
    
    parser.add_argument(
        '--region',
        default='us-east-1',
        help='AWS region (default: us-east-1)'
    )
    
    parser.add_argument(
        '--validate',
        action='store_true',
        help='Validate snapshot integrity after backup'
    )
    
    parser.add_argument(
        '--verbose', '-v',
        action='store_true',
        help='Enable verbose logging'
    )
    
    parser.add_argument(
        '--quiet', '-q',
        action='store_true',
        help='Suppress non-essential output'
    )
    
    args = parser.parse_args()
    
    setup_logging(verbose=args.verbose)
    logger = logging.getLogger(__name__)
    
    try:
        snapshot_handler = MemorySnapshotV2(region=args.region)
        
        if not args.quiet:
            print(f"\nCreating sharded backup for memory: {args.memory_id}")
            print(f"Region: {args.region}")
            print(f"Destination: s3://{args.bucket}/{args.prefix}/")
        
        # Create snapshot with progress callback
        progress_cb = print_progress if not args.quiet else None
        
        manifest = snapshot_handler.create_snapshot(
            memory_id=args.memory_id,
            bucket=args.bucket,
            prefix=args.prefix,
            progress_callback=progress_cb
        )
        
        # Print summary
        if not args.quiet:
            print_manifest_summary(manifest)
        
        # Validate if requested
        if args.validate:
            if not args.quiet:
                print("\nValidating backup integrity...")
            
            manifest_key = f"{args.prefix}/{manifest.source_memory['name']}/{manifest.snapshot_id}/manifest.json"
            validation = snapshot_handler.validate_snapshot(
                bucket=args.bucket,
                manifest_key=manifest_key,
                validate_all_shards=True
            )
            
            if not args.quiet:
                print_validation_results(validation)
            
            if not validation['valid']:
                logger.error("Backup validation FAILED!")
                return 1
        
        # Success output
        if not args.quiet:
            manifest_uri = f"s3://{args.bucket}/{args.prefix}/{manifest.source_memory['name']}/{manifest.snapshot_id}/manifest.json"
            print(f"\n✓ Backup completed successfully!")
            print(f"\nTo restore, use:")
            print(f"  python backup-restore/restore_memory.py \\")
            print(f"    --manifest-uri {manifest_uri} \\")
            print(f"    --target-memory-id <TARGET_MEMORY_ID>")
        
        return 0
        
    except MemorySnapshotError as e:
        logger.error(f"Snapshot error: {str(e)}")
        return 1
    except Exception as e:
        logger.exception(f"Unexpected error: {str(e)}")
        return 1


if __name__ == '__main__':
    sys.exit(main())

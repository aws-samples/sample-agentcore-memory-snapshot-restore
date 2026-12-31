#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Validation Script for AgentCore Memory Snapshots

Validates the integrity of a V2 sharded snapshot without restoring:
- Manifest checksum verification
- All shard checksums verification
- Record count validation
- Data corruption detection

Usage:
    python backup-restore/validate_snapshot.py \
        --manifest-uri s3://bucket/path/manifest.json \
        [--region us-east-1]

Examples:
    # Full validation
    python backup-restore/validate_snapshot.py \
        --manifest-uri s3://my-bucket/memory-snapshots/memory/abc123/manifest.json

    # Quick validation (manifest only)
    python backup-restore/validate_snapshot.py \
        --manifest-uri s3://my-bucket/memory-snapshots/memory/abc123/manifest.json \
        --manifest-only
"""

import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from memory_snapshot import (
    MemorySnapshotV2,
    MemorySnapshotError,
    ValidationError,
    ChecksumMismatchError,
    parse_s3_uri
)


def setup_logging(verbose: bool = False):
    """Configure logging."""
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format='%(asctime)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )


def print_validation_report(manifest, results: dict):
    """Print comprehensive validation report."""
    print("\n" + "=" * 70)
    print("SNAPSHOT VALIDATION REPORT")
    print("=" * 70)
    
    # Snapshot info
    print(f"\nSnapshot Information:")
    print(f"  Snapshot ID:     {manifest.snapshot_id}")
    print(f"  Created At:      {manifest.created_at}")
    print(f"  Source Memory:   {manifest.source_memory['name']} ({manifest.source_memory['memory_id']})")
    print(f"  Region:          {manifest.source_memory['region']}")
    
    # Summary
    summary = manifest.summary
    print(f"\nSnapshot Contents:")
    print(f"  Total Records:   {summary['total_records']:,}")
    print(f"  Total Shards:    {summary['total_shards']:,}")
    print(f"  Strategies:      {summary['strategies_count']}")
    print(f"  Namespaces:      {summary['namespaces_count']}")
    
    # Validation results
    print("\n" + "-" * 40)
    print("VALIDATION RESULTS")
    print("-" * 40)
    
    overall_status = "✓ PASSED" if results['valid'] else "✗ FAILED"
    print(f"\nOverall Status: {overall_status}")
    
    # Manifest validation
    manifest_status = "✓" if results['manifest_valid'] else "✗"
    print(f"\n{manifest_status} Manifest Validation:")
    print(f"    Checksum verified: {results['manifest_valid']}")
    
    # Shard validation
    if results['shards_checked'] > 0:
        shard_status = "✓" if results['shards_valid'] == results['shards_checked'] else "✗"
        print(f"\n{shard_status} Shard Validation:")
        print(f"    Shards checked:  {results['shards_checked']}")
        print(f"    Shards valid:    {results['shards_valid']}")
        print(f"    Shards invalid:  {len(results['shards_invalid'])}")
        
        # Record count
        count_match = results['total_records_in_shards'] == summary['total_records']
        count_status = "✓" if count_match else "✗"
        print(f"\n{count_status} Record Count Validation:")
        print(f"    Expected:  {summary['total_records']:,}")
        print(f"    Found:     {results['total_records_in_shards']:,}")
        print(f"    Match:     {count_match}")
    
    # Invalid shards details
    if results['shards_invalid']:
        print(f"\nInvalid Shards ({len(results['shards_invalid'])}):")
        for shard in results['shards_invalid'][:20]:
            print(f"  ✗ {shard['key']}")
            print(f"      Error: {shard['error']}")
        if len(results['shards_invalid']) > 20:
            print(f"  ... and {len(results['shards_invalid']) - 20} more")
    
    # Errors
    if results['errors']:
        print(f"\nErrors ({len(results['errors'])}):")
        for error in results['errors']:
            print(f"  - {error}")
    
    print("\n" + "=" * 70)
    
    # Recommendations
    if not results['valid']:
        print("\nRECOMMENDATIONS:")
        if not results['manifest_valid']:
            print("  - Manifest is corrupted. The snapshot cannot be used.")
            print("  - Create a new backup from the source memory.")
        elif results['shards_invalid']:
            print("  - Some shards are corrupted.")
            print("  - Check S3 bucket versioning for previous versions.")
            print("  - Consider creating a new backup from the source memory.")
        print("=" * 70)


def main():
    parser = argparse.ArgumentParser(
        description='Validate AgentCore Memory snapshot integrity',
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    parser.add_argument(
        '--manifest-uri',
        required=True,
        help='S3 URI to manifest.json'
    )
    
    parser.add_argument(
        '--region',
        default='us-east-1',
        help='AWS region (default: us-east-1)'
    )
    
    parser.add_argument(
        '--manifest-only',
        action='store_true',
        help='Only validate manifest checksum (skip shard validation)'
    )
    
    parser.add_argument(
        '--verbose', '-v',
        action='store_true',
        help='Enable verbose logging'
    )
    
    parser.add_argument(
        '--json',
        action='store_true',
        help='Output results as JSON'
    )
    
    parser.add_argument(
        '--output', '-o',
        help='Save validation results to file'
    )
    
    args = parser.parse_args()
    
    setup_logging(verbose=args.verbose)
    logger = logging.getLogger(__name__)
    
    try:
        bucket, manifest_key = parse_s3_uri(args.manifest_uri)
        
        snapshot_handler = MemorySnapshotV2(region=args.region)
        
        if not args.json:
            print(f"\nValidating snapshot: {args.manifest_uri}")
            if args.manifest_only:
                print("  Mode: Manifest only (quick)")
            else:
                print("  Mode: Full validation (all shards)")
        
        # Load and validate manifest (this verifies manifest checksum)
        try:
            manifest = snapshot_handler.load_manifest(bucket, manifest_key)
            manifest_valid = True
        except ChecksumMismatchError as e:
            if args.json:
                print(json.dumps({'valid': False, 'error': str(e)}))
            else:
                print(f"\n✗ Manifest checksum validation FAILED: {str(e)}")
            return 1
        
        # Run validation
        results = snapshot_handler.validate_snapshot(
            bucket=bucket,
            manifest_key=manifest_key,
            validate_all_shards=not args.manifest_only
        )
        
        # Output results
        if args.json:
            output = {
                'valid': results['valid'],
                'snapshot_id': manifest.snapshot_id,
                'created_at': manifest.created_at,
                'source_memory': manifest.source_memory,
                'validation': results,
                'summary': manifest.summary
            }
            print(json.dumps(output, indent=2, default=str))
        else:
            print_validation_report(manifest, results)
        
        # Save to file if requested
        if args.output:
            output_path = Path(args.output)
            output_data = {
                'valid': results['valid'],
                'snapshot_id': manifest.snapshot_id,
                'validation': results,
                'manifest': manifest.to_dict()
            }
            with open(output_path, 'w') as f:
                json.dump(output_data, f, indent=2, default=str)
            if not args.json:
                print(f"\nResults saved to: {output_path}")
        
        return 0 if results['valid'] else 1
        
    except MemorySnapshotError as e:
        logger.error(f"Snapshot error: {str(e)}")
        if args.json:
            print(json.dumps({'valid': False, 'error': str(e)}))
        return 1
    except Exception as e:
        logger.exception(f"Unexpected error: {str(e)}")
        if args.json:
            print(json.dumps({'valid': False, 'error': str(e)}))
        return 1


if __name__ == '__main__':
    sys.exit(main())

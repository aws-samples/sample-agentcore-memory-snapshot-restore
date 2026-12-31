#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Restore Script V2 for AgentCore Memory

Enhanced version with:
- Pre-restore validation (checksum verification)
- Post-restore verification (record count comparison)
- Shard-by-shard streaming (memory efficient)
- Progress tracking

Usage:
    python backup-restore/restore_memory.py \
        --manifest-uri s3://bucket/prefix/memory/snapshot-id/manifest.json \
        --target-memory-id <TARGET_MEMORY_ID> \
        [--region us-east-1] \
        [--skip-validation] \
        [--verify]

Examples:
    # Restore with full validation
    python backup-restore/restore_memory.py \
        --manifest-uri s3://my-bucket/memory-snapshots/memory/abc123/manifest.json \
        --target-memory-id new_memory-xyz789 \
        --verify

    # Quick restore (skip pre-validation)
    python backup-restore/restore_memory.py \
        --manifest-uri s3://my-bucket/memory-snapshots/memory/abc123/manifest.json \
        --target-memory-id new_memory-xyz789 \
        --skip-validation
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


def print_progress(stage: str, current: int, total: int):
    """Print progress indicator."""
    pct = (current / total * 100) if total > 0 else 0
    print(f"\r  Progress: {stage} {current}/{total} ({pct:.1f}%)", end='', flush=True)
    if current == total:
        print()


def print_manifest_info(manifest):
    """Print information about the snapshot to be restored."""
    print("\n" + "=" * 70)
    print("SNAPSHOT INFORMATION")
    print("=" * 70)
    
    print(f"\nSnapshot ID:      {manifest.snapshot_id}")
    print(f"Created At:       {manifest.created_at}")
    print(f"Version:          {manifest.snapshot_version}")
    
    source = manifest.source_memory
    print(f"\nOriginal Memory:")
    print(f"  ID:             {source['memory_id']}")
    print(f"  Name:           {source['name']}")
    print(f"  Region:         {source['region']}")
    
    summary = manifest.summary
    print(f"\nTo Restore:")
    print(f"  Total Records:  {summary['total_records']:,}")
    print(f"  Total Shards:   {summary['total_shards']:,}")
    print(f"  Strategies:     {summary['strategies_count']}")
    print(f"  Namespaces:     {summary['namespaces_count']}")
    
    print(f"\nBy Strategy:")
    for name, data in summary['by_strategy'].items():
        print(f"  {name}: {data['records']:,} records ({data['shards']} shards)")
    
    print("=" * 70)


def print_validation_results(results: dict, title: str = "VALIDATION"):
    """Print validation results."""
    print("\n" + "-" * 40)
    print(f"{title} RESULTS")
    print("-" * 40)
    
    status = "✓ PASSED" if results['valid'] else "✗ FAILED"
    print(f"\nStatus: {status}")
    
    if 'manifest_valid' in results:
        print(f"Manifest Valid:     {results['manifest_valid']}")
        print(f"Shards Checked:     {results['shards_checked']}")
        print(f"Shards Valid:       {results['shards_valid']}")
    
    if 'expected_total' in results:
        print(f"Expected Records:   {results['expected_total']:,}")
        print(f"Actual Records:     {results['actual_total']:,}")
    
    if results.get('shards_invalid'):
        print(f"\nInvalid Shards:")
        for shard in results['shards_invalid'][:5]:
            print(f"  ✗ {shard['key']}")
    
    if results.get('errors'):
        print(f"\nErrors:")
        for error in results['errors'][:5]:
            print(f"  - {error}")
    
    if results.get('mismatches'):
        print(f"\nMismatches:")
        for mismatch in results['mismatches']:
            print(f"  - {mismatch}")
    
    print("-" * 40)


def print_restore_results(results: dict):
    """Print restore operation results."""
    print("\n" + "=" * 70)
    print("RESTORE RESULTS")
    print("=" * 70)
    
    print(f"\nTarget Memory:    {results['target_memory_id']}")
    print(f"Snapshot:         {results['snapshot_id']}")
    print(f"Shards Processed: {results['shards_processed']}")
    
    total_success = results['successful_records']
    total_failed = results['failed_records']
    
    print(f"\nRecord Results:")
    print(f"  ✓ Successful: {total_success:,}")
    print(f"  ✗ Failed:     {total_failed:,}")
    
    if results['by_strategy']:
        print(f"\nBy Strategy:")
        for name, data in results['by_strategy'].items():
            status = "✓" if data['failed'] == 0 else "⚠"
            print(f"  {status} {name}: {data['successful']:,} successful, {data['failed']} failed")
    
    if results['by_namespace']:
        print(f"\nBy Namespace:")
        for ns, data in results['by_namespace'].items():
            status = "✓" if data['failed'] == 0 else "✗"
            print(f"  {status} {ns}: {data['successful']:,} / {data['successful'] + data['failed']:,}")
    
    if results['errors']:
        print(f"\nErrors (first 10):")
        for error in results['errors'][:10]:
            print(f"  - {error}")
    
    print("=" * 70)


def main():
    parser = argparse.ArgumentParser(
        description='Restore AgentCore Memory from a V2 sharded snapshot',
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    parser.add_argument(
        '--manifest-uri',
        required=True,
        help='S3 URI to manifest.json (s3://bucket/path/manifest.json)'
    )
    
    parser.add_argument(
        '--target-memory-id',
        required=True,
        help='Target AgentCore Memory ID (must already exist)'
    )
    
    parser.add_argument(
        '--region',
        default='us-east-1',
        help='AWS region (default: us-east-1)'
    )
    
    parser.add_argument(
        '--strategy-mapping',
        help='Custom strategy mapping as "source_id:target_id,..." (auto-mapped if not provided)'
    )
    
    parser.add_argument(
        '--skip-validation',
        action='store_true',
        help='Skip pre-restore snapshot validation (faster but less safe)'
    )
    
    parser.add_argument(
        '--verify',
        action='store_true',
        help='Verify restore by comparing record counts after completion'
    )
    
    parser.add_argument(
        '--dry-run',
        action='store_true',
        help='Preview restore without making changes'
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
    
    parser.add_argument(
        '--output', '-o',
        help='Save restore results to JSON file'
    )
    
    args = parser.parse_args()
    
    setup_logging(verbose=args.verbose)
    logger = logging.getLogger(__name__)
    
    try:
        # Parse S3 URI
        bucket, manifest_key = parse_s3_uri(args.manifest_uri)
        
        snapshot_handler = MemorySnapshotV2(region=args.region)
        
        if not args.quiet:
            print(f"\nLoading snapshot manifest...")
            print(f"  URI: {args.manifest_uri}")
        
        # Load manifest
        manifest = snapshot_handler.load_manifest(bucket, manifest_key)
        
        if not args.quiet:
            print_manifest_info(manifest)
        
        # Parse strategy mapping if provided
        strategy_mapping = None
        if args.strategy_mapping:
            strategy_mapping = {}
            for pair in args.strategy_mapping.split(','):
                src, tgt = pair.strip().split(':')
                strategy_mapping[src.strip()] = tgt.strip()
            if not args.quiet:
                print(f"\nCustom strategy mapping provided")
        
        # Dry run
        if args.dry_run:
            if not args.quiet:
                print(f"\n[DRY RUN] Would restore to: {args.target_memory_id}")
                print(f"  Records: {manifest.summary['total_records']:,}")
                print(f"  Shards:  {manifest.summary['total_shards']}")
                print("\nNo changes made.")
            return 0
        
        # Pre-restore validation
        if not args.skip_validation:
            if not args.quiet:
                print(f"\nValidating snapshot integrity...")
            
            validation = snapshot_handler.validate_snapshot(
                bucket=bucket,
                manifest_key=manifest_key,
                validate_all_shards=True
            )
            
            if not args.quiet:
                print_validation_results(validation, "PRE-RESTORE VALIDATION")
            
            if not validation['valid']:
                logger.error("Snapshot validation failed! Use --skip-validation to force restore.")
                return 1
        
        # Perform restore
        if not args.quiet:
            print(f"\nRestoring to memory: {args.target_memory_id}")
        
        progress_cb = print_progress if not args.quiet else None
        
        results = snapshot_handler.restore_from_snapshot(
            bucket=bucket,
            manifest_key=manifest_key,
            target_memory_id=args.target_memory_id,
            strategy_mapping=strategy_mapping,
            validate_first=False,  # Already validated above
            progress_callback=progress_cb
        )
        
        if not args.quiet:
            print_restore_results(results)
        
        # Post-restore verification
        if args.verify:
            if not args.quiet:
                print(f"\nVerifying restore...")
            
            verification = snapshot_handler.verify_restore(
                manifest=manifest,
                target_memory_id=args.target_memory_id
            )
            
            if not args.quiet:
                print_validation_results(verification, "POST-RESTORE VERIFICATION")
            
            if not verification['valid']:
                logger.warning("Post-restore verification found mismatches!")
        
        # Save results if requested
        if args.output:
            output_path = Path(args.output)
            output_path.parent.mkdir(parents=True, exist_ok=True)
            
            with open(output_path, 'w') as f:
                json.dump(results, f, indent=2, default=str)
            
            if not args.quiet:
                print(f"\nResults saved to: {output_path}")
        
        # Final status
        if results['failed_records'] > 0:
            if not args.quiet:
                print(f"\n⚠ Restore completed with {results['failed_records']} failures")
            return 1
        else:
            if not args.quiet:
                print(f"\n✓ Restore completed successfully!")
                print(f"  Total records restored: {results['successful_records']:,}")
            return 0
        
    except ValidationError as e:
        logger.error(f"Validation error: {str(e)}")
        return 1
    except MemorySnapshotError as e:
        logger.error(f"Snapshot error: {str(e)}")
        return 1
    except Exception as e:
        logger.exception(f"Unexpected error: {str(e)}")
        return 1


if __name__ == '__main__':
    sys.exit(main())

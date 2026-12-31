#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Restore a Snapshot to an Existing Memory

Invokes the deployed restore Lambda function to restore an AgentCore Memory
from a snapshot stored in S3.

Usage:
    python scripts/restore_to_existing_memory.py \
        --manifest-uri s3://bucket/path/manifest.json \
        --target-memory-id <TARGET_MEMORY_ID> \
        [--function-name agentcore-memory-restore] \
        [--region us-east-1] \
        [--skip-validation] \
        [--no-verify]

Examples:
    # Restore with full validation and verification
    python scripts/restore_to_existing_memory.py \
        --manifest-uri s3://my-bucket/memory-snapshots/memory/abc123/manifest.json \
        --target-memory-id agentcore_memory_restored-xyz9876543

    # Quick restore (skip pre-validation)
    python scripts/restore_to_existing_memory.py \
        --manifest-uri s3://my-bucket/memory-snapshots/memory/abc123/manifest.json \
        --target-memory-id agentcore_memory_restored-xyz9876543 \
        --skip-validation

    # Restore with custom strategy mapping
    python scripts/restore_to_existing_memory.py \
        --manifest-uri s3://my-bucket/path/manifest.json \
        --target-memory-id agentcore_memory_restored-xyz9876543 \
        --strategy-mapping "old-strategy-1:new-strategy-1,old-strategy-2:new-strategy-2"

Prerequisites:
    - AWS credentials configured
    - Restore Lambda deployed (via CDK stack)
    - Lambda invoke permissions
    - Target memory must already exist
"""

import argparse
import json
import logging
import sys
from datetime import datetime

import boto3
from botocore.config import Config


def setup_logging(verbose: bool = False):
    """Configure logging."""
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format='%(asctime)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )


def parse_strategy_mapping(mapping_str: str) -> dict:
    """Parse strategy mapping string into dict."""
    if not mapping_str:
        return None
    
    mapping = {}
    for pair in mapping_str.split(','):
        pair = pair.strip()
        if ':' not in pair:
            raise ValueError(f"Invalid mapping format: {pair}. Expected 'source:target'")
        source, target = pair.split(':', 1)
        mapping[source.strip()] = target.strip()
    
    return mapping


def print_restore_result(result: dict):
    """Print formatted restore result."""
    print("\n" + "=" * 70)
    print("RESTORE RESULT")
    print("=" * 70)
    
    status = result.get('status', 'UNKNOWN')
    if status == "SUCCESS":
        status_icon = "✓"
    elif status == "PARTIAL":
        status_icon = "⚠"
    else:
        status_icon = "✗"
    
    print(f"\nStatus: {status_icon} {status}")
    
    if result.get('snapshot_id'):
        print(f"\nSnapshot ID:      {result['snapshot_id']}")
    
    print(f"Target Memory:    {result.get('target_memory_id', 'N/A')}")
    
    records_restored = result.get('records_restored', 0)
    records_failed = result.get('records_failed', 0)
    
    print(f"\nRecords:")
    print(f"  Restored:       {records_restored:,}")
    print(f"  Failed:         {records_failed:,}")
    print(f"  Shards:         {result.get('shards_processed', 'N/A')}")
    
    by_strategy = result.get('by_strategy', {})
    if by_strategy:
        print(f"\nBy Strategy:")
        for name, data in by_strategy.items():
            s_icon = "✓" if data.get('failed', 0) == 0 else "⚠"
            print(f"  {s_icon} {name}: {data.get('successful', 0):,} restored, {data.get('failed', 0)} failed")
    
    by_namespace = result.get('by_namespace', {})
    if by_namespace:
        print(f"\nBy Namespace:")
        for ns, data in by_namespace.items():
            ns_icon = "✓" if data.get('failed', 0) == 0 else "✗"
            total = data.get('successful', 0) + data.get('failed', 0)
            print(f"  {ns_icon} {ns}: {data.get('successful', 0):,}/{total:,}")
    
    # Pre-restore validation
    validation = result.get('validation', {})
    if validation:
        val_status = "✓ PASSED" if validation.get('valid') else "✗ FAILED"
        print(f"\nPre-restore Validation: {val_status}")
    
    # Post-restore verification
    verification = result.get('verification', {})
    if verification:
        ver_status = "✓ PASSED" if verification.get('valid') else "✗ FAILED"
        print(f"Post-restore Verification: {ver_status}")
        print(f"  Expected Records: {verification.get('expected_total', 'N/A'):,}")
        print(f"  Actual Records:   {verification.get('actual_total', 'N/A'):,}")
        
        if verification.get('mismatches'):
            print(f"  Mismatches:")
            for mismatch in verification['mismatches']:
                print(f"    - {mismatch}")
    
    if result.get('warning'):
        print(f"\nWarning: {result['warning']}")
    
    if result.get('error'):
        print(f"\nError: {result['error']}")
    
    if result.get('restore_errors'):
        print(f"\nRestore Errors (first 10):")
        for err in result['restore_errors'][:10]:
            print(f"  - {err}")
    
    print("=" * 70)


def main():
    parser = argparse.ArgumentParser(
        description='Invoke restore Lambda to restore a memory from snapshot',
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    parser.add_argument(
        '--manifest-uri',
        required=True,
        help='S3 URI to the snapshot manifest.json'
    )
    
    parser.add_argument(
        '--target-memory-id',
        required=True,
        help='Target AgentCore Memory ID to restore to (must already exist)'
    )
    
    parser.add_argument(
        '--function-name',
        default='agentcore-memory-restore',
        help='Restore Lambda function name (default: agentcore-memory-restore)'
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
        '--no-verify',
        action='store_true',
        help='Skip post-restore verification'
    )
    
    parser.add_argument(
        '--verbose', '-v',
        action='store_true',
        help='Enable verbose logging'
    )
    
    parser.add_argument(
        '--output', '-o',
        help='Save result to JSON file'
    )
    
    args = parser.parse_args()
    
    setup_logging(verbose=args.verbose)
    logger = logging.getLogger(__name__)
    
    try:
        # Build Lambda payload
        payload = {
            'manifest_uri': args.manifest_uri,
            'target_memory_id': args.target_memory_id,
            'skip_validation': args.skip_validation,
            'verify_after': not args.no_verify
        }
        
        # Parse and add strategy mapping if provided
        if args.strategy_mapping:
            payload['strategy_mapping'] = parse_strategy_mapping(args.strategy_mapping)
        
        print(f"\nInvoking restore Lambda: {args.function_name}")
        print(f"Manifest URI: {args.manifest_uri}")
        print(f"Target Memory: {args.target_memory_id}")
        print(f"Region: {args.region}")
        print(f"Pre-validation: {'disabled' if args.skip_validation else 'enabled'}")
        print(f"Post-verification: {'disabled' if args.no_verify else 'enabled'}")
        
        if payload.get('strategy_mapping'):
            print(f"Strategy Mapping: custom")
        else:
            print(f"Strategy Mapping: auto (by name/type)")
        
        # Create Lambda client
        config = Config(
            region_name=args.region,
            retries={'max_attempts': 3, 'mode': 'adaptive'}
        )
        lambda_client = boto3.client('lambda', config=config)
        
        # Invoke Lambda
        print(f"\nStarting restore... (this may take several minutes for large snapshots)")
        start_time = datetime.now()
        
        response = lambda_client.invoke(
            FunctionName=args.function_name,
            InvocationType='RequestResponse',
            Payload=json.dumps(payload)
        )
        
        elapsed = (datetime.now() - start_time).total_seconds()
        
        # Parse response
        response_payload = response['Payload'].read().decode('utf-8')
        result = json.loads(response_payload)
        
        # Check for Lambda errors
        if response.get('FunctionError'):
            logger.error(f"Lambda execution error: {result}")
            result = {
                'status': 'FAILED',
                'error': result.get('errorMessage', 'Unknown Lambda error')
            }
        
        print(f"\nCompleted in {elapsed:.1f} seconds")
        
        # Print result
        print_restore_result(result)
        
        # Save to file if requested
        if args.output:
            with open(args.output, 'w') as f:
                json.dump(result, f, indent=2, default=str)
            print(f"\nResult saved to: {args.output}")
        
        # Return exit code based on status
        status = result.get('status', 'FAILED')
        if status == 'SUCCESS':
            return 0
        elif status == 'PARTIAL':
            return 1
        else:
            return 2
        
    except Exception as e:
        logger.exception(f"Failed to invoke restore: {str(e)}")
        return 2


if __name__ == '__main__':
    sys.exit(main())

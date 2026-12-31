#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Restore Snapshot to a New Memory

This script performs a complete restore operation:
1. Creates a new AgentCore Memory with matching strategies
2. Waits for the memory to become ACTIVE
3. Invokes the restore Lambda to restore records from snapshot

Usage:
    python scripts/restore_to_new_memory.py \
        --manifest-uri s3://bucket/path/manifest.json \
        --new-memory-name "agentcore_memory_restored" \
        [--region us-east-1] \
        [--description "Restored from snapshot"]

Examples:
    # Basic restore to new memory
    python scripts/restore_to_new_memory.py \
        --manifest-uri s3://my-bucket/memory-snapshots/memory/abc123/manifest.json \
        --new-memory-name "agentcore_memory_restored"

    # With custom description
    python scripts/restore_to_new_memory.py \
        --manifest-uri s3://my-bucket/memory-snapshots/memory/abc123/manifest.json \
        --new-memory-name "agentcore_memory_restored" \
        --description "Restored from backup taken on 2026-09-30"

Prerequisites:
    - AWS credentials configured
    - Restore Lambda deployed (via CDK stack)
    - Lambda invoke permissions and bedrock-agentcore permissions
"""

import argparse
import json
import logging
import sys
import time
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


def parse_s3_uri(s3_uri: str) -> tuple:
    """Parse S3 URI into bucket and key."""
    if not s3_uri.startswith('s3://'):
        raise ValueError(f"Invalid S3 URI: {s3_uri}")
    
    path = s3_uri[5:]
    parts = path.split('/', 1)
    
    if len(parts) < 2:
        raise ValueError(f"Invalid S3 URI (missing key): {s3_uri}")
    
    return parts[0], parts[1]


def load_manifest(s3_client, bucket: str, key: str) -> dict:
    """Load snapshot manifest from S3."""
    response = s3_client.get_object(Bucket=bucket, Key=key)
    return json.loads(response['Body'].read().decode('utf-8'))


def create_memory_with_strategies(control_client, name: str, description: str, 
                                   strategies: list, event_expiry: int = 30) -> str:
    """Create a new memory with strategies matching the snapshot."""
    
    # Build memory strategies configuration using tagged union format
    strategies_config = []
    for strategy in strategies:
        strategy_type = strategy.get('type', '').upper()
        strategy_name = strategy.get('name', '')
        
        # Map type names to API format
        type_mapping = {
            'USER_PREFERENCE': 'userPreferenceMemoryStrategy',
            'SEMANTIC': 'semanticMemoryStrategy',
            'SUMMARY': 'summaryMemoryStrategy',
            'EPISODIC': 'episodicMemoryStrategy',
            # Also support direct type names from manifest
            'userPreferenceMemoryStrategy': 'userPreferenceMemoryStrategy',
            'semanticMemoryStrategy': 'semanticMemoryStrategy',
            'summaryMemoryStrategy': 'summaryMemoryStrategy',
            'episodicMemoryStrategy': 'episodicMemoryStrategy',
        }
        
        api_type = type_mapping.get(strategy_type) or type_mapping.get(strategy.get('type', ''))
        
        if api_type:
            strategies_config.append({
                api_type: {
                    'name': strategy_name
                }
            })
    
    # Create memory
    response = control_client.create_memory(
        name=name,
        description=description,
        eventExpiryDuration=event_expiry,
        memoryStrategies=strategies_config
    )
    
    return response['memory']['id']


def wait_for_memory_active(control_client, memory_id: str, timeout: int = 300) -> bool:
    """Wait for memory to become ACTIVE."""
    start_time = time.time()
    
    while time.time() - start_time < timeout:
        response = control_client.get_memory(memoryId=memory_id)
        status = response['memory']['status']
        
        if status == 'ACTIVE':
            return True
        elif status in ['FAILED', 'DELETING', 'DELETED']:
            raise Exception(f"Memory creation failed with status: {status}")
        
        time.sleep(5)
    
    raise Exception(f"Timeout waiting for memory to become ACTIVE (waited {timeout}s)")


def invoke_restore_lambda(lambda_client, function_name: str, manifest_uri: str, 
                          target_memory_id: str) -> dict:
    """Invoke the restore Lambda function."""
    payload = {
        'manifest_uri': manifest_uri,
        'target_memory_id': target_memory_id,
        'skip_validation': False,
        'verify_after': True
    }
    
    response = lambda_client.invoke(
        FunctionName=function_name,
        InvocationType='RequestResponse',
        Payload=json.dumps(payload)
    )
    
    result = json.loads(response['Payload'].read().decode('utf-8'))
    
    if response.get('FunctionError'):
        raise Exception(f"Lambda error: {result.get('errorMessage', 'Unknown error')}")
    
    return result


def print_result(result: dict, memory_id: str, memory_name: str):
    """Print formatted result."""
    print("\n" + "=" * 70)
    print("RESTORE TO NEW MEMORY - RESULT")
    print("=" * 70)
    
    status = result.get('status', 'UNKNOWN')
    status_icon = "✓" if status == "SUCCESS" else "⚠" if status == "PARTIAL" else "✗"
    
    print(f"\nStatus: {status_icon} {status}")
    print(f"\nNew Memory:")
    print(f"  Name: {memory_name}")
    print(f"  ID:   {memory_id}")
    
    print(f"\nRestore Statistics:")
    print(f"  Records Restored: {result.get('records_restored', 0):,}")
    print(f"  Records Failed:   {result.get('records_failed', 0)}")
    print(f"  Shards Processed: {result.get('shards_processed', 0)}")
    
    by_strategy = result.get('by_strategy', {})
    if by_strategy:
        print(f"\n  By Strategy:")
        for name, data in by_strategy.items():
            s_icon = "✓" if data.get('failed', 0) == 0 else "⚠"
            print(f"    {s_icon} {name}: {data.get('successful', 0):,} restored")
    
    verification = result.get('verification', {})
    if verification:
        ver_status = "✓ PASSED" if verification.get('valid') else "⚠ PENDING"
        print(f"\nPost-restore Verification: {ver_status}")
        print(f"  Expected: {verification.get('expected_total', 'N/A'):,} records")
        print(f"  Actual:   {verification.get('actual_total', 'N/A'):,} records")
        
        if not verification.get('valid'):
            print(f"\n  Note: Records may take 60-90 seconds to appear due to eventual consistency.")
    
    if result.get('error'):
        print(f"\nError: {result['error']}")
    
    print("=" * 70)
    
    # Print usage hint
    print(f"\nTo use this memory:")
    print(f"  Memory ID: {memory_id}")
    print(f"\nTo verify records (wait 60-90s for eventual consistency):")
    print(f"  aws bedrock-agentcore list-memory-records --memory-id {memory_id} --namespace / --region us-east-1")


def main():
    parser = argparse.ArgumentParser(
        description='Restore a snapshot to a new AgentCore Memory',
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    parser.add_argument(
        '--manifest-uri',
        required=True,
        help='S3 URI to the snapshot manifest.json'
    )
    
    parser.add_argument(
        '--new-memory-name',
        required=True,
        help='Name for the new memory to create. Must start with a restore prefix allowed by the stack (default: agentcore_memory), or the restore Lambda will deny the restore'
    )
    
    parser.add_argument(
        '--description',
        default=None,
        help='Description for the new memory (default: auto-generated)'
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
        '--event-expiry',
        type=int,
        default=30,
        help='Event expiry duration in days (default: 30)'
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
        # Create clients
        config = Config(
            region_name=args.region,
            retries={'max_attempts': 3, 'mode': 'adaptive'}
        )
        s3_client = boto3.client('s3', config=config)
        control_client = boto3.client('bedrock-agentcore-control', config=config)
        lambda_client = boto3.client('lambda', config=config)
        
        # Parse manifest URI
        bucket, manifest_key = parse_s3_uri(args.manifest_uri)
        
        print(f"\n{'=' * 70}")
        print("RESTORE TO NEW MEMORY")
        print(f"{'=' * 70}")
        print(f"\nManifest URI: {args.manifest_uri}")
        print(f"New Memory Name: {args.new_memory_name}")
        print(f"Region: {args.region}")
        
        # Step 1: Load manifest to get strategies
        print(f"\n[1/4] Loading snapshot manifest...")
        manifest = load_manifest(s3_client, bucket, manifest_key)
        
        snapshot_id = manifest.get('snapshot_id', 'unknown')
        source_memory = manifest.get('source_memory', {})
        strategies = manifest.get('strategies', [])
        total_records = manifest.get('summary', {}).get('total_records', 0)
        
        print(f"      Snapshot ID: {snapshot_id}")
        print(f"      Source Memory: {source_memory.get('name', 'unknown')}")
        print(f"      Total Records: {total_records:,}")
        print(f"      Strategies: {len(strategies)}")
        for s in strategies:
            print(f"        - {s.get('name')} ({s.get('type')})")
        
        # Step 2: Create new memory
        print(f"\n[2/4] Creating new memory '{args.new_memory_name}'...")
        
        description = args.description or f"Restored from snapshot {snapshot_id} (source: {source_memory.get('name', 'unknown')})"
        
        new_memory_id = create_memory_with_strategies(
            control_client=control_client,
            name=args.new_memory_name,
            description=description,
            strategies=strategies,
            event_expiry=args.event_expiry
        )
        
        print(f"      Memory ID: {new_memory_id}")
        print(f"      Status: CREATING")
        
        # Step 3: Wait for memory to become active
        print(f"\n[3/4] Waiting for memory to become ACTIVE...")
        wait_for_memory_active(control_client, new_memory_id)
        print(f"      Status: ACTIVE ✓")
        
        # Step 4: Invoke restore Lambda
        print(f"\n[4/4] Restoring records from snapshot...")
        start_time = datetime.now()
        
        result = invoke_restore_lambda(
            lambda_client=lambda_client,
            function_name=args.function_name,
            manifest_uri=args.manifest_uri,
            target_memory_id=new_memory_id
        )
        
        elapsed = (datetime.now() - start_time).total_seconds()
        print(f"      Completed in {elapsed:.1f} seconds")
        
        # Print result
        print_result(result, new_memory_id, args.new_memory_name)
        
        # Save to file if requested
        if args.output:
            output_data = {
                'new_memory_id': new_memory_id,
                'new_memory_name': args.new_memory_name,
                'source_snapshot': snapshot_id,
                'restore_result': result
            }
            with open(args.output, 'w') as f:
                json.dump(output_data, f, indent=2, default=str)
            print(f"\nResult saved to: {args.output}")
        
        # Return exit code
        status = result.get('status', 'FAILED')
        if status == 'SUCCESS':
            return 0
        elif status == 'PARTIAL':
            return 1
        else:
            return 2
        
    except Exception as e:
        logger.exception(f"Failed: {str(e)}")
        return 2


if __name__ == '__main__':
    sys.exit(main())

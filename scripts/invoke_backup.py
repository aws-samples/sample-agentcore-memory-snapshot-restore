#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Local Script to Invoke Memory Backup Lambda

Invokes the deployed backup Lambda function to create a snapshot
of an AgentCore Memory.

Usage:
    python scripts/invoke_backup.py \
        --memory-id <MEMORY_ID> \
        [--function-name agentcore-memory-backup] \
        [--region us-east-1] \
        [--validate] \
        [--no-validate]

Examples:
    # Backup with default settings (validation enabled)
    python scripts/invoke_backup.py --memory-id agentcore_memory-abc123

    # Backup without validation (faster)
    python scripts/invoke_backup.py --memory-id agentcore_memory-abc123 --no-validate

    # Backup with custom function name
    python scripts/invoke_backup.py \
        --memory-id agentcore_memory-abc123 \
        --function-name my-custom-backup-lambda

Prerequisites:
    - AWS credentials configured
    - Backup Lambda deployed (via CDK stack)
    - Lambda invoke permissions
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


def print_backup_result(result: dict):
    """Print formatted backup result."""
    print("\n" + "=" * 70)
    print("BACKUP RESULT")
    print("=" * 70)
    
    status = result.get('status', 'UNKNOWN')
    status_icon = "✓" if status == "SUCCESS" else "✗" if status == "FAILED" else "⚠"
    
    print(f"\nStatus: {status_icon} {status}")
    
    if result.get('snapshot_id'):
        print(f"\nSnapshot ID:    {result['snapshot_id']}")
    
    if result.get('created_at'):
        print(f"Created At:     {result['created_at']}")
    
    if result.get('manifest_uri'):
        print(f"Manifest URI:   {result['manifest_uri']}")
    
    summary = result.get('summary', {})
    if summary:
        print(f"\nStatistics:")
        print(f"  Total Records:  {summary.get('total_records', 'N/A'):,}")
        print(f"  Total Shards:   {summary.get('total_shards', 'N/A')}")
        print(f"  Strategies:     {summary.get('strategies_count', 'N/A')}")
        print(f"  Namespaces:     {summary.get('namespaces_count', 'N/A')}")
        
        by_strategy = summary.get('by_strategy', {})
        if by_strategy:
            print(f"\n  By Strategy:")
            for name, data in by_strategy.items():
                print(f"    {name}: {data.get('records', 0):,} records")
    
    validation = result.get('validation', {})
    if validation:
        val_status = "✓ PASSED" if validation.get('valid') else "✗ FAILED"
        print(f"\nValidation: {val_status}")
        print(f"  Shards Checked: {validation.get('shards_checked', 0)}")
        print(f"  Shards Valid:   {validation.get('shards_valid', 0)}")
        
        if validation.get('shards_invalid'):
            print(f"  Invalid Shards: {len(validation['shards_invalid'])}")
    
    if result.get('error'):
        print(f"\nError: {result['error']}")
    
    print("=" * 70)
    
    # Print restore command hint
    if status == "SUCCESS" and result.get('manifest_uri'):
        print(f"\nTo restore this snapshot, run:")
        print(f"  python scripts/restore_to_existing_memory.py \\")
        print(f"    --manifest-uri {result['manifest_uri']} \\")
        print(f"    --target-memory-id <TARGET_MEMORY_ID>")


def main():
    parser = argparse.ArgumentParser(
        description='Invoke backup Lambda to create a memory snapshot',
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    parser.add_argument(
        '--memory-id',
        required=True,
        help='The AgentCore Memory ID to backup'
    )
    
    parser.add_argument(
        '--function-name',
        default='agentcore-memory-backup',
        help='Backup Lambda function name (default: agentcore-memory-backup)'
    )
    
    parser.add_argument(
        '--region',
        default='us-east-1',
        help='AWS region (default: us-east-1)'
    )
    
    parser.add_argument(
        '--validate',
        action='store_true',
        default=True,
        help='Validate snapshot after creation (default: enabled)'
    )
    
    parser.add_argument(
        '--no-validate',
        action='store_true',
        help='Skip snapshot validation (faster)'
    )
    
    parser.add_argument(
        '--prefix',
        help='Custom S3 prefix for snapshot (optional)'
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
            'memory_id': args.memory_id,
            'validate': not args.no_validate
        }
        
        if args.prefix:
            payload['prefix'] = args.prefix
        
        print(f"\nInvoking backup Lambda: {args.function_name}")
        print(f"Memory ID: {args.memory_id}")
        print(f"Region: {args.region}")
        print(f"Validation: {'enabled' if not args.no_validate else 'disabled'}")
        
        # Create Lambda client
        config = Config(
            region_name=args.region,
            retries={'max_attempts': 3, 'mode': 'adaptive'}
        )
        lambda_client = boto3.client('lambda', config=config)
        
        # Invoke Lambda
        print(f"\nStarting backup... (this may take several minutes for large memories)")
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
        print_backup_result(result)
        
        # Save to file if requested
        if args.output:
            with open(args.output, 'w') as f:
                json.dump(result, f, indent=2, default=str)
            print(f"\nResult saved to: {args.output}")
        
        # Return exit code based on status
        return 0 if result.get('status') == 'SUCCESS' else 1
        
    except Exception as e:
        logger.exception(f"Failed to invoke backup: {str(e)}")
        return 1


if __name__ == '__main__':
    sys.exit(main())

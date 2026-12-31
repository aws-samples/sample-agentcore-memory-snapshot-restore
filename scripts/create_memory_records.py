#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Script to create German and Spanish memory records using BatchCreateMemoryRecords API.

This script reads sample records from sample_records.json and creates them in 
AgentCore Memory for cross-language retrieval testing.

Usage:
    python scripts/create_memory_records.py --memory-id <MEMORY_ID> [--region us-east-1]

Prerequisites:
    - AWS credentials configured
    - AgentCore Memory created with userPreferenceMemoryStrategy and semanticMemoryStrategy
    - boto3 installed (pip install boto3)
"""

import argparse
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config


def load_sample_records(file_path: str) -> dict:
    """Load sample records from JSON file."""
    with open(file_path, 'r', encoding='utf-8') as f:
        return json.load(f)


def get_memory_strategies(control_client, memory_id: str) -> dict:
    """
    Get memory strategies from the memory to map strategy types to IDs.
    Returns a dict mapping strategy type -> strategy ID.
    Uses control plane client (bedrock-agentcore-control) for GetMemory.
    """
    response = control_client.get_memory(memoryId=memory_id)
    memory = response.get('memory', {})
    strategies = {}
    
    for strategy in memory.get('strategies', []):
        # Map the strategy type to its ID based on the 'type' field
        strategy_type = strategy.get('type')
        strategy_id = strategy.get('strategyId')
        
        if strategy_type == 'USER_PREFERENCE':
            strategies['userPreferenceMemoryStrategy'] = strategy_id
        elif strategy_type == 'SEMANTIC':
            strategies['semanticMemoryStrategy'] = strategy_id
        elif strategy_type == 'SUMMARY':
            strategies['summaryMemoryStrategy'] = strategy_id
        elif strategy_type == 'EPISODIC':
            strategies['episodicMemoryStrategy'] = strategy_id
    
    return strategies


def build_namespace(namespace_template: str, actor_id: str) -> str:
    """Replace {actorId} placeholder in namespace template."""
    return namespace_template.replace('{actorId}', actor_id)


def create_batch_records(
    client,
    memory_id: str,
    records: list,
    strategy_mapping: dict,
    actor_id: str,
    batch_size: int = 100
) -> dict:
    """
    Create memory records in batches using BatchCreateMemoryRecords API.
    
    Args:
        client: boto3 bedrock-agentcore client
        memory_id: The memory ID to create records in
        records: List of record dictionaries from sample_records.json
        strategy_mapping: Dict mapping strategy type -> strategy ID
        actor_id: Actor ID for namespace substitution
        batch_size: Maximum records per batch (API limit is 100)
    
    Returns:
        Dict with 'successful' and 'failed' counts and details
    """
    results = {
        'successful': [],
        'failed': [],
        'total_processed': 0
    }
    
    # Process records in batches
    for i in range(0, len(records), batch_size):
        batch = records[i:i + batch_size]
        batch_inputs = []
        
        for record in batch:
            # Get the strategy ID for this record's strategy type
            strategy_type = record['strategy']
            strategy_id = strategy_mapping.get(strategy_type)
            
            if not strategy_id:
                print(f"Warning: No strategy ID found for type '{strategy_type}', skipping record {record['id']}")
                results['failed'].append({
                    'requestIdentifier': f"record-{record['id']}",
                    'errorMessage': f"No strategy ID found for type '{strategy_type}'"
                })
                continue
            
            # Build the namespace with actor ID
            namespace = build_namespace(record['namespace'], actor_id)
            
            # Create the record input
            # Note: metadata is NOT passed directly to batch_create_memory_records
            # Instead, metadata is extracted by the LLM based on the configured metadata schema
            # For backup/restore, the extracted metadata will be preserved
            record_input = {
                'content': {
                    'text': record['content']
                },
                'namespaces': [namespace],
                'requestIdentifier': f"record-{record['id']}-{record['language'].lower()}",
                'timestamp': datetime.now(tz=timezone.utc),
                'memoryStrategyId': strategy_id
            }
            
            batch_inputs.append(record_input)
        
        if not batch_inputs:
            continue
        
        # Call BatchCreateMemoryRecords API
        try:
            print(f"Creating batch of {len(batch_inputs)} records (records {i+1}-{i+len(batch_inputs)})...")
            
            response = client.batch_create_memory_records(
                memoryId=memory_id,
                records=batch_inputs,
                clientToken=str(uuid.uuid4())
            )
            
            # Process results
            successful = response.get('successfulRecords', [])
            failed = response.get('failedRecords', [])
            
            results['successful'].extend(successful)
            results['failed'].extend(failed)
            results['total_processed'] += len(batch_inputs)
            
            print(f"  Batch complete: {len(successful)} successful, {len(failed)} failed")
            
            # Add small delay between batches to avoid throttling
            if i + batch_size < len(records):
                time.sleep(0.5)
                
        except Exception as e:
            print(f"Error creating batch: {str(e)}")
            for record_input in batch_inputs:
                results['failed'].append({
                    'requestIdentifier': record_input['requestIdentifier'],
                    'errorMessage': str(e)
                })
    
    return results


def main():
    parser = argparse.ArgumentParser(
        description='Create German and Spanish memory records for cross-language retrieval testing'
    )
    parser.add_argument(
        '--memory-id',
        required=True,
        help='The AgentCore Memory ID to create records in'
    )
    parser.add_argument(
        '--region',
        default='us-east-1',
        help='AWS region (default: us-east-1)'
    )
    parser.add_argument(
        '--actor-id',
        default='user-12345',
        help='Actor ID for namespace (default: user-12345)'
    )
    parser.add_argument(
        '--records-file',
        default=None,
        help='Path to sample records JSON file (default: sample_records.json in project root)'
    )
    parser.add_argument(
        '--dry-run',
        action='store_true',
        help='Print records without creating them'
    )
    parser.add_argument(
        '--start-id',
        type=int,
        default=None,
        help='Only process records with ID >= this value (inclusive)'
    )
    parser.add_argument(
        '--end-id',
        type=int,
        default=None,
        help='Only process records with ID <= this value (inclusive)'
    )
    
    args = parser.parse_args()
    
    # Determine records file path
    if args.records_file:
        records_file = Path(args.records_file)
    else:
        # Default to sample_records.json in project root
        script_dir = Path(__file__).parent
        records_file = script_dir.parent / 'sample_records.json'
    
    if not records_file.exists():
        print(f"Error: Records file not found: {records_file}")
        return 1
    
    print(f"Loading records from: {records_file}")
    data = load_sample_records(records_file)
    records = data['records']
    
    # Filter by ID range if specified
    if args.start_id is not None or args.end_id is not None:
        original_count = len(records)
        records = [
            r for r in records 
            if (args.start_id is None or r['id'] >= args.start_id) and
               (args.end_id is None or r['id'] <= args.end_id)
        ]
        print(f"Filtered records from {original_count} to {len(records)} (IDs {args.start_id or 'start'}-{args.end_id or 'end'})")
    
    print(f"Loaded {len(records)} records")
    print(f"  - German: {len([r for r in records if r['language'] == 'German'])}")
    print(f"  - Spanish: {len([r for r in records if r['language'] == 'Spanish'])}")
    print(f"  - English: {len([r for r in records if r['language'] == 'English'])}")
    
    # Count records with metadata
    records_with_metadata = len([r for r in records if 'metadata' in r and r['metadata']])
    print(f"  - With metadata: {records_with_metadata}")
    
    if args.dry_run:
        print("\n=== DRY RUN MODE ===")
        print("Records that would be created:")
        for record in records[:5]:
            namespace = build_namespace(record['namespace'], args.actor_id)
            print(f"  [{record['id']}] {record['language']} - {record['strategy']}")
            print(f"       Namespace: {namespace}")
            print(f"       Content: {record['content'][:80]}...")
        print(f"  ... and {len(records) - 5} more records")
        return 0
    
    # Create boto3 clients
    config = Config(
        region_name=args.region,
        retries={'max_attempts': 3, 'mode': 'adaptive'}
    )
    
    # Control plane client for GetMemory
    control_client = boto3.client('bedrock-agentcore-control', config=config)
    # Data plane client for BatchCreateMemoryRecords
    data_client = boto3.client('bedrock-agentcore', config=config)
    
    # Get memory strategies to map types to IDs
    print(f"\nFetching memory strategies from memory: {args.memory_id}")
    try:
        strategy_mapping = get_memory_strategies(control_client, args.memory_id)
        print(f"Found strategies:")
        for strategy_type, strategy_id in strategy_mapping.items():
            print(f"  - {strategy_type}: {strategy_id}")
    except Exception as e:
        print(f"Error fetching memory strategies: {str(e)}")
        return 1
    
    if not strategy_mapping:
        print("Error: No memory strategies found in the memory")
        return 1
    
    # Create records
    print(f"\nCreating {len(records)} memory records...")
    results = create_batch_records(
        client=data_client,
        memory_id=args.memory_id,
        records=records,
        strategy_mapping=strategy_mapping,
        actor_id=args.actor_id
    )
    
    # Print summary
    print("\n" + "=" * 60)
    print("SUMMARY")
    print("=" * 60)
    print(f"Total processed: {results['total_processed']}")
    print(f"Successful: {len(results['successful'])}")
    print(f"Failed: {len(results['failed'])}")
    
    if results['failed']:
        print("\nFailed records:")
        for failed in results['failed']:
            print(f"  - {failed.get('requestIdentifier', 'unknown')}: {failed.get('errorMessage', 'unknown error')}")
    
    if results['successful']:
        print("\nSuccessfully created record IDs:")
        for success in results['successful'][:10]:
            print(f"  - {success.get('memoryRecordId', 'unknown')} ({success.get('requestIdentifier', '')})")
        if len(results['successful']) > 10:
            print(f"  ... and {len(results['successful']) - 10} more")
    
    return 0 if not results['failed'] else 1


if __name__ == '__main__':
    exit(main())

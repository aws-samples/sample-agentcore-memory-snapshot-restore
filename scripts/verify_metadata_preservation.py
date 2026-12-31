#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Verify Metadata Preservation Between Original and Restored Memory

This script retrieves records from both the original and restored memory,
then compares them to verify that custom metadata is preserved during
the backup/restore process.

Usage:
    python scripts/verify_metadata_preservation.py \
        --original-memory-id <ORIGINAL_MEMORY_ID> \
        --restored-memory-id <RESTORED_MEMORY_ID> \
        --region us-east-1
"""

import argparse
import json
import boto3
from botocore.config import Config


def get_memory_records(client, memory_id: str, max_records: int = 10) -> list:
    """Retrieve records from a memory."""
    records = []
    next_token = None
    
    while len(records) < max_records:
        params = {
            'memoryId': memory_id,
            'maxResults': min(100, max_records - len(records)),
            'namespace': '/'
        }
        if next_token:
            params['nextToken'] = next_token
        
        response = client.list_memory_records(**params)
        records.extend(response.get('memoryRecordSummaries', []))
        
        next_token = response.get('nextToken')
        if not next_token:
            break
    
    return records[:max_records]


def search_memory(client, memory_id: str, query: str, max_results: int = 5) -> list:
    """Search memory for specific content."""
    response = client.retrieve_memory_records(
        memoryId=memory_id,
        namespace='/',
        query={'text': query},
        maxResults=max_results
    )
    return response.get('memoryRecordResults', [])


def format_record(record: dict, title: str) -> str:
    """Format a record for display."""
    lines = [
        "=" * 70,
        f"  {title}",
        "=" * 70,
        f"Record ID: {record.get('memoryRecordId', 'N/A')}",
        f"Namespaces: {record.get('namespaces', [])}",
        "",
        "Content:",
        f"  {record.get('content', {}).get('text', 'N/A')[:200]}...",
        "",
        "Metadata:"
    ]
    
    metadata = record.get('metadata', {})
    if metadata:
        for key, value in sorted(metadata.items()):
            # Skip system metadata
            if key.startswith('x-amz-agentcore-memory-'):
                continue
            lines.append(f"  {key}: {json.dumps(value)}")
    else:
        lines.append("  (no metadata)")
    
    lines.append("")
    return "\n".join(lines)


def compare_metadata(original: dict, restored: dict) -> dict:
    """Compare metadata between original and restored records."""
    original_meta = {k: v for k, v in original.get('metadata', {}).items() 
                     if not k.startswith('x-amz-agentcore-memory-')}
    restored_meta = {k: v for k, v in restored.get('metadata', {}).items() 
                     if not k.startswith('x-amz-agentcore-memory-')}
    
    result = {
        'original_keys': set(original_meta.keys()),
        'restored_keys': set(restored_meta.keys()),
        'matching_keys': set(),
        'missing_keys': set(),
        'extra_keys': set(),
        'value_mismatches': {}
    }
    
    result['missing_keys'] = result['original_keys'] - result['restored_keys']
    result['extra_keys'] = result['restored_keys'] - result['original_keys']
    
    for key in result['original_keys'] & result['restored_keys']:
        if original_meta[key] == restored_meta[key]:
            result['matching_keys'].add(key)
        else:
            result['value_mismatches'][key] = {
                'original': original_meta[key],
                'restored': restored_meta[key]
            }
    
    return result


def main():
    parser = argparse.ArgumentParser(
        description='Verify metadata preservation between original and restored memory'
    )
    parser.add_argument(
        '--original-memory-id',
        required=True,
        help='The original AgentCore Memory ID'
    )
    parser.add_argument(
        '--restored-memory-id',
        required=True,
        help='The restored AgentCore Memory ID'
    )
    parser.add_argument(
        '--region',
        default='us-east-1',
        help='AWS region (default: us-east-1)'
    )
    parser.add_argument(
        '--search-query',
        default='wireless devices preference',
        help='Search query to find matching records'
    )
    parser.add_argument(
        '--num-records',
        type=int,
        default=3,
        help='Number of records to compare (default: 3)'
    )
    
    args = parser.parse_args()
    
    config = Config(
        region_name=args.region,
        retries={'max_attempts': 3, 'mode': 'adaptive'}
    )
    data_client = boto3.client('bedrock-agentcore', config=config)
    
    print("=" * 70)
    print("  METADATA PRESERVATION VERIFICATION")
    print("=" * 70)
    print(f"Original Memory ID: {args.original_memory_id}")
    print(f"Restored Memory ID: {args.restored_memory_id}")
    print(f"Search Query: {args.search_query}")
    print(f"Region: {args.region}")
    print()
    
    # Search for records in original memory
    print("Searching original memory...")
    original_results = search_memory(
        data_client, 
        args.original_memory_id, 
        args.search_query,
        args.num_records
    )
    
    if not original_results:
        print("No records found in original memory. Trying list instead...")
        original_records = get_memory_records(data_client, args.original_memory_id, args.num_records)
        original_results = [{'memoryRecord': r} for r in original_records]
    
    print(f"Found {len(original_results)} records in original memory")
    print()
    
    # Search for same records in restored memory
    print("Searching restored memory...")
    restored_results = search_memory(
        data_client, 
        args.restored_memory_id, 
        args.search_query,
        args.num_records
    )
    
    if not restored_results:
        print("No records found in restored memory. Trying list instead...")
        restored_records = get_memory_records(data_client, args.restored_memory_id, args.num_records)
        restored_results = [{'memoryRecord': r} for r in restored_records]
    
    print(f"Found {len(restored_results)} records in restored memory")
    print()
    
    # Display and compare records
    all_passed = True
    
    for i in range(min(len(original_results), len(restored_results), args.num_records)):
        original_record = original_results[i].get('memoryRecord', original_results[i])
        restored_record = restored_results[i].get('memoryRecord', restored_results[i])
        
        print(f"\n{'#' * 70}")
        print(f"  RECORD COMPARISON #{i + 1}")
        print(f"{'#' * 70}\n")
        
        print(format_record(original_record, "ORIGINAL MEMORY RECORD"))
        print(format_record(restored_record, "RESTORED MEMORY RECORD"))
        
        # Compare metadata
        comparison = compare_metadata(original_record, restored_record)
        
        print("-" * 70)
        print("  METADATA COMPARISON")
        print("-" * 70)
        print(f"Original metadata keys: {sorted(comparison['original_keys'])}")
        print(f"Restored metadata keys: {sorted(comparison['restored_keys'])}")
        print()
        print(f"✓ Matching keys: {sorted(comparison['matching_keys'])}")
        
        if comparison['missing_keys']:
            print(f"✗ Missing in restored: {sorted(comparison['missing_keys'])}")
            all_passed = False
        
        if comparison['extra_keys']:
            print(f"+ Extra in restored: {sorted(comparison['extra_keys'])}")
        
        if comparison['value_mismatches']:
            print("✗ Value mismatches:")
            for key, vals in comparison['value_mismatches'].items():
                print(f"  {key}:")
                print(f"    Original: {vals['original']}")
                print(f"    Restored: {vals['restored']}")
            all_passed = False
        
        # Overall status for this record
        if comparison['matching_keys'] == comparison['original_keys'] and not comparison['value_mismatches']:
            print("\n✓ METADATA FULLY PRESERVED")
        elif comparison['matching_keys']:
            print(f"\n⚠ PARTIAL METADATA PRESERVED ({len(comparison['matching_keys'])}/{len(comparison['original_keys'])} keys)")
            all_passed = False
        else:
            print("\n✗ METADATA NOT PRESERVED")
            all_passed = False
    
    # Final summary
    print()
    print("=" * 70)
    print("  VERIFICATION SUMMARY")
    print("=" * 70)
    
    if all_passed:
        print("✓ ALL METADATA PRESERVED SUCCESSFULLY")
        print("\nThe backup/restore process correctly preserves custom metadata.")
    else:
        print("⚠ SOME METADATA DIFFERENCES DETECTED")
        print("\nReview the comparisons above for details.")
    
    return 0 if all_passed else 1


if __name__ == '__main__':
    exit(main())

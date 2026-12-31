#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Configure Memory with Indexed Keys and Metadata Schemas

This script updates an AgentCore Memory to support custom metadata preservation:
1. Adds indexed keys at the memory level (makes metadata filterable)
2. Adds metadata schemas to each strategy (allows metadata to pass through with memoryStrategyId)

Key Concept:
- Without metadata schema: BatchCreateMemoryRecords with memoryStrategyId filters out 
  any metadata keys not defined in the strategy's schema
- With metadata schema (STRICTLY_CONSISTENT): Metadata values pass through unchanged,
  enabling metadata preservation during restore while maintaining strategy association

Usage:
    python scripts/configure_metadata_schema.py --memory-id <MEMORY_ID> [--region us-east-1] [--dry-run]
"""

import argparse
import json
import logging

import boto3
import requests
from botocore.config import Config
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Define the indexed keys to add at the memory level
# These keys will be filterable in queries
INDEXED_KEYS = [
    {"key": "custom-source", "type": "STRING"},
    {"key": "custom-priority", "type": "STRING"},
    {"key": "custom-language", "type": "STRING"},
    {"key": "custom-department", "type": "STRING"},
    {"key": "custom-category", "type": "STRING"},
    {"key": "custom-channel", "type": "STRING"},
    {"key": "custom-tags", "type": "STRINGLIST"},
]

# Define the metadata schema entries for strategies
# IMPORTANT: Maximum 3 STRICTLY_CONSISTENT keys per strategy
# Using STRICTLY_CONSISTENT means values pass through unchanged (no LLM extraction)
# The remaining keys use LLM_INFERRED but with strict validation to minimize changes
def get_metadata_schema():
    """
    Build metadata schema entries for strategies.
    
    Per AWS docs, maximum 3 STRICTLY_CONSISTENT keys per strategy.
    We use STRICTLY_CONSISTENT for the most important metadata fields,
    and LLM_INFERRED with validation for the rest.
    """
    return [
        # STRICTLY_CONSISTENT keys (max 3) - values pass through exactly as provided
        {
            "key": "custom-source",
            "type": "STRING",
            "extractionType": "STRICTLY_CONSISTENT"
        },
        {
            "key": "custom-priority",
            "type": "STRING",
            "extractionType": "STRICTLY_CONSISTENT"
        },
        {
            "key": "custom-language",
            "type": "STRING",
            "extractionType": "STRICTLY_CONSISTENT"
        },
        # LLM_INFERRED keys - these will be extracted/passed through by LLM
        # Use clear definitions so LLM preserves values during restore
        {
            "key": "custom-department",
            "type": "STRING",
            "extractionType": "LLM_INFERRED",
            "extractionConfig": {
                "llmExtractionConfig": {
                    "definition": "Department or team identifier. Use exactly as provided in source metadata.",
                    "llmExtractionInstruction": "LATEST_VALUE"
                }
            }
        },
        {
            "key": "custom-category",
            "type": "STRING",
            "extractionType": "LLM_INFERRED",
            "extractionConfig": {
                "llmExtractionConfig": {
                    "definition": "Category classification. Use exactly as provided in source metadata.",
                    "llmExtractionInstruction": "LATEST_VALUE"
                }
            }
        },
        {
            "key": "custom-channel",
            "type": "STRING",
            "extractionType": "LLM_INFERRED",
            "extractionConfig": {
                "llmExtractionConfig": {
                    "definition": "Communication channel identifier. Use exactly as provided in source metadata.",
                    "llmExtractionInstruction": "LATEST_VALUE"
                }
            }
        },
        {
            "key": "custom-tags",
            "type": "STRINGLIST",
            "extractionType": "LLM_INFERRED",
            "extractionConfig": {
                "llmExtractionConfig": {
                    "definition": "Tags for categorization. Preserve all tags exactly as provided.",
                    "llmExtractionInstruction": "LATEST_VALUE"
                }
            }
        },
    ]


def call_update_memory_api(memory_id: str, payload: dict, region: str) -> dict:
    """
    Make direct API call to UpdateMemory with SigV4 signing.
    
    Sent directly so it also works with older boto3 versions that don't
    recognize addIndexedKeys or memoryRecordSchema in update_memory.
    """
    import uuid
    
    session = boto3.Session()
    credentials = session.get_credentials()
    frozen_credentials = credentials.get_frozen_credentials()
    
    # Control plane endpoint
    endpoint = f"https://bedrock-agentcore-control.{region}.amazonaws.com"
    url = f"{endpoint}/memories/{memory_id}/update"
    
    # Add clientToken if not present
    if 'clientToken' not in payload:
        payload['clientToken'] = str(uuid.uuid4())
    
    payload_json = json.dumps(payload)
    payload_bytes = payload_json.encode('utf-8')
    
    aws_request = AWSRequest(
        method='PUT',
        url=url,
        data=payload_bytes,
        headers={
            'Content-Type': 'application/json',
            'Host': f"bedrock-agentcore-control.{region}.amazonaws.com"
        }
    )
    
    # Sign with bedrock-agentcore service name (not bedrock-agentcore-control)
    SigV4Auth(frozen_credentials, 'bedrock-agentcore', region).add_auth(aws_request)
    
    try:
        response = requests.put(
            url,
            data=payload_bytes,
            headers=dict(aws_request.headers),
            timeout=60
        )
        response.raise_for_status()
        return response.json()
        
    except requests.exceptions.HTTPError as e:
        error_body = e.response.text if e.response else ''
        status_code = e.response.status_code if e.response else 'unknown'
        logger.error(f"HTTP Error {status_code}: {error_body}")
        raise Exception(f"UpdateMemory API error ({status_code}): {error_body}")


def wait_for_memory_active(client, memory_id: str, max_wait_seconds: int = 120) -> bool:
    """Wait for memory to be in ACTIVE state."""
    import time
    
    wait_interval = 10
    total_waited = 0
    
    while total_waited < max_wait_seconds:
        response = client.get_memory(memoryId=memory_id)
        status = response.get('memory', {}).get('status')
        
        if status == 'ACTIVE':
            return True
        elif status == 'FAILED':
            logger.error(f"Memory is in FAILED state")
            return False
        
        logger.info(f"Memory status: {status}. Waiting {wait_interval}s...")
        time.sleep(wait_interval)
        total_waited += wait_interval
    
    logger.error(f"Timed out waiting for memory to become ACTIVE")
    return False


def get_current_memory_config(client, memory_id: str) -> dict:
    """Get current memory configuration."""
    response = client.get_memory(memoryId=memory_id)
    return response.get('memory', {})


def add_indexed_keys(memory_id: str, region: str, dry_run: bool = False) -> bool:
    """Add indexed keys to the memory using direct API call."""
    logger.info(f"Adding {len(INDEXED_KEYS)} indexed keys to memory...")
    
    if dry_run:
        logger.info("DRY RUN - Would add indexed keys:")
        for key in INDEXED_KEYS:
            logger.info(f"  {key['key']} ({key['type']})")
        return True
    
    try:
        payload = {
            "addIndexedKeys": INDEXED_KEYS
        }
        
        result = call_update_memory_api(memory_id, payload, region)
        
        # Verify keys were added
        memory = result.get('memory', {})
        indexed_keys = memory.get('indexedKeys', [])
        logger.info(f"✓ Indexed keys added successfully. Total indexed keys: {len(indexed_keys)}")
        return True
        
    except Exception as e:
        error_str = str(e)
        if "already exists" in error_str.lower() or "duplicate" in error_str.lower():
            logger.info("Some indexed keys already exist (this is fine)")
            return True
        logger.error(f"Failed to add indexed keys: {e}")
        return False


def update_strategy_metadata_schema(
    memory_id: str, 
    strategy_id: str, 
    strategy_name: str,
    region: str,
    dry_run: bool = False
) -> bool:
    """Update a strategy with metadata schema using direct API call."""
    logger.info(f"Updating metadata schema for strategy: {strategy_name} ({strategy_id})")
    
    metadata_schema = get_metadata_schema()
    
    if dry_run:
        logger.info("DRY RUN - Would add metadata schema entries:")
        for entry in metadata_schema:
            logger.info(f"  {entry['key']} ({entry['type']}) - {entry['extractionType']}")
        return True
    
    try:
        payload = {
            "memoryStrategies": {
                "modifyMemoryStrategies": [
                    {
                        "memoryStrategyId": strategy_id,
                        "memoryRecordSchema": {
                            "metadataSchema": metadata_schema
                        }
                    }
                ]
            }
        }
        
        result = call_update_memory_api(memory_id, payload, region)
        logger.info(f"✓ Metadata schema updated for {strategy_name}")
        return True
        
    except Exception as e:
        logger.error(f"Failed to update strategy {strategy_name}: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(
        description='Configure memory with indexed keys and metadata schemas'
    )
    parser.add_argument(
        '--memory-id',
        required=True,
        help='The AgentCore Memory ID'
    )
    parser.add_argument(
        '--region',
        default='us-east-1',
        help='AWS region (default: us-east-1)'
    )
    parser.add_argument(
        '--dry-run',
        action='store_true',
        help='Show what would be done without making changes'
    )
    
    args = parser.parse_args()
    
    config = Config(
        region_name=args.region,
        retries={'max_attempts': 3, 'mode': 'adaptive'}
    )
    client = boto3.client('bedrock-agentcore-control', config=config)
    
    print("=" * 60)
    print("AgentCore Memory Metadata Schema Configuration")
    print("=" * 60)
    print(f"Memory ID: {args.memory_id}")
    print(f"Region: {args.region}")
    print(f"Dry Run: {args.dry_run}")
    print()
    
    # Get current configuration
    print("Fetching current memory configuration...")
    memory_config = get_current_memory_config(client, args.memory_id)
    
    # Check if memory is in transitional state and wait if needed
    memory_status = memory_config.get('status', 'UNKNOWN')
    if memory_status != 'ACTIVE':
        print(f"Memory is in {memory_status} state. Waiting for ACTIVE...")
        if not wait_for_memory_active(client, args.memory_id, max_wait_seconds=300):
            print("✗ Memory did not become ACTIVE in time")
            return 1
        # Refresh memory config after waiting
        memory_config = get_current_memory_config(client, args.memory_id)
    
    current_indexed_keys = memory_config.get('indexedKeys', [])
    strategies = memory_config.get('strategies', [])
    
    print(f"Current indexed keys: {len(current_indexed_keys)}")
    for key in current_indexed_keys:
        print(f"  - {key.get('key')} ({key.get('type')})")
    
    print(f"\nStrategies: {len(strategies)}")
    for strategy in strategies:
        print(f"  - {strategy.get('name')} ({strategy.get('strategyId')})")
    print()
    
    # Step 1: Add indexed keys
    print("-" * 60)
    print("Step 1: Adding Indexed Keys")
    print("-" * 60)
    
    if not add_indexed_keys(args.memory_id, args.region, args.dry_run):
        print("\n✗ Failed to add indexed keys")
        return 1
    
    # Wait for memory to become ACTIVE before updating strategies
    if not args.dry_run:
        print("\nWaiting for memory to become ACTIVE after indexed keys update...")
        if not wait_for_memory_active(client, args.memory_id, max_wait_seconds=300):
            print("✗ Memory did not become ACTIVE in time")
            return 1
    
    # Step 2: Update each strategy with metadata schema
    print()
    print("-" * 60)
    print("Step 2: Updating Strategy Metadata Schemas")
    print("-" * 60)
    
    success_count = 0
    for i, strategy in enumerate(strategies):
        strategy_id = strategy.get('strategyId')
        strategy_name = strategy.get('name')
        
        if update_strategy_metadata_schema(
            args.memory_id, strategy_id, strategy_name, args.region, args.dry_run
        ):
            success_count += 1
        
        # Wait for memory to become ACTIVE before next update (if not last strategy)
        if not args.dry_run and i < len(strategies) - 1:
            print("Waiting for memory to become ACTIVE before next strategy update...")
            if not wait_for_memory_active(client, args.memory_id, max_wait_seconds=300):
                print("✗ Memory did not become ACTIVE in time")
                return 1
        print()
    
    # Summary
    print("=" * 60)
    print("Configuration Summary")
    print("=" * 60)
    
    if args.dry_run:
        print("DRY RUN completed. No changes were made.")
        print("\nTo apply changes, run without --dry-run flag.")
    else:
        print(f"Indexed keys added: {len(INDEXED_KEYS)}")
        print(f"Strategies updated: {success_count}/{len(strategies)}")
        
        if success_count == len(strategies):
            print("\n✓ All configurations applied successfully!")
            print("\nNext steps:")
            print("1. Create records with memoryStrategyId and metadata from your application;")
            print("   metadata keys defined in the schema are kept on those records")
            print("   (scripts/create_memory_records.py loads the sample records without metadata)")
            print("2. Back up and restore; the restore Lambda keeps the metadata as-is")
            print("3. Check the result with scripts/verify_metadata_preservation.py")
        else:
            print("\n⚠ Some configurations failed. Check errors above.")
            return 1
    
    return 0


if __name__ == '__main__':
    exit(main())

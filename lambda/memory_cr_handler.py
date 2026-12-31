#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Custom Resource Lambda Handler for AgentCore Memory

Handles Create, Update, and Delete lifecycle events for AgentCore Memory resources.

Uses bedrock-agentcore-control client for memory management (create, update, delete).
"""

import json
import logging
import boto3
from botocore.config import Config

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def handler(event, context):
    """
    CloudFormation Custom Resource handler for AgentCore Memory.
    """
    logger.info(f"Received event: {json.dumps(event)}")
    
    request_type = event.get('RequestType')
    properties = event.get('ResourceProperties', {})
    
    # Extract properties
    memory_name = properties.get('MemoryName')
    description = properties.get('Description', '')
    event_expiry_duration = int(properties.get('EventExpiryDuration', 30))
    region = properties.get('Region')
    memory_strategies_json = properties.get('MemoryStrategies', '[]')
    
    # Parse memory strategies
    try:
        memory_strategies = json.loads(memory_strategies_json)
    except json.JSONDecodeError:
        memory_strategies = []
    
    # Create boto3 client for control plane operations
    config = Config(
        region_name=region,
        retries={'max_attempts': 3, 'mode': 'adaptive'}
    )
    # Use bedrock-agentcore-control for memory CRUD operations
    client = boto3.client('bedrock-agentcore-control', config=config)
    
    try:
        if request_type == 'Create':
            return handle_create(client, memory_name, description, event_expiry_duration, memory_strategies)
        elif request_type == 'Update':
            old_memory_id = event.get('PhysicalResourceId')
            return handle_update(client, old_memory_id, memory_name, description, event_expiry_duration, memory_strategies)
        elif request_type == 'Delete':
            memory_id = event.get('PhysicalResourceId')
            return handle_delete(client, memory_id)
        else:
            raise ValueError(f"Unknown request type: {request_type}")
            
    except Exception as e:
        logger.error(f"Error handling {request_type}: {str(e)}")
        raise


def find_existing_memory(client, memory_name):
    """Find an existing memory by name prefix."""
    logger.info(f"Looking for existing memory with name prefix: {memory_name}")
    
    try:
        paginator = client.get_paginator('list_memories')
        for page in paginator.paginate():
            for memory in page.get('memories', []):
                memory_id = memory.get('id', '')
                # Memory ID format: {name}-{random_suffix}
                if memory_id.startswith(f"{memory_name}-"):
                    logger.info(f"Found existing memory: {memory_id}")
                    # Get full memory details
                    response = client.get_memory(memoryId=memory_id)
                    return response.get('memory')
    except Exception as e:
        logger.warning(f"Error searching for existing memory: {str(e)}")
    
    return None


def handle_create(client, memory_name, description, event_expiry_duration, memory_strategies):
    """Create a new AgentCore Memory or reuse existing one."""
    logger.info(f"Creating memory: {memory_name}")
    
    # First, check if a memory with this name already exists
    existing_memory = find_existing_memory(client, memory_name)
    if existing_memory:
        memory_id = existing_memory['id']
        logger.info(f"Reusing existing memory: {memory_id}")
        return {
            'PhysicalResourceId': memory_id,
            'Data': {
                'MemoryId': memory_id,
                'MemoryName': memory_name,
                'MemoryArn': existing_memory.get('arn', '')
            }
        }
    
    # Build memory strategies configuration using tagged union format
    # Each strategy must be wrapped in its type key, with 'name' as required field inside
    strategies_config = []
    for strategy in memory_strategies:
        strategy_type = strategy.get('type')
        strategy_name = strategy.get('name', strategy_type)  # Use type as default name
        
        # Tagged union format: each strategy is a dict with a single key (the strategy type)
        # Inside that key, 'name' is required
        if strategy_type == 'userPreferenceMemoryStrategy':
            strategies_config.append({
                'userPreferenceMemoryStrategy': {
                    'name': strategy_name
                }
            })
        elif strategy_type == 'semanticMemoryStrategy':
            strategies_config.append({
                'semanticMemoryStrategy': {
                    'name': strategy_name
                }
            })
        elif strategy_type == 'summaryMemoryStrategy':
            strategies_config.append({
                'summaryMemoryStrategy': {
                    'name': strategy_name
                }
            })
        elif strategy_type == 'episodicMemoryStrategy':
            strategies_config.append({
                'episodicMemoryStrategy': {
                    'name': strategy_name
                }
            })
    
    # Create memory
    create_params = {
        'name': memory_name,
        'description': description,
        'eventExpiryDuration': event_expiry_duration,
    }
    
    if strategies_config:
        create_params['memoryStrategies'] = strategies_config
    
    logger.info(f"Create params: {json.dumps(create_params, default=str)}")
    
    response = client.create_memory(**create_params)
    
    # Response structure: {'memory': {'id': '...', 'name': '...', ...}}
    memory = response['memory']
    memory_id = memory['id']
    
    logger.info(f"Created memory with ID: {memory_id}")
    
    return {
        'PhysicalResourceId': memory_id,
        'Data': {
            'MemoryId': memory_id,
            'MemoryName': memory_name,
            'MemoryArn': memory.get('arn', '')
        }
    }


def handle_update(client, old_memory_id, memory_name, description, event_expiry_duration, memory_strategies):
    """Update an existing AgentCore Memory."""
    logger.info(f"Updating memory: {old_memory_id}")
    
    # For simplicity, we update the existing memory
    # Note: Some properties may not be updatable - in that case, we'd need to delete and recreate
    
    try:
        update_params = {
            'memoryId': old_memory_id,
            'description': description,
        }
        
        response = client.update_memory(**update_params)
        logger.info(f"Updated memory: {old_memory_id}")
        
        return {
            'PhysicalResourceId': old_memory_id,
            'Data': {
                'MemoryId': old_memory_id,
                'MemoryName': memory_name
            }
        }
    except Exception as e:
        logger.warning(f"Update failed, memory may not support updates: {str(e)}")
        # Return existing ID if update fails
        return {
            'PhysicalResourceId': old_memory_id,
            'Data': {
                'MemoryId': old_memory_id,
                'MemoryName': memory_name
            }
        }


def handle_delete(client, memory_id):
    """Delete an AgentCore Memory."""
    logger.info(f"Deleting memory: {memory_id}")
    
    if not memory_id or memory_id.startswith('FAILED'):
        logger.info("No valid memory ID to delete, skipping")
        return {
            'PhysicalResourceId': memory_id
        }
    
    try:
        client.delete_memory(memoryId=memory_id)
        logger.info(f"Deleted memory: {memory_id}")
    except client.exceptions.ResourceNotFoundException:
        logger.info(f"Memory {memory_id} not found, may have been already deleted")
    except Exception as e:
        logger.warning(f"Error deleting memory: {str(e)}")
        # Don't fail on delete errors to allow stack deletion
    
    return {
        'PhysicalResourceId': memory_id
    }

<!-- Copyright (c) 2026 Amazon.com and Affiliates. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# Backup & Restore Technical Documentation

This document provides detailed technical documentation for the AgentCore Memory backup and restore processes, including API specifications, process flows, and sample requests/responses.

## Table of Contents

- [API Overview](#api-overview)
- [Backup Process Flow](#backup-process-flow)
- [Restore Process Flow](#restore-process-flow)
- [API Reference](#api-reference)
  - [GetMemory](#1-getmemory-control-plane)
  - [ListMemoryRecords](#2-listmemoryrecords-data-plane)
  - [BatchCreateMemoryRecords](#3-batchcreatememoryrecords-data-plane)
  - [UpdateMemory](#4-updatememory-control-plane)
- [Snapshot Format](#snapshot-format)
- [Custom Metadata Preservation](#custom-metadata-preservation)

---

## API Overview

| Operation | API | Service | Purpose |
|-----------|-----|---------|---------|
| **Backup** | `GetMemory` | Control Plane | Get memory configuration and strategies |
| **Backup** | `ListMemoryRecords` | Data Plane | Paginate through all records |
| **Restore** | `GetMemory` | Control Plane | Get target memory strategies |
| **Restore** | `BatchCreateMemoryRecords` | Data Plane | Create records in batches |
| **Setup** | `UpdateMemory` | Control Plane | Add indexed keys to memory |
| **Setup** | `UpdateMemory` (`modifyMemoryStrategies`) | Control Plane | Add metadata schemas to strategies |
| **Seeding** | `BatchCreateMemoryRecords` | Data Plane | Seed the sample records (loaded without metadata) |

---

## Backup Process Flow

```
┌─────────────────────────────────────────────────────────────────────┐
│                        BACKUP PROCESS                               │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  1. GetMemory                                                       │
│     └─> Retrieve memory config (strategies, namespaces)             │
│                                                                     │
│  2. ListMemoryRecords (paginated, per strategy)                     │
│     └─> Export all records with metadata                            │
│     └─> Group records by namespace                                  │
│                                                                     │
│  3. Create Shards (1000 records each)                               │
│     └─> Compute SHA256 checksum per shard                           │
│     └─> Upload to S3: records/{strategy_id}/{namespace}/shard_N.json│
│                                                                     │
│  4. Create Manifest                                                 │
│     └─> Record checksums, counts, strategy configs                  │
│     └─> Upload to S3: manifest.json                                 │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Backup Steps Explained

1. **GetMemory**: Retrieves the source memory configuration including all strategies, namespace templates, and metadata schemas.

2. **ListMemoryRecords**: Iterates through all records using pagination (100 records per page). Records are grouped by strategy and namespace for organized storage.

3. **Create Shards**: Records are split into shard files (max 1000 records each) to handle large datasets efficiently. Each shard includes a SHA256 checksum for integrity validation.

4. **Create Manifest**: A manifest.json file is created containing metadata about the snapshot, checksums for all shards, and strategy configurations needed for restore.

---

## Restore Process Flow

```
┌─────────────────────────────────────────────────────────────────────┐
│                        RESTORE PROCESS                              │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  1. Load Manifest from S3                                           │
│     └─> Validate manifest checksum                                  │
│                                                                     │
│  2. Validate Snapshot (optional)                                    │
│     └─> Download each shard, verify checksums                       │
│     └─> Verify record counts match manifest                         │
│                                                                     │
│  3. GetMemory (target)                                              │
│     └─> Get target memory strategies                                │
│     └─> Build source->target strategy ID mapping                    │
│                                                                     │
│  4. For each shard:                                                 │
│     └─> Download shard from S3                                      │
│     └─> Separate records by metadata presence                       │
│     └─> Records WITHOUT metadata:                                   │
│         └─> BatchCreateMemoryRecords WITH memoryStrategyId          │
│         └─> Strategy association maintained                         │
│     └─> Records WITH metadata:                                      │
│         └─> Direct API call WITHOUT memoryStrategyId                │
│         └─> Metadata preserved as-is                                │
│                                                                     │
│  5. Verify Restore (optional)                                       │
│     └─> ListMemoryRecords on target                                 │
│     └─> Compare counts with manifest                                │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Restore Steps Explained

1. **Load Manifest**: Downloads and validates the manifest.json file from S3, verifying its checksum to ensure integrity.

2. **Validate Snapshot**: Optionally downloads all shard files and verifies their checksums against the manifest to ensure no corruption.

3. **GetMemory (target)**: Retrieves the target memory configuration to get strategy IDs. Maps source strategy IDs to target strategy IDs (by name or type).

4. **Restore Shards**: For each shard, the restore handler uses a two-path approach:
   - **Records WITHOUT user metadata**: Uses boto3 SDK with `memoryStrategyId` for proper strategy association
   - **Records WITH user metadata**: Uses direct API call **without** `memoryStrategyId` to preserve metadata as-is (per AWS docs: "Without memoryStrategyId, the service stores all metadata keys as-is")

5. **Verify Restore**: Optionally counts records in the target memory and compares with the manifest to ensure all records were restored.

---

## API Reference

### 1. GetMemory (Control Plane)

**Purpose**: Retrieve memory configuration including strategies, indexed keys, and metadata schemas.

**Used In**: Backup (get source config), Restore (get target strategies)

**Service**: `bedrock-agentcore-control`

#### Request

```python
response = control_client.get_memory(
    memoryId='agentcore_memory-EXAMPLE123'
)
```

#### Response

```json
{
    "memory": {
        "arn": "arn:aws:bedrock-agentcore:us-east-1:123456789012:memory/agentcore_memory-EXAMPLE123",
        "id": "agentcore_memory-EXAMPLE123",
        "name": "agentcore_memory",
        "description": "AgentCore Memory for backup/restore testing",
        "status": "ACTIVE",
        "eventExpiryDuration": 30,
        "strategies": [
            {
                "strategyId": "UserPreferenceExtractor-EXAMPLEUP1",
                "name": "UserPreferenceExtractor",
                "type": "USER_PREFERENCE",
                "namespaceTemplates": ["/users/{actorId}/preferences/"],
                "metadataSchema": [
                    {"key": "custom-source", "type": "STRING", "extractionType": "STRICTLY_CONSISTENT"},
                    {"key": "custom-priority", "type": "STRING", "extractionType": "STRICTLY_CONSISTENT"}
                ]
            },
            {
                "strategyId": "SemanticFactExtractor-EXAMPLESF1",
                "name": "SemanticFactExtractor",
                "type": "SEMANTIC",
                "namespaceTemplates": ["/actors/{actorId}/facts/"],
                "metadataSchema": [
                    {"key": "custom-source", "type": "STRING", "extractionType": "STRICTLY_CONSISTENT"},
                    {"key": "custom-priority", "type": "STRING", "extractionType": "STRICTLY_CONSISTENT"}
                ]
            }
        ],
        "indexedKeys": [
            {"key": "custom-source", "type": "STRING"},
            {"key": "custom-priority", "type": "STRING"},
            {"key": "custom-language", "type": "STRING"},
            {"key": "custom-department", "type": "STRING"},
            {"key": "custom-category", "type": "STRING"},
            {"key": "custom-channel", "type": "STRING"},
            {"key": "custom-tags", "type": "STRINGLIST"}
        ],
        "createdAt": "2026-09-26T03:36:34.446000+00:00",
        "updatedAt": "2026-10-01T06:06:22.867000+00:00"
    }
}
```

---

### 2. ListMemoryRecords (Data Plane)

**Purpose**: Paginate through all memory records for backup. Supports filtering by strategy and namespace.

**Used In**: Backup (export all records), Verification (count records)

**Service**: `bedrock-agentcore`

#### Request

```python
response = data_client.list_memory_records(
    memoryId='agentcore_memory-EXAMPLE123',
    memoryStrategyId='UserPreferenceExtractor-EXAMPLEUP1',  # Optional: filter by strategy
    namespace='/',                                          # Root namespace for all
    maxResults=100                                          # Max 100 per page
)

# Pagination
if 'nextToken' in response:
    next_response = data_client.list_memory_records(
        memoryId='agentcore_memory-EXAMPLE123',
        namespace='/',
        maxResults=100,
        nextToken=response['nextToken']
    )
```

#### Response

```json
{
    "memoryRecordSummaries": [
        {
            "memoryRecordId": "mr-abc123def456",
            "content": {
                "text": "The user prefers wireless devices over wired devices."
            },
            "metadata": {
                "custom-source": {"stringValue": "sample-import"},
                "custom-priority": {"stringValue": "high"},
                "custom-language": {"stringValue": "en-US"},
                "custom-department": {"stringValue": "engineering"},
                "custom-category": {"stringValue": "hardware"},
                "custom-channel": {"stringValue": "batch-import"},
                "custom-tags": {"stringListValue": ["wireless", "preference"]}
            },
            "namespaces": ["/users/user-12345/preferences/"],
            "createdAt": "2026-10-01T08:30:00.000000+00:00",
            "score": 0.95
        },
        {
            "memoryRecordId": "mr-xyz789ghi012",
            "content": {
                "text": "IT policy requires MacOS for development machines."
            },
            "metadata": {
                "custom-source": {"stringValue": "policy-import"},
                "custom-priority": {"stringValue": "high"},
                "custom-language": {"stringValue": "en-US"},
                "custom-department": {"stringValue": "IT"},
                "custom-category": {"stringValue": "policy"},
                "custom-channel": {"stringValue": "batch-import"},
                "custom-tags": {"stringListValue": ["macos", "policy"]}
            },
            "namespaces": ["/actors/user-12345/facts/"],
            "createdAt": "2026-10-01T08:31:00.000000+00:00",
            "score": 0.92
        }
    ],
    "nextToken": "eyJsYXN0RXZhbHVhdGVkS2V5Ijp7InBrIjoiTUVNT1JZIy4uLiIsInNrIjoiUkVDT1JEIy4uLiJ9fQ=="
}
```

---

### 3. BatchCreateMemoryRecords (Data Plane)

**Purpose**: Create multiple memory records in a single API call (max 100 per batch). Each record can carry a `memoryStrategyId` and custom `metadata`. Whether a record has a `memoryStrategyId` changes how its metadata is stored (see Important Notes).

**Used In**: Restore (recreate records), Seeding (`scripts/create_memory_records.py`, which loads the sample records **without** metadata)

**Service**: `bedrock-agentcore`

#### Request: records without user metadata (boto3, with `memoryStrategyId`)

The restore handler uses this form for records that have no user metadata, so they stay associated with the target strategy. `scripts/create_memory_records.py` uses the same form to seed the sample records.

```python
import uuid
from datetime import datetime, timezone

response = data_client.batch_create_memory_records(
    memoryId='agentcore_memory_restored-abc123',
    records=[
        {
            'content': {
                'text': 'The user prefers wireless devices over wired devices.'
            },
            'namespaces': ['/users/user-12345/preferences/'],
            'memoryStrategyId': 'UserPreferenceExtractor-newId123',
            'requestIdentifier': 'restore-mr-abc123def456',
            'timestamp': datetime.now(timezone.utc)
        }
    ],
    clientToken=str(uuid.uuid4())  # Idempotency token
)
```

#### Request: records with user metadata (SigV4 HTTP request, without `memoryStrategyId`)

The restore handler sends records that have user metadata in a direct, SigV4-signed request and leaves out `memoryStrategyId`, so the service stores every metadata key as-is. See `_call_batch_create_api` in `lambda/restore_handler.py`.

```python
url = f"https://bedrock-agentcore.{region}.amazonaws.com/memories/{memory_id}/memoryRecords/batchCreate"

payload = {
    "records": [
        {
            "requestIdentifier": "restore-meta-mr-xyz789ghi012",
            "content": {"text": "IT policy requires MacOS for development machines."},
            "namespaces": ["/actors/user-12345/facts/"],
            "timestamp": 1727771460.0,  # Epoch seconds, from the record's original createdAt
            "metadata": {
                "custom-source": {"stringValue": "policy-import"},
                "custom-priority": {"stringValue": "high"},
                "custom-language": {"stringValue": "en-US"},
                "custom-tags": {"stringListValue": ["macos", "policy"]}
            }
            # No memoryStrategyId: all metadata keys are stored as-is
        }
    ],
    "clientToken": str(uuid.uuid4())
}

# POST the JSON payload, signed with SigV4 (service name 'bedrock-agentcore')
```

#### Response (Success)

```json
{
    "successfulRecords": [
        {
            "memoryRecordId": "mr-newrecord-001",
            "requestIdentifier": "restore-mr-abc123def456"
        },
        {
            "memoryRecordId": "mr-newrecord-002",
            "requestIdentifier": "restore-meta-mr-xyz789ghi012"
        }
    ],
    "failedRecords": []
}
```

#### Response (Partial Failure)

```json
{
    "successfulRecords": [
        {
            "memoryRecordId": "mr-newrecord-001",
            "requestIdentifier": "restore-mr-abc123def456"
        }
    ],
    "failedRecords": [
        {
            "requestIdentifier": "restore-meta-mr-xyz789ghi012",
            "errorCode": "ValidationException",
            "errorMessage": "Invalid namespace format"
        }
    ]
}
```

#### Important Notes

- **Max 100 records per batch**: Split larger sets into multiple calls
- **With `memoryStrategyId`**: The service keeps only the metadata keys defined in that strategy's metadata schema and filters out the rest
- **Without `memoryStrategyId`**: The service stores all metadata keys as-is, but the record is not associated with a strategy (see [Important Limitations](#important-limitations))
- **Metadata value format**: Must use typed format (`stringValue`, `stringListValue`, etc.)
- **clientToken**: Use for idempotency to prevent duplicate records on retry
- **SDK support**: Recent boto3 versions accept `metadata` in `batch_create_memory_records`. Older versions, such as the one bundled with a Lambda runtime, may not, which is why the restore handler sends metadata records as a direct HTTP request.

---

### 4. UpdateMemory (Control Plane)

**Purpose**: One-time setup for metadata preservation. The same API does both steps:
1. Add indexed keys at the memory level (makes metadata filterable)
2. Add a metadata schema to each strategy, through `memoryStrategies.modifyMemoryStrategies`

There is no separate API for updating a strategy.

**Used In**: `scripts/configure_metadata_schema.py`

**Service**: `bedrock-agentcore-control` endpoint, `PUT /memories/{memoryId}/update`, sent as a SigV4-signed HTTP request (signing name `bedrock-agentcore`)

> **Note**: Recent boto3 versions support `addIndexedKeys` and `memoryRecordSchema` in `update_memory`. The script sends the request directly so that it also works with older boto3 versions that don't.

#### Request: add indexed keys

```python
import json
import uuid

import boto3
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest

region = 'us-east-1'
url = f"https://bedrock-agentcore-control.{region}.amazonaws.com/memories/{memory_id}/update"

payload = {
    "addIndexedKeys": [
        {"key": "custom-source", "type": "STRING"},
        {"key": "custom-priority", "type": "STRING"},
        {"key": "custom-language", "type": "STRING"},
        {"key": "custom-department", "type": "STRING"},
        {"key": "custom-category", "type": "STRING"},
        {"key": "custom-channel", "type": "STRING"},
        {"key": "custom-tags", "type": "STRINGLIST"}
    ],
    "clientToken": str(uuid.uuid4())
}
body = json.dumps(payload).encode('utf-8')

# Sign with SigV4 (signing name 'bedrock-agentcore', not 'bedrock-agentcore-control')
credentials = boto3.Session().get_credentials().get_frozen_credentials()
aws_request = AWSRequest(method='PUT', url=url, data=body,
                         headers={'Content-Type': 'application/json'})
SigV4Auth(credentials, 'bedrock-agentcore', region).add_auth(aws_request)

response = requests.put(url, data=body, headers=dict(aws_request.headers), timeout=60)
response.raise_for_status()
```

#### Request: add a metadata schema to a strategy

The script sends one request per strategy, signed and sent the same way as above:

```python
payload = {
    "memoryStrategies": {
        "modifyMemoryStrategies": [
            {
                "memoryStrategyId": strategy_id,
                "memoryRecordSchema": {
                    "metadataSchema": [
                        # STRICTLY_CONSISTENT keys (max 3) - values pass through exactly
                        {"key": "custom-source", "type": "STRING", "extractionType": "STRICTLY_CONSISTENT"},
                        {"key": "custom-priority", "type": "STRING", "extractionType": "STRICTLY_CONSISTENT"},
                        {"key": "custom-language", "type": "STRING", "extractionType": "STRICTLY_CONSISTENT"},
                        # LLM_INFERRED keys - use LATEST_VALUE to preserve values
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
                        }
                        # custom-category, custom-channel and custom-tags follow the same LLM_INFERRED pattern
                    ]
                }
            }
        ]
    },
    "clientToken": str(uuid.uuid4())
}
```

#### Response

```json
{
    "memory": {
        "id": "agentcore_memory-EXAMPLE123",
        "name": "agentcore_memory",
        "status": "UPDATING",
        "indexedKeys": [
            {"key": "custom-source", "type": "STRING"},
            {"key": "custom-priority", "type": "STRING"},
            {"key": "custom-language", "type": "STRING"},
            {"key": "custom-department", "type": "STRING"},
            {"key": "custom-category", "type": "STRING"},
            {"key": "custom-channel", "type": "STRING"},
            {"key": "custom-tags", "type": "STRINGLIST"}
        ],
        "updatedAt": "2026-10-01T12:00:00.000000+00:00"
    }
}
```

#### Important Notes

- **Status changes to UPDATING**: Wait for ACTIVE before the next update. The script waits up to 300 seconds between calls.
- **Max 3 STRICTLY_CONSISTENT keys per strategy**: Service limit
- **STRICTLY_CONSISTENT**: Values pass through unchanged
- **LLM_INFERRED with LATEST_VALUE**: Instructs the LLM to preserve original values
- **Apply to all strategies**: Configure each strategy that will receive records with metadata
- **One-time setup**: Only needs to be done once per memory

---

## Snapshot Format

### S3 Structure

```
s3://bucket/memory-snapshots/{memory_name}/{snapshot_id}/
├── manifest.json                    # Snapshot metadata and checksums
└── records/
    └── {strategy_id}/
        └── {namespace_path}/
            ├── shard_0001.json      # Up to 1000 records per shard
            ├── shard_0002.json
            └── ...
```

### Manifest Structure

```json
{
    "snapshot_version": "2.0",
    "snapshot_id": "<SNAPSHOT_ID>",
    "created_at": "2026-10-01T12:00:00.000000+00:00",
    "source_memory": {
        "memory_id": "agentcore_memory-EXAMPLE123",
        "name": "agentcore_memory",
        "description": "AgentCore Memory for backup/restore testing",
        "region": "us-east-1",
        "event_expiry_duration": 30
    },
    "strategies": [
        {
            "strategy_id": "UserPreferenceExtractor-EXAMPLEUP1",
            "name": "UserPreferenceExtractor",
            "type": "USER_PREFERENCE",
            "namespace_templates": ["/users/{actorId}/preferences/"]
        },
        {
            "strategy_id": "SemanticFactExtractor-EXAMPLESF1",
            "name": "SemanticFactExtractor",
            "type": "SEMANTIC",
            "namespace_templates": ["/actors/{actorId}/facts/"]
        }
    ],
    "shards": {
        "records/UserPreferenceExtractor-EXAMPLEUP1/users/user-12345/preferences/shard_0001.json": {
            "record_count": 50,
            "checksum": "sha256:a1b2c3d4e5f6...",
            "size_bytes": 15234,
            "strategy_id": "UserPreferenceExtractor-EXAMPLEUP1",
            "namespace": "/users/user-12345/preferences/"
        },
        "records/SemanticFactExtractor-EXAMPLESF1/actors/user-12345/facts/shard_0001.json": {
            "record_count": 50,
            "checksum": "sha256:f6e5d4c3b2a1...",
            "size_bytes": 14892,
            "strategy_id": "SemanticFactExtractor-EXAMPLESF1",
            "namespace": "/actors/user-12345/facts/"
        }
    },
    "summary": {
        "total_records": 100,
        "total_shards": 2,
        "strategies_count": 2,
        "namespaces_count": 2,
        "by_strategy": {
            "UserPreferenceExtractor": {
                "strategy_id": "UserPreferenceExtractor-EXAMPLEUP1",
                "type": "USER_PREFERENCE",
                "records": 50,
                "shards": 1
            },
            "SemanticFactExtractor": {
                "strategy_id": "SemanticFactExtractor-EXAMPLESF1",
                "type": "SEMANTIC",
                "records": 50,
                "shards": 1
            }
        },
        "by_namespace": {
            "/users/user-12345/preferences/": {"records": 50, "shards": 1},
            "/actors/user-12345/facts/": {"records": 50, "shards": 1}
        }
    },
    "manifest_checksum": "sha256:manifest123..."
}
```

### Shard File Structure

```json
{
    "strategy_id": "UserPreferenceExtractor-EXAMPLEUP1",
    "namespace": "/users/user-12345/preferences/",
    "record_count": 50,
    "records": [
        {
            "memory_record_id": "mr-abc123def456",
            "content": {
                "text": "The user prefers wireless devices over wired devices."
            },
            "metadata": {
                "custom-source": {"stringValue": "sample-import"},
                "custom-priority": {"stringValue": "high"},
                "custom-language": {"stringValue": "en-US"},
                "custom-tags": {"stringListValue": ["wireless", "preference"]}
            },
            "namespaces": ["/users/user-12345/preferences/"],
            "created_at": "2026-10-01T08:30:00.000000+00:00",
            "score": 0.95
        }
    ]
}
```

---

## Custom Metadata Preservation

### Overview

Custom metadata preservation ensures that user-defined metadata fields survive the backup/restore cycle. This requires proper configuration of both the memory (indexed keys) and strategies (metadata schemas).

### Why Metadata Schema is Required

Only records created with a `memoryStrategyId` are included in a backup, because the backup lists records strategy by strategy (see [Important Limitations](#important-limitations)). When a record is created with a `memoryStrategyId`, the service keeps only the metadata keys defined in that strategy's metadata schema.

Without metadata schema configuration:
- `BatchCreateMemoryRecords` with `memoryStrategyId` filters out unrecognized metadata keys
- The source records have no custom metadata, so there is nothing to back up or restore

With metadata schema:
- **STRICTLY_CONSISTENT** keys pass through unchanged (max 3 per strategy)
- **LLM_INFERRED** keys with `LATEST_VALUE` instruction preserve values

On restore, the restore handler writes records that have metadata **without** `memoryStrategyId`, so the service stores their metadata as-is. The target memory does not need a metadata schema for this.

> **Note**: `scripts/create_memory_records.py` loads the sample records from `sample_records.json` **without** their `metadata` field. Records seeded with this script have no custom metadata. To test metadata preservation, create records with metadata from your own code, using `memoryStrategyId` and a configured metadata schema.

### End-to-End Metadata Preservation Workflow

```
┌─────────────────────────────────────────────────────────────────────┐
│                 METADATA PRESERVATION WORKFLOW                      │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  1. ONE-TIME SETUP (configure_metadata_schema.py)                   │
│     └─> Add indexed keys to memory (makes metadata filterable)      │
│     └─> Add metadata schema to each strategy (allows passthrough)   │
│                                                                     │
│  2. CREATE RECORDS WITH METADATA (your application)                 │
│     └─> Include memoryStrategyId in BatchCreateMemoryRecords        │
│     └─> Keys in the strategy's metadata schema are kept             │
│     └─> create_memory_records.py seeds records WITHOUT metadata     │
│                                                                     │
│  3. BACKUP (backup_handler.py)                                      │
│     └─> ListMemoryRecords captures all metadata from records        │
│     └─> Metadata stored in shard JSON files                         │
│                                                                     │
│  4. RESTORE (restore_handler.py)                                    │
│     └─> Records WITH metadata: Direct API call WITHOUT strategyId   │
│     └─> Records WITHOUT metadata: SDK call WITH strategyId          │
│     └─> Metadata preserved as-is in target memory                   │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Setup: Configure Metadata Schema

Run the configuration script **once** before creating records with metadata:

```bash
python scripts/configure_metadata_schema.py \
    --memory-id <MEMORY_ID> \
    --region us-east-1
```

This script:
1. Adds 7 indexed keys to the memory level
2. Adds metadata schema to each strategy (SemanticFactExtractor, UserPreferenceExtractor)

### How Backup Captures Metadata

The backup handler (`lambda/backup_handler.py`) captures all metadata when listing records. `_list_records_paginated()` returns the raw API records, and `create_snapshot()` converts each one before writing it to a shard:

```python
# In create_snapshot()
for record in self._list_records_paginated(memory_id, strategy_id=strategy_id):
    records_by_namespace[primary_ns].append({
        'memory_record_id': record.get('memoryRecordId'),
        'content': record.get('content', {}),
        'metadata': record.get('metadata', {}),  # All metadata captured
        'namespaces': record_namespaces,
        'created_at': record.get('createdAt'),
        'score': record.get('score')
    })
```

The metadata is stored in shard files exactly as retrieved from the source memory.

### How Restore Preserves Metadata

The restore handler (`lambda/restore_handler.py`) uses two different approaches based on metadata presence:

**Records WITH user metadata** → Direct API call **without** `memoryStrategyId`:
```python
# Metadata preserved because no strategy filtering occurs
record_input = {
    'content': record.get('content', {}),
    'namespaces': record.get('namespaces', []),
    'metadata': user_metadata,  # Included
    # NO memoryStrategyId - allows metadata to pass through as-is
}
self._call_batch_create_api(memory_id, batch_inputs)
```

**Records WITHOUT user metadata** → boto3 SDK **with** `memoryStrategyId`:
```python
# Standard restore with strategy association
record_input = {
    'content': record.get('content', {}),
    'namespaces': record.get('namespaces', []),
    'memoryStrategyId': strategy_id,  # For strategy association
}
self.data_client.batch_create_memory_records(...)
```

> **Key Finding**: Per AWS docs, "Without memoryStrategyId, the service stores all metadata keys in the payload as-is on the record." This is why records with metadata are restored without `memoryStrategyId`.

### Verified Test Results

Metadata preservation was verified through end-to-end testing:

| Record | Original Metadata | Restored Metadata | Status |
|--------|-------------------|-------------------|--------|
| METADATA TEST A (English, UserPreference) | custom-source, custom-priority, custom-language | custom-source, custom-priority, custom-language | ✅ PRESERVED |
| METADATA TEST B (English, Semantic) | custom-source, custom-priority, custom-language | custom-source, custom-priority, custom-language | ✅ PRESERVED |
| METADATA TEST C (Spanish, UserPreference) | custom-source, custom-priority, custom-language | custom-source, custom-priority, custom-language | ✅ PRESERVED |

Example verified record:
```
ORIGINAL MEMORY:
  Content: METADATA TEST A: User prefers mechanical keyboards...
  Metadata:
    custom-language: {"stringValue": "en-US"}
    custom-priority: {"stringValue": "high"}
    custom-source: {"stringValue": "strategy-metadata-test"}

RESTORED MEMORY:
  Content: METADATA TEST A: User prefers mechanical keyboards...
  Metadata:
    custom-language: {"stringValue": "en-US"}
    custom-priority: {"stringValue": "high"}
    custom-source: {"stringValue": "strategy-metadata-test"}

COMPARISON: ✓ METADATA FULLY PRESERVED
```

### Extraction Types

| Type | Behavior | Use Case |
|------|----------|----------|
| `STRICTLY_CONSISTENT` | Values pass through exactly as provided | Critical metadata (source, priority, language) |
| `LLM_INFERRED` | LLM extracts/processes values | Less critical metadata with LATEST_VALUE instruction |

### Configured Keys Summary

| Key | Type | Extraction | Purpose |
|-----|------|------------|---------|
| `custom-source` | STRING | STRICTLY_CONSISTENT | Source system identifier |
| `custom-priority` | STRING | STRICTLY_CONSISTENT | Priority level |
| `custom-language` | STRING | STRICTLY_CONSISTENT | Language code |
| `custom-department` | STRING | LLM_INFERRED | Department name |
| `custom-category` | STRING | LLM_INFERRED | Record category |
| `custom-channel` | STRING | LLM_INFERRED | Communication channel |
| `custom-tags` | STRINGLIST | LLM_INFERRED | Tags array |

### Important Limitations

1. **Records must have `memoryStrategyId` to be backed up**: The backup handler iterates by strategy. Records created **without** `memoryStrategyId` are not associated with any strategy and will not be included in the backup.

2. **Max 3 STRICTLY_CONSISTENT keys per strategy**: Service limit. Additional keys must use LLM_INFERRED with LATEST_VALUE instruction.

3. **Metadata schema must be configured before creating records**: Records created before schema configuration will not have metadata preserved.

4. **Restored records with metadata lose strategy association**: Records restored with metadata (via direct API without `memoryStrategyId`) won't be associated with a strategy's namespace template, but remain queryable by their explicit namespaces.

### Service Limits

- **Max 3 STRICTLY_CONSISTENT keys** per strategy
- **Max 100 records** per BatchCreateMemoryRecords call
- **Metadata values** must use typed format (`stringValue`, `stringListValue`, etc.)
- **Max 7 indexed keys** recommended per memory (for query filtering)

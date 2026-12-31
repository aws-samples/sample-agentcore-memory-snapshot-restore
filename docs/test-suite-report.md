<!-- Copyright (c) 2026 Amazon.com and Affiliates. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# AgentCore Memory Backup/Restore Test Suite Report

**Test Date:** October 6, 2026  
**Test Environment:** AWS us-east-1  
**Solution Version:** 1.0  

---

## Executive Summary

This report documents the comprehensive testing of the AgentCore Memory backup and restore solution. Two rounds of testing were conducted:

1. **Round 1:** Initial test with 100 memory records
2. **Round 2:** Extended test adding 50 additional records (total 150), followed by backup, restore, and verification

**Overall Result: ✅ ALL TESTS PASSED**

The solution successfully:
- Backed up memory records to S3 with full fidelity
- Restored records to a new memory instance
- Preserved all data including multilingual content (German, Spanish, English)
- Maintained record counts and retrieval accuracy across original and restored memories

---

## Test Environment

| Component | Details |
|-----------|---------|
| AWS Region | us-east-1 |
| Original Memory ID | `agentcore_memory-XXXXXXXXXX` |
| Restored Memory ID (Round 1) | `agentcore_memory_restored-XXXXXXXXXX` |
| Restored Memory ID (Round 2) | `agentcore_memory_restored_v2-XXXXXXXXXX` |
| S3 Backup Bucket | `agentcorememory-memorybackupbucket-XXXXXXXXXXXX` |
| Backup Lambda | `agentcore-memory-backup` |
| Restore Lambda | `agentcore-memory-restore` |

### Memory Strategies Tested

| Strategy Type | Description |
|---------------|-------------|
| SemanticFactExtractor | Stores semantic facts and policies |
| UserPreferenceExtractor | Stores user preferences |

---

## Round 1: Initial Testing (100 Records)

### Test Data Composition

| Language | Records | Percentage |
|----------|---------|------------|
| German | 25 | 25% |
| Spanish | 25 | 25% |
| English | 50 | 50% |
| **Total** | **100** | **100%** |

### 1.1 Backup Test

**Objective:** Create a snapshot of the memory containing 100 records.

**Procedure:**
```bash
python scripts/invoke_backup.py \
  --memory-id <MEMORY_ID> \
  --region us-east-1
```

**Result:**
```
Status: ✓ SUCCESS
Snapshot ID:    <SNAPSHOT_ID_ROUND_1>
Total Records:  100
Total Shards:   2
Strategies:     2
Validation:     ✓ PASSED
```

| Strategy | Records |
|----------|---------|
| SemanticFactExtractor | 49 |
| UserPreferenceExtractor | 51 |

### 1.2 Restore Test

**Objective:** Restore the snapshot to a new memory instance.

**Procedure:**
```bash
python scripts/restore_to_new_memory.py \
  --manifest-uri s3://<BUCKET>/memory-snapshots/<MEMORY>/<SNAPSHOT_ID>/manifest.json \
  --new-memory-name "agentcore_memory_restored" \
  --region us-east-1
```

**Result:**
```
Status: ✓ SUCCESS
Records Restored: 100
Records Failed:   0
```

### 1.3 Verification

| Metric | Original | Snapshot | Restored | Match |
|--------|----------|----------|----------|-------|
| Total Records | 100 | 100 | 100 | ✅ |
| SemanticFact | 49 | 49 | 49 | ✅ |
| UserPreference | 51 | 51 | 51 | ✅ |

**Round 1 Status: ✅ PASSED**

---

## Round 2: Extended Testing (150 Records)

### Test Objectives

1. Add 50 new records to existing 100 records
2. Create a new backup with 150 total records
3. Restore to a new memory instance
4. Verify record counts across all three sources
5. Test retrieval from both original and restored memories

### 2.1 Test Data Addition

**New Records Added:** IDs 101-150

| Language | New Records | Total After |
|----------|-------------|-------------|
| German | 10 | 35 |
| Spanish | 15 | 40 |
| English | 25 | 75 |
| **Total** | **50** | **150** |

**Procedure:**
```bash
python scripts/create_memory_records.py \
  --memory-id <MEMORY_ID> \
  --region us-east-1 \
  --start-id 101 \
  --end-id 150
```

**Result:**
```
Filtered records from 150 to 50 (IDs 101-150)
Loaded 50 records
...
  Batch complete: 50 successful, 0 failed
```

### 2.2 Backup Test

**Objective:** Create a snapshot of the memory containing 150 records.

**Procedure:**
```bash
python scripts/invoke_backup.py \
  --memory-id <MEMORY_ID> \
  --region us-east-1 \
  --output backup_result_v2.json
```

**Result:**
```
======================================================================
BACKUP RESULT
======================================================================
Status: ✓ SUCCESS

Snapshot ID:    <SNAPSHOT_ID_ROUND_2>
Created At:     2026-10-06T11:56:28.012603+00:00
Manifest URI:   s3://<BUCKET>/memory-snapshots/agentcore_memory/<SNAPSHOT_ID_ROUND_2>/manifest.json

Statistics:
  Total Records:  150
  Total Shards:   2
  Strategies:     2
  Namespaces:     2

  By Strategy:
    SemanticFactExtractor: 73 records
    UserPreferenceExtractor: 77 records

Validation: ✓ PASSED
  Shards Checked: 2
  Shards Valid:   2
======================================================================
```

**Backup Duration:** 2.4 seconds

### 2.3 Restore Test

**Objective:** Restore the 150-record snapshot to a new memory instance.

**Procedure:**
```bash
python scripts/restore_to_new_memory.py \
  --manifest-uri s3://<BUCKET>/memory-snapshots/<MEMORY>/<SNAPSHOT_ID>/manifest.json \
  --new-memory-name "agentcore_memory_restored_v2" \
  --description "Restored from snapshot with 150 records" \
  --region us-east-1 \
  --output restore_result_v2.json
```

**Execution Timeline:**

The script waits up to 300 seconds for the new memory to become ACTIVE.

| Step | Duration | Status |
|------|----------|--------|
| Load manifest | < 1s | ✅ |
| Create new memory and wait for ACTIVE status | ~2.5 min | ✅ |
| Restore records | 14.5s | ✅ |

**Result:**
```
======================================================================
RESTORE RESULT
======================================================================
Status: SUCCESS

Records Restored: 150
Records Failed:   0
Shards Processed: 2

By Strategy:
  SemanticFactExtractor:
    Successful: 73
    Failed: 0
    
  UserPreferenceExtractor:
    Successful: 77
    Failed: 0

By Namespace:
  /actors/user-12345/facts/:        73 records
  /users/user-12345/preferences/:   77 records
======================================================================
```

### 2.4 Record Count Verification

**Objective:** Verify record counts match across original memory, snapshot, and restored memory.

**Procedure:** Query each source and compare record counts by strategy.

**Results:**

| Source | SemanticFact | UserPreference | Total |
|--------|-------------|----------------|-------|
| Original Memory | 73 | 77 | **150** |
| Snapshot (S3) | 73 | 77 | **150** |
| Restored Memory | 73 | 77 | **150** |

```
======================================================================
COMPARISON SUMMARY
======================================================================
Source                         SemanticFact    UserPreference  Total     
----------------------------------------------------------------------
Original Memory                73              77              150       
Snapshot (S3)                  73              77              150       
Restored Memory                73              77              150       

======================================================================
✓ VERIFICATION PASSED: All three sources have 150 records
======================================================================
```

**Verification Status: ✅ PASSED**

### 2.5 Retrieval Testing

**Objective:** Verify that records can be retrieved identically from both original and restored memories.

**Test Cases:**

#### Test 1: German Record (Original Set)
- **Query:** `mechanische Tastatur keyboard preference`
- **Strategy:** UserPreference
- **Expected:** German keyboard preference record

| Memory | Top Result | Score |
|--------|------------|-------|
| Original | Der Benutzer bevorzugt mechanische Tastaturen... | 0.652 |
| Restored | Der Benutzer bevorzugt mechanische Tastaturen... | 0.652 |

**Status: ✅ PASSED**

#### Test 2: English Record (New Set - ID 126)
- **Query:** `IntelliJ IDEA Eclipse Java development`
- **Strategy:** UserPreference
- **Expected:** IntelliJ preference record (from new records 101-150)

| Memory | Top Result | Score |
|--------|------------|-------|
| Original | The user prefers IntelliJ IDEA over Eclipse... | 0.575 |
| Restored | The user prefers IntelliJ IDEA over Eclipse... | 0.575 |

**Status: ✅ PASSED**

#### Test 3: English Semantic Record (New Set - ID 127)
- **Query:** `production deployments staging environment`
- **Strategy:** Semantic
- **Expected:** Staging deployment policy record

| Memory | Top Result | Score |
|--------|------------|-------|
| Original | All production deployments must go through staging... | 0.584 |
| Restored | All production deployments must go through staging... | 0.584 |

**Status: ✅ PASSED**

#### Test 4: Spanish Record (New Set - ID 120)
- **Query:** `cobertura pruebas unitarias testing coverage`
- **Strategy:** Semantic
- **Expected:** Spanish test coverage policy record

| Memory | Top Result | Score |
|--------|------------|-------|
| Original | La cobertura mínima de pruebas unitarias... | 0.564 |
| Restored | La cobertura mínima de pruebas unitarias... | 0.564 |

**Status: ✅ PASSED**

#### Retrieval Test Summary

| Test | Query Type | Language | Set | Status |
|------|------------|----------|-----|--------|
| 1 | UserPreference | German | Original (1-100) | ✅ |
| 2 | UserPreference | English | New (101-150) | ✅ |
| 3 | Semantic | English | New (101-150) | ✅ |
| 4 | Semantic | Spanish | New (101-150) | ✅ |

**Key Finding:** Both memories return **identical results with matching relevance scores**, confirming that the backup/restore process preserves semantic indexing and retrieval accuracy.

---

## Performance Metrics

> Please note that these results are only indicative. Actual numbers may vary based on the regions selected, Lambda configuration, and other factors.

### Backup Performance

| Metric | Round 1 (100 records) | Round 2 (150 records) |
|--------|----------------------|----------------------|
| Duration | ~2s | 2.4s |
| Shards Created | 2 | 2 |
| Validation Time | < 1s | < 1s |

### Restore Performance

| Metric | Round 1 | Round 2 |
|--------|---------|---------|
| Memory Creation | ~2 min | ~2.5 min |
| Record Restore | ~10s | 14.5s |
| Total Duration | ~2.5 min | ~3 min |
| Records/Second | ~10 | ~10.3 |

### Indexing Latency

After restore, records require approximately **60-90 seconds** for async indexing before they appear in search results (eventual consistency).

---

## Test Data Summary

### Sample Records Breakdown

**Total Records:** 150

Counts by the `custom-category` value in `sample_records.json`:

| Category | Count |
|----------|-------|
| hardware | 31 |
| software | 29 |
| policy | 28 |
| infrastructure | 10 |
| communication | 6 |
| compatibility | 6 |
| Other (25 categories) | 40 |

> **Note**: `scripts/create_memory_records.py` loads the sample records **without** their `metadata` field, so the records in these tests had no custom metadata. The `metadata` in `sample_records.json` is used only for the counts above.

### Multilingual Content

| Language | Code | Records |
|----------|------|---------|
| German | de-DE | 35 |
| Spanish | es-ES | 40 |
| English | en-US | 75 |

---

## Artifacts Generated

| File | Description |
|------|-------------|
| `backup_result_v2.json` | Backup operation result, written by `invoke_backup.py --output` (not included in the repo) |
| `restore_result_v2.json` | Restore operation result, written by `restore_to_new_memory.py --output` (not included in the repo) |
| `sample_records.json` | Test data (150 records) |

### S3 Snapshot Structure

```
s3://<BUCKET>/memory-snapshots/
└── <MEMORY_NAME>/
    └── <SNAPSHOT_ID>/
        ├── manifest.json
        └── records/
            ├── <SEMANTIC_STRATEGY_ID>/actors/user-12345/facts/
            │   └── shard_0001.json
            └── <USER_PREFERENCE_STRATEGY_ID>/users/user-12345/preferences/
                └── shard_0001.json
```

---

## Conclusion

### Test Results Summary

| Test Area | Status |
|-----------|--------|
| Backup Creation | ✅ PASSED |
| Backup Validation | ✅ PASSED |
| Memory Creation | ✅ PASSED |
| Record Restoration | ✅ PASSED |
| Count Verification | ✅ PASSED |
| Retrieval Accuracy | ✅ PASSED |
| Multilingual Support | ✅ PASSED |
| Semantic Preservation | ✅ PASSED |

### Key Findings

1. **Data Integrity:** All 150 records were backed up and restored with zero data loss.

2. **Multilingual Support:** German, Spanish, and English content was preserved correctly, maintaining cross-language retrieval capabilities.

3. **Semantic Preservation:** Relevance scores for identical queries match exactly between original and restored memories, confirming that semantic embeddings are preserved.

4. **Strategy Support:** Both UserPreference and Semantic strategies work correctly after restoration.

5. **Namespace Preservation:** All namespace paths are maintained during backup/restore.

6. **Performance:** The solution handles 150 records in under 3 minutes for a complete backup-restore cycle.

### Recommendations

1. **Considerations Before Production Use:** This sample is provided for demonstration and educational purposes only and is not intended for production use without additional security review and testing. Functional testing at 150 records does not constitute an AppSec review.

2. **Scaling Considerations:** For larger memories (1000+ records), consider:
   - Splitting backups and restores across multiple Lambda invocations (both Lambdas already use the 15-minute maximum timeout)
   - Implementing parallel shard processing
   - Monitoring S3 transfer times

3. **Monitoring:** Implement CloudWatch alarms for:
   - Backup/restore Lambda failures
   - Record count mismatches
   - Validation failures

---

## Appendix A: Test Scripts Used

| Script | Purpose |
|--------|---------|
| `scripts/create_memory_records.py` | Create test records in memory (supports --start-id and --end-id for ranges) |
| `scripts/invoke_backup.py` | Trigger backup Lambda |
| `scripts/restore_to_new_memory.py` | Create new memory and restore |
| `scripts/restore_to_existing_memory.py` | Restore to an existing memory |
| `scripts/configure_metadata_schema.py` | Configure indexed keys and metadata schemas |
| `scripts/verify_metadata_preservation.py` | Verify metadata is preserved across backup/restore |

## Appendix B: Sample Test Record

An entry from `sample_records.json`. `scripts/create_memory_records.py` sends only the content and namespace to the memory, not the `metadata` field.

```json
{
  "id": 126,
  "language": "English",
  "strategy": "userPreferenceMemoryStrategy",
  "namespace": "/users/{actorId}/preferences/",
  "content": "The user prefers IntelliJ IDEA over Eclipse for Java development.",
  "metadata": {
    "custom-source": {"stringValue": "sample-import-v2"},
    "custom-priority": {"stringValue": "high"},
    "custom-language": {"stringValue": "en-US"},
    "custom-department": {"stringValue": "engineering"},
    "custom-category": {"stringValue": "software"},
    "custom-channel": {"stringValue": "batch-import"},
    "custom-tags": {"stringListValue": ["intellij", "eclipse", "java-ide"]}
  }
}
```

---

**Report Generated:** October 6, 2026  
**Test Engineer:** Automated Test Suite  
**Version:** 1.0

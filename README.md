<!-- Copyright (c) 2026 Amazon.com and Affiliates. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# AgentCore Memory Snapshot & Restore

A CDK-based solution for backing up Amazon Bedrock AgentCore Memory to point-in-time snapshots in Amazon S3 and restoring them to an existing or new memory. The solution can be used to recover your long term memory records if your memory experiences record deletion, memory poisoning and so on. Please note that the test results shared as part of this project are indicative. Your actual results may vary based on region used and other factors. 

## Features

- **Memory Management**: Creates AgentCore Memory via CloudFormation Custom Resources
- **Backup**: Sharded snapshots with SHA256 checksums stored in S3
- **Restore**: Restore to existing memory or create new memory from snapshot
- **Multi-language Support**: Preserves German, Spanish, English, and other language content
- **Strategy Mapping**: Automatically maps source strategy IDs to target strategy IDs (by name, then by type) during restore
- **Metadata Preservation**: Restores custom record metadata (see [docs/backup-restore.md](docs/backup-restore.md#custom-metadata-preservation))

## Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  AgentCore      │     │   S3 Bucket     │     │  Lambda         │
│  Memory         │────▶│  (Snapshots)    │◀────│  (Backup/       │
│                 │     │                 │     │   Restore)      │
└─────────────────┘     └─────────────────┘     └─────────────────┘
```

## Quick Start

### Prerequisites

- AWS CDK CLI v2 (requires Node.js)
- Python 3.12+
- AWS credentials configured
- The target account and region bootstrapped for CDK (`cdk bootstrap`)

The stack deploys to `us-east-1` (set by `REGION` in `app.py`).

### Deploy

```bash
pip install -r requirements.txt
cdk deploy
```

The stack outputs include `MemoryId`, `BackupBucketName`, `BackupLambdaArn`, `RestoreLambdaArn` and `OperatorPolicyArn`. Use `MemoryId` as `<MEMORY_ID>` below.

### Usage

1. **Configure Metadata Schemas** (optional):
   ```bash
   python scripts/configure_metadata_schema.py --memory-id <MEMORY_ID> --region us-east-1
   ```

2. **Create Sample Records**:
   ```bash
   python scripts/create_memory_records.py --memory-id <MEMORY_ID> --region us-east-1
   ```
   The script loads the sample records **without** their `metadata` field, so the seeded records have no custom metadata. To test metadata preservation (step 6), create records with metadata from your own code, as described in [docs/backup-restore.md](docs/backup-restore.md#custom-metadata-preservation).

3. **Create Backup**:
   ```bash
   python scripts/invoke_backup.py --memory-id <MEMORY_ID> --region us-east-1
   ```
   The script prints the snapshot's manifest URI, in the form `s3://<BUCKET>/memory-snapshots/<MEMORY_NAME>/<SNAPSHOT_ID>/manifest.json`.

4. **Restore to New Memory**:
   ```bash
   python scripts/restore_to_new_memory.py \
     --manifest-uri s3://<BUCKET>/memory-snapshots/<MEMORY_NAME>/<SNAPSHOT_ID>/manifest.json \
     --new-memory-name "agentcore_memory_restored" \
     --region us-east-1
   ```

5. **Restore to Existing Memory**:
   ```bash
   python scripts/restore_to_existing_memory.py \
     --manifest-uri s3://<BUCKET>/memory-snapshots/<MEMORY_NAME>/<SNAPSHOT_ID>/manifest.json \
     --target-memory-id <TARGET_MEMORY_ID> \
     --region us-east-1
   ```

6. **Verify Metadata Preservation** (optional):
   ```bash
   python scripts/verify_metadata_preservation.py \
     --original-memory-id <MEMORY_ID> \
     --restored-memory-id <RESTORED_MEMORY_ID> \
     --region us-east-1
   ```

Restored records take about 60-90 seconds to be indexed before they appear in search results.

### Standalone Backup/Restore (without Lambda)

The modules in `backup-restore/` back up, restore and validate snapshots directly from your machine. They use your local AWS credentials and do not go through the Lambda access controls described below.

```bash
python backup-restore/backup_memory.py --memory-id <MEMORY_ID> --bucket <S3_BUCKET> --validate
python backup-restore/validate_snapshot.py --manifest-uri <MANIFEST_URI>
python backup-restore/restore_memory.py --manifest-uri <MANIFEST_URI> --target-memory-id <TARGET_MEMORY_ID> --verify
```

### Access Control

The backup and restore Lambdas run with their own IAM roles, so they only work on memories you allow:

- **Allowed memories:** By default, the backup Lambda can only back up, and the restore Lambda can only restore into, memories whose IDs start with `agentcore_memory` (for example `agentcore_memory-abc1234567` or `agentcore_memory_restored-xyz9876543`). The rule is enforced both in IAM (`memory/agentcore_memory*`) and in the Lambda code (`lambda/access_control.py`). Requests for other memories return `Access denied`.
- **Changing the allow-list:** Pass comma-separated name prefixes at deploy time:
  ```bash
  cdk deploy -c backupSourceMemoryPrefixes=agentcore_memory,other_memory \
             -c restoreTargetMemoryPrefixes=agentcore_memory
  ```
- **Snapshot location:** The restore Lambda only reads manifests from the stack's own backup bucket.
- **Who can invoke:** Invoking either Lambda is a privileged action. Attach the `OperatorPolicyArn` managed policy (a stack output) only to the people or automation that run backups and restores, and avoid broad `lambda:InvokeFunction` grants elsewhere in the account.
- **Restoring to a new memory:** `--new-memory-name` must start with an allowed restore prefix, or the restore is denied after the new memory is created.

## Project Structure

```
├── README.md                 # This file
├── app.py                    # CDK app entry point
├── cdk.json                  # CDK configuration
├── requirements.txt          # Python dependencies
├── sample_records.json       # Sample records (150 records in DE/ES/EN)
├── LICENSE                   # Apache-2.0 license
├── NOTICE                    # Copyright notice
├── CONTRIBUTING.md           # Contribution guidelines
├── CODE_OF_CONDUCT.md        # Code of conduct
├── backup-restore/           # Standalone backup/restore (runs locally, no Lambda)
│   ├── memory_snapshot.py    # Snapshot library: sharded backup, validation, restore
│   ├── backup_memory.py      # CLI: back up a memory to S3
│   ├── restore_memory.py     # CLI: restore a snapshot to an existing memory
│   └── validate_snapshot.py  # CLI: validate snapshot checksums and record counts
├── docs/                     # Technical documentation
│   ├── backup-restore.md     # Backup/restore API documentation
│   └── test-suite-report.md  # Test results
├── lambda/
│   ├── memory_cr_handler.py  # Custom Resource handler for Memory CRUD
│   ├── backup_handler.py     # Backup Lambda handler
│   ├── restore_handler.py    # Restore Lambda handler
│   └── access_control.py     # Memory allow-list and bucket checks for both Lambdas
├── scripts/
│   ├── configure_metadata_schema.py    # Configure indexed keys & schemas
│   ├── create_memory_records.py        # Seed records into memory
│   ├── invoke_backup.py                # Invoke backup Lambda
│   ├── restore_to_new_memory.py        # Restore to new memory
│   ├── restore_to_existing_memory.py   # Restore to existing memory
│   └── verify_metadata_preservation.py # Verify metadata across backup/restore
└── stacks/
    ├── __init__.py
    └── memory_stack.py       # CDK stack definition
```

## Security

See [CONTRIBUTING](CONTRIBUTING.md#security-issue-notifications) for more information.

## License

This project is licensed under the Apache-2.0 License. See the [LICENSE](LICENSE) file.

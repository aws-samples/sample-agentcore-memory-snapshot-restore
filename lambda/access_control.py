# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0
"""
Access control helpers shared by the backup and restore Lambdas.

The Lambdas run with their own IAM role, so any caller allowed to invoke them
acts with that role's permissions. These checks make sure a caller can only
back up or restore memories the deployer explicitly allowed, and can only
restore from the stack's own backup bucket. They mirror the IAM scoping in
stacks/memory_stack.py (defense in depth: both layers must allow a request).

Environment Variables:
    ALLOWED_MEMORY_PREFIXES: Comma-separated memory name prefixes. A memory ID
        is allowed when it starts with one of them, matching the IAM resource
        pattern arn:...:memory/{prefix}*. Empty or unset means nothing is allowed.
    BACKUP_BUCKET: The only bucket the restore Lambda may read snapshots from.
"""

import os
import re

# AgentCore memory IDs look like "{name}-{suffix}". Restricting the character
# set also keeps the ID safe to place in a URL path (no '/', '.', '?', '#').
MEMORY_ID_PATTERN = re.compile(r'^[a-zA-Z][a-zA-Z0-9_-]{0,99}-[a-zA-Z0-9]+$')


class AccessDeniedError(Exception):
    """Raised when a request targets a resource the Lambda may not touch."""


def get_allowed_prefixes() -> list:
    """Read the allowed memory name prefixes from the environment."""
    raw = os.environ.get('ALLOWED_MEMORY_PREFIXES', '')
    return [p.strip() for p in raw.split(',') if p.strip()]


def check_memory_allowed(memory_id, allowed_prefixes: list) -> None:
    """Raise AccessDeniedError unless memory_id is well formed and allowed."""
    if not isinstance(memory_id, str) or not MEMORY_ID_PATTERN.match(memory_id):
        raise AccessDeniedError('Invalid memory ID format')
    if not allowed_prefixes:
        raise AccessDeniedError('No memories are allowed: ALLOWED_MEMORY_PREFIXES is not configured')
    if not any(memory_id.startswith(prefix) for prefix in allowed_prefixes):
        raise AccessDeniedError(f'Memory {memory_id} is not in the allowed set for this function')


def check_snapshot_location(bucket: str, key: str, backup_bucket) -> None:
    """Raise AccessDeniedError unless the manifest is in the stack's backup bucket."""
    if not backup_bucket:
        raise AccessDeniedError('BACKUP_BUCKET environment variable not set')
    if bucket != backup_bucket:
        raise AccessDeniedError('Snapshots can only be restored from the configured backup bucket')
    if not key.endswith('/manifest.json') or '..' in key.split('/'):
        raise AccessDeniedError('Invalid manifest key')

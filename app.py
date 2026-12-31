#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0
"""
AgentCore Memory CDK App

Deploys AgentCore Memory infrastructure in us-east-1:

- Memory Stack:
  - AgentCore Memory with long-term memory strategies
  - UserPreferenceMemoryStrategy: Extracts user preferences
  - SemanticMemoryStrategy: Extracts factual information

Usage:
    cdk deploy --all

    # Optional: allow backup/restore of other memory name prefixes
    # (default: only memories whose IDs start with "agentcore_memory")
    cdk deploy --all \
        -c backupSourceMemoryPrefixes=agentcore_memory,other_memory \
        -c restoreTargetMemoryPrefixes=agentcore_memory
"""

import aws_cdk as cdk
from stacks.memory_stack import MemoryStack

app = cdk.App()

# Configuration
REGION = "us-east-1"
MEMORY_NAME = "agentcore_memory"

# Memory name prefixes the backup Lambda may read / the restore Lambda may write.
# Comma-separated strings from CDK context; None falls back to [MEMORY_NAME].
backup_source_prefixes = app.node.try_get_context("backupSourceMemoryPrefixes")
restore_target_prefixes = app.node.try_get_context("restoreTargetMemoryPrefixes")

# =============================================================================
# Memory Stack
# =============================================================================
memory_stack = MemoryStack(
    app, "AgentCoreMemory",
    memory_name=MEMORY_NAME,
    backup_source_prefixes=backup_source_prefixes,
    restore_target_prefixes=restore_target_prefixes,
    env=cdk.Environment(region=REGION)
)

app.synth()

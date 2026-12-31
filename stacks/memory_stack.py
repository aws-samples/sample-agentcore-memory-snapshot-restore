# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Memory Stack for AgentCore Memory

Creates an AgentCore Memory resource using Custom Resources, plus
backup/restore infrastructure:
- S3 bucket for snapshot storage
- Lambda function for backup operations
- Lambda function for restore operations

The memory is configured with long-term memory strategies:
- UserPreferenceMemoryStrategy: Extracts user preferences from conversations
- SemanticMemoryStrategy: Extracts factual information and context

Custom Resources handle:
- Memory creation via bedrock-agentcore-control API
- Memory strategies configuration
- Cleanup on stack deletion
"""

from aws_cdk import (
    Stack,
    Duration,
    CfnOutput,
    CustomResource,
    RemovalPolicy,
    custom_resources as cr,
    aws_lambda as lambda_,
    aws_iam as iam,
    aws_logs as logs,
    aws_s3 as s3,
)
from constructs import Construct
import json
import os
import re


# Default memory strategies configuration
DEFAULT_MEMORY_STRATEGIES = [
    {
        "type": "userPreferenceMemoryStrategy",
        "name": "UserPreferenceExtractor",
        "namespaceTemplates": ["/users/{actorId}/preferences/"]
    },
    {
        "type": "semanticMemoryStrategy",
        "name": "SemanticFactExtractor",
        "namespaceTemplates": ["/actors/{actorId}/facts/"]
    }
]


class MemoryStack(Stack):
    """Creates AgentCore Memory resources via Custom Resources."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        memory_name: str = "agentcore_memory",
        memory_strategies: list = None,
        backup_bucket_name: str = None,
        backup_source_prefixes: list = None,
        restore_target_prefixes: list = None,
        **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.memory_strategies = memory_strategies or DEFAULT_MEMORY_STRATEGIES
        self.memory_name = memory_name

        # Memory name prefixes the backup Lambda may read and the restore Lambda
        # may write. Default: only this stack's memory name, which also covers
        # restored copies such as "{memory_name}_restored". Enforced twice:
        # in IAM (memory/{prefix}*) and in the Lambda code (access_control.py).
        self.backup_source_prefixes = _validate_prefixes(
            backup_source_prefixes or [memory_name], "backup_source_prefixes")
        self.restore_target_prefixes = _validate_prefixes(
            restore_target_prefixes or [memory_name], "restore_target_prefixes")
        backup_memory_arns = self._memory_arns(self.backup_source_prefixes)
        restore_memory_arns = self._memory_arns(self.restore_target_prefixes)

        # =========================================================================
        # S3 Bucket for Snapshots
        # =========================================================================
        self.backup_bucket = s3.Bucket(
            self, "MemoryBackupBucket",
            bucket_name=backup_bucket_name,  # None = auto-generate
            versioned=True,  # Enable versioning for recovery
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            removal_policy=RemovalPolicy.RETAIN,  # Keep backups on stack delete
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="TransitionToIA",
                    transitions=[
                        s3.Transition(
                            storage_class=s3.StorageClass.INFREQUENT_ACCESS,
                            transition_after=Duration.days(30)
                        ),
                        s3.Transition(
                            storage_class=s3.StorageClass.GLACIER,
                            transition_after=Duration.days(90)
                        )
                    ]
                ),
                s3.LifecycleRule(
                    id="DeleteOldVersions",
                    noncurrent_version_expiration=Duration.days(365)
                )
            ]
        )

        # =========================================================================
        # IAM Role for Custom Resource Lambda (Memory CRUD)
        # =========================================================================
        self.cr_role = iam.Role(
            self, "MemoryCustomResourceRole",
            role_name=f"agentcore-memory-cr-role",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"
                )
            ]
        )
        self.cr_role.apply_removal_policy(RemovalPolicy.DESTROY)

        # AgentCore Memory permissions (scoped to memories with this stack's naming pattern)
        self.cr_role.add_to_policy(iam.PolicyStatement(
            sid="AgentCoreMemoryManagement",
            effect=iam.Effect.ALLOW,
            actions=[
                "bedrock-agentcore:CreateMemory",
                "bedrock-agentcore:GetMemory",
                "bedrock-agentcore:UpdateMemory",
                "bedrock-agentcore:DeleteMemory",
                "bedrock-agentcore:ListMemories",
            ],
            resources=[f"arn:aws:bedrock-agentcore:{self.region}:{self.account}:memory/{memory_name}-*"]
        ))

        # IAM PassRole for memory execution role (scoped to specific memory role)
        self.cr_role.add_to_policy(iam.PolicyStatement(
            sid="PassRoleForMemory",
            effect=iam.Effect.ALLOW,
            actions=["iam:PassRole"],
            resources=[f"arn:aws:iam::{self.account}:role/agentcore-memory-execution-role"]
        ))

        # =========================================================================
        # IAM Roles for Backup and Restore Lambdas (separate, least privilege)
        # =========================================================================
        # Backup role: read allowed source memories, write snapshots to the bucket.
        self.backup_role = iam.Role(
            self, "BackupRole",
            role_name="agentcore-memory-backup-role",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"
                )
            ]
        )
        self.backup_role.apply_removal_policy(RemovalPolicy.DESTROY)

        # Write new snapshot objects and read them back for validation (no delete)
        self.backup_bucket.grant_put(self.backup_role)
        self.backup_bucket.grant_read(self.backup_role)

        self.backup_role.add_to_policy(iam.PolicyStatement(
            sid="AgentCoreMemoryReadAllowedSources",
            effect=iam.Effect.ALLOW,
            actions=[
                "bedrock-agentcore:GetMemory",
                "bedrock-agentcore:ListMemoryRecords",
            ],
            resources=backup_memory_arns
        ))

        # Restore role: read snapshots from the bucket, write to allowed target memories.
        self.restore_role = iam.Role(
            self, "RestoreRole",
            role_name="agentcore-memory-restore-role",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"
                )
            ]
        )
        self.restore_role.apply_removal_policy(RemovalPolicy.DESTROY)

        # Read-only access to snapshots
        self.backup_bucket.grant_read(self.restore_role)

        # GetMemory (strategy mapping) and ListMemoryRecords (post-restore count)
        # are called on the target memory, plus BatchCreateMemoryRecords to write.
        self.restore_role.add_to_policy(iam.PolicyStatement(
            sid="AgentCoreMemoryWriteAllowedTargets",
            effect=iam.Effect.ALLOW,
            actions=[
                "bedrock-agentcore:GetMemory",
                "bedrock-agentcore:ListMemoryRecords",
                "bedrock-agentcore:BatchCreateMemoryRecords",
            ],
            resources=restore_memory_arns
        ))

        # =========================================================================
        # Lambda Functions
        # =========================================================================
        lambda_code_path = os.path.join(os.path.dirname(__file__), "..", "lambda")

        # Custom Resource Lambda (Memory CRUD)
        self.cr_lambda = lambda_.Function(
            self, "MemoryCustomResourceHandler",
            function_name="agentcore-memory-cr-handler",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="memory_cr_handler.handler",
            code=lambda_.Code.from_asset(lambda_code_path),
            memory_size=256,
            timeout=Duration.minutes(10),
            role=self.cr_role,
        )

        # Backup Lambda
        self.backup_lambda = lambda_.Function(
            self, "MemoryBackupHandler",
            function_name="agentcore-memory-backup",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="backup_handler.handler",
            code=lambda_.Code.from_asset(lambda_code_path),
            memory_size=1024,  # More memory for large snapshots
            timeout=Duration.minutes(15),  # Long timeout for large memories
            role=self.backup_role,
            environment={
                "BACKUP_BUCKET": self.backup_bucket.bucket_name,
                "BACKUP_PREFIX": "memory-snapshots",
                "REGION": self.region,
                "ALLOWED_MEMORY_PREFIXES": ",".join(self.backup_source_prefixes),
            }
        )

        # Restore Lambda
        self.restore_lambda = lambda_.Function(
            self, "MemoryRestoreHandler",
            function_name="agentcore-memory-restore",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="restore_handler.handler",
            code=lambda_.Code.from_asset(lambda_code_path),
            memory_size=1024,
            timeout=Duration.minutes(15),
            role=self.restore_role,
            environment={
                "BACKUP_BUCKET": self.backup_bucket.bucket_name,
                "REGION": self.region,
                "ALLOWED_MEMORY_PREFIXES": ",".join(self.restore_target_prefixes),
            }
        )

        # =========================================================================
        # Operator Policy (who may invoke backup/restore)
        # =========================================================================
        # The Lambdas act with their own roles, so invoking them is a privileged
        # action. Attach this policy only to the operators/automation that run
        # backups and restores, and avoid broad lambda:InvokeFunction grants
        # (e.g. on "*") elsewhere in the account.
        self.operator_policy = iam.ManagedPolicy(
            self, "BackupRestoreOperatorPolicy",
            description="Allows invoking the AgentCore Memory backup and restore Lambdas",
            statements=[
                iam.PolicyStatement(
                    sid="InvokeBackupRestore",
                    effect=iam.Effect.ALLOW,
                    actions=["lambda:InvokeFunction"],
                    resources=[
                        self.backup_lambda.function_arn,
                        self.restore_lambda.function_arn,
                    ]
                )
            ]
        )

        # =========================================================================
        # Custom Resource Provider and Memory Resource
        # =========================================================================
        self.cr_provider = cr.Provider(
            self, "MemoryProvider",
            on_event_handler=self.cr_lambda,
            log_retention=logs.RetentionDays.ONE_WEEK,
        )

        memory_props = {
            "MemoryName": memory_name,
            "Description": f"AgentCore Memory ({self.region})",
            "EventExpiryDuration": 30,
            "Region": self.region,
            "MemoryStrategies": json.dumps(self.memory_strategies),
        }

        self.memory_resource = CustomResource(
            self, "MemoryResource",
            service_token=self.cr_provider.service_token,
            properties=memory_props,
        )

        # Extract memory ID from Custom Resource
        self.memory_id = self.memory_resource.get_att_string("MemoryId")

        # =========================================================================
        # Outputs
        # =========================================================================
        CfnOutput(
            self, "MemoryId",
            value=self.memory_id,
            description="AgentCore Memory ID"
        )

        CfnOutput(
            self, "MemoryName",
            value=memory_name,
            description="AgentCore Memory Name"
        )

        CfnOutput(
            self, "MemoryRegion",
            value=self.region,
            description="AgentCore Memory Region"
        )

        CfnOutput(
            self, "BackupBucketName",
            value=self.backup_bucket.bucket_name,
            description="S3 Bucket for Memory Snapshots"
        )

        CfnOutput(
            self, "BackupLambdaArn",
            value=self.backup_lambda.function_arn,
            description="Backup Lambda Function ARN"
        )

        CfnOutput(
            self, "RestoreLambdaArn",
            value=self.restore_lambda.function_arn,
            description="Restore Lambda Function ARN"
        )

        CfnOutput(
            self, "OperatorPolicyArn",
            value=self.operator_policy.managed_policy_arn,
            description="Managed policy to attach to principals allowed to run backup/restore"
        )

    def _memory_arns(self, prefixes: list) -> list:
        """IAM resource ARNs for memories whose IDs start with the given prefixes."""
        return [
            f"arn:aws:bedrock-agentcore:{self.region}:{self.account}:memory/{prefix}*"
            for prefix in prefixes
        ]


# Memory names: a letter followed by letters, digits or underscores.
_PREFIX_PATTERN = re.compile(r'^[a-zA-Z][a-zA-Z0-9_]{0,47}$')


def _validate_prefixes(prefixes: list, param_name: str) -> list:
    """Reject empty or wildcard prefixes so IAM never falls back to memory/*."""
    if isinstance(prefixes, str):
        prefixes = [p.strip() for p in prefixes.split(",") if p.strip()]
    if not prefixes:
        raise ValueError(f"{param_name} must contain at least one memory name prefix")
    for prefix in prefixes:
        if not isinstance(prefix, str) or not _PREFIX_PATTERN.match(prefix):
            raise ValueError(
                f"{param_name}: invalid memory name prefix {prefix!r} "
                "(must start with a letter and contain only letters, digits and underscores)"
            )
    return list(prefixes)

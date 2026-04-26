#!/bin/bash
# scripts/common.sh - Shared variables and functions
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

cd "$PROJECT_ROOT"

if [ -f .env ]; then
    export $(grep -v '^#' .env | xargs)
fi
export AWS_PAGER=""

# EMAIL is read exclusively from .env (loaded above).
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

DB_NAME=$(echo "$PROJECT_NAME" | tr '-' '_')

CRAWLER_ROLE_NAME="${PROJECT_NAME}-crawler-role"
GLUE_JOB_ROLE_NAME="${PROJECT_NAME}-glue-job-role"

CRAWLER_NAME="${PROJECT_NAME}-crawler"
GOLD_CRAWLER_NAME="${PROJECT_NAME}-gold-crawler"
GLUE_JOB_NAME="${PROJECT_NAME}-gold-job"

LAMBDA_JSON_NAME="${PROJECT_NAME}-json"
LAMBDA_CSV_NAME="${PROJECT_NAME}-csv"

TOPIC_NAME="${PROJECT_NAME}-notifications"
TOPIC_ARN=$(aws sns list-topics --query "Topics[?contains(TopicArn, '$TOPIC_NAME')].TopicArn | [0]" --output text 2>/dev/null || true)

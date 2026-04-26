#!/bin/bash
# scripts/gold.sh - Runs the Glue Job Gold, waits, and starts the Gold crawler
set -e

source "$(dirname "$0")/common.sh"

echo "⚙️  Starting Glue Job Gold: $GLUE_JOB_NAME..."
JOB_RUN_ID=$(aws glue start-job-run --job-name "$GLUE_JOB_NAME" --arguments '{"--BUCKET_NAME":"'"$BUCKET_NAME"'"}' --query 'JobRunId' --output text)
echo "   🆔 Job Run ID: $JOB_RUN_ID"

# Wait for the Glue Job Gold to finish (polling)
echo "⏳ Waiting for Glue Job Gold to finish (timeout 10 min)..."
MAX_WAIT=600
ELAPSED=0
INTERVAL=15
JOB_STATUS="RUNNING"

while [ "$ELAPSED" -lt "$MAX_WAIT" ]; do
    JOB_STATUS=$(aws glue get-job-run --job-name "$GLUE_JOB_NAME" --run-id "$JOB_RUN_ID" --query 'JobRun.State' --output text 2>/dev/null || echo "UNKNOWN")
    
    if [ "$JOB_STATUS" == "SUCCEEDED" ]; then
        echo "   ✅ Glue Job Gold completed successfully."
        break
    elif [ "$JOB_STATUS" == "FAILED" ] || [ "$JOB_STATUS" == "STOPPED" ] || [ "$JOB_STATUS" == "TIMEOUT" ]; then
        echo "   ❌ Glue Job Gold failed with status: $JOB_STATUS"
        exit 1
    fi
    
    sleep $INTERVAL
    ELAPSED=$((ELAPSED + INTERVAL))
    echo "   ⏱️  Current status: $JOB_STATUS (${ELAPSED}s)..."
done

if [ "$JOB_STATUS" != "SUCCEEDED" ] && [ "$ELAPSED" -ge "$MAX_WAIT" ]; then
    echo "   ⏰ Timeout waiting for Glue Job Gold."
    exit 1
fi

# Start Glue Crawler Gold
echo "🕸️  Starting Glue Crawler Gold: $GOLD_CRAWLER_NAME..."
aws glue start-crawler --name "$GOLD_CRAWLER_NAME" 2>/dev/null || true

echo "✅ GOLD complete."

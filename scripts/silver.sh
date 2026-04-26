#!/bin/bash
# scripts/silver.sh - Starts the Silver crawler to catalog Lambda-processed data
set -e

source "$(dirname "$0")/common.sh"

echo "🕸️  Starting Glue Crawler Silver: $CRAWLER_NAME..."
aws glue start-crawler --name "$CRAWLER_NAME" 2>/dev/null || true

echo "✅ SILVER crawler started."

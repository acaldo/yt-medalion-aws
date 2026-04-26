#!/bin/bash
# scripts/setup.sh - Orchestrator: runs init → bronze → silver → gold → athena
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "🚀 Medallion Orchestrator: running the full pipeline..."

bash "$SCRIPT_DIR/init.sh"
bash "$SCRIPT_DIR/bronze.sh"
bash "$SCRIPT_DIR/silver.sh"
bash "$SCRIPT_DIR/gold.sh"
bash "$SCRIPT_DIR/athena.sh"

echo ""
echo "✅ FULL PIPELINE COMPLETE."

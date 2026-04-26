#!/bin/bash
# setup.sh - Medallion Orchestrator Wrapper
# Delegates execution to scripts/setup.sh

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
bash "$SCRIPT_DIR/scripts/setup.sh"

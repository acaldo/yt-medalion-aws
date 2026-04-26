#!/bin/bash
# scripts/bronze.sh - Raw data load to Bronze layer
set -e

source "$(dirname "$0")/common.sh"

echo "📤 Loading data to Bronze and triggering ETL..."
if [ -d "data" ]; then
    for FILE_PATH in data/*; do
        if [ -f "$FILE_PATH" ]; then
            FILENAME=$(basename "$FILE_PATH")
            REGION=${FILENAME:0:2}
            TEMP_NAME=${FILENAME:2}
            CLEAN_FILENAME=${TEMP_NAME#_}
            
            if [[ "$FILENAME" == *"category"* ]]; then
                TABLE="categories"
            else
                TABLE="videos"
            fi
            
            S3_PATH="bronze/$TABLE/region=$REGION/$CLEAN_FILENAME"
            
            if ! aws s3api head-object --bucket "$BUCKET_NAME" --key "$S3_PATH" 2>/dev/null; then
                echo "   ⬆️ Uploading $FILENAME -> $S3_PATH (Triggers ETL)"
                aws s3 cp "$FILE_PATH" "s3://$BUCKET_NAME/$S3_PATH" > /dev/null
            else
                echo "   ⏭️  $FILENAME already exists at $S3_PATH"
            fi
        fi
    done
fi

echo "✅ BRONZE loaded."

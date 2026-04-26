#!/bin/bash
# scripts/athena.sh - Configures Athena: policies, ensures infrastructure, starts crawlers, shows instructions
set -e

source "$(dirname "$0")/common.sh"

echo "🏛️  Configuring ATHENA for: $PROJECT_NAME..."

# 1. Ensure S3 prefix for Athena results
aws s3api head-object --bucket "$BUCKET_NAME" --key "athena-results/" 2>/dev/null || \
aws s3api put-object --bucket "$BUCKET_NAME" --key "athena-results/" > /dev/null

# 2. Ensure project IAM Role has Athena policy
echo "⚖️  Ensuring AthenaAccess policy on role $PROJECT_NAME..."
TRUST_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
ATHENA_INLINE_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["athena:StartQueryExecution","athena:GetQueryExecution","athena:GetQueryResults","athena:ListDataCatalogs","athena:ListDatabases","athena:ListTableMetadata","athena:ListWorkGroups"],"Resource":"*"},{"Effect":"Allow","Action":["glue:GetDatabase","glue:GetDatabases","glue:GetTable","glue:GetTables","glue:GetPartition","glue:GetPartitions"],"Resource":"*"},{"Effect":"Allow","Action":["s3:GetObject","s3:ListBucket","s3:PutObject"],"Resource":["arn:aws:s3:::'"$BUCKET_NAME"'","arn:aws:s3:::'"$BUCKET_NAME"'/*"]}]}'

if ! aws iam get-role --role-name "$PROJECT_NAME" 2>/dev/null > /dev/null; then
    aws iam create-role --role-name "$PROJECT_NAME" --assume-role-policy-document "$TRUST_POLICY" > /dev/null
fi
aws iam put-role-policy --role-name "$PROJECT_NAME" --policy-name "AthenaAccess" --policy-document "$ATHENA_INLINE_POLICY" > /dev/null

# 3. Ensure Glue Database
echo "🗂️  Ensuring Glue Database: $DB_NAME..."
if ! aws glue get-database --name "$DB_NAME" 2>/dev/null > /dev/null; then
    aws glue create-database --database-input "{\"Name\":\"$DB_NAME\",\"Description\":\"Medallion architecture database for $PROJECT_NAME\"}" > /dev/null
    echo "   ✅ Glue Database created."
fi

# 4. Ensure Glue Crawler Silver
echo "🕸️  Ensuring Glue Crawler Silver: $CRAWLER_NAME..."
CRAWLER_TRUST='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"glue.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
CRAWLER_S3_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:ListBucket"],"Resource":["arn:aws:s3:::'"$BUCKET_NAME"'","arn:aws:s3:::'"$BUCKET_NAME"'/*"]}]}'

if ! aws iam get-role --role-name "$CRAWLER_ROLE_NAME" 2>/dev/null > /dev/null; then
    aws iam create-role --role-name "$CRAWLER_ROLE_NAME" --assume-role-policy-document "$CRAWLER_TRUST" > /dev/null
    aws iam attach-role-policy --role-name "$CRAWLER_ROLE_NAME" --policy-arn "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole" > /dev/null
    aws iam put-role-policy --role-name "$CRAWLER_ROLE_NAME" --policy-name "CrawlerS3Access" --policy-document "$CRAWLER_S3_POLICY" > /dev/null
fi

if ! aws glue get-crawler --name "$CRAWLER_NAME" 2>/dev/null > /dev/null; then
    aws glue create-crawler \
        --name "$CRAWLER_NAME" \
        --role "arn:aws:iam::$ACCOUNT_ID:role/$CRAWLER_ROLE_NAME" \
        --database-name "$DB_NAME" \
        --targets "{\"S3Targets\":[{\"Path\":\"s3://$BUCKET_NAME/silver/\"}]}" \
        --schema-change-policy "{\"UpdateBehavior\":\"UPDATE_IN_DATABASE\",\"DeleteBehavior\":\"DEPRECATE_IN_DATABASE\"}" > /dev/null
    echo "   ✅ Glue Crawler Silver created."
fi

# 5. Ensure Glue Crawler Gold
echo "🕸️  Ensuring Glue Crawler Gold: $GOLD_CRAWLER_NAME..."
if ! aws glue get-crawler --name "$GOLD_CRAWLER_NAME" 2>/dev/null > /dev/null; then
    aws glue create-crawler \
        --name "$GOLD_CRAWLER_NAME" \
        --role "arn:aws:iam::$ACCOUNT_ID:role/$CRAWLER_ROLE_NAME" \
        --database-name "$DB_NAME" \
        --targets "{\"S3Targets\":[{\"Path\":\"s3://$BUCKET_NAME/gold/\"}]}" \
        --schema-change-policy "{\"UpdateBehavior\":\"UPDATE_IN_DATABASE\",\"DeleteBehavior\":\"DEPRECATE_IN_DATABASE\"}" > /dev/null
    echo "   ✅ Glue Crawler Gold created."
fi

# 6. Create / Update Athena Workgroup with Output Location
echo "🏛️  Configuring Athena Workgroup..."
WORKGROUP_NAME="${PROJECT_NAME}-wg"
WORKGROUP_CONFIG='{
  "ResultConfigurationUpdates": {
    "OutputLocation": "s3://'"$BUCKET_NAME"'/athena-results/",
    "RemoveEncryptionConfiguration": false
  },
  "EnforceWorkGroupConfiguration": false
}'

if aws athena get-work-group --work-group "$WORKGROUP_NAME" 2>/dev/null > /dev/null; then
    aws athena update-work-group \
        --work-group "$WORKGROUP_NAME" \
        --configuration-updates "$WORKGROUP_CONFIG" > /dev/null
    echo "   ✅ Workgroup '$WORKGROUP_NAME' updated."
else
    aws athena create-work-group \
        --name "$WORKGROUP_NAME" \
        --configuration "{\"ResultConfiguration\":{\"OutputLocation\":\"s3://$BUCKET_NAME/athena-results/\"}}" \
        --description "Workgroup for $PROJECT_NAME" > /dev/null
    echo "   ✅ Workgroup '$WORKGROUP_NAME' created."
fi

# 7. Start both crawlers to catalog tables
echo "🔄 Starting crawlers to catalog tables..."
aws glue start-crawler --name "$CRAWLER_NAME" 2>/dev/null || true
aws glue start-crawler --name "$GOLD_CRAWLER_NAME" 2>/dev/null || true

# 8. SNS Notification
echo "📬 Sending notification..."
if [ -n "$TOPIC_ARN" ] && [ "$TOPIC_ARN" != "None" ]; then
    aws sns publish \
        --topic-arn "$TOPIC_ARN" \
        --subject "[$PROJECT_NAME] Athena Configured" \
        --message "The Athena environment for $PROJECT_NAME is ready.

Database: $DB_NAME
Crawlers started: $CRAWLER_NAME, $GOLD_CRAWLER_NAME
Query result location: s3://$BUCKET_NAME/athena-results/

Tables will be discovered automatically when crawlers finish." > /dev/null || true
fi

echo ""
echo "✅ ATHENA ready."
echo ""
echo "📝 To query from Athena:"
echo "   1. Go to AWS Console → Athena"
echo "   2. Top left, switch the Workgroup to: $WORKGROUP_NAME"
echo "      (Output Location is already set to s3://$BUCKET_NAME/athena-results/)"
echo "   3. Select database: $DB_NAME"
echo "   4. Wait for crawlers to finish (check Glue → Crawlers)"
echo ""
echo "   Expected Silver tables: categories, videos"
echo "   Expected Gold tables:  video_categories_enriched, category_performance, channel_performance, top_videos_by_region"

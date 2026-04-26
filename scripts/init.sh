#!/bin/bash
# scripts/init.sh - Base infrastructure (bucket, IAM, SNS, Glue DB, Crawlers, Lambdas, Job, Triggers)
set -e

source "$(dirname "$0")/common.sh"

echo "🚀 Starting INFRASTRUCTURE setup for: $PROJECT_NAME..."

# 1. Main Bucket
if ! aws s3api head-bucket --bucket "$BUCKET_NAME" 2>/dev/null; then
    echo "🆕 Creating bucket: $BUCKET_NAME..."
    aws s3api create-bucket --bucket "$BUCKET_NAME" --region "$AWS_REGION" \
        $( [ "$AWS_REGION" != "us-east-1" ] && echo "--create-bucket-configuration LocationConstraint=$AWS_REGION" ) > /dev/null
fi

# 2. Base Structure
for PREFIX in "bronze/" "silver/" "gold/" "glue-scripts/" "glue-temp/" "athena-results/"; do
    aws s3api head-object --bucket "$BUCKET_NAME" --key "$PREFIX" 2>/dev/null || \
    aws s3api put-object --bucket "$BUCKET_NAME" --key "$PREFIX" > /dev/null
done

# 3. Lifecycle (Bronze only)
if ! aws s3api get-bucket-lifecycle-configuration --bucket "$BUCKET_NAME" 2>/dev/null | grep -q "BronzeToGlacierDeepArchive"; then
    echo "⚖️ Configuring Lifecycle for bronze/..."
    LIFECYCLE_CONFIG='{"Rules":[{"ID":"BronzeToGlacierDeepArchive","Status":"Enabled","Filter":{"Prefix":"bronze/"},"Transitions":[{"Days":30,"StorageClass":"DEEP_ARCHIVE"}]}]}'
    aws s3api put-bucket-lifecycle-configuration --bucket "$BUCKET_NAME" --lifecycle-configuration "$LIFECYCLE_CONFIG"
fi

# 4. SNS Topic for Notifications
echo "📬 Configuring SNS Topic..."
if [ -z "$TOPIC_ARN" ] || [ "$TOPIC_ARN" == "None" ]; then
    TOPIC_ARN=$(aws sns create-topic --name "$TOPIC_NAME" --query 'TopicArn' --output text)
    echo "   ✅ SNS Topic created: $TOPIC_ARN"
fi

SUB_ARN=$(aws sns list-subscriptions-by-topic --topic-arn "$TOPIC_ARN" --query "Subscriptions[?Protocol=='email' && Endpoint=='$EMAIL'].SubscriptionArn | [0]" --output text 2>/dev/null || true)
if [ -z "$SUB_ARN" ] || [ "$SUB_ARN" == "None" ] || [ "$SUB_ARN" == "PendingConfirmation" ]; then
    aws sns subscribe --topic-arn "$TOPIC_ARN" --protocol email --notification-endpoint "$EMAIL" > /dev/null
    echo "   📧 Email subscription created for: $EMAIL"
    echo "   ⚠️  IMPORTANT: Check your email and confirm the SNS subscription."
fi

# 5. IAM Role for Lambdas + Athena
echo "⚖️ Syncing IAM Role for Lambdas..."
TRUST_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
S3_INLINE_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject"],"Resource":"arn:aws:s3:::'"$BUCKET_NAME"'/*"},{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":"arn:aws:s3:::'"$BUCKET_NAME"'"}]}'
GLUE_INLINE_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["glue:StartCrawler","glue:GetCrawler","glue:GetCrawlerMetrics","glue:GetDatabase","glue:GetTable","glue:GetPartitions"],"Resource":"*"}]}'
SNS_INLINE_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sns:Publish","Resource":"'"$TOPIC_ARN"'"}]}'
ATHENA_INLINE_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["athena:StartQueryExecution","athena:GetQueryExecution","athena:GetQueryResults","athena:ListDataCatalogs","athena:ListDatabases","athena:ListTableMetadata","athena:ListWorkGroups"],"Resource":"*"},{"Effect":"Allow","Action":["glue:GetDatabase","glue:GetDatabases","glue:GetTable","glue:GetTables","glue:GetPartition","glue:GetPartitions"],"Resource":"*"},{"Effect":"Allow","Action":["s3:GetObject","s3:ListBucket","s3:PutObject"],"Resource":["arn:aws:s3:::'"$BUCKET_NAME"'","arn:aws:s3:::'"$BUCKET_NAME"'/*"]}]}'

if ! aws iam get-role --role-name "$PROJECT_NAME" 2>/dev/null > /dev/null; then
    aws iam create-role --role-name "$PROJECT_NAME" --assume-role-policy-document "$TRUST_POLICY" > /dev/null
fi
aws iam attach-role-policy --role-name "$PROJECT_NAME" --policy-arn "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole" > /dev/null
aws iam put-role-policy --role-name "$PROJECT_NAME" --policy-name "S3ProjectAccess" --policy-document "$S3_INLINE_POLICY" > /dev/null
aws iam put-role-policy --role-name "$PROJECT_NAME" --policy-name "GlueAccess" --policy-document "$GLUE_INLINE_POLICY" > /dev/null
aws iam put-role-policy --role-name "$PROJECT_NAME" --policy-name "SNSPublish" --policy-document "$SNS_INLINE_POLICY" > /dev/null
aws iam put-role-policy --role-name "$PROJECT_NAME" --policy-name "AthenaAccess" --policy-document "$ATHENA_INLINE_POLICY" > /dev/null

# 6. IAM Role for Glue Crawler
echo "⚖️ Syncing IAM Role for Glue Crawler..."
CRAWLER_TRUST='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"glue.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
CRAWLER_S3_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:ListBucket"],"Resource":["arn:aws:s3:::'"$BUCKET_NAME"'","arn:aws:s3:::'"$BUCKET_NAME"'/*"]}]}'

if ! aws iam get-role --role-name "$CRAWLER_ROLE_NAME" 2>/dev/null > /dev/null; then
    aws iam create-role --role-name "$CRAWLER_ROLE_NAME" --assume-role-policy-document "$CRAWLER_TRUST" > /dev/null
fi
aws iam attach-role-policy --role-name "$CRAWLER_ROLE_NAME" --policy-arn "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole" > /dev/null
aws iam put-role-policy --role-name "$CRAWLER_ROLE_NAME" --policy-name "CrawlerS3Access" --policy-document "$CRAWLER_S3_POLICY" > /dev/null

# 7. IAM Role for Glue Job
echo "⚖️ Syncing IAM Role for Glue Job..."
GLUE_JOB_TRUST='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"glue.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
GLUE_JOB_S3_POLICY='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:ListBucket","s3:DeleteObject"],"Resource":["arn:aws:s3:::'"$BUCKET_NAME"'","arn:aws:s3:::'"$BUCKET_NAME"'/*"]}]}'

if ! aws iam get-role --role-name "$GLUE_JOB_ROLE_NAME" 2>/dev/null > /dev/null; then
    aws iam create-role --role-name "$GLUE_JOB_ROLE_NAME" --assume-role-policy-document "$GLUE_JOB_TRUST" > /dev/null
fi
aws iam attach-role-policy --role-name "$GLUE_JOB_ROLE_NAME" --policy-arn "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole" > /dev/null
aws iam put-role-policy --role-name "$GLUE_JOB_ROLE_NAME" --policy-name "GlueJobS3Access" --policy-document "$GLUE_JOB_S3_POLICY" > /dev/null

# Wait for roles to propagate
sleep 5

# 8. Glue Database
echo "🗂️  Configuring Glue Database: $DB_NAME..."
if ! aws glue get-database --name "$DB_NAME" 2>/dev/null > /dev/null; then
    aws glue create-database --database-input "{\"Name\":\"$DB_NAME\",\"Description\":\"Medallion architecture database for $PROJECT_NAME\"}" > /dev/null
    echo "   ✅ Glue Database created."
fi

# 8.5 Athena Workgroup
WORKGROUP_NAME="${PROJECT_NAME}-wg"
echo "🏛️  Configuring Athena Workgroup: $WORKGROUP_NAME..."
if aws athena get-work-group --work-group "$WORKGROUP_NAME" 2>/dev/null > /dev/null; then
    aws athena update-work-group \
        --work-group "$WORKGROUP_NAME" \
        --configuration-updates '{"ResultConfigurationUpdates":{"OutputLocation":"s3://'"$BUCKET_NAME"'/athena-results/"},"EnforceWorkGroupConfiguration":false}' > /dev/null
    echo "   ✅ Workgroup updated."
else
    aws athena create-work-group \
        --name "$WORKGROUP_NAME" \
        --configuration "{\"ResultConfiguration\":{\"OutputLocation\":\"s3://$BUCKET_NAME/athena-results/\"}}" \
        --description "Workgroup for $PROJECT_NAME" > /dev/null
    echo "   ✅ Workgroup created."
fi

# 9. Glue Crawler Silver
echo "🕸️  Configuring Glue Crawler Silver: $CRAWLER_NAME..."
if ! aws glue get-crawler --name "$CRAWLER_NAME" 2>/dev/null > /dev/null; then
    aws glue create-crawler \
        --name "$CRAWLER_NAME" \
        --role "arn:aws:iam::$ACCOUNT_ID:role/$CRAWLER_ROLE_NAME" \
        --database-name "$DB_NAME" \
        --targets "{\"S3Targets\":[{\"Path\":\"s3://$BUCKET_NAME/silver/\"}]}" \
        --schedule "cron(0 2 * * ? *)" \
        --schema-change-policy "{\"UpdateBehavior\":\"UPDATE_IN_DATABASE\",\"DeleteBehavior\":\"DEPRECATE_IN_DATABASE\"}" > /dev/null
    echo "   ✅ Glue Crawler Silver created."
else
    aws glue update-crawler \
        --name "$CRAWLER_NAME" \
        --role "arn:aws:iam::$ACCOUNT_ID:role/$CRAWLER_ROLE_NAME" \
        --targets "{\"S3Targets\":[{\"Path\":\"s3://$BUCKET_NAME/silver/\"}]}" \
        --schema-change-policy "{\"UpdateBehavior\":\"UPDATE_IN_DATABASE\",\"DeleteBehavior\":\"DEPRECATE_IN_DATABASE\"}" > /dev/null
fi

# 10. Glue Crawler Gold
echo "🕸️  Configuring Glue Crawler Gold: $GOLD_CRAWLER_NAME..."
if ! aws glue get-crawler --name "$GOLD_CRAWLER_NAME" 2>/dev/null > /dev/null; then
    aws glue create-crawler \
        --name "$GOLD_CRAWLER_NAME" \
        --role "arn:aws:iam::$ACCOUNT_ID:role/$CRAWLER_ROLE_NAME" \
        --database-name "$DB_NAME" \
        --targets "{\"S3Targets\":[{\"Path\":\"s3://$BUCKET_NAME/gold/\"}]}" \
        --schedule "cron(0 3 * * ? *)" \
        --schema-change-policy "{\"UpdateBehavior\":\"UPDATE_IN_DATABASE\",\"DeleteBehavior\":\"DEPRECATE_IN_DATABASE\"}" > /dev/null
    echo "   ✅ Glue Crawler Gold created."
else
    aws glue update-crawler \
        --name "$GOLD_CRAWLER_NAME" \
        --role "arn:aws:iam::$ACCOUNT_ID:role/$CRAWLER_ROLE_NAME" \
        --targets "{\"S3Targets\":[{\"Path\":\"s3://$BUCKET_NAME/gold/\"}]}" \
        --schema-change-policy "{\"UpdateBehavior\":\"UPDATE_IN_DATABASE\",\"DeleteBehavior\":\"DEPRECATE_IN_DATABASE\"}" > /dev/null
fi

# 11. Upload Glue Job script to S3
echo "📤 Uploading Glue Job script to S3..."
aws s3 cp glue/gold_job.py "s3://$BUCKET_NAME/glue-scripts/gold_job.py" > /dev/null

# 12. Create / Update Glue Job
echo "⚙️  Configuring Glue Job: $GLUE_JOB_NAME..."

CMD_JSON=$(cat <<EOF
{
  "Name": "glueetl",
  "ScriptLocation": "s3://${BUCKET_NAME}/glue-scripts/gold_job.py",
  "PythonVersion": "3.9"
}
EOF
)

DEFAULT_ARGS_JSON=$(cat <<EOF
{
  "--TempDir": "s3://${BUCKET_NAME}/glue-temp/",
  "--job-bookmark-option": "job-bookmark-disable",
  "--enable-metrics": "true",
  "--enable-continuous-cloudwatch-log": "true",
  "--BUCKET_NAME": "${BUCKET_NAME}"
}
EOF
)

if ! aws glue get-job --job-name "$GLUE_JOB_NAME" 2>/dev/null > /dev/null; then
    aws glue create-job \
        --name "$GLUE_JOB_NAME" \
        --role "arn:aws:iam::$ACCOUNT_ID:role/$GLUE_JOB_ROLE_NAME" \
        --command "$CMD_JSON" \
        --default-arguments "$DEFAULT_ARGS_JSON" \
        --glue-version "4.0" \
        --worker-type "G.1X" \
        --number-of-workers 2 \
        --timeout 60 \
        --max-retries 0 > /dev/null
    echo "   ✅ Glue Job created."
else
    JOB_UPDATE_JSON=$(cat <<EOF
{
  "Role": "arn:aws:iam::${ACCOUNT_ID}:role/${GLUE_JOB_ROLE_NAME}",
  "Command": {
    "Name": "glueetl",
    "ScriptLocation": "s3://${BUCKET_NAME}/glue-scripts/gold_job.py",
    "PythonVersion": "3.9"
  },
  "DefaultArguments": {
    "--TempDir": "s3://${BUCKET_NAME}/glue-temp/",
    "--job-bookmark-option": "job-bookmark-disable",
    "--enable-metrics": "true",
    "--enable-continuous-cloudwatch-log": "true",
    "--BUCKET_NAME": "${BUCKET_NAME}"
  },
  "GlueVersion": "4.0",
  "WorkerType": "G.1X",
  "NumberOfWorkers": 2,
  "Timeout": 60,
  "MaxRetries": 0
}
EOF
)
    aws glue update-job --job-name "$GLUE_JOB_NAME" --job-update "$JOB_UPDATE_JSON" > /dev/null
    echo "   ✅ Glue Job updated."
fi

# 13. Lambda JSON Deployment
echo "λ Configuring Lambda JSON Function..."
LAMBDA_JSON_DIR="lambda/json_to_parquet"
ZIP_JSON="lambda_json.zip"
(cd "$LAMBDA_JSON_DIR" && zip -r "../../$ZIP_JSON" . > /dev/null)
LAYER_ARN="arn:aws:lambda:$AWS_REGION:336392948345:layer:AWSSDKPandas-Python312:13"

if aws lambda get-function --function-name "$LAMBDA_JSON_NAME" 2>/dev/null > /dev/null; then
    aws lambda update-function-code --function-name "$LAMBDA_JSON_NAME" --zip-file "fileb://$ZIP_JSON" > /dev/null
else
    aws lambda create-function --function-name "$LAMBDA_JSON_NAME" --runtime python3.12 --role "arn:aws:iam::$ACCOUNT_ID:role/$PROJECT_NAME" \
        --handler lambda_function.lambda_handler --layers "$LAYER_ARN" --timeout 60 --memory-size 512 --zip-file "fileb://$ZIP_JSON" > /dev/null
fi
rm -f "$ZIP_JSON"

# 14. Lambda CSV Deployment
echo "λ Configuring Lambda CSV Function..."
LAMBDA_CSV_DIR="lambda/csv_to_parquet"
ZIP_CSV="lambda_csv.zip"
(cd "$LAMBDA_CSV_DIR" && zip -r "../../$ZIP_CSV" . > /dev/null)

if aws lambda get-function --function-name "$LAMBDA_CSV_NAME" 2>/dev/null > /dev/null; then
    aws lambda update-function-code --function-name "$LAMBDA_CSV_NAME" --zip-file "fileb://$ZIP_CSV" > /dev/null
else
    aws lambda create-function --function-name "$LAMBDA_CSV_NAME" --runtime python3.12 --role "arn:aws:iam::$ACCOUNT_ID:role/$PROJECT_NAME" \
        --handler lambda_function.lambda_handler --layers "$LAYER_ARN" --timeout 120 --memory-size 1024 --zip-file "fileb://$ZIP_CSV" > /dev/null
fi
rm -f "$ZIP_CSV"

# 15. Configure S3 Triggers
echo "🔔 Configuring S3 Triggers for automation..."
aws lambda add-permission \
    --function-name "$LAMBDA_JSON_NAME" \
    --statement-id s3-trigger-json \
    --action "lambda:InvokeFunction" \
    --principal s3.amazonaws.com \
    --source-arn "arn:aws:s3:::$BUCKET_NAME" 2>/dev/null || true

aws lambda add-permission \
    --function-name "$LAMBDA_CSV_NAME" \
    --statement-id s3-trigger-csv \
    --action "lambda:InvokeFunction" \
    --principal s3.amazonaws.com \
    --source-arn "arn:aws:s3:::$BUCKET_NAME" 2>/dev/null || true

NOTIFICATION_CONFIG='{
  "LambdaFunctionConfigurations": [
    {
      "LambdaFunctionArn": "arn:aws:lambda:'"$AWS_REGION"':'"$ACCOUNT_ID"':function:'"$LAMBDA_JSON_NAME"'",
      "Events": ["s3:ObjectCreated:*"],
      "Filter": {
        "Key": {
          "FilterRules": [
            { "Name": "Prefix", "Value": "bronze/categories/" },
            { "Name": "Suffix", "Value": ".json" }
          ]
        }
      }
    },
    {
      "LambdaFunctionArn": "arn:aws:lambda:'"$AWS_REGION"':'"$ACCOUNT_ID"':function:'"$LAMBDA_CSV_NAME"'",
      "Events": ["s3:ObjectCreated:*"],
      "Filter": {
        "Key": {
          "FilterRules": [
            { "Name": "Prefix", "Value": "bronze/videos/" },
            { "Name": "Suffix", "Value": ".csv" }
          ]
        }
      }
    }
  ]
}'

aws s3api put-bucket-notification-configuration \
    --bucket "$BUCKET_NAME" \
    --notification-configuration "$NOTIFICATION_CONFIG"

echo "✅ INFRASTRUCTURE ready."

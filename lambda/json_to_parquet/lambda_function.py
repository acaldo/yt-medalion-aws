import awswrangler as wr
import pandas as pd
import os
import urllib.parse
import logging
import re

# Logger configuration for CloudWatch
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def validate_category_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Validate and clean the category reference data.
    """
    if df.empty:
        raise ValueError("Empty DataFrame — no category items found")

    required_cols = {"id", "snippet.title"}
    actual_cols = set(df.columns)
    missing = required_cols - actual_cols
    if missing:
        logger.warning(f"Missing expected columns: {missing}. Available: {actual_cols}")

    if "id" in df.columns:
        before = len(df)
        df = df.drop_duplicates(subset=["id"], keep="last")
        after = len(df)
        if before != after:
            logger.info(f"  Removed {before - after} duplicate categories")

    return df

def lambda_handler(event, context):
    try:
        # 1. Data retrieval (Event or Manual)
        if 'Records' in event:
            bucket = event['Records'][0]['s3']['bucket']['name']
            key = urllib.parse.unquote_plus(event['Records'][0]['s3']['object']['key'], encoding='utf-8')
        else:
            bucket = event.get('bucket')
            key = event.get('key')

        if not bucket or not key:
            logger.error("No bucket/key found.")
            return

        # 2. JSON only
        if not key.endswith('.json'):
            return

        logger.info(f"PROCESSING: s3://{bucket}/{key}")

        # 3. Extract metadata from path (Hive Style)
        # Example: bronze/categories/region=CA/category_id.json
        # Regex to extract region
        match = re.search(r'region=([A-Z]{2})', key)
        region = match.group(1) if match else "unknown"
        
        # Determine table name from path
        # parts = ['bronze', 'categories', 'region=CA', 'category_id.json']
        parts = key.split('/')
        table_name = parts[1] if len(parts) > 1 else "unknown"

        # 4. Read and Normalize
        df_raw = wr.s3.read_json(path=f"s3://{bucket}/{key}")
        
        if 'items' in df_raw.columns:
            df = pd.json_normalize(df_raw['items'].iloc[0])
        else:
            df = df_raw

        # 5. Validate
        if table_name == "categories":
            df = validate_category_data(df)
        
        # Add region column to the DF for partitioning
        df['region'] = region

        # 6. Define output path (Silver)
        # We use the table folder. Athena will read s3://bucket/silver/categories/
        output_path = f"s3://{bucket}/silver/{table_name}/"

        # 7. Write as Partitioned Dataset (Professional)
        # dataset=True creates the region=XX structure automatically based on partition_cols
        wr.s3.to_parquet(
            df=df,
            path=output_path,
            dataset=True,
            partition_cols=['region'],
            mode="overwrite_partitions"
        )
        
        logger.info(f"SUCCESS: {key} -> {output_path} (region={region})")

        return {
            'statusCode': 200,
            'body': f"Synced {table_name} for region {region} to Silver."
        }

    except Exception as e:
        logger.error(f"ERROR: {str(e)}")
        raise e

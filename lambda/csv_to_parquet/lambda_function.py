import awswrangler as wr
import pandas as pd
import os
import urllib.parse
import logging
import re

logger = logging.getLogger()
logger.setLevel(logging.INFO)

def validate_video_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Validate and clean the video data.
    """
    if df.empty:
        raise ValueError("Empty DataFrame — no video items found")

    required_cols = {"video_id", "title", "channel_title", "category_id", "views", "likes", "dislikes", "comment_count"}
    actual_cols = set(df.columns)
    missing = required_cols - actual_cols
    if missing:
        logger.warning(f"Missing expected columns: {missing}. Available: {actual_cols}")

    # Drop rows without video_id
    if "video_id" in df.columns:
        before = len(df)
        df = df.dropna(subset=["video_id"])
        after = len(df)
        if before != after:
            logger.info(f"  Removed {before - after} rows with missing video_id")

    # Deduplicate by video_id, keeping the latest trending occurrence
    if "video_id" in df.columns and "trending_date" in df.columns:
        before = len(df)
        df = df.sort_values("trending_date").drop_duplicates(subset=["video_id"], keep="last")
        after = len(df)
        if before != after:
            logger.info(f"  Removed {before - after} duplicate video entries")

    # Coerce numeric columns
    for col in ["views", "likes", "dislikes", "comment_count"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)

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

        # 2. CSV only
        if not key.endswith('.csv'):
            return

        logger.info(f"PROCESSING CSV: s3://{bucket}/{key}")

        # 3. Extract metadata from path (Hive Style)
        # Example: bronze/videos/region=CA/CAvideos.csv
        match = re.search(r'region=([A-Z]{2})', key)
        region = match.group(1) if match else "unknown"

        parts = key.split('/')
        table_name = parts[1] if len(parts) > 1 else "unknown"

        # 4. Read CSV
        df = wr.s3.read_csv(path=f"s3://{bucket}/{key}")

        # 5. Validate
        if table_name == "videos":
            df = validate_video_data(df)

        # Add region column to the DF for partitioning
        df['region'] = region

        # 6. Define output path (Silver)
        output_path = f"s3://{bucket}/silver/{table_name}/"

        # 7. Write as Partitioned Dataset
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

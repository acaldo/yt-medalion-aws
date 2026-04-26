# INSTRUCT.md — Step-by-Step Guide for yt-medalion-aws

> This document explains **what each part of the project does**, **why it is done this way**, and **what dependencies/libraries are used** at each stage. It is designed to understand the architecture end-to-end.

---

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [The `.env` File — Central Configuration](#2-the-env-file--central-configuration)
3. [Bronze Layer — Raw Data](#3-bronze-layer--raw-data)
4. [Silver Layer — Lambda Transformation](#4-silver-layer--lambda-transformation)
   - [4.1 The JSON Lambda](#41-the-json-lambda)
   - [4.2 The CSV Lambda](#42-the-csv-lambda)
   - [4.3 The `AWSSDKPandas` Layer](#43-the-awssdkpandas-layer)
5. [Gold Layer — Data Marts with Glue Job Spark](#5-gold-layer--data-marts-with-glue-job-spark)
   - [5.1 Why Spark and not Pandas](#51-why-spark-and-not-pandas)
   - [5.2 The 4 Data Marts](#52-the-4-data-marts)
6. [Glue Data Catalog and Crawlers](#6-glue-data-catalog-and-crawlers)
7. [Athena — SQL Queries](#7-athena--sql-queries)
8. [SNS — Email Notifications](#8-sns--email-notifications)
9. [IAM Roles and Security Policies](#9-iam-roles-and-security-policies)
10. [The Deploy Scripts](#10-the-deploy-scripts)
11. [Complete Step-by-Step Flow](#11-complete-step-by-step-flow)

---

## 1. Architecture Overview

This project implements a **Medallion architecture** on AWS:

```
┌─────────────┐     ┌─────────────┐     ┌─────────────────┐     ┌──────────┐
│   Bronze    │────▶│   Silver    │────▶│      Gold       │────▶│  Athena  │
│  (raw)      │     │ (clean)     │     │  (data marts)   │     │  (SQL)   │
└─────────────┘     └─────────────┘     └─────────────────┘     └──────────┘
      │                   │                     │
   S3:bronze/        S3:silver/           S3:gold/
   JSON/CSV          Parquet              Parquet
   raw files         partitioned          partitioned
```

**Why Medallion?**
- Each layer has a single responsibility.
- If something fails in Gold, Silver remains intact.
- Allows re-processing only what is necessary.
- Facilitates auditing and debugging.

---

## 2. The `.env` File — Central Configuration

### Variables

| Variable | What it is for |
|----------|----------------|
| `AWS_REGION` | Region where all resources are deployed (e.g.: `us-east-1`). |
| `PROJECT_NAME` | Prefix for **all** resources (buckets, roles, functions, etc.). Must be unique and without spaces. |
| `BUCKET_NAME` | Name of the S3 bucket. |
| `EMAIL` | Address that receives SNS notifications. |

### Why a `.env`?
- Centralizes configuration.
- Allows reusing scripts in different environments (dev, staging, prod) by changing just one file.
- It is in `.gitignore` so sensitive data is not committed.

---

## 3. Bronze Layer — Raw Data

### What it does
`scripts/bronze.sh` uploads files from the `data/` folder to S3 in paths like:
```
s3://<bucket>/bronze/categories/region=CA/category_id.json
s3://<bucket>/bronze/videos/region=CA/CAvideos.csv
```

### Why do we partition by `region`?
- Data comes separated by region (CA, US, DE, etc.).
- Partitioning allows Athena/Spark to read **only the partition they need**, saving scan and money.
- It is the standard **Hive-style partitioning**: `key=value/`.

### Why don't we transform anything in Bronze?
- Bronze is the **source of truth**.
- If in the future we need to re-process with different logic, we have the original data.
- A lifecycle policy is applied to move old files to Glacier (cheaper).

---

## 4. Silver Layer — Lambda Transformation

### How it triggers
When `bronze.sh` uploads a file to S3, the **S3 Event Notification** automatically invokes the corresponding Lambda:
- `.json` in `bronze/categories/` → Lambda `${PROJECT_NAME}-json`
- `.csv` in `bronze/videos/` → Lambda `${PROJECT_NAME}-csv`

### Why Lambda and not Glue Job for Silver?
- Silver is a **simple** transformation (JSON/CSV → Parquet).
- Lambda is **serverless** and runs **instantly** when the file is uploaded.
- Glue Job has startup latency (~1-2 minutes), which is overkill for this.
- Lambda scales automatically: if you upload 10 files at once, 10 Lambdas run in parallel.

---

### 4.1 The JSON Lambda

**File:** `lambda/json_to_parquet/lambda_function.py`

**What it does step by step:**
1. **Reads the S3 event**: extracts `bucket` and `key` of the uploaded file.
2. **Filters by extension**: if it is not `.json`, it does nothing.
3. **Extracts metadata from the path**: uses regex to get the `region` from the path like `region=CA`.
4. **Reads the JSON**: uses `awswrangler.s3.read_json()`.
5. **Normalizes nested structures**: the categories JSON has an `items` field that is a list. `pd.json_normalize()` is used to flatten it.
6. **Validates**: checks required columns (`id`, `snippet.title`), removes duplicates by `id`.
7. **Adds the `region` column**: for partitioning.
8. **Writes partitioned Parquet**: uses `wr.s3.to_parquet(dataset=True, partition_cols=['region'], mode="overwrite_partitions")`.

**Why `overwrite_partitions`?**
- If you upload `CA_category_id.json` twice, it only replaces the `region=CA` partition.
- Other regions are not touched.

---

### 4.2 The CSV Lambda

**File:** `lambda/csv_to_parquet/lambda_function.py`

**What it does step by step:**
1. Reads the S3 event.
2. Filters by `.csv` extension.
3. Extracts `region` from the path.
4. Reads the CSV with `awswrangler.s3.read_csv()`.
5. **Validates and cleans**:
   - Removes rows without `video_id`.
   - **Deduplicates** by `video_id` keeping the latest `trending_date` (the most recent trending video).
   - **Casts numeric columns**: `views`, `likes`, `dislikes`, `comment_count` → `int`. The CSV brings them as string.
6. Adds `region` column.
7. Writes partitioned Parquet with `overwrite_partitions`.

**Why deduplicate?**
- The same `video_id` can appear on multiple trending days. We keep the latest occurrence so metrics are not duplicated in aggregations.

**Why cast numerics?**
- Parquet is typed. If we leave `views` as string, aggregations in Spark/Glue won't work (summing strings makes no sense).

---

### 4.3 The `AWSSDKPandas` Layer

**Layer ARN:** `arn:aws:lambda:<region>:336392948345:layer:AWSSDKPandas-Python312:13`

**What is a Lambda Layer?**
- A way to share libraries between Lambda functions without including them in the deployment ZIP.
- The function ZIP stays **lightweight** (only your code).
- AWS maintains this layer officially.

**What does `awswrangler` bring?**
- AWS library to work with S3, Glue, Athena, etc. using Pandas.
- `wr.s3.read_csv()` / `wr.s3.read_json()` → Reads directly from S3 to DataFrame.
- `wr.s3.to_parquet(dataset=True, partition_cols=...)` → Writes partitioned datasets in S3, compatible with Hive/Athena.
- **We don't need to install `pandas`, `pyarrow`, `boto3`** because they come with the layer.

**Why Python 3.12?**
- It is the latest stable Lambda version at the time of writing.
- Better performance and AWS support.

---

## 5. Gold Layer — Data Marts with Glue Job Spark

### What is a Glue Job?
- An AWS service to run **ETL scripts** on managed Spark clusters.
- AWS spins up the cluster, runs the job, and shuts it down. You don't manage servers.
- You are billed for execution time (minutes) and worker type.

### Why do we use Glue 4.0?
- Glue 4.0 runs **Spark 3.3** and **Python 3.9**.
- It is the most modern version available, with better performance and compatibility.

### Job Configuration

| Parameter | Value | Why |
|-----------|-------|-----|
| **Workers** | 2 | For ~45K rows per CSV, 2 G.1X workers are more than enough. |
| **Worker type** | G.1X | Each worker has 4 vCPU + 16GB RAM. The most cost-effective for small/medium datasets. |
| **Timeout** | 60 min | Safety limit. The actual job takes ~2-3 minutes. |
| **Max retries** | 0 | If it fails, it does not retry automatically. We prefer to review the error first. |
| **Job bookmark** | disable | We want to reprocess everything from scratch every time (overwrite). |

---

### 5.1 Why Spark and not Pandas?

**In Silver we use Pandas (Lambda)** because:
- Small data (individual files).
- Simple transformations.
- Instant startup.

**In Gold we use Spark (Glue Job)** because:
- We need to **read multiple partitions at once** (all regions).
- Spark handles **distributed joins** between large tables efficiently.
- Spark has **Window Functions** (`row_number()` for rankings) which are slower in Pandas with large volumes.
- Spark scales: if tomorrow we have 10 million videos, the same job with more workers processes it.

---

### 5.2 The 4 Data Marts

#### 1. `video_categories_enriched`
**What it does:** Join of `videos` + `categories` by `category_id` and `region`.

**Calculated metrics:**
- `total_interactions` = likes + dislikes + comment_count
- `engagement_rate` = total_interactions / views
- `like_ratio` = likes / (likes + dislikes)
- `comment_to_view_ratio` = comments / views
- `dislike_ratio` = dislikes / views
- `days_to_trend` = trending_date - publish_time

**Why these metrics?**
- `engagement_rate` measures how "viral" a video is (not just views, but how people react).
- `like_ratio` indicates positive sentiment (high = more likes than dislikes).
- `days_to_trend` shows how quickly a video becomes trending.

#### 2. `category_performance`
**What it does:** Aggregates videos by `region` + `category_id`.

**Metrics:**
- `video_count`: how many videos per category
- `total_views`, `avg_views`: volume and average
- `avg_engagement_rate`, `max_engagement_rate`: average and peak engagement
- `avg_like_ratio`: average sentiment of the category
- `avg_days_to_trend`: how quickly a video in that category usually becomes trending

**Why is it useful?**
- To know which categories perform best in each region.
- Compare performance cross-region.

#### 3. `channel_performance`
**What it does:** Aggregates videos by `region` + `channel_title`.

**Metrics:**
- `video_count`: how many videos the channel has in trending
- `distinct_categories`: how many different categories it appears in (versatility)
- `total_views`, `avg_views_per_video`
- `avg_engagement_rate`, `max_engagement_rate`

**Why is it useful?**
- Identify the most successful channels per region.
- See if a channel focuses on one category or is diverse.

#### 4. `top_videos_by_region`
**What it does:** Ranking of the **top 50 videos by views** in each region.

**Technique:**
- Uses **Spark Window Function**: `Window.partitionBy("region").orderBy(desc("views"))`
- `row_number()` assigns a rank 1, 2, 3... within each region.
- Filters `rank_by_views <= 50`.

**Why Window Function?**
- It is the most efficient way in Spark to do "top N per group".
- If we used `groupBy` we would lose the detail of each video.
- It is scalable: works the same with 1 million or 100 million rows.

---

## 6. Glue Data Catalog and Crawlers

### What is the Glue Data Catalog?
- A **metastore** (like a "catalog") that stores the schema of your tables: column names, data types, location in S3, partitions, etc.
- **Athena uses it to know what tables exist and where they are.**

### What is a Crawler?
- A Glue process that **scans S3**, infers the schema of files (columns, types), and registers tables in the Data Catalog.
- Runs periodically (schedule) or manually.

### Why two Crawlers

| Crawler | Target | Schedule | When is it used? |
|---------|--------|----------|------------------|
| `${PROJECT_NAME}-crawler` | `silver/` | 2 AM UTC | Manually started by `silver.sh`. Discovers `categories` and `videos`. |
| `${PROJECT_NAME}-gold-crawler` | `gold/` | 3 AM UTC | Manually started by `gold.sh` **after** the Glue Job finishes. Discovers the 4 data marts. |

**Why not a single crawler?**
- Silver and Gold are updated at different times.
- If the crawler runs before the Glue Job finishes, it would catalog old or incomplete files.

### What does `schema-change-policy` do?
- `UPDATE_IN_DATABASE`: if a new column appears, it adds it to the table.
- `DEPRECATE_IN_DATABASE`: if a column disappears, it marks it as deprecated instead of deleting it (preserves history).

---

## 7. Athena — SQL Queries

### What is Athena?
- **Serverless SQL query** service over S3.
- You don't need to load data into a traditional database: it reads Parquet files in S3 directly.
- Billed per **TB scanned** (~$5 per TB). That's why we use Parquet: it is columnar and compressed, scanning much less data than CSV.

### Workgroup
- We create a **Workgroup** `${PROJECT_NAME}-wg` with the `OutputLocation` already configured.
- The Workgroup is like an Athena "profile" that groups configurations (result location, limits, etc.).
- By selecting the workgroup in the UI, you don't need to manually configure anything in Settings.

### Query Result Location
- Each query's results are saved in `s3://<bucket>/athena-results/`.
- Athena needs a bucket to save result CSVs. It does not read them from memory.

### Why Athena "sees" the tables
- Athena does not scan S3 directly: it asks the **Glue Data Catalog**.
- Crawlers register tables in the Catalog.
- Athena reads the Catalog and displays tables in the UI.

---

## 8. SNS — Email Notifications

### What is SNS?
- **Simple Notification Service**: AWS service to send notifications (email, SMS, HTTP, Lambda triggers, etc.).
- Works with the **Pub/Sub** model: a Topic publishes, subscriptions receive.

### Flow
1. `scripts/init.sh` creates an SNS **Topic**: `${PROJECT_NAME}-notifications`.
2. Creates an `email` **Subscription** pointing to `EMAIL`.
3. AWS sends a confirmation email to that address.
4. The user must **click the confirmation link** (only the first time).
5. From then on, every time the script runs `aws sns publish`, an email arrives.

### When is it notified?
- At the end of `setup.sh` (full pipeline).
- At the end of `athena.sh` (Athena setup).
- The email includes a summary of what was created/executed.

### Why SNS?
- It is cheap (first million requests free per month).
- Requires no infrastructure.
- Useful to know when a long deployment finishes without having to monitor the console.

---

## 9. IAM Roles and Security Policies

### What is IAM?
- **Identity and Access Management**: AWS service to control **who can do what**.
- Based on **Roles** (identities assumed by AWS services) and **Policies** (permission rules).

### Created Roles

| Role | Who uses it | What it can do |
|------|-------------|----------------|
| `${PROJECT_NAME}` | Lambdas | Read/write S3, publish SNS, access Glue Catalog, run Athena queries, CloudWatch logs. |
| `${PROJECT_NAME}-crawler-role` | Glue Crawlers | Read S3, write to Glue Catalog. Uses AWS managed policy `AWSGlueServiceRole`. |
| `${PROJECT_NAME}-glue-job-role` | Glue Job Spark | Read/write S3, CloudWatch logs. Uses `AWSGlueServiceRole`. |

### Inline Policies

**S3ProjectAccess:**
- `s3:GetObject`, `s3:PutObject` on `arn:aws:s3:::<bucket>/*`
- `s3:ListBucket` on `arn:aws:s3:::<bucket>`

**GlueAccess:**
- `glue:StartCrawler`, `glue:GetCrawler`, `glue:GetDatabase`, `glue:GetTable`, etc.
- Needed for Lambdas to start crawlers and read the catalog.

**SNSPublish:**
- `sns:Publish` on the specific Topic ARN.
- **Principle of least privilege**: can only publish to that topic, not any.

**AthenaAccess:**
- Athena permissions (start query, get results).
- Glue Catalog permissions (read databases and tables).
- S3 permissions (read data, write results).

### Why inline policies and not attached policies?
- Inline policies are **specific to the role** and do not exist outside of it.
- If you delete the role, the policy is automatically deleted. No IAM clutter.
- For this project it is cleaner than creating standalone policies.

---

## 10. The Deploy Scripts

### `scripts/common.sh`
- **Does not run alone.** It is sourced (`source common.sh`) at the start of each script.
- Loads `.env`, calculates `ACCOUNT_ID`, defines resource names.
- Guarantees that all scripts use the **same variables**.

### `scripts/init.sh`
- Creates all the **base infrastructure**.
- It is **idempotent**: if you run the script twice, it doesn't break anything. AWS CLI returns "already exists" and continues.
- Does `sleep 5` after creating IAM roles because AWS needs a few seconds to propagate them.

### `scripts/bronze.sh`
- Uploads files to S3.
- If a file already exists, it skips it (`head-object` check).
- Uploads trigger Lambdas automatically.

### `scripts/silver.sh`
- Starts the Silver crawler.
- Does not wait for it to finish: the crawler is an asynchronous Glue process.

### `scripts/gold.sh`
- Starts the Glue Job.
- Does **polling**: every 15 seconds it asks for the job status.
- If it finishes successfully (`SUCCEEDED`), starts the Gold crawler.
- If it fails (`FAILED`, `STOPPED`, `TIMEOUT`), exits with error (`exit 1`).
- 10 minute timeout: if the job doesn't finish, it aborts.

### `scripts/athena.sh`
- Ensures workgroup, database, crawlers, policies exist.
- Starts **both crawlers** (Silver and Gold) to refresh tables.
- Prints usage instructions.

### `scripts/setup.sh` (orchestrator)
- Runs the 5 scripts in order: `init → bronze → silver → gold → athena`.
- It is the "one-shot" for full deploy.

### `setup.sh` (root)
- Wrapper that simply calls `scripts/setup.sh`.
- Allows running `./setup.sh` from the project root.

---

## 11. Complete Step-by-Step Flow

```
1. User runs: ./setup.sh
   │
   ├──▶ 2. scripts/init.sh
   │      ├── Creates S3 bucket (if it doesn't exist)
   │      ├── Creates prefixes: bronze/, silver/, gold/, glue-scripts/, glue-temp/, athena-results/
   │      ├── Configures lifecycle policy (bronze → Glacier at 30 days)
   │      ├── Creates SNS topic + email subscription
   │      ├── Creates IAM roles (Lambda, Crawler, Glue Job)
   │      ├── Creates Glue database
   │      ├── Creates Glue crawlers (Silver and Gold)
   │      ├── Uploads Glue Job script to S3
   │      ├── Creates/updates Glue Job
   │      ├── Deploys Lambda JSON and CSV
   │      └── Configures S3 triggers
   │
   ├──▶ 3. scripts/bronze.sh
   │      ├── Iterates data/*
   │      ├── Parses region from file name (first 2 chars)
   │      ├── Determines table: categories or videos
   │      └── Uploads to s3://<bucket>/bronze/<table>/region=XX/<file>
   │           └── This TRIGGERS Lambdas automatically
   │
   ├──▶ 4. scripts/silver.sh
   │      └── Starts Glue Silver crawler
   │          └── The crawler scans silver/ and registers tables in Glue Catalog
   │
   ├──▶ 5. scripts/gold.sh
   │      ├── Starts Glue Job Spark
   │      ├── Polling every 15 seconds...
   │      ├── Job reads silver/categories/ and silver/videos/
   │      ├── Joins, calculates metrics, writes 4 data marts in gold/
   │      └── If SUCCEEDED: starts Gold crawler
   │
   └──▶ 6. scripts/athena.sh
          ├── Ensures workgroup, database, crawlers
          ├── Starts both crawlers (refresh)
          └── Prints usage instructions

7. User receives notification email (if SNS was confirmed)
8. User goes to Athena Console
   ├── Selects workgroup <project>-wg
   ├── Selects database <project_db>
   └── Runs SQL queries over the tables
```

---

## Appendix: Key Design Decisions

### Why Parquet and not CSV?
- **Columnar**: Athena only reads the columns you ask for in the SELECT, not the whole file.
- **Compressed**: Less space in S3, lower transfer cost.
- **Typed**: Stores the data type (int, string, date). CSV has no types.
- **Partitioned**: Allows Athena to do **partition pruning** (skip partitions it doesn't need).

### Why don't we use Step Functions?
- For this data volume (~500K total rows) it is overkill.
- Step Functions has cost per state transition.
- The polling in `gold.sh` is sufficient and simpler.
- If we scale to more complex pipelines (multiple jobs, conditional dependencies, sophisticated retries), then Step Functions makes sense.

### Why don't we use EventBridge for orchestration?
- We could use EventBridge to trigger the Gold crawler when the Glue Job finishes.
- But that requires creating rules, targets, etc. Bash polling is simpler and more transparent for this case.
- EventBridge is recommended if we need to orchestrate multiple jobs with complex dependencies.

### Why `G.1X` workers and not `G.2X`?
- `G.1X` = 4 vCPU, 16GB RAM.
- `G.2X` = 8 vCPU, 32GB RAM (double the cost).
- For 500K rows, `G.1X` is more than enough. With `G.2X` we would be paying for idle resources.

### Why don't we use RDS/Redshift?
- Athena is serverless: you don't manage servers.
- Athena bills per TB scanned, not per usage time. For exploratory queries it is cheaper.
- Redshift is faster for intensive analytical workloads, but requires a running cluster (constant cost).
- RDS is for OLTP (transactional), not for analytics.

---

*End of guide.*

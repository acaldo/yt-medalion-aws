# yt-medalion-aws

Medallion architecture on AWS: **S3 → Lambda → Glue → Athena**.

Serverless ETL pipeline that processes YouTube Trending Videos data in 3 layers (Bronze, Silver, Gold), automatically cataloged in Glue and queryable from Athena.

## Architecture

```
data/
  ├── CA_category_id.json ──┐
  ├── CAvideos.csv     ─────┤
  └── ...               ────┤
                            │
        scripts/bronze.sh   │   S3 Lambda Triggers
              ↓             │        ↓
       S3: bronze/          │   S3: silver/         Glue Job
       raw files            │   parquet             (Spark)
            │               │      │                    │
            └───────────────┴──────┴────────────────────┘
                                         │
                                    S3: gold/
                                    data marts
                                         │
                                Glue Crawlers
                                         │
                                Athena (SQL)
```

## Layers

| Layer | Format | Trigger | Description |
|-------|--------|---------|-------------|
| **Bronze** | Raw (JSON/CSV) | `scripts/bronze.sh` | Original files in `bronze/<table>/region=XX/` |
| **Silver** | Partitioned Parquet | Lambda | Lambdas transform JSON/CSV to Parquet partitioned by `region` |
| **Gold** | Partitioned Parquet | Glue Job Spark | Data Marts: enriched join + aggregations by category, channel and top videos |

### Data Marts (Gold)

- `video_categories_enriched` — Join videos + categories with calculated metrics (engagement rate, like ratio, days to trend)
- `category_performance` — KPIs aggregated by region and category
- `channel_performance` — KPIs aggregated by region and channel
- `top_videos_by_region` — Top 50 videos by views in each region (Spark Window Functions)

## Quick Start

### 1. Prerequisites

- AWS CLI authenticated (`aws sts get-caller-identity`)
- `zip` installed
- Sample data in the `data/` folder (`.json` and `.csv` by region, e.g.: `CA_category_id.json`, `CAvideos.csv`)

### 2. Configure environment

```bash
cp .env.example .env
```

Edit `.env`:

```bash
AWS_REGION=us-east-1
PROJECT_NAME=yt-medalion-aws
BUCKET_NAME=yt-medalion-aws
EMAIL=your-email@example.com
```

> **Important:** As of March 2026, Amazon S3 introduced **account regional namespaces** for general purpose buckets. This means the bucket name no longer needs to be **globally unique** worldwide: within your account and region, the name is yours. You can use predictable names without worrying about global collisions. [Learn more](https://aws.amazon.com/es/about-aws/whats-new/2026/03/amazon-s3-account-regional-namespaces/).

### 3. Full deploy (one-shot)

```bash
./setup.sh
```

This runs the entire pipeline: infrastructure → Bronze → Silver → Gold → Athena.

### 4. Run steps individually

```bash
bash scripts/init.sh    # Infrastructure only (IAM, S3, SNS, Glue, Lambdas)
bash scripts/bronze.sh  # Bronze load only
bash scripts/silver.sh  # Silver catalog only
bash scripts/gold.sh    # Gold Job + catalog only
bash scripts/athena.sh  # Athena setup + re-catalog everything
```

### 5. Query in Athena

1. Go to **AWS Console → Athena**
2. Select the **Workgroup** `<PROJECT_NAME>-wg` (e.g.: `yt-medalion-aws-wg`)
3. Select the **database** `<PROJECT_NAME>` (dashes replaced by underscores, e.g.: `yt_medalion_aws_db`)
4. Tables appear automatically when crawlers finish

Example query:

```sql
SELECT region, category_title, avg_engagement_rate
FROM category_performance
WHERE region = 'CA'
ORDER BY avg_engagement_rate DESC
LIMIT 10;
```

## Project Structure

```
.
├── scripts/
│   ├── common.sh      # Shared variables and functions
│   ├── init.sh        # Base infrastructure (bucket, IAM, SNS, Glue, Lambdas)
│   ├── bronze.sh      # Raw data load
│   ├── silver.sh      # Starts Silver crawler
│   ├── gold.sh        # Runs Glue Job and Gold crawler
│   ├── athena.sh      # Configures Athena and re-catalogs
│   └── setup.sh       # Orchestrator (init → bronze → silver → gold → athena)
├── lambda/
│   ├── json_to_parquet/
│   │   └── lambda_function.py
│   └── csv_to_parquet/
│       └── lambda_function.py
├── glue/
│   └── gold_job.py    # Glue Job PySpark
├── data/              # Source files (gitignored)
├── .env               # Environment variables (gitignored)
├── .env.example       # Variable template
├── setup.sh           # One-shot wrapper
├── AGENTS.md          # Technical documentation for agents
├── INSTRUCT.md        # Detailed step-by-step guide
└── README.md          # This file
```

## SNS Notifications

When `setup.sh` and `athena.sh` finish, an email notification is sent. **The first run requires confirming the subscription from your email** (AWS message).

## Costs

This project uses paid AWS services:
- S3 (storage + requests)
- Lambda (invocations)
- Glue (crawlers + jobs)
- Athena (per TB scanned)
- SNS (notifications)

Consider deleting resources if you are not going to use them.

## License

MIT

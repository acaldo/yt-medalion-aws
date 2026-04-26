import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# ------------------------------------------------------------------
# Glue Job: Capa Gold — Data Marts Enriquecidos
# ------------------------------------------------------------------

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'BUCKET_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

bucket = args['BUCKET_NAME']

# ------------------------------------------------------------------
# 1. Leer datos desde Silver
# ------------------------------------------------------------------
videos_df = spark.read.parquet(f"s3://{bucket}/silver/videos/")
categories_df = spark.read.parquet(f"s3://{bucket}/silver/categories/")

# ------------------------------------------------------------------
# 2. Normalizar columnas de categorías
# ------------------------------------------------------------------
# Las columnas vienen con puntos por el json_normalize (ej: snippet.title)
categories_df = categories_df \
    .withColumnRenamed("snippet.title", "category_title") \
    .withColumnRenamed("snippet.assignable", "category_assignable") \
    .withColumnRenamed("snippet.channelId", "category_channel_id") \
    .select("id", "category_title", "region")

# ------------------------------------------------------------------
# 3. Preparar tipos para el join
# ------------------------------------------------------------------
videos_df = videos_df.withColumn("category_id", col("category_id").cast("string"))
categories_df = categories_df.withColumn("id", col("id").cast("string"))

# ------------------------------------------------------------------
# 4. Join Videos + Categorías (por category_id y region)
# ------------------------------------------------------------------
enriched_df = videos_df.join(
    categories_df,
    (videos_df.category_id == categories_df.id) & (videos_df.region == categories_df.region),
    "left"
).drop(categories_df.id).drop(categories_df.region)

# ------------------------------------------------------------------
# 5. Calcular métricas enriquecidas
# ------------------------------------------------------------------
enriched_df = enriched_df \
    .withColumn("total_interactions", col("likes") + col("dislikes") + col("comment_count")) \
    .withColumn("engagement_rate", round(col("total_interactions") / (col("views") + lit(1)), 6)) \
    .withColumn("like_ratio", round(col("likes") / (col("likes") + col("dislikes") + lit(1)), 6)) \
    .withColumn("comment_to_view_ratio", round(col("comment_count") / (col("views") + lit(1)), 6)) \
    .withColumn("dislike_ratio", round(col("dislikes") / (col("views") + lit(1)), 6))

# Parseo de fechas
enriched_df = enriched_df \
    .withColumn("publish_time_dt", to_timestamp("publish_time")) \
    .withColumn("trending_date_dt", to_date("trending_date", "yy.dd.MM")) \
    .withColumn("days_to_trend", datediff(col("trending_date_dt"), col("publish_time_dt")))

# ------------------------------------------------------------------
# 6. Seleccionar columnas finales limpias
# ------------------------------------------------------------------
enriched_df = enriched_df.select(
    "video_id", "title", "channel_title",
    "category_id", "category_title",
    "publish_time", "publish_time_dt",
    "trending_date", "trending_date_dt", "days_to_trend",
    "tags",
    "views", "likes", "dislikes", "comment_count",
    "total_interactions", "engagement_rate", "like_ratio",
    "comment_to_view_ratio", "dislike_ratio",
    "comments_disabled", "ratings_disabled", "video_error_or_removed",
    "description",
    "region"
)

# ------------------------------------------------------------------
# 7. Data Mart 1: Video Categories Enriched
# ------------------------------------------------------------------
enriched_df.write \
    .mode("overwrite") \
    .partitionBy("region") \
    .parquet(f"s3://{bucket}/gold/video_categories_enriched/")

# ------------------------------------------------------------------
# 8. Data Mart 2: Category Performance
# ------------------------------------------------------------------
category_perf = enriched_df.groupBy("region", "category_id", "category_title").agg(
    count("*").alias("video_count"),
    sum("views").alias("total_views"),
    avg("views").alias("avg_views"),
    sum("likes").alias("total_likes"),
    avg("likes").alias("avg_likes"),
    sum("comment_count").alias("total_comments"),
    avg("comment_count").alias("avg_comments"),
    avg("engagement_rate").alias("avg_engagement_rate"),
    max("engagement_rate").alias("max_engagement_rate"),
    avg("like_ratio").alias("avg_like_ratio"),
    avg("days_to_trend").alias("avg_days_to_trend")
)

category_perf.write \
    .mode("overwrite") \
    .partitionBy("region") \
    .parquet(f"s3://{bucket}/gold/category_performance/")

# ------------------------------------------------------------------
# 9. Data Mart 3: Channel Performance
# ------------------------------------------------------------------
channel_perf = enriched_df.groupBy("region", "channel_title").agg(
    count("*").alias("video_count"),
    countDistinct("category_id").alias("distinct_categories"),
    sum("views").alias("total_views"),
    avg("views").alias("avg_views_per_video"),
    sum("likes").alias("total_likes"),
    avg("likes").alias("avg_likes_per_video"),
    avg("engagement_rate").alias("avg_engagement_rate"),
    max("engagement_rate").alias("max_engagement_rate"),
    avg("like_ratio").alias("avg_like_ratio")
)

channel_perf.write \
    .mode("overwrite") \
    .partitionBy("region") \
    .parquet(f"s3://{bucket}/gold/channel_performance/")

# ------------------------------------------------------------------
# 10. Data Mart 4: Top Videos por Región (Ranking con Window Function)
# ------------------------------------------------------------------
window_spec = Window.partitionBy("region").orderBy(desc("views"))

top_videos = enriched_df.withColumn("rank_by_views", row_number().over(window_spec))

top_videos.filter(col("rank_by_views") <= 50).write \
    .mode("overwrite") \
    .partitionBy("region") \
    .parquet(f"s3://{bucket}/gold/top_videos_by_region/")

job.commit()

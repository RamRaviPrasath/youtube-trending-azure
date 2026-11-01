from pyspark.sql import SparkSession
import pyspark.sql.functions as F

# TABLE
silver        = spark.table("yt_trending.silver.videos")
dim_country   = spark.table("yt_trending.gold.dim_country")
dim_category  = spark.table("yt_trending.gold.dim_category")
dim_channel   = spark.table("yt_trending.gold.dim_channel")
dim_video     = spark.table("yt_trending.gold.dim_video")
dim_date      = spark.table("yt_trending.gold.dim_date")
fact_trending = spark.table("yt_trending.gold.fact_trending_daily")

# RESULT
results = []

def check(layer, name, actual, expected, severity="critical"):
    if not isinstance(expected, int):
        status = "SKIP"
    elif actual == expected:
        status = "PASS"
    else:
        status = "FAIL" if severity == "critical" else "WARN"
    results.append((layer, name, str(actual), str(expected), severity, status))

    # DUPLICATE
dup_df = silver.groupBy("video_id", "country", "trending_date").count().filter(F.col("count") > 1).count()
check("silver", "Grain duplicates", dup_df, 0)

# VIDEO_ID VALIDATE
video_id_count = silver.filter(~F.col("video_id").rlike(r"^[A-Za-z0-9_-]{11}$")).count()
check("silver", "Invalid video_id", video_id_count, 0)

# TRENDING DATE NULL
trending_date_null = silver.filter(F.col("trending_date").isNull()).count()
check("silver", "Trending date null", trending_date_null, 0)

# DAYS_TO_TREND
neg_days = silver.filter(F.col("days_to_trend") < 0).count()
check("silver", "days_to_trend", neg_days,0)

# ENGAGEMENT RATE
eng_rate = silver.filter(F.col("engagement_rate") > 1).count()
check("silver", "Engagement Rate invalid", eng_rate,0)

# VIEWS
views_check = silver.filter(F.col("views").isNull()).count()
check("silver", "Views Null", views_check,0, "warning")

# DAYS_TO_TREND > 30
old_video = silver.filter(F.col("days_to_trend") > 30).count()
check("silver", "days to trends greater 30", old_video,"SKIP","warning")

# COUNTRY
check("silver", "Distinct countries", silver.select("country").distinct().count(), 3)

# FACT AND SILVER COUNT
fact_count = fact_trending.count()
silver_count = silver.count()
check("gold", "Fact and Silver count difference", fact_count-silver_count, 0)

# FACT GRAIN DUPLICATE (VIDEO_KEY, COUNTY_KEY, DATE_KEY)
fact_dup_count = fact_trending.groupBy("video_key", "country_key", "date_key").count().filter(F.col("count") > 1).count()
check("gold", "Fact grain duplicate by video_key, country_key, date_key", fact_dup_count, 0)

# FACT NULL KEYS (5 KEYS BASED)
null_key_count = (fact_trending
    .filter(
        F.col("video_key").isNull() | 
        F.col("channel_key").isNull() |
        F.col("category_key").isNull() |
        F.col("country_key").isNull() |
        F.col("date_key").isNull()
    ).count()
)
check("gold", "Five key null check", null_key_count, 0)

dims = {"video_key": dim_video, "channel_key": dim_channel, "category_key": dim_category,
        "country_key": dim_country, "date_key": dim_date}

for key, df in dims.items():
    dim = df
    df.printSchema()
    # 1. Key unique: total rows == distinct keys
    total    = dim.count()
    distinct = dim.select(key).distinct().count()
    check("gold", f"{key}_unique", distinct, total)

    # 2. Key null illa
    nulls = dim.filter(F.col(key).isNull()).count()
    check("gold", f"{key}_nulls", nulls, 0)

    # 3. Orphan: fact key dim la illa
    orphans = fact_trending.join(dim.select(key), on=key, how="left_anti").count()
    check("gold", f"orphan_{key}", orphans, 0)

col = ["layer", "name", "actual", "expected", "severity", "status"]
spark.sql("CREATE SCHEMA IF NOT EXISTS yt_trending.ops")
df = spark.createDataFrame(results, col).withColumn("run_ts", F.current_timestamp())
df.write.mode("append").saveAsTable("yt_trending.ops.dq_results")
df.show(100, truncate=False)

failed = [r for r in results if r[4] == "critical" and r[5] == "FAIL"]
if failed:
    raise Exception(f"Data quality failed: {len(failed)} critical checks -> "
                    + ", ".join(r[1] for r in failed))
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType
from pyspark.sql.window import Window

sa = "yttrendinglake"
gold_path = f"abfss://gold@{sa}.dfs.core.windows.net"
bronze_path = f"abfss://bronze@{sa}.dfs.core.windows.net/youtube/raw"

silver = spark.table("yt_trending.silver.videos")

spark.sql("CREATE SCHEMA IF NOT EXISTS yt_trending.gold")

def write_gold(df, name):
    (df.coalesce(1).write.format("delta").mode("overwrite")
       .option("path", f"{gold_path}/{name}")
       .saveAsTable(f"yt_trending.gold.{name}"))
    print(name, spark.table(f"yt_trending.gold.{name}").count())

# DIM_COUNTRY
dim_country = spark.createDataFrame(
    [(1, "IN", "India"), (2, "US", "United States"), (3, "GB", "United Kingdom")],
    ["country_key", "country_code", "country_name"])
write_gold(dim_country, "dim_country")

# DIM_CATEGORY
cat_raw = (spark.read.option("multiLine", True)
           .option("pathGlobFilter", "*_category_id.json")
           .json(bronze_path))

dim_category = (cat_raw.select(F.explode("items").alias("c"))
    .select(F.col("c.id").cast("int").alias("category_key"),
            F.col("c.snippet.title").alias("category_title"))
    .dropDuplicates(["category_key"]))
write_gold(dim_category, "dim_category")

# DIM_CHANNEL
dim_channel = (silver
    .select(F.trim("channel_title").alias("channel_title"))
    .filter(F.col("channel_title").isNotNull() & (F.col("channel_title") != ""))
    .distinct()
    .withColumn("channel_key", F.row_number().over(Window.orderBy("channel_title")))
    .select("channel_key", "channel_title"))
write_gold(dim_channel, "dim_channel")

# DIM_VIDEO
w = Window.partitionBy("video_id").orderBy(F.col("trending_date").desc(), F.col("country"))
dim_video = (silver
    .withColumn("rn", F.row_number().over(w)).filter("rn = 1")
    .select("video_id", "title")
    .withColumn("video_key", F.row_number().over(Window.orderBy("video_id")))
    .select("video_key", "video_id", "title"))
write_gold(dim_video, "dim_video")

# DIM_DATE
b = silver.agg(F.min("trending_date").alias("mn"), F.max("trending_date").alias("mx"))

dim_date = (b.select(F.explode(F.sequence("mn", "mx")).alias("date"))
    .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("date"))
    .withColumn("month", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMMM"))
    .withColumn("day", F.dayofmonth("date"))
    .withColumn("week_day", F.date_format("date", "EEEE"))
    .withColumn("weekday_num", F.dayofweek("date"))
    .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
    .select("date_key", "date", "year", "month", "month_name", "day",
            "week_day", "weekday_num", "is_weekend"))
write_gold(dim_date, "dim_date")

# FACT_TREDNING TABLE
fact = (silver
    .join(dim_country.select("country_key", F.col("country_code").alias("country")),
          "country", "left")
    .join(dim_video.select("video_key", "video_id"), "video_id", "left")
    .withColumn("channel_title", F.trim("channel_title"))
    .join(dim_channel, "channel_title", "left")
    .join(dim_category.select("category_key"),
          F.col("category_id") == F.col("category_key"), "left")
    .join(dim_date.select("date_key", F.col("date").alias("trending_date")),
          "trending_date", "left"))

fact_trending_daily = fact.select(
    F.col("video_key").cast("int"),
    F.col("channel_key").cast("int"),
    F.col("category_key").cast("int"),
    F.col("country_key").cast("int"),
    F.col("date_key").cast("int"),
    "views", "likes", "dislikes", "comment_count", "engagement_rate", "days_to_trend")

write_gold(fact_trending_daily, "fact_trending_daily")

# VALIDATION
f = spark.table("yt_trending.gold.fact_trending_daily")

print("rows:", f.count())                                    
print("grain dups:", f.groupBy("video_key","country_key","date_key")
      .count().filter("count > 1").count())                  
print("null keys:", f.filter(
    F.col("video_key").isNull() | F.col("channel_key").isNull() |
    F.col("category_key").isNull() | F.col("country_key").isNull() |
    F.col("date_key").isNull()).count())                     

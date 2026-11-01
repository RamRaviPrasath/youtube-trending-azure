# IMPORTS
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructField, StringType, IntegerType, DateType, TimestampType, LongType, BooleanType

sa = "yttrendinglake"

# COUNTRY BASED VIDEOS READ
df = (
    spark.read.format("csv")
    .option("header", True)
    .option("inferSchema", False)
    .option("multiLine", True)
    .option("escape", '"')
    .option("pathGlobFilter", "*videos.csv")
    .load(f"abfss://bronze@{sa}.dfs.core.windows.net/youtube/raw/")
    .withColumn("country", F.regexp_extract("_metadata.file_path", r"([A-Za-z]{2})videos\.csv$", 1))
    .withColumn("tags_array",
        F.when(F.col("tags") == "[none]", F.array().cast("array<string>"))
         .otherwise(F.split(F.regexp_replace("tags", '"', ''), r"\|")))
)

# SILVER
df_silver = df.select(
    F.col("video_id"),
    F.col("country"),
    F.try_to_date(F.col("trending_date"), "yy.dd.MM").alias("trending_date"),
    F.col("title"),
    F.col("channel_title"),
    F.col("category_id").cast(IntegerType()),
    F.col("publish_time").cast(TimestampType()).alias("publish_ts"),
    F.col("tags_array"),
    F.col("views").try_cast(LongType()),
    F.col("likes").try_cast(LongType()),
    F.col("dislikes").try_cast(LongType()),
    F.col("comment_count").try_cast(LongType()),
    F.col("comments_disabled").cast(BooleanType()),
    F.col("ratings_disabled").cast(BooleanType()),
    F.col("video_error_or_removed").cast(BooleanType())
)

df_silver = ( 
    df_silver
        .withColumn(
            "engagement_rate", 
            F.when(F.col("views") > 0,  (F.col("likes") + F.col("comment_count")) / F.col("views")))
        .withColumn(
            "days_to_trend",
            F.datediff(F.col("trending_date"), F.to_date("publish_ts"))
        )
    )

# NULL HANDLING
columns = ["likes", "dislikes", "comment_count"]

for c in columns:
    column_count = df_silver.filter(
        F.col(c).isNull() |
        F.isnan(F.col(c)) |
        (F.trim(F.col(c)) == "")
    ).count()
    
    print(f"Column {c} Null count is: {column_count}")

    if column_count > 0:
        df_silver = df_silver.fillna({c:0})

# BAD ROWS REMOVE
valid_id = F.col("video_id").rlike(r"^[A-Za-z0-9_-]{11}$")
bad = (~valid_id) | F.col("trending_date").isNull()
test = df_silver.filter(~bad)

# DEDUPE
windowsSpec = Window.partitionBy("video_id","country","trending_date").orderBy(F.col("views").desc())
df_silver_dedupe = test.withColumn("rank", F.row_number().over(windowsSpec))
df_silver_final = df_silver_dedupe.filter(F.col("rank") == 1).drop("rank")

# WRITE
spark.sql("CREATE CATALOG IF NOT EXISTS yt_trending")
spark.sql("CREATE SCHEMA IF NOT EXISTS yt_trending.silver")
(df_silver_final.write.format("delta").mode("overwrite")
    .option("path", "abfss://silver@yttrendinglake.dfs.core.windows.net/youtube/videos")
    .saveAsTable("yt_trending.silver.videos"))

# VALIDATE
print("rows:", df_silver_final.count())
print("dups:", df_silver_final.groupBy("video_id","country","trending_date")
      .count().filter("count > 1").count())
print("invalid ids:", df_silver_final.filter(~F.col("video_id").rlike(r"^[A-Za-z0-9_-]{11}$")).count())
df_silver_final.groupBy("country").count().show()
print(df_silver_final.filter(F.col("views").isNull()).count())
print(df_silver_final.filter(F.col("views") == 0).count())
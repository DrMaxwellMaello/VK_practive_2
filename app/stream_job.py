import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
TOPIC = "events"
PG_URL = "jdbc:postgresql://postgres:5432/streaming"
PG_USER, PG_PASS = "app", "app"
LATE_SECONDS = 600
WATERMARK = "10 minutes"
CHK = "/chk"

spark = (
    SparkSession.builder.appName("events-stream")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("event_id", StringType()),
    StructField("device_id", StringType()),
    StructField("event_type", StringType()),
    StructField("value", DoubleType()),
    StructField("event_time", StringType()),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "true")
    .load()
)

def run_sql(sql):
    jvm = spark._sc._gateway.jvm
    jvm.java.lang.Class.forName("org.postgresql.Driver")
    conn = jvm.java.sql.DriverManager.getConnection(PG_URL, PG_USER, PG_PASS)
    try:
        st = conn.createStatement()
        st.execute(sql)
        st.close()
    finally:
        conn.close()

def write_stage(df, table):
    (df.write.format("jdbc")
       .option("url", PG_URL).option("dbtable", table)
       .option("user", PG_USER).option("password", PG_PASS)
       .option("driver", "org.postgresql.Driver")
       .option("truncate", "true").mode("overwrite").save())

bronze = raw.select(
    F.col("value").cast("string").alias("json"),
    F.col("timestamp").alias("ingested_at"),
    F.col("partition").alias("kafka_partition"),
    F.col("offset").alias("kafka_offset"),
).withColumn("dt", F.to_date("ingested_at"))

q_bronze = (
    bronze.writeStream.format("parquet")
    .option("path", "s3a://bronze/events")
    .option("checkpointLocation", f"{CHK}/bronze")
    .partitionBy("dt")
    .trigger(processingTime="10 seconds")
    .start()
)

parsed = (
    raw.select(F.col("value").cast("string").alias("json"),
               F.col("timestamp").alias("ingested_at"))
    .select(F.from_json("json", schema).alias("e"), "ingested_at")
    .select("e.*", "ingested_at")
    .withColumn("event_ts", F.to_timestamp("event_time"))
    .filter(F.col("event_id").isNotNull() & F.col("event_ts").isNotNull())
) 

def upsert_events(df, batch_id):
    if df.isEmpty():
        return
    out = (
        df.dropDuplicates(["event_id"])
        .select(
            "event_id", "device_id", "event_type", "value",
            F.col("event_ts").alias("event_time"),
            "ingested_at",
            ((F.col("ingested_at").cast("long") - F.col("event_ts").cast("long")) > LATE_SECONDS)
            .alias("is_late"),
        )
    )
    write_stage(out, "stg_events")

    run_sql("""
        INSERT INTO events (event_id, device_id, event_type, value, event_time, ingested_at, is_late)
        SELECT event_id, device_id, event_type, value, event_time, ingested_at, is_late
        FROM stg_events
        ON CONFLICT (event_id) DO NOTHING
    """)

q_events = (
    parsed.writeStream.foreachBatch(upsert_events)
    .option("checkpointLocation", f"{CHK}/events")
    .trigger(processingTime="5 seconds")
    .start()
)

live = (
    parsed.withWatermark("event_ts", WATERMARK)
    .dropDuplicatesWithinWatermark(["event_id"])
    .groupBy(F.window("event_ts", "1 minute"), "device_id")
    .agg(F.count("*").alias("cnt"), F.avg("value").alias("avg_value"))
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "device_id", "cnt", "avg_value",
    )
)

def upsert_live(df, batch_id):
    if df.isEmpty():
        return
    write_stage(df, "stg_live")
    run_sql("""
        INSERT INTO live_metrics (window_start, window_end, device_id, cnt, avg_value)
        SELECT window_start, window_end, device_id, cnt, avg_value FROM stg_live
        ON CONFLICT (window_start, device_id) DO UPDATE
        SET window_end = EXCLUDED.window_end, cnt = EXCLUDED.cnt, avg_value = EXCLUDED.avg_value
    """)

q_live = (
    live.writeStream.outputMode("update")
    .foreachBatch(upsert_live)
    .option("checkpointLocation", f"{CHK}/live")
    .trigger(processingTime="10 seconds")
    .start()
)

spark.streams.awaitAnyTermination()
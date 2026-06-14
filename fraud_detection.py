# ============================================================
# E-Commerce Fraud Detection using Spark Structured Streaming
# Scenario C: Session Window (30 min gap)
# Course: ENGR 5785G - Real-Time Data Analytics for IoT
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, session_window, count, sum as spark_sum,
    when, lit
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    FloatType, TimestampType
)

# ── 1. Start Spark Session ───────────────────────────────────
spark = SparkSession.builder \
    .appName("EcommerceFraudDetection") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("=" * 60)
print("  E-Commerce Fraud Detection - Spark Structured Streaming")
print("=" * 60)

# ── 2. Define Schema ─────────────────────────────────────────
schema = StructType([
    StructField("Invoice",     StringType(),    True),
    StructField("StockCode",   StringType(),    True),
    StructField("Description", StringType(),    True),
    StructField("Quantity",    IntegerType(),   True),
    StructField("InvoiceDate", StringType(),    True),
    StructField("Price",       FloatType(),     True),
    StructField("CustomerID",  StringType(),    True),
    StructField("Country",     StringType(),    True),
])

# ── 3. Read Streaming Data from CSV folder ───────────────────
raw_stream = spark.readStream \
    .format("csv") \
    .option("header", "true") \
    .option("maxFilesPerTrigger", 1) \
    .schema(schema) \
    .load("data/")

# ── 4. Parse Timestamp & Filter Valid Rows ───────────────────
events = raw_stream \
    .withColumn("event_time", to_timestamp(col("InvoiceDate"), "yyyy-MM-dd HH:mm:ss")) \
    .filter(col("event_time").isNotNull()) \
    .filter(col("CustomerID").isNotNull()) \
    .filter(col("CustomerID") != "0")

# ── 5. Label Each Row as cart_add or purchase ────────────────
# Cancelled invoices (start with C) = no purchase
# Normal invoices = purchase events
# We treat each item row as a "cart_add" event
# Purchase = invoice does NOT start with C
events = events.withColumn(
    "event_type",
    when(col("Invoice").startswith("C"), lit("cart_add"))
    .otherwise(lit("purchase"))
)

# ── 6. Apply Watermark + Session Window ──────────────────────
# Session window: group events per customer with 30-min gap
windowed = events \
    .withWatermark("event_time", "30 minutes") \
    .groupBy(
        session_window(col("event_time"), "30 minutes"),
        col("CustomerID")
    ) \
    .agg(
        count(when(col("event_type") == "cart_add",  1)).alias("cart_adds"),
        count(when(col("event_type") == "purchase",  1)).alias("purchases"),
        count("*").alias("total_events")
    )

# ── 7. Fraud Alert Condition ─────────────────────────────────
# Flag: customer added >5 items to cart with NO purchase in session
fraud_alerts = windowed.filter(
    (col("cart_adds") > 5) & (col("purchases") == 0)
).select(
    col("CustomerID"),
    col("session_window.start").alias("session_start"),
    col("session_window.end").alias("session_end"),
    col("cart_adds"),
    col("purchases"),
    lit("FRAUD ALERT: Cart-without-purchase detected").alias("alert")
)

# ── 8. Output to Console ─────────────────────────────────────
query = fraud_alerts.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .trigger(processingTime="10 seconds") \
    .start()

print("\n Streaming started. Waiting for fraud alerts...\n")
query.awaitTermination()

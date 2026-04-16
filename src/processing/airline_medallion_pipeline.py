from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, avg, year, month, to_date, when

# Initialize Spark Session
spark = SparkSession.builder.appName("AirlineMedallionPipeline").getOrCreate()

# Configuration
S3_RAW_PATH = "s3a://airline-data-lake/raw/flights/*.csv"
BRONZE_PATH = "/mnt/delta/bronze/flights"
SILVER_PATH = "/mnt/delta/silver/flights_cleaned"
GOLD_PATH = "/mnt/delta/gold/monthly_performance_metrics"

# --- 1. BRONZE LAYER: Raw Data Load ---
# Ingesting raw CSV data "as-is" with an added ingestion timestamp
print("Processing Bronze Layer...")
df_raw = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(S3_RAW_PATH)

df_raw.write.format("delta").mode("overwrite").save(BRONZE_PATH)

# --- 2. SILVER LAYER: Cleansed & Type Casting ---
# Casting types, handling nulls, and standardizing dates
print("Processing Silver Layer...")
df_bronze = spark.read.format("delta").load(BRONZE_PATH)

df_silver = df_bronze \
    .withColumn("FlightDate", to_date(col("FlightDate"))) \
    .withColumn("DepDelay", col("DepDelay").cast("float")) \
    .withColumn("ArrDelay", col("ArrDelay").cast("float")) \
    .filter(col("FlightDate").isNotNull()) \
    .fillna(0, subset=["DepDelay", "ArrDelay"])

df_silver.write.format("delta").mode("overwrite").save(SILVER_PATH)

# --- 3. GOLD LAYER: Aggregated Performance Metrics ---
# Using Window functions to calculate Average Delay per Airline per Month
print("Processing Gold Layer...")
df_silver_loaded = spark.read.format("delta").load(SILVER_PATH)

# Extract Year and Month for partitioning/grouping
df_gold_prep = df_silver_loaded \
    .withColumn("Year", year(col("FlightDate"))) \
    .withColumn("Month", month(col("FlightDate")))

# Define Window Specification: Avg delay per Airline (UniqueCarrier) per Month
window_spec = Window.partitionBy("UniqueCarrier", "Year", "Month")

df_gold = df_gold_prep \
    .withColumn("Avg_Monthly_DepDelay", avg("DepDelay").over(window_spec)) \
    .withColumn("Avg_Monthly_ArrDelay", avg("ArrDelay").over(window_spec)) \
    .select(
        "UniqueCarrier", 
        "Year", 
        "Month", 
        "Avg_Monthly_DepDelay", 
        "Avg_Monthly_ArrDelay"
    ).distinct()

# --- 4. SAVE GOLD TABLE ---
df_gold.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(GOLD_PATH)

# (Optional) Create Global Temp View for Databricks SQL access
df_gold.createOrReplaceGlobalTempView("monthly_performance_metrics")

print(f"Pipeline Complete. Gold table saved to: {GOLD_PATH}")

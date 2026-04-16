# Databricks notebook source
# Airline Analytics: Medallion Architecture (Bronze -> Silver -> Gold)

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, avg, count, when, to_date, year, month

spark = SparkSession.builder.getOrCreate()

# 1. BRONZE LAYER: Raw Data Ingestion
# Ingest raw CSV data from S3 landing zone
raw_df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load("s3a://airline-data-lake/raw/flights/")

raw_df.write.format("delta").mode("overwrite").saveAsTable("bronze_airline_flights")

# 2. SILVER LAYER: Cleansed and Standardized
# Perform data cleaning, type casting, and handle missing values
silver_df = spark.table("bronze_airline_flights") \
    .withColumn("FlightDate", to_date(col("FlightDate"))) \
    .filter(col("FlightDate").isNotNull()) \
    .fillna(0, subset=["DepDelay", "ArrDelay"]) \
    .withColumn("IsDelayed", when(col("DepDelay") > 15, 1).otherwise(0))

# Optimize Silver table with Partitioning
silver_df.write.format("delta") \
    .mode("overwrite") \
    .partitionBy("Origin") \
    .saveAsTable("silver_airline_flights")

# 3. GOLD LAYER: Aggregated Business Metrics
# Calculate monthly delay performance metrics using Window functions
window_spec = Window.partitionBy("UniqueCarrier", "Year", "Month")

gold_df = spark.table("silver_airline_flights") \
    .withColumn("Year", year(col("FlightDate"))) \
    .withColumn("Month", month(col("FlightDate"))) \
    .withColumn("AvgMonthlyDelay", avg("DepDelay").over(window_spec)) \
    .withColumn("TotalFlights", count("*").over(window_spec)) \
    .select("UniqueCarrier", "Year", "Month", "AvgMonthlyDelay", "TotalFlights") \
    .distinct()

# Save final Gold table and optimize with Z-Ordering for query performance
gold_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_monthly_airline_performance")

# Performance Optimization: Z-Order by Carrier for fast lookups
spark.sql("OPTIMIZE gold_monthly_airline_performance ZORDER BY (UniqueCarrier)")

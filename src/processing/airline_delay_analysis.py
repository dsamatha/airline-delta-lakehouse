from pyspark.sql import SparkSession
from pyspark.sql.functions import col, rank, desc
from pyspark.sql.window import Window

# Initialize Spark Session (automatically available in Databricks notebooks)
spark = SparkSession.builder.getOrCreate()

# 1. Load flight data from S3 bucket
# Replace with your actual S3 bucket path and credentials/IAM role setup
s3_path = "s3a://your-airline-data-bucket/raw/flights/"
flights_df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(s3_path)

# 2. Filter for flights delayed more than 15 minutes (using Departure Delay)
delayed_flights_df = flights_df.filter(col("DepDelay") > 15)

# 3. Perform a window function to rank top 5 most delayed airports per day
# Assuming columns: 'FlightDate', 'Origin', 'DepDelay'
window_spec = Window.partitionBy("FlightDate").orderBy(desc("DepDelay"))

ranked_delays_df = delayed_flights_df.withColumn("delay_rank", rank().over(window_spec)) \
    .filter(col("delay_rank") <= 5)

# 4. Save the result as a Delta Lake table partitioned by 'Origin'
# 'Origin' is typically the airport code for the flight's start point
target_path = "/mnt/delta/top_delayed_airports"
ranked_delays_df.write.format("delta") \
    .mode("overwrite") \
    .partitionBy("Origin") \
    .save(target_path)

# Optional: Register as a table in the Databricks Metastore
# spark.sql("CREATE TABLE IF NOT EXISTS gold.top_delayed_airports USING DELTA LOCATION '{}'".format(target_path))

print("Successfully processed and saved top delayed airports to Delta Lake.")

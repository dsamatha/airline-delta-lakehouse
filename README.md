# Airline Delta Lakehouse

A modern data lakehouse implementation for airline flight data analytics using **PySpark** and **Delta Lake** on **Databricks**.

## Architecture: The Medallion Pattern

This project follows the **Medallion Architecture**, a data design pattern used to logically organize data in a lakehouse, with the goal of incrementally improving the structure and quality of data as it flows through each layer:

1.  **Bronze (Raw)**: 
    - The landing zone for raw data ingested from source systems (e.g., S3 CSV files).
    - Data is stored in its original format with minimal modifications, preserving the full history of the data.
2.  **Silver (Cleansed/Standardized)**: 
    - Data is cleaned, filtered, and augmented.
    - We apply proper schema enforcement (type casting), handle null values, and remove duplicates.
    - This layer provides a "single source of truth" for downstream analysis.
3.  **Gold (Curated/Analytics-Ready)**: 
    - Data is aggregated into high-level business metrics.
    - In this project, we calculate monthly performance metrics like average delays per airline using Spark Window functions.
    - Optimized for visualization tools like Power BI or Tableau.

## Why Spark & Delta Lake?

- **Distributed Processing**: Airline datasets can be massive (millions of rows). Apache Spark allows us to process this data in parallel across a cluster of machines, drastically reducing processing time.
- **ACID Transactions**: Delta Lake brings reliability to S3/Data Lakes by providing ACID transactions, ensuring that failed jobs don't leave data in a corrupt state.
- **Scalability**: Spark's `Window` functions allow for complex analytical calculations (like ranking or moving averages) to be performed efficiently over large partitions of data.
- **Time Travel**: Delta Lake's versioning allows us to query previous versions of the data for auditing and debugging.

## Project Structure

- `src/processing/`: PySpark scripts for the Bronze, Silver, and Gold pipelines.
- `notebooks/`: Databricks notebooks for exploratory data analysis.

## Setup

1. Upload the scripts in `src/` to your Databricks workspace.
2. Configure your S3 mount points or IAM roles for data access.
3. Run the `airline_medallion_pipeline.py` to populate the Delta tables.

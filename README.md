# Airline Delta Lakehouse

A modern data lakehouse implementation for airline flight data analytics using **PySpark** and **Delta Lake** on **Databricks**.

## Architecture: The Medallion Pattern

This project implements the **Medallion Architecture**, ensuring high data quality through incremental refinement:

```mermaid
graph LR
    A[Raw CSV/S3] --> B(Bronze: Raw Tables)
    B --> C(Silver: Cleaned & Partitioned)
    C --> D(Gold: Aggregated Analytics)
    D --> E[Power BI / SQL Analytics]
```

1.  **Bronze (Raw)**: Ingests source data exactly as-is.
2.  **Silver (Cleansed)**: Validates schema, removes nulls, and standardizes formats. **Partitioned by Origin Airport** for faster filtering.
3.  **Gold (Curated)**: Provides aggregated metrics like average monthly delays, optimized for final consumption.

## Performance Optimization

To handle enterprise-scale airline datasets, we leverage Delta Lake's advanced optimization features:

### 1. Partitioning
We partition the **Silver** layer by `Origin` (Airport Code). This allows Spark to skip reading entire directories of data when queries filter for specific airports, significantly reducing I/O.

### 2. Z-Ordering
In the **Gold** layer, we apply **Z-Ordering** on the `UniqueCarrier` column. Z-Ordering maps multidimensional data to one dimension while preserving locality, which accelerates queries that look up specific airlines across months or years.

### 3. File Skipping
By maintaining data statistics (min/max values), Delta Lake automatically skips files that don't match query predicates, further speeding up the analytics pipeline.

## Project Structure

- `src/processing/`: Production PySpark scripts.
- `notebooks/`: Databricks-ready notebooks including `airline_analytics_gold.py`.

## Setup

1. Import the `notebooks/airline_analytics_gold.py` into Databricks.
2. Ensure your cluster has access to the S3 landing zone.
3. Execute the pipeline to build the Lakehouse layers.

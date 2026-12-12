# Real-Time Ride Analytics with Databricks Lakeflow

## Project References

This practice implementation follows the tutorial and source repository by anirvandecodes. The PySpark pipeline follows the tutorial, while the seven Gold SQL queries below were independently developed for learning and validation.

- [YouTube tutorial](https://www.youtube.com/watch?v=IYtyIXsZaMg&t=18s)
- [Original GitHub repository](https://github.com/anirvandecodes/realtime-ride-analytics-databricks)

## 1. Project Overview

This project implements a ride analytics pipeline using Databricks Free Edition and Lakeflow Spark Declarative Pipelines (SDP). Simulated ride events are processed through a Medallion Architecture to support operational analytics.

**Technology Stack:** Python, PySpark, Spark SQL, Auto Loader, Delta Lake, Unity Catalog and Lakeflow SDP.

## 2. Pipeline Architecture

```text
Python Ride Simulator
        ↓
Unity Catalog Volume (JSONL files)
        ↓
Bronze Streaming Table (Auto Loader)
        ↓
Silver Streaming Table (Data Quality & Enrichment)
        ↓
Seven Gold Materialized Views
```

The pipeline manages table dependencies and exposes end-to-end data lineage.

![Full Pipeline Lineage](Assets/full%20lineage.png)

## 3. Bronze Layer — Incremental Ingestion

The Python simulator generates ride events and writes JSONL files to `/Volumes/workspace/realtime/landing`.

The `bronze_ride_events` streaming table uses Auto Loader to discover and incrementally ingest new files with an explicit schema. An `_ingest_time` column records the ingestion timestamp.

### 3.1 Simulator and Landing Volume

The simulator produces synthetic ride events for five Indian cities: Bangalore, Mumbai, Delhi, Chennai and Hyderabad. Each event includes ride and driver identifiers, locations, status, distance, fare and surge multiplier. Peak-hour pricing uses a multiplier greater than 1; off-peak pricing uses 1.0. Randomly generated results are not expected to match the tutorial's exact values.

Unlike Kafka-based streaming ingestion, this project adopts a file-based streaming approach. A Python simulator continuously generates synthetic ride events and writes them as JSONL files into a Unity Catalog Volume, without requiring Kafka or an external message broker.

The simulator is executed through a Databricks Job using Serverless Compute.

![Simulator Job](Assets/simulator%20job.png)

The data generation and ingestion workflow is:

1. Run the simulator job to generate synthetic ride events.
2. The simulator continuously writes JSONL files into the landing volume.
3. Cancel the simulator job after sufficient data has been generated.
4. Run the Lakeflow SDP pipeline to incrementally ingest and process the newly generated files.
5. Repeat the process to generate additional batches and validate incremental processing.

Generating data across multiple runs provides a richer dataset for meaningful Gold-layer aggregations, including daily revenue, cancellation rates, pickup demand, city-level performance and revenue per minute.

### 3.2 Auto Loader Ingestion Pattern

The following core transformation illustrates the Bronze implementation (with `RIDE_SCHEMA` defined in the pipeline source):

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get(
    "landing_volume_path", "/Volumes/workspace/realtime/landing"
)

@dp.table(table_properties={"quality": "bronze"})
def bronze_ride_events():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .schema(RIDE_SCHEMA)
        .load(LANDING_PATH)
        .withColumn("_ingest_time", F.current_timestamp())
    )
```

Lakeflow manages streaming progress and checkpointing. New landing files can be processed on subsequent pipeline updates without manually tracking file names.

The initial ingestion processed 435 ride events. A subsequent simulator run generated an additional 210 events, bringing the total to 645 records in both the Bronze and Silver layers.

This validates the incremental ingestion pattern, where newly generated JSONL files are discovered and processed by Auto Loader without requiring a full refresh.

## 4. Silver Layer — Data Quality and Enrichment

The `silver_ride_events` streaming table applies six `@dp.expect_or_drop` data quality rules:

| Expectation | Condition | Action |
|---|---|---|
| `valid_ride_id` | `ride_id IS NOT NULL` | DROP |
| `valid_fare` | `final_fare > 0` | DROP |
| `valid_distance` | `distance_km BETWEEN 0.5 AND 50` | DROP |
| `valid_rating` | `driver_rating BETWEEN 1 AND 5` | DROP |
| `valid_status` | completed, cancelled_by_user, cancelled_by_driver, no_driver_found, in_progress | DROP |
| `valid_vehicle` | Bike, Auto, Mini, Sedan, SUV | DROP |

The Silver streaming transformation parses `event_time` as a timestamp and derives the following business attributes:

| Field | Transformation |
|---|---|
| `event_date` | `to_date(event_time)` |
| `event_hour` | `hour(event_time)` |
| `event_minute` | `minute(event_time)` |
| `day_of_week` | `dayofweek(event_time)` |
| `is_weekend` | Day of week is 1 or 7 (Sunday or Saturday) |
| `is_cancelled` | Status is cancelled_by_user, cancelled_by_driver or no_driver_found |

Timestamp-derived fields depend on the Spark session time zone. The simulator uses Indian local time, while the SQL screenshot displays UTC timestamps.

![Silver Data Quality Expectations](Assets/silver%20expectation.png)

In the illustrated incremental run, all six expectations were met: **210 records written, 0 records dropped**.

## 5. Gold Layer — Business Aggregations

Seven materialized views use batch reads of the Silver table to produce business metrics.

| Gold Model | Aggregation Grain | Business Purpose |
|---|---|---|
| `gold_cancellation_analysis` | Date, city, status, cancellation reason | Cancellation root cause analysis |
| `gold_live_kpis` | Date | Daily rides, revenue, cancellation rate and active drivers |
| `gold_pickup_demand` | Date, city, pickup area, zone | Regional demand and operational performance |
| `gold_revenue_per_minute` | Minute | Completed ride revenue over the last 60 minutes |
| `gold_ride_status_breakdown` | Date, status | Daily ride status distribution |
| `gold_rides_by_city` | City | Ride volume, revenue and average fare across available dates |
| `gold_top_zones` | Zone, city | Today's top 10 zones by completed ride revenue |

### 5.1 Cancellation Analysis

**Grain:** event date, city, status and cancellation reason. Only cancelled rides contribute to the metrics.

```sql
SELECT
    event_date, city, status, cancellation_reason,
    COUNT(ride_id) AS cancellation_count,
    ROUND(AVG(surge_multiplier), 2) AS avg_surge_at_cancel,
    ROUND(AVG(distance_km), 1) AS avg_distance_km
FROM workspace.realtime.silver_ride_events
WHERE is_cancelled = TRUE
GROUP BY event_date, city, status, cancellation_reason
ORDER BY cancellation_count DESC;
```

### 5.2 Live KPIs

**Grain:** event date. Revenue and average fare include completed rides only; total rides, cancellation rate and active drivers cover all statuses.

```sql
SELECT
    event_date,
    COUNT(ride_id) AS total_rides,
    SUM(CASE WHEN status = 'completed' THEN final_fare ELSE 0 END) AS total_revenue_inr,
    ROUND(SUM(CAST(is_cancelled AS INT)) * 100.0 / COUNT(ride_id), 1) AS cancellation_rate_pct,
    COUNT(DISTINCT driver_id) AS active_drivers,
    ROUND(AVG(CASE WHEN status = 'completed' THEN final_fare END), 2) AS avg_fare_inr,
    MAX(_ingest_time) AS last_updated
FROM workspace.realtime.silver_ride_events
GROUP BY event_date;
```

### 5.3 Pickup Demand

**Grain:** event date, city, pickup area and zone. Measures regional ride demand, cancellations, surge pricing and completed ride revenue.

```sql
SELECT
    event_date, city, pickup_area, zone_id,
    COUNT(ride_id) AS total_rides,
    SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_rides,
    SUM(CAST(is_cancelled AS INT)) AS cancelled_rides,
    ROUND(SUM(CAST(is_cancelled AS INT)) * 100.0 / COUNT(ride_id), 1) AS cancellation_rate_pct,
    ROUND(AVG(surge_multiplier), 2) AS avg_surge,
    ROUND(SUM(CASE WHEN status = 'completed' THEN final_fare ELSE 0 END), 2) AS revenue_inr
FROM workspace.realtime.silver_ride_events
GROUP BY event_date, city, pickup_area, zone_id
ORDER BY total_rides DESC;
```

An average surge multiplier of 1.0 indicates normal pricing in the group, not a failed aggregation.

### 5.4 Revenue Per Minute

**Grain:** minute. `DATE_TRUNC` groups completed rides into minute buckets. The production lookback is 60 minutes.

```sql
SELECT
    DATE_TRUNC('minute', event_time) AS minute_bucket,
    ROUND(SUM(final_fare), 2) AS revenue_inr,
    COUNT(ride_id) AS completed_rides
FROM workspace.realtime.silver_ride_events
WHERE status = 'completed'
    AND event_time >= CURRENT_TIMESTAMP() - INTERVAL 60 MINUTES
GROUP BY DATE_TRUNC('minute', event_time)
ORDER BY minute_bucket;
```

### 5.5 Ride Status Breakdown

**Grain:** event date and ride status. Counts daily rides by status.

```sql
SELECT event_date, status, COUNT(ride_id) AS ride_count
FROM workspace.realtime.silver_ride_events
GROUP BY event_date, status
ORDER BY event_date, status;
```

The tutorial also suggests calculating the daily percentage at query time, rather than storing it in the materialized view:

```sql
SELECT *, ROUND(ride_count * 100.0 /
    SUM(ride_count) OVER (PARTITION BY event_date), 1) AS pct_of_total
FROM workspace.realtime.gold_ride_status_breakdown;
```

### 5.6 Rides by City

**Grain:** city. The implementation aggregates all available dates, despite the original comment referring to today.

```sql
SELECT
    city,
    COUNT(ride_id) AS total_rides,
    SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_rides,
    ROUND(SUM(CASE WHEN status = 'completed' THEN final_fare ELSE 0 END), 2) AS revenue_inr,
    ROUND(AVG(CASE WHEN status = 'completed' THEN final_fare END), 2) AS avg_fare_inr
FROM workspace.realtime.silver_ride_events
GROUP BY city
ORDER BY total_rides DESC;
```

### 5.7 Top Zones

**Grain:** zone and city. Ranks today's zones by completed ride revenue and returns the top ten.

```sql
SELECT
    zone_id, city,
    ROUND(SUM(final_fare), 2) AS total_revenue_inr,
    COUNT(ride_id) AS completed_rides,
    ROUND(AVG(final_fare), 2) AS avg_fare_inr,
    ROUND(AVG(distance_km), 1) AS avg_distance_km
FROM workspace.realtime.silver_ride_events
WHERE status = 'completed' AND event_date = CURRENT_DATE()
GROUP BY zone_id, city
ORDER BY total_revenue_inr DESC
LIMIT 10;
```

## 6. Validation

### 6.1 Incremental ingestion and data quality

| Run | Bronze total | Silver total | New records |
|---|---:|---:|---:|
| Initial | 435 | 435 | 435 |
| Incremental | 645 | 645 | 210 |

The incremental run shown in the Silver screenshot wrote 210 records and dropped none. All six expectations passed for that batch.

### 6.2 SQL validation of Gold models

The seven SQL queries were developed independently in a test notebook excluded from the pipeline. The queries above incorporate corrections made during comparison with the PySpark implementation (rounding precision, percentage calculations and missing metrics).

The daily KPI comparison used `EXCEPT ALL` in both directions, with revenue rounded to two decimal places to account for floating-point representation. No differences were returned.

### 6.3 Revenue per minute: historical test

The 60-minute production filter returned no rows after the simulator had stopped. Extending the test lookback to 180 minutes recovered the recent events without changing the production definition.

```sql
SELECT
    DATE_TRUNC('minute', event_time) AS minute_bucket,
    ROUND(SUM(final_fare), 2) AS revenue_inr,
    COUNT(ride_id) AS total_rides
FROM workspace.realtime.silver_ride_events
WHERE status = 'completed'
    AND event_time >= CURRENT_TIMESTAMP() - INTERVAL 180 MINUTES
GROUP BY DATE_TRUNC('minute', event_time)
ORDER BY minute_bucket;
```

![Revenue Per Minute SQL Validation](Assets/gold%204%2C%20past%203h%20rev.png)

| Minute Bucket (UTC) | Revenue (INR) | Completed Rides |
|---|---:|---:|
| 2026-12-12 01:57 | 5,704.00 | 29 |
| 2026-12-12 01:58 | 23,935.80 | 112 |
| **Total** | **29,639.80** | **141** |

The total revenue matches the daily KPI for December 12. The 180-minute test is time-dependent and may return no rows when rerun later.

### 6.4 Validation scope

The lineage screenshot shows all nine pipeline datasets and the selected Gold model's successful execution. It does not establish that all nine were refreshed in a single final run. A final no-new-file rerun to verify unchanged Bronze and Silver counts is not documented here.


## 7. Key Learnings

- **Declarative pipelines:** Lakeflow SDP simplifies pipeline development by automatically managing dependencies, execution order, checkpoints, and data lineage.
- **Streaming ingestion patterns:** Streaming ingestion does not necessarily require Kafka or a message broker. This project uses a Python simulator to generate JSONL files, while Auto Loader incrementally discovers and processes new files from a Unity Catalog Volume.
- **Incremental data generation and validation:** Running the simulator job multiple times generates additional batches of ride events. The job is manually started and cancelled after sufficient data has been generated, allowing incremental ingestion to be validated and providing richer datasets for meaningful Gold-layer aggregations.
- **Data quality:** Silver-layer expectations enforce business rules and automatically drop invalid records, with data quality metrics available through the Lakeflow pipeline monitoring interface.
- **Business aggregations:** Gold models apply different aggregation granularities, including daily, per-minute, city-level, zone-level, and cancellation-level analytics.
- **SQL semantics:** `AVG` ignores NULL values; adding `ELSE 0` changes the average. Percentage metrics require multiplication by 100, and monetary metrics require consistent rounding.
- **SQL and PySpark equivalence:** All seven Gold models were independently implemented in SQL and compared with the corresponding PySpark transformations to reinforce business logic and aggregation techniques.
- **Materialized views:** The Gold transformations use batch reads (`spark.read.table`), not streaming window aggregations. Lakeflow refreshes the views; time-relative filters are evaluated during refresh, not continuously as time passes.
- **Scope:** This project covers synthetic ride event generation, incremental file-based streaming ingestion, Bronze and Silver streaming tables, data quality enforcement, and seven SQL-validated Gold materialized views.
- **Incremental processing:** Bronze and Silver streaming tables process newly arrived data incrementally through Lakeflow-managed checkpoints. Gold materialized views use batch reads, with Lakeflow automatically determining whether to perform an incremental refresh or a full recomputation.

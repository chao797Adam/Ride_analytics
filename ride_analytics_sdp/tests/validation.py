# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.realtime.bronze_ride_events;

# COMMAND ----------

from pyspark.sql import functions as F

df_silver = (
    spark.table("workspace.realtime.bronze_ride_events")

    # Data Type Conversion
    .withColumn("event_time", F.to_timestamp("event_time"))

    # Data Enrichment
    .withColumn("event_date", F.to_date("event_time"))
    .withColumn("event_hour", F.hour("event_time"))
    .withColumn("event_minute", F.minute("event_time"))
    .withColumn("day_of_week", F.dayofweek("event_time"))
    .withColumn("is_weekend", F.dayofweek("event_time").isin([1, 7]))
    .withColumn(
        "is_cancelled",
        F.col("status").isin(
            "cancelled_by_user",
            "cancelled_by_driver",
            "no_driver_found"
        )
    )

    # Data Quality
    .filter(F.col("ride_id").isNotNull())
    .filter(F.col("final_fare") > 0)
    .filter(F.col("distance_km").between(0.5, 50))
    .filter(F.col("driver_rating").between(1.0, 5.0))
    .filter(F.col("status").isin(
        "completed",
        "cancelled_by_user",
        "cancelled_by_driver",
        "no_driver_found",
        "in_progress"
    ))
    .filter(F.col("vehicle_type").isin(
        "Bike", "Auto", "Mini", "Sedan", "SUV"
    ))

    # Remove Metadata Column
    .drop("_rescued_data")
)

display(df_silver)

# COMMAND ----------

bronze_count = spark.table(
    "workspace.realtime.bronze_ride_events"
).count()

silver_count = df_silver.count()

print(f"Bronze records: {bronze_count}")
print(f"Silver records: {silver_count}")
print(f"Dropped records: {bronze_count - silver_count}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'Bronze' AS layer, COUNT(*) AS total_records
# MAGIC FROM workspace.realtime.bronze_ride_events
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Silver' AS layer, COUNT(*) AS total_records
# MAGIC FROM workspace.realtime.silver_ride_events;

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table workspace.realtime.silver_ride_events

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_date,
# MAGIC     city,
# MAGIC     status,
# MAGIC     cancellation_reason,
# MAGIC     COUNT(ride_id) AS cancellation_count,
# MAGIC     ROUND(AVG(surge_multiplier), 2) AS avg_surge_at_cancel,
# MAGIC     ROUND(AVG(distance_km), 1) AS avg_distance_km
# MAGIC FROM workspace.realtime.silver_ride_events
# MAGIC WHERE is_cancelled = TRUE
# MAGIC GROUP BY
# MAGIC     event_date,
# MAGIC     city,
# MAGIC     status,
# MAGIC     cancellation_reason
# MAGIC ORDER BY cancellation_count DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.realtime.gold_cancellation_analysis
# MAGIC ORDER BY cancellation_count DESC;


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     event_date,
# MAGIC     COUNT(ride_id) AS total_rides,
# MAGIC     SUM(CASE WHEN status = 'completed' 
# MAGIC         THEN final_fare ELSE 0 END) AS total_revenue_inr,
# MAGIC     ROUND(
# MAGIC         SUM(CAST(is_cancelled AS INT)) * 100.0 / COUNT(ride_id), 1
# MAGIC     ) AS cancellation_rate_pct,
# MAGIC     COUNT(DISTINCT driver_id) AS active_drivers,
# MAGIC     ROUND(
# MAGIC         AVG(CASE WHEN status = 'completed' THEN final_fare END), 2
# MAGIC     ) AS avg_fare_inr,
# MAGIC     MAX(_ingest_time) AS last_updated
# MAGIC FROM workspace.realtime.silver_ride_events
# MAGIC GROUP BY event_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC     event_date, city, pickup_area, zone_id,
# MAGIC     count(ride_id) as total_rides, 
# MAGIC     sum(case when status = 'completed' then 1 else 0 end) as completed_rides,
# MAGIC     SUM(CAST(is_cancelled AS INT)) as cancelled_rides,
# MAGIC     round(SUM(CAST(is_cancelled AS INT)) * 100.0/ count(ride_id),1)  as cancellation_rate_pct
# MAGIC     , ROUND(AVG(surge_multiplier), 2) AS avg_surge,
# MAGIC     round(sum(case when status = 'completed' then final_fare else 0 end),2) as revenue_inr
# MAGIC FROM workspace.realtime.silver_ride_events s
# MAGIC GROUP BY event_date, city, pickup_area, zone_id
# MAGIC order by total_rides desc;

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table workspace.realtime.silver_ride_events

# COMMAND ----------

# MAGIC %sql
# MAGIC select
# MAGIC     date_trunc('minute', event_time) as minute_bucket,
# MAGIC     round(sum(final_fare), 2)  as revenue_inr
# MAGIC     ,count(ride_id) as total_rides
# MAGIC FROM workspace.realtime.silver_ride_events s
# MAGIC where status = "completed"
# MAGIC AND event_time >= current_timestamp()- INTERVAL 180 MINUTES
# MAGIC GROUP BY date_trunc('minute', event_time)
# MAGIC order by minute_bucket

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC event_date, status,
# MAGIC count(ride_id) as ride_count
# MAGIC FROM workspace.realtime.silver_ride_events s
# MAGIC group by event_date, status
# MAGIC order by event_date, status
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     city,
# MAGIC     COUNT(ride_id) AS total_rides,
# MAGIC     SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_rides,
# MAGIC     ROUND(SUM(CASE WHEN status = 'completed' THEN final_fare ELSE 0 END), 2) AS revenue_inr,
# MAGIC     ROUND(AVG(CASE WHEN status = 'completed' THEN final_fare END), 2) AS avg_fare_inr
# MAGIC FROM workspace.realtime.silver_ride_events
# MAGIC GROUP BY city
# MAGIC ORDER BY total_rides DESC;


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     zone_id,
# MAGIC     city,
# MAGIC     ROUND(SUM(final_fare), 2) AS total_revenue_inr,
# MAGIC     COUNT(ride_id) AS completed_rides,
# MAGIC     ROUND(AVG(final_fare), 2) AS avg_fare_inr,
# MAGIC     ROUND(AVG(distance_km), 1) AS avg_distance_km
# MAGIC FROM workspace.realtime.silver_ride_events
# MAGIC WHERE status = 'completed'
# MAGIC     AND event_date = CURRENT_DATE()
# MAGIC GROUP BY zone_id, city
# MAGIC ORDER BY total_revenue_inr DESC
# MAGIC LIMIT 10;